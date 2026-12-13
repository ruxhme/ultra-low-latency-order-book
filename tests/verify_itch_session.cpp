#include "hft/feed/itch_replay.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <map>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace {

using Bytes = std::span<const unsigned char>;

std::uint64_t integer(Bytes bytes, std::size_t offset, std::size_t width) {
    if (offset + width > bytes.size()) throw std::runtime_error("short ITCH message");
    std::uint64_t value = 0;
    for (const auto byte : bytes.subspan(offset, width)) value = value * 256 + byte;
    return value;
}

struct Order {
    bool bid;
    std::uint64_t price;
    std::uint64_t shares;
};

struct Level {
    std::uint64_t shares{};
    std::uint32_t orders{};
};

class ReferenceBook {
public:
    void apply(Bytes message) {
        const auto id = integer(message, 11, 8);
        switch (message[0]) {
        case 'A': case 'F':
            if (message.size() < 36 || (message[19] != 'B' && message[19] != 'S'))
                throw std::runtime_error("invalid add");
            add(id, {message[19] == 'B', integer(message, 32, 4), integer(message, 20, 4)});
            break;
        case 'D':
            reduce(id, orders_.at(id).shares);
            break;
        case 'E': case 'C': case 'X':
            reduce(id, integer(message, 19, 4));
            break;
        case 'U': {
            const auto old = orders_.at(id);
            const auto new_id = integer(message, 19, 8);
            if (orders_.contains(new_id)) throw std::runtime_error("replacement ID already live");
            reduce(id, old.shares);
            add(new_id, {old.bid, integer(message, 31, 4), integer(message, 27, 4)});
            break;
        }
        default:
            throw std::runtime_error("unexpected book message");
        }
    }

    hft::BookSnapshot snapshot() const {
        hft::BookSnapshot book{};
        book.live_orders = orders_.size();
        if (!bids_.empty()) book.best_bid = level_snapshot(*bids_.rbegin());
        if (!asks_.empty()) book.best_ask = level_snapshot(*asks_.begin());
        return book;
    }

private:
    using Levels = std::map<std::uint64_t, Level>;
    std::unordered_map<std::uint64_t, Order> orders_;
    Levels bids_, asks_;

    void add(std::uint64_t id, Order order) {
        if (order.price == 0 || order.shares == 0 || !orders_.emplace(id, order).second)
            throw std::runtime_error("invalid or duplicate reference order");
        auto& level = (order.bid ? bids_ : asks_)[order.price];
        level.shares += order.shares;
        ++level.orders;
    }

    void reduce(std::uint64_t id, std::uint64_t shares) {
        auto entry = orders_.find(id);
        if (entry == orders_.end() || shares == 0 || shares > entry->second.shares)
            throw std::runtime_error("invalid reference order reduction");
        auto& order = entry->second;
        auto& levels = order.bid ? bids_ : asks_;
        auto level = levels.find(order.price);
        if (level == levels.end() || level->second.shares < shares)
            throw std::runtime_error("invalid reference price level");
        order.shares -= shares;
        level->second.shares -= shares;
        if (order.shares == 0) {
            if (--level->second.orders == 0) levels.erase(level);
            orders_.erase(entry);
        }
    }

    static hft::LevelSnapshot level_snapshot(const Levels::value_type& level) {
        return {true, level.first, level.second.shares, level.second.orders};
    }
};

void print_checkpoint(char code, std::uint64_t record, std::uint64_t timestamp,
                      const hft::BookSnapshot& snapshot) {
    std::cout << "system_event=" << code << " record=" << record
              << " timestamp_ns=" << timestamp << " live_orders=" << snapshot.live_orders;
    const auto print_level = [](std::string_view name, const hft::LevelSnapshot& level) {
        std::cout << ' ' << name << '=';
        if (level.present)
            std::cout << level.price_ticks << ':' << level.quantity << ':' << level.order_count;
        else
            std::cout << "none";
    };
    print_level("bid_price4_shares_orders", snapshot.best_bid);
    print_level("ask_price4_shares_orders", snapshot.best_ask);
    std::cout << '\n';
}

std::uint32_t parse_positive(const char* arg) {
    const std::string_view text(arg);
    std::uint32_t result{};
    const auto end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, result);
    if (parsed.ec != std::errc{} || parsed.ptr != end || result == 0)
        throw std::runtime_error("expected a positive integer");
    return result;
}

struct ReferenceSnapshot {
    std::uint64_t record;
    hft::BookSnapshot book;
};

struct Comparison {
    std::span<const ReferenceSnapshot> expected;
    std::uint32_t price_scale;
    std::size_t matched{};
};

bool compare_snapshot(void* context, std::uint64_t record, std::span<const std::byte>,
                      const hft::BookSnapshot& actual) noexcept {
    auto& comparison = *static_cast<Comparison*>(context);
    if (comparison.matched == comparison.expected.size()) return false;
    const auto& expected = comparison.expected[comparison.matched];
    const auto level_matches = [&](const hft::LevelSnapshot& ref,
                                   const hft::LevelSnapshot& actual_level) {
        return ref.present == actual_level.present &&
            (!ref.present || (ref.price_ticks == actual_level.price_ticks * comparison.price_scale &&
                              ref.quantity == actual_level.quantity && ref.order_count == actual_level.order_count));
    };
    if (expected.record != record || expected.book.live_orders != actual.live_orders ||
        !level_matches(expected.book.best_bid, actual.best_bid) ||
        !level_matches(expected.book.best_ask, actual.best_ask))
        return false;
    ++comparison.matched;
    return true;
}

constexpr std::string_view order_types = "AFECXDU";

struct ReferenceInstrument {
    ReferenceBook book;
    std::vector<ReferenceSnapshot> expected;
    std::uint32_t locate{};
    std::uint64_t checked{};
    std::size_t peak{};
    std::array<std::uint64_t, order_types.size()> order_counts{};
};

bool compare_instrument(void* context, std::size_t index, std::uint64_t record,
                        std::span<const std::byte> message, const hft::BookSnapshot& book) noexcept {
    auto& comparisons = *static_cast<std::vector<Comparison>*>(context);
    return index < comparisons.size() && compare_snapshot(&comparisons[index], record, message, book);
}

int verify(const char* path, std::span<const hft::feed::ItchReplayConfig> configs,
           std::uint64_t& records) {
    std::ifstream input(path, std::ios::binary);
    if (!input) throw std::runtime_error("cannot open input");
    std::vector<ReferenceInstrument> reference(configs.size());
    std::unordered_map<std::uint32_t, std::size_t> by_locate;
    std::string system_events;
    bool zero_length_footer = false;
    std::array<unsigned char, 65'535> payload;
    for (;;) {
        std::array<unsigned char, 2> length;
        if (!input.read(reinterpret_cast<char*>(length.data()), length.size())) {
            if (input.eof() && !input.bad() && input.gcount() == 0) break;
            throw std::runtime_error("short record length or input error");
        }
        const auto bytes = integer(length, 0, 2);
        if (bytes == 0) {
            if (input.peek() != std::char_traits<char>::eof() || input.bad())
                throw std::runtime_error("data follows the zero-length footer");
            zero_length_footer = true;
            break;
        }
        ++records;
        if (!input.read(reinterpret_cast<char*>(payload.data()), static_cast<std::streamsize>(bytes)))
            throw std::runtime_error("short record payload");
        const auto message = Bytes(payload).first(static_cast<std::size_t>(bytes));
        if (system_events == "OSQMEC") throw std::runtime_error("data follows End of Messages");
        if (message.size() < 11) throw std::runtime_error("short ITCH header");
        const auto type = static_cast<char>(message.front());
        const auto locate = static_cast<std::uint32_t>(integer(message, 1, 2));
        if (type == 'S') {
            if (locate != 0 || message.size() != 12) throw std::runtime_error("invalid System Event");
            const auto code = static_cast<char>(message[11]);
            system_events += code;
            if (!std::string_view("OSQMEC").starts_with(system_events) ||
                (code == 'O' && records != 1))
                throw std::runtime_error("unexpected System Event sequence");
            for (std::size_t index = 0; index < reference.size(); ++index) {
                auto& instrument = reference[index];
                const auto snapshot = instrument.book.snapshot();
                instrument.expected.push_back({records, snapshot});
                std::cout << "symbol=" << configs[index].symbol << ' ';
                print_checkpoint(code, records, integer(message, 5, 6), snapshot);
            }
        }
        if (type == 'R' && message.size() == 39) {
            auto stock = std::string_view(reinterpret_cast<const char*>(message.data() + 11), 8);
            const auto last = stock.find_last_not_of(' ');
            if (last != std::string_view::npos) stock = stock.substr(0, last + 1);
            for (std::size_t index = 0; index < reference.size(); ++index) {
                if (stock != configs[index].symbol) continue;
                auto& instrument = reference[index];
                if (instrument.locate != 0 || locate == 0 || !by_locate.emplace(locate, index).second)
                    throw std::runtime_error("invalid symbol directory");
                instrument.locate = locate;
            }
        }
        const auto order_type = order_types.find(type);
        if (order_type == std::string_view::npos) continue;
        const auto selected = by_locate.find(locate);
        if (selected == by_locate.end()) continue;
        auto& instrument = reference[selected->second];
        instrument.book.apply(message);
        const auto snapshot = instrument.book.snapshot();
        instrument.expected.push_back({records, snapshot});
        instrument.peak = std::max(instrument.peak, snapshot.live_orders);
        ++instrument.checked;
        ++instrument.order_counts[order_type];
    }
    if (system_events != "OSQMEC") throw std::runtime_error("missing complete session");
    std::vector<Comparison> comparisons;
    for (std::size_t index = 0; index < reference.size(); ++index) {
        if (reference[index].checked == 0) throw std::runtime_error("missing symbol book updates");
        comparisons.push_back({reference[index].expected,
            configs[index].compact_prices ? 1U : configs[index].price_units_per_tick});
    }
    input.clear();
    input.seekg(0);
    if (!input) throw std::runtime_error("cannot rewind input for replay");
    std::vector<hft::feed::ItchReplayBookResult> books(configs.size());
    const auto replay = hft::feed::replay_itch_books(input, configs, books,
                                                   {&comparisons, compare_instrument});
    if (replay.status != hft::feed::ItchReplayStatus::Complete) {
        records = replay.failure_message;
        if (replay.status == hft::feed::ItchReplayStatus::ObserverRejected)
            throw std::runtime_error("replay record or snapshot differs from the independent reference");
        throw std::runtime_error("production replay failed with status " +
                                 std::to_string(static_cast<int>(replay.status)));
    }
    if (replay.messages != records) throw std::runtime_error("production record count differs");
    for (std::size_t index = 0; index < books.size(); ++index) {
        const auto& instrument = reference[index];
        if (books[index].stock_locate != instrument.locate ||
            comparisons[index].matched != instrument.expected.size())
            throw std::runtime_error("production replay did not match the complete symbol reference");
        std::cout << "verified records=" << records << " system_events=" << system_events
                  << " zero_length_footer=" << (zero_length_footer ? "yes" : "no")
                  << " symbol=" << configs[index].symbol << " stock_locate=" << instrument.locate
                  << " comparisons=" << instrument.checked << " peak_live_orders=" << instrument.peak;
        for (std::size_t i = 0; i < order_types.size(); ++i)
            std::cout << ' ' << order_types[i] << '=' << instrument.order_counts[i];
        std::cout << '\n';
    }
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    const bool compact = argc >= 4 && std::string_view(argv[argc - 1]) == "--compact-prices";
    if (argc != 5 && !compact) {
        std::cerr << "usage: verify_itch_session FILE SYMBOL [SYMBOL ...] --compact-prices\n"
                     "       verify_itch_session FILE SYMBOL PRICE_UNITS_PER_TICK MAX_PRICE_TICKS\n";
        return 2;
    }
    std::uint64_t records = 0;
    try {
        hft::feed::ItchReplayConfig config{};
        config.symbol = argv[2];
        config.compact_prices = compact;
        if (!compact) {
            config.price_units_per_tick = parse_positive(argv[3]);
            config.maximum_price_ticks = parse_positive(argv[4]);
        }
        std::vector<hft::feed::ItchReplayConfig> configs;
        for (int index = 2; index < (compact ? argc - 1 : 3); ++index) {
            config.symbol = argv[index];
            configs.push_back(config);
        }
        return verify(argv[1], configs, records);
    } catch (const std::exception& error) {
        std::cerr << "verification failed at record " << records << ": " << error.what() << '\n';
        return 1;
    }
}
