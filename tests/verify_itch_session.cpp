#include "hft/feed/itch.hpp"
#include "hft/order_book.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <map>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>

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

    void compare(const hft::BookSnapshot& actual, std::uint32_t scale) const {
        if (actual.live_orders != orders_.size() ||
            !matches(bids_, bids_.rbegin(), actual.best_bid, scale) ||
            !matches(asks_, asks_.begin(), actual.best_ask, scale))
            throw std::runtime_error("book snapshot differs from the reference");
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

    static bool matches(const Levels& levels, auto best, const hft::LevelSnapshot& actual,
                        std::uint32_t scale) {
        if (levels.empty()) return !actual.present;
        return actual.present && best->first == actual.price_ticks * scale &&
               best->second.shares == actual.quantity && best->second.orders == actual.order_count;
    }
};

void print_checkpoint(char code, std::uint64_t record, std::uint64_t timestamp,
                      const hft::BookSnapshot& snapshot, std::uint32_t scale) {
    std::cout << "system_event=" << code << " record=" << record
              << " timestamp_ns=" << timestamp << " live_orders=" << snapshot.live_orders;
    const auto print_level = [scale](std::string_view name, const hft::LevelSnapshot& level) {
        std::cout << ' ' << name << '=';
        if (level.present)
            std::cout << level.price_ticks * scale << ':' << level.quantity << ':' << level.order_count;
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

int verify(const char* path, std::string_view symbol, std::uint32_t scale,
           std::uint32_t max_price, std::uint64_t& records) {
    std::ifstream input(path, std::ios::binary);
    if (!input) throw std::runtime_error("cannot open input");
    std::optional<hft::OrderBook> book;
    ReferenceBook reference;
    std::uint32_t stock_locate = 0;
    std::uint64_t checked = 0;
    std::size_t peak = 0;
    std::string system_events;
    bool zero_length_footer = false;
    constexpr std::string_view order_types = "AFECXDU";
    std::array<std::uint64_t, order_types.size()> order_counts{};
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
            if (book) {
                const auto snapshot = book->snapshot();
                reference.compare(snapshot, scale);
                print_checkpoint(code, records, integer(message, 5, 6), snapshot, scale);
            }
        }
        if (type == 'R' && message.size() == 39) {
            auto stock = std::string_view(reinterpret_cast<const char*>(message.data() + 11), 8);
            const auto last = stock.find_last_not_of(' ');
            if (last != std::string_view::npos && stock.substr(0, last + 1) == symbol) {
                if (book || locate == 0) throw std::runtime_error("invalid symbol directory");
                stock_locate = locate;
                book.emplace(hft::OrderBookConfig{1, max_price, 65'536, locate, scale});
            }
        }
        const auto order_type = order_types.find(type);
        if (!book || locate != stock_locate || order_type == std::string_view::npos) continue;
        const auto decoded = hft::feed::itch::decode(std::as_bytes(message));
        if (decoded.status != hft::feed::itch::DecodeStatus::Decoded ||
            !book->apply_market_event(decoded.event))
            throw std::runtime_error("project decoder or book rejected the update");
        reference.apply(message);
        const auto snapshot = book->snapshot();
        reference.compare(snapshot, scale);
        peak = std::max(peak, snapshot.live_orders);
        ++checked;
        ++order_counts[order_type];
    }
    if (system_events != "OSQMEC" || checked == 0)
        throw std::runtime_error("missing complete session or symbol book updates");
    std::cout << "verified records=" << records << " system_events=" << system_events
              << " zero_length_footer=" << (zero_length_footer ? "yes" : "no")
              << " symbol=" << symbol << " stock_locate=" << stock_locate
              << " comparisons=" << checked << " peak_live_orders=" << peak;
    for (std::size_t i = 0; i < order_types.size(); ++i)
        std::cout << ' ' << order_types[i] << '=' << order_counts[i];
    std::cout << '\n';
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    if (argc != 5) {
        std::cerr << "usage: verify_itch_session FILE SYMBOL PRICE_UNITS_PER_TICK MAX_PRICE_TICKS\n";
        return 2;
    }
    std::uint64_t records = 0;
    try {
        return verify(argv[1], argv[2], parse_positive(argv[3]), parse_positive(argv[4]), records);
    } catch (const std::exception& error) {
        std::cerr << "verification failed at record " << records << ": " << error.what() << '\n';
        return 1;
    }
}
