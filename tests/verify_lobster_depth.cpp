#include "hft/order_book.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace {

constexpr std::size_t source_depth = 50;
constexpr std::size_t target_depth = 10;
constexpr std::int64_t dummy_price = 9'999'999'999;

class Fields {
public:
    explicit Fields(std::string_view row) : rest_(row) {
        if (rest_.ends_with('\r')) rest_.remove_suffix(1);
    }

    std::string_view next() {
        const auto sep = rest_.find(',');
        const auto value = rest_.substr(0, sep);
        if (sep == std::string_view::npos) rest_ = {};
        else {
            rest_.remove_prefix(sep + 1);
            if (rest_.empty()) throw std::runtime_error("empty trailing CSV field");
        }
        if (value.empty()) throw std::runtime_error("missing CSV value");
        return value;
    }

    template <typename Integer>
    Integer number() { return parse<Integer>(next()); }

    template <typename Integer>
    static Integer parse(std::string_view text) {
        Integer value{};
        const auto end = text.data() + text.size();
        const auto [position, error] = std::from_chars(text.data(), end, value);
        if (error != std::errc{} || position != end) throw std::runtime_error("invalid integer CSV field");
        return value;
    }

    void finish() const {
        if (!rest_.empty()) throw std::runtime_error("extra CSV fields");
    }

private:
    std::string_view rest_;
};

// Public samples have occasional sub-nanosecond decimal digits. Preserve
// the printed values for exact, ordered joins between the vendor files.
std::uint64_t decimal_timestamp(std::string_view value) {
    constexpr std::uint64_t scale = 100'000'000'000'000;
    constexpr std::size_t precision = 14;
    const auto pos = value.find('.');
    const auto seconds = Fields::parse<std::uint64_t>(value.substr(0, pos));
    if (seconds >= 86'400) throw std::runtime_error("timestamp outside the session day");
    if (pos == std::string_view::npos) return seconds * scale;
    const auto fraction = value.substr(pos + 1);
    if (fraction.empty() || fraction.size() > precision) throw std::runtime_error("invalid timestamp precision");
    auto subseconds = Fields::parse<std::uint64_t>(fraction);
    for (std::size_t digits = fraction.size(); digits < precision; ++digits) subseconds *= 10;
    return seconds * scale + subseconds;
}

struct Event {
    std::uint64_t time{};
    unsigned type{};
    std::uint64_t id{};
    std::uint32_t shares{};
    std::int64_t price{};
    int side{};
    bool operator==(const Event&) const = default;
};

struct Quote {
    std::uint32_t price{};
    std::uint32_t shares{};
    bool operator==(const Quote&) const = default;
};

using Ranked = std::array<Quote, source_depth>;
using Snapshot = std::array<Ranked, 2>;

std::size_t side_index(hft::Side side) { return side == hft::Side::Buy ? 0 : 1; }

hft::Side event_side(const Event& event) {
    return event.side == 1 ? hft::Side::Buy : hft::Side::Sell;
}

bool better(hft::Side side, std::uint32_t first, std::uint32_t second) {
    return side == hft::Side::Buy ? first > second : first < second;
}

constexpr std::array<hft::Side, 2> sides{hft::Side::Buy, hft::Side::Sell};

class Sample {
public:
    Sample(const char* message, const char* orderbook, std::size_t depth)
        : message_(message), orderbook_(orderbook), depth_(depth) {
        if (!message_ || !orderbook_) throw std::runtime_error("cannot open LOBSTER CSV pair");
    }

    bool next() {
        const bool have_message = static_cast<bool>(std::getline(message_, message_line_));
        const bool have_book = static_cast<bool>(std::getline(orderbook_, book_line_));
        if (have_message != have_book || message_.bad() || orderbook_.bad())
            throw std::runtime_error("message and orderbook CSVs have different row counts or a read error");
        if (!have_message) return false;

        Fields fields(message_line_);
        const Event parsed{decimal_timestamp(fields.next()), fields.number<unsigned>(),
                           fields.number<std::uint64_t>(), fields.number<std::uint32_t>(),
                           fields.number<std::int64_t>(), fields.number<int>()};
        fields.finish();
        if (parsed.time < event.time || parsed.type == 0 || parsed.type > 7 ||
            (parsed.type <= 4 && (parsed.price <= 0 || parsed.price > UINT32_MAX ||
                                  parsed.shares == 0 || (parsed.side != 1 && parsed.side != -1))))
            throw std::runtime_error("invalid or out-of-order LOBSTER event");
        event = parsed;
        Fields levels(book_line_);
        for (std::size_t rank = 0; rank < depth_; ++rank) {
            read_quote(levels, rank, hft::Side::Sell);
            read_quote(levels, rank, hft::Side::Buy);
        }
        levels.finish();
        ++rows;
        return true;
    }

    Event event;
    Snapshot book{};
    std::uint64_t rows{};

private:
    void read_quote(Fields& fields, std::size_t rank, hft::Side side) {
        const auto price = fields.number<std::int64_t>();
        const auto shares = fields.number<std::uint32_t>();
        auto& levels = book[side_index(side)];
        if (shares == 0) {
            if (price != (side == hft::Side::Buy ? -dummy_price : dummy_price))
                throw std::runtime_error("invalid empty LOBSTER level");
            levels[rank] = {};
            return;
        }
        if (price <= 0 || price > UINT32_MAX ||
            (rank != 0 && (levels[rank - 1].shares == 0 ||
                          !better(side, levels[rank - 1].price, static_cast<std::uint32_t>(price)))))
            throw std::runtime_error("LOBSTER ranks are not in occupied price order");
        levels[rank] = {static_cast<std::uint32_t>(price), shares};
    }

    std::ifstream message_, orderbook_;
    std::size_t depth_;
    std::string message_line_, book_line_;
};

std::vector<std::uint32_t> index_prices(const char* message, const char* book) {
    Sample source(message, book, source_depth);
    std::unordered_set<std::uint32_t> observed;
    while (source.next()) {
        if (source.event.type <= 4) observed.insert(static_cast<std::uint32_t>(source.event.price));
        for (const auto& side : source.book)
            for (const auto& q : side)
                if (q.shares != 0) observed.insert(q.price);
    }
    if (observed.empty() || observed.size() >= UINT32_MAX)
        throw std::runtime_error("LOBSTER replay requires at least one valid book price");
    std::vector<std::uint32_t> sorted(observed.begin(), observed.end());
    std::sort(sorted.begin(), sorted.end());
    return sorted;
}

using Projected = std::array<hft::LevelSnapshot, source_depth + 1>;
using Projection = std::array<Projected, 2>;

// Each observable price level is represented by one aggregate order. The book
// uses its normal market-event mutation path, with a lossless ordered tick map.
class ObservableBook {
public:
    explicit ObservableBook(std::vector<std::uint32_t> prices)
        : prices_(std::move(prices)), book_({1, prices_.size(), 2 * (source_depth + 1)}) {}

    void seed(const Snapshot& source) {
        for (const auto side : sides)
            for (const auto& quote : source[side_index(side)])
                if (quote.shares != 0) update(side, tick(quote.price), quote.shares);
    }

    void apply(const Event& event, const Snapshot& prior) {
        if (event.type > 4) return;
        const auto side = event_side(event);
        const auto price = static_cast<std::uint32_t>(event.price);
        const auto indexed = tick(price);
        auto& live = levels_[side_index(side)];
        const auto found = live.find(indexed);
        const auto old = found == live.end() ? 0U : found->second.quantity;
        if (event.type == 1) {
            if (event.shares > UINT32_MAX - old) throw std::runtime_error("aggregate shares overflow");
            update(side, indexed, old + event.shares);
        } else if (old != 0) {
            if (event.shares > old) throw std::runtime_error("event reduces more than visible level size");
            hft::MarketOrderPayload payload{};
            payload.order_id = found->second.id;
            payload.quantity = event.shares;
            apply_event(event.type == 4 ? hft::MarketEventKind::Execute : hft::MarketEventKind::Cancel,
                        payload);
            if (old == event.shares) live.erase(found);
            else found->second.quantity -= event.shares;
        } else {
            const auto tail = prior[side_index(side)].back();
            if (tail.shares == 0 || !better(side, tail.price, price))
                throw std::runtime_error("reduction references an absent observable price");
            ++outside_reductions;
        }
    }

    Projection project() const {
        Projection result{};
        book_.depth(result[0], result[1]);
        return result;
    }

    void compare(const Projection& projected, const Sample& reference, std::size_t ranks) const {
        for (const auto side : sides) {
            const auto index = side_index(side);
            for (std::size_t rank = 0; rank < ranks; ++rank)
                check(side, rank, quote(projected[index][rank]), reference.book[index][rank], reference.rows);
        }
    }

    void restore_boundary(const Projection& projected, const Sample& source, const Snapshot& prior) {
        for (const auto side : sides) {
            const auto index = side_index(side);
            const auto& target = source.book[index];
            const auto& observed = projected[index];
            for (std::size_t rank = 0; rank < source_depth; ++rank) {
                if (rank == source_depth - 1 && !observed[rank].present && target[rank].shares != 0 &&
                    prior[index].back().shares != 0 &&
                    better(side, prior[index].back().price, target[rank].price) &&
                    source.event.type >= 2 && source.event.type <= 4 &&
                    side == event_side(source.event)) {
                    // A depleted visible price exposed exactly one deeper rank.
                    // The caller has already compared all ten requested ranks.
                    update(side, tick(target[rank].price), target[rank].shares);
                    ++boundary_entries;
                    continue;
                }
                check(side, rank, quote(observed[rank]), target[rank], source.rows);
            }
            if (observed.back().present) update(side, static_cast<std::uint32_t>(observed.back().price_ticks), 0);
        }
    }

    std::uint64_t boundary_entries{};
    std::uint64_t outside_reductions{};

private:
    struct Aggregate { std::uint64_t id; std::uint32_t quantity; };

    std::uint32_t tick(std::uint32_t price) const {
        const auto found = std::lower_bound(prices_.begin(), prices_.end(), price);
        if (found == prices_.end() || *found != price) throw std::runtime_error("price missing from exact index");
        return static_cast<std::uint32_t>(found - prices_.begin()) + 1U;
    }

    Quote quote(const hft::LevelSnapshot& snapshot) const {
        if (!snapshot.present) return {};
        return {prices_.at(snapshot.price_ticks - 1), static_cast<std::uint32_t>(snapshot.quantity)};
    }

    static void check(hft::Side side, std::size_t rank, Quote actual, Quote expected, std::uint64_t row) {
        if (actual == expected) return;
        throw std::runtime_error(std::string(side == hft::Side::Buy ? "bid" : "ask") + " rank " +
            std::to_string(rank + 1) + " differs at reference row " + std::to_string(row) +
            " (replay " + std::to_string(actual.price) + ":" + std::to_string(actual.shares) +
            ", published " + std::to_string(expected.price) + ":" + std::to_string(expected.shares) + ")");
    }

    void apply_event(hft::MarketEventKind kind, const hft::MarketOrderPayload& payload) {
        hft::MarketEvent event{};
        event.kind = kind;
        hft::set_normalized_order_payload(event, payload);
        if (!book_.apply_market_event(event)) throw std::runtime_error("production book rejected aggregate event");
    }

    void update(hft::Side side, std::uint32_t tick_price, std::uint32_t quantity) {
        auto& live = levels_[side_index(side)];
        const auto existing = live.find(tick_price);
        hft::MarketOrderPayload payload{};
        payload.side = side;
        payload.price_units = tick_price;
        payload.quantity = quantity;
        if (quantity == 0) {
            if (existing == live.end()) throw std::runtime_error("attempted to evict an unknown depth level");
            payload.order_id = existing->second.id;
            apply_event(hft::MarketEventKind::Delete, payload);
            live.erase(existing);
            return;
        }
        payload.order_id = ++last_id_;
        if (existing == live.end()) {
            apply_event(hft::MarketEventKind::Add, payload);
            live.emplace(tick_price, Aggregate{payload.order_id, quantity});
        } else {
            payload.target_order_id = existing->second.id;
            apply_event(hft::MarketEventKind::Replace, payload);
            existing->second = {payload.order_id, quantity};
        }
    }

    std::vector<std::uint32_t> prices_;
    hft::OrderBook book_;
    std::array<std::unordered_map<std::uint32_t, Aggregate>, 2> levels_;
    std::uint64_t last_id_{};
};

void verify(const char* messages50, const char* depth50, const char* messages30, const char* depth30,
            std::uint64_t& row) {
    ObservableBook book(index_prices(messages50, depth50));
    Sample source(messages50, depth50, source_depth);
    Sample reference(messages30, depth30, 30);
    if (!source.next() || !reference.next()) throw std::runtime_error("empty LOBSTER sample pair");

    book.seed(source.book);
    auto prior = source.book;
    bool have_reference = true;
    std::uint64_t aligned_checkpoints = 0;
    std::uint64_t aligned_updates = 0;
    std::array<std::uint64_t, 8> checked_types{};
    while (true) {
        row = source.rows;
        const auto actual = book.project();
        book.compare(actual, source, target_depth);
        if (have_reference && reference.event.time < source.event.time)
            throw std::runtime_error("requested L30 event has no matching L50 event");
        if (have_reference && reference.event == source.event) {
            book.compare(actual, reference, target_depth);
            if (row == 1) ++aligned_checkpoints;
            else ++aligned_updates;
            have_reference = reference.next();
        }
        if (row > 1) book.restore_boundary(actual, source, prior);
        prior = source.book;
        if (!source.next()) break;
        row = source.rows;
        book.apply(source.event, prior);
        ++checked_types[source.event.type];
    }
    if (have_reference || aligned_updates == 0)
        throw std::runtime_error("L30 event sequence not fully aligned");
    std::cout << "lobster_depth source_rows=" << source.rows << " checked_l50_updates=" << source.rows - 1
              << " checked_l30_updates=" << aligned_updates << " aligned_seed_rows=" << aligned_checkpoints
              << " ranks_per_side=" << target_depth << " boundary_entries=" << book.boundary_entries
              << " outside_display_reductions=" << book.outside_reductions;
    for (std::size_t type = 1; type < checked_types.size(); ++type)
        std::cout << " type_" << type << '=' << checked_types[type];
    std::cout << '\n';
}

} // namespace

int main(int argc, char** argv) {
    if (argc != 5) {
        std::cerr << "usage: verify_lobster_depth MESSAGE_50.csv ORDERBOOK_50.csv MESSAGE_30.csv ORDERBOOK_30.csv\n";
        return 2;
    }
    std::uint64_t row = 0;
    try {
        verify(argv[1], argv[2], argv[3], argv[4], row);
    } catch (const std::exception& error) {
        std::cerr << "LOBSTER verification failed near L50 row " << row << ": " << error.what() << '\n';
        return 1;
    }
}
