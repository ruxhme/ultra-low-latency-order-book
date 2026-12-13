#include "hft/feed/itch_replay.hpp"

#include "hft/feed/itch.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <unordered_set>
#include <map>
#include <stdexcept>
#include <unordered_map>
#include <vector>

namespace hft::feed {
namespace {

// This offline mirror creates a level only when a price has resting orders.
// Each live order holds a stable iterator into its side's ordered price levels.
class SparseReplayBook {
public:
    explicit SparseReplayBook(std::size_t capacity) : capacity_(capacity) {
        if (capacity >= UINT32_MAX) throw std::invalid_argument("book capacity is too large");
        orders_.reserve(capacity);
    }

    bool apply(const MarketEvent& event) {
        if (event.kind == MarketEventKind::Trade) return true;
        const auto order = normalized_order_payload(event);
        switch (event.kind) {
        case MarketEventKind::Add:
            return orders_.size() < capacity_ && add(order, order.side);
        case MarketEventKind::Replace: {
            const auto old = orders_.find(order.target_order_id);
            if (old == orders_.end() || !add(order, old->second.side)) return false;
            // Inserting a replacement can rehash the order table.
            const auto replaced = orders_.find(order.target_order_id);
            reduce(replaced, replaced->second.quantity);
            return true;
        }
        case MarketEventKind::Execute:
        case MarketEventKind::Cancel:
        case MarketEventKind::Delete: {
            const auto resting = orders_.find(order.order_id);
            if (resting == orders_.end()) return false;
            const auto quantity = event.kind == MarketEventKind::Delete
                ? resting->second.quantity : order.quantity;
            if (quantity == 0 || quantity > resting->second.quantity) return false;
            reduce(resting, quantity);
            return true;
        }
        default:
            return false;
        }
    }

    BookSnapshot snapshot() const noexcept {
        BookSnapshot result{};
        result.live_orders = orders_.size();
        if (!bids_.empty()) result.best_bid = level_snapshot(*bids_.rbegin());
        if (!asks_.empty()) result.best_ask = level_snapshot(*asks_.begin());
        return result;
    }

private:
    struct Level {
        std::uint64_t quantity{};
        std::uint32_t orders{};
    };
    using Levels = std::map<std::uint32_t, Level>;
    struct RestingOrder {
        Side side;
        std::uint32_t quantity;
        Levels::iterator level;
    };
    using Orders = std::unordered_map<std::uint64_t, RestingOrder>;

    Levels& levels(Side side) noexcept { return side == Side::Buy ? bids_ : asks_; }

    bool add(const MarketOrderPayload& order, Side side) {
        if (order.price_units == 0 || order.quantity == 0 || orders_.contains(order.order_id))
            return false;
        auto& side_levels = levels(side);
        const auto [level, created] = side_levels.try_emplace(order.price_units);
        try {
            orders_.emplace(order.order_id, RestingOrder{side, order.quantity, level});
        } catch (...) {
            if (created) side_levels.erase(level);
            throw;
        }
        level->second.quantity += order.quantity;
        ++level->second.orders;
        return true;
    }

    void reduce(Orders::iterator order, std::uint32_t quantity) noexcept {
        auto& resting = order->second;
        auto& level = resting.level->second;
        resting.quantity -= quantity;
        level.quantity -= quantity;
        if (resting.quantity == 0) {
            if (--level.orders == 0) levels(resting.side).erase(resting.level);
            orders_.erase(order);
        }
    }

    static LevelSnapshot level_snapshot(const Levels::value_type& level) noexcept {
        return {true, level.first, level.second.quantity, level.second.orders};
    }

    std::size_t capacity_;
    Levels bids_;
    Levels asks_;
    Orders orders_;
};

struct ReplayBook {
    std::unordered_set<std::uint32_t> prices{};
    std::optional<OrderBook> dense{};
    std::optional<SparseReplayBook> sparse{};

    BookSnapshot snapshot() const noexcept {
        if (sparse) return sparse->snapshot();
        return dense ? dense->snapshot() : BookSnapshot{};
    }

    bool apply(const MarketEvent& event, ItchReplayBookResult& result) {
        if (dense) return dense->apply_market_event(event);
        if (!sparse->apply(event)) return false;
        if (event.kind == MarketEventKind::Add || event.kind == MarketEventKind::Replace) {
            const auto price = normalized_order_payload(event).price_units;
            if (prices.insert(price).second) {
                if (result.indexed_prices == 0 || price < result.lowest_price_units)
                    result.lowest_price_units = price;
                result.highest_price_units = std::max(result.highest_price_units, price);
                ++result.indexed_prices;
            }
        }
        return true;
    }
};

struct ReplayContext {
    std::span<const ItchReplayConfig> configs{};
    std::span<ItchReplayBookResult> results{};
    std::vector<ReplayBook> books{};
    // Zero means unselected. Other entries are one-based book slots.
    std::vector<std::uint16_t> by_locate{};
    std::unordered_map<std::uint64_t, std::size_t> by_symbol{};
    ItchReplayBooksObserver observer{};
    ItchReplaySessionResult result{};
    bool starts_with_itch_open{};
    bool ends_with_itch_close{};
    bool data_after_itch_close{};

    bool fail(ItchReplayStatus status, std::size_t book = no_replay_book) noexcept {
        result.status = status;
        result.failure_message = result.messages;
        result.failure_book = book;
        return false;
    }
};

std::uint64_t symbol_key(std::string_view symbol) noexcept {
    std::uint64_t key = 0;
    for (const auto value : symbol) {
        const auto ch = value >= 'a' && value <= 'z' ? value - ('a' - 'A') : value;
        key = (key << 8U) | static_cast<unsigned char>(ch);
    }
    return key;
}

bool register_symbol(ReplayContext& context, std::span<const std::byte> message,
                     std::uint16_t locate) {
    auto symbol = std::string_view(reinterpret_cast<const char*>(message.data() + 11), 8);
    while (!symbol.empty() && symbol.back() == ' ') symbol.remove_suffix(1);
    if (symbol.find('\0') != std::string_view::npos) return true;
    const auto selected = context.by_symbol.find(symbol_key(symbol));
    if (selected == context.by_symbol.end()) return true;

    const auto index = selected->second;
    auto& result = context.results[index];
    const auto slot = static_cast<std::uint16_t>(index + 1U);
    if (locate == 0 || (result.stock_locate != 0 && result.stock_locate != locate) ||
        (context.by_locate[locate] != 0 && context.by_locate[locate] != slot))
        return context.fail(ItchReplayStatus::MalformedMessage, index);
    if (result.stock_locate != 0) return true;

    const auto& config = context.configs[index];
    auto& book = context.books[index];
    try {
        if (config.compact_prices)
            book.sparse.emplace(config.maximum_live_orders);
        else
            book.dense.emplace(OrderBookConfig{
                1, config.maximum_price_ticks, config.maximum_live_orders, locate,
                config.price_units_per_tick});
    } catch (...) {
        return context.fail(ItchReplayStatus::BookConstructionFailed, index);
    }
    result.stock_locate = locate;
    context.by_locate[locate] = slot;
    return true;
}

bool observe_book(ReplayContext& context, std::size_t index,
                  std::span<const std::byte> message, const BookSnapshot& snapshot) noexcept {
    if (context.observer.on_snapshot(context.observer.context, index, context.result.messages,
                                     message, snapshot))
        return true;
    return context.fail(ItchReplayStatus::ObserverRejected, index);
}

bool replay_message(void* opaque, std::span<const std::byte> message) noexcept {
    auto& context = *static_cast<ReplayContext*>(opaque);
    const auto message_number = ++context.result.messages;
    if (context.ends_with_itch_close) context.data_after_itch_close = true;
    context.ends_with_itch_close = false;
    const auto inspected = itch::inspect(message);
    if (inspected.status == itch::DecodeStatus::Malformed)
        return context.fail(ItchReplayStatus::MalformedMessage);
    if (inspected.status == itch::DecodeStatus::Ignored) {
        ++context.result.unknown_type_messages;
        return true;
    }
    ++context.result.decoded_messages;

    if (inspected.message_type == 'S' && inspected.instrument_id == 0) {
        const auto system_code = message[11];
        context.starts_with_itch_open |= message_number == 1 && system_code == std::byte{'O'};
        context.ends_with_itch_close = system_code == std::byte{'C'};
        if (context.observer.on_snapshot != nullptr) {
            if (context.books.empty()) return observe_book(context, no_replay_book, message, {});
            for (std::size_t index = 0; index < context.books.size(); ++index) {
                if (!observe_book(context, index, message, context.books[index].snapshot()))
                    return false;
            }
        }
        return true;
    }

    if (context.by_locate.empty()) return true;
    if (inspected.message_type == 'R')
        return register_symbol(context, message, inspected.instrument_id);
    const auto slot = context.by_locate[inspected.instrument_id];
    if (slot == 0 || inspected.kind == MarketEventKind::Administrative) return true;

    const std::size_t index = slot - 1U;
    auto& result = context.results[index];
    auto& book = context.books[index];
    ++result.instrument_events;
    auto event = itch::decode(message).event;
    event.sequence = message_number;
    try {
        if (!book.apply(event, result))
            return context.fail(ItchReplayStatus::BookInconsistent, index);
    } catch (...) {
        return context.fail(ItchReplayStatus::BookAllocationFailed, index);
    }
    ++result.book_events;
    if (context.observer.on_snapshot != nullptr && event.kind != MarketEventKind::Trade)
        return observe_book(context, index, message, book.snapshot());
    return true;
}

bool valid_replay_config(const ItchReplayConfig& config) noexcept {
    if (config.symbol.empty() || config.symbol.size() > 8 || config.symbol.back() == ' ' ||
        config.symbol.find('\0') != std::string_view::npos || config.maximum_live_orders == 0)
        return false;
    if (config.compact_prices) return config.price_units_per_tick == 0;
    return config.price_units_per_tick != 0 && config.maximum_price_ticks != 0;
}

bool adapt_observer(void* opaque, std::size_t, std::uint64_t record,
                    std::span<const std::byte> message, const BookSnapshot& book) noexcept {
    const auto& observer = *static_cast<ItchReplayObserver*>(opaque);
    return observer.on_snapshot(observer.context, record, message, book);
}

} // namespace

ItchReplaySessionResult replay_itch_books(std::istream& input,
                                        std::span<const ItchReplayConfig> configs,
                                        std::span<ItchReplayBookResult> results,
                                        ItchReplayBooksObserver observer) noexcept {
    if (configs.size() != results.size() || configs.size() > UINT16_MAX)
        return {ItchReplayStatus::InvalidConfiguration};
    for (auto& result : results) result = {};

    ReplayContext context{};
    context.configs = configs;
    context.results = results;
    context.observer = observer;
    bool buffered = false;
    try {
        for (std::size_t index = 0; index < configs.size(); ++index) {
            const auto& config = configs[index];
            if (!valid_replay_config(config) ||
                !context.by_symbol.emplace(symbol_key(config.symbol), index).second) {
                context.fail(ItchReplayStatus::InvalidConfiguration, index);
                return context.result;
            }
            buffered |= config.compact_prices;
        }
        if (!configs.empty()) {
            context.by_locate.resize(static_cast<std::size_t>(UINT16_MAX) + 1U);
            context.books.resize(configs.size());
        }
    } catch (...) {
        return {ItchReplayStatus::BookConstructionFailed};
    }

    const auto read_records = buffered ? read_binary_file_buffered : read_binary_file;
    const auto binary = read_records(input, replay_message, &context);
    auto& result = context.result;
    result.binary_file_status = binary.status;
    result.messages = binary.messages;
    result.bytes_read = binary.bytes_read;
    if (binary.status == BinaryFileStatus::HandlerStopped) return result;
    // Some public Nasdaq archives end at the ITCH End of Messages record.
    const bool complete_itch_archive = binary.status == BinaryFileStatus::MissingEndOfSession &&
        context.starts_with_itch_open && context.ends_with_itch_close && !context.data_after_itch_close;
    if (binary.status != BinaryFileStatus::EndOfSession && !complete_itch_archive) {
        result.status = ItchReplayStatus::BinaryFileError;
        return result;
    }
    for (std::size_t index = 0; index < results.size(); ++index) {
        if (results[index].stock_locate == 0) {
            result.status = ItchReplayStatus::SymbolNotFound;
            result.failure_book = index;
            return result;
        }
    }
    for (std::size_t index = 0; index < results.size(); ++index) {
        results[index].has_book = true;
        results[index].book = context.books[index].snapshot();
    }
    result.status = ItchReplayStatus::Complete;
    return result;
}

ItchReplayResult replay_itch_binary_file(std::istream& input, const ItchReplayConfig& config,
                                        ItchReplayObserver observer) noexcept {
    ItchReplayResult result{};
    if (config.symbol.empty() && (config.price_units_per_tick != 0 || config.compact_prices)) {
        result.status = ItchReplayStatus::InvalidConfiguration;
        return result;
    }
    const auto size = config.symbol.empty() ? 0U : 1U;
    static_cast<ItchReplaySessionResult&>(result) = replay_itch_books(
        input, {&config, size}, {static_cast<ItchReplayBookResult*>(&result), size},
        {&observer, observer.on_snapshot != nullptr ? adapt_observer : nullptr});
    return result;
}

} // namespace hft::feed
