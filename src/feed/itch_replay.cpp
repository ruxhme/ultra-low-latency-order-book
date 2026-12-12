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

struct ReplayContext {
    const ItchReplayConfig* config{};
    std::unordered_set<std::uint32_t> prices{};
    ItchReplayObserver observer{};
    ItchReplayResult result{};
    std::optional<OrderBook> book{};
    std::optional<SparseReplayBook> sparse_book{};

    bool has_book() const noexcept { return book.has_value() || sparse_book.has_value(); }
    bool starts_with_itch_open{};
    bool ends_with_itch_close{};
    bool data_after_itch_close{};
};

std::uint16_t stock_locate(std::span<const std::byte> message) noexcept {
    const auto high = std::to_integer<std::uint16_t>(message[1]);
    const auto low = std::to_integer<std::uint16_t>(message[2]);
    return static_cast<std::uint16_t>((high << 8U) | low);
}

char uppercase_ascii(char value) noexcept {
    if (value >= 'a' && value <= 'z') return static_cast<char>(value - ('a' - 'A'));
    return value;
}

bool stock_directory_matches(std::span<const std::byte> message,
                              std::string_view symbol) noexcept {
    if (message.size() != 39U || message[0] != std::byte{'R'}) return false;
    constexpr std::size_t symbol_offset = 11;
    constexpr std::size_t symbol_width = 8;
    std::size_t symbol_length = symbol_width;
    while (symbol_length > 0 && message[symbol_offset + symbol_length - 1U] == std::byte{' '})
        --symbol_length;
    if (symbol_length != symbol.size()) return false;
    for (std::size_t index = 0; index < symbol_length; ++index) {
        const auto byte = std::to_integer<unsigned char>(message[symbol_offset + index]);
        if (uppercase_ascii(static_cast<char>(byte)) != uppercase_ascii(symbol[index]))
            return false;
    }
    return true;
}

BookSnapshot replay_snapshot(const ReplayContext& context) noexcept {
    if (context.sparse_book) return context.sparse_book->snapshot();
    return context.book ? context.book->snapshot() : BookSnapshot{};
}

bool replay_message(void* opaque, std::span<const std::byte> message) noexcept {
    auto& context = *static_cast<ReplayContext*>(opaque);
    const auto message_number = ++context.result.messages;
    if (context.ends_with_itch_close) context.data_after_itch_close = true;
    context.ends_with_itch_close = false;
    const auto inspected = itch::inspect(message);
    if (inspected.status == itch::DecodeStatus::Malformed) {
        context.result.status = ItchReplayStatus::MalformedMessage;
        context.result.failure_message = message_number;
        return false;
    }
    if (inspected.status == itch::DecodeStatus::Ignored) {
        ++context.result.unknown_type_messages;
        return true;
    }
    ++context.result.decoded_messages;

    const bool system_event = inspected.message_type == 'S' && inspected.instrument_id == 0;
    if (system_event) {
        const auto system_code = message[11];
        context.starts_with_itch_open |= message_number == 1 && system_code == std::byte{'O'};
        context.ends_with_itch_close = system_code == std::byte{'C'};
    }

    if (inspected.message_type == 'R' && !context.config->symbol.empty() &&
        stock_directory_matches(message, context.config->symbol)) {
        const auto locate = stock_locate(message);
        if (locate == 0 || (context.has_book() &&
                           context.result.stock_locate != locate)) {
            context.result.status = ItchReplayStatus::MalformedMessage;
            context.result.failure_message = message_number;
            return false;
        }
        context.result.stock_locate = locate;
        if (!context.has_book()) {
            try {
                const auto& config = *context.config;
                if (config.compact_prices)
                    context.sparse_book.emplace(config.maximum_live_orders);
                else
                    context.book.emplace(OrderBookConfig{
                        1, config.maximum_price_ticks, config.maximum_live_orders, locate,
                        config.price_units_per_tick});
            } catch (...) {
                context.result.status = ItchReplayStatus::BookConstructionFailed;
                context.result.failure_message = message_number;
                return false;
            }
        }
    }

    bool book_mutation = false;
    if (context.has_book() && inspected.instrument_id == context.result.stock_locate &&
        inspected.kind != MarketEventKind::Administrative) {
        ++context.result.instrument_events;
        auto event = itch::decode(message).event;
        event.sequence = message_number;
        bool applied = false;
        try {
            if (context.sparse_book) {
                applied = context.sparse_book->apply(event);
                if (applied && (event.kind == MarketEventKind::Add ||
                                event.kind == MarketEventKind::Replace)) {
                    const auto price = normalized_order_payload(event).price_units;
                    if (context.prices.insert(price).second) {
                        auto& result = context.result;
                        if (result.indexed_prices == 0 || price < result.lowest_price_units)
                            result.lowest_price_units = price;
                        result.highest_price_units = std::max(result.highest_price_units, price);
                        ++result.indexed_prices;
                    }
                }
            } else {
                applied = context.book->apply_market_event(event);
            }
        } catch (...) {
            context.result.status = ItchReplayStatus::BookAllocationFailed;
            context.result.failure_message = message_number;
            return false;
        }
        if (!applied) {
            context.result.status = ItchReplayStatus::BookInconsistent;
            context.result.failure_message = message_number;
            return false;
        }
        ++context.result.book_events;
        book_mutation = event.kind != MarketEventKind::Trade;
    }
    if (context.observer.on_snapshot != nullptr && (system_event || book_mutation) &&
        !context.observer.on_snapshot(context.observer.context, message_number, message,
                                      replay_snapshot(context))) {
        context.result.status = ItchReplayStatus::ObserverRejected;
        context.result.failure_message = message_number;
        return false;
    }
    return true;
}

} // namespace

ItchReplayResult replay_itch_binary_file(std::istream& input,
                                         const ItchReplayConfig& config,
                                         ItchReplayObserver observer) noexcept {
    if ((!config.symbol.empty() &&
         (config.symbol.size() > 8U || config.maximum_live_orders == 0U ||
          (config.compact_prices ? config.price_units_per_tick != 0U :
           (config.price_units_per_tick == 0U || config.maximum_price_ticks == 0U)))) ||
        (config.symbol.empty() && (config.price_units_per_tick != 0U || config.compact_prices)))
        return {ItchReplayStatus::InvalidConfiguration};

    ReplayContext context{};
    context.config = &config;
    context.observer = observer;
    const auto read_records = config.compact_prices ? read_binary_file_buffered : read_binary_file;
    const auto binary = read_records(input, replay_message, &context);
    context.result.binary_file_status = binary.status;
    context.result.messages = binary.messages;
    context.result.bytes_read = binary.bytes_read;
    if (binary.status == BinaryFileStatus::HandlerStopped)
        return context.result;
    // Nasdaq's archived ITCH captures may end directly after End of Messages.
    // Accept clean EOF in that case only when the stream starts and ends with
    // the ITCH session markers. Keep the generic BinaryFILE reader strict.
    const bool complete_itch_archive = binary.status == BinaryFileStatus::MissingEndOfSession &&
        context.starts_with_itch_open && context.ends_with_itch_close && !context.data_after_itch_close;
    if (binary.status != BinaryFileStatus::EndOfSession && !complete_itch_archive) {
        context.result.status = ItchReplayStatus::BinaryFileError;
        return context.result;
    }
    if (!config.symbol.empty() && !context.has_book()) {
        context.result.status = ItchReplayStatus::SymbolNotFound;
        return context.result;
    }
    if (context.has_book()) {
        context.result.has_book = true;
        context.result.book = replay_snapshot(context);
    }
    context.result.status = ItchReplayStatus::Complete;
    return context.result;
}

} // namespace hft::feed
