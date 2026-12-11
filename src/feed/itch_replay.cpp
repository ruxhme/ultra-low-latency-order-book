#include "hft/feed/itch_replay.hpp"

#include "hft/feed/itch.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <unordered_set>
#include <vector>

namespace hft::feed {
namespace {

struct ReplayContext {
    const ItchReplayConfig* config{};
    std::span<const std::uint32_t> prices{};
    ItchReplayObserver observer{};
    ItchReplayResult result{};
    std::optional<OrderBook> book{};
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

struct PriceScan {
    std::string_view symbol;
    std::unordered_set<std::uint32_t> prices;
    std::uint16_t locate{};
    ItchReplayStatus failure{ItchReplayStatus::Complete};
};

bool collect_price(void* opaque, std::span<const std::byte> message) noexcept {
    auto& scan = *static_cast<PriceScan*>(opaque);
    const auto type = message.front();
    if (type == std::byte{'R'} && stock_directory_matches(message, scan.symbol)) {
        const auto locate = stock_locate(message);
        if (locate == 0 || (scan.locate != 0 && scan.locate != locate)) {
            scan.failure = ItchReplayStatus::MalformedMessage;
            return false;
        }
        scan.locate = locate;
        return true;
    }
    if ((type != std::byte{'A'} && type != std::byte{'F'} && type != std::byte{'U'}) ||
        scan.locate == 0 || message.size() < 3U || stock_locate(message) != scan.locate)
        return true;
    const auto decoded = itch::decode(message);
    if (decoded.status != itch::DecodeStatus::Decoded) {
        scan.failure = ItchReplayStatus::MalformedMessage;
        return false;
    }
    try {
        scan.prices.insert(normalized_order_payload(decoded.event).price_units);
        return true;
    } catch (...) {
        scan.failure = ItchReplayStatus::BookConstructionFailed;
        return false;
    }
}

bool map_price(std::span<const std::uint32_t> prices, MarketEvent& event) noexcept {
    auto order = normalized_order_payload(event);
    const auto level = std::lower_bound(prices.begin(), prices.end(), order.price_units);
    if (order.price_units == 0 || level == prices.end() || *level != order.price_units)
        return false;
    order.price_units = static_cast<std::uint32_t>(level - prices.begin()) + 1U;
    set_normalized_order_payload(event, order);
    return true;
}

BookSnapshot replay_snapshot(const ReplayContext& context) noexcept {
    if (!context.book.has_value()) return {};
    auto snapshot = context.book->snapshot();
    if (context.config->compact_prices) {
        if (snapshot.best_bid.present)
            snapshot.best_bid.price_ticks = context.prices[snapshot.best_bid.price_ticks - 1U];
        if (snapshot.best_ask.present)
            snapshot.best_ask.price_ticks = context.prices[snapshot.best_ask.price_ticks - 1U];
    }
    return snapshot;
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
        if (locate == 0 || (context.book.has_value() &&
                           context.result.stock_locate != locate)) {
            context.result.status = ItchReplayStatus::MalformedMessage;
            context.result.failure_message = message_number;
            return false;
        }
        context.result.stock_locate = locate;
        if (!context.book.has_value()) {
            try {
                const auto& config = *context.config;
                const auto ceiling = config.compact_prices
                    ? std::max<std::size_t>(1, context.prices.size()) : config.maximum_price_ticks;
                context.book.emplace(OrderBookConfig{
                    1, ceiling, config.maximum_live_orders, locate,
                    config.compact_prices ? 1U : config.price_units_per_tick});
            } catch (...) {
                context.result.status = ItchReplayStatus::BookConstructionFailed;
                context.result.failure_message = message_number;
                return false;
            }
        }
    }

    bool book_mutation = false;
    if (context.book.has_value() && inspected.instrument_id == context.result.stock_locate &&
        inspected.kind != MarketEventKind::Administrative) {
        ++context.result.instrument_events;
        auto event = itch::decode(message).event;
        event.sequence = message_number;
        const bool needs_price = context.config->compact_prices &&
            (event.kind == MarketEventKind::Add || event.kind == MarketEventKind::Replace);
        if ((needs_price && !map_price(context.prices, event)) ||
            !context.book->apply_market_event(event)) {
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
    std::vector<std::uint32_t> indexed_prices;
    if (config.compact_prices) {
        const auto started = std::chrono::steady_clock::now();
        const auto beginning = input.tellg();
        if (beginning == std::istream::pos_type(-1))
            return {ItchReplayStatus::PriceIndexNeedsSeekableInput};
        PriceScan scan{config.symbol, {}, 0, ItchReplayStatus::Complete};
        const auto indexed = read_binary_file_buffered(input, collect_price, &scan);
        if (scan.failure != ItchReplayStatus::Complete ||
            (indexed.status != BinaryFileStatus::EndOfSession &&
             indexed.status != BinaryFileStatus::MissingEndOfSession)) {
            context.result.status = scan.failure == ItchReplayStatus::Complete
                ? ItchReplayStatus::BinaryFileError : scan.failure;
            context.result.binary_file_status = indexed.status;
            context.result.messages = indexed.messages;
            context.result.bytes_read = indexed.bytes_read;
            context.result.failure_message = indexed.messages;
            return context.result;
        }
        try {
            indexed_prices.assign(scan.prices.begin(), scan.prices.end());
            std::sort(indexed_prices.begin(), indexed_prices.end());
        } catch (...) {
            return {ItchReplayStatus::BookConstructionFailed};
        }
        input.clear();
        input.seekg(beginning);
        if (!input) return {ItchReplayStatus::PriceIndexNeedsSeekableInput};
        context.prices = indexed_prices;
        context.result.indexed_prices = indexed_prices.size();
        if (!indexed_prices.empty()) {
            context.result.lowest_price_units = indexed_prices.front();
            context.result.highest_price_units = indexed_prices.back();
        }
        context.result.price_index_seconds = std::chrono::duration<double>(
            std::chrono::steady_clock::now() - started).count();
    }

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
    if (!config.symbol.empty() && !context.book.has_value()) {
        context.result.status = ItchReplayStatus::SymbolNotFound;
        return context.result;
    }
    if (context.book.has_value()) {
        context.result.has_book = true;
        context.result.book = replay_snapshot(context);
    }
    context.result.status = ItchReplayStatus::Complete;
    return context.result;
}

} // namespace hft::feed
