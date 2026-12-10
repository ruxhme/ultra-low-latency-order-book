#include "hft/feed/itch_replay.hpp"

#include "hft/feed/itch.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>

namespace hft::feed {
namespace {

struct ReplayContext {
    const ItchReplayConfig* config{};
    ItchReplayResult result{};
    std::optional<OrderBook> book{};
    bool starts_with_itch_open{};
    bool ends_with_itch_close{};
    bool data_after_itch_close{};
};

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

bool replay_message(void* opaque, std::span<const std::byte> message) noexcept {
    auto& context = *static_cast<ReplayContext*>(opaque);
    const auto message_number = ++context.result.messages;
    if (context.ends_with_itch_close) context.data_after_itch_close = true;
    context.ends_with_itch_close = false;
    const auto decoded = itch::decode(message);
    if (decoded.status == itch::DecodeStatus::Malformed) {
        context.result.status = ItchReplayStatus::MalformedMessage;
        context.result.failure_message = message_number;
        return false;
    }
    if (decoded.status == itch::DecodeStatus::Ignored) {
        ++context.result.unknown_type_messages;
        return true;
    }
    ++context.result.decoded_messages;

    if (decoded.event.message_type == 'S' && decoded.event.instrument_id == 0) {
        const auto system_code = message[11];
        context.starts_with_itch_open |= message_number == 1 && system_code == std::byte{'O'};
        context.ends_with_itch_close = system_code == std::byte{'C'};
    }

    if (!context.config->symbol.empty() &&
        stock_directory_matches(message, context.config->symbol)) {
        const auto high = std::to_integer<std::uint8_t>(message[1]);
        const auto low = std::to_integer<std::uint8_t>(message[2]);
        const auto locate = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(high) << 8U) | low);
        if (locate == 0 || (context.book.has_value() &&
                           context.result.stock_locate != locate)) {
            context.result.status = ItchReplayStatus::MalformedMessage;
            context.result.failure_message = message_number;
            return false;
        }
        context.result.stock_locate = locate;
        if (!context.book.has_value()) {
            try {
                context.book.emplace(OrderBookConfig{
                    1, context.config->maximum_price_ticks,
                    context.config->maximum_live_orders, locate,
                    context.config->price_units_per_tick});
            } catch (...) {
                context.result.status = ItchReplayStatus::BookConstructionFailed;
                context.result.failure_message = message_number;
                return false;
            }
        }
    }

    if (context.book.has_value() && decoded.event.instrument_id == context.result.stock_locate &&
        decoded.event.kind != MarketEventKind::Administrative) {
        ++context.result.instrument_events;
        auto event = decoded.event;
        event.sequence = message_number;
        if (!context.book->apply_market_event(event)) {
            context.result.status = ItchReplayStatus::BookInconsistent;
            context.result.failure_message = message_number;
            return false;
        }
        ++context.result.book_events;
    }
    return true;
}

} // namespace

ItchReplayResult replay_itch_binary_file(std::istream& input,
                                         const ItchReplayConfig& config) noexcept {
    if ((!config.symbol.empty() &&
         (config.symbol.size() > 8U || config.price_units_per_tick == 0U ||
          config.maximum_price_ticks == 0U || config.maximum_live_orders == 0U)) ||
        (config.symbol.empty() && config.price_units_per_tick != 0U))
        return {ItchReplayStatus::InvalidConfiguration};

    ReplayContext context{};
    context.config = &config;
    const auto binary = read_binary_file(input, replay_message, &context);
    context.result.binary_file_status = binary.status;
    context.result.messages = binary.messages;
    context.result.bytes_read = binary.bytes_read;
    if (context.result.status == ItchReplayStatus::MalformedMessage ||
        context.result.status == ItchReplayStatus::BookConstructionFailed ||
        context.result.status == ItchReplayStatus::BookInconsistent)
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
        context.result.book = context.book->snapshot();
    }
    context.result.status = ItchReplayStatus::Complete;
    return context.result;
}

} // namespace hft::feed
