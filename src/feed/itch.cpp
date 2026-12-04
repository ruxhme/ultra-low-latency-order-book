#include "hft/feed/itch.hpp"

#include <algorithm>
#include <bit>
#include <cstdint>
#include <span>

namespace hft::feed::itch {
namespace {

constexpr std::size_t common_header_size = 11;
constexpr std::size_t maximum_payload_size = 40;

std::uint64_t read_be(std::span<const std::byte> bytes, std::size_t offset,
                      std::size_t width) noexcept {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i < width; ++i)
        value = (value << 8U) | std::to_integer<std::uint8_t>(bytes[offset + i]);
    return value;
}

std::size_t expected_size(char type) noexcept {
    switch (type) {
    case 'S': return 12;
    case 'R': return 39;
    case 'H': return 25;
    case 'Y': return 20;
    case 'L': return 26;
    case 'V': return 35;
    case 'W': return 12;
    case 'K': return 28;
    case 'J': return 35;
    case 'h': return 21;
    case 'A': return 36;
    case 'F': return 40;
    case 'E': return 31;
    case 'C': return 36;
    case 'X': return 23;
    case 'D': return 19;
    case 'U': return 35;
    case 'P': return 44;
    case 'Q': return 40;
    case 'B': return 19;
    case 'I': return 50;
    case 'N': return 20;
    case 'O': return 48;
    default: return 0;
    }
}

MarketEventKind event_kind(char type) noexcept {
    switch (type) {
    case 'A': case 'F': return MarketEventKind::Add;
    case 'E': case 'C': return MarketEventKind::Execute;
    case 'X': return MarketEventKind::Cancel;
    case 'D': return MarketEventKind::Delete;
    case 'U': return MarketEventKind::Replace;
    case 'P': case 'Q': case 'B': return MarketEventKind::Trade;
    default: return MarketEventKind::Administrative;
    }
}

bool valid_side(char value) noexcept { return value == 'B' || value == 'S'; }

} // namespace

DecodeResult decode(std::span<const std::byte> message) noexcept {
    if (message.empty()) return {};
    const auto type = std::to_integer<char>(message[0]);
    const auto wire_size = expected_size(type);
    if (wire_size == 0) return {DecodeStatus::Ignored, {}};
    if (message.size() != wire_size || wire_size < common_header_size ||
        wire_size - common_header_size > maximum_payload_size)
        return {};

    MarketEvent event{};
    event.message_type = static_cast<std::uint8_t>(type);
    event.kind = event_kind(type);
    event.instrument_id = static_cast<std::uint32_t>(read_be(message, 1, 2));
    event.timestamp_ns = read_be(message, 5, 6);
    event.payload_size = static_cast<std::uint8_t>(message.size() - common_header_size);

    if (type != 'A' && type != 'F' && type != 'E' && type != 'C' && type != 'X' &&
        type != 'D' && type != 'U') {
        std::copy(message.begin() + static_cast<std::ptrdiff_t>(common_header_size),
                  message.end(), event.payload.begin());
        return {DecodeStatus::Decoded, event};
    }

    MarketOrderPayload order{};
    switch (type) {
    case 'A':
    case 'F': {
        const auto side = std::to_integer<char>(message[19]);
        order.order_id = read_be(message, 11, 8);
        order.side = side == 'B' ? Side::Buy : Side::Sell;
        order.quantity = static_cast<std::uint32_t>(read_be(message, 20, 4));
        order.price_units = static_cast<std::uint32_t>(read_be(message, 32, 4));
        if (type == 'F')
            order.market_participant_id = static_cast<std::uint32_t>(read_be(message, 36, 4));
        if (!valid_side(side) || order.quantity == 0) return {};
        break;
    }
    case 'E':
    case 'C': {
        order.order_id = read_be(message, 11, 8);
        order.quantity = static_cast<std::uint32_t>(read_be(message, 19, 4));
        order.match_id = read_be(message, 23, 8);
        if (type == 'C') {
            const auto printable = std::to_integer<char>(message[31]);
            if (printable != 'Y' && printable != 'N') return {};
            order.flags = printable == 'Y' ? 1U : 0U;
            order.price_units = static_cast<std::uint32_t>(read_be(message, 32, 4));
        }
        if (order.quantity == 0) return {};
        break;
    }
    case 'X':
        order.order_id = read_be(message, 11, 8);
        order.quantity = static_cast<std::uint32_t>(read_be(message, 19, 4));
        if (order.quantity == 0) return {};
        break;
    case 'D':
        order.order_id = read_be(message, 11, 8);
        break;
    case 'U':
        order.target_order_id = read_be(message, 11, 8);
        order.order_id = read_be(message, 19, 8);
        order.quantity = static_cast<std::uint32_t>(read_be(message, 27, 4));
        order.price_units = static_cast<std::uint32_t>(read_be(message, 31, 4));
        if (order.quantity == 0) return {};
        break;
    default:
        return {};
    }
    set_normalized_order_payload(event, order);
    return {DecodeStatus::Decoded, event};
}

} // namespace hft::feed::itch
