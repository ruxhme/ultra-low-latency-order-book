#include "hft/feed/itch.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <span>

namespace hft::feed::itch {
namespace {

constexpr std::size_t common_header_size = 11;

struct Layout {
    std::uint8_t size{};
    MarketEventKind kind{MarketEventKind::Administrative};
    std::uint8_t quantity_offset{};
};

constexpr auto layouts = [] {
    std::array<Layout, 256> table{};
    table['S'] = {12};
    table['R'] = {39};
    table['H'] = {25};
    table['Y'] = {20};
    table['L'] = {26};
    table['V'] = {35};
    table['W'] = {12};
    table['K'] = {28};
    table['J'] = {35};
    table['h'] = {21};
    table['A'] = {36, MarketEventKind::Add, 20};
    table['F'] = {40, MarketEventKind::Add, 20};
    table['E'] = {31, MarketEventKind::Execute, 19};
    table['C'] = {36, MarketEventKind::Execute, 19};
    table['X'] = {23, MarketEventKind::Cancel, 19};
    table['D'] = {19, MarketEventKind::Delete};
    table['U'] = {35, MarketEventKind::Replace, 27};
    table['P'] = {44, MarketEventKind::Trade};
    table['Q'] = {40, MarketEventKind::Trade};
    table['B'] = {19, MarketEventKind::Trade};
    table['I'] = {50};
    table['N'] = {20};
    table['O'] = {48};
    return table;
}();

std::uint64_t read_be(std::span<const std::byte> bytes, std::size_t offset,
                      std::size_t width) noexcept {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i < width; ++i)
        value = (value << 8U) | std::to_integer<std::uint8_t>(bytes[offset + i]);
    return value;
}

bool valid_side(char value) noexcept { return value == 'B' || value == 'S'; }

struct ValidatedMessage {
    InspectResult routing{};
    std::uint32_t quantity{};
};

ValidatedMessage validate(std::span<const std::byte> message) noexcept {
    if (message.empty()) return {};
    const auto type = std::to_integer<std::uint8_t>(message.front());
    const auto layout = layouts[type];
    if (layout.size == 0U) return {{DecodeStatus::Ignored}};
    if (message.size() != layout.size) return {};
    std::uint32_t quantity = 0;
    if (layout.quantity_offset != 0U) {
        quantity = static_cast<std::uint32_t>(read_be(message, layout.quantity_offset, 4));
        if (quantity == 0U) return {};
    }
    if (layout.kind == MarketEventKind::Add && !valid_side(std::to_integer<char>(message[19])))
        return {};
    if (type == 'C' && message[31] != std::byte{'Y'} && message[31] != std::byte{'N'})
        return {};
    return {{DecodeStatus::Decoded, static_cast<std::uint16_t>(read_be(message, 1, 2)),
             type, layout.kind}, quantity};
}

} // namespace

InspectResult inspect(std::span<const std::byte> message) noexcept {
    return validate(message).routing;
}

DecodeResult decode(std::span<const std::byte> message) noexcept {
    const auto validated = validate(message);
    const auto& inspected = validated.routing;
    if (inspected.status != DecodeStatus::Decoded) return {inspected.status, {}};

    const auto type = inspected.message_type;
    MarketEvent event{};
    event.message_type = type;
    event.kind = inspected.kind;
    event.instrument_id = inspected.instrument_id;
    event.timestamp_ns = read_be(message, 5, 6);
    event.payload_size = static_cast<std::uint8_t>(message.size() - common_header_size);

    if (type != 'A' && type != 'F' && type != 'E' && type != 'C' && type != 'X' &&
        type != 'D' && type != 'U') {
        std::copy(message.begin() + static_cast<std::ptrdiff_t>(common_header_size),
                  message.end(), event.payload.begin());
        return {DecodeStatus::Decoded, event};
    }

    MarketOrderPayload order{};
    order.quantity = validated.quantity;
    switch (type) {
    case 'A':
    case 'F': {
        const auto side = std::to_integer<char>(message[19]);
        order.order_id = read_be(message, 11, 8);
        order.side = side == 'B' ? Side::Buy : Side::Sell;
        order.price_units = static_cast<std::uint32_t>(read_be(message, 32, 4));
        if (type == 'F')
            order.market_participant_id = static_cast<std::uint32_t>(read_be(message, 36, 4));
        break;
    }
    case 'E':
    case 'C': {
        order.order_id = read_be(message, 11, 8);
        order.match_id = read_be(message, 23, 8);
        if (type == 'C') {
            const auto printable = std::to_integer<char>(message[31]);
            order.flags = printable == 'Y' ? 1U : 0U;
            order.price_units = static_cast<std::uint32_t>(read_be(message, 32, 4));
        }
        break;
    }
    case 'X':
        order.order_id = read_be(message, 11, 8);
        break;
    case 'D':
        order.order_id = read_be(message, 11, 8);
        break;
    case 'U':
        order.target_order_id = read_be(message, 11, 8);
        order.order_id = read_be(message, 19, 8);
        order.price_units = static_cast<std::uint32_t>(read_be(message, 31, 4));
        break;
    default:
        return {};
    }
    set_normalized_order_payload(event, order);
    return {DecodeStatus::Decoded, event};
}

} // namespace hft::feed::itch
