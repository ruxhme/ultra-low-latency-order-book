#include "hft/feed/itch41.hpp"

#include <array>

namespace hft::feed::itch41 {
namespace {

constexpr std::uint32_t ns_per_second = 1'000'000'000;
constexpr std::uint32_t max_price = 2'000'000'000;

struct Layout {
    std::uint8_t size{};
    std::uint8_t symbol_offset{};
    MarketEventKind kind{MarketEventKind::Administrative};
};

constexpr auto layouts = [] {
    using Kind = MarketEventKind;
    std::array<Layout, 256> table{};
    table['T'] = {5};
    table['S'] = {6};
    table['R'] = {20, 5};
    table['H'] = {19, 5};
    table['Y'] = {14, 5};
    table['L'] = {20, 9};
    table['A'] = {30, 18, Kind::Add};
    table['F'] = {34, 18, Kind::Add};
    table['E'] = {25, 0, Kind::Execute};
    table['C'] = {30, 0, Kind::Execute};
    table['X'] = {17, 0, Kind::Cancel};
    table['D'] = {13, 0, Kind::Delete};
    table['U'] = {29, 0, Kind::Replace};
    table['P'] = {38, 18, Kind::Trade};
    table['Q'] = {34, 13, Kind::Trade};
    table['B'] = {13, 0, Kind::Trade};
    table['I'] = {44, 22};
    table['G'] = {14, 5}; // Retail Price Improvement Indicator before January 2013.
    table['N'] = {14, 5};
    return table;
}();

template <class UInt>
UInt read_be(std::span<const std::byte> payload, std::size_t offset) noexcept {
    UInt value{};
    for (const auto byte : payload.subspan(offset, sizeof(UInt)))
        value = (value << 8U) | std::to_integer<std::uint8_t>(byte);
    return value;
}

bool valid_price(std::uint32_t price) noexcept { return price != 0 && price <= max_price; }

} // namespace

std::optional<Message> Decoder::decode(std::span<const std::byte> payload) noexcept {
    if (payload.empty()) return std::nullopt;
    const auto type = std::to_integer<std::uint8_t>(payload.front());
    const auto layout = layouts[type];
    if (layout.size != payload.size()) return std::nullopt;
    const auto time = read_be<std::uint32_t>(payload, 1);
    Message result{};
    auto& event = result.event;
    event.message_type = type;
    event.kind = layout.kind;
    if (type == 'T') {
        if (time >= 86'400 || (seconds_ && time <= *seconds_)) return std::nullopt;
        seconds_ = time;
        event.timestamp_ns = static_cast<std::uint64_t>(time) * ns_per_second;
        return result;
    }
    if (!seconds_ || time >= ns_per_second) return std::nullopt;
    event.timestamp_ns = static_cast<std::uint64_t>(*seconds_) * ns_per_second + time;

    if (layout.symbol_offset != 0) {
        result.symbol = {reinterpret_cast<const char*>(payload.data() + layout.symbol_offset), 8};
        while (!result.symbol.empty() && result.symbol.back() == ' ') result.symbol.remove_suffix(1);
        if (result.symbol.empty() || result.symbol.find('\0') != std::string_view::npos)
            return std::nullopt;
    }

    MarketOrderPayload order{};
    switch (type) {
    case 'A':
    case 'F':
    case 'P': {
        const auto side = std::to_integer<char>(payload[13]);
        if (side != 'B' && side != 'S') return std::nullopt;
        order.side = side == 'B' ? Side::Buy : Side::Sell;
        order.order_id = read_be<std::uint64_t>(payload, 5);
        order.quantity = read_be<std::uint32_t>(payload, 14);
        order.price_units = read_be<std::uint32_t>(payload, 26);
        if (order.quantity == 0 || !valid_price(order.price_units)) return std::nullopt;
        if (type == 'P') {
            result.trade_quantity = order.quantity;
            result.trade_price = order.price_units;
            result.trade_side = order.side;
            result.trade_order_id = order.order_id;
            result.match_id = read_be<std::uint64_t>(payload, 30);
            return result;
        }
        if (type == 'F') order.market_participant_id = read_be<std::uint32_t>(payload, 30);
        break;
    }
    case 'E':
    case 'C':
    case 'X':
        order.order_id = read_be<std::uint64_t>(payload, 5);
        order.quantity = read_be<std::uint32_t>(payload, 13);
        if (order.quantity == 0) return std::nullopt;
        if (type != 'X') order.match_id = read_be<std::uint64_t>(payload, 17);
        if (type == 'C') {
            const auto printable = std::to_integer<char>(payload[25]);
            if (printable != 'Y' && printable != 'N') return std::nullopt;
            order.flags = printable == 'Y' ? 1U : 0U;
            order.price_units = read_be<std::uint32_t>(payload, 26);
            if (!valid_price(order.price_units)) return std::nullopt;
        }
        break;
    case 'D':
        order.order_id = read_be<std::uint64_t>(payload, 5);
        break;
    case 'U':
        order.target_order_id = read_be<std::uint64_t>(payload, 5);
        order.order_id = read_be<std::uint64_t>(payload, 13);
        order.quantity = read_be<std::uint32_t>(payload, 21);
        order.price_units = read_be<std::uint32_t>(payload, 25);
        if (order.target_order_id == 0 || order.order_id == order.target_order_id ||
            order.quantity == 0 || !valid_price(order.price_units)) return std::nullopt;
        break;
    case 'S':
        result.code = std::to_integer<char>(payload[5]);
        return std::string_view("OSQMECARB").find(result.code) != std::string_view::npos
            ? std::optional{result} : std::nullopt;
    case 'H':
        result.code = std::to_integer<char>(payload[13]);
        return std::string_view("HPQTRV").find(result.code) != std::string_view::npos
            ? std::optional{result} : std::nullopt;
    case 'Q':
        result.trade_quantity = read_be<std::uint64_t>(payload, 5);
        result.trade_price = read_be<std::uint32_t>(payload, 21);
        result.match_id = read_be<std::uint64_t>(payload, 25);
        result.code = std::to_integer<char>(payload[33]);
        return result;
    case 'B':
        result.match_id = read_be<std::uint64_t>(payload, 5);
        return result;
    default:
        return result;
    }
    if (order.order_id == 0) return std::nullopt;
    event.payload_size = sizeof(order);
    set_normalized_order_payload(event, order);
    return result;
}

} // namespace hft::feed::itch41
