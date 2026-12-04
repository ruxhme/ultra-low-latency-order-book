#include "hft/order_entry/ouch5.hpp"

#include <algorithm>
#include <array>
#include <limits>

namespace hft::order_entry::ouch5 {
namespace {

constexpr std::uint32_t maximum_quantity = 999'999;
bool valid_price(std::uint64_t value) noexcept {
    return value != 0U &&
           (value <= maximum_limit_price_1e4 || value == market_cross_price_1e4);
}

void put_be(std::span<std::byte> output, std::size_t offset,
            std::size_t width, std::uint64_t value) noexcept {
    for (std::size_t index = 0; index < width; ++index)
        output[offset + index] = static_cast<std::byte>(
            (value >> (8U * (width - index - 1U))) & 0xffU);
}

std::uint64_t get_be(std::span<const std::byte> input, std::size_t offset,
                     std::size_t width) noexcept {
    std::uint64_t value = 0;
    for (std::size_t index = 0; index < width; ++index)
        value = (value << 8U) | std::to_integer<std::uint8_t>(input[offset + index]);
    return value;
}

bool valid_text(std::string_view value, std::size_t max_size) noexcept {
    if (value.size() > max_size) return false;
    return std::all_of(value.begin(), value.end(), [](char character) {
        const auto byte = static_cast<unsigned char>(character);
        return byte >= 0x20U && byte <= 0x7eU;
    });
}

bool valid_appendage(std::span<const std::byte> appendage) noexcept {
    if (appendage.size() > std::numeric_limits<std::uint16_t>::max()) return false;
    std::size_t offset = 0;
    while (offset < appendage.size()) {
        const auto remaining_length =
            static_cast<std::size_t>(std::to_integer<std::uint8_t>(appendage[offset]));
        if (remaining_length == 0U || remaining_length > appendage.size() - offset - 1U)
            return false;
        offset += 1U + remaining_length;
    }
    return true;
}

bool valid_side(Side side) noexcept {
    return side == Side::Buy || side == Side::Sell ||
           side == Side::SellShort || side == Side::SellShortExempt;
}

bool valid_tif(TimeInForce tif) noexcept {
    return tif == TimeInForce::Day || tif == TimeInForce::ImmediateOrCancel ||
           tif == TimeInForce::GoodTillCrossing || tif == TimeInForce::GoodTillTime ||
           tif == TimeInForce::AfterHours;
}

bool valid_display(char value) noexcept {
    return value == 'Y' || value == 'N' || value == 'A';
}

bool valid_enter_cross_type(char value) noexcept {
    return value == 'N' || value == 'O' || value == 'C' || value == 'H' ||
           value == 'S' || value == 'R' || value == 'E' || value == 'A';
}

bool valid_capacity(char value) noexcept {
    return value == 'A' || value == 'P' || value == 'R' || value == 'O';
}

EncodeResult encode_result(CodecStatus status, std::size_t written = 0) noexcept {
    return {status, written};
}

bool write_common_appendage(std::span<const std::byte> message,
                            std::size_t length_offset, std::size_t data_offset,
                            ResponseView& output) noexcept {
    if (message.size() < data_offset || length_offset + 2U != data_offset) return false;
    const auto length = static_cast<std::size_t>(get_be(message, length_offset, 2U));
    if (length != message.size() - data_offset) return false;
    const auto appendage = message.subspan(data_offset, length);
    if (!valid_appendage(appendage)) return false;
    output.appendage = appendage;
    return true;
}

bool write_optional_appendage(std::span<const std::byte> message,
                              std::size_t size_without_length,
                              std::size_t length_offset, std::size_t data_offset,
                              ResponseView& output) noexcept {
    if (message.size() == size_without_length) {
        output.appendage = {};
        return true;
    }
    return message.size() >= data_offset &&
           write_common_appendage(message, length_offset, data_offset, output);
}

} // namespace

EncodeResult encode_enter_order(const EnterOrder& order,
                                std::span<std::byte> output) noexcept {
    constexpr std::size_t fixed_size = 47U;
    if (order.user_reference == 0U || order.quantity == 0U ||
        order.quantity > maximum_quantity || !valid_side(order.side) ||
        !valid_tif(order.time_in_force) || !valid_display(order.display) ||
        !valid_capacity(order.capacity) ||
        (order.intermarket_sweep != 'Y' && order.intermarket_sweep != 'N') ||
        !valid_enter_cross_type(order.cross_type) || !valid_price(order.price_1e4) ||
        order.symbol.empty() || !valid_text(order.symbol, 8U) ||
        !valid_text(order.client_order_id, 14U) || !valid_appendage(order.appendage))
        return encode_result(CodecStatus::InvalidField);

    const auto required = fixed_size + order.appendage.size();
    if (output.size() < required) return encode_result(CodecStatus::BufferTooSmall);
    std::fill_n(output.begin(), required, std::byte{' '});
    output[0] = std::byte{'O'};
    put_be(output, 1U, 4U, order.user_reference);
    output[5] = static_cast<std::byte>(order.side);
    put_be(output, 6U, 4U, order.quantity);
    for (std::size_t index = 0; index < order.symbol.size(); ++index)
        output[10U + index] = static_cast<std::byte>(order.symbol[index]);
    put_be(output, 18U, 8U, order.price_1e4);
    output[26] = static_cast<std::byte>(order.time_in_force);
    output[27] = static_cast<std::byte>(order.display);
    output[28] = static_cast<std::byte>(order.capacity);
    output[29] = static_cast<std::byte>(order.intermarket_sweep);
    output[30] = static_cast<std::byte>(order.cross_type);
    for (std::size_t index = 0; index < order.client_order_id.size(); ++index)
        output[31U + index] = static_cast<std::byte>(order.client_order_id[index]);
    put_be(output, 45U, 2U, order.appendage.size());
    std::copy(order.appendage.begin(), order.appendage.end(), output.begin() + 47);
    return encode_result(CodecStatus::Ok, required);
}

EncodeResult encode_replace_order(const ReplaceOrder& order,
                                  std::span<std::byte> output) noexcept {
    constexpr std::size_t fixed_size = 40U;
    if (order.original_user_reference == 0U || order.new_user_reference == 0U ||
        order.original_user_reference == order.new_user_reference ||
        order.total_chain_quantity == 0U || order.total_chain_quantity > maximum_quantity ||
        !valid_tif(order.time_in_force) || !valid_display(order.display) ||
        (order.intermarket_sweep != 'Y' && order.intermarket_sweep != 'N') ||
        !valid_price(order.price_1e4) ||
        !valid_text(order.client_order_id, 14U) || !valid_appendage(order.appendage))
        return encode_result(CodecStatus::InvalidField);

    const auto required = fixed_size + order.appendage.size();
    if (output.size() < required) return encode_result(CodecStatus::BufferTooSmall);
    std::fill_n(output.begin(), required, std::byte{' '});
    output[0] = std::byte{'U'};
    put_be(output, 1U, 4U, order.original_user_reference);
    put_be(output, 5U, 4U, order.new_user_reference);
    put_be(output, 9U, 4U, order.total_chain_quantity);
    put_be(output, 13U, 8U, order.price_1e4);
    output[21] = static_cast<std::byte>(order.time_in_force);
    output[22] = static_cast<std::byte>(order.display);
    output[23] = static_cast<std::byte>(order.intermarket_sweep);
    for (std::size_t index = 0; index < order.client_order_id.size(); ++index)
        output[24U + index] = static_cast<std::byte>(order.client_order_id[index]);
    put_be(output, 38U, 2U, order.appendage.size());
    std::copy(order.appendage.begin(), order.appendage.end(), output.begin() + 40);
    return encode_result(CodecStatus::Ok, required);
}

EncodeResult encode_cancel_order(const CancelOrder& order,
                                 std::span<std::byte> output) noexcept {
    constexpr std::size_t fixed_size = 11U;
    if (order.user_reference == 0U || order.intended_total_quantity > maximum_quantity ||
        !valid_appendage(order.appendage))
        return encode_result(CodecStatus::InvalidField);
    const auto required = fixed_size + order.appendage.size();
    if (output.size() < required) return encode_result(CodecStatus::BufferTooSmall);
    std::fill_n(output.begin(), required, std::byte{' '});
    output[0] = std::byte{'X'};
    put_be(output, 1U, 4U, order.user_reference);
    put_be(output, 5U, 4U, order.intended_total_quantity);
    put_be(output, 9U, 2U, order.appendage.size());
    std::copy(order.appendage.begin(), order.appendage.end(), output.begin() + 11);
    return encode_result(CodecStatus::Ok, required);
}

ResponseView decode_response(std::span<const std::byte> message) noexcept {
    if (message.empty()) return {};
    ResponseView result{};
    result.type = static_cast<char>(std::to_integer<unsigned char>(message[0]));
    result.raw_message = message;
    const auto malformed = [&]() {
        result.status = CodecStatus::Malformed;
        return result;
    };
    const auto require_fixed = [&](std::size_t length) { return message.size() == length; };

    switch (result.type) {
    case 'S':
        if (!require_fixed(10U)) return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.event_code = static_cast<char>(std::to_integer<unsigned char>(message[9]));
        break;
    case 'A':
        if (message.size() < 64U || !write_common_appendage(message, 62U, 64U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.side = static_cast<char>(std::to_integer<unsigned char>(message[13]));
        result.quantity = static_cast<std::uint32_t>(get_be(message, 14U, 4U));
        result.price_1e4 = get_be(message, 26U, 8U);
        result.order_reference = get_be(message, 36U, 8U);
        result.time_in_force = static_cast<char>(std::to_integer<unsigned char>(message[34]));
        result.display = static_cast<char>(std::to_integer<unsigned char>(message[35]));
        result.capacity = static_cast<char>(std::to_integer<unsigned char>(message[44]));
        result.intermarket_sweep = static_cast<char>(std::to_integer<unsigned char>(message[45]));
        result.cross_type = static_cast<char>(std::to_integer<unsigned char>(message[46]));
        result.order_state = static_cast<char>(std::to_integer<unsigned char>(message[47]));
        result.symbol = message.subspan(18U, 8U);
        result.client_order_id = message.subspan(48U, 14U);
        break;
    case 'U':
        if (message.size() < 68U || !write_common_appendage(message, 66U, 68U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.original_user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 13U, 4U));
        result.side = static_cast<char>(std::to_integer<unsigned char>(message[17]));
        result.quantity = static_cast<std::uint32_t>(get_be(message, 18U, 4U));
        result.price_1e4 = get_be(message, 30U, 8U);
        result.order_reference = get_be(message, 40U, 8U);
        result.time_in_force = static_cast<char>(std::to_integer<unsigned char>(message[38]));
        result.display = static_cast<char>(std::to_integer<unsigned char>(message[39]));
        result.capacity = static_cast<char>(std::to_integer<unsigned char>(message[48]));
        result.intermarket_sweep = static_cast<char>(std::to_integer<unsigned char>(message[49]));
        result.cross_type = static_cast<char>(std::to_integer<unsigned char>(message[50]));
        result.order_state = static_cast<char>(std::to_integer<unsigned char>(message[51]));
        result.symbol = message.subspan(22U, 8U);
        result.client_order_id = message.subspan(52U, 14U);
        break;
    case 'C':
        if (!write_optional_appendage(message, 18U, 18U, 20U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.quantity = static_cast<std::uint32_t>(get_be(message, 13U, 4U));
        result.reason = static_cast<char>(std::to_integer<unsigned char>(message[17]));
        break;
    case 'D':
        if (!write_optional_appendage(message, 32U, 32U, 34U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.quantity = static_cast<std::uint32_t>(get_be(message, 13U, 4U));
        result.reason = static_cast<char>(std::to_integer<unsigned char>(message[17]));
        result.secondary_quantity = static_cast<std::uint32_t>(get_be(message, 18U, 4U));
        result.price_1e4 = get_be(message, 22U, 8U);
        result.liquidity_flag = static_cast<char>(std::to_integer<unsigned char>(message[30]));
        result.aiq_strategy = static_cast<char>(std::to_integer<unsigned char>(message[31]));
        break;
    case 'E':
        if (message.size() < 36U || !write_common_appendage(message, 34U, 36U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.quantity = static_cast<std::uint32_t>(get_be(message, 13U, 4U));
        result.price_1e4 = get_be(message, 17U, 8U);
        result.liquidity_flag = static_cast<char>(std::to_integer<unsigned char>(message[25]));
        result.match_number = get_be(message, 26U, 8U);
        break;
    case 'B':
        if (!write_optional_appendage(message, 36U, 36U, 38U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.match_number = get_be(message, 13U, 8U);
        result.reason = static_cast<char>(std::to_integer<unsigned char>(message[21]));
        result.client_order_id = message.subspan(22U, 14U);
        break;
    case 'J':
        if (!write_optional_appendage(message, 29U, 29U, 31U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.reject_reason = static_cast<std::uint16_t>(get_be(message, 13U, 2U));
        result.client_order_id = message.subspan(15U, 14U);
        break;
    case 'P':
    case 'I':
        if (!write_optional_appendage(message, 13U, 13U, 15U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        break;
    case 'T':
        if (message.size() < 32U || !write_common_appendage(message, 30U, 32U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.price_1e4 = get_be(message, 13U, 8U);
        result.display = static_cast<char>(std::to_integer<unsigned char>(message[21]));
        result.order_reference = get_be(message, 22U, 8U);
        break;
    case 'M':
        if (message.size() < 20U || !write_common_appendage(message, 18U, 20U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.side = static_cast<char>(std::to_integer<unsigned char>(message[13]));
        result.quantity = static_cast<std::uint32_t>(get_be(message, 14U, 4U));
        break;
    case 'R':
        if (!write_optional_appendage(message, 14U, 14U, 16U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.reason = static_cast<char>(std::to_integer<unsigned char>(message[13]));
        break;
    case 'X':
        if (message.size() < 27U || !write_common_appendage(message, 25U, 27U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.firm = message.subspan(13U, 4U);
        result.symbol = message.subspan(17U, 8U);
        break;
    case 'G':
    case 'K':
        if (message.size() < 19U || !write_common_appendage(message, 17U, 19U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        result.firm = message.subspan(13U, 4U);
        break;
    case 'Q':
        if (!write_optional_appendage(message, 13U, 13U, 15U, result))
            return malformed();
        result.timestamp_ns = get_be(message, 1U, 8U);
        result.user_reference = static_cast<std::uint32_t>(get_be(message, 9U, 4U));
        break;
    default:
        result.status = CodecStatus::UnsupportedType;
        return result;
    }
    result.status = CodecStatus::Ok;
    return result;
}

} // namespace hft::order_entry::ouch5
