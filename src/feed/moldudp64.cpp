#include "hft/feed/moldudp64.hpp"

#include <algorithm>
#include <limits>

namespace hft::feed {
namespace {

std::uint64_t read_be(std::span<const std::byte> bytes, std::size_t offset,
                      std::size_t width) noexcept {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i < width; ++i)
        value = (value << 8U) | std::to_integer<std::uint8_t>(bytes[offset + i]);
    return value;
}

} // namespace

MoldPacket parse_moldudp64(std::span<const std::byte> datagram) noexcept {
    if (datagram.size() < 20U) return {};
    MoldPacket packet{};
    packet.session = datagram.first(10U);
    packet.first_sequence = read_be(datagram, 10U, 8U);
    packet.message_count = static_cast<std::uint16_t>(read_be(datagram, 18U, 2U));
    packet.blocks = datagram.subspan(20U);

    if (packet.message_count == 0U) {
        packet.status = packet.blocks.empty() ? MoldStatus::Heartbeat : MoldStatus::TrailingBytes;
        return packet;
    }
    if (packet.message_count == UINT16_MAX) {
        packet.status = packet.blocks.empty() ? MoldStatus::EndOfSession : MoldStatus::TrailingBytes;
        return packet;
    }

    std::size_t cursor = 0;
    for (std::uint16_t i = 0; i < packet.message_count; ++i) {
        if (packet.blocks.size() - cursor < 2U) {
            packet.status = MoldStatus::TruncatedMessage;
            return packet;
        }
        const auto length = static_cast<std::size_t>(read_be(packet.blocks, cursor, 2U));
        cursor += 2U;
        if (length == 0U || packet.blocks.size() - cursor < length) {
            packet.status = MoldStatus::TruncatedMessage;
            return packet;
        }
        cursor += length;
    }
    packet.status = cursor == packet.blocks.size() ? MoldStatus::Ok : MoldStatus::TrailingBytes;
    return packet;
}

bool encode_moldudp64_request(std::span<const std::byte> session,
                              std::uint64_t first_sequence,
                              std::uint16_t requested_count,
                              std::span<std::byte, 20> output) noexcept {
    if (session.size() != 10U || requested_count == 0U || requested_count == UINT16_MAX)
        return false;
    std::copy(session.begin(), session.end(), output.begin());
    for (std::size_t i = 0; i < 8U; ++i)
        output[10U + i] = static_cast<std::byte>((first_sequence >> (56U - 8U * i)) & 0xffU);
    output[18] = static_cast<std::byte>((requested_count >> 8U) & 0xffU);
    output[19] = static_cast<std::byte>(requested_count & 0xffU);
    return true;
}

} // namespace hft::feed
