#pragma once

#include <cstddef>
#include <cstdint>
#include <span>

namespace hft::feed {

enum class MoldStatus { Ok, Heartbeat, EndOfSession, TruncatedHeader, TruncatedMessage, TrailingBytes };

struct MoldPacket {
    MoldStatus status{MoldStatus::TruncatedHeader};
    std::uint64_t first_sequence{};
    std::uint16_t message_count{};
    std::span<const std::byte> blocks{};
    std::span<const std::byte> session{};
};

[[nodiscard]] MoldPacket parse_moldudp64(std::span<const std::byte> datagram) noexcept;
[[nodiscard]] bool encode_moldudp64_request(std::span<const std::byte> session,
                                             std::uint64_t first_sequence,
                                             std::uint16_t requested_count,
                                             std::span<std::byte, 20> output) noexcept;

} // namespace hft::feed
