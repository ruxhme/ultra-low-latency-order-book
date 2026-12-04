#pragma once

#include <cstddef>
#include <cstdint>
#include <array>
#include <span>
#include <string_view>

namespace hft::feed {

enum class SoupPacketType : std::uint8_t {
    Debug = '+',
    LoginAccepted = 'A',
    LoginRejected = 'J',
    LoginRequest = 'L',
    SequencedData = 'S',
    ServerHeartbeat = 'H',
    EndOfSession = 'Z',
    UnsequencedData = 'U',
    ClientHeartbeat = 'R',
    LogoutRequest = 'O'
};

enum class SoupStatus : std::uint8_t {
    Ok,
    TruncatedLength,
    InvalidLength,
    TrailingBytes,
    UnknownType,
    InvalidPayload
};

struct SoupPacket {
    SoupStatus status{SoupStatus::TruncatedLength};
    SoupPacketType type{SoupPacketType::Debug};
    std::span<const std::byte> payload{};
};

enum class SoupStreamStatus : std::uint8_t { Ok, Malformed, HandlerStopped };

struct SoupStreamResult {
    SoupStreamStatus status{SoupStreamStatus::Ok};
    std::size_t packets{};
};

using SoupPacketHandler = bool (*)(void* context, const SoupPacket& packet) noexcept;

// Incremental TCP stream framer. Handles arbitrary fragmentation/coalescing
// without allocating and invokes the callback while each packet view is valid.
class SoupStreamDecoder final {
public:
    [[nodiscard]] SoupStreamResult feed(std::span<const std::byte> bytes,
                                        SoupPacketHandler handler,
                                        void* context) noexcept;
    void reset() noexcept { buffered_ = 0; failed_ = false; }
    [[nodiscard]] bool has_partial_packet() const noexcept { return buffered_ != 0U; }

private:
    static constexpr std::size_t maximum_packet_size = 2U + 65'535U;
    std::array<std::byte, maximum_packet_size> buffer_{};
    std::size_t buffered_{};
    bool failed_{};
};

struct SoupLoginAccepted {
    std::array<char, 10> session{};
    std::uint64_t next_sequence{};
};

[[nodiscard]] bool decode_soup_login_accepted(const SoupPacket& packet,
                                               SoupLoginAccepted& accepted) noexcept;
[[nodiscard]] bool decode_soup_login_rejected(const SoupPacket& packet,
                                               char& reason) noexcept;

// Parses exactly one complete length-prefixed SoupBinTCP logical packet.
[[nodiscard]] SoupPacket parse_soup_packet(std::span<const std::byte> bytes) noexcept;

// Encoders write into caller-owned storage and never allocate.
[[nodiscard]] bool encode_soup_login_request(
    std::string_view username, std::string_view password,
    std::string_view requested_session, std::uint64_t requested_sequence,
    std::span<std::byte> output, std::size_t& written) noexcept;
[[nodiscard]] bool encode_soup_control(SoupPacketType type,
                                       std::span<std::byte> output,
                                       std::size_t& written) noexcept;
[[nodiscard]] bool encode_soup_unsequenced(std::span<const std::byte> message,
                                           std::span<std::byte> output,
                                           std::size_t& written) noexcept;

} // namespace hft::feed
