#include "hft/feed/soupbintcp.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstring>
#include <limits>

namespace hft::feed {
namespace {

std::uint16_t read_be16(std::span<const std::byte> bytes) noexcept {
    return static_cast<std::uint16_t>(
        (static_cast<std::uint16_t>(std::to_integer<std::uint8_t>(bytes[0])) << 8U) |
        static_cast<std::uint16_t>(std::to_integer<std::uint8_t>(bytes[1])));
}

void write_be16(std::span<std::byte> bytes, std::uint16_t value) noexcept {
    bytes[0] = static_cast<std::byte>((value >> 8U) & 0xffU);
    bytes[1] = static_cast<std::byte>(value & 0xffU);
}

bool ascii_field(std::string_view value) noexcept {
    return std::all_of(value.begin(), value.end(), [](char character) {
        const auto byte = static_cast<unsigned char>(character);
        return byte >= 0x20U && byte <= 0x7eU;
    });
}

bool known_type(std::uint8_t type) noexcept {
    switch (static_cast<SoupPacketType>(type)) {
    case SoupPacketType::Debug:
    case SoupPacketType::LoginAccepted:
    case SoupPacketType::LoginRejected:
    case SoupPacketType::LoginRequest:
    case SoupPacketType::SequencedData:
    case SoupPacketType::ServerHeartbeat:
    case SoupPacketType::EndOfSession:
    case SoupPacketType::UnsequencedData:
    case SoupPacketType::ClientHeartbeat:
    case SoupPacketType::LogoutRequest: return true;
    }
    return false;
}

bool valid_payload(SoupPacketType type, std::size_t size) noexcept {
    switch (type) {
    case SoupPacketType::Debug: return true;
    case SoupPacketType::LoginAccepted: return size == 30U;
    case SoupPacketType::LoginRejected: return size == 1U;
    case SoupPacketType::LoginRequest: return size == 46U;
    case SoupPacketType::SequencedData:
    case SoupPacketType::UnsequencedData: return size != 0U;
    case SoupPacketType::ServerHeartbeat:
    case SoupPacketType::EndOfSession:
    case SoupPacketType::ClientHeartbeat:
    case SoupPacketType::LogoutRequest: return size == 0U;
    }
    return false;
}

bool encode_frame(SoupPacketType type, std::span<const std::byte> payload,
                  std::span<std::byte> output, std::size_t& written) noexcept {
    written = 0;
    if (payload.size() > std::numeric_limits<std::uint16_t>::max() - 1U ||
        output.size() < payload.size() + 3U) return false;
    const auto length = static_cast<std::uint16_t>(payload.size() + 1U);
    write_be16(output, length);
    output[2] = static_cast<std::byte>(type);
    std::copy(payload.begin(), payload.end(), output.begin() + 3);
    written = payload.size() + 3U;
    return true;
}

} // namespace

SoupPacket parse_soup_packet(std::span<const std::byte> bytes) noexcept {
    if (bytes.size() < 2U) return {};
    const auto packet_length = static_cast<std::size_t>(read_be16(bytes));
    if (packet_length == 0U) return {SoupStatus::InvalidLength};
    if (bytes.size() < packet_length + 2U) return {SoupStatus::TruncatedLength};
    if (bytes.size() > packet_length + 2U) return {SoupStatus::TrailingBytes};

    const auto raw_type = std::to_integer<std::uint8_t>(bytes[2]);
    if (!known_type(raw_type)) return {SoupStatus::UnknownType};
    const auto type = static_cast<SoupPacketType>(raw_type);
    const auto payload = bytes.subspan(3U);
    if (!valid_payload(type, payload.size())) return {SoupStatus::InvalidPayload, type};
    return {SoupStatus::Ok, type, payload};
}

bool encode_soup_login_request(std::string_view username, std::string_view password,
                               std::string_view requested_session,
                               std::uint64_t requested_sequence,
                               std::span<std::byte> output,
                               std::size_t& written) noexcept {
    constexpr std::size_t total_size = 49U;
    written = 0;
    if (username.size() > 6U || password.size() > 10U ||
        requested_session.size() > 10U || !ascii_field(username) ||
        !ascii_field(password) || !ascii_field(requested_session) ||
        output.size() < total_size) return false;

    std::array<char, 20> sequence_field{};
    sequence_field.fill(' ');
    std::array<char, 21> decimal{};
    const auto converted = std::to_chars(decimal.data(), decimal.data() + decimal.size(),
                                         requested_sequence);
    if (converted.ec != std::errc{}) return false;
    const auto digits = static_cast<std::size_t>(converted.ptr - decimal.data());
    if (digits > sequence_field.size()) return false;

    std::fill_n(output.begin(), total_size, std::byte{' '});
    write_be16(output, static_cast<std::uint16_t>(47U));
    output[2] = static_cast<std::byte>(SoupPacketType::LoginRequest);
    for (std::size_t i = 0; i < username.size(); ++i)
        output[3U + i] = static_cast<std::byte>(username[i]);
    for (std::size_t i = 0; i < password.size(); ++i)
        output[9U + i] = static_cast<std::byte>(password[i]);
    for (std::size_t i = 0; i < requested_session.size(); ++i)
        output[19U + i] = static_cast<std::byte>(requested_session[i]);
    std::copy_n(decimal.begin(), digits, sequence_field.begin() +
                static_cast<std::ptrdiff_t>(sequence_field.size() - digits));
    for (std::size_t i = 0; i < sequence_field.size(); ++i)
        output[29U + i] = static_cast<std::byte>(sequence_field[i]);
    written = total_size;
    return true;
}

bool encode_soup_control(SoupPacketType type, std::span<std::byte> output,
                         std::size_t& written) noexcept {
    if (type != SoupPacketType::ClientHeartbeat && type != SoupPacketType::LogoutRequest) {
        written = 0;
        return false;
    }
    return encode_frame(type, {}, output, written);
}

bool encode_soup_unsequenced(std::span<const std::byte> message,
                             std::span<std::byte> output,
                             std::size_t& written) noexcept {
    if (message.empty()) {
        written = 0;
        return false;
    }
    return encode_frame(SoupPacketType::UnsequencedData, message, output, written);
}

SoupStreamResult SoupStreamDecoder::feed(std::span<const std::byte> bytes,
                                        SoupPacketHandler handler,
                                        void* context) noexcept {
    if (failed_) return {SoupStreamStatus::Malformed, 0};
    SoupStreamResult result{};
    std::size_t input_offset = 0;
    while (input_offset < bytes.size()) {
        const auto available = buffer_.size() - buffered_;
        if (available == 0U) {
            failed_ = true;
            return {SoupStreamStatus::Malformed, result.packets};
        }
        const auto copied = std::min(available, bytes.size() - input_offset);
        std::copy_n(bytes.begin() + static_cast<std::ptrdiff_t>(input_offset), copied,
                    buffer_.begin() + static_cast<std::ptrdiff_t>(buffered_));
        buffered_ += copied;
        input_offset += copied;

        while (buffered_ >= 2U) {
            const auto packet_length = static_cast<std::size_t>(read_be16(buffer_));
            if (packet_length == 0U) {
                failed_ = true;
                return {SoupStreamStatus::Malformed, result.packets};
            }
            const auto frame_length = packet_length + 2U;
            if (buffered_ < frame_length) break;
            const auto packet = parse_soup_packet(
                std::span<const std::byte>(buffer_).first(frame_length));
            if (packet.status != SoupStatus::Ok) {
                failed_ = true;
                return {SoupStreamStatus::Malformed, result.packets};
            }
            ++result.packets;
            if (handler != nullptr && !handler(context, packet)) {
                failed_ = true;
                return {SoupStreamStatus::HandlerStopped, result.packets};
            }
            buffered_ -= frame_length;
            if (buffered_ != 0U)
                std::memmove(buffer_.data(), buffer_.data() + frame_length, buffered_);
        }
    }
    return result;
}

bool decode_soup_login_accepted(const SoupPacket& packet,
                                SoupLoginAccepted& accepted) noexcept {
    if (packet.status != SoupStatus::Ok ||
        packet.type != SoupPacketType::LoginAccepted || packet.payload.size() != 30U)
        return false;
    std::array<char, 20> sequence_field{};
    for (std::size_t index = 0; index < accepted.session.size(); ++index) {
        const auto character = std::to_integer<unsigned char>(packet.payload[index]);
        if (character < 0x20U || character > 0x7eU) return false;
        accepted.session[index] = static_cast<char>(character);
    }
    for (std::size_t index = 0; index < sequence_field.size(); ++index) {
        const auto character = std::to_integer<unsigned char>(packet.payload[10U + index]);
        if (character < 0x20U || character > 0x7eU) return false;
        sequence_field[index] = static_cast<char>(character);
    }
    std::string_view text(sequence_field.data(), sequence_field.size());
    while (!text.empty() && text.front() == ' ') text.remove_prefix(1U);
    while (!text.empty() && text.back() == ' ') text.remove_suffix(1U);
    if (text.empty()) return false;
    for (const char digit : text)
        if (digit < '0' || digit > '9') return false;
    std::uint64_t next_sequence = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), next_sequence);
    if (error != std::errc{} || end != text.data() + text.size() || next_sequence == 0U)
        return false;
    accepted.next_sequence = next_sequence;
    return true;
}

bool decode_soup_login_rejected(const SoupPacket& packet, char& reason) noexcept {
    if (packet.status != SoupStatus::Ok ||
        packet.type != SoupPacketType::LoginRejected || packet.payload.size() != 1U)
        return false;
    reason = static_cast<char>(std::to_integer<unsigned char>(packet.payload[0]));
    return reason == 'A' || reason == 'S';
}

} // namespace hft::feed
