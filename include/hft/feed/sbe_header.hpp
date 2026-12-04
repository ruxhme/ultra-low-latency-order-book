#pragma once

#include <cstddef>
#include <cstdint>
#include <span>

namespace hft::feed::sbe {

enum class ByteOrder { LittleEndian, BigEndian };
enum class HeaderStatus { Ok, TruncatedHeader, TruncatedBody };

struct MessageHeader {
    std::uint16_t block_length{};
    std::uint16_t template_id{};
    std::uint16_t schema_id{};
    std::uint16_t version{};
};

struct HeaderResult {
    HeaderStatus status{HeaderStatus::TruncatedHeader};
    MessageHeader header{};
    [[nodiscard]] explicit operator bool() const noexcept { return status == HeaderStatus::Ok; }
};

// Decodes only the standard four-U16 SBE message header. Field layouts and
// repeating groups remain schema-specific and must use generated codecs.
[[nodiscard]] inline HeaderResult decode_header(std::span<const std::byte> bytes,
                                                ByteOrder order) noexcept {
    if (bytes.size() < 8U) return {};
    const auto read_u16 = [order](const std::byte* p) noexcept {
        const auto a = std::to_integer<std::uint16_t>(p[0]);
        const auto b = std::to_integer<std::uint16_t>(p[1]);
        return order == ByteOrder::LittleEndian
                   ? static_cast<std::uint16_t>(a | (b << 8U))
                   : static_cast<std::uint16_t>((a << 8U) | b);
    };
    MessageHeader header{read_u16(bytes.data()), read_u16(bytes.data() + 2),
                         read_u16(bytes.data() + 4), read_u16(bytes.data() + 6)};
    if (static_cast<std::size_t>(header.block_length) > bytes.size() - 8U)
        return {HeaderStatus::TruncatedBody, header};
    return {HeaderStatus::Ok, header};
}

} // namespace hft::feed::sbe
