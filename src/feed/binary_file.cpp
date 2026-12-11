#include "hft/feed/binary_file.hpp"

#include <array>
#include <cstring>
#include <istream>
#include <limits>

namespace hft::feed {

BinaryFileResult read_binary_file(std::istream& input,
                                  BinaryFileMessageHandler handler,
                                  void* context) noexcept {
    if (handler == nullptr) return {BinaryFileStatus::InvalidHandler, 0, 0};

    std::array<std::byte, std::numeric_limits<std::uint16_t>::max()> payload{};
    BinaryFileResult result{};
    for (;;) {
        const auto high = input.get();
        if (high == std::char_traits<char>::eof()) {
            result.status = input.bad() ? BinaryFileStatus::IoError
                                        : BinaryFileStatus::MissingEndOfSession;
            return result;
        }
        ++result.bytes_read;

        const auto low = input.get();
        if (low == std::char_traits<char>::eof()) {
            result.status = input.bad() ? BinaryFileStatus::IoError
                                        : BinaryFileStatus::TruncatedLength;
            return result;
        }
        ++result.bytes_read;

        const auto length = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(static_cast<unsigned char>(high)) << 8U) |
            static_cast<std::uint16_t>(static_cast<unsigned char>(low)));
        if (length == 0U) {
            const auto trailing = input.peek();
            if (trailing != std::char_traits<char>::eof()) {
                result.status = BinaryFileStatus::TrailingData;
                return result;
            }
            result.status = input.bad() ? BinaryFileStatus::IoError
                                        : BinaryFileStatus::EndOfSession;
            return result;
        }

        input.read(reinterpret_cast<char*>(payload.data()), length);
        const auto received = input.gcount();
        if (received > 0) result.bytes_read += static_cast<std::uint64_t>(received);
        if (received != static_cast<std::streamsize>(length)) {
            result.status = input.bad() ? BinaryFileStatus::IoError
                                        : BinaryFileStatus::TruncatedPayload;
            return result;
        }

        ++result.messages;
        if (!handler(context, std::span<const std::byte>(payload).first(length))) {
            result.status = BinaryFileStatus::HandlerStopped;
            return result;
        }
    }
}

BinaryFileResult read_binary_file_buffered(std::istream& input,
                                          BinaryFileMessageHandler handler,
                                          void* context) noexcept {
    if (handler == nullptr) return {BinaryFileStatus::InvalidHandler, 0, 0};

    // A block can always hold the largest length prefix and payload.
    std::array<std::byte, 256U * 1024U> block;
    BinaryFileResult result{};
    std::size_t cursor = 0;
    std::size_t end = 0;
    for (;;) {
        const auto available = end - cursor;
        if (available >= 2U) {
            const auto length = (std::to_integer<std::size_t>(block[cursor]) << 8U) |
                                std::to_integer<std::size_t>(block[cursor + 1U]);
            const auto record_size = length + 2U;
            if (record_size <= available) {
                const auto* payload = block.data() + cursor + 2U;
                cursor += record_size;
                result.bytes_read += record_size;
                if (length == 0U) {
                    if (cursor != end || input.peek() != std::char_traits<char>::eof())
                        result.status = BinaryFileStatus::TrailingData;
                    else
                        result.status = input.bad() ? BinaryFileStatus::IoError
                                                    : BinaryFileStatus::EndOfSession;
                    return result;
                }
                ++result.messages;
                if (!handler(context, {payload, length})) {
                    result.status = BinaryFileStatus::HandlerStopped;
                    return result;
                }
                continue;
            }
        }

        if (!input) {
            result.bytes_read += available;
            if (input.bad() || !input.eof())
                result.status = BinaryFileStatus::IoError;
            else if (available == 0U)
                result.status = BinaryFileStatus::MissingEndOfSession;
            else
                result.status = available == 1U ? BinaryFileStatus::TruncatedLength
                                                : BinaryFileStatus::TruncatedPayload;
            return result;
        }
        if (available != 0U)
            std::memmove(block.data(), block.data() + cursor, available);
        input.read(reinterpret_cast<char*>(block.data() + available),
                   static_cast<std::streamsize>(block.size() - available));
        cursor = 0;
        end = available + static_cast<std::size_t>(input.gcount());
    }
}

} // namespace hft::feed
