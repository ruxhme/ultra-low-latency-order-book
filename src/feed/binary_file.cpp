#include "hft/feed/binary_file.hpp"

#include <array>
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

} // namespace hft::feed
