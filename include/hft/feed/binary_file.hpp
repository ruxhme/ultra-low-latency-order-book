#pragma once

#include <cstddef>
#include <cstdint>
#include <istream>
#include <span>

namespace hft::feed {

enum class BinaryFileStatus {
    EndOfSession,
    MissingEndOfSession,
    TruncatedLength,
    TruncatedPayload,
    TrailingData,
    HandlerStopped,
    IoError,
    InvalidHandler
};

struct BinaryFileResult {
    BinaryFileStatus status{BinaryFileStatus::IoError};
    std::uint64_t messages{};
    std::uint64_t bytes_read{};
};

using BinaryFileMessageHandler = bool (*)(void* context,
                                          std::span<const std::byte> message) noexcept;

// Streams Nasdaq BinaryFILE records: a two-byte big-endian payload length,
// followed by one message. A zero-length record terminates a complete file.
[[nodiscard]] BinaryFileResult read_binary_file(std::istream& input,
                                                BinaryFileMessageHandler handler,
                                                void* context) noexcept;

// Reads ahead in blocks and passes payloads directly from the block buffer.
// Use for file replay. On an early stop bytes_read is the logical record
// position, and the input stream may have advanced beyond that position.
[[nodiscard]] BinaryFileResult read_binary_file_buffered(std::istream& input,
                                                         BinaryFileMessageHandler handler,
                                                         void* context) noexcept;

} // namespace hft::feed
