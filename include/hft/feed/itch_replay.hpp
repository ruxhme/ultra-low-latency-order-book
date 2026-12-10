#pragma once

#include "hft/feed/binary_file.hpp"
#include "hft/order_book.hpp"

#include <cstddef>
#include <cstdint>
#include <istream>
#include <string_view>

namespace hft::feed {

enum class ItchReplayStatus {
    Complete,
    BinaryFileError,
    MalformedMessage,
    BookConstructionFailed,
    BookInconsistent,
    SymbolNotFound,
    InvalidConfiguration
};

struct ItchReplayConfig {
    std::string_view symbol{};
    std::uint32_t price_units_per_tick{};
    std::uint64_t maximum_price_ticks{1'000'000};
    std::size_t maximum_live_orders{65'536};
};

struct ItchReplayResult {
    ItchReplayStatus status{ItchReplayStatus::BinaryFileError};
    BinaryFileStatus binary_file_status{BinaryFileStatus::IoError};
    std::uint64_t messages{};
    std::uint64_t decoded_messages{};
    std::uint64_t unknown_type_messages{};
    std::uint64_t instrument_events{};
    std::uint64_t book_events{};
    std::uint64_t bytes_read{};
    std::uint64_t failure_message{};
    std::uint16_t stock_locate{};
    bool has_book{};
    BookSnapshot book{};
};

// Replays a BinaryFILE stream or a Nasdaq ITCH archive delimited by the
// Start and End of Messages system events. If a symbol is specified,
// its stock locate is discovered from the ITCH Stock Directory and the
// normalized order events are checked against a single-instrument mirror.
// File record ordinals are local replay IDs; BinaryFILE does not carry the
// live MoldUDP64 sequence numbers.
[[nodiscard]] ItchReplayResult replay_itch_binary_file(
    std::istream& input, const ItchReplayConfig& config = {}) noexcept;

} // namespace hft::feed
