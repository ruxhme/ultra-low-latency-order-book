#pragma once

#include "hft/feed/binary_file.hpp"
#include "hft/order_book.hpp"

#include <cstddef>
#include <cstdint>
#include <istream>
#include <span>
#include <string_view>

namespace hft::feed {

enum class ItchReplayStatus {
    Complete,
    BinaryFileError,
    MalformedMessage,
    BookConstructionFailed,
    BookInconsistent,
    SymbolNotFound,
    InvalidConfiguration,
    PriceIndexNeedsSeekableInput,
    ObserverRejected
};

struct ItchReplayConfig {
    std::string_view symbol{};
    std::uint32_t price_units_per_tick{};
    std::uint64_t maximum_price_ticks{1'000'000};
    std::size_t maximum_live_orders{65'536};
    // Build a price index in a first pass. Requires a seekable stream and a
    // zero price_units_per_tick. Snapshots use exact ITCH Price(4) units.
    bool compact_prices{};
};

struct ItchReplayObserver {
    void* context{};
    // Called after each selected book mutation and on ITCH System Events.
    // The message and snapshot are available only during the call.
    bool (*on_snapshot)(void*, std::uint64_t, std::span<const std::byte>,
                        const BookSnapshot&) noexcept{};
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
    std::size_t indexed_prices{};
    std::uint32_t lowest_price_units{};
    std::uint32_t highest_price_units{};
    double price_index_seconds{};
};

// Replays a BinaryFILE stream or a Nasdaq ITCH archive delimited by the
// Start and End of Messages system events. If a symbol is specified,
// its stock locate is discovered from the ITCH Stock Directory and the
// normalized order events are checked against a single-instrument mirror.
// File record ordinals are local replay IDs; BinaryFILE does not carry the
// live MoldUDP64 sequence numbers.
[[nodiscard]] ItchReplayResult replay_itch_binary_file(
    std::istream& input, const ItchReplayConfig& config = {},
    ItchReplayObserver observer = {}) noexcept;

} // namespace hft::feed
