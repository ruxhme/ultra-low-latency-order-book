#pragma once

#include "hft/feed/binary_file.hpp"
#include "hft/order_book.hpp"

#include <cstddef>
#include <cstdint>
#include <array>
#include <istream>
#include <ostream>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace hft::feed {

enum class ItchReplayStatus {
    Complete,
    BinaryFileError,
    MalformedMessage,
    BookConstructionFailed,
    BookInconsistent,
    SymbolNotFound,
    InvalidConfiguration,
    ObserverRejected,
    BookAllocationFailed
};

struct ItchReplayConfig {
    std::string_view symbol{};
    std::uint32_t price_units_per_tick{};
    std::uint64_t maximum_price_ticks{1'000'000};
    std::size_t maximum_live_orders{65'536};
    // Create price levels as they arrive, including on non-seekable input.
    // Requires a zero price_units_per_tick. Snapshots use exact Price(4) units.
    bool compact_prices{};
};

struct ItchReplayObserver {
    void* context{};
    // Called after each selected book mutation and on ITCH System Events.
    // The message and snapshot are available only during the call.
    bool (*on_snapshot)(void*, std::uint64_t, std::span<const std::byte>,
                        const BookSnapshot&) noexcept{};
    bool include_trading_actions{};
    bool include_stock_directory{};
};

inline constexpr std::size_t no_replay_book = static_cast<std::size_t>(-1);

struct ItchReplaySessionResult {
    ItchReplayStatus status{ItchReplayStatus::BinaryFileError};
    BinaryFileStatus binary_file_status{BinaryFileStatus::IoError};
    std::uint64_t messages{};
    std::uint64_t decoded_messages{};
    std::uint64_t unknown_type_messages{};
    std::uint64_t bytes_read{};
    std::uint64_t failure_message{};
    std::size_t failure_book{no_replay_book};
};

struct ItchReplayBookResult {
    std::uint64_t instrument_events{};
    std::uint64_t book_events{};
    std::uint16_t stock_locate{};
    bool has_book{};
    BookSnapshot book{};
    std::size_t indexed_prices{};
    std::uint32_t lowest_price_units{};
    std::uint32_t highest_price_units{};
};

struct ItchReplayResult : ItchReplaySessionResult, ItchReplayBookResult {};

struct ItchReplayNamedBookResult : ItchReplayBookResult {
    std::string symbol;
};

struct ItchDepthSnapshot {
    std::array<LevelSnapshot, 10> bids{};
    std::array<LevelSnapshot, 10> asks{};
    std::size_t live_orders{};
};

struct ItchReplayBooksObserver {
    void* context{};
    // Book indexes follow the order of the requested symbols. A system event
    // is delivered once per book, or with no_replay_book for a scan.
    bool (*on_snapshot)(void*, std::size_t, std::uint64_t, std::span<const std::byte>,
                        const BookSnapshot&) noexcept{};
    bool include_trading_actions{};
    bool include_stock_directory{};
    // Called only after displayed order mutations. Book prices use the replay's
    // selected price scale, as in the top-of-book observer.
    bool (*on_depth)(void*, std::size_t, std::uint64_t, const ItchDepthSnapshot&) noexcept{};
};

// Reads the archive once and routes selected records by ITCH stock locate.
// Supply one result per requested symbol. An empty selection scans the file.
[[nodiscard]] ItchReplaySessionResult replay_itch_books(
    std::istream& input, std::span<const ItchReplayConfig> configs,
    std::span<ItchReplayBookResult> books, ItchReplayBooksObserver observer = {}) noexcept;

// Creates a sparse book on each Stock Directory assignment, in directory order.
// The observer also receives the first directory record for each new book.
[[nodiscard]] ItchReplaySessionResult replay_itch_all_books(
    std::istream& input, std::size_t maximum_live_orders,
    std::vector<ItchReplayNamedBookResult>& books, ItchReplayBooksObserver observer = {}) noexcept;

// Replays a BinaryFILE stream or a Nasdaq ITCH archive delimited by the
// Start and End of Messages system events. If a symbol is specified,
// its stock locate is discovered from the ITCH Stock Directory and the
// normalized order events are checked against a single-instrument mirror.
// File record ordinals are local replay IDs; BinaryFILE does not carry the
// live MoldUDP64 sequence numbers.
[[nodiscard]] ItchReplayResult replay_itch_binary_file(
    std::istream& input, const ItchReplayConfig& config = {},
    ItchReplayObserver observer = {}) noexcept;

// Writes a compact BinaryFILE for the selected book, preserving system events,
// its directory and trading actions, and every displayed order mutation.
[[nodiscard]] ItchReplayResult extract_itch_symbol(std::istream& input, std::ostream& output,
                                                   std::string_view symbol);

} // namespace hft::feed
