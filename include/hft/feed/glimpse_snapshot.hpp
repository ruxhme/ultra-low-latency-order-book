#pragma once

#include "hft/order_book.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>

namespace hft::feed {

enum class GlimpseSnapshotStatus : std::uint8_t {
    InProgress,
    Ignored,
    Complete,
    Malformed,
    Inconsistent,
    AlreadyComplete
};

// Builds a private market-by-order book from GLIMPSE ITCH bodies. The book is
// available to publish only after the terminal 'G' cutoff message validates.
class GlimpseSnapshotBuilder final {
public:
    GlimpseSnapshotBuilder(OrderBookConfig config, std::uint16_t stock_locate);

    [[nodiscard]] GlimpseSnapshotStatus consume_itch_message(
        std::span<const std::byte> message) noexcept;
    [[nodiscard]] bool complete() const noexcept { return complete_; }
    [[nodiscard]] std::uint64_t next_realtime_sequence() const noexcept {
        return next_realtime_sequence_;
    }
    [[nodiscard]] bool take_book(OrderBook& output) noexcept;

private:
    std::optional<OrderBook> staging_;
    std::uint16_t stock_locate_{};
    std::uint64_t next_realtime_sequence_{};
    bool complete_{};
    bool failed_{};
};

} // namespace hft::feed
