#pragma once

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace hft {

enum class Side : std::uint8_t { Buy = 0, Sell = 1 };
enum class TimeInForce : std::uint8_t { GoodTillCancel = 0, ImmediateOrCancel = 1 };
enum class CommandKind : std::uint8_t { Add = 0, Cancel = 1, Replace = 2 };
enum class MarketEventKind : std::uint8_t {
    Add = 0,
    Execute = 1,
    Cancel = 2,
    Delete = 3,
    Replace = 4,
    Trade = 5,
    Administrative = 6
};

// Fixed-size request passed between the order-entry and matching threads.
struct alignas(64) Command {
    std::uint64_t sequence{};
    std::uint64_t order_id{};
    std::uint64_t target_order_id{};
    std::uint64_t quantity{};
    std::uint64_t price_ticks{};
    std::uint32_t instrument_id{};
    CommandKind kind{CommandKind::Add};
    Side side{Side::Buy};
    TimeInForce time_in_force{TimeInForce::GoodTillCancel};
    std::array<std::byte, 17> reserved{};
};

struct MarketOrderPayload {
    std::uint64_t order_id;
    std::uint64_t target_order_id;
    std::uint64_t match_id;
    std::uint32_t quantity;
    std::uint32_t price_units;
    std::uint32_t market_participant_id;
    Side side;
    std::uint8_t flags;
    std::uint16_t reserved;
};

static_assert(sizeof(MarketOrderPayload) == 40);

// Cache-line-sized normalized event. Order lifecycle messages use the typed
// payload; trades and administrative messages retain their bounded wire body.
struct alignas(64) MarketEvent {
    std::uint64_t sequence{};
    std::uint64_t timestamp_ns{};
    std::uint32_t instrument_id{};
    MarketEventKind kind{MarketEventKind::Administrative};
    std::uint8_t message_type{};
    std::uint8_t payload_size{};
    std::uint8_t reserved{};
    // For Add/Execute/Cancel/Delete/Replace, these bytes hold a bit-cast
    // MarketOrderPayload. For Trade/Administrative, they hold the wire body
    // following the common 11-byte ITCH header.
    std::array<std::byte, 40> payload{};
};

[[nodiscard]] inline MarketOrderPayload normalized_order_payload(
    const MarketEvent& event) noexcept {
    return std::bit_cast<MarketOrderPayload>(event.payload);
}

inline void set_normalized_order_payload(MarketEvent& event,
                                         const MarketOrderPayload& payload) noexcept {
    event.payload = std::bit_cast<std::array<std::byte, 40>>(payload);
}

struct Execution {
    std::uint64_t aggressor_order_id{};
    std::uint64_t resting_order_id{};
    std::uint64_t quantity{};
    std::uint64_t price_ticks{};
    Side aggressor_side{Side::Buy};
    std::array<std::byte, 3> reserved{};
};

static_assert(sizeof(Command) == 64);
static_assert(sizeof(MarketEvent) == 64);
static_assert(std::is_trivially_copyable_v<Command>);
static_assert(std::is_trivially_copyable_v<MarketEvent>);
static_assert(std::is_trivially_copyable_v<Execution>);

} // namespace hft
