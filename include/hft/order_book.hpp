#pragma once

#include "hft/price_bitmap.hpp"
#include "hft/types.hpp"

#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <span>
#include <vector>

namespace hft {

enum class OrderStatus : std::uint8_t {
    Accepted,
    Cancelled,
    Replaced,
    DuplicateOrderId,
    UnknownOrderId,
    InvalidPrice,
    InvalidQuantity,
    InvalidCommand,
    CapacityExceeded
};

struct OrderResult {
    OrderStatus status{OrderStatus::InvalidCommand};
    std::uint64_t executed_quantity{};
    std::uint64_t remaining_quantity{};
    std::size_t live_orders{};
};

struct LevelSnapshot {
    bool present{};
    std::uint64_t price_ticks{};
    std::uint64_t quantity{};
    std::uint32_t order_count{};
};

struct BookSnapshot {
    LevelSnapshot best_bid{};
    LevelSnapshot best_ask{};
    std::size_t live_orders{};
};

using ExecutionCallback = void (*)(void* context, const Execution& execution) noexcept;

struct ExecutionSink {
    void* context{};
    ExecutionCallback callback{};
    void emit(const Execution& event) const noexcept {
        if (callback != nullptr) callback(context, event);
    }
};

struct OrderBookConfig {
    std::uint64_t minimum_price_ticks{1};
    std::uint64_t maximum_price_ticks{1'000'000};
    std::size_t maximum_live_orders{65'536};
    std::uint32_t instrument_id{};
    std::uint64_t price_units_per_tick{1};
};

// Single-writer limit order book. All storage is provisioned in the
// constructor; submit() performs no heap allocation. Use one instance per
// instrument and one owning execution thread.
class OrderBook final {
public:
    // An injected resource must outlive the book and any book moved from it.
    explicit OrderBook(OrderBookConfig config = {},
                       std::pmr::memory_resource* resource = std::pmr::get_default_resource());
    OrderBook(const OrderBook&) = delete;
    OrderBook& operator=(const OrderBook&) = delete;
    OrderBook(OrderBook&&) noexcept = default;
    OrderBook& operator=(OrderBook&& other) noexcept;

    [[nodiscard]] OrderResult submit(const Command& command,
                                     ExecutionSink sink = {}) noexcept;
    // Applies an ITCH-normalized event without matching. Use for a public
    // market-by-order mirror, with the instrument's price scale configured.
    [[nodiscard]] bool apply_market_event(const MarketEvent& event) noexcept;
    [[nodiscard]] BookSnapshot snapshot() const noexcept;
    // Writes occupied ranks best-first and clears any remaining entries.
    void depth(std::span<LevelSnapshot> bids, std::span<LevelSnapshot> asks) const noexcept;
    [[nodiscard]] std::size_t live_orders() const noexcept { return live_orders_; }

private:
    static constexpr std::uint32_t no_order = UINT32_MAX;

    struct PriceLevel {
        std::uint32_t head{no_order};
        std::uint32_t tail{no_order};
        std::uint32_t order_count{};
        std::uint64_t aggregate_quantity{};
    };

    struct Order {
        std::uint64_t id{};
        std::uint64_t quantity{};
        std::uint64_t price_ticks{};
        std::uint32_t previous{no_order};
        std::uint32_t next{no_order};
        Side side{Side::Buy};
        bool active{};
    };

    struct IdSlot {
        std::uint64_t id{};
        std::uint32_t order_index{no_order};
        std::uint8_t state{}; // 0 empty, 1 occupied
    };

    [[nodiscard]] std::size_t price_index(std::uint64_t price) const noexcept;
    [[nodiscard]] std::uint32_t find_order(std::uint64_t id) const noexcept;
    [[nodiscard]] bool insert_id(std::uint64_t id, std::uint32_t order_index) noexcept;
    void erase_id(std::uint64_t id) noexcept;
    [[nodiscard]] bool price_in_range(std::uint64_t price) const noexcept;
    [[nodiscard]] bool convert_market_price(std::uint32_t price_units,
                                            std::uint64_t& price_ticks) const noexcept;
    [[nodiscard]] OrderResult add(const Command& command, ExecutionSink sink) noexcept;
    [[nodiscard]] OrderResult cancel(std::uint64_t id, std::uint64_t quantity) noexcept;
    [[nodiscard]] OrderResult replace(const Command& command, ExecutionSink sink) noexcept;
    [[nodiscard]] bool insert_resting(std::uint64_t id, Side side, std::uint64_t price,
                                      std::uint64_t quantity) noexcept;
    void unlink_and_release(std::uint32_t order_index, bool quantity_already_removed) noexcept;
    [[nodiscard]] LevelSnapshot level_snapshot(Side side, std::size_t index) const noexcept;
    [[nodiscard]] std::uint64_t hash_id(std::uint64_t id) const noexcept;
    [[nodiscard]] OrderResult result(OrderStatus status, std::uint64_t executed = 0,
                                     std::uint64_t remaining = 0) const noexcept;

    OrderBookConfig config_;
    std::size_t price_count_{};
    std::size_t id_map_mask_{};
    std::pmr::vector<PriceLevel> bids_;
    std::pmr::vector<PriceLevel> asks_;
    PriceBitmap bid_prices_;
    PriceBitmap ask_prices_;
    std::pmr::vector<Order> orders_;
    std::pmr::vector<std::uint32_t> free_orders_;
    std::pmr::vector<IdSlot> id_map_;
    std::size_t live_orders_{};
};

} // namespace hft
