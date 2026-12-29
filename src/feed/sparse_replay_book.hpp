#pragma once

#include "hft/feed/itch_replay.hpp"

#include <map>
#include <optional>
#include <stdexcept>
#include <unordered_map>

namespace hft::feed::detail {

// This offline mirror creates a level only when a price has resting orders.
// Each live order holds a stable iterator into its side's ordered price levels.
class SparseReplayBook {
public:
    explicit SparseReplayBook(std::size_t capacity, bool reserve_orders = true) : capacity_(capacity) {
        if (capacity >= UINT32_MAX) throw std::invalid_argument("book capacity is too large");
        if (reserve_orders) orders_.reserve(capacity);
    }

    bool apply(const MarketEvent& event) {
        if (event.kind == MarketEventKind::Trade) return true;
        const auto order = normalized_order_payload(event);
        switch (event.kind) {
        case MarketEventKind::Add:
            return orders_.size() < capacity_ && add(order, order.side);
        case MarketEventKind::Replace: {
            const auto old = orders_.find(order.target_order_id);
            if (old == orders_.end() || !add(order, old->second.side)) return false;
            // Inserting a replacement can rehash the order table.
            const auto replaced = orders_.find(order.target_order_id);
            reduce(replaced, replaced->second.quantity);
            return true;
        }
        case MarketEventKind::Execute:
        case MarketEventKind::Cancel:
        case MarketEventKind::Delete: {
            const auto resting = orders_.find(order.order_id);
            if (resting == orders_.end()) return false;
            const auto quantity = event.kind == MarketEventKind::Delete
                ? resting->second.quantity : order.quantity;
            if (quantity == 0 || quantity > resting->second.quantity) return false;
            reduce(resting, quantity);
            return true;
        }
        default:
            return false;
        }
    }

    std::optional<MarketOrderPayload> find(std::uint64_t id) const noexcept {
        const auto order = orders_.find(id);
        if (order == orders_.end()) return std::nullopt;
        return MarketOrderPayload{.order_id = id,
                                  .quantity = order->second.quantity,
                                  .price_units = order->second.level->first,
                                  .side = order->second.side};
    }

    BookSnapshot snapshot() const noexcept {
        BookSnapshot result{};
        result.live_orders = orders_.size();
        if (!bids_.empty()) result.best_bid = level_snapshot(*bids_.rbegin());
        if (!asks_.empty()) result.best_ask = level_snapshot(*asks_.begin());
        return result;
    }

    ItchDepthSnapshot depth() const noexcept {
        ItchDepthSnapshot result{};
        result.live_orders = orders_.size();
        std::size_t rank = 0;
        for (auto level = bids_.rbegin(); level != bids_.rend() && rank < result.bids.size(); ++level)
            result.bids[rank++] = level_snapshot(*level);
        rank = 0;
        for (auto level = asks_.begin(); level != asks_.end() && rank < result.asks.size(); ++level)
            result.asks[rank++] = level_snapshot(*level);
        return result;
    }

private:
    struct Level {
        std::uint64_t quantity{};
        std::uint32_t orders{};
    };
    using Levels = std::map<std::uint32_t, Level>;
    struct RestingOrder {
        Side side;
        std::uint32_t quantity;
        Levels::iterator level;
    };
    using Orders = std::unordered_map<std::uint64_t, RestingOrder>;

    Levels& levels(Side side) noexcept { return side == Side::Buy ? bids_ : asks_; }

    bool add(const MarketOrderPayload& order, Side side) {
        if (order.price_units == 0 || order.quantity == 0 || orders_.contains(order.order_id))
            return false;
        auto& side_levels = levels(side);
        const auto [level, created] = side_levels.try_emplace(order.price_units);
        try {
            orders_.emplace(order.order_id, RestingOrder{side, order.quantity, level});
        } catch (...) {
            if (created) side_levels.erase(level);
            throw;
        }
        level->second.quantity += order.quantity;
        ++level->second.orders;
        return true;
    }

    void reduce(Orders::iterator order, std::uint32_t quantity) noexcept {
        auto& resting = order->second;
        auto& level = resting.level->second;
        resting.quantity -= quantity;
        level.quantity -= quantity;
        if (resting.quantity == 0) {
            if (--level.orders == 0) levels(resting.side).erase(resting.level);
            orders_.erase(order);
        }
    }

    static LevelSnapshot level_snapshot(const Levels::value_type& level) noexcept {
        return {true, level.first, level.second.quantity, level.second.orders};
    }

    std::size_t capacity_;
    Levels bids_;
    Levels asks_;
    Orders orders_;
};

} // namespace hft::feed::detail
