#pragma once

#include "hft/order_book.hpp"

#include <algorithm>
#include <iterator>
#include <list>
#include <map>
#include <memory_resource>
#include <unordered_map>

namespace hft::bench {

// Reference implementation for the matched profiling trace. The same PMR pool
// is used under both page policies, including during node recycling.
class StlBook {
    struct Order {
        std::uint64_t id;
        std::uint64_t quantity;
    };

    struct PriceLevel {
        explicit PriceLevel(std::pmr::memory_resource* resource) : orders(resource) {}
        std::pmr::list<Order> orders;
        std::uint64_t quantity{};
    };

    using Levels = std::pmr::map<std::uint64_t, PriceLevel>;
    struct Location {
        Side side;
        Levels::iterator level;
        std::pmr::list<Order>::iterator order;
    };
    using IdMap = std::pmr::unordered_map<std::uint64_t, Location>;

public:
    StlBook(std::size_t capacity, std::pmr::memory_resource* resource)
        : pool_(resource), bids_(&pool_), asks_(&pool_), ids_(&pool_), capacity_(capacity) {
        ids_.reserve(capacity);
    }

    OrderResult submit(const Command& command, ExecutionSink sink = {}) {
        if (command.kind == CommandKind::Cancel) {
            const auto found = ids_.find(command.order_id);
            if (found == ids_.end()) return result(OrderStatus::UnknownOrderId);
            const auto available = found->second.order->quantity;
            const auto amount = command.quantity == 0 ? available : command.quantity;
            if (amount > available) return result(OrderStatus::InvalidQuantity);
            reduce(found, amount);
            return result(OrderStatus::Cancelled, 0, available - amount);
        }
        if (command.kind != CommandKind::Add)
            return result(OrderStatus::InvalidCommand);
        if (ids_.contains(command.order_id))
            return result(OrderStatus::DuplicateOrderId, 0, command.quantity);

        std::uint64_t remaining = command.quantity;
        auto& contra = command.side == Side::Buy ? asks_ : bids_;
        while (remaining != 0 && !contra.empty()) {
            const auto best = command.side == Side::Buy ? contra.begin() : std::prev(contra.end());
            const auto price = best->first;
            if (command.side == Side::Buy ? price > command.price_ticks : price < command.price_ticks) break;
            const auto& resting = best->second.orders.front();
            const auto amount = std::min(remaining, resting.quantity);
            sink.emit({command.order_id, resting.id, amount, price, command.side, {}});
            remaining -= amount;
            reduce(ids_.find(resting.id), amount);
        }
        const auto executed = command.quantity - remaining;
        if (remaining == 0 || command.time_in_force == TimeInForce::ImmediateOrCancel)
            return result(OrderStatus::Accepted, executed);
        if (ids_.size() == capacity_) return result(OrderStatus::CapacityExceeded, executed, remaining);

        auto& same = levels(command.side);
        const auto level = same.try_emplace(command.price_ticks, &pool_).first;
        level->second.orders.push_back({command.order_id, remaining});
        level->second.quantity += remaining;
        ids_.emplace(command.order_id, Location{command.side, level, std::prev(level->second.orders.end())});
        return result(OrderStatus::Accepted, executed, remaining);
    }

    BookSnapshot snapshot() const {
        BookSnapshot book{};
        book.live_orders = ids_.size();
        if (!bids_.empty()) book.best_bid = snapshot_level(*bids_.rbegin());
        if (!asks_.empty()) book.best_ask = snapshot_level(*asks_.begin());
        return book;
    }

private:
    Levels& levels(Side side) noexcept { return side == Side::Buy ? bids_ : asks_; }

    void reduce(IdMap::iterator found, std::uint64_t amount) {
        const auto position = found->second;
        auto& level = position.level->second;
        position.order->quantity -= amount;
        level.quantity -= amount;
        if (position.order->quantity != 0) return;
        level.orders.erase(position.order);
        if (level.orders.empty()) levels(position.side).erase(position.level);
        ids_.erase(found);
    }

    static LevelSnapshot snapshot_level(const Levels::value_type& level) noexcept {
        return {true, level.first, level.second.quantity, static_cast<std::uint32_t>(level.second.orders.size())};
    }

    OrderResult result(OrderStatus status, std::uint64_t executed = 0,
                       std::uint64_t remaining = 0) const noexcept {
        return {status, executed, remaining, ids_.size()};
    }

    std::pmr::unsynchronized_pool_resource pool_;
    Levels bids_;
    Levels asks_;
    IdMap ids_;
    std::size_t capacity_;
};

} // namespace hft::bench
