#include "hft/order_book.hpp"

#include <algorithm>
#include <limits>
#include <memory>
#include <stdexcept>
#include <utility>

namespace hft {
namespace {

std::size_t checked_price_count(const OrderBookConfig& config) {
    if (config.minimum_price_ticks == 0 ||
        config.maximum_price_ticks < config.minimum_price_ticks ||
        config.price_units_per_tick == 0)
        throw std::invalid_argument("invalid configured price range");
    const auto span = config.maximum_price_ticks - config.minimum_price_ticks;
    if (span >= std::numeric_limits<std::size_t>::max() - 63U)
        throw std::length_error("configured price range is too large");
    return static_cast<std::size_t>(span + 1U);
}

std::size_t checked_id_map_capacity(std::size_t maximum_orders) {
    if (maximum_orders == 0 || maximum_orders >= static_cast<std::size_t>(UINT32_MAX))
        throw std::invalid_argument("maximum_live_orders is outside the supported range");
    if (maximum_orders > std::numeric_limits<std::size_t>::max() / 2U)
        throw std::length_error("order ID table capacity overflow");
    const auto required = maximum_orders * 2U;
    std::size_t capacity = 1;
    while (capacity < required) {
        if (capacity > std::numeric_limits<std::size_t>::max() / 2U)
            throw std::length_error("order ID table capacity overflow");
        capacity *= 2U;
    }
    return capacity;
}

bool valid_side(Side side) noexcept { return side == Side::Buy || side == Side::Sell; }
bool valid_tif(TimeInForce tif) noexcept {
    return tif == TimeInForce::GoodTillCancel || tif == TimeInForce::ImmediateOrCancel;
}

} // namespace

OrderBook::OrderBook(OrderBookConfig config, std::pmr::memory_resource* resource)
    : config_(config),
      price_count_(checked_price_count(config)),
      id_map_mask_(checked_id_map_capacity(config.maximum_live_orders) - 1U),
      bids_(price_count_, resource),
      asks_(price_count_, resource),
      bid_prices_(price_count_, resource),
      ask_prices_(price_count_, resource),
      orders_(config.maximum_live_orders, resource),
      free_orders_(resource),
      id_map_(id_map_mask_ + 1U, resource) {
    free_orders_.reserve(config.maximum_live_orders);
    for (std::size_t i = config.maximum_live_orders; i > 0; --i)
        free_orders_.push_back(static_cast<std::uint32_t>(i - 1U));
}

OrderBook& OrderBook::operator=(OrderBook&& other) noexcept {
    // Move construction adopts the source resource. PMR vector move assignment
    // across unequal resources could allocate and fail inside a snapshot handoff.
    if (this != &other) {
        std::destroy_at(this);
        std::construct_at(this, std::move(other));
    }
    return *this;
}

OrderResult OrderBook::result(OrderStatus status, std::uint64_t executed,
                              std::uint64_t remaining) const noexcept {
    return {status, executed, remaining, live_orders_};
}

bool OrderBook::price_in_range(std::uint64_t price) const noexcept {
    return price >= config_.minimum_price_ticks && price <= config_.maximum_price_ticks;
}

bool OrderBook::convert_market_price(std::uint32_t price_units,
                                    std::uint64_t& price_ticks) const noexcept {
    if (price_units % config_.price_units_per_tick != 0) return false;
    const auto converted = price_units / config_.price_units_per_tick;
    price_ticks = converted;
    return price_in_range(price_ticks);
}

std::size_t OrderBook::price_index(std::uint64_t price) const noexcept {
    return static_cast<std::size_t>(price - config_.minimum_price_ticks);
}

std::uint64_t OrderBook::hash_id(std::uint64_t id) const noexcept {
    id ^= id >> 30U;
    id *= 0xbf58476d1ce4e5b9ULL;
    id ^= id >> 27U;
    id *= 0x94d049bb133111ebULL;
    id ^= id >> 31U;
    return id;
}

std::uint32_t OrderBook::find_order(std::uint64_t id) const noexcept {
    auto slot = static_cast<std::size_t>(hash_id(id)) & id_map_mask_;
    for (std::size_t probe = 0; probe < id_map_.size(); ++probe) {
        const auto& entry = id_map_[slot];
        if (entry.state == 0) return no_order;
        if (entry.state == 1 && entry.id == id) return entry.order_index;
        slot = (slot + 1U) & id_map_mask_;
    }
    return no_order;
}

bool OrderBook::insert_id(std::uint64_t id, std::uint32_t order_index) noexcept {
    auto slot = static_cast<std::size_t>(hash_id(id)) & id_map_mask_;
    for (std::size_t probe = 0; probe < id_map_.size(); ++probe) {
        auto& entry = id_map_[slot];
        if (entry.state == 0) {
            entry = {id, order_index, 1};
            return true;
        }
        slot = (slot + 1U) & id_map_mask_;
    }
    return false;
}

void OrderBook::erase_id(std::uint64_t id) noexcept {
    auto slot = static_cast<std::size_t>(hash_id(id)) & id_map_mask_;
    for (std::size_t probe = 0; probe < id_map_.size(); ++probe) {
        const auto& entry = id_map_[slot];
        if (entry.state == 0) return;
        if (entry.state == 1 && entry.id == id) {
            auto hole = slot;
            auto next = (hole + 1U) & id_map_mask_;
            while (id_map_[next].state == 1) {
                const auto home = static_cast<std::size_t>(hash_id(id_map_[next].id)) & id_map_mask_;
                const auto distance_to_hole = (hole - home) & id_map_mask_;
                const auto distance_to_next = (next - home) & id_map_mask_;
                if (distance_to_hole < distance_to_next) {
                    id_map_[hole] = id_map_[next];
                    hole = next;
                }
                next = (next + 1U) & id_map_mask_;
            }
            id_map_[hole] = {};
            return;
        }
        slot = (slot + 1U) & id_map_mask_;
    }
}

bool OrderBook::insert_resting(std::uint64_t id, Side side, std::uint64_t price,
                               std::uint64_t quantity) noexcept {
    if (free_orders_.empty() || !price_in_range(price) || quantity == 0) return false;
    auto& levels = side == Side::Buy ? bids_ : asks_;
    auto& bitmap = side == Side::Buy ? bid_prices_ : ask_prices_;
    auto& level = levels[price_index(price)];
    if (quantity > std::numeric_limits<std::uint64_t>::max() - level.aggregate_quantity)
        return false;

    const auto order_index = free_orders_.back();
    if (!insert_id(id, order_index)) return false;
    free_orders_.pop_back();

    auto& order = orders_[order_index];
    order = {id, quantity, price, level.tail, no_order, side, true};
    if (level.tail == no_order) {
        level.head = order_index;
    } else {
        orders_[level.tail].next = order_index;
    }
    level.tail = order_index;
    ++level.order_count;
    level.aggregate_quantity += quantity;
    bitmap.set(price_index(price));
    ++live_orders_;
    return true;
}

void OrderBook::unlink_and_release(std::uint32_t order_index,
                                   bool quantity_already_removed) noexcept {
    auto& order = orders_[order_index];
    auto& levels = order.side == Side::Buy ? bids_ : asks_;
    auto& bitmap = order.side == Side::Buy ? bid_prices_ : ask_prices_;
    const auto index = price_index(order.price_ticks);
    auto& level = levels[index];
    if (!quantity_already_removed) level.aggregate_quantity -= order.quantity;
    if (order.previous == no_order) level.head = order.next;
    else orders_[order.previous].next = order.next;
    if (order.next == no_order) level.tail = order.previous;
    else orders_[order.next].previous = order.previous;
    --level.order_count;
    if (level.order_count == 0) {
        level.head = no_order;
        level.tail = no_order;
        level.aggregate_quantity = 0;
        bitmap.clear(index);
    }
    erase_id(order.id);
    order = {};
    free_orders_.push_back(order_index);
    --live_orders_;
}

OrderResult OrderBook::add(const Command& command, ExecutionSink sink) noexcept {
    if (!valid_side(command.side) || !valid_tif(command.time_in_force))
        return result(OrderStatus::InvalidCommand);
    if (command.quantity == 0) return result(OrderStatus::InvalidQuantity);
    if (!price_in_range(command.price_ticks)) return result(OrderStatus::InvalidPrice);
    if (find_order(command.order_id) != no_order)
        return result(OrderStatus::DuplicateOrderId, 0, command.quantity);

    auto remaining = command.quantity;
    std::uint64_t executed = 0;
    while (remaining != 0) {
        const auto opposite_index = command.side == Side::Buy ? ask_prices_.first()
                                                               : bid_prices_.last();
        if (opposite_index == PriceBitmap::npos) break;
        const auto opposite_price = config_.minimum_price_ticks +
                                    static_cast<std::uint64_t>(opposite_index);
        const bool crosses = command.side == Side::Buy ? opposite_price <= command.price_ticks
                                                       : opposite_price >= command.price_ticks;
        if (!crosses) break;

        auto& levels = command.side == Side::Buy ? asks_ : bids_;
        auto& level = levels[opposite_index];
        const auto resting_index = level.head;
        if (resting_index == no_order) break; // defensive: bitmap and level must agree
        auto& resting = orders_[resting_index];
        const auto fill_quantity = std::min(remaining, resting.quantity);
        level.aggregate_quantity -= fill_quantity;
        resting.quantity -= fill_quantity;
        remaining -= fill_quantity;
        executed += fill_quantity;
        sink.emit({command.order_id, resting.id, fill_quantity, resting.price_ticks, command.side, {}});
        if (resting.quantity == 0) unlink_and_release(resting_index, true);
    }

    if (remaining == 0 || command.time_in_force == TimeInForce::ImmediateOrCancel)
        return result(OrderStatus::Accepted, executed, 0);
    if (free_orders_.empty()) return result(OrderStatus::CapacityExceeded, executed, remaining);
    if (!insert_resting(command.order_id, command.side, command.price_ticks, remaining))
        return result(OrderStatus::CapacityExceeded, executed, remaining);
    return result(OrderStatus::Accepted, executed, remaining);
}

OrderResult OrderBook::cancel(std::uint64_t id, std::uint64_t quantity) noexcept {
    const auto order_index = find_order(id);
    if (order_index == no_order) return result(OrderStatus::UnknownOrderId);
    auto& order = orders_[order_index];
    const auto cancel_quantity = quantity == 0 ? order.quantity : quantity;
    if (cancel_quantity > order.quantity) return result(OrderStatus::InvalidQuantity);
    if (cancel_quantity == order.quantity) {
        unlink_and_release(order_index, false);
    } else {
        auto& levels = order.side == Side::Buy ? bids_ : asks_;
        levels[price_index(order.price_ticks)].aggregate_quantity -= cancel_quantity;
        order.quantity -= cancel_quantity;
    }
    return result(OrderStatus::Cancelled);
}

OrderResult OrderBook::replace(const Command& command, ExecutionSink sink) noexcept {
    const auto old_index = find_order(command.target_order_id);
    if (old_index == no_order) return result(OrderStatus::UnknownOrderId);
    const auto old_side = orders_[old_index].side;
    if (!valid_side(command.side) || command.side != old_side || !valid_tif(command.time_in_force))
        return result(OrderStatus::InvalidCommand);
    if (command.quantity == 0) return result(OrderStatus::InvalidQuantity);
    if (!price_in_range(command.price_ticks)) return result(OrderStatus::InvalidPrice);
    if (command.order_id == command.target_order_id || find_order(command.order_id) != no_order)
        return result(OrderStatus::DuplicateOrderId);

    unlink_and_release(old_index, false);
    Command replacement = command;
    replacement.kind = CommandKind::Add;
    const auto added = add(replacement, sink);
    const auto status = added.status == OrderStatus::Accepted ? OrderStatus::Replaced : added.status;
    return result(status, added.executed_quantity, added.remaining_quantity);
}

OrderResult OrderBook::submit(const Command& command, ExecutionSink sink) noexcept {
    if (command.instrument_id != config_.instrument_id)
        return result(OrderStatus::InvalidCommand);
    switch (command.kind) {
    case CommandKind::Add: return add(command, sink);
    case CommandKind::Cancel: return cancel(command.order_id, command.quantity);
    case CommandKind::Replace: return replace(command, sink);
    }
    return result(OrderStatus::InvalidCommand);
}

bool OrderBook::apply_market_event(const MarketEvent& event) noexcept {
    if (event.kind == MarketEventKind::Trade ||
        event.kind == MarketEventKind::Administrative) return true;
    if (event.instrument_id != config_.instrument_id) return false;
    const auto order = normalized_order_payload(event);

    if (event.kind == MarketEventKind::Add) {
        std::uint64_t price{};
        if (!valid_side(order.side) || order.quantity == 0 ||
            !convert_market_price(order.price_units, price) ||
            find_order(order.order_id) != no_order) return false;
        return insert_resting(order.order_id, order.side, price, order.quantity);
    }

    if (event.kind == MarketEventKind::Execute || event.kind == MarketEventKind::Cancel) {
        if (order.quantity == 0) return false;
        return cancel(order.order_id, order.quantity).status == OrderStatus::Cancelled;
    }

    if (event.kind == MarketEventKind::Delete)
        return cancel(order.order_id, 0).status == OrderStatus::Cancelled;

    if (event.kind == MarketEventKind::Replace) {
        const auto old_index = find_order(order.target_order_id);
        std::uint64_t new_price{};
        if (old_index == no_order || order.order_id == order.target_order_id ||
            find_order(order.order_id) != no_order || order.quantity == 0 ||
            !convert_market_price(order.price_units, new_price)) return false;

        const auto old_side = orders_[old_index].side;
        auto& new_levels = old_side == Side::Buy ? bids_ : asks_;
        auto replacement_quantity = new_levels[price_index(new_price)].aggregate_quantity;
        const auto& old_order = orders_[old_index];
        if (old_order.side == old_side && old_order.price_ticks == new_price)
            replacement_quantity -= old_order.quantity;
        if (order.quantity > std::numeric_limits<std::uint64_t>::max() - replacement_quantity)
            return false;

        unlink_and_release(old_index, false);
        return insert_resting(order.order_id, old_side, new_price, order.quantity);
    }
    return false;
}

LevelSnapshot OrderBook::level_snapshot(Side side, std::size_t index) const noexcept {
    const auto& levels = side == Side::Buy ? bids_ : asks_;
    const auto& level = levels[index];
    if (level.order_count == 0) return {};
    return {true, config_.minimum_price_ticks + static_cast<std::uint64_t>(index),
            level.aggregate_quantity, level.order_count};
}

BookSnapshot OrderBook::snapshot() const noexcept {
    BookSnapshot book{};
    book.live_orders = live_orders_;
    const auto bid = bid_prices_.last();
    const auto ask = ask_prices_.first();
    if (bid != PriceBitmap::npos) book.best_bid = level_snapshot(Side::Buy, bid);
    if (ask != PriceBitmap::npos) book.best_ask = level_snapshot(Side::Sell, ask);
    return book;
}

void OrderBook::depth(std::span<LevelSnapshot> bids, std::span<LevelSnapshot> asks) const noexcept {
    if (!bids.empty()) {
        auto price = bid_prices_.last();
        for (auto& level : bids) {
            level = price == PriceBitmap::npos ? LevelSnapshot{} : level_snapshot(Side::Buy, price);
            price = price == PriceBitmap::npos || price == 0 ? PriceBitmap::npos
                                                          : bid_prices_.last_at_or_before(price - 1);
        }
    }
    if (!asks.empty()) {
        auto price = ask_prices_.first();
        for (auto& level : asks) {
            level = price == PriceBitmap::npos ? LevelSnapshot{} : level_snapshot(Side::Sell, price);
            price = price == PriceBitmap::npos ? PriceBitmap::npos : ask_prices_.first_at_or_after(price + 1);
        }
    }
}

} // namespace hft
