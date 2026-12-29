#include "hft/sim/itch_simulator.hpp"

#include "hft/feed/itch.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <deque>
#include <unordered_map>

namespace hft::sim {
namespace {

constexpr std::array sides{Side::Buy, Side::Sell};

std::size_t index(Side side) noexcept {
    return static_cast<std::size_t>(side);
}

Side opposite(Side side) noexcept {
    return side == Side::Buy ? Side::Sell : Side::Buy;
}

std::uint64_t level_key(Side side, std::uint32_t price) noexcept {
    return (static_cast<std::uint64_t>(price) << 1U) | index(side);
}

struct PublicOrder {
    std::uint64_t added_at_record;
    std::uint32_t price;
    std::uint32_t shares;
    Side side;
};

struct PublicLevel {
    std::uint64_t shares{};
    std::uint64_t taken{}; // conservative debit until the historical level empties
};

struct Quote {
    std::uint64_t signal_ns{};
    std::uint64_t arrival_ns{};
    std::uint64_t priority_cutoff{};
    std::uint64_t ahead{};
    std::uint32_t price{};
    std::uint32_t shares{};
};

using Prices = std::array<std::uint32_t, 2>;

struct DelayedPrices {
    std::uint64_t due;
    std::uint64_t signal_ns;
    Prices prices;
    std::uint64_t record{};
};

Prices prices_of(const BookSnapshot& snapshot) noexcept {
    return {static_cast<std::uint32_t>(snapshot.best_bid.price_ticks),
            static_cast<std::uint32_t>(snapshot.best_ask.price_ticks)};
}

bool two_sided(const Prices& prices) noexcept {
    return prices[0] != 0 && prices[0] < prices[1];
}

class Simulator {
public:
    Simulator(const SimulationConfig& config, FillSink sink, QuotePolicy policy)
        : config_(config), sink_(sink), policy_(policy) {}

    SimulationResult run(std::istream& archive) {
        const feed::ItchReplayConfig replay_config{.symbol = config_.symbol, .compact_prices = true};
        result_.replay = feed::replay_itch_binary_file(archive, replay_config, {this, observe, true});
        if (result_.replay.status == feed::ItchReplayStatus::Complete && !closed_)
            result_.error = "archive has no complete regular-hours trading window";
        const auto mark = static_cast<long double>(result_.mark_price4_twice) / 20'000;
        result_.gross_marked_pnl = result_.cash_before_fees + mark * static_cast<long double>(result_.inventory);
        result_.net_marked_pnl = result_.gross_marked_pnl + result_.maker_rebates - result_.taker_fees;
        return result_;
    }

private:
    static bool observe(void* context, std::uint64_t record, std::span<const std::byte> wire,
                        const BookSnapshot& snapshot) noexcept {
        auto& self = *static_cast<Simulator*>(context);
        try {
            auto event = feed::itch::decode(wire).event;
            event.sequence = record;
            return self.consume(event, snapshot);
        } catch (...) {
            self.result_.error = "simulation state allocation failed";
            return false;
        }
    }

    bool fail(const char* message) noexcept {
        result_.error = message;
        return false;
    }

    bool active() const noexcept {
        return market_hours_ && trading_ && now_ >= config_.window_start_ns && now_ < config_.window_end_ns;
    }

    bool consume(const MarketEvent& event, const BookSnapshot& snapshot) {
        // Preserve record order if an exchange timestamp moves backwards.
        if (event.timestamp_ns < now_) ++result_.timestamp_regressions;
        const auto timestamp = std::max(now_, event.timestamp_ns);
        const bool was_active = active();
        if (!advance_before(std::min(timestamp, config_.window_end_ns))) return false;
        now_ = timestamp;
        last_record_ = event.sequence;
        if (event.message_type == 'S') {
            const auto code = event.payload[0];
            if (code == std::byte{'Q'}) {
                if (opened_ || closed_) return fail("unexpected Start of Market Hours");
                market_hours_ = opened_ = true;
            } else if (code == std::byte{'M'}) {
                if (!market_hours_) return fail("unexpected End of Market Hours");
                market_hours_ = false;
                closed_ = true;
            } else if (code == std::byte{'C'} && market_hours_) {
                return fail("missing End of Market Hours");
            }
        } else if (event.message_type == 'H') {
            // ITCH Stock Trading Action state follows the eight-byte stock field.
            trading_ = event.payload[8] == std::byte{'T'};
        } else if (!apply_order(event)) {
            return false;
        }
        market_prices_ = prices_of(snapshot);
        if (!active()) {
            if (was_active) reset_quotes();
            return true;
        }
        if (two_sided(market_prices_))
            result_.mark_price4_twice = static_cast<std::uint64_t>(market_prices_[0]) + market_prices_[1];
        const DelayedPrices observation{now_ + config_.feed_latency_ns, now_, market_prices_, last_record_};
        if (!feed_queue_.empty() && feed_queue_.back().due == observation.due)
            feed_queue_.back() = observation; // publish the last book at this timestamp
        else
            feed_queue_.push_back(observation);
        return true;
    }

    void reset_quotes() {
        for (const auto side : sides) cancel(side);
        feed_queue_.clear();
        exchange_queue_.clear();
        next_decision_ = 0;
    }

    bool advance_before(std::uint64_t timestamp) {
        // At the same timestamp, process historical records first, then order
        // arrivals, then delayed feed observations. Preserve FIFO within each queue.
        while (true) {
            const auto feed_due = feed_queue_.empty() ? timestamp : feed_queue_.front().due;
            const auto exchange_due = exchange_queue_.empty() ? timestamp : exchange_queue_.front().due;
            const auto due = std::min(feed_due, exchange_due);
            if (due >= timestamp) return true;
            now_ = due;
            if (exchange_due <= feed_due) {
                const auto order = exchange_queue_.front();
                exchange_queue_.pop_front();
                for (const auto side : sides)
                    if (quotes_[index(side)].price != order.prices[index(side)]) cancel(side);
                for (const auto side : sides)
                    if (!apply_quote(side, order)) return false;
            } else {
                const auto observation = feed_queue_.front();
                feed_queue_.pop_front();
                const bool valid = two_sided(observation.prices);
                if (due < next_decision_ || (!valid && exchange_queue_.empty() &&
                    quotes_[0].shares == 0 && quotes_[1].shares == 0)) continue;
                Prices desired{};
                if (valid) {
                    desired = observation.prices;
                    if (policy_.quote != nullptr) {
                        const QuoteObservation input{observation.record, observation.signal_ns,
                            desired[0], desired[1], result_.inventory};
                        QuotePrices prices{};
                        if (!policy_.quote(policy_.context, input, prices))
                            return fail("quote policy failed");
                        desired = {prices.bid_price4, prices.ask_price4};
                        if (desired[1] != 0 && desired[0] >= desired[1])
                            return fail("quote policy returned crossed prices");
                    }
                }
                next_decision_ = due + config_.quote_interval_ns;
                ++result_.decisions;
                exchange_queue_.push_back({due + config_.order_latency_ns, observation.signal_ns, desired});
            }
        }
    }

    bool apply_order(const MarketEvent& event) {
        const auto payload = normalized_order_payload(event);
        if (event.kind == MarketEventKind::Add)
            return add_public(payload, payload.side, event.sequence);
        const bool replace = event.kind == MarketEventKind::Replace;
        const auto id = replace ? payload.target_order_id : payload.order_id;
        const auto found = orders_.find(id);
        if (found == orders_.end()) return fail("public order missing from simulation");
        const auto resting = found->second;
        const auto amount = replace || event.kind == MarketEventKind::Delete
            ? resting.shares : payload.quantity;
        const auto key = level_key(resting.side, resting.price);
        auto level = levels_.find(key);
        if (amount > resting.shares || level == levels_.end() || amount > level->second.shares)
            return fail("public queue quantities are inconsistent");

        auto& quote = quotes_[index(resting.side)];
        if (active() && quote.shares != 0 && quote.price == resting.price) {
            const bool execution = event.kind == MarketEventKind::Execute;
            if (resting.added_at_record <= quote.priority_cutoff) {
                if (amount > quote.ahead) return fail("FIFO quantity ahead underflow");
                quote.ahead -= amount;
                (execution ? result_.shares_ahead_executed : result_.shares_ahead_cancelled) += amount;
            } else if (quote.ahead == 0 && execution &&
                       (event.message_type == 'E' ||
                        (payload.flags == 1 && payload.price_units == resting.price))) {
                const auto filled = std::min(quote.shares, amount);
                quote.shares -= filled;
                if (!fill(resting.side, filled, quote.price, true, quote, id)) return false;
            }
        }

        level->second.shares -= amount;
        if (level->second.shares == 0) levels_.erase(level);
        if (amount == resting.shares) orders_.erase(found);
        else found->second.shares -= amount;
        return !replace || add_public(payload, resting.side, event.sequence);
    }

    bool add_public(const MarketOrderPayload& payload, Side side, std::uint64_t record) {
        const auto [order, inserted] = orders_.try_emplace(payload.order_id,
            PublicOrder{record, payload.price_units, payload.quantity, side});
        if (!inserted) return fail("duplicate public order in simulation");
        levels_[level_key(side, payload.price_units)].shares += order->second.shares;
        return true;
    }

    void cancel(Side side) noexcept {
        auto& quote = quotes_[index(side)];
        if (quote.shares == 0) return;
        ++result_.cancelled;
        quote = {};
    }

    bool apply_quote(Side side, const DelayedPrices& order) {
        auto& quote = quotes_[index(side)];
        const auto price = order.prices[index(side)];
        if (quote.shares != 0 && quote.price == price) return true; // retain FIFO priority
        if (price == 0) return true;

        const auto signed_inventory = side == Side::Buy ? result_.inventory : -result_.inventory;
        const auto room = static_cast<std::int64_t>(config_.inventory_limit) - signed_inventory;
        if (room <= 0) return true;
        const auto size = static_cast<std::uint32_t>(std::min<std::int64_t>(room, config_.quote_size));
        const auto other = opposite(side);
        const auto contra = market_prices_[index(other)];
        const bool crosses = contra != 0 && (side == Side::Buy ? price >= contra : price <= contra);
        const Quote incoming{order.signal_ns, order.due, last_record_, 0, price, size};
        if (crosses) {
            if (!config_.take_on_cross) {
                ++result_.crossing_rejections;
                return true;
            }
            auto& level = levels_.at(level_key(other, contra));
            const auto available = level.shares - std::min(level.taken, level.shares);
            const auto filled = static_cast<std::uint32_t>(std::min<std::uint64_t>(available, size));
            level.taken += filled;
            return filled == 0 || fill(side, filled, contra, false, incoming, 0);
        }
        quote = incoming;
        const auto level = levels_.find(level_key(side, price));
        if (level != levels_.end()) quote.ahead = level->second.shares;
        result_.max_shares_ahead = std::max(result_.max_shares_ahead, quote.ahead);
        ++result_.posted;
        return true;
    }

    bool fill(Side side, std::uint32_t shares, std::uint32_t price, bool maker,
              const Quote& quote, std::uint64_t public_order) {
        const auto delta = side == Side::Buy ? static_cast<std::int64_t>(shares)
                                            : -static_cast<std::int64_t>(shares);
        result_.inventory += delta;
        const auto abs_inventory = static_cast<std::uint64_t>(std::abs(result_.inventory));
        if (abs_inventory > config_.inventory_limit) return fail("inventory limit breached");
        result_.peak_abs_inventory = std::max(result_.peak_abs_inventory, abs_inventory);
        result_.cash_before_fees -= static_cast<long double>(price) * static_cast<long double>(delta) / 10'000;
        const auto notional = static_cast<long double>(price) * shares / 10'000;
        const auto fee = notional * (maker ? -config_.maker_rebate_bps : config_.taker_fee_bps) / 10'000;
        if (maker) {
            ++result_.maker_fills;
            result_.maker_shares += shares;
            result_.maker_rebates -= fee;
        } else {
            ++result_.taker_fills;
            result_.taker_shares += shares;
            result_.taker_fees += fee;
        }
        return !sink_.write || sink_.write(sink_.context,
            {last_record_, quote.signal_ns, quote.arrival_ns, now_, quote.priority_cutoff, public_order,
             side, price, shares, maker, fee, result_.inventory}) || fail("fill sink failed");
    }

    const SimulationConfig& config_;
    FillSink sink_;
    QuotePolicy policy_;
    SimulationResult result_{};
    std::unordered_map<std::uint64_t, PublicOrder> orders_;
    std::unordered_map<std::uint64_t, PublicLevel> levels_;
    std::deque<DelayedPrices> feed_queue_;
    std::deque<DelayedPrices> exchange_queue_;
    std::array<Quote, 2> quotes_{};
    Prices market_prices_{};
    std::uint64_t now_{};
    std::uint64_t last_record_{};
    std::uint64_t next_decision_{};
    bool opened_{};
    bool closed_{};
    bool market_hours_{};
    bool trading_{};
};

} // namespace

SimulationResult simulate_itch(std::istream& archive, const SimulationConfig& config, FillSink sink,
                               QuotePolicy policy) {
    constexpr std::uint64_t max_delay_ns = 86'400'000'000'000;
    if (config.symbol.empty() || config.feed_latency_ns > max_delay_ns ||
        config.order_latency_ns > max_delay_ns || config.quote_interval_ns > max_delay_ns ||
        config.quote_interval_ns == 0 || config.quote_size == 0 ||
        config.inventory_limit < config.quote_size || !std::isfinite(config.maker_rebate_bps) ||
        !std::isfinite(config.taker_fee_bps) || std::abs(config.maker_rebate_bps) > 10'000 ||
        config.taker_fee_bps < 0 || config.taker_fee_bps > 10'000 ||
        config.window_start_ns >= config.window_end_ns)
        return {.error = "invalid simulation configuration"};
    return Simulator(config, sink, policy).run(archive);
}

} // namespace hft::sim
