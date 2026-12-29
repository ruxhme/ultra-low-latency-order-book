#pragma once

#include "hft/feed/itch_replay.hpp"

#include <cstdint>
#include <istream>
#include <string_view>

namespace hft::sim {

struct SimulationConfig {
    std::string_view symbol;
    std::uint64_t feed_latency_ns{10'000};
    std::uint64_t order_latency_ns{10'000};
    std::uint64_t quote_interval_ns{10'000'000};
    std::uint32_t quote_size{100};
    std::uint32_t inventory_limit{500};
    double maker_rebate_bps{0.2};
    double taker_fee_bps{0.3};
    bool take_on_cross{};
    std::uint64_t window_start_ns{};
    std::uint64_t window_end_ns{UINT64_MAX};
};

struct Fill {
    std::uint64_t source_record;
    std::uint64_t signal_ns;
    std::uint64_t arrival_ns;
    std::uint64_t fill_ns;
    std::uint64_t priority_cutoff_record;
    std::uint64_t public_order_id; // zero for an IOC against aggregate displayed depth
    Side side;
    std::uint32_t price4;
    std::uint32_t shares;
    bool maker;
    long double signed_fee; // dollars paid, negative for a rebate
    std::int64_t inventory;
};

struct FillSink {
    void* context{};
    bool (*write)(void*, const Fill&) noexcept{};
};

struct QuoteObservation {
    std::uint64_t record;
    std::uint64_t timestamp_ns;
    std::uint32_t bid_price4;
    std::uint32_t ask_price4;
    std::int64_t inventory;
};

struct QuotePrices {
    std::uint32_t bid_price4{};
    std::uint32_t ask_price4{};
};

struct QuotePolicy {
    void* context{};
    bool (*quote)(void*, const QuoteObservation&, QuotePrices&) noexcept{};
};

struct SimulationResult {
    feed::ItchReplayResult replay;
    const char* error{};
    std::uint64_t decisions{};
    std::uint64_t posted{};
    std::uint64_t cancelled{};
    std::uint64_t crossing_rejections{};
    std::uint64_t maker_fills{};
    std::uint64_t taker_fills{};
    std::uint64_t maker_shares{};
    std::uint64_t taker_shares{};
    std::uint64_t shares_ahead_executed{};
    std::uint64_t shares_ahead_cancelled{};
    std::uint64_t max_shares_ahead{};
    std::uint64_t timestamp_regressions{};
    std::int64_t inventory{};
    std::uint64_t peak_abs_inventory{};
    long double maker_rebates{};
    long double taker_fees{};
    long double cash_before_fees{};
    std::uint64_t mark_price4_twice{}; // preserves a half Price(4) unit midpoint
    long double gross_marked_pnl{};
    long double net_marked_pnl{};
};

[[nodiscard]] SimulationResult simulate_itch(std::istream& archive,
                                              const SimulationConfig& config,
                                              FillSink sink = {}, QuotePolicy policy = {});

} // namespace hft::sim
