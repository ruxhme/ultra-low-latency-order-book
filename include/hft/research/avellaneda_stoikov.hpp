#pragma once

#include "hft/sim/itch_simulator.hpp"

#include <istream>

namespace hft::research {

struct QuoteConfig {
    double gamma{0.001};
    double kappa{120.0};
    double horizon_seconds{5.0};
    std::uint32_t tick_price4{100};
    bool use_signal_fair_value{true};
};

[[nodiscard]] bool valid_quote_config(const QuoteConfig& config) noexcept;
[[nodiscard]] bool avellaneda_stoikov(const QuoteConfig& config, const sim::QuoteObservation& observation,
                                     double fair_price4, double variance_per_second,
                                     sim::QuotePrices& prices) noexcept;

class ResearchQuotes {
public:
    ResearchQuotes(std::istream& csv, QuoteConfig config);
    [[nodiscard]] sim::QuotePolicy policy() noexcept;
    [[nodiscard]] const char* error() const noexcept { return error_; }
    [[nodiscard]] std::uint64_t used() const noexcept { return used_; }
    [[nodiscard]] bool finish();

private:
    struct Signal {
        std::uint64_t record{};
        std::uint64_t timestamp{};
        std::uint32_t bid{};
        std::uint32_t ask{};
        double fair{};
        double variance{};
    };

    static bool quote(void*, const sim::QuoteObservation&, sim::QuotePrices&) noexcept;
    bool consume(const sim::QuoteObservation&, sim::QuotePrices&);
    bool read_next();

    std::istream& csv_;
    QuoteConfig config_;
    const char* error_{};
    Signal next_{};
    std::uint64_t last_record_{};
    std::uint64_t last_timestamp_{};
    std::uint64_t used_{};
};

} // namespace hft::research
