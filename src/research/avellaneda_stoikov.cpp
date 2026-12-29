#include "hft/research/avellaneda_stoikov.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstdlib>
#include <string>
#include <string_view>

namespace hft::research {
namespace {

constexpr double price4_per_dollar = 10'000;

template <typename Integer>
bool parse_integer(std::string_view text, Integer& value) noexcept {
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    return error == std::errc{} && end == text.data() + text.size();
}

bool parse_decimal(std::string_view text, double& value) {
    const std::string field(text);
    char* end{};
    value = std::strtod(field.c_str(), &end);
    return end != field.c_str() && end == field.c_str() + field.size() && std::isfinite(value);
}

std::uint32_t quote_price(double price, const QuoteConfig& config, bool bid) noexcept {
    const auto ticks = price / config.tick_price4;
    const auto rounded = (bid ? std::floor(ticks) : std::ceil(ticks)) * config.tick_price4;
    if (rounded <= 0 || rounded > UINT32_MAX) return 0;
    return static_cast<std::uint32_t>(rounded);
}

} // namespace

bool valid_quote_config(const QuoteConfig& config) noexcept {
    return std::isfinite(config.gamma) && config.gamma > 0 &&
        std::isfinite(config.kappa) && config.kappa > 0 &&
        std::isfinite(config.horizon_seconds) && config.horizon_seconds > 0 &&
        config.tick_price4 > 0;
}

bool avellaneda_stoikov(const QuoteConfig& config, const sim::QuoteObservation& observation,
                       double fair_price4, double variance_per_second, sim::QuotePrices& prices) noexcept {
    prices = {};
    if (!valid_quote_config(config) || !std::isfinite(fair_price4) || fair_price4 <= 0 ||
        !std::isfinite(variance_per_second) || variance_per_second < 0 ||
        observation.bid_price4 == 0 || observation.bid_price4 >= observation.ask_price4)
        return false;

    const double risk = config.gamma * variance_per_second * config.horizon_seconds;
    const double reservation = fair_price4 / price4_per_dollar -
                               static_cast<double>(observation.inventory) * risk;
    const double half_spread = risk / 2 + std::log1p(config.gamma / config.kappa) / config.gamma;
    const double bid = (reservation - half_spread) * price4_per_dollar;
    const double ask = (reservation + half_spread) * price4_per_dollar;
    if (!std::isfinite(bid) || !std::isfinite(ask)) return false;
    prices.bid_price4 = quote_price(std::min(bid, static_cast<double>(observation.bid_price4)), config, true);
    prices.ask_price4 = quote_price(std::max(ask, static_cast<double>(observation.ask_price4)), config, false);
    return true;
}

ResearchQuotes::ResearchQuotes(std::istream& csv, QuoteConfig config) : csv_(csv), config_(config) {
    std::string header;
    std::getline(csv_, header);
    if (!valid_quote_config(config_)) error_ = "invalid Avellaneda–Stoikov parameters";
    else if (header != "record,timestamp_ns,bid_price4,ask_price4,fair_price4,variance_usd2_per_s")
        error_ = "invalid research signal CSV header";
    else if (read_next() && next_.record == 0) error_ = "research signal CSV is empty";
}

sim::QuotePolicy ResearchQuotes::policy() noexcept {
    return {this, quote};
}

bool ResearchQuotes::quote(void* context, const sim::QuoteObservation& input,
                           sim::QuotePrices& prices) noexcept {
    auto& self = *static_cast<ResearchQuotes*>(context);
    try {
        return self.consume(input, prices);
    } catch (...) {
        self.error_ = "could not read research signals";
        return false;
    }
}

bool ResearchQuotes::consume(const sim::QuoteObservation& input, sim::QuotePrices& prices) {
    while (next_.record != 0 && next_.record < input.record)
        if (!read_next()) return false;
    if (next_.record != input.record) return true;
    if (next_.timestamp != input.timestamp_ns || next_.bid != input.bid_price4 ||
        next_.ask != input.ask_price4) {
        error_ = "research signal does not match the replay book and timestamp";
        return false;
    }
    const double fair = config_.use_signal_fair_value ? next_.fair :
        (static_cast<double>(input.bid_price4) + input.ask_price4) / 2;
    if (!avellaneda_stoikov(config_, input, fair, next_.variance, prices)) {
        error_ = "Avellaneda–Stoikov calculation failed";
        return false;
    }
    ++used_;
    return true;
}

bool ResearchQuotes::read_next() {
    next_ = {};
    std::string line;
    if (!std::getline(csv_, line)) {
        if (csv_.eof() && !csv_.bad()) return true;
        error_ = "could not read research signal CSV";
        return false;
    }
    std::string_view remaining(line);
    std::array<std::string_view, 6> fields{};
    for (std::size_t i = 0; i + 1 < fields.size(); ++i) {
        const auto comma = remaining.find(',');
        if (comma == std::string_view::npos) {
            error_ = "incomplete research signal CSV row";
            return false;
        }
        fields[i] = remaining.substr(0, comma);
        remaining.remove_prefix(comma + 1);
    }
    fields.back() = remaining;
    if (!parse_integer(fields[0], next_.record) || !parse_integer(fields[1], next_.timestamp) ||
        !parse_integer(fields[2], next_.bid) || !parse_integer(fields[3], next_.ask) ||
        !parse_decimal(fields[4], next_.fair) || !parse_decimal(fields[5], next_.variance) ||
        next_.record <= last_record_ || next_.timestamp < last_timestamp_ ||
        next_.bid == 0 || next_.bid >= next_.ask || next_.fair <= 0 || next_.variance < 0) {
        error_ = "invalid or out-of-order research signal CSV row";
        return false;
    }
    last_record_ = next_.record;
    last_timestamp_ = next_.timestamp;
    return true;
}

bool ResearchQuotes::finish() {
    while (next_.record != 0)
        if (!read_next()) return false;
    if (used_ == 0) error_ = "no research signals matched simulation decisions";
    return error_ == nullptr;
}

} // namespace hft::research
