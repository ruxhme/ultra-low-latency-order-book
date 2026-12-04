#pragma once

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace hft::metrics {

// Fixed-memory log-linear histogram with 256 sub-buckets per power of two.
// It has bounded recording cost and reports percentile lower bounds to within
// roughly 0.4% for large values. Counters and storage are allocated up front.
class LatencyHistogram final {
public:
    LatencyHistogram() : counts_(1U + 64U * 256U, 0) {}

    void record(std::uint64_t value) noexcept {
        const auto index = bucket_index(value);
        ++counts_[index];
        ++total_;
        maximum_ = std::max(maximum_, value);
    }

    [[nodiscard]] std::uint64_t percentile(double p) const noexcept {
        if (total_ == 0) return 0;
        p = std::clamp(p, 0.0, 1.0);
        const auto target = std::max<std::uint64_t>(
            1U, static_cast<std::uint64_t>(std::ceil(p * static_cast<double>(total_))));
        std::uint64_t seen = 0;
        for (std::size_t i = 0; i < counts_.size(); ++i) {
            seen += counts_[i];
            if (seen >= target) return bucket_lower_bound(i);
        }
        return maximum_;
    }

    [[nodiscard]] std::uint64_t count() const noexcept { return total_; }
    [[nodiscard]] std::uint64_t maximum() const noexcept { return maximum_; }

private:
    static std::size_t bucket_index(std::uint64_t value) noexcept {
        if (value == 0) return 0;
        const auto exponent = static_cast<unsigned>(std::bit_width(value) - 1);
        const std::uint64_t base = std::uint64_t{1} << exponent;
        const unsigned shift = exponent > 8U ? exponent - 8U : 0U;
        const auto sub_bucket = static_cast<std::size_t>((value - base) >> shift);
        return 1U + static_cast<std::size_t>(exponent) * 256U +
               std::min<std::size_t>(sub_bucket, 255U);
    }

    static std::uint64_t bucket_lower_bound(std::size_t index) noexcept {
        if (index == 0) return 0;
        const auto adjusted = index - 1U;
        const auto exponent = static_cast<unsigned>(adjusted / 256U);
        const auto sub_bucket = static_cast<std::uint64_t>(adjusted % 256U);
        const std::uint64_t base = std::uint64_t{1} << exponent;
        const unsigned shift = exponent > 8U ? exponent - 8U : 0U;
        return base + (sub_bucket << shift);
    }

    std::vector<std::uint64_t> counts_;
    std::uint64_t total_{};
    std::uint64_t maximum_{};
};

} // namespace hft::metrics
