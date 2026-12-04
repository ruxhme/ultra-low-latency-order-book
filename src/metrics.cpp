#include "hft/metrics/clock.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <thread>

namespace hft::metrics {

std::uint64_t CounterClock::monotonic_nanoseconds() noexcept {
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

std::uint64_t CounterClock::ticks_per_second() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
    std::array<double, 3> rates{};
    for (auto& rate : rates) {
        const auto wall_start = std::chrono::steady_clock::now();
        const auto counter_start = now();
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        const auto counter_end = now();
        const auto wall_end = std::chrono::steady_clock::now();
        const auto seconds = std::chrono::duration<double>(wall_end - wall_start).count();
        rate = static_cast<double>(counter_end - counter_start) / seconds;
    }
    std::sort(rates.begin(), rates.end());
    return static_cast<std::uint64_t>(rates[rates.size() / 2U] + 0.5);
#else
    return 1'000'000'000ULL;
#endif
}

std::uint64_t CounterClock::to_nanoseconds(std::uint64_t ticks,
                                          std::uint64_t frequency) noexcept {
    if (frequency == 0) return 0;
    const auto nanoseconds = static_cast<long double>(ticks) * 1'000'000'000.0L /
                             static_cast<long double>(frequency);
    if (nanoseconds >= static_cast<long double>(UINT64_MAX)) return UINT64_MAX;
    return static_cast<std::uint64_t>(nanoseconds + 0.5L);
}

} // namespace hft::metrics
