#pragma once

#include <cstdint>
#include <string_view>

namespace hft::metrics {

class CounterClock final {
public:
    [[nodiscard]] static std::uint64_t now() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
        std::uint32_t low = 0;
        std::uint32_t high = 0;
        std::uint32_t auxiliary = 0;
        __asm__ volatile("lfence\n\trdtscp\n\tlfence"
                         : "=a"(low), "=d"(high), "=c"(auxiliary)
                         :
                         : "memory");
        (void)auxiliary;
        return (static_cast<std::uint64_t>(high) << 32U) | low;
#else
        return monotonic_nanoseconds();
#endif
    }

    [[nodiscard]] static constexpr std::string_view unit() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
        return "cycles";
#else
        return "ns";
#endif
    }

    [[nodiscard]] static std::uint64_t ticks_per_second() noexcept;
    [[nodiscard]] static std::uint64_t to_nanoseconds(std::uint64_t ticks,
                                                      std::uint64_t frequency) noexcept;

private:
    static std::uint64_t monotonic_nanoseconds() noexcept;
};

} // namespace hft::metrics
