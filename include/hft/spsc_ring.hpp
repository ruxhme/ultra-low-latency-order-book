#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>
#include <type_traits>

namespace hft {

// Bounded single-producer/single-consumer queue. The caller must preserve the
// one-writer/one-reader contract; a full queue is reported instead of blocking.
template <typename T, std::size_t Capacity>
class SpscRing final {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "SPSC capacity must be a power of two");
    static_assert(std::is_trivially_copyable_v<T>, "ring values must be POD-like");
    static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
                  "the ring requires lock-free 64-bit atomics");

public:
    bool try_push(const T& value) noexcept {
        const auto write = write_index_.load(std::memory_order_relaxed);
        const auto read = read_index_.load(std::memory_order_acquire);
        if (write - read == Capacity) return false;

        slots_[static_cast<std::size_t>(write) & mask_] = value;
        write_index_.store(write + 1, std::memory_order_release);
        return true;
    }

    // Publishes the whole span with one release store or publishes nothing.
    // This is useful when a feed packet must not be partially committed.
    bool try_push_batch(std::span<const T> values) noexcept {
        if (values.empty()) return true;
        if (values.size() > Capacity) return false;
        const auto write = write_index_.load(std::memory_order_relaxed);
        const auto read = read_index_.load(std::memory_order_acquire);
        const auto used = write - read;
        if (used > Capacity || values.size() > Capacity - used) return false;

        for (std::size_t index = 0; index < values.size(); ++index)
            slots_[static_cast<std::size_t>(write + index) & mask_] = values[index];
        write_index_.store(write + values.size(), std::memory_order_release);
        return true;
    }

    bool try_pop(T& value) noexcept {
        const auto read = read_index_.load(std::memory_order_relaxed);
        const auto write = write_index_.load(std::memory_order_acquire);
        if (read == write) return false;

        value = slots_[static_cast<std::size_t>(read) & mask_];
        read_index_.store(read + 1, std::memory_order_release);
        return true;
    }

    [[nodiscard]] std::size_t approximate_size() const noexcept {
        const auto write = write_index_.load(std::memory_order_acquire);
        const auto read = read_index_.load(std::memory_order_acquire);
        return static_cast<std::size_t>(write - read);
    }

    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return Capacity; }

private:
    static constexpr std::size_t mask_ = Capacity - 1;
    alignas(64) std::atomic<std::uint64_t> write_index_{0};
    alignas(64) std::atomic<std::uint64_t> read_index_{0};
    alignas(64) std::array<T, Capacity> slots_{};
};

} // namespace hft
