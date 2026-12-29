#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory_resource>
#include <vector>

namespace hft {

// Hierarchical flat bitmap. Updates touch O(log_64(N)) words; best-price
// searches skip empty spans without walking a sparse price range.
class PriceBitmap final {
public:
    explicit PriceBitmap(std::size_t bit_count,
                         std::pmr::memory_resource* resource = std::pmr::get_default_resource())
        : bit_count_(bit_count) {
        std::size_t words = (bit_count + 63U) / 64U;
        while (words != 0) {
            levels_.emplace_back(words, 0, resource);
            if (words == 1) break;
            words = (words + 63U) / 64U;
        }
    }

    void set(std::size_t bit) noexcept {
        if (bit >= bit_count_) return;
        std::size_t word_index = bit / 64U;
        std::uint64_t mask = std::uint64_t{1} << (bit % 64U);
        for (std::size_t level = 0; level < levels_.size(); ++level) {
            auto& word = levels_[level][word_index];
            const bool was_empty = word == 0;
            word |= mask;
            if (!was_empty || level + 1 == levels_.size()) break;
            const auto child_word_index = word_index;
            word_index /= 64U;
            mask = std::uint64_t{1} << (child_word_index % 64U);
        }
    }

    void clear(std::size_t bit) noexcept {
        if (bit >= bit_count_) return;
        std::size_t word_index = bit / 64U;
        std::uint64_t mask = std::uint64_t{1} << (bit % 64U);
        for (std::size_t level = 0; level < levels_.size(); ++level) {
            auto& word = levels_[level][word_index];
            word &= ~mask;
            if (word != 0 || level + 1 == levels_.size()) break;
            const auto child_word_index = word_index;
            word_index /= 64U;
            mask = std::uint64_t{1} << (child_word_index % 64U);
        }
    }

    [[nodiscard]] std::size_t first() const noexcept {
        return find_first(0, 0);
    }

    [[nodiscard]] std::size_t first_at_or_after(std::size_t start) const noexcept {
        return start < bit_count_ ? find_first(0, start) : npos;
    }

    [[nodiscard]] std::size_t last() const noexcept {
        return bit_count_ == 0 ? npos : find_last(0, bit_count_ - 1U);
    }

    [[nodiscard]] std::size_t last_at_or_before(std::size_t start) const noexcept {
        if (bit_count_ == 0) return npos;
        return find_last(0, start < bit_count_ ? start : bit_count_ - 1U);
    }

    static constexpr std::size_t npos = std::numeric_limits<std::size_t>::max();

private:
    [[nodiscard]] std::size_t find_first(std::size_t level, std::size_t start) const noexcept {
        if (level >= levels_.size() || levels_[level].empty()) return npos;
        const auto word_index = start / 64U;
        if (word_index >= levels_[level].size()) return npos;
        const auto bit_offset = start % 64U;
        const auto candidate = levels_[level][word_index] & (~std::uint64_t{0} << bit_offset);
        if (candidate != 0)
            return word_index * 64U + static_cast<std::size_t>(std::countr_zero(candidate));
        if (level + 1U == levels_.size()) return npos;
        const auto next_word = find_first(level + 1U, word_index + 1U);
        if (next_word == npos || next_word >= levels_[level].size()) return npos;
        const auto next = levels_[level][next_word];
        return next == 0 ? npos : next_word * 64U + static_cast<std::size_t>(std::countr_zero(next));
    }

    [[nodiscard]] std::size_t find_last(std::size_t level, std::size_t start) const noexcept {
        if (level >= levels_.size() || levels_[level].empty()) return npos;
        const auto word_index = start / 64U;
        if (word_index >= levels_[level].size()) return npos;
        const auto bit_offset = start % 64U;
        const auto mask = bit_offset == 63U ? ~std::uint64_t{0}
                                            : ((std::uint64_t{1} << (bit_offset + 1U)) - 1U);
        const auto candidate = levels_[level][word_index] & mask;
        if (candidate != 0)
            return word_index * 64U + static_cast<std::size_t>(63 - std::countl_zero(candidate));
        if (level + 1U == levels_.size() || word_index == 0) return npos;
        const auto previous_word = find_last(level + 1U, word_index - 1U);
        if (previous_word == npos || previous_word >= levels_[level].size()) return npos;
        const auto previous = levels_[level][previous_word];
        return previous == 0 ? npos
                             : previous_word * 64U + static_cast<std::size_t>(63 - std::countl_zero(previous));
    }

    std::size_t bit_count_{};
    std::vector<std::pmr::vector<std::uint64_t>> levels_;
};

} // namespace hft
