#pragma once

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <memory_resource>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <sys/mman.h>
#include <unistd.h>

namespace hft::bench {

enum class PagePolicy { Base, HugeTLB };

struct PageStats {
    std::uint64_t kernel_page_kib{};
    std::uint64_t rss_kib{};
    std::uint64_t anon_huge_kib{};
    std::uint64_t hugetlb_kib{};
};

class PageMapping {
public:
    PageMapping(std::size_t length, PagePolicy policy) : length_(length), policy_(policy) {
        int flags = MAP_PRIVATE | MAP_ANONYMOUS;
#ifdef __linux__
        if (policy == PagePolicy::HugeTLB) {
            // Linux encodes the requested huge page shift starting at bit 26.
            // Spell out 2 MiB so architecture defaults cannot change the comparison.
            constexpr int huge_2m = 21 << 26;
            flags |= MAP_HUGETLB | huge_2m;
        }
#else
        if (policy == PagePolicy::HugeTLB)
            throw std::runtime_error("explicit HugeTLB pages require Linux");
#endif
        start_ = mmap(nullptr, length, PROT_READ | PROT_WRITE, flags, -1, 0);
        if (start_ == MAP_FAILED) throw std::system_error(errno, std::generic_category(), "mmap book arena");
#ifdef __linux__
        if (policy == PagePolicy::Base && madvise(start_, length_, MADV_NOHUGEPAGE) != 0) {
            const auto error = errno;
            munmap(start_, length_);
            throw std::system_error(error, std::generic_category(), "MADV_NOHUGEPAGE book arena");
        }
#endif
    }

    ~PageMapping() { munmap(start_, length_); }
    PageMapping(const PageMapping&) = delete;
    PageMapping& operator=(const PageMapping&) = delete;

    void* data() const noexcept { return start_; }
    std::size_t size() const noexcept { return length_; }

    PageStats verify() const {
        PageStats stats{};
        const auto base_page_kib = static_cast<std::uint64_t>(sysconf(_SC_PAGESIZE)) / 1024;
#ifdef __linux__
        const auto address = reinterpret_cast<std::uintptr_t>(start_);
        std::ifstream smaps("/proc/self/smaps");
        if (!smaps) throw std::runtime_error("cannot verify page backing using /proc/self/smaps");
        bool found = false;
        std::string line;
        while (std::getline(smaps, line)) {
            const auto separator = line.find('-');
            if (separator != std::string::npos && line.find_first_not_of("0123456789abcdef", 0) == separator) {
                if (found) break;
                const auto begin = std::stoull(line.substr(0, separator), nullptr, 16);
                const auto end = std::stoull(line.substr(separator + 1), nullptr, 16);
                found = begin == address && end == address + length_;
                continue;
            }
            if (!found) continue;
            std::istringstream field(line);
            std::string name;
            std::uint64_t kib{};
            if (!(field >> name >> kib)) continue;
            if (name == "KernelPageSize:") stats.kernel_page_kib = kib;
            else if (name == "Rss:") stats.rss_kib = kib;
            else if (name == "AnonHugePages:") stats.anon_huge_kib = kib;
            else if (name == "Private_Hugetlb:" || name == "Shared_Hugetlb:") stats.hugetlb_kib += kib;
        }
        const bool verified = policy_ == PagePolicy::HugeTLB
            ? stats.kernel_page_kib == 2048 && stats.hugetlb_kib > 0 && stats.anon_huge_kib == 0
            : stats.kernel_page_kib == base_page_kib && stats.rss_kib > 0 &&
              stats.anon_huge_kib == 0 && stats.hugetlb_kib == 0;
        if (!verified) throw std::runtime_error("book arena does not have the requested kernel page backing");
#else
        stats.kernel_page_kib = base_page_kib;
#endif
        return stats;
    }

private:
    void* start_{};
    std::size_t length_;
    [[maybe_unused]] PagePolicy policy_;
};

} // namespace hft::bench
