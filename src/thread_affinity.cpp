#include "hft/thread_affinity.hpp"

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

namespace hft {

std::error_code pin_current_thread(unsigned cpu) noexcept {
#if defined(__linux__)
    cpu_set_t set;
    CPU_ZERO(&set);
    if (cpu >= CPU_SETSIZE) return std::make_error_code(std::errc::invalid_argument);
    CPU_SET(cpu, &set);
    const int rc = pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
    return rc == 0 ? std::error_code{} : std::error_code(rc, std::generic_category());
#else
    (void)cpu;
    return std::make_error_code(std::errc::operation_not_supported);
#endif
}

} // namespace hft
