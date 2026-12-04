#pragma once

#include <system_error>

namespace hft {

// Core pinning is intentionally best-effort and platform-specific. On Linux it
// uses pthread affinity; other platforms report operation_not_supported.
[[nodiscard]] std::error_code pin_current_thread(unsigned cpu) noexcept;

} // namespace hft
