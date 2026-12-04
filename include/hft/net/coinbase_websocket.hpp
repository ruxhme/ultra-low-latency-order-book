#pragma once

#include <cstdint>
#include <string_view>

namespace hft::net {

// Runs the public Coinbase Advanced Trade L2, market-trades, and heartbeat
// channels until the duration expires or SIGINT/SIGTERM is received. A duration
// of zero means no automatic timeout.
[[nodiscard]] int run_coinbase_live(std::string_view product_id,
                                    std::uint64_t duration_seconds);

} // namespace hft::net
