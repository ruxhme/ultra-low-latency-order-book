#pragma once

#include "hft/feed/itch_replay.hpp"

#include <istream>
#include <ostream>
#include <string_view>

namespace hft::research {

struct BboExportResult {
    feed::ItchReplayResult replay{};
    std::uint64_t rows{};
    std::uint64_t segments{};
    const char* error{};
};

[[nodiscard]] BboExportResult export_itch_bbo(std::istream& archive, std::string_view symbol,
                                               std::ostream& csv);

} // namespace hft::research
