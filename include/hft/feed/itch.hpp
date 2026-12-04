#pragma once

#include "hft/types.hpp"

#include <cstddef>
#include <span>

namespace hft::feed::itch {

enum class DecodeStatus { Decoded, Ignored, Malformed };

struct DecodeResult {
    DecodeStatus status{DecodeStatus::Malformed};
    MarketEvent event{};
};

// Dispatches all 23 Nasdaq TotalView-ITCH 5.0 message types. Displayed-order
// lifecycle messages are normalized; trade and administrative payloads retain
// their bytes after the common header. Input is one body without MoldUDP64 framing.
[[nodiscard]] DecodeResult decode(std::span<const std::byte> message) noexcept;

} // namespace hft::feed::itch
