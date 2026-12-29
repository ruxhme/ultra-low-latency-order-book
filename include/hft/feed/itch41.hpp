#pragma once

#include "hft/types.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

namespace hft::feed::itch41 {

struct Message {
    MarketEvent event{};
    // Points into the payload passed to decode. Present only on symbol-bearing records.
    std::string_view symbol{};
    std::uint64_t trade_quantity{};
    std::uint64_t trade_order_id{};
    std::uint64_t match_id{};
    std::uint32_t trade_price{};
    Side trade_side{};
    // System event, trading state, or cross type, according to message_type.
    char code{};
};

// One decoder per session. Invalid or unsupported records return nullopt and
// do not advance the seconds clock. Only displayed orders use MarketEvent's
// normalized order payload. Trades expose their fields directly in Message.
class Decoder {
public:
    [[nodiscard]] std::optional<Message> decode(std::span<const std::byte> payload) noexcept;

private:
    std::optional<std::uint32_t> seconds_;
};

} // namespace hft::feed::itch41
