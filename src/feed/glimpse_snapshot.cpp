#include "hft/feed/glimpse_snapshot.hpp"

#include "hft/feed/itch.hpp"

#include <array>
#include <charconv>
#include <string_view>
#include <utility>

namespace hft::feed {
namespace {

bool parse_snapshot_sequence(std::span<const std::byte> message,
                             std::uint64_t& sequence) noexcept {
    if (message.size() != 21U || message[0] != std::byte{'G'}) return false;
    std::array<char, 20> field{};
    for (std::size_t index = 0; index < field.size(); ++index)
        field[index] = static_cast<char>(std::to_integer<unsigned char>(message[index + 1U]));
    std::string_view text(field.data(), field.size());
    while (!text.empty() && text.front() == ' ') text.remove_prefix(1U);
    while (!text.empty() && text.back() == ' ') text.remove_suffix(1U);
    if (text.empty()) return false;
    for (const char digit : text)
        if (digit < '0' || digit > '9') return false;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), sequence);
    return error == std::errc{} && end == text.data() + text.size();
}

} // namespace

GlimpseSnapshotBuilder::GlimpseSnapshotBuilder(OrderBookConfig config,
                                               std::uint16_t stock_locate)
    : stock_locate_(stock_locate) {
    config.instrument_id = stock_locate;
    staging_.emplace(config);
}

GlimpseSnapshotStatus GlimpseSnapshotBuilder::consume_itch_message(
    std::span<const std::byte> message) noexcept {
    if (failed_) return GlimpseSnapshotStatus::Malformed;
    if (complete_) return GlimpseSnapshotStatus::AlreadyComplete;
    if (message.empty()) {
        failed_ = true;
        return GlimpseSnapshotStatus::Malformed;
    }

    if (message.front() == std::byte{'G'}) {
        if (!parse_snapshot_sequence(message, next_realtime_sequence_)) {
            failed_ = true;
            return GlimpseSnapshotStatus::Malformed;
        }
        complete_ = true;
        return GlimpseSnapshotStatus::Complete;
    }

    const auto decoded = itch::decode(message);
    if (decoded.status == itch::DecodeStatus::Malformed) {
        failed_ = true;
        return GlimpseSnapshotStatus::Malformed;
    }
    if (decoded.status == itch::DecodeStatus::Ignored)
        return GlimpseSnapshotStatus::Ignored;
    if (decoded.event.kind == MarketEventKind::Trade ||
        decoded.event.kind == MarketEventKind::Administrative ||
        decoded.event.instrument_id != stock_locate_)
        return GlimpseSnapshotStatus::InProgress;
    if (!staging_->apply_market_event(decoded.event)) {
        failed_ = true;
        return GlimpseSnapshotStatus::Inconsistent;
    }
    return GlimpseSnapshotStatus::InProgress;
}

bool GlimpseSnapshotBuilder::take_book(OrderBook& output) noexcept {
    if (!complete_ || failed_ || !staging_) return false;
    output = std::move(*staging_);
    staging_.reset();
    return true;
}

} // namespace hft::feed
