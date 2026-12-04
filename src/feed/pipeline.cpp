#include "hft/feed/pipeline.hpp"

#include "hft/feed/itch.hpp"

#include <algorithm>
#include <array>
#include <limits>

namespace hft::feed {

void ItchPipeline::start_at(std::uint64_t next_sequence) noexcept {
    sequence_initialized_ = true;
    session_initialized_ = false;
    expected_sequence_ = next_sequence;
    session_.fill(std::byte{});
}

PipelineResult ItchPipeline::consume(std::span<const std::byte> datagram,
                                    EventSink sink) noexcept {
    constexpr std::size_t maximum_datagram_bytes = 2'048;
    constexpr std::size_t maximum_staged_events = 256;
    if (datagram.size() > maximum_datagram_bytes)
        return {PipelineStatus::MalformedPacket};
    const auto packet = parse_moldudp64(datagram);
    switch (packet.status) {
    case MoldStatus::Heartbeat: return {PipelineStatus::Heartbeat};
    case MoldStatus::EndOfSession: return {PipelineStatus::EndOfSession};
    case MoldStatus::Ok: break;
    default: return {PipelineStatus::MalformedPacket};
    }

    PipelineResult result{};
    result.messages = packet.message_count;
    result.received_sequence = packet.first_sequence;
    result.expected_sequence = expected_sequence_;
    if (packet.first_sequence > std::numeric_limits<std::uint64_t>::max() - packet.message_count) {
        result.status = PipelineStatus::MalformedPacket;
        return result;
    }

    if (session_initialized_ && !std::equal(packet.session.begin(), packet.session.end(),
                                             session_.begin(), session_.end())) {
        result.status = PipelineStatus::SessionMismatch;
        return result;
    }
    std::uint16_t skip_messages = 0;
    if (sequence_initialized_ && packet.first_sequence > expected_sequence_) {
        result.status = PipelineStatus::SequenceGap;
        return result;
    }
    if (sequence_initialized_ && packet.first_sequence < expected_sequence_) {
        const auto packet_end = packet.first_sequence + packet.message_count;
        if (packet_end <= expected_sequence_) {
            result.status = PipelineStatus::Duplicate;
            result.messages = 0;
            return result;
        }
        skip_messages = static_cast<std::uint16_t>(expected_sequence_ - packet.first_sequence);
        result.messages = static_cast<std::uint16_t>(packet.message_count - skip_messages);
    }

    std::array<MarketEvent, maximum_staged_events> staged_events{};
    std::size_t staged_count = 0;
    std::size_t cursor = 0;
    for (std::uint16_t index = 0; index < packet.message_count; ++index) {
        const auto length = (static_cast<std::size_t>(std::to_integer<std::uint8_t>(packet.blocks[cursor])) << 8U) |
                            std::to_integer<std::uint8_t>(packet.blocks[cursor + 1U]);
        cursor += 2U;
        if (index < skip_messages) {
            cursor += length;
            continue;
        }
        const auto decoded = itch::decode(packet.blocks.subspan(cursor, length));
        cursor += length;
        if (decoded.status == itch::DecodeStatus::Malformed) {
            result.status = PipelineStatus::MalformedMessage;
            return result;
        }
        if (decoded.status == itch::DecodeStatus::Ignored) continue;
        auto event = decoded.event;
        event.sequence = packet.first_sequence + index;
        if (staged_count == staged_events.size()) {
            result.status = PipelineStatus::MalformedPacket;
            return result;
        }
        staged_events[staged_count++] = event;
    }

    if (staged_count != 0U && sink.try_push_batch == nullptr) {
        result.status = PipelineStatus::OutputFull;
        return result;
    }
    if (staged_count != 0U &&
        !sink.try_push_batch(sink.context,
                             std::span<const MarketEvent>(staged_events).first(staged_count))) {
        result.status = PipelineStatus::OutputFull;
        return result;
    }
    result.emitted_events = static_cast<std::uint16_t>(staged_count);

    if (!session_initialized_) {
        std::copy(packet.session.begin(), packet.session.end(), session_.begin());
        session_initialized_ = true;
    }
    sequence_initialized_ = true;
    expected_sequence_ = packet.first_sequence + packet.message_count;
    result.status = PipelineStatus::Ok;
    result.expected_sequence = expected_sequence_;
    return result;
}

} // namespace hft::feed
