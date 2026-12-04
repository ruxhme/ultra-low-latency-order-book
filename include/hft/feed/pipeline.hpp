#pragma once

#include "hft/feed/moldudp64.hpp"
#include "hft/types.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>

namespace hft::feed {

enum class PipelineStatus { Ok, Heartbeat, EndOfSession, SequenceGap, Duplicate,
                            SessionMismatch, MalformedPacket, MalformedMessage, OutputFull,
                            RecoveryUnavailable, RecoveryBufferFull, RecoveryRequestFailed,
                            MarketBookInconsistent };

struct EventSink {
    void* context{};
    // Must publish the entire span or none of it. On false, consume() leaves
    // its sequence state unchanged so the caller can retry the packet safely.
    bool (*try_push_batch)(void* context,
                           std::span<const MarketEvent> events) noexcept{};
};

struct PipelineResult {
    PipelineStatus status{PipelineStatus::MalformedPacket};
    std::uint16_t messages{};
    std::uint16_t emitted_events{};
    std::uint64_t expected_sequence{};
    std::uint64_t received_sequence{};
};

class ItchPipeline final {
public:
    // Use after a complete GLIMPSE spin. The Mold session is learned from the
    // first real-time packet while sequence continuity begins at this cutoff.
    void start_at(std::uint64_t next_sequence) noexcept;
    [[nodiscard]] PipelineResult consume(std::span<const std::byte> datagram,
                                         EventSink sink) noexcept;
    [[nodiscard]] bool initialized() const noexcept { return sequence_initialized_; }
    [[nodiscard]] std::uint64_t expected_sequence() const noexcept { return expected_sequence_; }

private:
    bool sequence_initialized_{};
    bool session_initialized_{};
    std::uint64_t expected_sequence_{};
    std::array<std::byte, 10> session_{};
};

} // namespace hft::feed
