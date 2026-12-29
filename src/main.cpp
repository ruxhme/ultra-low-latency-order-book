#include "hft/feed/itch_replay.hpp"
#include "hft/feed/pipeline.hpp"
#include "hft/metrics/clock.hpp"
#include "hft/metrics/histogram.hpp"
#include "hft/net/coinbase_websocket.hpp"
#include "hft/net/udp_multicast_receiver.hpp"
#include "hft/order_book.hpp"
#include "hft/research/avellaneda_stoikov.hpp"
#include "hft/research/itch_bbo.hpp"
#include "hft/sim/itch_simulator.hpp"
#include "hft/spsc_ring.hpp"
#include "hft/thread_affinity.hpp"

#include <array>
#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <span>
#include <thread>
#include <vector>

namespace {

volatile std::sig_atomic_t interrupted = 0;
void handle_signal(int) { interrupted = 1; }

inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__) || defined(_M_X64)
    __asm__ volatile("pause" ::: "memory");
#elif defined(__aarch64__)
    __asm__ volatile("yield" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

const char* status_name(hft::OrderStatus status) noexcept {
    using hft::OrderStatus;
    switch (status) {
    case OrderStatus::Accepted: return "accepted";
    case OrderStatus::Cancelled: return "cancelled";
    case OrderStatus::Replaced: return "replaced";
    case OrderStatus::DuplicateOrderId: return "duplicate-order-id";
    case OrderStatus::UnknownOrderId: return "unknown-order-id";
    case OrderStatus::InvalidPrice: return "invalid-price";
    case OrderStatus::InvalidQuantity: return "invalid-quantity";
    case OrderStatus::InvalidCommand: return "invalid-command";
    case OrderStatus::CapacityExceeded: return "capacity-exceeded";
    }
    return "unknown";
}

void print_execution(void*, const hft::Execution& execution) noexcept {
    std::cout << "trade aggressor=" << execution.aggressor_order_id
              << " resting=" << execution.resting_order_id
              << " qty=" << execution.quantity
              << " price_ticks=" << execution.price_ticks << '\n';
}

int run_demo() {
    hft::SpscRing<hft::Command, 8> commands;
    std::atomic<bool> producer_done{false};
    std::array<hft::OrderResult, 3> results{};
    hft::BookSnapshot snapshot{};
    std::thread matching_thread([&] {
        hft::OrderBook book({1, 10'000, 8'192});
        const hft::ExecutionSink sink{nullptr, print_execution};
        std::size_t processed = 0;
        for (;;) {
            hft::Command command{};
            if (commands.try_pop(command)) {
                if (processed < results.size()) results[processed] = book.submit(command, sink);
                ++processed;
                continue;
            }
            if (producer_done.load(std::memory_order_acquire)) break;
            std::this_thread::yield();
        }
        snapshot = book.snapshot();
    });

    std::array<hft::Command, 3> input{};
    input[0].sequence = 1;
    input[0].kind = hft::CommandKind::Add;
    input[0].order_id = 1001;
    input[0].quantity = 50;
    input[0].price_ticks = 101;
    input[0].side = hft::Side::Sell;
    input[1].sequence = 2;
    input[1].kind = hft::CommandKind::Add;
    input[1].order_id = 2001;
    input[1].quantity = 30;
    input[1].price_ticks = 102;
    input[1].side = hft::Side::Buy;
    input[2].sequence = 3;
    input[2].kind = hft::CommandKind::Add;
    input[2].order_id = 2002;
    input[2].quantity = 20;
    input[2].price_ticks = 99;
    input[2].side = hft::Side::Buy;
    for (const auto& command : input) {
        while (!commands.try_push(command)) std::this_thread::yield();
    }
    producer_done.store(true, std::memory_order_release);
    matching_thread.join();

    std::cout << "sell order: " << status_name(results[0].status) << '\n';
    std::cout << "buy order: " << status_name(results[1].status)
              << ", executed=" << results[1].executed_quantity << '\n';
    std::cout << "resting buy: " << status_name(results[2].status) << '\n';
    std::cout << "book: live_orders=" << snapshot.live_orders;
    if (snapshot.best_bid.present)
        std::cout << " best_bid=" << snapshot.best_bid.price_ticks
                  << 'x' << snapshot.best_bid.quantity;
    if (snapshot.best_ask.present)
        std::cout << " best_ask=" << snapshot.best_ask.price_ticks
                  << 'x' << snapshot.best_ask.quantity;
    std::cout << '\n';
    return 0;
}

bool parse_u64(std::string_view text, std::uint64_t& value) noexcept {
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    return error == std::errc{} && end == text.data() + text.size();
}

int run_benchmark(std::uint64_t pairs, std::uint64_t repetitions,
                  bool pin_cpu, unsigned cpu) {
    if (pairs == 0 || pairs > 100'000'000ULL || repetitions == 0 || repetitions > 10) {
        std::cerr << "pairs must be 1..100000000 and repetitions 1..10\n";
        return 2;
    }
    bool cpu_pinned = false;
    if (pin_cpu) {
        const auto affinity = hft::pin_current_thread(cpu);
        cpu_pinned = !affinity;
        if (affinity) std::cerr << "benchmark affinity unavailable: " << affinity.message() << '\n';
    }

    hft::OrderBook book({1, 4'096, 1'024});
    hft::metrics::LatencyHistogram latency;
    hft::metrics::LatencyHistogram match_pair_latency;
    const auto frequency = hft::metrics::CounterClock::ticks_per_second();
    const auto warmup_pairs = std::min<std::uint64_t>(pairs, 10'000U);

    const auto run_round = [&](std::uint64_t round_pairs, std::uint64_t base_id,
                               bool measure, double* throughput) {
        const auto wall_start = std::chrono::steady_clock::now();
        for (std::uint64_t i = 0; i < round_pairs; ++i) {
            hft::Command add{};
            add.kind = hft::CommandKind::Add;
            add.order_id = base_id + i;
            add.quantity = 1;
            add.price_ticks = static_cast<std::uint32_t>((i % 4'096U) + 1U);
            add.side = hft::Side::Buy;
            const auto before_add = measure ? hft::metrics::CounterClock::now() : 0;
            const auto add_result = book.submit(add);
            if (measure) latency.record(hft::metrics::CounterClock::now() - before_add);
            if (add_result.status != hft::OrderStatus::Accepted) {
                std::cerr << "add failed at operation " << i << ": " << status_name(add_result.status) << '\n';
                return false;
            }

            hft::Command cancel{};
            cancel.kind = hft::CommandKind::Cancel;
            cancel.order_id = add.order_id;
            const auto before_cancel = measure ? hft::metrics::CounterClock::now() : 0;
            const auto cancel_result = book.submit(cancel);
            if (measure) latency.record(hft::metrics::CounterClock::now() - before_cancel);
            if (cancel_result.status != hft::OrderStatus::Cancelled) {
                std::cerr << "cancel failed at operation " << i << ": " << status_name(cancel_result.status) << '\n';
                return false;
            }
        }

        const auto match_base = base_id + round_pairs;
        for (std::uint64_t i = 0; i < round_pairs; ++i) {
            const auto resting_id = match_base + 2U * i;
            hft::Command ask{};
            ask.kind = hft::CommandKind::Add;
            ask.order_id = resting_id;
            ask.quantity = 1;
            ask.price_ticks = 2'048;
            ask.side = hft::Side::Sell;
            const auto before_match = measure ? hft::metrics::CounterClock::now() : 0;
            const auto ask_result = book.submit(ask);
            hft::Command buy{};
            buy.kind = hft::CommandKind::Add;
            buy.order_id = resting_id + 1U;
            buy.quantity = 1;
            buy.price_ticks = 2'048;
            buy.side = hft::Side::Buy;
            buy.time_in_force = hft::TimeInForce::ImmediateOrCancel;
            const auto buy_result = book.submit(buy);
            if (measure) match_pair_latency.record(hft::metrics::CounterClock::now() - before_match);
            if (ask_result.status != hft::OrderStatus::Accepted ||
                buy_result.status != hft::OrderStatus::Accepted || buy_result.executed_quantity != 1) {
                std::cerr << "match failed at operation " << i << '\n';
                return false;
            }
        }
        const auto wall_end = std::chrono::steady_clock::now();
        if (throughput != nullptr) {
            const auto elapsed = std::chrono::duration<double>(wall_end - wall_start).count();
            *throughput = static_cast<double>(round_pairs * 4U) / elapsed;
        }
        return true;
    };

    const auto warmup_base = UINT64_MAX - (4U * warmup_pairs + 16U);
    if (!run_round(warmup_pairs, warmup_base, false, nullptr)) return 1;
    std::vector<double> round_throughputs;
    round_throughputs.reserve(static_cast<std::size_t>(repetitions));
    const auto wall_start = std::chrono::steady_clock::now();
    for (std::uint64_t repetition = 0; repetition < repetitions; ++repetition) {
        double throughput{};
        const auto base_id = 1U + repetition * (4U * pairs);
        if (!run_round(pairs, base_id, true, &throughput)) return 1;
        round_throughputs.push_back(throughput);
    }
    const auto wall_end = std::chrono::steady_clock::now();
    std::sort(round_throughputs.begin(), round_throughputs.end());
    const auto elapsed = std::chrono::duration<double>(wall_end - wall_start).count();
    const auto commands_per_round = pairs * 4U;
    const auto measured_commands = commands_per_round * repetitions;
    const auto ns = [frequency](std::uint64_t ticks) {
        return hft::metrics::CounterClock::to_nanoseconds(ticks, frequency);
    };
    std::cout << "repetitions=" << repetitions
              << " commands_per_round=" << commands_per_round
              << " measured_commands=" << measured_commands
              << " elapsed_s=" << elapsed
              << " median_round_commands_per_s=" << round_throughputs[round_throughputs.size() / 2U]
              << " min_round_commands_per_s=" << round_throughputs.front()
              << " max_round_commands_per_s=" << round_throughputs.back()
              << " latency_unit=" << hft::metrics::CounterClock::unit()
              << " counter_hz=" << frequency
              << " cpu_pinned=" << (cpu_pinned ? "yes" : "no")
              << " add_cancel_op_samples=" << latency.count()
              << " add_cancel_op_p50=" << latency.percentile(0.50)
              << " add_cancel_op_p50_ns=" << ns(latency.percentile(0.50))
              << " add_cancel_op_p99=" << latency.percentile(0.99)
              << " add_cancel_op_p99_ns=" << ns(latency.percentile(0.99))
              << " add_cancel_op_p99.9=" << latency.percentile(0.999)
              << " add_cancel_op_p99.9_ns=" << ns(latency.percentile(0.999))
              << " match_pair_p50=" << match_pair_latency.percentile(0.50)
              << " match_pair_p50_ns=" << ns(match_pair_latency.percentile(0.50))
              << " match_pair_p99=" << match_pair_latency.percentile(0.99)
              << " match_pair_p99_ns=" << ns(match_pair_latency.percentile(0.99))
              << " match_pair_p99.9=" << match_pair_latency.percentile(0.999)
              << " match_pair_p99.9_ns=" << ns(match_pair_latency.percentile(0.999))
              << " match_pair_samples=" << match_pair_latency.count()
              << " match_pair_max=" << match_pair_latency.maximum()
              << " match_pair_max_ns=" << ns(match_pair_latency.maximum()) << '\n';
    return 0;
}

int run_pipeline_benchmark(std::uint64_t pairs, bool pin_threads,
                          unsigned producer_cpu, unsigned matcher_cpu) {
    if (pairs == 0 || pairs > 50'000'000ULL) {
        std::cerr << "pairs must be in the range 1..50000000\n";
        return 2;
    }

    constexpr std::uint64_t warmup_pairs = 10'000;
    constexpr std::uint64_t queue_capacity = 4'096;
    using CommandRing = hft::SpscRing<hft::Command, queue_capacity>;
    CommandRing commands;
    std::atomic<bool> matcher_ready{false};
    std::atomic<bool> warmup_complete{false};
    hft::metrics::LatencyHistogram handoff_latency;
    std::uint64_t processed_commands = 0;
    std::uint64_t failed_commands = 0;
    std::error_code matcher_affinity_error{};

    bool producer_cpu_pinned = false;
    if (pin_threads) {
        const auto affinity = hft::pin_current_thread(producer_cpu);
        producer_cpu_pinned = !affinity;
        if (affinity)
            std::cerr << "producer affinity unavailable: " << affinity.message() << '\n';
    }

    const auto warmup_command_count = warmup_pairs * 2U;
    const auto measured_command_count = pairs * 2U;
    std::thread matcher([&] {
        if (pin_threads) matcher_affinity_error = hft::pin_current_thread(matcher_cpu);
        hft::OrderBook book({1, 4'096, 8'192});
        matcher_ready.store(true, std::memory_order_release);

        const auto consume_commands = [&](std::uint64_t count, bool measure) {
            for (std::uint64_t i = 0; i < count; ++i) {
                hft::Command command{};
                while (!commands.try_pop(command)) cpu_relax();
                if (measure && command.sequence != 0) {
                    const auto now = hft::metrics::CounterClock::now();
                    handoff_latency.record(now >= command.sequence ? now - command.sequence : 0);
                }
                const auto result = book.submit(command);
                const auto expected = command.kind == hft::CommandKind::Add
                    ? hft::OrderStatus::Accepted : hft::OrderStatus::Cancelled;
                if (result.status != expected) ++failed_commands;
                ++processed_commands;
            }
        };

        consume_commands(warmup_command_count, false);
        warmup_complete.store(true, std::memory_order_release);
        consume_commands(measured_command_count, true);
    });

    while (!matcher_ready.load(std::memory_order_acquire)) cpu_relax();
    std::uint64_t producer_retries = 0;
    const auto enqueue = [&](hft::Command command, bool measure) {
        for (;;) {
            command.sequence = measure ? hft::metrics::CounterClock::now() : 0;
            if (commands.try_push(command)) return;
            ++producer_retries;
            cpu_relax();
        }
    };
    const auto send_pairs = [&](std::uint64_t count, std::uint64_t first_id, bool measure) {
        for (std::uint64_t i = 0; i < count; ++i) {
            hft::Command add{};
            add.kind = hft::CommandKind::Add;
            add.order_id = first_id + i;
            add.quantity = 1;
            add.price_ticks = (i % 4'096U) + 1U;
            add.side = hft::Side::Buy;
            enqueue(add, measure);

            hft::Command cancel{};
            cancel.kind = hft::CommandKind::Cancel;
            cancel.order_id = add.order_id;
            enqueue(cancel, measure);
        }
    };

    send_pairs(warmup_pairs, UINT64_MAX - warmup_pairs - 4U, false);
    while (!warmup_complete.load(std::memory_order_acquire)) cpu_relax();
    const auto wall_start = std::chrono::steady_clock::now();
    send_pairs(pairs, 1, true);
    matcher.join();
    const auto wall_end = std::chrono::steady_clock::now();

    if (matcher_affinity_error)
        std::cerr << "matcher affinity unavailable: " << matcher_affinity_error.message() << '\n';
    if (failed_commands != 0 || processed_commands != warmup_command_count + measured_command_count) {
        std::cerr << "pipeline benchmark failed: processed=" << processed_commands
                  << " command_errors=" << failed_commands << '\n';
        return 1;
    }

    const auto elapsed = std::chrono::duration<double>(wall_end - wall_start).count();
    const auto frequency = hft::metrics::CounterClock::ticks_per_second();
    const auto ns = [frequency](std::uint64_t ticks) {
        return hft::metrics::CounterClock::to_nanoseconds(ticks, frequency);
    };
    std::cout << "pipeline=command_spsc_to_matching_engine"
              << " measured_commands=" << measured_command_count
              << " elapsed_s=" << elapsed
              << " commands_per_s=" << static_cast<double>(measured_command_count) / elapsed
              << " producer_retries=" << producer_retries
              << " queue_capacity=" << CommandRing::capacity()
              << " producer_cpu_pinned=" << (producer_cpu_pinned ? "yes" : "no")
              << " matcher_cpu_pinned=" << (pin_threads && !matcher_affinity_error ? "yes" : "no")
              << " latency_unit=" << hft::metrics::CounterClock::unit()
              << " counter_hz=" << frequency
              << " handoff_samples=" << handoff_latency.count()
              << " handoff_p50_ns=" << ns(handoff_latency.percentile(0.50))
              << " handoff_p99_ns=" << ns(handoff_latency.percentile(0.99))
              << " handoff_p99.9_ns=" << ns(handoff_latency.percentile(0.999))
              << " handoff_max_ns=" << ns(handoff_latency.maximum()) << '\n';
    return 0;
}

int run_feed_benchmark(std::uint64_t packet_count) {
    if (packet_count == 0U || packet_count > 10'000'000U) {
        std::cerr << "packet count must be in the range 1..10000000\n";
        return 2;
    }

    constexpr std::size_t pairs_per_packet = 20;
    constexpr std::size_t messages_per_packet = pairs_per_packet * 2U;
    constexpr std::size_t maximum_datagram_bytes = 2'048;
    constexpr std::uint64_t warmup_limit = 10'000;
    using FeedRing = hft::SpscRing<hft::MarketEvent, 4'096>;
    FeedRing events;
    hft::feed::ItchPipeline pipeline;
    hft::OrderBook market_book({1, 1'000, 1'024, 17, 100});
    hft::metrics::LatencyHistogram packet_latency;
    std::array<std::byte, maximum_datagram_bytes> datagram{};

    const auto put_be = [](std::span<std::byte> output, std::size_t offset,
                           std::size_t width, std::uint64_t value) noexcept {
        for (std::size_t index = 0; index < width; ++index)
            output[offset + index] = static_cast<std::byte>(
                (value >> (8U * (width - index - 1U))) & 0xffU);
    };
    constexpr std::string_view session = "BENCH00001";
    for (std::size_t index = 0; index < session.size(); ++index)
        datagram[index] = static_cast<std::byte>(session[index]);
    put_be(datagram, 18U, 2U, messages_per_packet);
    std::size_t cursor = 20U;
    for (std::size_t pair = 0; pair < pairs_per_packet; ++pair) {
        put_be(datagram, cursor, 2U, 36U);
        cursor += 2U;
        auto add = std::span<std::byte>(datagram).subspan(cursor, 36U);
        add[0] = std::byte{'A'};
        put_be(add, 1U, 2U, 17U);
        put_be(add, 11U, 8U, pair + 1U);
        add[19] = std::byte{'B'};
        put_be(add, 20U, 4U, 1U);
        std::copy_n("BENCH   ", 8, reinterpret_cast<char*>(add.data() + 24U));
        put_be(add, 32U, 4U, 100'000U);
        cursor += add.size();

        put_be(datagram, cursor, 2U, 19U);
        cursor += 2U;
        auto remove = std::span<std::byte>(datagram).subspan(cursor, 19U);
        remove[0] = std::byte{'D'};
        put_be(remove, 1U, 2U, 17U);
        put_be(remove, 11U, 8U, pair + 1U);
        cursor += remove.size();
    }
    const auto write_packet_sequence = [&](std::uint64_t sequence) noexcept {
        put_be(datagram, 10U, 8U, sequence);
    };
    constexpr auto batch_push = [](void* context,
                                  std::span<const hft::MarketEvent> batch) noexcept {
        return static_cast<FeedRing*>(context)->try_push_batch(batch);
    };
    const hft::feed::EventSink sink{&events, batch_push};

    const auto run_packets = [&](std::uint64_t count, std::uint64_t first_sequence,
                                 bool measure, std::uint64_t& normalized_events) {
        for (std::uint64_t packet_index = 0; packet_index < count; ++packet_index) {
            const auto first_sequence_for_packet = first_sequence +
                packet_index * messages_per_packet;
            write_packet_sequence(first_sequence_for_packet);
            const auto before = measure ? hft::metrics::CounterClock::now() : 0U;
            const auto result = pipeline.consume(
                std::span<const std::byte>(datagram).first(cursor), sink);
            if (measure) packet_latency.record(hft::metrics::CounterClock::now() - before);
            if (result.status != hft::feed::PipelineStatus::Ok ||
                result.emitted_events != messages_per_packet) return false;
            normalized_events += result.emitted_events;

            hft::MarketEvent event{};
            while (events.try_pop(event))
                if (!market_book.apply_market_event(event)) return false;
        }
        return true;
    };

    const auto warmup_packets = std::min(packet_count, warmup_limit);
    std::uint64_t warmup_events = 0;
    if (!run_packets(warmup_packets, 1U, false, warmup_events)) {
        std::cerr << "synthetic feed warmup failed\n";
        return 1;
    }

    std::uint64_t measured_events = 0;
    const auto wall_start = std::chrono::steady_clock::now();
    if (!run_packets(packet_count, warmup_packets * messages_per_packet + 1U,
                     true, measured_events)) {
        std::cerr << "synthetic feed benchmark failed\n";
        return 1;
    }
    const auto wall_end = std::chrono::steady_clock::now();
    if (events.approximate_size() != 0U || market_book.live_orders() != 0U) {
        std::cerr << "synthetic feed benchmark did not drain to an empty mirror\n";
        return 1;
    }
    const auto elapsed = std::chrono::duration<double>(wall_end - wall_start).count();
    const auto frequency = hft::metrics::CounterClock::ticks_per_second();
    const auto ns = [frequency](std::uint64_t ticks) {
        return hft::metrics::CounterClock::to_nanoseconds(ticks, frequency);
    };
    std::cout << "feed_pipeline=synthetic_moldupd64_itch_to_atomic_spsc_batch"
              << " measured_packets=" << packet_count
              << " messages_per_packet=" << messages_per_packet
              << " normalized_events=" << measured_events
              << " datagram_bytes=" << cursor
              << " elapsed_s=" << elapsed
              << " packets_per_s=" << static_cast<double>(packet_count) / elapsed
              << " messages_per_s=" << static_cast<double>(measured_events) / elapsed
              << " packet_latency_samples=" << packet_latency.count()
              << " packet_consume_p50_ns=" << ns(packet_latency.percentile(0.50))
              << " packet_consume_p99_ns=" << ns(packet_latency.percentile(0.99))
              << " packet_consume_p99.9_ns=" << ns(packet_latency.percentile(0.999))
              << " packet_consume_max_ns=" << ns(packet_latency.maximum())
              << " ring_capacity=" << FeedRing::capacity()
              << " cpu_pinned=no"
              << " note=synthetic_local_no_socket_or_kernel_latency\n";
    return 0;
}

using EventRing = hft::SpscRing<hft::MarketEvent, 16'384>;
constexpr std::size_t maximum_pending_packets = 64;
constexpr std::size_t maximum_packet_bytes = 2'048;

struct PendingPacket {
    std::array<std::byte, maximum_packet_bytes> data{};
    std::size_t length{};
    std::uint64_t first_sequence{};
    bool occupied{};
};

struct FeedContext {
    EventRing* ring{};
    hft::feed::ItchPipeline pipeline{};
    std::atomic<bool>* stop{};
    std::atomic<std::uint64_t>* packets{};
    std::atomic<std::uint64_t>* malformed_packets{};
    std::atomic<std::uint64_t>* messages{};
    std::atomic<int>* failure{};
    hft::net::UdpMulticastReceiver* receiver{};
    hft::net::UdpMulticastReceiver* backup_receiver{};
    std::string_view recovery_address{};
    std::uint16_t recovery_port{};
    std::array<PendingPacket, maximum_pending_packets> pending{};
    std::size_t pending_count{};
    std::uint64_t requested_until{};
    std::chrono::steady_clock::time_point recovery_deadline{};
    bool redundant{};
};

bool push_events(void* context, std::span<const hft::MarketEvent> events) noexcept {
    auto* ring = static_cast<EventRing*>(context);
    return ring->try_push_batch(events);
}

const char* feed_status_name(hft::feed::PipelineStatus status) noexcept {
    using hft::feed::PipelineStatus;
    switch (status) {
    case PipelineStatus::Ok: return "ok";
    case PipelineStatus::Heartbeat: return "heartbeat";
    case PipelineStatus::EndOfSession: return "end-of-session";
    case PipelineStatus::SequenceGap: return "sequence-gap";
    case PipelineStatus::Duplicate: return "duplicate";
    case PipelineStatus::SessionMismatch: return "session-mismatch";
    case PipelineStatus::MalformedPacket: return "malformed-mold-packet";
    case PipelineStatus::MalformedMessage: return "malformed-itch-message";
    case PipelineStatus::OutputFull: return "event-ring-full";
    case PipelineStatus::RecoveryUnavailable: return "recovery-endpoint-not-configured";
    case PipelineStatus::RecoveryBufferFull: return "recovery-buffer-full";
    case PipelineStatus::RecoveryRequestFailed: return "recovery-request-failed-or-timed-out";
    case PipelineStatus::MarketBookInconsistent: return "market-book-inconsistent";
    }
    return "unknown";
}

bool fail_feed(FeedContext& context, hft::feed::PipelineStatus status) noexcept {
    context.failure->store(static_cast<int>(status) + 1, std::memory_order_relaxed);
    context.stop->store(true, std::memory_order_relaxed);
    return false;
}

bool enqueue_pending(FeedContext& context, std::span<const std::byte> packet,
                     std::uint64_t first_sequence) noexcept {
    if (packet.size() > maximum_packet_bytes)
        return fail_feed(context, hft::feed::PipelineStatus::RecoveryBufferFull);
    for (auto& pending : context.pending) {
        if (pending.occupied && pending.first_sequence == first_sequence) {
            if (pending.length == packet.size() &&
                std::memcmp(pending.data.data(), packet.data(), packet.size()) == 0) return true;
            return fail_feed(context, hft::feed::PipelineStatus::RecoveryBufferFull);
        }
    }
    for (auto& pending : context.pending) {
        if (pending.occupied) continue;
        std::memcpy(pending.data.data(), packet.data(), packet.size());
        pending.length = packet.size();
        pending.first_sequence = first_sequence;
        pending.occupied = true;
        ++context.pending_count;
        return true;
    }
    return fail_feed(context, hft::feed::PipelineStatus::RecoveryBufferFull);
}

bool request_missing(FeedContext& context) noexcept {
    if (context.pending_count == 0) return true;
    const auto expected = context.pipeline.expected_sequence();
    if (context.requested_until > expected) return true;

    PendingPacket* first_pending = nullptr;
    for (auto& pending : context.pending) {
        if (pending.occupied &&
            (first_pending == nullptr || pending.first_sequence < first_pending->first_sequence))
            first_pending = &pending;
    }
    if (first_pending == nullptr || first_pending->first_sequence <= expected) return true;
    if (context.recovery_address.empty() || context.recovery_port == 0 || context.receiver == nullptr)
        return fail_feed(context, hft::feed::PipelineStatus::RecoveryUnavailable);

    const auto gap = first_pending->first_sequence - expected;
    const auto request_count = static_cast<std::uint16_t>(
        std::min<std::uint64_t>(gap, static_cast<std::uint64_t>(UINT16_MAX - 1U)));
    const auto pending_packet = hft::feed::parse_moldudp64(
        {first_pending->data.data(), first_pending->length});
    if (pending_packet.status != hft::feed::MoldStatus::Ok)
        return fail_feed(context, hft::feed::PipelineStatus::MalformedPacket);

    const auto address = std::span<const char>(context.recovery_address.data(),
                                               context.recovery_address.size());
    auto error = context.receiver->request_retransmission(
        pending_packet.session, expected, request_count, address, context.recovery_port);
    if (error && context.backup_receiver != nullptr)
        error = context.backup_receiver->request_retransmission(
            pending_packet.session, expected, request_count, address, context.recovery_port);
    if (error) return fail_feed(context, hft::feed::PipelineStatus::RecoveryRequestFailed);
    context.requested_until = expected + request_count;
    context.recovery_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    return true;
}

bool drain_pending(FeedContext& context) noexcept {
    if (context.pending_count == 0) return true;
    for (;;) {
        PendingPacket* next_packet = nullptr;
        for (auto& pending : context.pending) {
            if (pending.occupied &&
                (next_packet == nullptr || pending.first_sequence < next_packet->first_sequence))
                next_packet = &pending;
        }
        if (next_packet == nullptr ||
            next_packet->first_sequence > context.pipeline.expected_sequence()) return true;

        const auto result = context.pipeline.consume(
            {next_packet->data.data(), next_packet->length}, {context.ring, push_events});
        if (result.status == hft::feed::PipelineStatus::Duplicate) {
            next_packet->occupied = false;
            --context.pending_count;
            continue;
        }
        // The ring may still be full. Keep this exact packet and retry on the
        // next receive or idle-poll callback; the pipeline has not advanced.
        if (result.status == hft::feed::PipelineStatus::OutputFull) return true;
        if (result.status != hft::feed::PipelineStatus::Ok)
            return fail_feed(context, result.status);
        context.messages->fetch_add(result.messages, std::memory_order_relaxed);
        next_packet->occupied = false;
        --context.pending_count;
        if (context.requested_until > context.pipeline.expected_sequence())
            context.requested_until = context.pipeline.expected_sequence();
    }
}

bool receive_packet(void* opaque, std::span<const std::byte> packet) noexcept {
    auto& context = *static_cast<FeedContext*>(opaque);
    if (packet.empty()) {
        if (!drain_pending(context) || !request_missing(context)) return false;
        if (context.requested_until > context.pipeline.expected_sequence() &&
            std::chrono::steady_clock::now() >= context.recovery_deadline)
            return fail_feed(context, hft::feed::PipelineStatus::RecoveryRequestFailed);
        return true;
    }

    context.packets->fetch_add(1, std::memory_order_relaxed);
    if (!drain_pending(context)) return false;
    const auto result = context.pipeline.consume(packet, {context.ring, push_events});
    if (context.redundant &&
        (result.status == hft::feed::PipelineStatus::MalformedPacket ||
         result.status == hft::feed::PipelineStatus::MalformedMessage)) {
        context.malformed_packets->fetch_add(1, std::memory_order_relaxed);
        return true;
    }
    if (result.status == hft::feed::PipelineStatus::Heartbeat) return true;
    if (result.status == hft::feed::PipelineStatus::EndOfSession) {
        context.stop->store(true, std::memory_order_relaxed);
        return false;
    }
    if (result.status == hft::feed::PipelineStatus::Duplicate) return true;
    if (result.status == hft::feed::PipelineStatus::SequenceGap) {
        if (!enqueue_pending(context, packet, result.received_sequence)) return false;
        return request_missing(context);
    }
    if (result.status == hft::feed::PipelineStatus::OutputFull) {
        if (!enqueue_pending(context, packet, result.received_sequence)) return false;
        return true;
    }
    if (result.status != hft::feed::PipelineStatus::Ok) return fail_feed(context, result.status);

    context.messages->fetch_add(result.messages, std::memory_order_relaxed);
    if (context.requested_until > context.pipeline.expected_sequence())
        context.requested_until = context.pipeline.expected_sequence();
    if (!drain_pending(context)) return false;
    return request_missing(context);
}

int run_listener(std::string_view group, std::uint64_t port, std::string_view interface_address,
                 std::string_view backup_group, std::uint64_t backup_port,
                 std::string_view backup_interface,
                 std::string_view recovery_address, std::uint64_t recovery_port,
                 bool have_instrument, std::uint64_t instrument_id,
                 std::uint64_t price_units_per_tick, std::uint64_t maximum_price_ticks,
                 std::uint64_t maximum_live_orders,
                 bool have_feed_cpu, unsigned feed_cpu,
                 bool have_consumer_cpu, unsigned consumer_cpu) {
    if (group.empty() || port == 0 || port > 65'535 || backup_port > 65'535 ||
        (backup_group.empty() != (backup_port == 0)) ||
        (!backup_group.empty() && backup_group == group && backup_port == port) ||
        recovery_port > 65'535 ||
        (recovery_address.empty() != (recovery_port == 0)) ||
        (have_instrument && (instrument_id == 0 || instrument_id > UINT16_MAX ||
                             price_units_per_tick == 0 || maximum_price_ticks == 0 ||
                             maximum_live_orders == 0 || maximum_live_orders >= UINT32_MAX))) {
        std::cerr << "invalid listener or market-book configuration\n";
        return 2;
    }
    interrupted = 0;
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    if (have_consumer_cpu) {
        const auto affinity = hft::pin_current_thread(consumer_cpu);
        if (affinity) std::cerr << "consumer thread affinity: " << affinity.message() << '\n';
    }
    std::optional<hft::OrderBook> market_book;
    if (have_instrument) {
        try {
            hft::OrderBookConfig config{};
            config.instrument_id = static_cast<std::uint32_t>(instrument_id);
            config.price_units_per_tick = price_units_per_tick;
            config.maximum_price_ticks = maximum_price_ticks;
            config.maximum_live_orders = static_cast<std::size_t>(maximum_live_orders);
            market_book.emplace(config);
        } catch (const std::exception& error) {
            std::cerr << "market book initialization failed: " << error.what() << '\n';
            return 2;
        }
    }

    EventRing ring;
    std::atomic<bool> stop{false};
    std::atomic<bool> open_complete{false};
    std::atomic<std::uint64_t> packets{0};
    std::atomic<std::uint64_t> malformed_packets{0};
    std::atomic<std::uint64_t> messages{0};
    std::atomic<int> failure{0};
    std::atomic<int> open_error{0};
    std::atomic<int> primary_open_error{0};
    std::atomic<int> backup_open_error{0};

    std::thread feed_thread([&] {
        if (have_feed_cpu) {
            const auto affinity = hft::pin_current_thread(feed_cpu);
            if (affinity) std::cerr << "feed thread affinity: " << affinity.message() << '\n';
        }
        hft::net::UdpMulticastReceiver receiver;
        hft::net::UdpMulticastReceiver backup_receiver;
        const auto address = std::span<const char>(group.data(), group.size());
        const auto interface = std::span<const char>(interface_address.data(), interface_address.size());
        const auto open_status = receiver.open(address, static_cast<std::uint16_t>(port), interface);
        std::error_code backup_status;
        if (!backup_group.empty()) {
            const auto backup_address = std::span<const char>(backup_group.data(), backup_group.size());
            const auto backup_if = std::span<const char>(backup_interface.data(), backup_interface.size());
            backup_status = backup_receiver.open(backup_address,
                static_cast<std::uint16_t>(backup_port), backup_if);
        }
        if (open_status) primary_open_error.store(open_status.value(), std::memory_order_relaxed);
        if (backup_status) backup_open_error.store(backup_status.value(), std::memory_order_relaxed);
        const bool primary_open = !open_status;
        const bool backup_open = !backup_group.empty() && !backup_status;
        if (!primary_open && !backup_open) {
            const auto& final_open_status = open_status ? open_status : backup_status;
            open_error.store(final_open_status.value(), std::memory_order_relaxed);
            open_complete.store(true, std::memory_order_release);
            stop.store(true, std::memory_order_relaxed);
            return;
        }
        open_complete.store(true, std::memory_order_release);
        FeedContext context{};
        context.ring = &ring;
        context.stop = &stop;
        context.packets = &packets;
        context.malformed_packets = &malformed_packets;
        context.messages = &messages;
        context.failure = &failure;
        context.receiver = primary_open ? &receiver : &backup_receiver;
        context.backup_receiver = primary_open && backup_open ? &backup_receiver : nullptr;
        context.recovery_address = recovery_address;
        context.recovery_port = static_cast<std::uint16_t>(recovery_port);
        context.redundant = primary_open && backup_open;
        std::error_code receive_error;
        if (context.redundant)
            receiver.run_with_backup(backup_receiver, stop, receive_packet, &context, receive_error);
        else if (primary_open)
            receiver.run(stop, receive_packet, &context, receive_error);
        else
            backup_receiver.run(stop, receive_packet, &context, receive_error);
        if (receive_error) failure.store(-receive_error.value(), std::memory_order_relaxed);
        stop.store(true, std::memory_order_relaxed);
    });

    while (!open_complete.load(std::memory_order_acquire) && interrupted == 0)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    if (open_error.load(std::memory_order_relaxed) != 0) {
        stop.store(true, std::memory_order_relaxed);
        feed_thread.join();
        std::cerr << "multicast socket setup failed (error " << open_error.load() << ")\n";
        return 1;
    }
    std::cout << "listening on " << group << ':' << port;
    if (!backup_group.empty())
        std::cout << " with redundant feed " << backup_group << ':' << backup_port;
    if (primary_open_error.load(std::memory_order_relaxed) != 0)
        std::cout << " (primary lane unavailable; using backup lane)";
    else if (backup_open_error.load(std::memory_order_relaxed) != 0)
        std::cout << " (backup lane unavailable; using primary lane)";
    if (!recovery_address.empty()) std::cout << " with recovery " << recovery_address << ':' << recovery_port;
    if (have_instrument) std::cout << " mirroring instrument=" << instrument_id;
    std::cout << " (Ctrl-C to stop)\n";
    std::array<std::uint64_t, 7> event_counts{};
    std::uint64_t consumed = 0;
    bool mirror_consistent = true;
    const auto account_event = [&](const hft::MarketEvent& event) {
        const auto kind = static_cast<std::size_t>(event.kind);
        if (kind < event_counts.size()) ++event_counts[kind];
        ++consumed;
        if (market_book && mirror_consistent && event.instrument_id == instrument_id &&
            !market_book->apply_market_event(event)) {
            mirror_consistent = false;
            failure.store(static_cast<int>(hft::feed::PipelineStatus::MarketBookInconsistent) + 1,
                          std::memory_order_relaxed);
            stop.store(true, std::memory_order_relaxed);
            return false;
        }
        return true;
    };
    auto report_at = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    while (interrupted == 0 && !stop.load(std::memory_order_relaxed)) {
        hft::MarketEvent event{};
        bool did_work = false;
        while (ring.try_pop(event)) {
            did_work = true;
            if (!account_event(event)) break;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= report_at) {
            std::cout << "feed packets=" << packets.load(std::memory_order_relaxed)
                      << " malformed_packets=" << malformed_packets.load(std::memory_order_relaxed)
                      << " messages=" << messages.load(std::memory_order_relaxed)
                      << " normalized_events=" << consumed
                      << " adds=" << event_counts[0]
                      << " executions=" << event_counts[1]
                      << " cancels=" << event_counts[2]
                      << " deletes=" << event_counts[3]
                      << " replaces=" << event_counts[4]
                      << " trades=" << event_counts[5]
                      << " administrative=" << event_counts[6] << '\n';
            report_at = now + std::chrono::seconds(1);
        }
        if (!did_work) std::this_thread::yield();
    }
    stop.store(true, std::memory_order_relaxed);
    hft::MarketEvent event{};
    while (ring.try_pop(event)) {
        (void)account_event(event);
    }
    feed_thread.join();

    if (market_book) {
        const auto snapshot = market_book->snapshot();
        std::cout << "market_book instrument=" << instrument_id
                  << " live_orders=" << snapshot.live_orders;
        if (snapshot.best_bid.present)
            std::cout << " best_bid_ticks=" << snapshot.best_bid.price_ticks
                      << 'x' << snapshot.best_bid.quantity;
        if (snapshot.best_ask.present)
            std::cout << " best_ask_ticks=" << snapshot.best_ask.price_ticks
                      << 'x' << snapshot.best_ask.quantity;
        std::cout << '\n';
    }

    const int error_code = failure.load(std::memory_order_relaxed);
    if (error_code > 0) {
        const auto status = static_cast<hft::feed::PipelineStatus>(error_code - 1);
        std::cerr << "feed stopped: " << feed_status_name(status) << '\n';
        return 1;
    }
    if (error_code < 0) {
        std::cerr << "socket receive failed (error " << -error_code << ")\n";
        return 1;
    }
    std::cout << "stopped; normalized_events=" << consumed << '\n';
    return 0;
}

const char* binary_file_status_name(hft::feed::BinaryFileStatus status) noexcept {
    using hft::feed::BinaryFileStatus;
    switch (status) {
    case BinaryFileStatus::EndOfSession: return "end-of-session";
    case BinaryFileStatus::MissingEndOfSession: return "missing-end-of-session";
    case BinaryFileStatus::TruncatedLength: return "truncated-length";
    case BinaryFileStatus::TruncatedPayload: return "truncated-payload";
    case BinaryFileStatus::TrailingData: return "trailing-data";
    case BinaryFileStatus::HandlerStopped: return "handler-stopped";
    case BinaryFileStatus::IoError: return "io-error";
    case BinaryFileStatus::InvalidHandler: return "invalid-handler";
    }
    return "unknown";
}

int run_itch_replay(std::string_view path, std::span<const hft::feed::ItchReplayConfig> configs,
                    bool all_symbols, std::size_t maximum_live_orders) {
    std::ifstream file;
    std::istream* input = &std::cin;
    if (path != "-") {
        file.open(std::string(path), std::ios::binary);
        if (!file) {
            std::cerr << "could not open BinaryFILE input: " << path << '\n';
            return 2;
        }
        input = &file;
    }

    std::vector<hft::feed::ItchReplayBookResult> books(configs.size());
    std::vector<hft::feed::ItchReplayNamedBookResult> all_books;
    const auto started = std::chrono::steady_clock::now();
    const auto result = all_symbols
        ? hft::feed::replay_itch_all_books(*input, maximum_live_orders, all_books)
        : hft::feed::replay_itch_books(*input, configs, books);
    const auto elapsed = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - started).count();

    if (result.status != hft::feed::ItchReplayStatus::Complete) {
        const auto symbol = result.failure_book < configs.size()
            ? configs[result.failure_book].symbol
            : result.failure_book < all_books.size() ? std::string_view(all_books[result.failure_book].symbol)
                                                    : std::string_view{};
        switch (result.status) {
        case hft::feed::ItchReplayStatus::BinaryFileError:
            std::cerr << "BinaryFILE replay failed (status "
                      << binary_file_status_name(result.binary_file_status) << ") after "
                      << result.messages << " messages and " << result.bytes_read << " bytes\n";
            break;
        case hft::feed::ItchReplayStatus::MalformedMessage:
            std::cerr << "malformed ITCH message at BinaryFILE record "
                      << result.failure_message << '\n';
            break;
        case hft::feed::ItchReplayStatus::BookConstructionFailed:
            std::cerr << "could not allocate the requested replay book at record "
                      << result.failure_message << '\n';
            break;
        case hft::feed::ItchReplayStatus::BookInconsistent:
            std::cerr << "order-book replay became inconsistent at record "
                      << result.failure_message
                      << (symbol.empty() ? "" : " for ") << symbol
                      << "; verify the price scale and complete-session input\n";
            break;
        case hft::feed::ItchReplayStatus::SymbolNotFound:
            std::cerr << "symbol not found in ITCH Stock Directory messages: " << symbol << '\n';
            break;
        case hft::feed::ItchReplayStatus::InvalidConfiguration:
            std::cerr << "invalid ITCH replay configuration";
            if (!symbol.empty()) std::cerr << " for " << symbol << " (invalid or duplicate symbol)";
            std::cerr << '\n';
            break;
        case hft::feed::ItchReplayStatus::BookAllocationFailed:
            std::cerr << "replay book allocation failed at record " << result.failure_message << '\n';
            break;
        case hft::feed::ItchReplayStatus::ObserverRejected:
            std::cerr << "replay observer rejected record " << result.failure_message << '\n';
            break;
        case hft::feed::ItchReplayStatus::Complete:
            break;
        }
        return 1;
    }

    const auto messages_per_second = elapsed > 0.0
        ? static_cast<double>(result.messages) / elapsed : 0.0;
    std::cout << "itch_binaryfile status=complete messages=" << result.messages
              << " decoded=" << result.decoded_messages
              << " unknown_types=" << result.unknown_type_messages
              << " bytes=" << result.bytes_read
              << " end=" << (result.binary_file_status == hft::feed::BinaryFileStatus::EndOfSession
                                 ? "zero-length-footer" : "itch-end-of-messages")
              << " elapsed_s=" << elapsed
              << " messages_per_s=" << messages_per_second;
    const auto count = all_symbols ? all_books.size() : books.size();
    const bool separate_lines = all_symbols || count > 1;
    if (count == 0) std::cout << " book=not-requested";
    if (separate_lines) std::cout << " books=" << count;
    for (std::size_t index = 0; index < count; ++index) {
        const hft::feed::ItchReplayBookResult& book = all_symbols
            ? static_cast<const hft::feed::ItchReplayBookResult&>(all_books[index]) : books[index];
        const auto symbol = all_symbols ? std::string_view(all_books[index].symbol) : configs[index].symbol;
        const bool compact = all_symbols || configs[index].compact_prices;
        if (separate_lines) std::cout << "\nitch_book";
        std::cout << " symbol=" << symbol << " stock_locate=" << book.stock_locate
                  << " instrument_events=" << book.instrument_events
                  << " book_events=" << book.book_events
                  << " price_units_per_tick=" << (compact ? 1U : configs[index].price_units_per_tick);
        if (compact) {
            std::cout << " indexed_prices=" << book.indexed_prices
                      << " lowest_price4=" << book.lowest_price_units
                      << " highest_price4=" << book.highest_price_units;
        }
        std::cout
                  << " live_orders=" << book.book.live_orders << " best_bid=";
        if (book.book.best_bid.present)
            std::cout << book.book.best_bid.price_ticks << ':' << book.book.best_bid.quantity;
        else
            std::cout << "none";
        std::cout << " best_ask=";
        if (book.book.best_ask.present)
            std::cout << book.book.best_ask.price_ticks << ':' << book.book.best_ask.quantity;
        else
            std::cout << "none";
    }
    std::cout << '\n';
    return 0;
}

bool write_simulated_fill(void* opaque, const hft::sim::Fill& fill) noexcept {
    auto& out = *static_cast<std::ostream*>(opaque);
    out << fill.source_record << ',' << fill.signal_ns << ',' << fill.arrival_ns << ','
        << fill.fill_ns << ',' << fill.priority_cutoff_record << ',' << fill.public_order_id << ','
        << (fill.side == hft::Side::Buy ? "buy" : "sell") << ','
        << fill.price4 << ',' << fill.shares << ',' << (fill.maker ? "maker" : "taker")
        << ',' << fill.signed_fee << ',' << fill.inventory << '\n';
    return out.good();
}

int run_research_export(std::string_view path, std::string_view symbol, bool extract) {
    std::ifstream file;
    if (path != "-") file.open(std::string(path), std::ios::binary);
    if (path != "-" && !file) {
        std::cerr << "could not open BinaryFILE input: " << path << '\n';
        return 2;
    }
    auto& input = path == "-" ? std::cin : file;
    if (extract) {
        const auto replay = hft::feed::extract_itch_symbol(input, std::cout, symbol);
        if (replay.status != hft::feed::ItchReplayStatus::Complete || !std::cout.flush()) {
            std::cerr << "ITCH symbol extraction failed for " << symbol << " after " << replay.messages
                      << " records (status " << static_cast<int>(replay.status) << ")\n";
            return 1;
        }
        std::cerr << "itch_extract symbol=" << symbol << " source_records=" << replay.messages
                  << " book_events=" << replay.book_events << '\n';
        return 0;
    }
    const auto result = hft::research::export_itch_bbo(input, symbol, std::cout);
    if (result.error != nullptr || result.replay.status != hft::feed::ItchReplayStatus::Complete ||
        !std::cout.flush()) {
        std::cerr << "BBO export failed for " << symbol << " after " << result.replay.messages
                  << " records (" << (result.error ? result.error : "replay or output error") << ")\n";
        return 1;
    }
    std::cerr << "itch_bbo symbol=" << symbol << " records=" << result.replay.messages
              << " rows=" << result.rows << " segments=" << result.segments << '\n';
    return 0;
}

int run_itch_simulation(std::string_view path, const hft::sim::SimulationConfig& config, bool csv,
                        std::string_view signals, const hft::research::QuoteConfig& quote_config) {
    std::ifstream file;
    std::istream* input = &std::cin;
    if (path != "-") {
        file.open(std::string(path), std::ios::binary);
        if (!file) {
            std::cerr << "could not open BinaryFILE input: " << path << '\n';
            return 2;
        }
        input = &file;
    }

    std::ifstream signal_file;
    std::optional<hft::research::ResearchQuotes> research;
    if (!signals.empty()) {
        signal_file.open(std::string(signals));
        if (!signal_file) {
            std::cerr << "could not open research signals: " << signals << '\n';
            return 2;
        }
        research.emplace(signal_file, quote_config);
        if (research->error() != nullptr) {
            std::cerr << research->error() << '\n';
            return 2;
        }
    }
    if (csv) {
        std::cout << std::fixed << std::setprecision(12)
                  << "record,signal_ns,arrival_ns,fill_ns,priority_cutoff_record,public_order_id,side,price4,shares,"
                     "liquidity,signed_fee_usd,inventory\n";
    }
    const auto start = std::chrono::steady_clock::now();
    const auto result = hft::sim::simulate_itch(*input, config,
        {&std::cout, csv ? write_simulated_fill : nullptr},
        research ? research->policy() : hft::sim::QuotePolicy{});
    const auto elapsed = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - start).count();
    if (result.error != nullptr) {
        std::cerr << "simulation failed: "
                  << (research && research->error() ? research->error() : result.error) << '\n';
        return 1;
    }
    using hft::feed::ItchReplayStatus;
    if (result.replay.status != ItchReplayStatus::Complete) {
        if (result.replay.status == ItchReplayStatus::SymbolNotFound)
            std::cerr << "symbol not found in ITCH Stock Directory: " << config.symbol << '\n';
        else
            std::cerr << "simulation replay failed (status " << static_cast<int>(result.replay.status)
                      << ", BinaryFILE " << binary_file_status_name(result.replay.binary_file_status)
                      << ") after " << result.replay.messages << " records\n";
        return 1;
    }
    if (research && !research->finish()) {
        std::cerr << research->error() << '\n';
        return 1;
    }
    if (csv && !std::cout.flush()) {
        std::cerr << "could not write simulation fill CSV\n";
        return 1;
    }

    auto& out = csv ? std::cerr : std::cout;
    out << std::fixed << std::setprecision(6)
        << "itch_simulation symbol=" << config.symbol
        << " records=" << result.replay.messages
        << " unknown_types=" << result.replay.unknown_type_messages
        << " instrument_events=" << result.replay.instrument_events
        << " final_public_orders=" << result.replay.book.live_orders
        << " elapsed_s=" << elapsed
        << " records_per_s=" << static_cast<double>(result.replay.messages) / elapsed
        << " feed_latency_ns=" << config.feed_latency_ns
        << " order_latency_ns=" << config.order_latency_ns
        << " quote_interval_ns=" << config.quote_interval_ns
        << " window_start_ns=" << config.window_start_ns << " window_end_ns=" << config.window_end_ns
        << " quote_size=" << config.quote_size << " inventory_limit=" << config.inventory_limit
        << " crossing=" << (config.take_on_cross ? "take" : "reject")
        << " maker_rebate_bps=" << config.maker_rebate_bps
        << " taker_fee_bps=" << config.taker_fee_bps
        << " decisions=" << result.decisions << " posted=" << result.posted
        << " cancelled=" << result.cancelled
        << " crossing_rejections=" << result.crossing_rejections
        << " maker_fills=" << result.maker_fills << " maker_shares=" << result.maker_shares
        << " taker_fills=" << result.taker_fills << " taker_shares=" << result.taker_shares
        << " shares_ahead_executed=" << result.shares_ahead_executed
        << " shares_ahead_cancelled=" << result.shares_ahead_cancelled
        << " max_shares_ahead=" << result.max_shares_ahead
        << " timestamp_regressions=" << result.timestamp_regressions
        << " inventory=" << result.inventory << " peak_abs_inventory=" << result.peak_abs_inventory
        << " mark_usd=" << static_cast<long double>(result.mark_price4_twice) / 20'000
        << " gross_marked_pnl_usd=" << result.gross_marked_pnl
        << " maker_rebates_usd=" << result.maker_rebates
        << " taker_fees_usd=" << result.taker_fees
        << " net_marked_pnl_usd=" << result.net_marked_pnl << '\n';
    if (research) {
        out << "research_quotes fair_value=" << (quote_config.use_signal_fair_value ? "signal" : "mid")
            << " matched_signals=" << research->used()
            << " gamma=" << quote_config.gamma << " kappa=" << quote_config.kappa
            << " horizon_s=" << quote_config.horizon_seconds << " tick_price4=" << quote_config.tick_price4 << '\n';
    }
    return 0;
}

int parse_itch_simulation(int argc, char** argv) {
    hft::sim::SimulationConfig config{};
    hft::research::QuoteConfig quote_config{};
    std::string_view signals;
    bool quote_config_set = false;
    bool csv = false;
    for (int arg = 3; arg < argc; ++arg) {
        const std::string_view option = argv[arg];
        if (option == "--fills-csv") {
            csv = true;
            continue;
        }
        if (arg + 1 >= argc) {
            std::cerr << "missing value for " << option << '\n';
            return 2;
        }
        const char* const value = argv[++arg];
        std::uint64_t number{};
        if (option == "--symbol") config.symbol = value;
        else if (option == "--signals" && *value != '\0') signals = value;
        else if (option == "--fair-value" && (std::string_view(value) == "mid" || std::string_view(value) == "signal")) {
            quote_config.use_signal_fair_value = std::string_view(value) == "signal";
            quote_config_set = true;
        } else if (option == "--tick-price4" && parse_u64(value, number) && number > 0 && number <= UINT32_MAX) {
            quote_config.tick_price4 = static_cast<std::uint32_t>(number);
            quote_config_set = true;
        }
        else if (option == "--crossing" && std::string_view(value) == "take") config.take_on_cross = true;
        else if (option == "--crossing" && std::string_view(value) == "reject") config.take_on_cross = false;
        else if (option == "--maker-rebate-bps" || option == "--taker-fee-bps" ||
                 option == "--gamma" || option == "--kappa" || option == "--risk-horizon-s") {
            char* end{};
            const double bps = std::strtod(value, &end);
            if (end == value || *end != '\0') {
                std::cerr << "invalid value for " << option << '\n';
                return 2;
            }
            if (option == "--maker-rebate-bps") config.maker_rebate_bps = bps;
            else if (option == "--taker-fee-bps") config.taker_fee_bps = bps;
            else {
                quote_config_set = true;
                if (option == "--gamma") quote_config.gamma = bps;
                else if (option == "--kappa") quote_config.kappa = bps;
                else quote_config.horizon_seconds = bps;
            }
        } else if (option == "--feed-latency-ns" && parse_u64(value, number)) config.feed_latency_ns = number;
        else if (option == "--order-latency-ns" && parse_u64(value, number)) config.order_latency_ns = number;
        else if (option == "--quote-interval-ns" && parse_u64(value, number)) config.quote_interval_ns = number;
        else if (option == "--window-start-ns" && parse_u64(value, number)) config.window_start_ns = number;
        else if (option == "--window-end-ns" && parse_u64(value, number)) config.window_end_ns = number;
        else if (option == "--quote-size" && parse_u64(value, number) && number <= UINT32_MAX)
            config.quote_size = static_cast<std::uint32_t>(number);
        else if (option == "--inventory-limit" && parse_u64(value, number) && number <= UINT32_MAX)
            config.inventory_limit = static_cast<std::uint32_t>(number);
        else {
            std::cerr << "invalid option or value: " << option << '\n';
            return 2;
        }
    }
    if (config.symbol.empty()) {
        std::cerr << "simulate-itch requires --symbol SYMBOL\n";
        return 2;
    }
    if (quote_config_set && signals.empty()) {
        std::cerr << "research quote settings require --signals FILE\n";
        return 2;
    }
    return run_itch_simulation(argv[2], config, csv, signals, quote_config);
}

void usage(const char* program) {
    std::cout << "Usage:\n"
              << "  " << program << " demo\n"
              << "  " << program << " bench [pairs] [repetitions] [cpu]\n"
              << "  " << program << " bench-pipeline [pairs] [producer-cpu matcher-cpu]\n"
              << "  " << program << " bench-feed [packets]\n"
              << "  " << program << " replay-itch <BinaryFILE|-> [--symbol SYMBOL]...\n"
              << "         [--compact-prices | --price-units-per-tick N [--max-price-ticks N]]\n"
              << "         [--max-orders N]\n"
              << "  " << program << " replay-itch <BinaryFILE|-> --all-symbols [--max-orders N]\n"
              << "  " << program << " export-itch-bbo <BinaryFILE|-> --symbol SYMBOL\n"
              << "  " << program << " extract-itch-symbol <BinaryFILE|-> --symbol SYMBOL\n"
              << "  " << program << " simulate-itch <BinaryFILE|-> --symbol SYMBOL\n"
              << "         [--feed-latency-ns N] [--order-latency-ns N] [--quote-interval-ns N]\n"
              << "         [--quote-size N] [--inventory-limit N] [--crossing reject|take]\n"
              << "         [--window-start-ns N] [--window-end-ns N]\n"
              << "         [--maker-rebate-bps BPS] [--taker-fee-bps BPS] [--fills-csv]\n"
              << "         [--signals FILE [--fair-value mid|signal] [--gamma N] [--kappa N]\n"
              << "          [--risk-horizon-s N] [--tick-price4 N]]\n"
              << "  " << program << " live <product-id> [seconds]\n"
              << "  " << program << " listen <group> <port> [--interface IPV4]\n"
              << "         [--backup GROUP [--backup-port PORT] [--backup-interface IPV4]]\n"
              << "         [--recovery IPV4:PORT]\n"
              << "         [--instrument LOCATE --price-units-per-tick N]\n"
              << "         [--max-price-ticks N] [--max-orders N] [--feed-cpu N] [--consumer-cpu N]\n";
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        usage(argv[0]);
        return 2;
    }
    const std::string_view mode(argv[1]);
    if (mode == "demo") return run_demo();
    if (mode == "live") {
        if (argc < 3 || argc > 4) {
            usage(argv[0]);
            return 2;
        }
        std::uint64_t duration_seconds = 0;
        if (argc == 4 && (!parse_u64(argv[3], duration_seconds) || duration_seconds > 86'400U)) {
            std::cerr << "duration must be in the range 0..86400 seconds\n";
            return 2;
        }
        return hft::net::run_coinbase_live(argv[2], duration_seconds);
    }
    if (mode == "bench") {
        std::uint64_t pairs = 1'000'000;
        std::uint64_t repetitions = 3;
        std::uint64_t cpu = 0;
        const bool pin_cpu = argc == 5;
        if (argc > 5) {
            usage(argv[0]);
            return 2;
        }
        if (argc >= 3 && !parse_u64(argv[2], pairs)) {
            std::cerr << "invalid pair count\n";
            return 2;
        }
        if (argc >= 4 && !parse_u64(argv[3], repetitions)) {
            std::cerr << "invalid repetition count\n";
            return 2;
        }
        if (pin_cpu && (!parse_u64(argv[4], cpu) || cpu > UINT32_MAX)) {
            std::cerr << "invalid CPU index\n";
            return 2;
        }
        return run_benchmark(pairs, repetitions, pin_cpu, static_cast<unsigned>(cpu));
    }
    if (mode == "bench-pipeline") {
        std::uint64_t pairs = 1'000'000;
        std::uint64_t producer_cpu = 0;
        std::uint64_t matcher_cpu = 0;
        if (argc < 2 || argc > 5 || argc == 4) {
            usage(argv[0]);
            return 2;
        }
        if (argc >= 3 && !parse_u64(argv[2], pairs)) {
            std::cerr << "invalid pair count\n";
            return 2;
        }
        const bool pin_threads = argc == 5;
        if (pin_threads &&
            (!parse_u64(argv[3], producer_cpu) || producer_cpu > UINT32_MAX ||
             !parse_u64(argv[4], matcher_cpu) || matcher_cpu > UINT32_MAX)) {
            std::cerr << "invalid producer or matcher CPU index\n";
            return 2;
        }
        return run_pipeline_benchmark(pairs, pin_threads,
                                      static_cast<unsigned>(producer_cpu),
                                      static_cast<unsigned>(matcher_cpu));
    }
    if (mode == "bench-feed") {
        std::uint64_t packets = 100'000;
        if (argc > 3 || (argc == 3 && !parse_u64(argv[2], packets))) {
            std::cerr << "invalid feed packet count\n";
            return 2;
        }
        return run_feed_benchmark(packets);
    }
    if (mode == "export-itch-bbo" || mode == "extract-itch-symbol") {
        if (argc != 5 || std::string_view(argv[3]) != "--symbol" || std::string_view(argv[4]).empty()) {
            usage(argv[0]);
            return 2;
        }
        return run_research_export(argv[2], argv[4], mode == "extract-itch-symbol");
    }
    if (mode == "simulate-itch") {
        if (argc < 3) {
            usage(argv[0]);
            return 2;
        }
        return parse_itch_simulation(argc, argv);
    }
    if (mode == "replay-itch") {
        if (argc < 3) {
            usage(argv[0]);
            return 2;
        }
        const std::string_view path(argv[2]);
        std::vector<std::string_view> symbols;
        std::uint64_t price_units_per_tick{};
        std::uint64_t maximum_price_ticks = 1'000'000;
        std::uint64_t maximum_live_orders = 65'536;
        bool have_price_scale = false;
        bool have_max_price = false;
        bool have_max_orders = false;
        bool compact_prices = false;
        bool all_symbols = false;
        for (int index = 3; index < argc;) {
            const std::string_view option(argv[index]);
            std::uint64_t value{};
            if (option == "--all-symbols" && !all_symbols) {
                all_symbols = true;
                ++index;
                continue;
            }
            if (option == "--compact-prices" && !compact_prices) {
                compact_prices = true;
                ++index;
                continue;
            }
            if (option == "--symbol" && index + 1 < argc &&
                std::string_view(argv[index + 1]).size() <= 8U &&
                !std::string_view(argv[index + 1]).empty()) {
                symbols.emplace_back(argv[index + 1]);
                index += 2;
                continue;
            }
            if (option == "--price-units-per-tick" && index + 1 < argc &&
                !have_price_scale && parse_u64(argv[index + 1], value) &&
                value > 0 && value <= UINT32_MAX) {
                price_units_per_tick = value;
                have_price_scale = true;
                index += 2;
                continue;
            }
            if (option == "--max-price-ticks" && index + 1 < argc && !have_max_price &&
                parse_u64(argv[index + 1], value) && value > 0 && value <= UINT32_MAX) {
                maximum_price_ticks = value;
                have_max_price = true;
                index += 2;
                continue;
            }
            if (option == "--max-orders" && index + 1 < argc && !have_max_orders &&
                parse_u64(argv[index + 1], value) && value > 0 && value < UINT32_MAX) {
                maximum_live_orders = value;
                have_max_orders = true;
                index += 2;
                continue;
            }
            std::cerr << "invalid or repeated replay option: " << option << '\n';
            return 2;
        }
        if (all_symbols) {
            if (!symbols.empty() || have_price_scale || have_max_price) {
                std::cerr << "--all-symbols selects the full directory and uses exact ITCH prices\n";
                return 2;
            }
            return run_itch_replay(path, {}, true, static_cast<std::size_t>(maximum_live_orders));
        }
        if (compact_prices && (have_price_scale || have_max_price)) {
            std::cerr << "--compact-prices sets the price range and scale automatically\n";
            return 2;
        }
        const bool have_symbol = !symbols.empty();
        if (have_symbol != (compact_prices || have_price_scale) ||
            (!have_symbol && (have_max_price || have_max_orders))) {
            std::cerr << "symbol replay requires --compact-prices or --price-units-per-tick; "
                         "book sizing options require --symbol\n";
            return 2;
        }
        std::vector<hft::feed::ItchReplayConfig> configs;
        configs.reserve(symbols.size());
        for (const auto symbol : symbols)
            configs.push_back({symbol, static_cast<std::uint32_t>(price_units_per_tick),
                               maximum_price_ticks, static_cast<std::size_t>(maximum_live_orders),
                               compact_prices});
        return run_itch_replay(path, configs, false, static_cast<std::size_t>(maximum_live_orders));
    }
    if (mode == "listen") {
        if (argc < 4) {
            usage(argv[0]);
            return 2;
        }
        std::uint64_t port{};
        if (!parse_u64(argv[3], port)) {
            std::cerr << "invalid port\n";
            return 2;
        }
        std::string_view interface_address{};
        std::string_view backup_group{};
        std::string_view backup_interface{};
        std::uint64_t backup_port{};
        std::string_view recovery_address{};
        std::uint64_t recovery_port{};
        std::uint64_t instrument_id{};
        std::uint64_t price_units_per_tick{};
        std::uint64_t maximum_price_ticks = 1'000'000;
        std::uint64_t maximum_live_orders = 65'536;
        unsigned feed_cpu{};
        unsigned consumer_cpu{};
        bool have_feed_cpu = false;
        bool have_consumer_cpu = false;
        bool have_interface = false;
        bool have_backup = false;
        bool have_backup_interface = false;
        bool have_backup_port = false;
        bool have_recovery = false;
        bool have_instrument = false;
        bool have_price_scale = false;
        bool have_max_price = false;
        bool have_max_orders = false;
        for (int index = 4; index < argc;) {
            const std::string_view option(argv[index]);
            if (option == "--interface" && index + 1 < argc && !have_interface) {
                interface_address = argv[index + 1];
                have_interface = true;
                index += 2;
                continue;
            }
            if (option == "--backup" && index + 1 < argc && !have_backup) {
                backup_group = argv[index + 1];
                have_backup = true;
                index += 2;
                continue;
            }
            if (option == "--backup-interface" && index + 1 < argc &&
                !have_backup_interface) {
                backup_interface = argv[index + 1];
                have_backup_interface = true;
                index += 2;
                continue;
            }
            if (option == "--backup-port" && index + 1 < argc && !have_backup_port &&
                parse_u64(argv[index + 1], backup_port) && backup_port > 0 &&
                backup_port <= 65'535) {
                have_backup_port = true;
                index += 2;
                continue;
            }
            if (option == "--recovery" && index + 1 < argc && !have_recovery) {
                const std::string_view endpoint(argv[index + 1]);
                const auto separator = endpoint.rfind(':');
                if (separator == std::string_view::npos || separator == 0 ||
                    !parse_u64(endpoint.substr(separator + 1), recovery_port) ||
                    recovery_port == 0 || recovery_port > 65'535) {
                    std::cerr << "recovery must be an IPv4 address and port, e.g. 192.0.2.10:18000\n";
                    return 2;
                }
                recovery_address = endpoint.substr(0, separator);
                have_recovery = true;
                index += 2;
                continue;
            }
            std::uint64_t parsed_value{};
            if (option == "--instrument" && index + 1 < argc && !have_instrument &&
                parse_u64(argv[index + 1], parsed_value) && parsed_value > 0 &&
                parsed_value <= UINT16_MAX) {
                instrument_id = parsed_value;
                have_instrument = true;
                index += 2;
                continue;
            }
            if (option == "--price-units-per-tick" && index + 1 < argc && !have_price_scale &&
                parse_u64(argv[index + 1], parsed_value) && parsed_value > 0 &&
                parsed_value <= UINT32_MAX) {
                price_units_per_tick = parsed_value;
                have_price_scale = true;
                index += 2;
                continue;
            }
            if (option == "--max-price-ticks" && index + 1 < argc && !have_max_price &&
                parse_u64(argv[index + 1], parsed_value) && parsed_value > 0 &&
                parsed_value <= UINT32_MAX) {
                maximum_price_ticks = parsed_value;
                have_max_price = true;
                index += 2;
                continue;
            }
            if (option == "--max-orders" && index + 1 < argc && !have_max_orders &&
                parse_u64(argv[index + 1], parsed_value) && parsed_value > 0 &&
                parsed_value < UINT32_MAX) {
                maximum_live_orders = parsed_value;
                have_max_orders = true;
                index += 2;
                continue;
            }
            std::uint64_t parsed_cpu{};
            if (option == "--feed-cpu" && index + 1 < argc && !have_feed_cpu &&
                parse_u64(argv[index + 1], parsed_cpu) && parsed_cpu <= UINT32_MAX) {
                feed_cpu = static_cast<unsigned>(parsed_cpu);
                have_feed_cpu = true;
                index += 2;
                continue;
            }
            if (option == "--consumer-cpu" && index + 1 < argc && !have_consumer_cpu &&
                parse_u64(argv[index + 1], parsed_cpu) && parsed_cpu <= UINT32_MAX) {
                consumer_cpu = static_cast<unsigned>(parsed_cpu);
                have_consumer_cpu = true;
                index += 2;
                continue;
            }
            std::cerr << "invalid or repeated listener option: " << option << '\n';
            return 2;
        }
        if (have_instrument != have_price_scale ||
            ((!have_instrument) && (have_max_price || have_max_orders))) {
            std::cerr << "instrument mirroring requires both --instrument and --price-units-per-tick\n";
            return 2;
        }
        if ((!have_backup && (have_backup_interface || have_backup_port)) ||
            (have_backup && backup_group.empty())) {
            std::cerr << "backup interface/port requires a non-empty --backup group\n";
            return 2;
        }
        if (have_backup && !have_backup_port) backup_port = port;
        return run_listener(argv[2], port, interface_address,
                            backup_group, backup_port, backup_interface,
                            recovery_address, recovery_port,
                            have_instrument, instrument_id, price_units_per_tick,
                            maximum_price_ticks, maximum_live_orders,
                            have_feed_cpu, feed_cpu, have_consumer_cpu, consumer_cpu);
    }
    usage(argv[0]);
    return 2;
}
