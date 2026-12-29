#include "page_arena.hpp"
#include "stl_book.hpp"

#include "hft/metrics/clock.hpp"
#include "hft/metrics/histogram.hpp"
#include "hft/thread_affinity.hpp"

#include <charconv>
#include <chrono>
#include <cstdint>
#include <fcntl.h>
#include <iomanip>
#include <iostream>
#include <memory_resource>
#include <optional>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

namespace {

using hft::Command;
using hft::CommandKind;
using hft::OrderStatus;
using hft::Side;
using hft::TimeInForce;
using hft::bench::PagePolicy;
using hft::metrics::CounterClock;
using hft::metrics::LatencyHistogram;

constexpr std::uint64_t passive_levels = 4096;
constexpr std::uint64_t match_price = passive_levels + 1;
constexpr std::uint64_t max_price = 2 * passive_levels + 2;
constexpr std::size_t arena_bytes = 192U * 1024U * 1024U;

struct Options {
    std::string_view book;
    PagePolicy page_policy{PagePolicy::Base};
    bool latency{};
    std::uint64_t iterations{2'000'000};
    std::size_t live_orders{1'000'000};
    std::optional<unsigned> cpu;
    std::string_view control;
    std::string_view acknowledgement;
};

void usage(const char* program) {
    std::cerr << "usage: " << program << " <stl|slab> <base|hugetlb> <latency|throughput>"
              << " [--orders N] [--iterations N] [--cpu N] [--perf-control FIFO,ACK_FIFO]\n";
}

bool parse_options(int argc, char** argv, Options& options) {
    if (argc < 4) return false;
    options.book = argv[1];
    const std::string_view pages = argv[2];
    const std::string_view measure = argv[3];
    if ((options.book != "slab" && options.book != "stl") ||
        (pages != "base" && pages != "hugetlb") ||
        (measure != "latency" && measure != "throughput")) return false;
    if (pages == "hugetlb") options.page_policy = PagePolicy::HugeTLB;
    options.latency = measure == "latency";
    for (int arg = 4; arg + 1 < argc; arg += 2) {
        const std::string_view option = argv[arg];
        const std::string_view value = argv[arg + 1];
        if (option == "--perf-control") {
            const auto separator = value.find(',');
            if (separator == 0 || separator == std::string_view::npos ||
                separator + 1 >= value.size() || options.latency) return false;
            options.control = value.substr(0, separator);
            options.acknowledgement = value.substr(separator + 1);
            continue;
        }
        std::uint64_t number{};
        const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), number);
        if (error != std::errc{} || end != value.data() + value.size()) return false;
        if (option == "--orders" && number >= 2 && number <= 1'000'000)
            options.live_orders = static_cast<std::size_t>(number);
        else if (option == "--iterations" && number > 0 && number <= 100'000'000)
            options.iterations = number;
        else if (option == "--cpu" && number <= UINT32_MAX)
            options.cpu = static_cast<unsigned>(number);
        else return false;
    }
    return argc % 2 == 0;
}

class Fifo {
public:
    explicit Fifo(std::string_view path) {
        if (path.empty()) return;
        fd_ = open(std::string(path).c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
        if (fd_ < 0) throw std::system_error(errno, std::generic_category(), "open perf control FIFO");
        struct stat metadata{};
        if (fstat(fd_, &metadata) != 0 || !S_ISFIFO(metadata.st_mode)) {
            close(fd_);
            throw std::runtime_error("perf control path must refer to a FIFO");
        }
    }

    ~Fifo() { if (fd_ >= 0) close(fd_); }
    Fifo(const Fifo&) = delete;
    Fifo& operator=(const Fifo&) = delete;
    int fd() const noexcept { return fd_; }

private:
    int fd_{-1};
};

class PerfGate {
public:
    explicit PerfGate(const Options& options) : control_(options.control), ack_(options.acknowledgement) {}

    void command(std::string_view message) const {
        if (control_.fd() < 0) return;
        if (write(control_.fd(), message.data(), message.size()) != static_cast<ssize_t>(message.size()))
            throw std::runtime_error("could not send perf control command");
        pollfd waiter{ack_.fd(), POLLIN, 0};
        if (poll(&waiter, 1, 5000) <= 0 || !(waiter.revents & POLLIN))
            throw std::runtime_error("perf did not acknowledge the control command");
        char response[32]{};
        const auto count = read(ack_.fd(), response, sizeof(response));
        if (count < 4 || std::string_view(response, static_cast<std::size_t>(count)).substr(0, 4) != "ack\n")
            throw std::runtime_error("unexpected perf control acknowledgement");
    }

private:
    Fifo control_;
    Fifo ack_;
};

std::uint64_t next_random(std::uint64_t& state) noexcept {
    state ^= state << 13U;
    state ^= state >> 7U;
    state ^= state << 17U;
    return state;
}

Command passive_order(std::uint64_t id) noexcept {
    const auto side = id % 2 == 0 ? Side::Buy : Side::Sell;
    // Scale a reversible 64-bit mix into a price level independently of parity.
    auto random = id + 0x9e3779b97f4a7c15ULL;
    random = (random ^ (random >> 30U)) * 0xbf58476d1ce4e5b9ULL;
    random = (random ^ (random >> 27U)) * 0x94d049bb133111ebULL;
    const auto level = (random ^ (random >> 31U)) % passive_levels;
    const auto price = side == Side::Buy ? 1 + level : match_price + 1 + level;
    return {.order_id = id, .quantity = 1, .price_ticks = price, .side = side};
}

struct MatchCheck {
    std::uint64_t next_id{};
    unsigned count{};
    bool valid{true};

    static void on_fill(void* opaque, const hft::Execution& fill) noexcept {
        auto& result = *static_cast<MatchCheck*>(opaque);
        result.valid &= fill.resting_order_id == result.next_id && fill.quantity == 1 &&
                        fill.price_ticks == match_price && fill.aggressor_side == Side::Buy;
        ++result.next_id;
        ++result.count;
    }
};

struct Timings {
    LatencyHistogram cancel;
    LatencyHistogram match;
};

template <bool Measure, typename Book>
[[gnu::noinline]] void execute_trace(Book& book, std::size_t live, std::uint64_t iterations,
                                     Timings& timing) {
    std::uint64_t random = 0x93acba170fefe11dULL;
    const Command first{.order_id = live + 1, .quantity = 1, .price_ticks = match_price, .side = Side::Sell};
    const Command second{.order_id = live + 2, .quantity = 1, .price_ticks = match_price, .side = Side::Sell};
    const Command ioc{.order_id = live + 3, .quantity = 2, .price_ticks = match_price,
                      .time_in_force = TimeInForce::ImmediateOrCancel};

    for (std::uint64_t i = 0; i < iterations; ++i) {
        const auto id = next_random(random) % live + 1;
        const Command cancel{.order_id = id, .kind = CommandKind::Cancel};
        std::uint64_t begin{};
        if constexpr (Measure) begin = CounterClock::now();
        const auto removed = book.submit(cancel);
        if constexpr (Measure) timing.cancel.record(CounterClock::now() - begin);
        if (removed.status != OrderStatus::Cancelled || removed.live_orders != live - 1)
            throw std::runtime_error("trace cancel verification failed");

        const auto restored = book.submit(passive_order(id));
        const auto posted_first = book.submit(first);
        const auto posted_second = book.submit(second);
        if (restored.status != OrderStatus::Accepted || restored.remaining_quantity != 1 ||
            posted_first.status != OrderStatus::Accepted || posted_first.remaining_quantity != 1 ||
            posted_second.status != OrderStatus::Accepted || posted_second.remaining_quantity != 1)
            throw std::runtime_error("trace add verification failed");

        MatchCheck execution{live + 1};
        const hft::ExecutionSink sink{&execution, MatchCheck::on_fill};
        if constexpr (Measure) begin = CounterClock::now();
        const auto matched = book.submit(ioc, sink);
        if constexpr (Measure) timing.match.record(CounterClock::now() - begin);
        if (matched.status != OrderStatus::Accepted || matched.executed_quantity != 2 ||
            matched.remaining_quantity != 0 || matched.live_orders != live ||
            execution.count != 2 || !execution.valid)
            throw std::runtime_error("trace FIFO match verification failed");
    }
}

bool same_level(const hft::LevelSnapshot& first, const hft::LevelSnapshot& second) noexcept {
    return first.present == second.present && first.price_ticks == second.price_ticks &&
           first.quantity == second.quantity && first.order_count == second.order_count;
}

void print_latency(std::string_view operation, const LatencyHistogram& values, std::uint64_t frequency) {
    const auto nanos = [&](double p) { return CounterClock::to_nanoseconds(values.percentile(p), frequency); };
    std::cout << "latency operation=" << operation << " samples=" << values.count()
              << " p50_ns=" << nanos(0.5) << " p99_ns=" << nanos(0.99)
              << " p99_9_ns=" << nanos(0.999) << " p99_99_ns=" << nanos(0.9999)
              << " max_ns=" << CounterClock::to_nanoseconds(values.maximum(), frequency) << '\n';
}

template <typename Book>
void profile(Book& book, const Options& options, const hft::bench::PageMapping& mapping,
             const PerfGate& gate) {
    for (std::uint64_t id = 1; id <= options.live_orders; ++id) {
        const auto inserted = book.submit(passive_order(id));
        if (inserted.status != OrderStatus::Accepted || inserted.remaining_quantity != 1)
            throw std::runtime_error("could not seed the profiling book");
    }
    const auto initial = book.snapshot();
    Timings timing;
    const auto warmup = std::max<std::uint64_t>(100'000, options.live_orders / 2);
    execute_trace<false>(book, options.live_orders, warmup, timing);
    const auto pages = mapping.verify();
    const auto frequency = options.latency ? CounterClock::ticks_per_second() : 0;

    gate.command("enable\n");
    const auto begin = std::chrono::steady_clock::now();
    if (options.latency) execute_trace<true>(book, options.live_orders, options.iterations, timing);
    else execute_trace<false>(book, options.live_orders, options.iterations, timing);
    const auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();
    gate.command("disable\n");

    const auto final_book = book.snapshot();
    if (initial.live_orders != options.live_orders || initial.live_orders != final_book.live_orders ||
        !same_level(initial.best_bid, final_book.best_bid) || !same_level(initial.best_ask, final_book.best_ask))
        throw std::runtime_error("trace end book differs from its seed state");

    const auto commands = options.iterations * 5;
    std::cout << std::fixed << std::setprecision(6)
              << "book_profile book=" << options.book
              << " pages=" << (options.page_policy == PagePolicy::Base ? "base" : "hugetlb")
              << " mode=" << (options.latency ? "latency" : "throughput")
              << " iterations=" << options.iterations << " commands=" << commands
              << " live_orders=" << final_book.live_orders << " warmup_iterations=" << warmup
              << " elapsed_s=" << elapsed << " commands_per_s=" << static_cast<double>(commands) / elapsed
              << " kernel_page_kib=" << pages.kernel_page_kib << " arena_rss_kib=" << pages.rss_kib
              << " arena_anon_huge_kib=" << pages.anon_huge_kib << " arena_hugetlb_kib=" << pages.hugetlb_kib
              << " final_bid=" << final_book.best_bid.price_ticks << ':' << final_book.best_bid.quantity
              << ':' << final_book.best_bid.order_count
              << " final_ask=" << final_book.best_ask.price_ticks << ':' << final_book.best_ask.quantity
              << ':' << final_book.best_ask.order_count << '\n';
    if (options.latency) {
        LatencyHistogram overhead;
        for (unsigned i = 0; i < 20'000; ++i) {
            const auto before = CounterClock::now();
            overhead.record(CounterClock::now() - before);
        }
        std::cout << "latency_clock unit=" << CounterClock::unit() << " ticks_per_second=" << frequency
                  << " clock_pair_p50_ns=" << CounterClock::to_nanoseconds(overhead.percentile(0.5), frequency)
                  << '\n';
        print_latency("random_cancel", timing.cancel, frequency);
        print_latency("two_fill_ioc", timing.match, frequency);
    }
}

} // namespace

int main(int argc, char** argv) {
    Options options{};
    if (!parse_options(argc, argv, options)) {
        usage(argv[0]);
        return 2;
    }
    try {
        if (options.cpu) {
            const auto error = hft::pin_current_thread(*options.cpu);
            if (error) throw std::system_error(error, "pin profiler thread");
        }
        const PerfGate gate(options);
        hft::bench::PageMapping mapping(arena_bytes, options.page_policy);
        std::pmr::monotonic_buffer_resource arena(mapping.data(), mapping.size(), std::pmr::null_memory_resource());
        if (options.book == "stl") {
            hft::bench::StlBook book(options.live_orders + 2, &arena);
            profile(book, options, mapping, gate);
        } else {
            hft::OrderBook book({1, max_price, options.live_orders + 2}, &arena);
            profile(book, options, mapping, gate);
        }
    } catch (const std::exception& error) {
        std::cerr << "book profile failed: " << error.what() << '\n';
        return 1;
    }
    return 0;
}
