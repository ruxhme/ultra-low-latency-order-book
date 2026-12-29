# Ultra-Low-Latency Order Book and Market Data Pipeline

[![License: MIT](https://img.shields.io/github/license/ruxhme/ultra-low-latency-order-book)](LICENSE)

A C++20 project built around three related but separate components:

1. A single-writer limit order book that applies add, cancel, and replace commands with price-time priority.
2. A UDP multicast receiver that decapsulates MoldUDP64, checks message sequencing, dispatches all 23 Nasdaq TotalView-ITCH 5.0 message types, and publishes fixed-size events across an SPSC ring.
3. A public Coinbase Advanced Trade WebSocket adapter that builds a sequence-checked market-by-price book and decodes a deduplicated public-trade stream.

The original architecture brief treated ITCH as an input to order execution. Nasdaq defines TotalView-ITCH as an **outbound market data feed**, so this project keeps feed decoding separate from private order entry. The matching engine takes `Command` records; the feed handler emits `MarketEvent` records. See the [Nasdaq ITCH specification](https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/NQTVITCHSpecification.pdf).

## Architecture

```mermaid
flowchart LR
  A[Order-entry producer] -->|64-byte Command| B[SPSC command ring]
  B --> C[Single-writer matching engine]
  C --> D[Executions]
  E[UDP multicast] --> F[MoldUDP64 framing and sequence check]
  E2[Backup UDP multicast] --> F
  F --> G[ITCH 5.0 decoder]
  G -->|64-byte MarketEvent| H[SPSC market-data ring]
  H --> I[Feed consumer and optional one-instrument mirror]
  J2[GLIMPSE snapshot ITCH messages] --> K2[Staged order-book restore]
  K2 -->|G marker sequence cutoff| F
  O[OUCH 5.0 order requests] --> P[SoupBinTCP framing codec]
  P -. authorized port/credentials required .-> Q[Nasdaq OUCH host]
  J[Coinbase public WebSocket] --> K{Channel decoder}
  K -->|l2_data| L[Sequence-checked market-by-price book]
  K -->|market_trades| M[Deduplicated public trades]
  K -->|heartbeats| N[Feed liveness]
  R1[Historical ITCH file or stdin] --> R2[Buffered framing and ITCH validation]
  R2 --> R3[Route by stock locate and decode selected orders]
  R3 --> R4[One sparse replay book per symbol]
```

The book stores a configured dense tick window in flat arrays using 64-bit integer tick coordinates, uses a hierarchical bitmap to find the next occupied price, keeps FIFO orders in intrusive index-linked queues, and indexes order IDs with a preallocated open-addressed table. The book provisions its vectors in the constructor; `submit()` performs no heap allocation. A test instruments global allocation calls while exercising the hot path. One book instance owns one instrument and must be mutated by only one thread. Because price levels are dense arrays, memory use depends on the configured window width even though tick values themselves are 64-bit.

The Coinbase adapter is a separate public market-data path. It subscribes to the documented `level2`, `market_trades`, and `heartbeats` channels, parses the `l2_data` snapshot/update envelope, and applies absolute per-price sizes. It rejects sequence regressions and discards local state on reconnect, then waits for fresh snapshots. It does not treat every numeric `sequence_num` jump as a loss: live messages showed jumps while the Level 2 channel continued delivering updates, and Coinbase documents that this channel guarantees delivery. Decimal prices and quantities use exact integer units at 1e-8 scale. The separate public-trade decoder filters products and duplicate trade IDs, checks sequence regressions, and reports the newest trade in each batch. The live adapter keeps a sorted market-by-price book; it does not convert aggregate depth into synthetic order IDs or mix it with ITCH market-by-order events. Coinbase documents the [public Advanced Trade endpoint and unauthenticated market-data channels](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-endpoints), [Level 2 snapshot/update semantics](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/websocket/level2), and [batched market trades](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/websocket/market-trades).

The ITCH 5.0 dispatcher recognizes all 23 message types in Nasdaq's specification. Add/execute/cancel/delete/replace messages become typed order payloads; trade and administrative messages are classified and their message-specific bytes are retained after the normalized common header. Unknown future types are ignored safely, while malformed sizes for known types fail closed. The `MarketEvent` remains exactly 64 bytes. ITCH Price(4) values stay integer encoded until instrument metadata maps them to the book's 64-bit tick coordinates. The generic SBE helper decodes only the standard 8-byte message header; message bodies require the venue's schema and generated codecs. This project selects the complete ITCH dispatcher rather than a venue-specific SBE codec. FIX describes SBE as a low-latency encoding with schema-defined layouts: [FIX SBE standard](https://www.fixtrading.org/standards/simple-binary-encoding-sbe).

### Architecture plan coverage

| Plan area | Implementation and verification |
| --- | --- |
| Single-writer matching engine | Price-time matching, IOC/GTC, partial fills, cancel/replace, preallocated order pool, no hot-path allocations; direct and randomized lifecycle tests. |
| Cache and thread topology | 64-byte `Command` and `MarketEvent`, cache-line-separated SPSC indices, producer/consumer demonstration, concurrent ring-order test. Linux CPU pinning is best-effort. |
| Price and order storage | 64-bit integer ticks over a configured dense range, flat level arrays, hierarchical bitmap, intrusive order links, preallocated ID table; wide-tick test. |
| Binary market-data pipeline | UDP multicast, Linux `recvmmsg`, MoldUDP64 sequencing and bounded retransmission recovery, all 23 ITCH 5.0 type IDs, 64-byte event ring, atomic packet batches, and a bounded ordered retry buffer for event-ring backpressure; every type, malformed-size, and retry path tested. |
| Historical exchange-data replay | Buffered Nasdaq BinaryFILE framing, complete session and truncation checks, ITCH validation, and exact reconstruction of selected or all Stock Directory books in one pass. Fixture tests cover non-seekable input and interleaved symbols. |
| Historical strategy simulation | Single-symbol FIFO shadow quotes, independent feed and order-entry delays, an inventory cap, maker rebates, optional best-level taker fills and a fill CSV. |
| Microstructure research | Event-level OFI, absorbing-Markov micro-price, and held-out Avellaneda–Stoikov quotes replayed through the FIFO simulator. |
| Statistical strategy audit | Expanding, purged and embargoed walk-forward fits, a fixed trial grid, session-level Deflated Sharpe, reconciled PnL, and 100 ms / 1 s fill markouts. |
| Event-by-event depth verification | Exact bid and ask prices and share quantities at all ten ranks on public LOBSTER samples. A separate full ITCH 5.0 replay also checks order counts. |
| Feed redundancy and snapshot bootstrap | Optional second multicast lane shares the sequence pipeline, suppresses overlap and tolerates a malformed copy; GLIMPSE messages build a private book and hand off at the `G` marker sequence. Pipeline overlap, malformed-packet atomicity, snapshot restore and cutoff tests cover the offline path. |
| Native order-entry protocol | Bounded OUCH 5.0 encoders for enter/replace/cancel, all 17 host response layouts in Nasdaq's October 2025 specification, and a SoupBinTCP NTF login/order session; framing, authentication handshake, risk rejection, reports and heartbeat are tested against a local mock server. |
| Measurement | Direct book benchmark, a warmed threaded SPSC-to-matcher benchmark, and a synthetic MoldUDP64/ITCH-to-atomic-SPSC feed benchmark; p50/p99/p99.9 from a fixed-memory log-linear histogram. This is a custom approximation, not the HdrHistogram library. |

Nasdaq's TotalView product uses ITCH 5.0 for market data; its native order-entry protocol is OUCH 5.0. Nasdaq does not publish an SBE body schema for this TotalView feed, so this project decodes ITCH and retains only a generic SBE message-header helper. The project does not claim a venue-specific SBE body codec.

On Linux the receiver batches datagrams with `recvmmsg`; macOS and other POSIX builds use a `poll`/`recv` fallback. CPU pinning is available on Linux. Configure the optional `--backup` multicast group to receive two channel copies through one shared MoldUDP64/ITCH sequence pipeline. Duplicate and overlapping sequence ranges are discarded; if either socket fails to open or receive, the other lane continues. A sequence gap queues later packets in a bounded reorder buffer, sends the 20-byte MoldUDP64 retransmission request, and resumes in sequence. Recovery stops after a two-second timeout or if bounded buffers fill. Nasdaq documents the request fields and partial-response behavior in its [MoldUDP64 specification](https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/moldudp64.pdf).

`GlimpseSnapshotBuilder` applies one instrument's GLIMPSE ITCH snapshot into a staging book. It publishes the book only after a valid `G` end marker and exposes the marker's sequence cutoff; `ItchPipeline::start_at()` then skips any overlapping live packets and continues from that cutoff. The online listener does not establish a GLIMPSE SoupBinTCP session or automatically load the snapshot: a caller must acquire the authorized snapshot stream and pass its ITCH message bodies to the builder. See Nasdaq's [GLIMPSE 5.0 specification](https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/NQGlimpseSpecification_5.0.pdf) and [SoupBinTCP specification](https://nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/soupbintcp.pdf).

The OUCH 5.0 module encodes enter (`O`), replace (`U`), and cancel (`X`) requests into caller-owned buffers, and parses all 17 host response layouts in Nasdaq's October 2025 specification (`S`, `A`, `U`, `C`, `D`, `E`, `B`, `J`, `P`, `I`, `T`, `M`, `R`, `X`, `G`, `K`, `Q`). `hft_nasdaq_ntf` opens a TCP session, performs SoupBinTCP login, frames split/coalesced streams, counts sequenced reports, sends required heartbeats, and supports a single risk-limited IOC enter in an NTF session. It never automatically reconnects or resends after a connection failure because an unsequenced request may have reached the host before the socket failed. The wire formats follow Nasdaq's [OUCH 5.0](https://www.nasdaqtrader.com/content/technicalsupport/specifications/TradingProducts/OUCH5.0.pdf) and [SoupBinTCP](https://nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/soupbintcp.pdf) specifications.

Nasdaq's August 2026 self-match-prevention update added AIQ Strategy and AIQ Group ID optional tags to OUCH order messages. The codec validates and preserves these appendages as TagValue bytes; it does not interpret their business semantics. See Nasdaq's [2026 OUCH update](https://www.nasdaqtrader.com/TraderNews.aspx?id=ETU2026-4).

### Nasdaq NTF client

The client is NTF-scoped and has no production mode. Configure `NASDAQ_NTF_ENVIRONMENT=NTF`, `NASDAQ_NTF_HOST`, `NASDAQ_NTF_PORT`, `NASDAQ_NTF_USERNAME`, and `NASDAQ_NTF_PASSWORD` from Nasdaq's assigned test credentials and a local secret manager. Optional `NASDAQ_NTF_SESSION` and `NASDAQ_NTF_SEQUENCE` select the Soup session and next response sequence; the sequence defaults to 1. The login prints neither username nor password and wipes the client's copied password buffer after sending the login packet.

Run `./build/hft_nasdaq_ntf --connect-only` to authenticate, observe reports/heartbeats briefly, and log out without sending an order. To send a test order, the explicit `--send-test-ioc` mode requires the exact symbol, side, quantity and limit price, explicit max-quantity/max-notional caps, `--confirm-ntf`, and `NASDAQ_NTF_NEXT_USER_REF`. It sends at most one IOC order per process. The process reports a completed TCP write separately from an OUCH acknowledgement and checks whether accepted shares are accounted for by execution, cancellation, or an explicit dead-order state. An unresolved, incomplete, or disconnected outcome exits without retrying and tells the operator to reconcile that UserRefNum first. Keep the assigned next UserRefNum durable and advance it according to Nasdaq's daily uniqueness rule before another process run.

SoupBinTCP's username/password fields are simple authentication and are not encrypted by this protocol. Use only Nasdaq-approved NTF connectivity or VPN and verify the assigned endpoint before starting the client. The test-facility network, port, session, and credentials must come from Nasdaq; the current workspace has no NTF endpoint or credentials configured, so no Nasdaq host was contacted and no order was sent. This client is a protocol/testing adapter, not a production order manager: it does not persist order state, reconcile reconnects, submit replace/cancel over the session, or enable production order entry. Nasdaq describes available NTF connectivity and test access on its [Testing Facility page](https://www.nasdaqtrader.com/Trader.aspx?id=TestingFacility).

The listener can optionally mirror one instrument's visible ITCH orders. Pass that day's stock-locate value and the instrument's integer ITCH-price-units per tick; the mirror applies add, execute, cancel, delete, and replace events without matching them. The default book price range and order pool can be raised with CLI options. Start from a complete session or a valid snapshot/replay boundary; starting mid-session without a snapshot can produce an unknown-order consistency failure.

## Build

Requires CMake 3.20+, a C++20 compiler, Boost 1.74+ (Beast/Asio), and OpenSSL 1.1.1+. Ubuntu CI installs `libboost-dev` and `libssl-dev`; macOS uses Homebrew Boost and OpenSSL 3.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

## Run

```sh
./build/hft demo
./build/hft bench 1000000 5
./build/hft bench 1000000 5 2 # optional Linux CPU pinning
./build/hft bench-pipeline 1000000
./build/hft bench-pipeline 1000000 2 3 # producer and matcher CPUs on Linux
./build/hft bench-feed 100000
./build/hft replay-itch nasdaq_itch_sample.bin
gzip -dc nasdaq_itch_sample.gz | ./build/hft replay-itch -
./build/hft live BTC-USD 60 # live public feed for 60 seconds
./build/hft live BTC-USD # run until Ctrl-C
./build/hft listen 239.1.2.3 19000 [--interface 192.0.2.20] \
  [--backup 239.1.2.4 --backup-interface 192.0.2.20] \
  [--recovery 192.0.2.30:18000] [--instrument 17 --price-units-per-tick 100] \
  [--max-price-ticks 1000000 --max-orders 65536] [--feed-cpu 2] [--consumer-cpu 3]
```

`demo` shows a resting ask, a marketable buy, and the resulting top of book over the SPSC command ring. `bench [pairs] [repetitions] [cpu]` warms the book, then measures add/cancel operations and ask-plus-marketable-buy match pairs. It reports per-round command throughput, p50/p99/p99.9 latency, sample counts, and maxima. On x86-64, latency is measured with serialized `RDTSCP` and converted to nanoseconds using a short counter-frequency calibration; on other architectures the clock uses monotonic nanoseconds. The optional CPU argument requests affinity on Linux and reports when the operating system does not support it. The histogram is a fixed-memory log-linear approximation, not a claim of compatibility with the HDR Histogram library. Timing includes clock-read overhead. Results depend on CPU model, compiler flags, frequency policy, core placement, and operating-system load; collect them on the target Linux host before making performance claims.

`bench-pipeline [pairs] [producer-cpu matcher-cpu]` warms a producer thread, SPSC command ring, and single matching thread, then measures add/cancel throughput and enqueue-to-dequeue latency. It requires both CPU arguments if pinning is requested. Handoff percentiles include time waiting behind queued commands and operating-system scheduling, so they are not the isolated cost of a ring push/pop. The producer retry count helps identify a saturated queue. The direct `bench` mode remains useful for measuring book operations independently of that queueing delay.

`bench-feed [packets]` measures synthetic MoldUDP64 framing, ITCH Add/Delete decoding, sequencing, atomic batch publication to a bounded SPSC ring, and application into a one-instrument mirror. It reports packet and normalized-event throughput plus per-packet consume latency. It is a single-thread local microbenchmark with generated datagrams; it excludes socket receive, multicast, kernel scheduling, and NIC latency.

The in-repository CI workflow builds and runs tests on Linux and macOS. Its Linux job compiles the `recvmmsg` receiver path; the macOS build covers the POSIX `poll`/`recv` fallback. A separate Linux job runs AddressSanitizer and UndefinedBehaviorSanitizer. For local verification, run the one-command script:

```sh
./scripts/verify.sh
```

It builds and runs the Release and ASan/UBSan suites. Set `HFT_BUILD_JOBS` to control build parallelism. The equivalent manual commands are:

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON
cmake --build build --parallel
ctest --test-dir build --output-on-failure

cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug \
  -DHFT_ENABLE_SANITIZERS=ON -DBUILD_TESTING=ON
cmake --build build-asan --parallel
ASAN_OPTIONS=halt_on_error=1 UBSAN_OPTIONS=halt_on_error=1 \
  ctest --test-dir build-asan --output-on-failure
```

The deterministic test executable includes randomized order-book lifecycle checks against a simple reference model, feed and decoder boundary cases, all 23 ITCH layouts through MoldUDP64, all 17 documented OUCH host response layouts, an instrumented no-allocation check, wide price ticks, atomic SPSC batches, and concurrent SPSC ordering. All benchmark modes are local microbenchmarks: they do not measure NIC-to-book latency, kernel bypass, exchange round-trip time, or a production deployment.

### Recorded local microbenchmark

Three fresh runs of `./build/hft bench 1000000 5` were collected on this Apple M2 host in a Release build on 2026-12-04. Each invocation measured 20 million commands across five rounds. Median-round throughput across the invocations was 28.36, 25.02, and 26.53 million commands/s (26.53 million/s median). Add/cancel p50 was 41 ns; p99 ranged from 42 to 83 ns and p99.9 from 83 to 166 ns. Match-pair p50 was 41 ns; p99 ranged from 42 to 84 ns and p99.9 from 125 to 250 ns. Max samples ranged from 127 to 676 μs, showing desktop scheduling outliers. Three `./build/hft bench-feed 100000` runs processed 4 million normalized events each at 34.54–35.98 million events/s (35.77 million/s median) with 1,200-byte, 40-message synthetic packets. Per-packet consume p50 was 666–708 ns, p99 958 ns, and p99.9 1.08–1.25 μs. The complete synthetic feed benchmark also drains the ring and applies events into a mirror; packet-consume latency excludes that consumer work.

Three unpinned `./build/hft bench-pipeline 1000000` runs measured 14.46–16.31 million commands/s (15.74 million/s median). Queue handoff p50 was 247–248 μs, while p99 ranged from 426 μs to 1.02 ms and p99.9 from 582 μs to 3.36 ms. This metric includes queue backlog and desktop thread scheduling; it is not a ring-operation latency figure. All measurements include clock and histogram overhead where applicable, and none represent Linux server, NIC, exchange-path, or production performance. Collect pinned runs on the target Linux host before making performance claims.

The listener expects a live IPv4 multicast feed carrying MoldUDP64 packets with ITCH 5.0 message bodies. It reports normalized-event counts by message class and stops on malformed input or unrecoverable sequence discontinuity. If the event ring is full, it holds complete datagrams in a bounded 64-packet retry buffer and retries them in sequence on incoming packets and idle polls; it stops if that buffer fills. Configure the correct recovery server for the selected channel; the feed socket is also used to send retransmission requests and receive unicast responses. Validate channel, routing, and instrument metadata before using a venue feed.

### Linux hardware profiling

`hft_book_profile` compares the existing flat slab matcher with a reference using `std::map` price levels, `std::list` FIFO queues and an `std::unordered_map` order index. Both use the same anonymous-mapping policy. The STL nodes use a PMR pool to recycle storage within the mapping. The slab uses the same production matching code with its vectors and bitmap buffers backed by that mapping.

The fixed trace seeds one million orders and warms each book with 500,000 iterations. Each measured iteration cancels a deterministic random resting order, re-adds it, posts two orders at a dedicated ask price, and submits a buy IOC that executes both in FIFO order. All four cells check the execution order and quantities, live-order counts, and the final top of book.

The base case uses `MADV_NOHUGEPAGE`. The HugeTLB case requests explicit 2 MiB pages with `MAP_HUGETLB`. Both validate the arena in `/proc/self/smaps` after warm-up. Latency trials measure individual cancels and two-fill IOC submissions, including the clock-read overhead. The p99.99 values are histogram bucket lower bounds. Separate uninstrumented trials measure command throughput. The counter and flame graph passes enable Linux `perf` only around the measured trace. [Linux HugeTLB documentation](https://docs.kernel.org/admin-guide/mm/hugetlbpage.html) · [Linux perf stat](https://man7.org/linux/man-pages/man1/perf-stat.1.html)

Run on a dedicated Linux host or disposable VM with the requested pages and perf access. This example reserves 256 MiB in the host-wide 2 MiB HugeTLB pool.

```sh
cmake -S . -B build-profile -DCMAKE_BUILD_TYPE=Release -DHFT_PROFILE_FRAME_POINTERS=ON
cmake --build build-profile --parallel --target hft_book_profile
git clone https://github.com/brendangregg/FlameGraph.git build/FlameGraph
git -C build/FlameGraph checkout --detach 41fee1f99f9276008b7cd112fca19dc3ea84ac32
sudo sysctl -w vm.nr_hugepages=128
sudo python3 benchmarks/profile_books.py --binary build-profile/hft_book_profile \
  --flamegraph build/FlameGraph --output build/profile
```

#### Recorded ARM Linux results

The four configurations ran on the same GitHub Actions **Arm Neoverse-V3** VM with Ubuntu 24.04, Linux 7.0.0, GCC 13.3 Release and perf 7.0.14. The benchmark thread was pinned to CPU 2. Each latency result is the median of five trials with **five million samples per operation per trial**. The median clock-read pair was 28 ns. Throughput is the median of three separate untimed-per-operation trials, each covering 20 million commands. All cells ended with one million live orders and identical top-of-book snapshots. [Profiling run](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/52515071281) · [Raw trials and counters](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/52515071281/artifacts/18141932998)

| Book | Linux page size | Backed arena | Million commands/s | Cancel p50 / p99.99 | Two-fill IOC p50 / p99.99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| STL | 4 KiB | 85.85 MiB | 4.18 | 552 / 4,464 ns | 148 / 2,760 ns |
| STL | 2 MiB HugeTLB | 88.00 MiB | 4.44 | 464 / 3,368 ns | 148 / 2,104 ns |
| Slab | 4 KiB | 74.34 MiB | 12.98 | 264 / 3,336 ns | 68 / 280 ns |
| Slab | 2 MiB HugeTLB | 76.00 MiB | 13.95 | 244 / 2,504 ns | 68 / 264 ns |

The slab processed **3.11×** as many commands per second as STL with 4 KiB pages and **3.14×** with HugeTLB. HugeTLB raised median throughput by **6.3% for STL** and **7.5% for the slab**, and lowered median cancel p99.99 by about **25%** in both. STL cancel p99.99 varied across runs, from **4,088–9,920 ns** with base pages and **3,184–10,656 ns** with HugeTLB. The corresponding slab ranges were **3,216–3,432 ns** and **2,440–2,528 ns**. These are single-threaded measurements of local book operations on a VM. [All percentile and range results](docs/profiles/summary.json)

| Book | Linux pages | IPC | Branch miss rate | L1D miss rate | L1 data TLB refill rate | LLC read miss rate |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| STL | 4 KiB | 2.497 | 0.784% | 2.616% | 1.1930% | 88.49% |
| STL | 2 MiB HugeTLB | 2.636 | 0.782% | 2.731% | 0.00355% | 91.35% |
| Slab | 4 KiB | 1.825 | 0.916% | 1.066% | 0.8724% | 84.68% |
| Slab | 2 MiB HugeTLB | 1.955 | 0.908% | 1.091% | 0.00259% | 83.32% |

The table uses median ratios from three grouped `perf stat` trials. The data TLB rate divides `l1d_tlb_refill` by `l1d_tlb`, and the LLC rate divides `ll_cache_miss_rd` by `ll_cache_rd`. HugeTLB reduced the observed refill rate by about **336×** in each implementation. The median measured CPU migration count was zero in every case. [PMU event names and supplemental counters](docs/profiles/summary.json)

The flame graphs show cycle-weighted stacks from separate `perf record -e cycles:u` runs at a requested 499 Hz. More than 99.7% of the stack weight in every graph included the benchmark trace. Download an SVG and open it in a browser for zoom and search. [FlameGraph tool](https://github.com/brendangregg/FlameGraph)

<details>
<summary>View STL and slab flame graphs</summary>

**STL with 4 KiB pages**

![Cycle-weighted STL flame graph with 4 KiB pages](docs/profiles/stl-base.svg)

**STL with 2 MiB HugeTLB pages**

![Cycle-weighted STL flame graph with 2 MiB HugeTLB pages](docs/profiles/stl-hugetlb.svg)

**Slab with 4 KiB pages**

![Cycle-weighted slab flame graph with 4 KiB pages](docs/profiles/slab-base.svg)

**Slab with 2 MiB HugeTLB pages**

![Cycle-weighted slab flame graph with 2 MiB HugeTLB pages](docs/profiles/slab-hugetlb.svg)

</details>

### Offline Nasdaq ITCH BinaryFILE replay

`replay-itch` validates each two-byte big-endian record length and applies the same ITCH wire checks as the live decoder. It builds full events only for the selected books. A BinaryFILE stream can finish with a zero-length footer. Nasdaq's public July 2019 archive finishes at clean EOF after the ITCH End of Messages event. Replay accepts that ending when the first record is Start of Messages and the last record is End of Messages. It rejects incomplete record lengths and payloads in either format. Pass an uncompressed file or stream the payload from gzip:

```sh
gzip -dc nasdaq_itch_sample.gz | ./build/hft replay-itch -
```

Without `--symbol`, replay validates and decodes the file and counts unrecognized message types. With a symbol, it resolves the day's stock locate from the ITCH Stock Directory and applies that instrument's order events to a bounded book. Choose `--price-units-per-tick` so every displayed price in the capture is an exact multiple of that unit. Set `--max-price-ticks` high enough for the session's highest price at that scale. The file's record ordinal is a local replay identifier. Live MoldUDP64 sequence numbers are part of the packet transport. This offline path exercises archive framing, ITCH decoding, and book updates. See Nasdaq's [public ITCH archives](https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/), [BinaryFILE specification](https://nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/binaryfile.pdf), and [ITCH 5.0 specification](https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/NQTVITCHSpecification.pdf).

Use `--compact-prices` for a symbol whose order prices span a wide range. This mode reads 256 KiB blocks in one pass and applies orders as they arrive. An order ID hash table points directly to the order's bid or ask level. The ordered price maps create levels on demand and remove them when the last order leaves. A separate set counts distinct session prices for reporting. Prices stay in the original ITCH Price(4) units, where one unit is $0.0001. The replay accepts an uncompressed file or stdin, including a pipe from gzip.

```sh
gzip -dc build/session.gz | ./build/hft replay-itch - --symbol AAPL --compact-prices
```

Repeat `--symbol` to replay multiple books from the same archive read. Replay resolves the requested names through ITCH Stock Directory records and uses a stock-locate lookup to route each order event to its own book. It reports archive totals once and prints a separate summary for each symbol. The `--max-orders` limit applies to each book.

```sh
./build/hft replay-itch build/session.itch --symbol AAPL --symbol IWM --compact-prices
./build/verify_itch_session build/session.itch AAPL IWM --compact-prices
```

Use `--all-symbols` to build a sparse book for every symbol in the Stock Directory. Books can grow up to the per-symbol `--max-orders` limit, which defaults to 65,536. The order tables grow as orders arrive, so directory entries without orders do not allocate a full order table. The CLI prints one summary per symbol in directory order.

```sh
./build/hft replay-itch build/session.itch --all-symbols
gzip -dc build/session.gz | ./build/hft replay-itch - --all-symbols
./build/verify_itch_session build/session.itch --all-symbols
```

#### Full session replay on Linux

The July 30, 2019 Nasdaq main-market capture, [`07302019.NASDAQ_ITCH50.gz`](https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/07302019.NASDAQ_ITCH50.gz), matched Nasdaq's listed size of 3,662,140,094 bytes and passed gzip integrity checks. The observed archive SHA-256 was `c65784c48c28735901ae442dc00e215834218a359bc12a139ab4eec209bc2d4a`. Each pass decoded **282,229,684 records** across **8,661,679,413 uncompressed bytes**, with zero unknown message types. The verifier saw all six ITCH System Events in order, from Start of Messages to End of Messages. [Full run and logs](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/48631530897)

The capture was scanned across all symbols and the displayed order book was rebuilt for IWM (stock locate 4323). The independent verifier parses the raw order fields into an order-ID map and ordered price maps. It compared live order count and best bid and ask price, share quantity, and order count after each of **1,727,273** IWM book mutations, with **zero mismatches**. Peak live orders reached **788**, and both books were empty at End of Messages. The production replay counted another 1,862 IWM trade records, which leave the displayed orders unchanged.

| Exchange event | Live IWM orders | Best bid | Best ask |
| --- | ---: | ---: | ---: |
| Start of Market Hours | 158 | $155.07 × 1,900 | $155.10 × 2,100 |
| End of Market Hours | 463 | $157.81 × 3,675 | $157.82 × 4,600 |
| End of Messages | 0 | — | — |

A price scan selected IWM for this run because all its displayed prices fit the dense book with exact one-cent ticks and a ceiling of 18,651 ticks.

Three passes per mode ran on an unpinned GitHub-hosted Linux x86-64 VM with four vCPUs, an AMD EPYC 9V45, Ubuntu 26.04.1, and GCC 15.2.0 with a CMake Release build. Each pass read the same uncompressed file after the verification pass, so OS caching could affect the results. Timings include file reads and decoding, plus book allocation and updates in book mode. Download, decompression, and reference verification ran outside the timed passes.

| Replay mode | Median elapsed (range) | Median million records/s (range) | Peak RSS across runs |
| --- | ---: | ---: | ---: |
| Scan and decode all records | 9.94 s (9.84–9.97) | 28.39 (28.30–28.67) | 6.6 MiB |
| Scan, decode, and mirror IWM | 10.48 s (10.19–12.17) | 26.93 (23.18–27.69) | 11.7 MiB |

Reproduce the verification and replay after building the Release target. The commands need about 13 GB of free space for both copies of the archive.

```sh
curl -fL -C - -o build/session.gz 'https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/07302019.NASDAQ_ITCH50.gz'
gzip -dc build/session.gz > build/session.itch
c++ -std=c++20 -O3 -I include tests/verify_itch_session.cpp build/libhft_core.a -o build/verify_itch_session
./build/verify_itch_session build/session.itch IWM 100 18651
./build/hft replay-itch build/session.itch
./build/hft replay-itch build/session.itch --symbol IWM --price-units-per-tick 100 --max-price-ticks 18651
```

#### AAPL full session with compact prices

The July 30, 2019 archive contains **5,597 distinct AAPL order prices**, spanning **$0.0001 to $199,999.99**. The compact index used 5,597 price slots and preserved every price at its original precision. The archive matched the SHA-256 above, and each replay decoded all **282,229,684 records** with zero unknown types. [AAPL validation and benchmark logs](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/48634323931)

An independent parser read the archive separately and matched the replay's record number, live order count, and best bid and ask prices, share quantities, and order counts after all **1,299,187 AAPL book updates**. There were **zero mismatches**. The book peaked at **32,854 live orders** and was empty at End of Messages. The replay also counted 16,654 AAPL trade records alongside the book updates.

| Exchange event | Live AAPL orders | Best bid | Best ask |
| --- | ---: | ---: | ---: |
| Start of Market Hours | 1,701 | $208.72 × 6,011 | $208.83 × 700 |
| End of Market Hours | 32,804 | $208.85 × 3,600 | $208.89 × 1,317 |
| End of Messages | 0 | — | — |

Three passes per mode ran on the same unpinned GitHub-hosted x86-64 VM with four vCPUs, an Intel Xeon 6975P-C, Ubuntu 24.04.5, and GCC 13.3.0 in a CMake Release build. Both modes read the uncompressed file after verification, with the operating system's file cache left in its normal state. AAPL timings include the two file passes and a median **8.37 s** to build the compact price index. Throughput uses one session's record count divided by total wall time. Download, decompression, and reference verification ran outside the timed passes.

| Replay mode | Median elapsed (range) | Median million records/s (range) | Peak RSS across runs |
| --- | ---: | ---: | ---: |
| Scan and decode all records | 14.93 s (14.88–14.93) | 18.91 (18.90–18.96) | 6.1 MiB |
| Build the price index, decode, and mirror AAPL | 23.51 s (23.50–23.55) | 12.00 (11.98–12.01) | 10.7 MiB |

Use the same uncompressed file and verifier build from the commands above.

```sh
./build/verify_itch_session build/session.itch AAPL --compact-prices
./build/hft replay-itch build/session.itch --symbol AAPL --compact-prices
```

#### AAPL replay performance after buffering

The optimized replay completed the same July 30, 2019 capture in a median **8.08 s**, down from the original **23.51 s** result. A separate comparison rebuilt the original commit `e525aee` and the optimized version with GCC 13.3.0 in Release mode. It ran each version three times in alternating order on the same GitHub-hosted Intel Xeon 6975P-C VM running Ubuntu 24.04.5. On that runner, total time fell by **65.5%**, a **2.90× speedup**. [Comparison workflow and logs](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/48838716743)

| Full AAPL replay | Median elapsed (range) | Median price index time | Median million records/s | Peak RSS across runs |
| --- | ---: | ---: | ---: | ---: |
| Original code, same runner | 23.42 s (23.39–23.48) | 8.26 s | 12.05 | 10.7 MiB |
| Buffered reads and selective event decoding | 8.08 s (8.05–8.09) | 2.82 s | 34.94 | 10.9 MiB |

The timings include both file passes, price indexing, validation, and book updates. Download, decompression, and reference verification ran before the benchmark. The reference matched all **1,299,187 AAPL book updates** again with zero mismatches. Each timed replay processed **282,229,684 records**, indexed all **5,597 prices**, and reached End of Messages with an empty book.

#### One-pass AAPL replay

The one-pass replay completed the same July 30, 2019 capture in a median **4.97 s**, down from the previously recorded **8.08 s**. A fresh comparison ran both versions three times each in alternating order on the same GitHub-hosted Intel Xeon 6975P-C VM with Ubuntu 24.04.5 and GCC 13.3.0 in Release mode. The two-pass commit `266e18f` took **7.98 s** on that runner. One-pass replay cut wall time by **37.7%** for a **1.61× speedup**. Timings start with the uncompressed file and include validation and book reconstruction. [Benchmark and verifier logs](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/49009952121)

| Full AAPL replay | Median elapsed (range) | Median million records/s | Peak RSS across runs |
| --- | ---: | ---: | ---: |
| Two passes, same runner | 7.98 s (7.97–7.98) | 35.38 | 10.9 MiB |
| One pass with sparse price levels | 4.97 s (4.94–5.00) | 56.80 | 8.5 MiB |

The independent verifier matched the live order count and best bid and ask prices, quantities, and order counts after all **1,299,187 AAPL book updates**. Both versions processed **282,229,684 records**, accepted **5,597 distinct prices** from **$0.0001 to $199,999.99**, and ended with an empty book. The one-pass path also passed regression tests with non-seekable input and a replacement at the live-order limit.

#### AAPL and IWM in one pass

Replaying both books took a median **5.41 s** over the same July 30, 2019 capture. The historical AAPL-only reference was **4.97 s** on the Xeon runner above. On the AMD EPYC 7763 runner used for this comparison, that original commit `6f48157` took **5.25 s** and adding IWM to the new AAPL-only path added **0.22 s** (**4.3%**). Both builds used GCC 13.3.0 in Release mode on Ubuntu 24.04.5. Each mode ran three times in rotating order against the same uncompressed file. The timings include framing, validation and book reconstruction. [Benchmark and verifier logs](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/49069860186)

| Full session replay | Median elapsed (range) | Median million records/s | Peak RSS across runs |
| --- | ---: | ---: | ---: |
| Original AAPL-only code, same runner | 5.25 s (5.24–5.25) | 53.78 | 8.3 MiB |
| Current AAPL only | 5.18 s (5.12–5.23) | 54.47 | 8.3 MiB |
| Current AAPL and IWM together | 5.41 s (5.40–5.41) | 52.21 | 8.7 MiB |

The shared replay processed **282,229,684 archive records** once. The independent reference matched record order, live order count and best bid and ask prices, quantities and order counts after every update to either book. Both books ended empty.

| Symbol | Stock locate | Book updates verified | Distinct prices | Peak live orders |
| --- | ---: | ---: | ---: | ---: |
| AAPL | 14 | 1,299,187 | 5,597 | 32,854 |
| IWM | 4,323 | 1,727,273 | 1,241 | 788 |

#### All-symbol ITCH replay

`--all-symbols` reconstructed **8,849 books** from the July 30, 2019 Nasdaq archive in one read of **282,229,684 records**. Of those books, **8,841** received order updates. The independent streaming reference matched the record sequence, live order count, and best bid and ask prices, quantities, and order counts after all **276,789,789 book updates**. It also checked the final symbol directory and book snapshots. Every book ended empty. [Benchmark and verifier logs](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/49070737386)

Each mode ran three times in alternating order on the same GitHub-hosted Intel Xeon 6975P-C VM with Ubuntu 24.04.5 and GCC 13.3.0 in Release mode. Timing started with the uncompressed file and included validation and book reconstruction. The historical AAPL + IWM result was **5.41 s** on the AMD runner above. The same two-symbol commit, `8a19f88`, took **5.24 s** on this runner. All-symbol replay took **128.57 s**, about **24.5×** the wall time, while applying about **91×** as many book updates.

| Full session replay | Median elapsed (range) | Median million records/s | Peak RSS across runs |
| --- | ---: | ---: | ---: |
| AAPL and IWM on the same runner | 5.24 s (5.21–5.24) | 53.88 | 8.9 MiB |
| All 8,849 symbols | 128.57 s (123.29–130.11) | 2.20 | 288.9 MiB |

### LOBSTER depth validation

The public June 21, 2012 LOBSTER samples cover AAPL, MSFT and SPY from **09:30 to 10:30 ET**. The verifier seeds the production C++ book from the first L50 snapshot, applies the subsequent L50 messages as aggregate price-level events, and compares every bid and ask price and share count at **L1–L10** before using any depth from that row. When a visible level disappears, an L50 snapshot can supply the single newly exposed rank-50 price. The verifier also aligns every L30 event by exact decimal timestamp, type, order ID, size, price and side in file order and compares the reconstructed L1–L10 against its published snapshot. The opening checkpoint is counted separately. Hidden executions leave displayed depth unchanged. [Public samples](https://php.lobsterdata.com/info/DataSamples.php) · [LOBSTER CSV specification](https://php.lobsterdata.com/info/DataStructure.php)

| Symbol | L50 rows replayed after seed | L30 updates cross-checked | Rank-50 boundary entries | L1–L10 mismatches |
| --- | ---: | ---: | ---: | ---: |
| AAPL | 91,996 | 86,615 | 29,512 | 0 |
| MSFT | 141,506 | 140,306 | 843 | 0 |
| SPY | 1,154,736 | 1,152,692 | 4,594 | 0 |
| **Total** | **1,388,238** | **1,379,613** | **34,949** | **0** |

These results measure book reconstruction from LOBSTER's normalized messages and published depth. [LOBSTER product information](https://data.lobsterdata.com/info/docs/legal/LOBSTER_productInformation.pdf) · [LOBSTER validation run](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/52554997820)

The independent raw-feed check used the checksum-verified **July 30, 2019** Nasdaq ITCH 5.0 archive. A second reader decoded the wire fields independently and maintained its own reference book. It matched the production replay at each displayed order update, including occupied prices, share quantities and order counts at all ten ranks on both sides. The feed contained **282,229,684 records**. [Raw ITCH validation run](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/52554110519)

| Symbol | Raw ITCH depth comparisons | Mismatches | Ending live orders |
| --- | ---: | ---: | ---: |
| AAPL | 1,299,187 | 0 | 0 |
| MSFT | 1,206,900 | 0 | 0 |
| SPY | 2,108,264 | 0 | 0 |
| **Total** | **4,614,351** | **0** | **0** |

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON
cmake --build build --parallel --target verify_lobster_depth verify_itch_session
python3 scripts/verify_lobster_samples.py --verifier build/verify_lobster_depth
./build/verify_itch_session build/session.itch AAPL MSFT SPY --depth-10
```

The sample script verifies SHA-256 pins for the six ZIP files and extracts one symbol's CSVs at a time. The downloads and temporary CSVs stay under the selected cache directory. The regular test suite also verifies that an altered L10 quantity fails the comparison.

#### June 2012 raw ITCH 4.1 comparison

`hft_itch41_replay` reads Nasdaq BinaryFILE records and combines the 4.1 seconds messages with each record's nanosecond offset. It reconstructs AAPL, MSFT and SPY from the start of the session in one pass, routing updates and replacements by live order reference. The comparison script streams the raw archive (including gzip input) and uses the checksum-verified public L50 message and book files as the reference. [ITCH 4.1 wire specification](https://classic.nasdaqtrader.com/content/technicalSupport/specifications/dataproducts/nqtv-itch-v4_1.pdf) · [Nasdaq BinaryFILE framing](https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/binaryfile.pdf)

The comparator requires a match for every published event in the three sample windows. It aligns timestamps to the nearest nanosecond and matches event type, order reference, size, Price(4) and side in feed order. Replaces appear as a delete and add, with each intermediate book checked. Hidden trades preserve displayed depth. Execute-with-price events reduce the resting limit price level. Each aligned row must match all ten bid and ask price and share pairs. Between the first and last matched row for each symbol, an unpaired raw change to L1–L10 fails the run. This comparison supports sample event types 1–5. Auction summaries and trading status records are decoded as metadata.

**Same-day raw verification is pending.** Nasdaq's historical SFTP guide identifies the file as `S062112-v41.txt.gz` in the authenticated 4.1 archive. The public sample archive did not contain it. The reader and comparison passed a synthetic three-symbol fixture. The public L50 references are ready for the raw comparison and contain **91,997 AAPL**, **141,507 MSFT**, and **1,154,737 SPY** rows, including the first row for each symbol. [Nasdaq historical ITCH SFTP guide](https://nasdaqtrader.com/content/technicalSupport/specifications/dataproducts/ITCHFTP.pdf) · [Nasdaq public archive](https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/)

```sh
cmake --build build --parallel --target hft_itch41_replay
python3 scripts/verify_lobster_itch41.py /path/to/S062112-v41.txt.gz
```

### Queue-aware historical simulator

`simulate-itch` scans one Nasdaq BinaryFILE session, reconstructs the selected symbol's displayed book, and simulates one bid and one ask joining the delayed best prices. The strategy starts during regular market hours when the symbol is trading. Each eligible observation queues a quote update after the configured order-entry delay. Quote refreshes occur on incoming observations at least `--quote-interval-ns` apart. An unchanged resting price retains priority. Price changes cancel and repost at exchange arrival. The simulator clears outstanding quotes and pending actions at a halt or the end of regular market hours.

```sh
./build/hft simulate-itch build/session.itch --symbol AAPL \
  --feed-latency-ns 10000 --order-latency-ns 10000 --quote-interval-ns 10000000 \
  --quote-size 100 --inventory-limit 500 --maker-rebate-bps 0.2 --taker-fee-bps 0.3 \
  --crossing reject --fills-csv > aapl-fills.csv
```

Pass `-` for stdin. With `--fills-csv`, fill rows go to stdout and the run summary goes to stderr. The CSV includes source-record ordinal, source observation time, order arrival and fill times, the last public record seen at order arrival, price in ITCH Price(4) units, shares, liquidity side, signed fees, and inventory. The default fee rates are illustrative basis-point inputs. The summary marks ending inventory at the last valid two-sided midpoint during active trading. Net marked PnL adds earned rebates and subtracts paid fees from the gross mark. It includes any open inventory at the mark.

- **FIFO fills.** The simulated order sits behind every displayed order resting at its price on arrival. Public order IDs track which cancellations, deletions, replacements and executions deplete the volume ahead. A replacement joins at its new arrival priority. After the queue ahead clears, maker fills require a subsequent execution against an order behind the simulated quote. An execution with a price field qualifies for a fill only when it is printable and the execution price matches the quote. Each simulated fill is capped by both the public execution size and the remaining quote size.
- **Timing.** Historical records take priority over scheduled events at the same timestamp, followed by exchange arrivals and then delayed feed observations. The feed delivers the final snapshot for each timestamp. A backwards timestamp is clamped to the last observed time so archive order is preserved and the count is reported.
- **Crossing and accounting.** `--crossing reject` models post-only behavior. `--crossing take` models an IOC against the best opposite price when a stale quote crosses on arrival. IOC size is limited to displayed shares at that price, with prior simulated taker shares debited until that historical level empties. Both modes keep inventory within the configured limit.
- **Model scope.** Fills are counterfactual and leave the historical book intact. The model uses displayed liquidity and exchange record order. It excludes hidden liquidity, market impact, and order-response latency. Recorded executions that never reach an order behind the quote yield no maker fill. Treat PnL as a simulation outcome for the specified assumptions.

#### AAPL full-session simulation

Each run scanned all **282,229,684 records** in the checksum-verified July 30, 2019 Nasdaq archive and simulated AAPL during regular market hours. The independent public-book verifier matched **1,299,187 AAPL book updates**, and the public book ended empty. A separate audit traced **31,072 maker fills** and **1,548 taker fills** across the five scenarios to the original records. It checked whether older displayed orders were still resting at each maker fill, verified the maker execution prices and quantities, and checked taker prices against displayed best prices. It also recomputed fees and verified the simulated latency and inventory limits. Repeating the 10 μs case produced byte-identical fill CSVs. [Validation workflow and logs](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/52503281591)

The strategy used 100-share quotes, a 500-share absolute inventory cap, and a 10 ms minimum quote refresh interval. Each latency below applies separately to feed delivery and order entry. The fee assumptions were a 0.2 bps maker rebate and a 0.3 bps taker fee. All PnL figures are in USD and include ending inventory valued at the last regular-hours midpoint of **$208.87**.

| Latency per leg | Crossing policy | Maker fills / shares | Taker fills / shares | Ending shares | Gross marked PnL | Maker rebates | Taker fees | Net marked PnL |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 μs | Post-only | 6,825 / 392,931 | 0 / 0 | −477 | −926.51 | 1,639.57 | 0.00 | 713.06 |
| 100 μs | Post-only | 6,366 / 371,340 | 0 / 0 | −298 | −1,115.14 | 1,549.48 | 0.00 | 434.34 |
| 1 ms | Post-only | 6,134 / 358,230 | 0 / 0 | −466 | −960.71 | 1,494.76 | 0.00 | 534.05 |
| 5 ms | Post-only | 5,839 / 341,972 | 0 / 0 | −500 | −708.31 | 1,426.94 | 0.00 | 718.63 |
| 5 ms | Best-level IOC on cross | 5,908 / 348,343 | 1,548 / 141,241 | −366 | −1,910.73 | 1,453.40 | 883.95 | −1,341.27 |

Post-only fill volume fell **13.0%** between 10 μs and 5 ms and crossing rejections rose from **0** to **1,511**. Net marked PnL varied across the sweep. Every scenario had negative gross marked PnL before fees and rebates. The positive post-only results depended on the assumed rebate.

The five scenarios and repeated baseline took **3.68–3.73 s** each on a GitHub Actions AMD EPYC 9V45 runner with GCC 13.3 in Release mode, peaking at **10.8 MiB RSS**. That is **75.65–76.74 million archive records/s** for a full-file scan with one symbol simulated. Timing used the uncompressed file, after a separate verification pass, with fill CSV output enabled. Download, decompression, and audit ran outside the timed passes. [Audit implementation and commands](https://github.com/ruxhme/ultra-low-latency-order-book/tree/a1e53d58549bb515063bc82b8c030af6ec835553)

### Microstructure research pipeline

Export regular-hours, two-sided BBO snapshots from the same BinaryFILE replay used by the simulator. The export retains archive record IDs, effective exchange timestamps, exact Price(4) prices, and displayed share quantities. A halt or an invalid BBO breaks the continuous segment. The signal pipeline uses Polars for CSV input and output and NumPy for fitting and evaluation.

```sh
python3 -m venv build/research-venv
build/research-venv/bin/python -m pip install -r research/requirements.txt
build/research-venv/bin/python -m unittest discover -s research
./build/hft export-itch-bbo build/session.itch --symbol AAPL > build/aapl-bbo.csv
OPENBLAS_NUM_THREADS=1 build/research-venv/bin/python research/microstructure.py \
  build/aapl-bbo.csv --output build/aapl-research --train-fraction 0.6 --tick-price4 100
for fair in mid signal; do
  ./build/hft simulate-itch build/session.itch --symbol AAPL \
    --signals build/aapl-research/signals.csv --fair-value "$fair" \
    --gamma 0.001 --kappa 120 --risk-horizon-s 5 --tick-price4 100 \
    --feed-latency-ns 10000 --order-latency-ns 10000 --quote-interval-ns 10000000 \
    --quote-size 100 --inventory-limit 500 --crossing reject \
    --maker-rebate-bps 0.2 --taker-fee-bps 0.3 --fills-csv > "build/aapl-research/${fair}-fills.csv"
done
```

The first 60% of elapsed snapshot time fits the models. Evaluation and simulated orders start in the remaining window. Training labels must end before the split, and transitions and price-change labels stay within continuous segments. The pipeline writes `ofi_buckets.csv`, `report.json`, and record-aligned `signals.csv`. The report includes bucket fits, held-out errors, state coverage, and model offsets.

- **Order flow imbalance.** The event contribution uses price and size changes on both sides of the BBO. The report fits the same-window midpoint change against signed OFI over 100 ms, 1 s, and 10 s buckets. A separate causal regression uses trailing 100 ms OFI to forecast the following 100 ms midpoint change. Both regressions fit on the training window, and the report scores them separately. [Cont, Kukanov and Stoikov](https://arxiv.org/abs/1011.6402)
- **Markov micro-price.** Changed BBOs map into nine imbalance states and four spread buckets. The fit mirrors observations around balanced depth, estimates no-jump and post-jump transitions and solves for the expected first jump. It propagates that correction through the post-jump matrix for two- and five-jump predictions. States without a path to an observed jump fall back to the midpoint. Held-out RMSE compares the Markov estimate, midpoint, and size-weighted midpoint against the same future mid-price jumps. [Stoikov](https://doi.org/10.1080/14697688.2018.1489139)
- **Avellaneda–Stoikov quotes.** Both strategies apply the inventory reservation price `r = fair − inventory × γ × variance_rate × horizon` and half-spread `γ × variance_rate × horizon / 2 + log1p(γ/κ) / γ`. The midpoint baseline uses the observed mid. The signal strategy uses the one-jump Markov estimate plus the causal OFI adjustment, limits the OFI adjustment to one tick and clips the combined fair value to the visible spread. The variance rate comes from training-only one-second midpoint changes in USD. The experiment uses fixed risk aversion, liquidity decay and risk horizon. Quotes round outward to the selected tick and rest at or outside the delayed best prices. The existing simulator applies feed and order-entry delays, FIFO priority and fees. [Avellaneda and Stoikov](https://math.nyu.edu/~avellane/HighFrequencyTrading.pdf)

#### Full-session AAPL and IWM research results

The checksum-verified July 30, 2019 Nasdaq session contained **282,229,684 records**. The pipeline exported **1,206,473 AAPL** and **1,625,766 IWM** regular-hours snapshots. The final 40% of elapsed snapshot time began at about **13:24 ET**. All 36 Markov states had a training path to an observed mid-price jump for both symbols. [Validation workflow and logs](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/52506248437)

Lower RMSE is better. Errors are in one-cent ticks. Forecasts at each horizon share the same evaluation rows.

| Symbol | Future mid-price jumps | Held-out rows | Midpoint RMSE | Weighted midpoint RMSE | Markov RMSE |
| --- | ---: | ---: | ---: | ---: | ---: |
| AAPL | 1 | 187,278 | 0.5249 | 0.6105 | 0.5094 |
| AAPL | 2 | 187,277 | 0.8011 | 0.8299 | 0.7797 |
| AAPL | 5 | 187,270 | 1.3034 | 1.3210 | 1.2888 |
| IWM | 1 | 328,521 | 0.5000 | 0.4615 | 0.4542 |
| IWM | 2 | 328,513 | 0.7826 | 0.7308 | 0.7347 |
| IWM | 5 | 328,319 | 1.0340 | 0.9933 | 0.9974 |

The Markov estimate lowered next-jump RMSE by **3.0% for AAPL** and **9.2% for IWM** relative to the midpoint. The weighted midpoint had the lowest IWM error at two and five jumps.

| Symbol | Same-window OFI test R² at 100 ms | At 1 s | At 10 s | Next-100 ms midpoint RMSE | Next-100 ms OFI RMSE |
| --- | ---: | ---: | ---: | ---: | ---: |
| AAPL | 0.1915 | 0.0773 | 0.0703 | 0.73255 | 0.73288 |
| IWM | 0.0913 | 0.0533 | −0.4051 | 0.38265 | 0.38230 |

The 100 ms OFI regression tracked contemporaneous price changes more closely than a constant in both symbols. Using trailing OFI to predict the next 100 ms produced nearly the same RMSE as carrying forward the midpoint. The negative IWM 10 s R² indicates that its fitted same-window regression underperformed the held-out mean benchmark at that horizon.

The two quote policies used the same post-only FIFO execution, 10 μs delay per leg, 10 ms refresh interval, 100-share quote size, 500-share inventory cap, and 0.2 bps maker rebate. Marked PnL is in USD and includes ending inventory at the last regular-hours midpoint.

| Symbol | Avellaneda–Stoikov fair value | Maker fills / shares | Ending shares | Gross marked PnL | Rebates | Net marked PnL |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| AAPL | Midpoint | 649 / 43,137 | 29 | −406.00 | 180.48 | −225.52 |
| AAPL | Markov + OFI | 503 / 33,532 | −96 | −189.62 | 140.30 | −49.32 |
| IWM | Midpoint | 31 / 2,960 | −200 | −21.60 | 9.32 | −12.28 |
| IWM | Markov + OFI | 29 / 2,760 | 0 | 17.00 | 8.69 | 25.69 |

The audit checked **1,212 fills** for held-out timing, latency, fees and inventory. Repeating the signal-policy run produced byte-identical fill logs for both symbols. On a GitHub Actions AMD EPYC 7763 runner, each full-file quote replay took **5.89–6.04 s** with CSV fill output enabled. These are within-session results from one trading day using fixed A–S parameters. [Reproduction workflow](https://github.com/ruxhme/ultra-low-latency-order-book/tree/24cc6615807d7f7417e71cd35d31de2e19be377c)

### Purged and embargoed statistical audit

The audit fits the same OFI, Markov and variance models on expanding chronological history. The first two eligible dates are training warm-up. Each later date supplies two test windows, **10:30–13:30** and **13:31–16:00 ET**, with exclusive end times. Past test data can enter a later fit once its labels are known. Every fit uses only information intervals ending strictly before its test window. Intervals touching the test boundary are purged. Intervals overlapping a 60-second embargo after any earlier test window are excluded from later fits. The report counts both exclusions separately for OFI labels, Markov transitions and one-second variance observations. [López de Prado, Chapter 7](https://www.wiley.com/en-us/shop/general-finance-investments/advances-in-financial-machine-learning-p-9781119482109)

The fixed grid crosses midpoint and Markov + OFI fair values with risk aversion **0.001 or 0.003** and liquidity decay **120 or 180**. All eight configurations use the same 100-share quote size, 500-share inventory cap, 5 s risk horizon, 10 ms minimum refresh, 10 μs feed and order-entry delays per leg, and 0.2 bps maker rebate. Each test window starts flat and ends marked at its last valid midpoint. A separate FIFO ledger reconciles realized PnL, unrealized PnL and signed fees to simulator net PnL. Test windows end at a mark with no modeled liquidation trade or liquidation cost.

Sharpe uses one observation per held-out session, computed by summing its two separately marked window PnLs and dividing by a fixed **$250,000** reporting capital. The audit reports unannualized Sharpe, the probability of exceeding zero under the Probabilistic Sharpe calculation, and Deflated Sharpe against the expected best null Sharpe over the full grid. It uses the sample variance of the candidate Sharpes, each candidate’s skewness and non-excess kurtosis, and all eight attempts as the independent-trial count for a conservative sensitivity to correlation in the grid. The report also shows the observed average pairwise return correlation. The highest held-out Sharpe identifies the reported winner after the grid run. The correction covers this grid, and the small, nonconsecutive session sample limits statistical inference. [Bailey and López de Prado](https://www.davidhbailey.com/dhbpapers/deflated-sharpe.pdf)

For a buy fill, gross markout is the as-of midpoint at **100 ms** or **1 s** after the fill minus the execution price. Sell fills reverse the sign. Net markout subtracts the signed execution fee per share. The audit also reports signed midpoint movement from the fill-time midpoint. It weights all markouts by eligible shares and drops horizons outside the same valid BBO segment or test window. Markouts are diagnostics distinct from the reconciled fold PnL.

```sh
python3 research/prepare_audit_sessions.py \
  --engine build/hft --output build/audit-sessions --symbol AAPL
OPENBLAS_NUM_THREADS=1 build/research-venv/bin/python research/statistical_audit.py \
  --engine build/hft --sessions build/audit-sessions --output build/strategy-audit --symbol AAPL
```

The preparation step checks the published compressed sizes and pinned SHA-256 hashes, verifies gzip integrity and validates the full ITCH stream. It retains each selected symbol locally with system events, trading actions, and displayed order updates. Archive record IDs in the audit refer to these compact files. The seven downloads total about 31 GB. Downloads are transient and may need roughly 12 GB of free space with the default concurrency. The audit writes `trials.json`, `folds.csv`, `daily_pnl.csv`, and `report.json` plus local fill logs. [Nasdaq sample archive](https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/)

#### Seven-session AAPL audit results

The audit scanned **2,369,197,548 Nasdaq ITCH records** across seven full sessions. January 30 and March 27, 2019 provided the warm-up. July 30, August 30, October 30 and December 30, 2019 and January 30, 2020 supplied **10 held-out windows across 5 sessions**. The ten fits purged **314 OFI labels, 10 Markov transitions and 20 variance samples** and excluded another **54,383, 19,993 and 1,540**, respectively, under the embargo. These counts sum the exclusions across fits. The audit reconciled **122,117 simulated fills** across the eight configurations. [Validation workflow](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/52508148410) · [Per-fold results and daily PnL](https://github.com/ruxhme/ultra-low-latency-order-book/actions/runs/52508148410/artifacts/18140986505)

| Fair value | γ | κ | Net marked PnL | Sharpe per session | Deflated Sharpe |
| --- | ---: | ---: | ---: | ---: | ---: |
| Midpoint | 0.003 | 120 | −$1,286.53 | −0.2805 | 11.24% |
| Midpoint | 0.001 | 120 | −$1,469.86 | −0.3068 | 10.11% |
| Markov + OFI | 0.001 | 120 | −$1,343.73 | −0.3502 | 9.64% |
| Midpoint | 0.001 | 180 | −$1,827.28 | −0.4045 | 5.43% |
| Markov + OFI | 0.003 | 120 | −$1,733.85 | −0.5143 | 5.14% |
| Markov + OFI | 0.001 | 180 | −$2,164.46 | −0.6545 | 1.76% |
| Midpoint | 0.003 | 180 | −$2,723.75 | −0.6812 | 0.03% |
| Markov + OFI | 0.003 | 180 | −$2,409.25 | −0.7475 | 0.07% |

All eight configurations lost money. The highest-Sharpe configuration had a zero-benchmark Probabilistic Sharpe of **26.71%** and a multiple-testing benchmark Sharpe of **0.2672** per session. Average pairwise return correlation was **0.937**. Its PnL reconciled to **−$5,596.45** realized, **+$13.82** in ending inventory marks, and **+$4,296.10** in maker rebates. The five nonconsecutive held-out session returns make the Sharpe estimates exploratory.

| Highest-Sharpe configuration | Eligible fills | Eligible shares | Gross markout | Net markout | Signed midpoint move |
| --- | ---: | ---: | ---: | ---: | ---: |
| 100 ms | 13,741 | 798,813 | −0.3135¢ | +0.2241¢ | −1.0864¢ |
| 1 s | 13,699 | 796,411 | −0.4311¢ | +0.1067¢ | −1.2038¢ |

Markout and midpoint move are in cents per share. Both gross markouts were negative, with rebates accounting for the positive net markouts. The strategy still lost money over the full test windows.

### Live Coinbase market data

`live` connects to Coinbase Advanced Trade's public market-data WebSocket without API credentials or order-entry permissions. It prints the initial book and trade snapshots, then periodic top-of-book, L2 update rate, trade rate, and local decode/apply-latency telemetry. The initial BTC-USD Level 2 snapshot can be several megabytes, so the client allows bounded 16 MiB WebSocket messages. It reconnects with exponential backoff and never treats an old book as current after a disconnect. This is an internet-facing JSON market-data feed, not a colocated direct feed or a low-latency benchmark path. The live adapter has only been verified for one product per process.

### Recorded public-feed session

`./build/hft live BTC-USD 30` completed against the public feed on the same Apple M2/macOS host. One connection stayed synchronized with no reconnects. The initial snapshot contained 7,982 bid and 26,877 ask levels and took 21.5 ms to parse and apply. Over the session the client received 158 L2 update messages and applied 8,352 level update entries, plus a 100-trade snapshot and 471 live trades. Per-window L2 decode/apply latency was approximately 42.4–46.6 μs p50 and 322.6 μs p99; the trade decoder p99 was 51.5 μs. These timings include JSON parsing and local data-structure work on this host, not exchange or network latency.

## Design boundaries

- `Command` is an in-process fixed-size matching-engine API record. The separate OUCH NTF client is limited to a single guarded IOC enter and has no live-production mode or persistent order-state manager.
- GLIMPSE restore and the cutoff handoff are library-level components. The CLI does not download or authenticate to Nasdaq GLIMPSE; production bootstrap still needs the venue's SoupBinTCP endpoint, session and entitlement.
- Feed redundancy is packet-level sequence arbitration over two configured multicast lanes. It does not implement switch, NIC, network-route, or kernel bypass failover.
- The listener supports a configurable single-instrument mirror, not a multi-symbol book.
- The Coinbase Advanced Trade adapter is public market-by-price data over TLS/WebSocket. It is intentionally separate from the UDP/ITCH market-by-order path and does not submit orders.
- The local matching engine uses integer ticks and supports limit orders, GTC/IOC, partial fills, cancel, and cancel-replace. It is an educational single-instrument engine, not a venue simulator or production trading system.
- `std::chrono`/`RDTSCP` readings include measurement overhead. Treat the included benchmark as a repeatable starting point, not a proof of exchange-grade latency or throughput.

## Project layout

```text
include/hft/              Core records, book, ring, metrics, feed/network interfaces
src/order_book.cpp        Matching and order lifecycle
src/feed/                 MoldUDP64, ITCH/BinaryFILE replay, GLIMPSE/SoupBinTCP, SBE header, pipeline
src/sim/                  Historical quote simulation, FIFO fills, latency and fees
src/research/             BBO export and Avellaneda–Stoikov quote policy
research/                 OFI and Markov calibration, evaluation and signal export
src/order_entry/ouch5.cpp Nasdaq OUCH 5.0 request and host response codec
src/feed/coinbase_l2.cpp  Coinbase L2 JSON parser and sequence-checked book
src/net/                  POSIX multicast receiver and Beast TLS/WebSocket client
src/net/nasdaq_ntf_client.cpp SoupBinTCP NTF login, heartbeat, report, and one-shot IOC client
src/ntf_main.cpp          NTF-only command-line interface; never accepts production credentials by name
src/main.cpp              Demo, direct/threaded benchmarks, live WebSocket, and multicast CLI
```

## License

This repository's original code is licensed under the [MIT License](LICENSE). Third-party dependencies and their notices remain under their respective licenses.
