#include "hft/feed/itch.hpp"
#include "hft/feed/coinbase_l2.hpp"
#include "hft/feed/binary_file.hpp"
#include "hft/feed/itch_replay.hpp"
#include "hft/feed/glimpse_snapshot.hpp"
#include "hft/feed/moldudp64.hpp"
#include "hft/feed/pipeline.hpp"
#include "hft/feed/sbe_header.hpp"
#include "hft/feed/soupbintcp.hpp"
#include "hft/metrics/clock.hpp"
#include "hft/metrics/histogram.hpp"
#include "hft/net/nasdaq_ntf_client.hpp"
#include "hft/order_book.hpp"
#include "hft/order_entry/ouch5.hpp"
#include "hft/price_bitmap.hpp"
#include "hft/research/avellaneda_stoikov.hpp"
#include "hft/research/itch_bbo.hpp"
#include "hft/sim/itch_simulator.hpp"
#include "hft/spsc_ring.hpp"
#include "hft/types.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <map>
#include <new>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <unordered_map>
#include <vector>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

namespace allocation_probe {
std::atomic<bool> enabled{false};
std::atomic<std::uint64_t> allocation_count{0};

void record() noexcept {
    if (enabled.load(std::memory_order_relaxed))
        allocation_count.fetch_add(1, std::memory_order_relaxed);
}
} // namespace allocation_probe

void* operator new(std::size_t size) {
    if (void* memory = std::malloc(size == 0 ? 1 : size)) {
        allocation_probe::record();
        return memory;
    }
    throw std::bad_alloc{};
}

void* operator new[](std::size_t size) { return ::operator new(size); }

void* operator new(std::size_t size, std::align_val_t alignment) {
    void* memory = nullptr;
    const auto align = std::max(static_cast<std::size_t>(alignment), sizeof(void*));
    if (::posix_memalign(&memory, align, size == 0 ? align : size) != 0)
        throw std::bad_alloc{};
    allocation_probe::record();
    return memory;
}

void* operator new[](std::size_t size, std::align_val_t alignment) {
    return ::operator new(size, alignment);
}

void operator delete(void* memory) noexcept { std::free(memory); }
void operator delete(void* memory, std::size_t) noexcept { std::free(memory); }
void operator delete[](void* memory) noexcept { std::free(memory); }
void operator delete[](void* memory, std::size_t) noexcept { std::free(memory); }
void operator delete(void* memory, std::align_val_t) noexcept { std::free(memory); }
void operator delete(void* memory, std::size_t, std::align_val_t) noexcept { std::free(memory); }
void operator delete[](void* memory, std::align_val_t) noexcept { std::free(memory); }
void operator delete[](void* memory, std::size_t, std::align_val_t) noexcept { std::free(memory); }

namespace {

int failures = 0;
int assertions = 0;

void check(bool condition, const char* expression, const char* file, int line) {
    ++assertions;
    if (condition) return;
    ++failures;
    std::cerr << file << ':' << line << ": check failed: " << expression << '\n';
}

#define CHECK(expression) check(static_cast<bool>(expression), #expression, __FILE__, __LINE__)

void put_be(std::span<std::byte> bytes, std::size_t offset, std::size_t width,
            std::uint64_t value) {
    for (std::size_t i = 0; i < width; ++i)
        bytes[offset + i] = static_cast<std::byte>((value >> (8U * (width - i - 1U))) & 0xffU);
}

void append_binary_file_record(std::string& output, std::span<const std::byte> message) {
    const auto length = static_cast<std::uint16_t>(message.size());
    output.push_back(static_cast<char>((length >> 8U) & 0xffU));
    output.push_back(static_cast<char>(length & 0xffU));
    for (const auto byte : message)
        output.push_back(static_cast<char>(std::to_integer<unsigned char>(byte)));
}

std::vector<std::byte> make_add(std::uint64_t id, std::uint16_t locate,
                                char side, std::uint32_t quantity,
                                std::uint32_t price, char type = 'A') {
    const auto length = type == 'F' ? 40U : 36U;
    std::vector<std::byte> message(length);
    message[0] = static_cast<std::byte>(type);
    put_be(message, 1, 2, locate);
    put_be(message, 5, 6, 0x010203040506ULL);
    put_be(message, 11, 8, id);
    message[19] = static_cast<std::byte>(side);
    put_be(message, 20, 4, quantity);
    for (std::size_t i = 0; i < 8; ++i) message[24 + i] = static_cast<std::byte>('A' + i);
    put_be(message, 32, 4, price);
    if (type == 'F') {
        message[36] = static_cast<std::byte>('M');
        message[37] = static_cast<std::byte>('P');
        message[38] = static_cast<std::byte>('I');
        message[39] = static_cast<std::byte>('D');
    }
    return message;
}

std::vector<std::byte> make_execution(char type, std::uint16_t locate,
                                      std::uint64_t id, std::uint32_t quantity,
                                      std::uint64_t match, std::uint32_t price = 0,
                                      char printable = 'Y') {
    const auto length = type == 'C' ? 36U : 31U;
    std::vector<std::byte> message(length);
    message[0] = static_cast<std::byte>(type);
    put_be(message, 1, 2, locate);
    put_be(message, 5, 6, 123456789ULL);
    put_be(message, 11, 8, id);
    put_be(message, 19, 4, quantity);
    put_be(message, 23, 8, match);
    if (type == 'C') {
        message[31] = static_cast<std::byte>(printable);
        put_be(message, 32, 4, price);
    }
    return message;
}

std::vector<std::byte> make_cancel(std::uint16_t locate, std::uint64_t id,
                                   std::uint32_t quantity) {
    std::vector<std::byte> message(23);
    message[0] = static_cast<std::byte>('X');
    put_be(message, 1, 2, locate);
    put_be(message, 5, 6, 9);
    put_be(message, 11, 8, id);
    put_be(message, 19, 4, quantity);
    return message;
}

std::vector<std::byte> make_delete(std::uint16_t locate, std::uint64_t id) {
    std::vector<std::byte> message(19);
    message[0] = static_cast<std::byte>('D');
    put_be(message, 1, 2, locate);
    put_be(message, 5, 6, 9);
    put_be(message, 11, 8, id);
    return message;
}

std::vector<std::byte> make_replace(std::uint16_t locate, std::uint64_t old_id,
                                    std::uint64_t new_id, std::uint32_t quantity,
                                    std::uint32_t price) {
    std::vector<std::byte> message(35);
    message[0] = static_cast<std::byte>('U');
    put_be(message, 1, 2, locate);
    put_be(message, 5, 6, 9);
    put_be(message, 11, 8, old_id);
    put_be(message, 19, 8, new_id);
    put_be(message, 27, 4, quantity);
    put_be(message, 31, 4, price);
    return message;
}

std::vector<std::byte> make_itch_message(char type, std::size_t length) {
    std::vector<std::byte> message(length);
    message[0] = static_cast<std::byte>(type);
    for (std::size_t i = 11; i < message.size(); ++i)
        message[i] = static_cast<std::byte>(i & 0xffU);
    return message;
}

std::vector<std::byte> make_packet(std::uint64_t sequence,
                                   const std::vector<std::vector<std::byte>>& messages,
                                   std::string_view session = "TEST000001") {
    std::size_t size = 20;
    for (const auto& message : messages) size += 2U + message.size();
    std::vector<std::byte> packet(size);
    for (std::size_t i = 0; i < 10; ++i)
        packet[i] = static_cast<std::byte>(i < session.size() ? session[i] : ' ');
    put_be(packet, 10, 8, sequence);
    put_be(packet, 18, 2, messages.size());
    std::size_t offset = 20;
    for (const auto& message : messages) {
        put_be(packet, offset, 2, message.size());
        offset += 2;
        for (const auto value : message) packet[offset++] = value;
    }
    return packet;
}

hft::Command add_command(std::uint64_t id, hft::Side side, std::uint64_t price,
                         std::uint64_t quantity, std::uint32_t instrument = 0) {
    hft::Command command{};
    command.kind = hft::CommandKind::Add;
    command.order_id = id;
    command.side = side;
    command.price_ticks = price;
    command.quantity = quantity;
    command.instrument_id = instrument;
    return command;
}

struct ExecutionLog {
    std::array<hft::Execution, 32> events{};
    std::size_t count{};
};

void collect_execution(void* context, const hft::Execution& event) noexcept {
    auto& log = *static_cast<ExecutionLog*>(context);
    if (log.count < log.events.size()) log.events[log.count++] = event;
}

struct EventLog {
    std::array<hft::MarketEvent, 32> events{};
    std::size_t count{};
    bool accept{true};
};

bool collect_market_events(void* context,
                           std::span<const hft::MarketEvent> events) noexcept {
    auto& log = *static_cast<EventLog*>(context);
    if (!log.accept || events.size() > log.events.size() - log.count) return false;
    std::copy(events.begin(), events.end(), log.events.begin() +
              static_cast<std::ptrdiff_t>(log.count));
    log.count += events.size();
    return true;
}

struct BinaryFileLog {
    std::array<std::size_t, 8> lengths{};
    std::array<std::uint8_t, 8> message_types{};
    std::size_t count{};
    bool accept{true};
};

bool collect_binary_file_message(void* context,
                                 std::span<const std::byte> message) noexcept {
    auto& log = *static_cast<BinaryFileLog*>(context);
    if (!log.accept || message.empty() || log.count >= log.lengths.size()) return false;
    log.lengths[log.count] = message.size();
    log.message_types[log.count] = std::to_integer<std::uint8_t>(message[0]);
    ++log.count;
    return true;
}

void check_nasdaq_binary_file_reader(decltype(&hft::feed::read_binary_file) reader) {
    std::string complete;
    const auto add = make_add(100, 17, 'B', 5, 101'000);
    const auto remove = make_delete(17, 100);
    append_binary_file_record(complete, add);
    append_binary_file_record(complete, remove);
    complete.push_back('\0');
    complete.push_back('\0');

    std::istringstream input(complete, std::ios::in | std::ios::binary);
    BinaryFileLog log{};
    auto result = reader(input, collect_binary_file_message, &log);
    CHECK(result.status == hft::feed::BinaryFileStatus::EndOfSession);
    CHECK(result.messages == 2);
    CHECK(result.bytes_read == complete.size());
    CHECK(log.count == 2);
    CHECK(log.lengths[0] == add.size() && log.message_types[0] == 'A');
    CHECK(log.lengths[1] == remove.size() && log.message_types[1] == 'D');

    std::string missing_end;
    append_binary_file_record(missing_end, add);
    std::istringstream incomplete(missing_end, std::ios::in | std::ios::binary);
    log = {};
    result = reader(incomplete, collect_binary_file_message, &log);
    CHECK(result.status == hft::feed::BinaryFileStatus::MissingEndOfSession);
    CHECK(result.messages == 1 && log.count == 1);

    std::istringstream partial_length(std::string("\x00", 1),
                                      std::ios::in | std::ios::binary);
    result = reader(partial_length, collect_binary_file_message, &log);
    CHECK(result.status == hft::feed::BinaryFileStatus::TruncatedLength);
    CHECK(result.bytes_read == 1);

    std::istringstream partial_payload(std::string("\x00\x03x", 3),
                                       std::ios::in | std::ios::binary);
    result = reader(partial_payload, collect_binary_file_message, &log);
    CHECK(result.status == hft::feed::BinaryFileStatus::TruncatedPayload);
    CHECK(result.bytes_read == 3);

    std::istringstream trailing_data(std::string("\x00\x00x", 3),
                                     std::ios::in | std::ios::binary);
    result = reader(trailing_data, collect_binary_file_message, &log);
    CHECK(result.status == hft::feed::BinaryFileStatus::TrailingData);

    std::istringstream rejected_input(complete, std::ios::in | std::ios::binary);
    log = {};
    log.accept = false;
    result = reader(rejected_input, collect_binary_file_message, &log);
    CHECK(result.status == hft::feed::BinaryFileStatus::HandlerStopped);
    CHECK(result.messages == 1 && log.count == 0);
    CHECK(result.bytes_read == add.size() + 2);
    CHECK(reader(rejected_input, nullptr, nullptr).status ==
          hft::feed::BinaryFileStatus::InvalidHandler);
}

void test_nasdaq_binary_file_reader() {
    check_nasdaq_binary_file_reader(hft::feed::read_binary_file);
    check_nasdaq_binary_file_reader(hft::feed::read_binary_file_buffered);

    // Place one byte of the next length prefix at the end of the first block.
    std::string capture;
    const std::vector<std::byte> large(65'535, std::byte{'Z'});
    for (int record = 0; record < 3; ++record)
        append_binary_file_record(capture, std::span(large).first(65'534));
    append_binary_file_record(capture, std::span(large).first(65'533));
    append_binary_file_record(capture, large);
    append_binary_file_record(capture, {});

    BinaryFileLog log{};
    std::istringstream input(capture);
    const auto result = hft::feed::read_binary_file_buffered(input, collect_binary_file_message, &log);
    CHECK(result.status == hft::feed::BinaryFileStatus::EndOfSession);
    CHECK(result.messages == 5 && result.bytes_read == capture.size());
    CHECK(log.count == 5 && log.lengths[3] == 65'533 && log.lengths[4] == large.size());
    CHECK(log.message_types[4] == 'Z');
}

std::vector<std::byte> make_stock_directory(std::uint16_t locate,
                                             std::string_view symbol) {
    std::vector<std::byte> message(39U, std::byte{' '});
    message[0] = std::byte{'R'};
    put_be(message, 1, 2, locate);
    put_be(message, 5, 6, 0x010203040506ULL);
    const auto length = std::min(symbol.size(), std::size_t{8});
    for (std::size_t index = 0; index < length; ++index)
        message[11U + index] = static_cast<std::byte>(symbol[index]);
    return message;
}

void test_nasdaq_itch_binaryfile_replay() {
    std::string complete;
    const auto directory = make_stock_directory(17, "TEST");
    const auto add = make_add(100, 17, 'B', 5, 101'000);
    const auto remove = make_delete(17, 100);
    append_binary_file_record(complete, directory);
    append_binary_file_record(complete, add);
    append_binary_file_record(complete, remove);
    complete.push_back('\0');
    complete.push_back('\0');

    std::istringstream book_input(complete, std::ios::in | std::ios::binary);
    const hft::feed::ItchReplayConfig book_config{"test", 100, 2'000, 32};
    const auto book_result = hft::feed::replay_itch_binary_file(book_input, book_config);
    CHECK(book_result.status == hft::feed::ItchReplayStatus::Complete);
    CHECK(book_result.messages == 3 && book_result.decoded_messages == 3);
    CHECK(book_result.has_book && book_result.stock_locate == 17);
    CHECK(book_result.instrument_events == 2 && book_result.book_events == 2);
    CHECK(book_result.book.live_orders == 0 && !book_result.book.best_bid.present);

    std::istringstream scan_input(complete, std::ios::in | std::ios::binary);
    const auto scan_result = hft::feed::replay_itch_binary_file(scan_input);
    CHECK(scan_result.status == hft::feed::ItchReplayStatus::Complete);
    CHECK(scan_result.messages == 3 && scan_result.decoded_messages == 3);
    CHECK(!scan_result.has_book);

    std::istringstream missing_symbol_input(complete, std::ios::in | std::ios::binary);
    const hft::feed::ItchReplayConfig missing_symbol_config{"MISS", 100, 2'000, 32};
    const auto missing_symbol = hft::feed::replay_itch_binary_file(
        missing_symbol_input, missing_symbol_config);
    CHECK(missing_symbol.status == hft::feed::ItchReplayStatus::SymbolNotFound);

    std::istringstream bad_config_input(complete, std::ios::in | std::ios::binary);
    const hft::feed::ItchReplayConfig bad_config{"TEST", 0, 2'000, 32};
    CHECK(hft::feed::replay_itch_binary_file(bad_config_input, bad_config).status ==
          hft::feed::ItchReplayStatus::InvalidConfiguration);

    // Nasdaq's public archives can omit the BinaryFILE footer.
    std::array<std::byte, 12> system{};
    system[0] = std::byte{'S'};
    system[11] = std::byte{'O'};
    std::string archive;
    append_binary_file_record(archive, system);
    append_binary_file_record(archive, directory);
    append_binary_file_record(archive, add);
    append_binary_file_record(archive, remove);
    const auto before_close = archive.size();
    system[11] = std::byte{'C'};
    append_binary_file_record(archive, system);
    std::istringstream archive_input(archive);
    const auto archive_result = hft::feed::replay_itch_binary_file(archive_input, book_config);
    CHECK(archive_result.status == hft::feed::ItchReplayStatus::Complete);
    CHECK(archive_result.binary_file_status == hft::feed::BinaryFileStatus::MissingEndOfSession);
    CHECK(archive_result.messages == 5 && archive_result.book.live_orders == 0);

    for (const auto& incomplete : {archive.substr(0, before_close),
                                  archive.substr(system.size() + 2),
                                  archive.substr(0, archive.size() - 1)}) {
        std::istringstream incomplete_input(incomplete);
        CHECK(hft::feed::replay_itch_binary_file(incomplete_input).status ==
              hft::feed::ItchReplayStatus::BinaryFileError);
    }
    append_binary_file_record(archive, directory);
    std::istringstream data_after_close(archive);
    CHECK(hft::feed::replay_itch_binary_file(data_after_close).status ==
          hft::feed::ItchReplayStatus::BinaryFileError);
}

void test_nasdaq_itch_compact_prices() {
    using hft::feed::ItchReplayStatus;
    constexpr std::uint32_t highest = 1'999'999'900U;
    std::string capture;
    append_binary_file_record(capture, make_stock_directory(14, "AAPL"));
    append_binary_file_record(capture, make_stock_directory(15, "OTHER"));
    append_binary_file_record(capture, make_add(10, 15, 'B', 1, 333));
    append_binary_file_record(capture, make_add(1, 14, 'B', 20, 1));
    append_binary_file_record(capture, make_add(2, 14, 'S', 30, highest, 'F'));
    append_binary_file_record(capture, make_add(3, 14, 'S', 9, highest));
    append_binary_file_record(capture, make_replace(14, 2, 4, 4, 10'111));
    append_binary_file_record(capture, make_execution('E', 14, 1, 3, 5));
    append_binary_file_record(capture, {});

    std::istringstream input(capture);
    const hft::feed::ItchReplayConfig config{"aapl", 0, 1, 32, true};
    const auto result = hft::feed::replay_itch_binary_file(input, config);
    CHECK(result.status == ItchReplayStatus::Complete);
    CHECK(result.stock_locate == 14 && result.messages == 8 && result.book_events == 5);
    CHECK(result.indexed_prices == 3);
    CHECK(result.lowest_price_units == 1 && result.highest_price_units == highest);
    CHECK(result.book.live_orders == 3);
    CHECK(result.book.best_bid.present && result.book.best_bid.price_ticks == 1 &&
          result.book.best_bid.quantity == 17);
    CHECK(result.book.best_ask.present && result.book.best_ask.price_ticks == 10'111 &&
          result.book.best_ask.quantity == 4);

    struct NonSeekable final : std::stringbuf {
        using std::stringbuf::stringbuf;
        pos_type seekoff(off_type, std::ios_base::seekdir, std::ios_base::openmode) override {
            return pos_type(off_type(-1));
        }
    };
    NonSeekable buffer(capture);
    std::istream non_seekable(&buffer);
    const auto streamed = hft::feed::replay_itch_binary_file(non_seekable, config);
    CHECK(streamed.status == ItchReplayStatus::Complete);
    CHECK(streamed.messages == result.messages && streamed.bytes_read == capture.size());
    CHECK(streamed.indexed_prices == 3 && streamed.book.live_orders == 3);
    CHECK(streamed.book.best_ask.price_ticks == 10'111 && streamed.book.best_bid.price_ticks == 1);

    // A replace at the live-order limit can introduce a new best price.
    std::string at_capacity;
    append_binary_file_record(at_capacity, make_stock_directory(14, "AAPL"));
    append_binary_file_record(at_capacity, make_add(1, 14, 'S', 20, highest));
    append_binary_file_record(at_capacity, make_replace(14, 1, 2, 4, 1));
    append_binary_file_record(at_capacity, {});
    const hft::feed::ItchReplayConfig one_order{"AAPL", 0, 1, 1, true};
    std::istringstream full_book(at_capacity);
    const auto replaced = hft::feed::replay_itch_binary_file(full_book, one_order);
    CHECK(replaced.status == ItchReplayStatus::Complete && replaced.book.live_orders == 1);
    CHECK(replaced.book.best_ask.price_ticks == 1 && replaced.book.best_ask.quantity == 4);

    const auto reject = [](void*, std::uint64_t, std::span<const std::byte>,
                           const hft::BookSnapshot&) noexcept { return false; };
    std::istringstream rejected(capture);
    const auto stopped = hft::feed::replay_itch_binary_file(rejected, config, {nullptr, reject});
    CHECK(stopped.status == ItchReplayStatus::ObserverRejected && stopped.failure_message == 4);

    std::istringstream truncated(capture.substr(0, capture.size() - 3));
    CHECK(hft::feed::replay_itch_binary_file(truncated, config).binary_file_status ==
          hft::feed::BinaryFileStatus::TruncatedPayload);

    // Filtering by stock locate must still validate messages for other symbols.
    capture.resize(capture.size() - 2);
    append_binary_file_record(capture, make_add(11, 15, 'B', 0, 333));
    append_binary_file_record(capture, {});
    std::istringstream malformed_other_symbol(capture);
    const auto malformed = hft::feed::replay_itch_binary_file(malformed_other_symbol, config);
    CHECK(malformed.status == ItchReplayStatus::MalformedMessage && malformed.failure_message == 9);
}

void test_nasdaq_itch_multiple_books() {
    using hft::feed::ItchReplayStatus;
    std::string capture;
    append_binary_file_record(capture, make_stock_directory(16, "IWM"));
    append_binary_file_record(capture, make_stock_directory(14, "AAPL"));
    append_binary_file_record(capture, make_add(42, 14, 'B', 20, 1));
    append_binary_file_record(capture, make_add(42, 16, 'S', 11, 1'530'000));
    append_binary_file_record(capture, make_add(42, 12, 'B', 5, 100));
    append_binary_file_record(capture, make_replace(14, 42, 43, 9, 1'999'999'900U));
    append_binary_file_record(capture, make_execution('E', 16, 42, 4, 1));
    append_binary_file_record(capture, {});

    std::array<hft::feed::ItchReplayConfig, 2> configs{{
        {"AAPL", 0, 1, 1, true}, {"iwm", 0, 1, 1, true}}};
    std::array<hft::feed::ItchReplayBookResult, 2> books{};
    struct Observations {
        std::array<std::size_t, 4> books{};
        std::size_t size{};
    } observations;
    const auto observer = [](void* opaque, std::size_t index, std::uint64_t,
                             std::span<const std::byte>, const hft::BookSnapshot&) noexcept {
        auto& log = *static_cast<Observations*>(opaque);
        if (log.size == log.books.size()) return false;
        log.books[log.size++] = index;
        return true;
    };
    std::istringstream input(capture);
    const auto replay = hft::feed::replay_itch_books(input, configs, books, {&observations, observer});
    CHECK(replay.status == ItchReplayStatus::Complete && replay.messages == 7);
    CHECK(replay.bytes_read == capture.size());
    CHECK(books[0].stock_locate == 14 && books[0].book_events == 2 && books[0].indexed_prices == 2);
    CHECK(books[0].book.best_bid.price_ticks == 1'999'999'900U && books[0].book.best_bid.quantity == 9);
    CHECK(books[1].stock_locate == 16 && books[1].book_events == 2 && books[1].indexed_prices == 1);
    CHECK(books[1].book.best_ask.price_ticks == 1'530'000 && books[1].book.best_ask.quantity == 7);
    const std::array<std::size_t, 4> expected_route{0, 1, 0, 1};
    CHECK(observations.size == expected_route.size() && observations.books == expected_route);

    std::istringstream missing(capture);
    configs[1].symbol = "MISSING";
    const auto absent = hft::feed::replay_itch_books(missing, configs, books);
    CHECK(absent.status == ItchReplayStatus::SymbolNotFound && absent.failure_book == 1);

    std::istringstream duplicate(capture);
    configs[1].symbol = "aapl";
    const auto repeated = hft::feed::replay_itch_books(duplicate, configs, books);
    CHECK(repeated.status == ItchReplayStatus::InvalidConfiguration && repeated.failure_book == 1);

    std::string conflict;
    configs[1].symbol = "IWM";
    append_binary_file_record(conflict, make_stock_directory(14, "AAPL"));
    append_binary_file_record(conflict, make_stock_directory(14, "IWM"));
    std::istringstream conflicting(conflict);
    const auto reused = hft::feed::replay_itch_books(conflicting, configs, books);
    CHECK(reused.status == ItchReplayStatus::MalformedMessage && reused.failure_book == 1);

    std::vector<hft::feed::ItchReplayNamedBookResult> all_books;
    std::string all_capture;
    append_binary_file_record(all_capture, make_stock_directory(12, "OTHER"));
    append_binary_file_record(all_capture, make_stock_directory(17, "INACTIVE"));
    all_capture += capture;
    std::istringstream all_input(all_capture);
    const auto all = hft::feed::replay_itch_all_books(all_input, 1, all_books);
    CHECK(all.status == ItchReplayStatus::Complete && all.messages == 9);
    CHECK(all.bytes_read == all_capture.size() && all_books.size() == 4);
    if (all_books.size() == 4) {
        CHECK(all_books[0].symbol == "OTHER" && all_books[0].book.best_bid.quantity == 5);
        CHECK(all_books[1].symbol == "INACTIVE" && all_books[1].book.live_orders == 0);
        CHECK(all_books[2].symbol == "IWM" && all_books[2].book.best_ask.quantity == 7);
        CHECK(all_books[3].symbol == "AAPL" && all_books[3].book.best_bid.price_ticks == 1'999'999'900U);
    }
    std::istringstream unmapped(capture);
    const auto unknown_locate = hft::feed::replay_itch_all_books(unmapped, 1, all_books);
    CHECK(unknown_locate.status == ItchReplayStatus::BookInconsistent && unknown_locate.failure_message == 5);
}

void test_price_bitmap_boundaries() {
    hft::PriceBitmap empty(0);
    CHECK(empty.first() == hft::PriceBitmap::npos);
    CHECK(empty.last() == hft::PriceBitmap::npos);

    hft::PriceBitmap bitmap(5'000);
    const std::array<std::size_t, 6> bits{0, 63, 64, 4'095, 4'096, 4'999};
    for (const auto bit : bits) bitmap.set(bit);
    CHECK(bitmap.first() == 0);
    CHECK(bitmap.last() == 4'999);
    bitmap.clear(0);
    CHECK(bitmap.first() == 63);
    bitmap.clear(4'999);
    CHECK(bitmap.last() == 4'096);
    bitmap.clear(63);
    bitmap.clear(64);
    bitmap.clear(4'095);
    bitmap.clear(4'096);
    CHECK(bitmap.first() == hft::PriceBitmap::npos);
    CHECK(bitmap.last() == hft::PriceBitmap::npos);
    bitmap.set(5'000);
    CHECK(bitmap.first() == hft::PriceBitmap::npos);
}

void test_order_book_price_time_and_partial_fills() {
    hft::OrderBook book({1, 1'000, 32});
    ExecutionLog log{};
    const hft::ExecutionSink sink{&log, collect_execution};
    CHECK(book.submit(add_command(1, hft::Side::Sell, 100, 10)).status == hft::OrderStatus::Accepted);
    CHECK(book.submit(add_command(2, hft::Side::Sell, 100, 20)).status == hft::OrderStatus::Accepted);
    CHECK(book.submit(add_command(3, hft::Side::Sell, 99, 5)).status == hft::OrderStatus::Accepted);

    const auto before = book.snapshot();
    CHECK(before.best_ask.present);
    CHECK(before.best_ask.price_ticks == 99);
    CHECK(before.best_ask.quantity == 5);

    const auto result = book.submit(add_command(10, hft::Side::Buy, 100, 12), sink);
    CHECK(result.status == hft::OrderStatus::Accepted);
    CHECK(result.executed_quantity == 12);
    CHECK(result.remaining_quantity == 0);
    CHECK(log.count == 2);
    CHECK(log.events[0].resting_order_id == 3);
    CHECK(log.events[0].price_ticks == 99);
    CHECK(log.events[0].quantity == 5);
    CHECK(log.events[1].resting_order_id == 1);
    CHECK(log.events[1].price_ticks == 100);
    CHECK(log.events[1].quantity == 7);

    const auto after = book.snapshot();
    CHECK(after.best_ask.present);
    CHECK(after.best_ask.price_ticks == 100);
    CHECK(after.best_ask.quantity == 23);
    CHECK(after.best_ask.order_count == 2);
    CHECK(book.submit(add_command(20, hft::Side::Buy, 98, 3),
                      {nullptr, nullptr}).remaining_quantity == 3);
}

void test_order_book_cancel_replace_and_ioc() {
    hft::OrderBook book({1, 100, 8});
    CHECK(book.submit(add_command(1, hft::Side::Sell, 10, 5)).status == hft::OrderStatus::Accepted);
    CHECK(book.submit(add_command(2, hft::Side::Sell, 10, 5)).status == hft::OrderStatus::Accepted);
    hft::Command replace{};
    replace.kind = hft::CommandKind::Replace;
    replace.target_order_id = 1;
    replace.order_id = 3;
    replace.side = hft::Side::Sell;
    replace.price_ticks = 10;
    replace.quantity = 5;
    CHECK(book.submit(replace).status == hft::OrderStatus::Replaced);

    ExecutionLog log{};
    const hft::ExecutionSink sink{&log, collect_execution};
    CHECK(book.submit(add_command(4, hft::Side::Buy, 10, 5), sink).executed_quantity == 5);
    CHECK(log.count == 1);
    CHECK(log.events[0].resting_order_id == 2); // cancel-replace loses queue priority
    CHECK(book.submit(add_command(5, hft::Side::Buy, 10, 5), sink).executed_quantity == 5);
    CHECK(log.events[1].resting_order_id == 3);

    CHECK(book.submit(add_command(8, hft::Side::Buy, 8, 5)).status == hft::OrderStatus::Accepted);
    hft::Command partial_cancel{};
    partial_cancel.kind = hft::CommandKind::Cancel;
    partial_cancel.order_id = 8;
    partial_cancel.quantity = 1;
    CHECK(book.submit(partial_cancel).status == hft::OrderStatus::Cancelled);
    partial_cancel.quantity = 100;
    CHECK(book.submit(partial_cancel).status == hft::OrderStatus::InvalidQuantity);
    partial_cancel.quantity = 0;
    CHECK(book.submit(partial_cancel).status == hft::OrderStatus::Cancelled);

    hft::Command ioc = add_command(6, hft::Side::Buy, 1, 9);
    ioc.time_in_force = hft::TimeInForce::ImmediateOrCancel;
    const auto ioc_result = book.submit(ioc);
    CHECK(ioc_result.status == hft::OrderStatus::Accepted);
    CHECK(ioc_result.executed_quantity == 0);
    CHECK(ioc_result.remaining_quantity == 0);
    CHECK(book.live_orders() == 0);
}

void test_order_book_errors_capacity_and_overflow() {
    hft::OrderBook book({1, 10, 1});
    const auto first = book.submit(add_command(1, hft::Side::Sell, 10, 7));
    CHECK(first.status == hft::OrderStatus::Accepted);
    CHECK(book.submit(add_command(1, hft::Side::Sell, 9, 1)).status == hft::OrderStatus::DuplicateOrderId);
    CHECK(book.submit(add_command(2, hft::Side::Buy, 9, 1)).status == hft::OrderStatus::CapacityExceeded);
    CHECK(book.submit(add_command(3, hft::Side::Buy, 10, 1)).status == hft::OrderStatus::Accepted);
    CHECK(book.live_orders() == 1);
    CHECK(book.snapshot().best_ask.quantity == 6);
    CHECK(book.submit(add_command(4, hft::Side::Buy, 0, 1)).status == hft::OrderStatus::InvalidPrice);
    CHECK(book.submit(add_command(4, hft::Side::Buy, 2, 0)).status == hft::OrderStatus::InvalidQuantity);
    auto wrong_instrument = add_command(5, hft::Side::Buy, 2, 1, 9);
    CHECK(book.submit(wrong_instrument).status == hft::OrderStatus::InvalidCommand);

    hft::OrderBook large({1, 10, 4});
    CHECK(large.submit(add_command(10, hft::Side::Buy, 5, UINT64_MAX)).status == hft::OrderStatus::Accepted);
    CHECK(large.submit(add_command(11, hft::Side::Buy, 5, 1)).status == hft::OrderStatus::CapacityExceeded);
    CHECK(large.snapshot().best_bid.quantity == UINT64_MAX);
}

void test_order_book_deterministic_randomized_lifecycle() {
    struct ReferenceOrder {
        hft::Side side{};
        std::uint32_t price{};
        std::uint64_t quantity{};
    };
    struct ReferenceLevel {
        std::uint64_t quantity{};
        std::uint32_t order_count{};
    };

    hft::OrderBook book({100, 399, 2'048});
    std::array<std::array<ReferenceLevel, 100>, 2> levels{};
    std::unordered_map<std::uint64_t, ReferenceOrder> orders;
    orders.reserve(2'048);
    std::vector<std::uint64_t> live_ids;
    live_ids.reserve(2'048);
    std::uint64_t random_state = 0x9e3779b97f4a7c15ULL;
    std::uint64_t next_id = 1;
    const auto random = [&]() {
        random_state ^= random_state << 13U;
        random_state ^= random_state >> 7U;
        random_state ^= random_state << 17U;
        return random_state;
    };

    const auto verify_snapshot = [&] {
        const auto snapshot = book.snapshot();
        CHECK(snapshot.live_orders == orders.size());

        std::size_t best_bid = 100;
        while (best_bid > 0 && levels[0][best_bid - 1U].order_count == 0) --best_bid;
        if (best_bid == 0) {
            CHECK(!snapshot.best_bid.present);
        } else {
            const auto expected_index = best_bid - 1U;
            CHECK(snapshot.best_bid.present);
            CHECK(snapshot.best_bid.price_ticks == 100U + expected_index);
            CHECK(snapshot.best_bid.quantity == levels[0][expected_index].quantity);
            CHECK(snapshot.best_bid.order_count == levels[0][expected_index].order_count);
        }

        std::size_t best_ask = 0;
        while (best_ask < 100 && levels[1][best_ask].order_count == 0) ++best_ask;
        if (best_ask == 100) {
            CHECK(!snapshot.best_ask.present);
        } else {
            CHECK(snapshot.best_ask.present);
            CHECK(snapshot.best_ask.price_ticks == 300U + best_ask);
            CHECK(snapshot.best_ask.quantity == levels[1][best_ask].quantity);
            CHECK(snapshot.best_ask.order_count == levels[1][best_ask].order_count);
        }
    };

    constexpr std::size_t operations = 25'000;
    for (std::size_t operation = 0; operation < operations; ++operation) {
        const bool add_order = live_ids.empty() ||
            (random() % 100U < 58U && live_ids.size() < 1'500U);
        if (add_order) {
            const auto side = random() % 2U == 0 ? hft::Side::Buy : hft::Side::Sell;
            const auto level_index = static_cast<std::size_t>(random() % 100U);
            const auto price = static_cast<std::uint32_t>(
                (side == hft::Side::Buy ? 100U : 300U) + level_index);
            const auto quantity = 1U + random() % 10'000U;
            const auto id = next_id++;
            CHECK(book.submit(add_command(id, side, price, quantity)).status ==
                  hft::OrderStatus::Accepted);
            orders.emplace(id, ReferenceOrder{side, price, quantity});
            live_ids.push_back(id);
            const auto side_index = side == hft::Side::Buy ? 0U : 1U;
            levels[side_index][level_index].quantity += quantity;
            ++levels[side_index][level_index].order_count;
        } else {
            const auto position = static_cast<std::size_t>(random() % live_ids.size());
            const auto id = live_ids[position];
            auto found = orders.find(id);
            CHECK(found != orders.end());
            auto& order = found->second;
            const auto side_index = order.side == hft::Side::Buy ? 0U : 1U;
            const auto level_index = static_cast<std::size_t>(order.price -
                (order.side == hft::Side::Buy ? 100U : 300U));
            const auto cancel_quantity = order.quantity == 1U || random() % 2U == 0
                ? order.quantity
                : 1U + random() % (order.quantity - 1U);
            hft::Command cancel{};
            cancel.kind = hft::CommandKind::Cancel;
            cancel.order_id = id;
            cancel.quantity = cancel_quantity;
            CHECK(book.submit(cancel).status == hft::OrderStatus::Cancelled);
            auto& level = levels[side_index][level_index];
            level.quantity -= cancel_quantity;
            order.quantity -= cancel_quantity;
            if (order.quantity == 0) {
                --level.order_count;
                orders.erase(found);
                live_ids[position] = live_ids.back();
                live_ids.pop_back();
            }
        }

        if (operation % 31U == 0U) verify_snapshot();
    }
    verify_snapshot();
}

void test_market_book_lifecycle() {
    hft::OrderBookConfig config{1, 2'000, 16, 17, 100};
    hft::OrderBook book(config);
    hft::MarketEvent event{};
    event.kind = hft::MarketEventKind::Add;
    event.instrument_id = 17;
    hft::MarketOrderPayload order{};
    order.order_id = 100;
    order.side = hft::Side::Buy;
    order.quantity = 50;
    order.price_units = 100'000;
    hft::set_normalized_order_payload(event, order);
    CHECK(book.apply_market_event(event));
    CHECK(book.snapshot().best_bid.price_ticks == 1'000);
    CHECK(book.snapshot().best_bid.quantity == 50);

    event.kind = hft::MarketEventKind::Execute;
    order.quantity = 20;
    order.price_units = 0;
    hft::set_normalized_order_payload(event, order);
    CHECK(book.apply_market_event(event));
    CHECK(book.snapshot().best_bid.quantity == 30);
    event.kind = hft::MarketEventKind::Cancel;
    order.quantity = 10;
    hft::set_normalized_order_payload(event, order);
    CHECK(book.apply_market_event(event));
    CHECK(book.snapshot().best_bid.quantity == 20);

    event.kind = hft::MarketEventKind::Replace;
    order.target_order_id = 100;
    order.order_id = 101;
    order.quantity = 40;
    order.price_units = 110'000;
    hft::set_normalized_order_payload(event, order);
    CHECK(book.apply_market_event(event));
    CHECK(book.snapshot().best_bid.price_ticks == 1'100);
    CHECK(book.snapshot().best_bid.quantity == 40);

    event.kind = hft::MarketEventKind::Delete;
    order.order_id = 101;
    hft::set_normalized_order_payload(event, order);
    CHECK(book.apply_market_event(event));
    CHECK(!book.snapshot().best_bid.present);
    CHECK(!book.apply_market_event(event));

    event.kind = hft::MarketEventKind::Add;
    order.order_id = 200;
    order.quantity = 1;
    order.price_units = 100'001; // not an integral number of configured ticks
    hft::set_normalized_order_payload(event, order);
    CHECK(!book.apply_market_event(event));
    order.price_units = 100'000;
    hft::set_normalized_order_payload(event, order);
    event.instrument_id = 18;
    CHECK(!book.apply_market_event(event));
    event.kind = hft::MarketEventKind::Trade;
    CHECK(book.apply_market_event(event));
}

void test_itch_decoder_messages() {
    const auto add = make_add(0x0102030405060708ULL, 0x1234, 'B', 0x10203, 0x01020304);
    auto decoded = hft::feed::itch::decode(add);
    CHECK(decoded.status == hft::feed::itch::DecodeStatus::Decoded);
    CHECK(decoded.event.kind == hft::MarketEventKind::Add);
    CHECK(decoded.event.instrument_id == 0x1234);
    CHECK(decoded.event.timestamp_ns == 0x010203040506ULL);
    auto order = hft::normalized_order_payload(decoded.event);
    CHECK(order.order_id == 0x0102030405060708ULL);
    CHECK(order.side == hft::Side::Buy);
    CHECK(order.quantity == 0x10203);
    CHECK(order.price_units == 0x01020304);

    const auto attributed = make_add(77, 2, 'S', 3, 4, 'F');
    decoded = hft::feed::itch::decode(attributed);
    CHECK(decoded.status == hft::feed::itch::DecodeStatus::Decoded);
    order = hft::normalized_order_payload(decoded.event);
    CHECK(order.side == hft::Side::Sell);
    CHECK(order.market_participant_id == 0x4D504944U); // "MPID"

    decoded = hft::feed::itch::decode(make_execution('E', 7, 88, 9, 1234));
    CHECK(decoded.status == hft::feed::itch::DecodeStatus::Decoded);
    CHECK(decoded.event.kind == hft::MarketEventKind::Execute);
    order = hft::normalized_order_payload(decoded.event);
    CHECK(order.match_id == 1234);
    CHECK(order.price_units == 0);

    decoded = hft::feed::itch::decode(make_execution('C', 7, 89, 2, 1235, 0x10203040, 'Y'));
    CHECK(decoded.status == hft::feed::itch::DecodeStatus::Decoded);
    order = hft::normalized_order_payload(decoded.event);
    CHECK(order.flags == 1);
    CHECK(order.price_units == 0x10203040);
    CHECK(hft::normalized_order_payload(
              hft::feed::itch::decode(make_execution('C', 7, 89, 2, 1235, 10, 'N')).event).flags == 0);
    CHECK(hft::normalized_order_payload(
              hft::feed::itch::decode(make_cancel(7, 90, 4)).event).quantity == 4);
    CHECK(hft::feed::itch::decode(make_delete(7, 91)).event.kind == hft::MarketEventKind::Delete);
    const auto replaced = hft::feed::itch::decode(make_replace(7, 92, 93, 7, 123456));
    CHECK(replaced.status == hft::feed::itch::DecodeStatus::Decoded);
    order = hft::normalized_order_payload(replaced.event);
    CHECK(order.target_order_id == 92);
    CHECK(order.order_id == 93);
    CHECK(order.price_units == 123456);

    auto malformed = add;
    malformed.pop_back();
    CHECK(hft::feed::itch::decode(malformed).status == hft::feed::itch::DecodeStatus::Malformed);
    malformed = make_add(1, 1, 'B', 1, 1);
    malformed[19] = static_cast<std::byte>('X');
    CHECK(hft::feed::itch::decode(malformed).status == hft::feed::itch::DecodeStatus::Malformed);
    malformed = make_add(1, 1, 'B', 0, 1);
    CHECK(hft::feed::itch::decode(malformed).status == hft::feed::itch::DecodeStatus::Malformed);
    CHECK(hft::feed::itch::decode(std::array<std::byte, 1>{static_cast<std::byte>('Z')}).status ==
          hft::feed::itch::DecodeStatus::Ignored);
}

void test_itch_dispatches_all_v5_message_types() {
    constexpr std::array<std::pair<char, std::size_t>, 23> layouts{{
        {'S', 12}, {'R', 39}, {'H', 25}, {'Y', 20}, {'L', 26}, {'V', 35},
        {'W', 12}, {'K', 28}, {'J', 35}, {'h', 21}, {'A', 36}, {'F', 40},
        {'E', 31}, {'C', 36}, {'X', 23}, {'D', 19}, {'U', 35}, {'P', 44},
        {'Q', 40}, {'B', 19}, {'I', 50}, {'N', 20}, {'O', 48}
    }};
    std::vector<std::vector<std::byte>> messages;
    messages.reserve(layouts.size());
    for (const auto& [type, length] : layouts) {
        switch (type) {
        case 'A': messages.push_back(make_add(100, 17, 'B', 1, 100'000)); break;
        case 'F': messages.push_back(make_add(101, 17, 'S', 2, 100'100, 'F')); break;
        case 'E': messages.push_back(make_execution('E', 17, 100, 1, 500)); break;
        case 'C': messages.push_back(make_execution('C', 17, 100, 1, 501, 100'000)); break;
        case 'X': messages.push_back(make_cancel(17, 101, 1)); break;
        case 'D': messages.push_back(make_delete(17, 101)); break;
        case 'U': messages.push_back(make_replace(17, 101, 102, 3, 100'200)); break;
        default: messages.push_back(make_itch_message(type, length)); break;
        }
    }

    for (std::size_t index = 0; index < layouts.size(); ++index) {
        const auto decoded = hft::feed::itch::decode(messages[index]);
        CHECK(decoded.status == hft::feed::itch::DecodeStatus::Decoded);
        CHECK(decoded.event.message_type == static_cast<std::uint8_t>(layouts[index].first));
        CHECK(decoded.event.payload_size == layouts[index].second - 11U);
        if (decoded.event.kind == hft::MarketEventKind::Administrative ||
            decoded.event.kind == hft::MarketEventKind::Trade)
            CHECK(decoded.event.payload[0] == messages[index][11]);
    }

    hft::feed::ItchPipeline pipeline;
    EventLog log{};
    const auto result = pipeline.consume(make_packet(2'000, messages),
        {&log, collect_market_events});
    CHECK(result.status == hft::feed::PipelineStatus::Ok);
    CHECK(result.messages == layouts.size());
    CHECK(result.emitted_events == layouts.size());
    CHECK(log.count == layouts.size());
    CHECK(result.expected_sequence == 2'000U + layouts.size());

    for (const auto& [type, length] : layouts) {
        auto malformed = make_itch_message(type, length - 1U);
        CHECK(hft::feed::itch::decode(malformed).status ==
              hft::feed::itch::DecodeStatus::Malformed);
    }
}

void test_order_book_supports_wide_integer_prices() {
    constexpr std::uint64_t base = 5'000'000'000ULL;
    hft::OrderBook book({base, base + 10U, 8});
    hft::Command ask{};
    ask.kind = hft::CommandKind::Add;
    ask.order_id = 1;
    ask.side = hft::Side::Sell;
    ask.quantity = 3;
    ask.price_ticks = base + 2U;
    CHECK(book.submit(ask).status == hft::OrderStatus::Accepted);

    hft::Command non_crossing_buy{};
    non_crossing_buy.kind = hft::CommandKind::Add;
    non_crossing_buy.order_id = 2;
    non_crossing_buy.side = hft::Side::Buy;
    non_crossing_buy.quantity = 2;
    non_crossing_buy.price_ticks = base + 1U;
    const auto resting = book.submit(non_crossing_buy);
    CHECK(resting.status == hft::OrderStatus::Accepted);
    CHECK(resting.executed_quantity == 0);
    CHECK(book.snapshot().best_bid.price_ticks == base + 1U);

    hft::Command buy{};
    buy.kind = hft::CommandKind::Add;
    buy.order_id = 3;
    buy.side = hft::Side::Buy;
    buy.quantity = 1;
    buy.price_ticks = base + 3U;
    const auto crossed = book.submit(buy);
    CHECK(crossed.status == hft::OrderStatus::Accepted);
    CHECK(crossed.executed_quantity == 1);
    CHECK(book.snapshot().best_ask.price_ticks == base + 2U);
    CHECK(book.snapshot().best_ask.quantity == 2);
}

void test_order_book_hot_path_does_not_allocate() {
    hft::OrderBook book({1, 1'000, 64});
    hft::Command command{};
    command.kind = hft::CommandKind::Add;
    command.quantity = 1;
    command.side = hft::Side::Buy;
    bool operations_succeeded = true;
    const auto before = allocation_probe::allocation_count.load(std::memory_order_relaxed);

    allocation_probe::enabled.store(true, std::memory_order_relaxed);
    for (std::uint64_t id = 1; id <= 32; ++id) {
        command.order_id = id;
        command.price_ticks = 1U + id;
        operations_succeeded = operations_succeeded &&
            book.submit(command).status == hft::OrderStatus::Accepted;
        command.kind = hft::CommandKind::Cancel;
        command.quantity = 0;
        operations_succeeded = operations_succeeded &&
            book.submit(command).status == hft::OrderStatus::Cancelled;
        command.kind = hft::CommandKind::Add;
        command.quantity = 1;
    }
    allocation_probe::enabled.store(false, std::memory_order_relaxed);

    CHECK(operations_succeeded);
    CHECK(allocation_probe::allocation_count.load(std::memory_order_relaxed) == before);
}

void test_mold_packet_and_request_codec() {
    const auto packet_bytes = make_packet(0x0102030405060708ULL, {make_add(1, 2, 'B', 3, 4)});
    const auto packet = hft::feed::parse_moldudp64(packet_bytes);
    CHECK(packet.status == hft::feed::MoldStatus::Ok);
    CHECK(packet.first_sequence == 0x0102030405060708ULL);
    CHECK(packet.message_count == 1);
    CHECK(packet.session.size() == 10);

    auto truncated = packet_bytes;
    truncated.pop_back();
    CHECK(hft::feed::parse_moldudp64(truncated).status == hft::feed::MoldStatus::TruncatedMessage);
    auto trailing = packet_bytes;
    trailing.push_back(std::byte{0});
    CHECK(hft::feed::parse_moldudp64(trailing).status == hft::feed::MoldStatus::TrailingBytes);
    CHECK(hft::feed::parse_moldudp64(std::span<const std::byte>(packet_bytes).first(19)).status ==
          hft::feed::MoldStatus::TruncatedHeader);

    std::array<std::byte, 20> heartbeat{};
    std::copy_n(packet_bytes.begin(), 20, heartbeat.begin());
    heartbeat[18] = std::byte{0};
    heartbeat[19] = std::byte{0};
    CHECK(hft::feed::parse_moldudp64(heartbeat).status == hft::feed::MoldStatus::Heartbeat);
    heartbeat[18] = std::byte{0xff};
    heartbeat[19] = std::byte{0xff};
    CHECK(hft::feed::parse_moldudp64(heartbeat).status == hft::feed::MoldStatus::EndOfSession);

    std::array<std::byte, 20> request{};
    CHECK(hft::feed::encode_moldudp64_request(packet.session, 0x0102030405060708ULL, 0x1234, request));
    CHECK(request[10] == std::byte{1});
    CHECK(request[17] == std::byte{8});
    CHECK(request[18] == std::byte{0x12});
    CHECK(request[19] == std::byte{0x34});
    CHECK(!hft::feed::encode_moldudp64_request(packet.session, 1, 0, request));
    CHECK(!hft::feed::encode_moldudp64_request(packet.session, 1, UINT16_MAX, request));
}

void test_soupbintcp_packet_codec() {
    std::array<std::byte, 128> bytes{};
    std::size_t written = 0;
    CHECK(hft::feed::encode_soup_login_request("hft01", "secret", "", 12345,
                                                bytes, written));
    CHECK(written == 49);
    CHECK(bytes[0] == std::byte{0} && bytes[1] == std::byte{47});
    CHECK(bytes[2] == std::byte{'L'});
    CHECK(bytes[3] == std::byte{'h'} && bytes[7] == std::byte{'1'});
    CHECK(bytes[8] == std::byte{' '});
    CHECK(bytes[19] == std::byte{' '});
    CHECK(bytes[44] == std::byte{'1'} && bytes[48] == std::byte{'5'});
    const auto login = hft::feed::parse_soup_packet(
        std::span<const std::byte>(bytes).first(written));
    CHECK(login.status == hft::feed::SoupStatus::Ok);
    CHECK(login.type == hft::feed::SoupPacketType::LoginRequest);
    CHECK(login.payload.size() == 46);

    const std::array<std::byte, 4> ouch_message{
        std::byte{'O'}, std::byte{0}, std::byte{'\n'}, std::byte{0xff}};
    CHECK(hft::feed::encode_soup_unsequenced(ouch_message, bytes, written));
    const auto unsequenced = hft::feed::parse_soup_packet(
        std::span<const std::byte>(bytes).first(written));
    CHECK(unsequenced.status == hft::feed::SoupStatus::Ok);
    CHECK(unsequenced.type == hft::feed::SoupPacketType::UnsequencedData);
    CHECK(std::equal(unsequenced.payload.begin(), unsequenced.payload.end(),
                     ouch_message.begin(), ouch_message.end()));

    CHECK(hft::feed::encode_soup_control(hft::feed::SoupPacketType::ClientHeartbeat,
                                         bytes, written));
    CHECK(written == 3);
    CHECK(hft::feed::parse_soup_packet(std::span<const std::byte>(bytes).first(written)).type ==
          hft::feed::SoupPacketType::ClientHeartbeat);
    CHECK(!hft::feed::encode_soup_control(hft::feed::SoupPacketType::ServerHeartbeat,
                                          bytes, written));
    CHECK(!hft::feed::encode_soup_login_request("username-too-long", "p", "", 1,
                                                bytes, written));

    std::array<std::byte, 3> malformed{std::byte{0}, std::byte{1}, std::byte{'S'}};
    CHECK(hft::feed::parse_soup_packet(malformed).status == hft::feed::SoupStatus::InvalidPayload);
    CHECK(hft::feed::parse_soup_packet(std::span<const std::byte>(malformed).first(2)).status ==
          hft::feed::SoupStatus::TruncatedLength);

    struct StreamLog { std::array<char, 4> types{}; std::size_t count{}; } stream_log{};
    hft::feed::SoupStreamDecoder stream_decoder;
    const auto collect_packet = [](void* opaque,
                                   const hft::feed::SoupPacket& packet) noexcept {
        auto& log = *static_cast<StreamLog*>(opaque);
        if (log.count == log.types.size()) return false;
        log.types[log.count++] = static_cast<char>(packet.type);
        return true;
    };
    const std::array<std::byte, 7> coalesced{
        std::byte{0}, std::byte{1}, std::byte{'H'},
        std::byte{0}, std::byte{2}, std::byte{'J'}, std::byte{'A'}};
    auto framed = stream_decoder.feed(std::span<const std::byte>(coalesced).first(2),
                                      collect_packet, &stream_log);
    CHECK(framed.status == hft::feed::SoupStreamStatus::Ok && framed.packets == 0);
    CHECK(stream_decoder.has_partial_packet());
    framed = stream_decoder.feed(std::span<const std::byte>(coalesced).subspan(2),
                                 collect_packet, &stream_log);
    CHECK(framed.status == hft::feed::SoupStreamStatus::Ok && framed.packets == 2);
    CHECK(!stream_decoder.has_partial_packet());
    CHECK(stream_log.count == 2 && stream_log.types[0] == 'H' &&
          stream_log.types[1] == 'J');

    std::array<std::byte, 33> accepted_frame{};
    accepted_frame[1] = std::byte{31};
    accepted_frame[2] = std::byte{'A'};
    std::copy_n("NTFSESSION", 10, reinterpret_cast<char*>(accepted_frame.data() + 3));
    std::fill(accepted_frame.begin() + 13, accepted_frame.end(), std::byte{' '});
    accepted_frame[31] = std::byte{'4'};
    accepted_frame[32] = std::byte{'2'};
    const auto accepted_packet = hft::feed::parse_soup_packet(accepted_frame);
    hft::feed::SoupLoginAccepted accepted_fields{};
    CHECK(hft::feed::decode_soup_login_accepted(accepted_packet, accepted_fields));
    CHECK(accepted_fields.next_sequence == 42 && accepted_fields.session[0] == 'N');
}

void test_nasdaq_ntf_mock_session_and_safe_ioc() {
    const int listener = ::socket(AF_INET, SOCK_STREAM, 0);
    CHECK(listener >= 0);
    if (listener < 0) return;

    int reuse = 1;
    (void)::setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    CHECK(::bind(listener, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0);
    CHECK(::listen(listener, 1) == 0);
    socklen_t address_size = sizeof(address);
    CHECK(::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &address_size) == 0);

    std::atomic<bool> mock_ok{false};
    std::thread mock([&] {
        pollfd accept_ready{listener, POLLIN, 0};
        if (::poll(&accept_ready, 1, 5'000) <= 0) return;
        const int peer = ::accept(listener, nullptr, nullptr);
        if (peer < 0) return;
        timeval receive_timeout{5, 0};
        (void)::setsockopt(peer, SOL_SOCKET, SO_RCVTIMEO,
                           &receive_timeout, sizeof(receive_timeout));
        const auto read_exact = [peer](std::span<std::byte> target) {
            std::size_t offset = 0;
            while (offset < target.size()) {
                const auto size = ::recv(peer, target.data() + offset,
                                         target.size() - offset, 0);
                if (size <= 0) return false;
                offset += static_cast<std::size_t>(size);
            }
            return true;
        };
        const auto write_exact = [peer](std::span<const std::byte> source) {
            std::size_t offset = 0;
            while (offset < source.size()) {
                const auto size = ::send(peer, source.data() + offset,
                                         source.size() - offset, 0);
                if (size <= 0) return false;
                offset += static_cast<std::size_t>(size);
            }
            return true;
        };

        std::array<std::byte, 49> login{};
        if (!read_exact(login) || login[2] != std::byte{'L'} ||
            login[3] != std::byte{'h'} || login[9] != std::byte{'s'}) {
            ::close(peer);
            return;
        }
        std::array<std::byte, 33> login_accepted{};
        login_accepted[1] = std::byte{31};
        login_accepted[2] = std::byte{'A'};
        std::copy_n("NTFSESSION", 10,
                    reinterpret_cast<char*>(login_accepted.data() + 3));
        std::fill(login_accepted.begin() + 13, login_accepted.end(), std::byte{' '});
        login_accepted[32] = std::byte{'1'};
        if (!write_exact(login_accepted)) {
            ::close(peer);
            return;
        }

        std::array<std::byte, 2> frame_length{};
        if (!read_exact(frame_length)) {
            ::close(peer);
            return;
        }
        const auto body_length =
            (std::to_integer<std::size_t>(frame_length[0]) << 8U) |
            std::to_integer<std::size_t>(frame_length[1]);
        if (body_length != 48U) {
            ::close(peer);
            return;
        }
        std::array<std::byte, 48> order_frame{};
        if (!read_exact(order_frame) || order_frame[0] != std::byte{'U'} ||
            order_frame[1] != std::byte{'O'} || order_frame[5] != std::byte{42}) {
            ::close(peer);
            return;
        }

        std::array<std::byte, 67> accepted_report{};
        accepted_report[1] = std::byte{65};
        accepted_report[2] = std::byte{'S'};
        accepted_report[3] = std::byte{'A'};
        put_be(accepted_report, 4, 8, 1234);
        put_be(accepted_report, 12, 4, 42);
        accepted_report[16] = std::byte{'B'};
        put_be(accepted_report, 17, 4, 2);
        std::copy_n("TEST    ", 8,
                    reinterpret_cast<char*>(accepted_report.data() + 21));
        put_be(accepted_report, 29, 8, 10'000);
        accepted_report[50] = std::byte{'D'};
        put_be(accepted_report, 65, 2, 0);
        if (!write_exact(accepted_report)) {
            ::close(peer);
            return;
        }

        std::array<std::byte, 3> heartbeat{};
        if (!read_exact(heartbeat) || heartbeat[0] != std::byte{0} ||
            heartbeat[1] != std::byte{1} || heartbeat[2] != std::byte{'R'}) {
            ::close(peer);
            return;
        }
        std::array<std::byte, 3> logout{};
        const bool saw_logout = read_exact(logout) && logout[2] == std::byte{'O'};
        mock_ok.store(saw_logout, std::memory_order_relaxed);
        ::close(peer);
    });

    hft::net::NasdaqNtfConfig config{};
    config.host = "127.0.0.1";
    config.port = ntohs(address.sin_port);
    config.username = "hft01";
    config.password = "secret";
    config.requested_sequence = 1;
    config.next_user_reference = 42;
    config.maximum_order_quantity = 10;
    config.maximum_order_notional_1e4 = 100'000;
    config.heartbeat_timeout = std::chrono::seconds(3);
    hft::net::NasdaqNtfClient client(std::move(config));
    struct ReportCapture { std::size_t count{}; std::uint64_t sequence{}; char type{}; } capture{};
    const auto capture_report = [](void* opaque,
                                  const hft::net::NasdaqOuchReport& report) noexcept {
        auto& result = *static_cast<ReportCapture*>(opaque);
        ++result.count;
        result.sequence = report.sequence;
        result.type = report.message.type;
        return true;
    };
    auto status = client.connect_and_login(capture_report, &capture);
    CHECK(status.status == hft::net::NasdaqNtfStatus::Ok);
    CHECK(client.logged_in() && client.next_response_sequence() == 1);

    hft::order_entry::ouch5::EnterOrder order{};
    order.side = hft::order_entry::ouch5::Side::Buy;
    order.quantity = 11;
    order.symbol = "TEST";
    order.price_1e4 = 10'000;
    order.time_in_force = hft::order_entry::ouch5::TimeInForce::ImmediateOrCancel;
    CHECK(client.send_test_ioc(order).status ==
          hft::net::NasdaqNtfStatus::RiskLimitRejected);
    order.quantity = 2;
    const auto sent = client.send_test_ioc(order);
    CHECK(sent.status == hft::net::NasdaqNtfStatus::Ok && sent.user_reference == 42);
    status = client.service_for(std::chrono::milliseconds(1'100), capture_report, &capture);
    CHECK(status.status == hft::net::NasdaqNtfStatus::Ok);
    CHECK(capture.count == 1 && capture.sequence == 1 && capture.type == 'A');
    CHECK(client.next_response_sequence() == 2);
    CHECK(client.logout().status == hft::net::NasdaqNtfStatus::Ok);
    mock.join();
    ::close(listener);
    CHECK(mock_ok.load(std::memory_order_relaxed));
}

void test_ouch5_wire_codec() {
    using namespace hft::order_entry::ouch5;
    const std::array<std::byte, 3> option{
        std::byte{2}, std::byte{7}, std::byte{0xA5}};
    std::array<std::byte, 96> wire{};

    EnterOrder enter{};
    enter.user_reference = 101;
    enter.side = Side::Buy;
    enter.quantity = 250;
    enter.symbol = "AAPL";
    enter.price_1e4 = 1'234'500;
    enter.client_order_id = "resume-demo";
    enter.appendage = option;
    auto encoded = encode_enter_order(enter, wire);
    CHECK(encoded.status == CodecStatus::Ok && encoded.bytes_written == 50);
    CHECK(wire[0] == std::byte{'O'});
    CHECK(std::to_integer<unsigned>(wire[1]) == 0U &&
          std::to_integer<unsigned>(wire[4]) == 101U);
    CHECK(wire[5] == std::byte{'B'} && wire[10] == std::byte{'A'});
    CHECK(wire[18] == std::byte{0} && wire[23] == std::byte{0x12});
    CHECK(std::to_integer<unsigned>(wire[45]) == 0U &&
          std::to_integer<unsigned>(wire[46]) == option.size());
    CHECK(std::equal(option.begin(), option.end(), wire.begin() + 47));

    ReplaceOrder replace{};
    replace.original_user_reference = 101;
    replace.new_user_reference = 102;
    replace.total_chain_quantity = 250;
    replace.price_1e4 = market_cross_price_1e4;
    replace.client_order_id = "replace";
    replace.appendage = option;
    encoded = encode_replace_order(replace, wire);
    CHECK(encoded.status == CodecStatus::Ok && encoded.bytes_written == 43);
    CHECK(wire[0] == std::byte{'U'} && wire[40] == std::byte{2});

    CancelOrder cancel{101, 0, option};
    encoded = encode_cancel_order(cancel, wire);
    CHECK(encoded.status == CodecStatus::Ok && encoded.bytes_written == 14);
    CHECK(wire[0] == std::byte{'X'} && wire[5] == std::byte{0});
    CHECK(wire[9] == std::byte{0} && wire[10] == std::byte{3});

    enter.price_1e4 = maximum_limit_price_1e4;
    CHECK(encode_enter_order(enter, wire).status == CodecStatus::Ok);
    enter.price_1e4 = maximum_limit_price_1e4 + 1U;
    CHECK(encode_enter_order(enter, wire).status == CodecStatus::InvalidField);
    enter.price_1e4 = market_cross_price_1e4;
    CHECK(encode_enter_order(enter, wire).status == CodecStatus::Ok);
    enter.appendage = std::span<const std::byte>(option).first(2);
    CHECK(encode_enter_order(enter, wire).status == CodecStatus::InvalidField);
    enter.appendage = option;
    CHECK(encode_enter_order(enter, std::span<std::byte>(wire).first(10)).status ==
          CodecStatus::BufferTooSmall);

    std::array<std::byte, 67> accepted{};
    accepted[0] = std::byte{'A'};
    put_be(accepted, 1, 8, 9876);
    put_be(accepted, 9, 4, 101);
    accepted[13] = std::byte{'B'};
    put_be(accepted, 14, 4, 250);
    std::copy_n("AAPL    ", 8, reinterpret_cast<char*>(accepted.data() + 18));
    put_be(accepted, 26, 8, 1'234'500);
    put_be(accepted, 36, 8, 555);
    accepted[34] = std::byte{'3'};
    accepted[35] = std::byte{'Y'};
    accepted[44] = std::byte{'A'};
    accepted[45] = std::byte{'Y'};
    accepted[46] = std::byte{'N'};
    accepted[47] = std::byte{'L'};
    std::copy_n("resume-demo   ", 14,
                reinterpret_cast<char*>(accepted.data() + 48));
    const auto decoded = decode_response(std::span<const std::byte>(accepted).first(64));
    CHECK(decoded.status == CodecStatus::Ok && decoded.type == 'A');
    CHECK(decoded.timestamp_ns == 9876 && decoded.user_reference == 101);
    CHECK(decoded.side == 'B' && decoded.quantity == 250 &&
          decoded.price_1e4 == 1'234'500 && decoded.order_reference == 555);
    CHECK(decoded.order_state == 'L' && decoded.symbol.size() == 8 &&
          decoded.client_order_id.size() == 14);
    CHECK(decoded.time_in_force == '3' && decoded.display == 'Y' &&
          decoded.capacity == 'A' && decoded.intermarket_sweep == 'Y' &&
          decoded.cross_type == 'N');

    std::array<std::byte, 68> replaced{};
    replaced[0] = std::byte{'U'};
    put_be(replaced, 1, 8, 9877);
    put_be(replaced, 9, 4, 101);
    put_be(replaced, 13, 4, 102);
    replaced[17] = std::byte{'B'};
    put_be(replaced, 18, 4, 200);
    put_be(replaced, 30, 8, 1'250'000);
    put_be(replaced, 40, 8, 556);
    replaced[38] = std::byte{'3'};
    replaced[39] = std::byte{'Y'};
    replaced[48] = std::byte{'A'};
    replaced[49] = std::byte{'N'};
    replaced[50] = std::byte{'N'};
    replaced[51] = std::byte{'L'};
    put_be(replaced, 66, 2, 0);
    const auto replaced_view = decode_response(replaced);
    CHECK(replaced_view.status == CodecStatus::Ok &&
          replaced_view.original_user_reference == 101 &&
          replaced_view.user_reference == 102 && replaced_view.quantity == 200);
    CHECK(replaced_view.order_reference == 556 && replaced_view.order_state == 'L');
    CHECK(replaced_view.intermarket_sweep == 'N' && replaced_view.cross_type == 'N');

    std::array<std::byte, 18> canceled{};
    canceled[0] = std::byte{'C'};
    put_be(canceled, 9, 4, 101);
    put_be(canceled, 13, 4, 250);
    canceled[17] = std::byte{'U'};
    const auto canceled_view = decode_response(canceled);
    CHECK(canceled_view.status == CodecStatus::Ok && canceled_view.quantity == 250);

    std::array<std::byte, 36> executed{};
    executed[0] = std::byte{'E'};
    put_be(executed, 9, 4, 101);
    put_be(executed, 13, 4, 25);
    put_be(executed, 17, 8, 1'234'500);
    put_be(executed, 26, 8, 999);
    const auto execution = decode_response(executed);
    CHECK(execution.status == CodecStatus::Ok && execution.quantity == 25 &&
          execution.match_number == 999);

    std::array<std::byte, 29> rejected{};
    rejected[0] = std::byte{'J'};
    put_be(rejected, 1, 8, 9878);
    put_be(rejected, 9, 4, 102);
    put_be(rejected, 13, 2, 17);
    const auto rejection = decode_response(rejected);
    CHECK(rejection.status == CodecStatus::Ok && rejection.user_reference == 102 &&
          rejection.reject_reason == 17);
    rejected[29 - 1] = std::byte{'x'};
    CHECK(decode_response(std::span<const std::byte>(rejected).first(28)).status ==
          CodecStatus::Malformed);

    std::array<std::byte, 10> system{};
    system[0] = std::byte{'S'};
    system[9] = std::byte{'S'};
    const auto system_event = decode_response(system);
    CHECK(system_event.status == CodecStatus::Ok && system_event.event_code == 'S');

    accepted[62] = std::byte{0};
    accepted[63] = std::byte{3};
    accepted[64] = std::byte{2};
    accepted[65] = std::byte{7};
    accepted[66] = std::byte{0xA5};
    const auto with_option = decode_response(accepted);
    CHECK(with_option.status == CodecStatus::Ok && with_option.appendage.size() == 3);
    accepted[64] = std::byte{4};
    CHECK(decode_response(accepted).status == CodecStatus::Malformed);

    std::array<std::byte, 71> aiq_accepted{};
    std::copy_n(accepted.begin(), 64, aiq_accepted.begin());
    put_be(aiq_accepted, 62, 2, 7);
    aiq_accepted[64] = std::byte{2};
    aiq_accepted[65] = std::byte{29};
    aiq_accepted[66] = std::byte{'D'};
    aiq_accepted[67] = std::byte{3};
    aiq_accepted[68] = std::byte{30};
    aiq_accepted[69] = std::byte{'0'};
    aiq_accepted[70] = std::byte{'1'};
    const auto aiq_view = decode_response(aiq_accepted);
    CHECK(aiq_view.status == CodecStatus::Ok && aiq_view.appendage.size() == 7);

    std::array<std::byte, 34> aiq_cancel{};
    aiq_cancel[0] = std::byte{'D'};
    aiq_cancel[17] = std::byte{'Q'};
    aiq_cancel[31] = std::byte{'D'};
    const auto aiq_cancel_view = decode_response(aiq_cancel);
    CHECK(aiq_cancel_view.status == CodecStatus::Ok &&
          aiq_cancel_view.aiq_strategy == 'D');
}

void test_ouch5_full_host_response_coverage() {
    using hft::order_entry::ouch5::CodecStatus;
    using hft::order_entry::ouch5::decode_response;
    struct ResponseCase {
        char type;
        std::size_t size;
        std::size_t appendage_length_offset;
    };
    constexpr std::array<ResponseCase, 17> responses{{
        {'S', 10, 0}, {'A', 64, 62}, {'U', 68, 66}, {'C', 20, 18},
        {'D', 34, 32}, {'E', 36, 34}, {'B', 38, 36}, {'J', 31, 29},
        {'P', 15, 13}, {'I', 15, 13}, {'T', 32, 30}, {'M', 20, 18},
        {'R', 16, 14}, {'X', 27, 25}, {'G', 19, 17}, {'K', 19, 17},
        {'Q', 15, 13}
    }};

    for (const auto& response : responses) {
        std::vector<std::byte> message(response.size, std::byte{});
        message[0] = static_cast<std::byte>(response.type);
        if (response.appendage_length_offset != 0U)
            put_be(message, response.appendage_length_offset, 2, 0);
        const auto decoded = decode_response(message);
        CHECK(decoded.status == CodecStatus::Ok);
        CHECK(decoded.type == response.type && decoded.raw_message.size() == message.size());
    }

    struct OptionalAppendageCase { char type; std::size_t size; };
    constexpr std::array<OptionalAppendageCase, 8> omitted_appendages{{
        {'C', 18}, {'D', 32}, {'B', 36}, {'J', 29},
        {'P', 13}, {'I', 13}, {'R', 14}, {'Q', 13}
    }};
    for (const auto& response : omitted_appendages) {
        std::vector<std::byte> message(response.size, std::byte{});
        message[0] = static_cast<std::byte>(response.type);
        CHECK(decode_response(message).status == CodecStatus::Ok);
    }

    std::array<std::byte, 15> bad_appendage{};
    bad_appendage[0] = std::byte{'Q'};
    put_be(bad_appendage, 13, 2, 1);
    CHECK(decode_response(bad_appendage).status == CodecStatus::Malformed);
    bad_appendage[0] = std::byte{'?'};
    CHECK(decode_response(bad_appendage).status == CodecStatus::UnsupportedType);
}

void test_glimpse_snapshot_and_live_sequence_handoff() {
    hft::OrderBookConfig config{1, 1'000, 32, 17, 100};
    hft::feed::GlimpseSnapshotBuilder snapshot(config, 17);
    CHECK(snapshot.consume_itch_message(make_add(501, 17, 'B', 50, 100'000)) ==
          hft::feed::GlimpseSnapshotStatus::InProgress);
    CHECK(snapshot.consume_itch_message(make_add(502, 18, 'S', 10, 110'000)) ==
          hft::feed::GlimpseSnapshotStatus::InProgress);
    std::array<std::byte, 21> end_of_snapshot{};
    end_of_snapshot[0] = std::byte{'G'};
    constexpr std::string_view cutoff = "00000000000000000105";
    for (std::size_t i = 0; i < cutoff.size(); ++i)
        end_of_snapshot[i + 1U] = static_cast<std::byte>(cutoff[i]);
    CHECK(snapshot.consume_itch_message(end_of_snapshot) ==
          hft::feed::GlimpseSnapshotStatus::Complete);
    CHECK(snapshot.complete());
    CHECK(snapshot.next_realtime_sequence() == 105);

    hft::OrderBook restored;
    CHECK(snapshot.take_book(restored));
    CHECK(restored.live_orders() == 1);
    const auto book = restored.snapshot();
    CHECK(book.best_bid.present && book.best_bid.price_ticks == 1'000);
    CHECK(book.best_bid.quantity == 50);
    CHECK(snapshot.consume_itch_message(make_add(503, 17, 'S', 1, 100'000)) ==
          hft::feed::GlimpseSnapshotStatus::AlreadyComplete);

    hft::feed::ItchPipeline realtime;
    realtime.start_at(snapshot.next_realtime_sequence());
    EventLog log{};
    auto result = realtime.consume(
        make_packet(103, {make_add(601, 17, 'B', 1, 100'000),
                          make_add(602, 17, 'B', 1, 100'000),
                          make_add(603, 17, 'B', 1, 100'000),
                          make_add(604, 17, 'B', 1, 100'000)}),
        {&log, collect_market_events});
    CHECK(result.status == hft::feed::PipelineStatus::Ok);
    CHECK(result.messages == 2 && result.emitted_events == 2);
    CHECK(log.count == 2);
    CHECK(log.events[0].sequence == 105 && log.events[1].sequence == 106);
    CHECK(realtime.expected_sequence() == 107);
}

void test_pipeline_sequence_overlap_and_sessions() {
    hft::feed::ItchPipeline pipeline;
    EventLog log{};
    const auto sink = hft::feed::EventSink{&log, collect_market_events};
    auto result = pipeline.consume(make_packet(100, {make_add(1, 9, 'B', 1, 100),
                                                     make_add(2, 9, 'S', 2, 110)}), sink);
    CHECK(result.status == hft::feed::PipelineStatus::Ok);
    CHECK(result.messages == 2);
    CHECK(result.emitted_events == 2);
    CHECK(result.expected_sequence == 102);
    CHECK(log.events[0].sequence == 100);
    CHECK(log.events[1].sequence == 101);

    result = pipeline.consume(make_packet(100, {make_add(1, 9, 'B', 1, 100),
                                                make_add(2, 9, 'S', 2, 110)}), sink);
    CHECK(result.status == hft::feed::PipelineStatus::Duplicate);
    CHECK(log.count == 2);

    result = pipeline.consume(make_packet(101, {make_add(2, 9, 'S', 2, 110),
                                                make_add(3, 9, 'B', 3, 120)}), sink);
    CHECK(result.status == hft::feed::PipelineStatus::Ok);
    CHECK(result.messages == 1);
    CHECK(log.count == 3);
    CHECK(hft::normalized_order_payload(log.events[2]).order_id == 3);
    CHECK(log.events[2].sequence == 102);

    result = pipeline.consume(make_packet(104, {make_add(4, 9, 'B', 1, 100)}), sink);
    CHECK(result.status == hft::feed::PipelineStatus::SequenceGap);
    CHECK(result.expected_sequence == 103);
    result = pipeline.consume(make_packet(103, {make_add(5, 9, 'B', 1, 100)}), sink);
    CHECK(result.status == hft::feed::PipelineStatus::Ok);
    result = pipeline.consume(make_packet(104, {make_add(4, 9, 'B', 1, 100)}, "OTHER00001"), sink);
    CHECK(result.status == hft::feed::PipelineStatus::SessionMismatch);
}

void test_pipeline_backpressure_does_not_advance() {
    hft::feed::ItchPipeline pipeline;
    EventLog log{};
    std::vector<std::vector<std::byte>> messages;
    for (std::uint64_t id = 1; id <= 33; ++id)
        messages.push_back(make_add(id, 1, 'B', 1, 1));
    auto result = pipeline.consume(make_packet(5, messages),
                                   {&log, collect_market_events});
    CHECK(result.status == hft::feed::PipelineStatus::OutputFull);
    CHECK(log.count == 0);
    CHECK(!pipeline.initialized());

    const auto retry_packet = make_packet(5, {make_add(34, 1, 'S', 2, 3)});
    result = pipeline.consume(retry_packet, {&log, collect_market_events});
    CHECK(result.status == hft::feed::PipelineStatus::Ok);
    CHECK(log.count == 1);
    CHECK(log.events[0].sequence == 5);
    CHECK(pipeline.expected_sequence() == 6);

    EventLog retry_log{};
    retry_log.accept = false;
    hft::feed::ItchPipeline retry_pipeline;
    result = retry_pipeline.consume(retry_packet, {&retry_log, collect_market_events});
    CHECK(result.status == hft::feed::PipelineStatus::OutputFull);
    CHECK(retry_pipeline.expected_sequence() == 0);
    retry_log.accept = true;
    result = retry_pipeline.consume(retry_packet, {&retry_log, collect_market_events});
    CHECK(result.status == hft::feed::PipelineStatus::Ok);
    CHECK(retry_log.count == 1);
    CHECK(retry_log.events[0].sequence == 5);
    CHECK(retry_pipeline.expected_sequence() == 6);
}

void test_pipeline_malformed_packet_has_no_partial_events() {
    hft::feed::ItchPipeline pipeline;
    EventLog log{};
    const auto malformed = make_packet(50, {make_add(1, 1, 'B', 1, 100),
                                            make_itch_message('A', 35)});
    auto result = pipeline.consume(malformed, {&log, collect_market_events});
    CHECK(result.status == hft::feed::PipelineStatus::MalformedMessage);
    CHECK(log.count == 0);
    CHECK(!pipeline.initialized());

    result = pipeline.consume(make_packet(50, {make_add(2, 1, 'S', 1, 110)}),
                              {&log, collect_market_events});
    CHECK(result.status == hft::feed::PipelineStatus::Ok);
    CHECK(log.count == 1);
}

void test_sbe_header_endian_and_bounds() {
    std::array<std::byte, 12> little{
        std::byte{4}, std::byte{0}, std::byte{5}, std::byte{0},
        std::byte{6}, std::byte{0}, std::byte{7}, std::byte{0},
        std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4}};
    auto decoded = hft::feed::sbe::decode_header(little, hft::feed::sbe::ByteOrder::LittleEndian);
    CHECK(decoded.status == hft::feed::sbe::HeaderStatus::Ok);
    CHECK(decoded.header.block_length == 4);
    CHECK(decoded.header.template_id == 5);
    CHECK(decoded.header.schema_id == 6);
    CHECK(decoded.header.version == 7);

    std::array<std::byte, 10> big{std::byte{0}, std::byte{2}, std::byte{0}, std::byte{3},
                                  std::byte{0}, std::byte{4}, std::byte{0}, std::byte{5},
                                  std::byte{9}, std::byte{8}};
    decoded = hft::feed::sbe::decode_header(big, hft::feed::sbe::ByteOrder::BigEndian);
    CHECK(decoded.status == hft::feed::sbe::HeaderStatus::Ok);
    CHECK(decoded.header.block_length == 2);
    CHECK(decoded.header.template_id == 3);
    CHECK(hft::feed::sbe::decode_header(std::span<const std::byte>(big).first(7),
                                        hft::feed::sbe::ByteOrder::BigEndian).status ==
          hft::feed::sbe::HeaderStatus::TruncatedHeader);
    big[1] = std::byte{4};
    CHECK(hft::feed::sbe::decode_header(big, hft::feed::sbe::ByteOrder::BigEndian).status ==
          hft::feed::sbe::HeaderStatus::TruncatedBody);
}

void test_histogram_percentiles() {
    hft::metrics::LatencyHistogram histogram;
    for (const auto value : {1ULL, 2ULL, 3ULL, 10ULL, 1'000ULL}) histogram.record(value);
    CHECK(histogram.count() == 5);
    CHECK(histogram.percentile(0.0) == 1);
    CHECK(histogram.percentile(0.5) == 3);
    CHECK(histogram.percentile(1.0) == 1'000);
    CHECK(histogram.maximum() == 1'000);
    hft::metrics::LatencyHistogram empty;
    CHECK(empty.percentile(0.99) == 0);
}

void test_counter_clock_nanosecond_conversion() {
    CHECK(hft::metrics::CounterClock::to_nanoseconds(1, 1'000'000'000ULL) == 1);
    CHECK(hft::metrics::CounterClock::to_nanoseconds(1'234, 1'000'000ULL) == 1'234'000);
    CHECK(hft::metrics::CounterClock::to_nanoseconds(42, 0) == 0);
    CHECK(hft::metrics::CounterClock::to_nanoseconds(UINT64_MAX, 1) == UINT64_MAX);
}

void test_coinbase_l2_snapshot_updates_and_recovery() {
    using hft::feed::coinbase::MessageStatus;
    CHECK(hft::feed::coinbase::valid_product_id("BTC-USD"));
    CHECK(!hft::feed::coinbase::valid_product_id("BTC-USD\"}"));
    std::uint64_t decimal{};
    CHECK(hft::feed::coinbase::parse_fixed_decimal("0.00000001", decimal));
    CHECK(decimal == 1);
    CHECK(hft::feed::coinbase::format_fixed_decimal(123'450'000) == "1.2345");
    CHECK(!hft::feed::coinbase::parse_fixed_decimal("1.000000001", decimal));
    CHECK(!hft::feed::coinbase::parse_fixed_decimal("-1", decimal));

    hft::feed::coinbase::Level2Book book("BTC-USD");
    constexpr std::string_view initial_snapshot = R"json(
      {"channel":"l2_data","timestamp":"2026-12-03T17:00:00Z","sequence_num":0,
       "events":[{"type":"snapshot","product_id":"BTC-USD","updates":[
         {"side":"bid","price_level":"100.00","new_quantity":"1.2345"},
         {"side":"offer","price_level":"100.10","new_quantity":"0.25"},
         {"side":"bid","price_level":"99.90","new_quantity":"2"},
         {"side":"offer","price_level":"100.20","new_quantity":"1.5"}
       ]}]}
    )json";
    auto result = book.consume(initial_snapshot);
    CHECK(result.status == MessageStatus::Snapshot);
    CHECK(result.sequence == 0);
    CHECK(result.levels_updated == 4);
    auto state = book.snapshot();
    CHECK(state.synchronized);
    CHECK(state.bid_levels == 2);
    CHECK(state.ask_levels == 2);
    CHECK(state.best_bid.price_units == 10'000'000'000ULL);
    CHECK(state.best_bid.quantity_units == 123'450'000ULL);
    CHECK(state.best_ask.price_units == 10'010'000'000ULL);

    constexpr std::string_view incremental = R"json(
      {"channel":"l2_data","sequence_num":1,"events":[{"type":"update",
       "product_id":"BTC-USD","updates":[
         {"side":"bid","price_level":"100.00","new_quantity":"0"},
         {"side":"bid","price_level":"99.80","new_quantity":"1.5"},
         {"side":"offer","price_level":"100.10","new_quantity":"0"},
         {"side":"offer","price_level":"100.05","new_quantity":"0.3"}
       ]}]}
    )json";
    result = book.consume(incremental);
    CHECK(result.status == MessageStatus::Update);
    CHECK(result.levels_updated == 4);
    state = book.snapshot();
    CHECK(state.best_bid.price_units == 9'990'000'000ULL);
    CHECK(state.best_ask.price_units == 10'005'000'000ULL);
    CHECK(state.updates == 4);

    constexpr std::string_view duplicate = R"json(
      {"channel":"l2_data","sequence_num":1,"events":[{"type":"update",
       "product_id":"BTC-USD","updates":[{"side":"bid","price_level":"98","new_quantity":"9"}]}]}
    )json";
    CHECK(book.consume(duplicate).status == MessageStatus::Ignored);
    CHECK(book.snapshot().best_bid.price_units == 9'990'000'000ULL);

    constexpr std::string_view sequence_jump = R"json(
      {"channel":"l2_data","sequence_num":4,"events":[{"type":"update",
       "product_id":"BTC-USD","updates":[{"side":"bid","price_level":"98","new_quantity":"9"}]}]}
    )json";
    CHECK(book.consume(sequence_jump).status == MessageStatus::Update);
    CHECK(book.snapshot().sequence == 4);
    constexpr std::string_view sequence_regression = R"json(
      {"channel":"l2_data","sequence_num":3,"events":[{"type":"update",
       "product_id":"BTC-USD","updates":[{"side":"bid","price_level":"98","new_quantity":"9"}]}]}
    )json";
    CHECK(book.consume(sequence_regression).status == MessageStatus::SequenceRegression);
    CHECK(!book.snapshot().synchronized);
    CHECK(book.consume(incremental).status == MessageStatus::UpdateBeforeSnapshot);

    constexpr std::string_view other_product = R"json(
      {"channel":"l2_data","sequence_num":5,"events":[{"type":"snapshot",
       "product_id":"ETH-USD","updates":[{"side":"bid","price_level":"1","new_quantity":"1"}]}]}
    )json";
    CHECK(book.consume(other_product).status == MessageStatus::Ignored);
    CHECK(!book.snapshot().synchronized);
    CHECK(book.consume(R"json({"channel":"heartbeats","sequence_num":1,"events":[]})json").status ==
          MessageStatus::Ignored);
    CHECK(book.consume(R"json({"type":"error","message":"subscription rejected"})json").status ==
          MessageStatus::ExchangeError);

    constexpr std::string_view malformed_decimal = R"json(
      {"channel":"l2_data","sequence_num":10,"events":[{"type":"snapshot",
       "product_id":"BTC-USD","updates":[{"side":"bid","price_level":"1","new_quantity":"1.000000001"}]}]}
    )json";
    CHECK(book.consume(malformed_decimal).status == MessageStatus::Malformed);
    CHECK(!book.snapshot().synchronized);
}

void test_coinbase_public_trade_snapshot_updates_and_recovery() {
    using hft::feed::coinbase::MessageStatus;
    hft::feed::coinbase::PublicTradeDecoder decoder("BTC-USD");
    constexpr std::string_view snapshot = R"json(
      {"channel":"market_trades","sequence_num":0,"events":[{"type":"snapshot","trades":[
        {"product_id":"BTC-USD","trade_id":"100","price":"101.25","size":"0.5","time":"2026-12-03T17:00:00Z","side":"BUY"},
        {"product_id":"ETH-USD","trade_id":"900","price":"2000","size":"1","time":"2026-12-03T17:00:00Z","side":"SELL"},
        {"product_id":"BTC-USD","trade_id":"99","price":"101.00","size":"0.25","time":"2026-12-03T16:59:59Z","side":"SELL"}
      ]}]}
    )json";
    auto result = decoder.consume(snapshot);
    CHECK(result.status == MessageStatus::Snapshot);
    CHECK(result.sequence == 0);
    CHECK(result.trades == 2);
    CHECK(result.has_latest_trade);
    CHECK(result.latest_trade.trade_id == 100);
    CHECK(result.latest_trade.price_units == 10'125'000'000ULL);
    CHECK(result.latest_trade.quantity_units == 50'000'000ULL);
    CHECK(result.latest_trade.side == hft::feed::coinbase::TradeSide::Buy);

    constexpr std::string_view update = R"json(
      {"channel":"market_trades","sequence_num":3,"events":[{"type":"update","trades":[
        {"product_id":"BTC-USD","trade_id":"100","price":"101.25","size":"0.5","time":"2026-12-03T17:00:00Z","side":"BUY"},
        {"product_id":"BTC-USD","trade_id":"101","price":"101.50","size":"0.125","time":"2026-12-03T17:00:01Z","side":"SELL"}
      ]}]}
    )json";
    result = decoder.consume(update);
    CHECK(result.status == MessageStatus::Update);
    CHECK(result.sequence == 3);
    CHECK(result.trades == 1);
    CHECK(result.latest_trade.trade_id == 101);
    CHECK(result.latest_trade.side == hft::feed::coinbase::TradeSide::Sell);

    constexpr std::string_view regression = R"json(
      {"channel":"market_trades","sequence_num":2,"events":[{"type":"update","trades":[]}]}
    )json";
    CHECK(decoder.consume(regression).status == MessageStatus::SequenceRegression);
    CHECK(decoder.consume(update).status == MessageStatus::UpdateBeforeSnapshot);
    CHECK(decoder.consume(R"json({"channel":"heartbeats","sequence_num":4,"events":[]})json").status ==
          MessageStatus::Ignored);

    constexpr std::string_view malformed_trade = R"json(
      {"channel":"market_trades","sequence_num":0,"events":[{"type":"snapshot","trades":[
        {"product_id":"BTC-USD","trade_id":"1","price":"1.000000001","size":"1","side":"BUY"}
      ]}]}
    )json";
    CHECK(decoder.consume(malformed_trade).status == MessageStatus::Malformed);
    CHECK(decoder.consume(update).status == MessageStatus::UpdateBeforeSnapshot);
}

void test_spsc_ring_full_and_concurrent_order() {
    hft::SpscRing<std::uint64_t, 2> small;
    std::uint64_t value{};
    CHECK(!small.try_pop(value));
    CHECK(small.try_push(11));
    CHECK(small.try_push(12));
    CHECK(!small.try_push(13));
    CHECK(small.try_pop(value) && value == 11);
    CHECK(small.try_push(13));
    CHECK(small.try_pop(value) && value == 12);
    CHECK(small.try_pop(value) && value == 13);
    CHECK(!small.try_pop(value));
    const std::array<std::uint64_t, 2> batch{21, 22};
    CHECK(small.try_push_batch(batch));
    CHECK(!small.try_push_batch(std::span<const std::uint64_t>(batch).first(1)));
    CHECK(small.try_pop(value) && value == 21);
    CHECK(small.try_pop(value) && value == 22);
    const std::array<std::uint64_t, 3> oversized_batch{31, 32, 33};
    CHECK(!small.try_push_batch(oversized_batch));

    constexpr std::uint64_t count = 250'000;
    hft::SpscRing<std::uint64_t, 1'024> ring;
    std::atomic<bool> order_ok{true};
    std::thread producer([&] {
        for (std::uint64_t next = 1; next <= count; ++next)
            while (!ring.try_push(next)) std::this_thread::yield();
    });
    std::uint64_t expected = 1;
    while (expected <= count) {
        if (!ring.try_pop(value)) {
            std::this_thread::yield();
            continue;
        }
        if (value != expected) order_ok.store(false, std::memory_order_relaxed);
        ++expected;
    }
    producer.join();
    CHECK(order_ok.load(std::memory_order_relaxed));
}

void test_feed_to_single_instrument_mirror_integration() {
    hft::feed::ItchPipeline pipeline;
    EventLog log{};
    const auto sink = hft::feed::EventSink{&log, collect_market_events};
    const std::vector<std::vector<std::byte>> messages{
        make_add(500, 17, 'B', 50, 100'000),
        make_execution('E', 17, 500, 10, 99),
        make_cancel(17, 500, 5),
        make_replace(17, 500, 501, 40, 110'000),
        make_delete(17, 501)};
    auto packet = make_packet(700, messages);
    const auto result = pipeline.consume(packet, sink);
    CHECK(result.status == hft::feed::PipelineStatus::Ok);
    CHECK(log.count == 5);

    hft::OrderBook mirror({1, 2'000, 32, 17, 100});
    for (std::size_t i = 0; i < log.count; ++i) CHECK(mirror.apply_market_event(log.events[i]));
    CHECK(mirror.live_orders() == 0);
}

struct SimCapture {
    std::string data;

    SimCapture() {
        system(0, 'O');
        add(1, make_stock_directory(14, "AAPL"));
        trading(2, 'T');
        system(10, 'Q');
        add(10, make_add(1, 14, 'B', 10, 100'000));
        add(10, make_add(10, 14, 'S', 10, 100'200));
    }

    void add(std::uint64_t ns, std::vector<std::byte> message) {
        put_be(message, 5, 6, ns);
        append_binary_file_record(data, message);
    }

    void system(std::uint64_t ns, char code) {
        auto message = make_itch_message('S', 12);
        message[11] = static_cast<std::byte>(code);
        add(ns, std::move(message));
    }

    void trading(std::uint64_t ns, char code) {
        auto message = make_itch_message('H', 25);
        put_be(message, 1, 2, 14);
        message[19] = static_cast<std::byte>(code);
        add(ns, std::move(message));
    }

    void finish(std::uint64_t ns) {
        system(ns, 'M');
        system(ns + 1U, 'C');
    }
};

struct SimFillLog {
    std::array<hft::sim::Fill, 8> fills{};
    std::size_t count{};

    hft::sim::FillSink sink() noexcept {
        return {this, [](void* context, const hft::sim::Fill& fill) noexcept {
            auto& log = *static_cast<SimFillLog*>(context);
            if (log.count == log.fills.size()) return false;
            log.fills[log.count++] = fill;
            return true;
        }};
    }
};

hft::sim::SimulationConfig sim_config() {
    return {.symbol = "AAPL", .feed_latency_ns = 5, .order_latency_ns = 5,
            .quote_interval_ns = 100, .quote_size = 5, .inventory_limit = 5,
            .maker_rebate_bps = 2, .taker_fee_bps = 3};
}

void test_simulated_fifo_and_accounting() {
    SimCapture fixture;
    fixture.add(20, make_add(2, 14, 'B', 6, 100'000)); // same-ns add arrives ahead
    fixture.add(21, make_add(3, 14, 'B', 10, 100'000));
    fixture.add(22, make_execution('E', 14, 3, 2, 1)); // ahead still positive
    fixture.add(23, make_cancel(14, 3, 1)); // cancel behind leaves priority unchanged
    fixture.add(24, make_cancel(14, 1, 4));
    fixture.add(25, make_execution('E', 14, 1, 6, 2)); // trades ahead
    fixture.add(26, make_replace(14, 2, 4, 6, 100'000)); // replacement joins behind
    fixture.add(27, make_execution('C', 14, 4, 2, 3, 100'000, 'N'));
    fixture.add(28, make_execution('E', 14, 3, 3, 4));
    fixture.add(29, make_execution('E', 14, 4, 4, 5));
    fixture.trading(30, 'H');
    fixture.add(31, make_add(11, 14, 'S', 10, 100'200));
    fixture.add(32, make_execution('E', 14, 11, 5, 6)); // halt cancels remaining ask
    fixture.finish(35);

    std::istringstream input(fixture.data);
    SimFillLog log{};
    const auto result = hft::sim::simulate_itch(input, sim_config(), log.sink());
    CHECK(result.error == nullptr);
    CHECK(result.replay.status == hft::feed::ItchReplayStatus::Complete);
    CHECK(result.posted == 2 && result.cancelled == 1);
    CHECK(result.max_shares_ahead == 16);
    CHECK(result.shares_ahead_cancelled == 10 && result.shares_ahead_executed == 6);
    CHECK(result.maker_fills == 2 && result.maker_shares == 5 && result.taker_fills == 0);
    CHECK(result.inventory == 5 && result.peak_abs_inventory == 5);
    CHECK(log.count == 2);
    CHECK(log.fills[0].public_order_id == 3 && log.fills[0].shares == 3);
    CHECK(log.fills[0].signal_ns == 10 && log.fills[0].arrival_ns == 20 && log.fills[0].fill_ns == 28);
    CHECK(log.fills[1].public_order_id == 4 && log.fills[1].shares == 2);
    CHECK(std::abs(result.gross_marked_pnl - 0.05L) < 1e-9L);
    CHECK(std::abs(result.maker_rebates - 0.01L) < 1e-9L);
    CHECK(std::abs(result.net_marked_pnl - 0.06L) < 1e-9L);
}

void test_simulated_latency_and_taker_fees() {
    SimCapture fixture;
    fixture.add(16, make_delete(14, 10));
    fixture.add(16, make_delete(14, 1));
    fixture.add(16, make_add(20, 14, 'S', 3, 99'900));
    fixture.add(16, make_add(21, 14, 'B', 5, 99'800));
    fixture.finish(40);
    auto config = sim_config();
    std::istringstream passive(fixture.data);
    const auto rejected = hft::sim::simulate_itch(passive, config);
    CHECK(rejected.error == nullptr && rejected.crossing_rejections == 1);
    CHECK(rejected.maker_fills == 0 && rejected.taker_fills == 0);

    std::istringstream crossing(fixture.data);
    SimFillLog log{};
    config.take_on_cross = true;
    const auto taken = hft::sim::simulate_itch(crossing, config, log.sink());
    CHECK(taken.error == nullptr && taken.taker_fills == 1 && taken.taker_shares == 3);
    CHECK(log.count == 1 && !log.fills[0].maker && log.fills[0].price4 == 99'900);
    CHECK(log.fills[0].signal_ns == 10 && log.fills[0].fill_ns == 20);
    CHECK(std::abs(taken.taker_fees - 0.008991L) < 1e-9L);
    CHECK(std::abs(taken.net_marked_pnl - (-0.023991L)) < 1e-9L);

    std::istringstream fast(fixture.data);
    config.feed_latency_ns = 0;
    config.order_latency_ns = 0;
    const auto without_latency = hft::sim::simulate_itch(fast, config);
    CHECK(without_latency.error == nullptr && without_latency.taker_fills == 0);
}

void test_simulated_cancel_arrival() {
    SimCapture fixture;
    fixture.add(21, make_delete(14, 1));
    fixture.add(22, make_add(2, 14, 'B', 10, 100'000));
    fixture.add(40, make_add(3, 14, 'B', 10, 100'100));
    fixture.add(47, make_execution('E', 14, 2, 2, 1));
    fixture.add(50, make_execution('E', 14, 2, 1, 2)); // tied execution precedes the cancel
    fixture.add(51, make_execution('E', 14, 2, 5, 3));
    fixture.finish(70);

    auto config = sim_config();
    config.quote_interval_ns = 30;
    std::istringstream input(fixture.data);
    SimFillLog log{};
    const auto result = hft::sim::simulate_itch(input, config, log.sink());
    CHECK(result.error == nullptr);
    CHECK(log.count == 2 && result.maker_shares == 3);
    CHECK(log.fills[0].fill_ns == 47 && log.fills[1].fill_ns == 50);
    CHECK(result.posted == 3 && result.cancelled == 3);
}

void test_research_bbo_export_and_policy() {
    SimCapture fixture;
    fixture.add(21, make_delete(14, 1));
    fixture.add(22, make_add(2, 14, 'B', 10, 100'000));
    fixture.add(25, make_add(3, 14, 'B', 10, 100'000));
    fixture.add(27, make_delete(14, 2));
    fixture.add(30, make_execution('E', 14, 3, 5, 5));
    fixture.trading(35, 'H');
    fixture.add(36, make_add(20, 14, 'S', 8, 100'200));
    fixture.trading(40, 'T');
    fixture.finish(50);

    std::istringstream archive(fixture.data);
    std::ostringstream csv;
    const auto bbo = hft::research::export_itch_bbo(archive, "AAPL", csv);
    CHECK(bbo.replay.status == hft::feed::ItchReplayStatus::Complete);
    CHECK(bbo.error == nullptr && bbo.segments == 3 && bbo.rows == 6);
    CHECK(csv.str().find("6,10,1,100000,10,100200,10\n") != std::string::npos);
    CHECK(csv.str().find("8,22,2,100000,10,100200,10\n") != std::string::npos);
    CHECK(csv.str().find("14,40,3,100000,5,100200,18\n") != std::string::npos);

    constexpr std::string_view header =
        "record,timestamp_ns,bid_price4,ask_price4,fair_price4,variance_usd2_per_s\n";
    std::istringstream signal_csv(std::string(header) + "8,22,100000,100200,100100,0.0001\n");
    hft::research::ResearchQuotes research(signal_csv, {});
    std::istringstream historical(fixture.data);
    auto config = sim_config();
    config.feed_latency_ns = 1;
    config.order_latency_ns = 1;
    config.quote_interval_ns = 1;
    const auto result = hft::sim::simulate_itch(historical, config, {}, research.policy());
    CHECK(result.error == nullptr && research.finish() && research.used() == 1);
    CHECK(result.posted == 2 && result.max_shares_ahead == 10);
    CHECK(result.taker_fills == 0);

    std::istringstream wrong_csv(std::string(header) + "8,22,99900,100200,100100,0.0001\n");
    hft::research::ResearchQuotes wrong(wrong_csv, {});
    std::istringstream same_archive(fixture.data);
    const auto rejected = hft::sim::simulate_itch(same_archive, config, {}, wrong.policy());
    CHECK(rejected.error != nullptr && wrong.error() != nullptr);
}

void test_avellaneda_stoikov_inventory_and_ticks() {
    const hft::research::QuoteConfig config{.kappa = 101};
    hft::sim::QuotePrices neutral{}, long_position{}, short_position{};
    hft::sim::QuoteObservation observation{1, 9, 100'000, 100'200, 0};
    CHECK(hft::research::avellaneda_stoikov(config, observation, 100'100, 0.01, neutral));
    observation.inventory = 10;
    CHECK(hft::research::avellaneda_stoikov(config, observation, 100'100, 0.01, long_position));
    observation.inventory = -10;
    CHECK(hft::research::avellaneda_stoikov(config, observation, 100'100, 0.01, short_position));
    CHECK(neutral.bid_price4 == 100'000 && neutral.ask_price4 == 100'200);
    CHECK(long_position.bid_price4 == 99'900 && long_position.ask_price4 == neutral.ask_price4);
    CHECK(short_position.bid_price4 == neutral.bid_price4 && short_position.ask_price4 == 100'300);
    CHECK(!hft::research::avellaneda_stoikov(config, observation, 100'100, -1, neutral));
}

void test_symbol_extraction_and_exclusive_simulation_end() {
    SimCapture fixture;
    fixture.add(16, make_add(2, 14, 'B', 2, 100'000));
    fixture.add(17, make_stock_directory(15, "OTHER"));
    fixture.add(18, make_add(50, 15, 'B', 10, 100'100));
    fixture.add(27, make_add(3, 14, 'B', 10, 100'000));
    fixture.add(28, make_delete(14, 1));
    fixture.add(29, make_delete(14, 2));
    fixture.add(30, make_execution('E', 14, 3, 2, 1));
    fixture.add(31, make_execution('E', 14, 3, 3, 2));
    fixture.add(32, make_add(99, 14, 'B', 20, 100'100)); // ignored for the ending mark
    fixture.finish(40);

    std::istringstream original(fixture.data);
    std::ostringstream binary;
    const auto filtered = hft::feed::extract_itch_symbol(original, binary, "AAPL");
    CHECK(filtered.status == hft::feed::ItchReplayStatus::Complete && filtered.stock_locate == 14);
    std::istringstream compact(binary.str());
    const auto validated = hft::feed::replay_itch_binary_file(compact, {.symbol = "AAPL", .compact_prices = true});
    CHECK(validated.status == hft::feed::ItchReplayStatus::Complete);
    CHECK(validated.messages + 2 == filtered.messages && validated.book_events == filtered.book_events);

    std::istringstream input(binary.str());
    auto config = sim_config();
    config.window_start_ns = 16;
    config.window_end_ns = 31;
    SimFillLog log{};
    const auto result = hft::sim::simulate_itch(input, config, log.sink());
    CHECK(result.error == nullptr && result.replay.status == hft::feed::ItchReplayStatus::Complete);
    CHECK(log.count == 1 && log.fills[0].signal_ns == 16 && log.fills[0].fill_ns == 30);
    CHECK(result.maker_shares == 2 && result.mark_price4_twice == 200'200);
}

void test_book_move_adopts_profile_arena() {
    std::array<std::byte, 8192> source_storage{};
    std::array<std::byte, 8192> destination_storage{};
    std::pmr::monotonic_buffer_resource source_memory(source_storage.data(), source_storage.size(),
                                                      std::pmr::null_memory_resource());
    std::pmr::monotonic_buffer_resource destination_memory(
        destination_storage.data(), destination_storage.size(), std::pmr::null_memory_resource());
    hft::OrderBook source({1, 64, 16}, &source_memory);
    hft::OrderBook destination({1, 64, 16}, &destination_memory);
    const hft::Command add{.order_id = 1, .quantity = 7, .price_ticks = 32};
    CHECK(source.submit(add).status == hft::OrderStatus::Accepted);
    destination = std::move(source);
    destination_memory.release();
    CHECK(destination.snapshot().best_bid.quantity == 7);
    const hft::Command cancel{.order_id = 1, .kind = hft::CommandKind::Cancel};
    CHECK(destination.submit(cancel).status == hft::OrderStatus::Cancelled);
    CHECK(destination.live_orders() == 0);
}

void run_test(std::string_view name, void (*test)()) {
    const int before = failures;
    test();
    std::cout << (failures == before ? "PASS " : "FAIL ") << name << '\n';
}

} // namespace

int main() {
    run_test("Nasdaq BinaryFILE streaming and truncation checks", test_nasdaq_binary_file_reader);
    run_test("Nasdaq ITCH BinaryFILE replay and book reconstruction", test_nasdaq_itch_binaryfile_replay);
    run_test("Nasdaq ITCH compact replay preserves exact prices", test_nasdaq_itch_compact_prices);
    run_test("Nasdaq ITCH replay isolates interleaved symbol books", test_nasdaq_itch_multiple_books);
    run_test("simulated FIFO, partial fills, halts, and rebates", test_simulated_fifo_and_accounting);
    run_test("simulated stale quotes, post-only rejects, and taker fees", test_simulated_latency_and_taker_fees);
    run_test("simulated cancel latency and timestamp ties", test_simulated_cancel_arrival);
    run_test("regular-hours BBO export and archive-aligned research quotes", test_research_bbo_export_and_policy);
    run_test("Avellaneda–Stoikov inventory skew and ticks", test_avellaneda_stoikov_inventory_and_ticks);
    run_test("single-symbol archive integrity and exclusive simulation end", test_symbol_extraction_and_exclusive_simulation_end);
    run_test("book move adopts the profiling arena", test_book_move_adopts_profile_arena);
    run_test("price bitmap boundaries and hierarchy", test_price_bitmap_boundaries);
    run_test("price-time priority and partial fills", test_order_book_price_time_and_partial_fills);
    run_test("cancel, replace priority, and IOC", test_order_book_cancel_replace_and_ioc);
    run_test("errors, capacity, and quantity overflow", test_order_book_errors_capacity_and_overflow);
    run_test("deterministic randomized order lifecycle", test_order_book_deterministic_randomized_lifecycle);
    run_test("market-by-order mirror lifecycle", test_market_book_lifecycle);
    run_test("ITCH order message layouts", test_itch_decoder_messages);
    run_test("all 23 ITCH 5.0 messages through the pipeline", test_itch_dispatches_all_v5_message_types);
    run_test("64-bit integer price range", test_order_book_supports_wide_integer_prices);
    run_test("matching hot path performs no allocations", test_order_book_hot_path_does_not_allocate);
    run_test("MoldUDP64 framing and request codec", test_mold_packet_and_request_codec);
    run_test("SoupBinTCP logical packet codec", test_soupbintcp_packet_codec);
    run_test("Nasdaq OUCH 5.0 enter/replace/cancel and response codec",
             test_ouch5_wire_codec);
    run_test("all documented OUCH 5.0 host response layouts",
             test_ouch5_full_host_response_coverage);
    run_test("authenticated Nasdaq NTF mock login, guarded IOC, report, and heartbeat",
             test_nasdaq_ntf_mock_session_and_safe_ioc);
    run_test("GLIMPSE snapshot restore and live sequence handoff",
             test_glimpse_snapshot_and_live_sequence_handoff);
    run_test("feed sequencing, overlap, and sessions", test_pipeline_sequence_overlap_and_sessions);
    run_test("feed backpressure behavior", test_pipeline_backpressure_does_not_advance);
    run_test("malformed packet emits no partial events",
             test_pipeline_malformed_packet_has_no_partial_events);
    run_test("SBE byte order and bounds", test_sbe_header_endian_and_bounds);
    run_test("latency histogram percentiles", test_histogram_percentiles);
    run_test("counter clock nanosecond conversion", test_counter_clock_nanosecond_conversion);
    run_test("Coinbase Level 2 snapshots, updates, and resync", test_coinbase_l2_snapshot_updates_and_recovery);
    run_test("Coinbase public trades, deduplication, and resync", test_coinbase_public_trade_snapshot_updates_and_recovery);
    run_test("SPSC capacity and concurrent ordering", test_spsc_ring_full_and_concurrent_order);
    run_test("ITCH feed to market-book integration", test_feed_to_single_instrument_mirror_integration);
    std::cout << "assertions=" << assertions << " failures=" << failures << '\n';
    return failures == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}
