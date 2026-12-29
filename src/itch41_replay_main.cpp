#include "hft/feed/itch41.hpp"
#include "feed/sparse_replay_book.hpp"

#include <charconv>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <system_error>
#include <vector>

namespace {

using namespace hft;
using namespace hft::feed;

struct Book {
    explicit Book(std::string_view ticker) : symbol(ticker) {}

    std::string_view symbol;
    detail::SparseReplayBook orders{UINT32_MAX - 1U, false};
    bool seen{};
};

struct Replay {
    itch41::Decoder decoder;
    std::vector<Book> books;
    std::unordered_map<std::string_view, std::size_t> by_symbol;
    std::unordered_map<std::uint64_t, std::size_t> owners;
    std::uint64_t start_ns{};
    std::uint64_t end_ns{};
    std::uint64_t record{};
    bool opened{};
    bool closed{};
    std::string error;

    void emit(const Book& book, const MarketEvent& event, int type, std::uint64_t id,
              std::uint64_t qty, std::uint32_t price, Side side) const {
        if (event.timestamp_ns < start_ns || event.timestamp_ns >= end_ns) return;
        std::cout << book.symbol << ',' << record << ',' << event.timestamp_ns << ',' << type
                  << ',' << id << ',' << qty << ',' << price << ',' << (side == Side::Buy ? 1 : -1);
        const auto depth = book.orders.depth();
        for (std::size_t rank = 0; rank < depth.asks.size(); ++rank) {
            const auto& ask = depth.asks[rank];
            const auto& bid = depth.bids[rank];
            std::cout << ',' << ask.price_ticks << ',' << ask.quantity
                      << ',' << bid.price_ticks << ',' << bid.quantity;
        }
        std::cout << '\n';
        if (!std::cout) throw std::runtime_error("depth output write failed");
    }

    void apply(Book& book, const MarketEvent& event) const {
        if (!book.orders.apply(event)) throw std::runtime_error("inconsistent selected book");
    }

    void add(std::size_t index, MarketEvent event, const MarketOrderPayload& order) {
        if (!owners.emplace(order.order_id, index).second)
            throw std::runtime_error("duplicate live order reference");
        event.kind = MarketEventKind::Add;
        set_normalized_order_payload(event, order);
        auto& book = books[index];
        apply(book, event);
        emit(book, event, 1, order.order_id, order.quantity, order.price_units, order.side);
    }

    void mutate(std::size_t index, MarketEvent event, MarketOrderPayload order) {
        auto& book = books[index];
        const bool replace = event.kind == MarketEventKind::Replace;
        const auto id = replace ? order.target_order_id : order.order_id;
        const auto old = book.orders.find(id);
        if (!old) throw std::runtime_error("missing selected order reference");
        if (replace || event.kind == MarketEventKind::Delete) {
            // LOBSTER represents a replacement as a delete followed by an add.
            auto deletion = event;
            deletion.kind = MarketEventKind::Delete;
            set_normalized_order_payload(deletion, *old);
            apply(book, deletion);
            owners.erase(id);
            emit(book, event, 3, id, old->quantity, old->price_units, old->side);
            if (replace) {
                order.side = old->side;
                add(index, event, order);
            }
            return;
        }
        apply(book, event);
        if (order.quantity == old->quantity) owners.erase(id);
        const int type = event.kind == MarketEventKind::Cancel ? 2 : 4;
        emit(book, event, type, id, order.quantity, old->price_units, old->side);
    }

    void read(std::span<const std::byte> payload) {
        ++record;
        const auto message = decoder.decode(payload);
        if (!message) throw std::runtime_error("malformed or unsupported ITCH 4.1 record");
        const auto& event = message->event;
        if (closed) throw std::runtime_error("record follows ITCH End of Messages");
        if (event.message_type == 'T') return;
        if (!opened) {
            if (event.message_type != 'S' || message->code != 'O')
                throw std::runtime_error("missing ITCH Start of Messages");
            opened = true;
            return;
        }
        if (event.message_type == 'S') {
            if (message->code == 'O') throw std::runtime_error("duplicate Start of Messages");
            closed = message->code == 'C';
            return;
        }
        if (!message->symbol.empty()) {
            const auto selected = by_symbol.find(message->symbol);
            if (selected == by_symbol.end()) return;
            const auto index = selected->second;
            auto& book = books[index];
            if (event.message_type == 'R') book.seen = true;
            if (event.kind == MarketEventKind::Add) {
                if (!book.seen) throw std::runtime_error("Add precedes Stock Directory");
                add(index, event, normalized_order_payload(event));
            }
            if (event.message_type == 'P')
                emit(book, event, 5, message->trade_order_id, message->trade_quantity,
                     message->trade_price, message->trade_side);
            return;
        }

        if (event.kind == MarketEventKind::Administrative || event.kind == MarketEventKind::Trade)
            return;
        const auto order = normalized_order_payload(event);
        const auto id = event.kind == MarketEventKind::Replace ? order.target_order_id : order.order_id;
        const auto owner = owners.find(id);
        if (owner != owners.end()) mutate(owner->second, event, order);
    }
};

bool on_record(void* context, std::span<const std::byte> payload) noexcept {
    auto& replay = *static_cast<Replay*>(context);
    try {
        replay.read(payload);
        return true;
    } catch (const std::exception& error) {
        try {
            replay.error = error.what();
        } catch (...) {
            // HandlerStopped still prevents a successful result.
        }
        return false;
    }
}

std::uint64_t parse_ns(std::string_view value) {
    std::uint64_t result{};
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
    if (error != std::errc{} || end != value.data() + value.size() || result > 86'400'000'000'000ULL)
        throw std::invalid_argument("window must be integer nanoseconds since midnight");
    return result;
}

void run(int argc, char** argv) {
    if (argc < 5) throw std::invalid_argument(
        "usage: hft_itch41_replay <BinaryFILE|-> <start-ns> <end-ns> <symbol> [symbol ...]");
    Replay replay;
    replay.start_ns = parse_ns(argv[2]);
    replay.end_ns = parse_ns(argv[3]);
    if (replay.start_ns >= replay.end_ns) throw std::invalid_argument("invalid window");
    replay.books.reserve(static_cast<std::size_t>(argc - 4));
    for (int i = 4; i < argc; ++i) {
        const std::string_view symbol = argv[i];
        if (symbol.empty() || symbol.size() > 8 ||
            symbol.find_first_of(",\r\n ") != std::string_view::npos ||
            !replay.by_symbol.emplace(symbol, replay.books.size()).second)
            throw std::invalid_argument("invalid or duplicate symbol");
        replay.books.emplace_back(symbol);
    }
    std::ifstream file;
    std::istream* input = &std::cin;
    if (std::string_view(argv[1]) != "-") {
        file.open(argv[1], std::ios::binary);
        if (!file) throw std::runtime_error("could not open archive");
        input = &file;
    }

    const auto result = read_binary_file_buffered(*input, on_record, &replay);
    if (result.status != BinaryFileStatus::EndOfSession &&
        result.status != BinaryFileStatus::MissingEndOfSession) {
        throw std::runtime_error("BinaryFILE stopped at record " + std::to_string(replay.record) +
                                 ", byte " + std::to_string(result.bytes_read) +
                                 " (status " + std::to_string(static_cast<int>(result.status)) +
                                 "): " + replay.error);
    }
    if (!replay.closed) throw std::runtime_error("missing ITCH End of Messages");
    for (const auto& book : replay.books)
        if (!book.seen) throw std::runtime_error("symbol absent from archive: " + std::string(book.symbol));
    std::cout.flush();
    if (!std::cout) throw std::runtime_error("depth output write failed");
    std::cerr << "itch41_records=" << result.messages << " bytes=" << result.bytes_read << '\n';
}

} // namespace

int main(int argc, char** argv) {
    std::ios_base::sync_with_stdio(false);
    std::cin.tie(nullptr);
    try {
        run(argc, argv);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
