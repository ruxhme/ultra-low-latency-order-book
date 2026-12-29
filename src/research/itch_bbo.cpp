#include "hft/research/itch_bbo.hpp"

#include "hft/feed/itch.hpp"

#include <algorithm>

namespace hft::research {
namespace {

struct Exporter {
    std::ostream& csv;
    BboExportResult result{};
    std::uint64_t timestamp{};
    bool hours{};
    bool opened{};
    bool closed{};
    bool trading{};
    bool contiguous{};

    static bool observe(void* context, std::uint64_t record, std::span<const std::byte> wire,
                        const BookSnapshot& book) noexcept {
        auto& exporter = *static_cast<Exporter*>(context);
        try {
            return exporter.consume(record, feed::itch::decode(wire).event, book);
        } catch (...) {
            exporter.result.error = "BBO output failed";
            return false;
        }
    }

    bool consume(std::uint64_t record, const MarketEvent& event, const BookSnapshot& book) {
        timestamp = std::max(timestamp, event.timestamp_ns);
        if (event.message_type == 'S') {
            if (event.payload[0] == std::byte{'Q'}) hours = opened = true;
            if (event.payload[0] == std::byte{'M'}) {
                closed = hours;
                hours = false;
            }
        } else if (event.message_type == 'H') {
            trading = event.payload[8] == std::byte{'T'};
        }
        const auto& bid = book.best_bid;
        const auto& ask = book.best_ask;
        if (!hours || !trading || !bid.present || !ask.present || bid.price_ticks >= ask.price_ticks) {
            contiguous = false;
            return true;
        }
        if (!contiguous) {
            ++result.segments;
            contiguous = true;
        }
        csv << record << ',' << timestamp << ',' << result.segments << ','
            << bid.price_ticks << ',' << bid.quantity << ',' << ask.price_ticks << ',' << ask.quantity << '\n';
        ++result.rows;
        if (csv) return true;
        result.error = "BBO output failed";
        return false;
    }
};

} // namespace

BboExportResult export_itch_bbo(std::istream& archive, std::string_view symbol, std::ostream& csv) {
    Exporter exporter{csv};
    csv << "record,timestamp_ns,segment,bid_price4,bid_shares,ask_price4,ask_shares\n";
    const feed::ItchReplayConfig config{.symbol = symbol, .compact_prices = true};
    exporter.result.replay = feed::replay_itch_binary_file(archive, config,
                                                           {&exporter, Exporter::observe, true});
    if (exporter.result.replay.status == feed::ItchReplayStatus::Complete &&
        (!exporter.opened || !exporter.closed || exporter.result.rows == 0))
        exporter.result.error = "archive has no complete active BBO session";
    return exporter.result;
}

} // namespace hft::research
