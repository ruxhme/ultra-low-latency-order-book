#include "hft/net/coinbase_websocket.hpp"

#include "hft/feed/coinbase_l2.hpp"
#include "hft/metrics/clock.hpp"
#include "hft/metrics/histogram.hpp"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/ssl/host_name_verification.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>

#include <openssl/ssl.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

namespace hft::net {
namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = asio::ip::tcp;
using TlsWebSocket = websocket::stream<beast::ssl_stream<beast::tcp_stream>>;

constexpr std::string_view websocket_host = "advanced-trade-ws.coinbase.com";
constexpr std::size_t maximum_message_bytes = 16U * 1024U * 1024U;

volatile std::sig_atomic_t stop_requested = 0;

void handle_feed_signal(int) { stop_requested = 1; }

struct RuntimeStats {
    std::uint64_t connections{};
    std::uint64_t websocket_messages{};
    std::uint64_t level_update_messages{};
    std::uint64_t level_updates{};
    std::uint64_t trade_snapshot_count{};
    std::uint64_t live_trades{};
    std::uint64_t snapshots{};
    std::uint64_t reconnects{};
    std::uint64_t bytes_received{};
    feed::coinbase::PublicTrade latest_trade{};
    bool has_latest_trade{};
};

enum class StreamResult : std::uint8_t { Stopped, Disconnected, FeedError };

[[nodiscard]] bool should_stop(std::chrono::steady_clock::time_point start,
                               std::uint64_t duration_seconds) noexcept {
    return stop_requested != 0 || (duration_seconds != 0 &&
        std::chrono::steady_clock::now() - start >=
            std::chrono::seconds(static_cast<std::int64_t>(duration_seconds)));
}

[[nodiscard]] std::string subscription(std::string_view channel,
                                       std::string_view product_id) {
    std::string message = "{\"type\":\"subscribe\",\"channel\":\"";
    message.append(channel);
    message += "\"";
    if (!product_id.empty()) {
        message += ",\"product_ids\":[\"";
        message.append(product_id);
        message += "\"]";
    }
    message += "}";
    return message;
}

void print_top_of_book(std::string_view label,
                       const feed::coinbase::DepthSnapshot& snapshot) {
    std::cout << label << " sequence=" << snapshot.sequence
              << " bid_levels=" << snapshot.bid_levels
              << " ask_levels=" << snapshot.ask_levels;
    if (snapshot.best_bid.present)
        std::cout << " best_bid=" << feed::coinbase::format_fixed_decimal(
                                      snapshot.best_bid.price_units)
                  << 'x' << feed::coinbase::format_fixed_decimal(
                                      snapshot.best_bid.quantity_units);
    if (snapshot.best_ask.present)
        std::cout << " best_ask=" << feed::coinbase::format_fixed_decimal(
                                      snapshot.best_ask.price_units)
                  << 'x' << feed::coinbase::format_fixed_decimal(
                                      snapshot.best_ask.quantity_units);
    std::cout << '\n';
}

[[nodiscard]] StreamResult consume_stream(TlsWebSocket& socket,
                                          feed::coinbase::Level2Book& book,
                                          feed::coinbase::PublicTradeDecoder& trade_decoder,
                                          RuntimeStats& stats,
                                          std::chrono::steady_clock::time_point start,
                                          std::uint64_t duration_seconds,
                                          std::uint64_t counter_hz) {
    socket.write(asio::buffer(subscription("level2", book.product_id())));
    socket.write(asio::buffer(subscription("heartbeats", {})));
    socket.write(asio::buffer(subscription("market_trades", book.product_id())));

    beast::flat_buffer buffer;
    hft::metrics::LatencyHistogram update_decode_latency;
    hft::metrics::LatencyHistogram trade_decode_latency;
    auto last_status = std::chrono::steady_clock::now();
    std::uint64_t messages_since_status = 0;
    std::uint64_t level_updates_since_status = 0;
    std::uint64_t trades_since_status = 0;
    while (!should_stop(start, duration_seconds)) {
        buffer.consume(buffer.size());
        boost::system::error_code error;
        socket.read(buffer, error);
        if (error) {
            if (stop_requested != 0) return StreamResult::Stopped;
            std::cerr << "WebSocket read ended: " << error.message() << '\n';
            return StreamResult::Disconnected;
        }

        if (!socket.got_text()) {
            std::cerr << "unexpected binary WebSocket message\n";
            return StreamResult::FeedError;
        }
        if (buffer.size() > maximum_message_bytes) {
            std::cerr << "WebSocket message exceeded configured 16 MiB safety limit\n";
            return StreamResult::FeedError;
        }

        const auto json = beast::buffers_to_string(buffer.data());
        stats.bytes_received += json.size();
        ++stats.websocket_messages;
        const auto decode_start = hft::metrics::CounterClock::now();
        const auto previous_book_sequence = book.snapshot().sequence;
        const auto result = book.consume(json);
        const auto decode_ticks = hft::metrics::CounterClock::now() - decode_start;
        if (result.status == feed::coinbase::MessageStatus::Snapshot) {
            ++stats.snapshots;
            print_top_of_book("snapshot", book.snapshot());
            std::cout << "snapshot_decode_apply_ns="
                      << hft::metrics::CounterClock::to_nanoseconds(decode_ticks, counter_hz)
                      << '\n';
            last_status = std::chrono::steady_clock::now();
            messages_since_status = 0;
        } else if (result.status == feed::coinbase::MessageStatus::Update) {
            ++stats.level_update_messages;
            ++messages_since_status;
            stats.level_updates += result.levels_updated;
            level_updates_since_status += result.levels_updated;
            update_decode_latency.record(decode_ticks);
            const auto status_now = std::chrono::steady_clock::now();
            if (status_now - last_status >= std::chrono::seconds(1)) {
                const auto snapshot = book.snapshot();
                const auto interval_seconds = std::chrono::duration<double>(
                    status_now - last_status).count();
                const auto to_ns = [counter_hz](std::uint64_t ticks) {
                    return hft::metrics::CounterClock::to_nanoseconds(ticks, counter_hz);
                };
                std::cout << "live product=" << book.product_id()
                          << " sequence=" << snapshot.sequence
                          << " updates=" << snapshot.updates
                          << " update_messages_per_s="
                          << static_cast<double>(messages_since_status) / interval_seconds
                          << " level_updates_per_s="
                          << static_cast<double>(level_updates_since_status) / interval_seconds
                          << " public_trades_per_s="
                          << static_cast<double>(trades_since_status) / interval_seconds
                          << " decode_apply_p50_ns=" << to_ns(update_decode_latency.percentile(0.50))
                          << " decode_apply_p99_ns=" << to_ns(update_decode_latency.percentile(0.99));
                if (trade_decode_latency.count() != 0)
                    std::cout << " trade_decode_p99_ns="
                              << to_ns(trade_decode_latency.percentile(0.99));
                if (snapshot.best_bid.present)
                    std::cout << " best_bid=" << feed::coinbase::format_fixed_decimal(
                                                  snapshot.best_bid.price_units)
                              << 'x' << feed::coinbase::format_fixed_decimal(
                                                  snapshot.best_bid.quantity_units);
                if (snapshot.best_ask.present)
                    std::cout << " best_ask=" << feed::coinbase::format_fixed_decimal(
                                                  snapshot.best_ask.price_units)
                              << 'x' << feed::coinbase::format_fixed_decimal(
                                                  snapshot.best_ask.quantity_units);
                std::cout << '\n';
                messages_since_status = 0;
                level_updates_since_status = 0;
                trades_since_status = 0;
                last_status = status_now;
            }
        } else if (result.status == feed::coinbase::MessageStatus::Ignored) {
            const auto trade_start = hft::metrics::CounterClock::now();
            const auto trade_result = trade_decoder.consume(json);
            const auto trade_ticks = hft::metrics::CounterClock::now() - trade_start;
            if (trade_result.status == feed::coinbase::MessageStatus::Snapshot) {
                stats.trade_snapshot_count += trade_result.trades;
                if (trade_result.has_latest_trade) {
                    stats.latest_trade = trade_result.latest_trade;
                    stats.has_latest_trade = true;
                    const auto side = stats.latest_trade.side == feed::coinbase::TradeSide::Buy
                        ? "BUY" : "SELL";
                    std::cout << "market_trades_snapshot trades=" << trade_result.trades
                              << " latest_trade_id=" << stats.latest_trade.trade_id
                              << " price=" << feed::coinbase::format_fixed_decimal(
                                                  stats.latest_trade.price_units)
                              << " size=" << feed::coinbase::format_fixed_decimal(
                                                  stats.latest_trade.quantity_units)
                              << " side=" << side << '\n';
                }
            } else if (trade_result.status == feed::coinbase::MessageStatus::Update) {
                stats.live_trades += trade_result.trades;
                trades_since_status += trade_result.trades;
                if (trade_result.has_latest_trade) {
                    stats.latest_trade = trade_result.latest_trade;
                    stats.has_latest_trade = true;
                }
                trade_decode_latency.record(trade_ticks);
            } else if (trade_result.status == feed::coinbase::MessageStatus::Malformed ||
                       trade_result.status == feed::coinbase::MessageStatus::UpdateBeforeSnapshot ||
                       trade_result.status == feed::coinbase::MessageStatus::SequenceRegression) {
                std::cerr << "public trade stream lost synchronization; reconnecting\n";
                return StreamResult::Disconnected;
            }
        } else if (result.status == feed::coinbase::MessageStatus::SequenceRegression ||
                   result.status == feed::coinbase::MessageStatus::UpdateBeforeSnapshot ||
                   result.status == feed::coinbase::MessageStatus::Malformed) {
            std::cerr << "L2 stream lost synchronization (status "
                      << static_cast<unsigned>(result.status)
                      << ", previous_sequence=" << previous_book_sequence
                      << ", received_sequence=" << result.sequence
                      << "); reconnecting for a fresh snapshot\n";
            return StreamResult::Disconnected;
        } else if (result.status == feed::coinbase::MessageStatus::ExchangeError) {
            std::cerr << "exchange rejected or closed the market-data subscription\n";
            return StreamResult::FeedError;
        }
    }
    return StreamResult::Stopped;
}

[[nodiscard]] StreamResult run_session(feed::coinbase::Level2Book& book,
                                       feed::coinbase::PublicTradeDecoder& trade_decoder,
                                       RuntimeStats& stats,
                                       std::chrono::steady_clock::time_point start,
                                       std::uint64_t duration_seconds,
                                       std::uint64_t counter_hz) {
    asio::io_context context;
    asio::ssl::context tls(asio::ssl::context::tls_client);
    tls.set_default_verify_paths();
    tcp::resolver resolver(context);
    TlsWebSocket socket(context, tls);
    socket.next_layer().set_verify_mode(asio::ssl::verify_peer);
    socket.next_layer().set_verify_callback(
        asio::ssl::host_name_verification(std::string(websocket_host)));

    if (SSL_set_tlsext_host_name(socket.next_layer().native_handle(),
                                 websocket_host.data()) != 1)
        throw std::runtime_error("could not configure TLS SNI");

    const auto endpoints = resolver.resolve(websocket_host, "443");
    beast::get_lowest_layer(socket).expires_after(std::chrono::seconds(10));
    beast::get_lowest_layer(socket).connect(endpoints);
    beast::get_lowest_layer(socket).expires_after(std::chrono::seconds(10));
    socket.next_layer().handshake(asio::ssl::stream_base::client);
    beast::get_lowest_layer(socket).expires_never();

    websocket::stream_base::timeout timeouts =
        websocket::stream_base::timeout::suggested(beast::role_type::client);
    timeouts.idle_timeout = std::chrono::seconds(30);
    timeouts.keep_alive_pings = true;
    socket.set_option(timeouts);
    socket.read_message_max(maximum_message_bytes);
    socket.handshake(websocket_host, "/");

    ++stats.connections;
    std::cout << "connected; subscribing to Coinbase public Level 2, trades, and heartbeats\n";
    return consume_stream(socket, book, trade_decoder, stats, start, duration_seconds,
                          counter_hz);
}

} // namespace

int run_coinbase_live(std::string_view product_id, std::uint64_t duration_seconds) {
    if (!feed::coinbase::valid_product_id(product_id)) {
        std::cerr << "invalid Coinbase product id; use characters A-Z, 0-9, '-' or '_'\n";
        return 2;
    }
    if (duration_seconds > 86'400U) {
        std::cerr << "duration must not exceed one day\n";
        return 2;
    }

    stop_requested = 0;
    const auto old_interrupt = std::signal(SIGINT, handle_feed_signal);
    const auto old_terminate = std::signal(SIGTERM, handle_feed_signal);
    struct RestoreSignals {
        using Handler = void (*)(int);
        Handler interrupt;
        Handler terminate;
        ~RestoreSignals() {
            std::signal(SIGINT, interrupt);
            std::signal(SIGTERM, terminate);
        }
    } restore{old_interrupt, old_terminate};

    const auto start = std::chrono::steady_clock::now();
    const auto counter_hz = hft::metrics::CounterClock::ticks_per_second();
    feed::coinbase::Level2Book book{std::string(product_id)};
    feed::coinbase::PublicTradeDecoder trade_decoder{std::string(product_id)};
    RuntimeStats stats{};
    unsigned retry_delay_seconds = 1;
    bool ever_synchronized = false;
    std::cout << "connecting to public Coinbase Advanced Trade L2 feed product="
              << product_id << '\n';

    while (!should_stop(start, duration_seconds)) {
        book.reset();
        trade_decoder.reset();
        try {
            const auto result = run_session(book, trade_decoder, stats, start,
                                            duration_seconds, counter_hz);
            ever_synchronized = ever_synchronized || book.snapshot().synchronized ||
                                stats.snapshots != 0;
            if (result == StreamResult::Stopped) break;
            if (result == StreamResult::FeedError) {
                std::cerr << "stopping after unrecoverable feed error\n";
                break;
            }
        } catch (const std::exception& exception) {
            if (stop_requested != 0) break;
            std::cerr << "feed session failed: " << exception.what() << '\n';
        }

        if (should_stop(start, duration_seconds)) break;
        ++stats.reconnects;
        std::cerr << "reconnecting in " << retry_delay_seconds << " s\n";
        for (unsigned elapsed = 0; elapsed < retry_delay_seconds &&
             !should_stop(start, duration_seconds); ++elapsed)
            std::this_thread::sleep_for(std::chrono::seconds(1));
        retry_delay_seconds = std::min(retry_delay_seconds * 2U, 16U);
    }

    const auto final_book = book.snapshot();
    std::cout << "stopped connections=" << stats.connections
              << " reconnects=" << stats.reconnects
              << " websocket_messages=" << stats.websocket_messages
              << " snapshots=" << stats.snapshots
              << " level_update_messages=" << stats.level_update_messages
              << " level_updates=" << stats.level_updates
              << " public_trade_snapshot_count=" << stats.trade_snapshot_count
              << " live_trades=" << stats.live_trades
              << " bytes_received=" << stats.bytes_received
              << " synchronized=" << (final_book.synchronized || ever_synchronized ? "yes" : "no");
    if (stats.has_latest_trade) {
        std::cout << " latest_trade_id=" << stats.latest_trade.trade_id
                  << " latest_trade_price=" << feed::coinbase::format_fixed_decimal(
                                                  stats.latest_trade.price_units)
                  << " latest_trade_size=" << feed::coinbase::format_fixed_decimal(
                                                  stats.latest_trade.quantity_units)
                  << " latest_trade_side="
                  << (stats.latest_trade.side == feed::coinbase::TradeSide::Buy ? "BUY" : "SELL");
    }
    std::cout << '\n';
    return ever_synchronized ? 0 : 1;
}

} // namespace hft::net
