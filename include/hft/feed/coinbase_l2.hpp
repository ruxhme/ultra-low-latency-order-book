#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <string>
#include <string_view>

namespace hft::feed::coinbase {

enum class MessageStatus : std::uint8_t {
    Snapshot,
    Update,
    Ignored,
    Malformed,
    SequenceRegression,
    UpdateBeforeSnapshot,
    ExchangeError
};

struct MessageResult {
    MessageStatus status{MessageStatus::Malformed};
    std::uint64_t sequence{};
    std::size_t levels_updated{};
};

struct DepthLevel {
    bool present{};
    std::uint64_t price_units{};
    std::uint64_t quantity_units{};
};

struct DepthSnapshot {
    bool synchronized{};
    DepthLevel best_bid{};
    DepthLevel best_ask{};
    std::size_t bid_levels{};
    std::size_t ask_levels{};
    std::uint64_t sequence{};
    std::uint64_t updates{};
};

enum class TradeSide : std::uint8_t { Buy, Sell };

struct PublicTrade {
    std::uint64_t trade_id{};
    std::uint64_t price_units{};
    std::uint64_t quantity_units{};
    TradeSide side{TradeSide::Buy};
};

struct TradeBatchResult {
    MessageStatus status{MessageStatus::Ignored};
    std::uint64_t sequence{};
    std::size_t trades{};
    PublicTrade latest_trade{};
    bool has_latest_trade{};
};

// Coinbase Advanced Trade L2 is market-by-price: updates replace the
// aggregate size at a price level. Decimal values use 1e-8 fixed units.
class Level2Book final {
public:
    explicit Level2Book(std::string product_id);

    [[nodiscard]] MessageResult consume(std::string_view json);
    void reset() noexcept;
    [[nodiscard]] DepthSnapshot snapshot() const noexcept;
    [[nodiscard]] std::string_view product_id() const noexcept { return product_id_; }

private:
    std::string product_id_;
    std::map<std::uint64_t, std::uint64_t> bids_;
    std::map<std::uint64_t, std::uint64_t> asks_;
    std::uint64_t sequence_{};
    std::uint64_t applied_updates_{};
    bool synchronized_{};
};

class PublicTradeDecoder final {
public:
    explicit PublicTradeDecoder(std::string product_id);

    [[nodiscard]] TradeBatchResult consume(std::string_view json);
    void reset() noexcept;

private:
    std::string product_id_;
    std::uint64_t last_sequence_{};
    std::uint64_t last_trade_id_{};
    bool initialized_{};
};

[[nodiscard]] bool parse_fixed_decimal(std::string_view text,
                                       std::uint64_t& units) noexcept;
[[nodiscard]] std::string format_fixed_decimal(std::uint64_t units);
[[nodiscard]] bool valid_product_id(std::string_view product_id) noexcept;

} // namespace hft::feed::coinbase
