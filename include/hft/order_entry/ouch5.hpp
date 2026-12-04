#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

namespace hft::order_entry::ouch5 {

inline constexpr std::uint64_t maximum_limit_price_1e4 = 0x7735'939cULL;
inline constexpr std::uint64_t market_cross_price_1e4 = 0x7fff'ffffULL;

enum class Side : std::uint8_t { Buy = 'B', Sell = 'S', SellShort = 'T', SellShortExempt = 'E' };
enum class TimeInForce : std::uint8_t {
    Day = '0', ImmediateOrCancel = '3', GoodTillCrossing = '5',
    GoodTillTime = '6', AfterHours = 'E'
};

enum class CodecStatus : std::uint8_t {
    Ok,
    InvalidField,
    BufferTooSmall,
    Malformed,
    UnsupportedType
};

struct EncodeResult {
    CodecStatus status{CodecStatus::InvalidField};
    std::size_t bytes_written{};
};

struct EnterOrder {
    std::uint32_t user_reference{};
    Side side{Side::Buy};
    std::uint32_t quantity{};
    std::string_view symbol{};
    std::uint64_t price_1e4{};
    TimeInForce time_in_force{TimeInForce::Day};
    char display{'Y'};
    char capacity{'A'};
    char intermarket_sweep{'N'};
    char cross_type{'N'};
    std::string_view client_order_id{};
    // Pre-encoded OUCH 5.0 TagValue elements: remaining-length, option-tag, value.
    std::span<const std::byte> appendage{};
};

struct ReplaceOrder {
    std::uint32_t original_user_reference{};
    std::uint32_t new_user_reference{};
    std::uint32_t total_chain_quantity{};
    std::uint64_t price_1e4{};
    TimeInForce time_in_force{TimeInForce::Day};
    char display{'Y'};
    char intermarket_sweep{'N'};
    std::string_view client_order_id{};
    // Optional fields such as UserRefIdx or Side are supplied as TagValue data.
    std::span<const std::byte> appendage{};
};

struct CancelOrder {
    std::uint32_t user_reference{};
    std::uint32_t intended_total_quantity{};
    std::span<const std::byte> appendage{};
};

[[nodiscard]] EncodeResult encode_enter_order(const EnterOrder& order,
                                              std::span<std::byte> output) noexcept;
[[nodiscard]] EncodeResult encode_replace_order(const ReplaceOrder& order,
                                                std::span<std::byte> output) noexcept;
[[nodiscard]] EncodeResult encode_cancel_order(const CancelOrder& order,
                                               std::span<std::byte> output) noexcept;

struct ResponseView {
    CodecStatus status{CodecStatus::Malformed};
    char type{};
    std::uint64_t timestamp_ns{};
    std::uint32_t user_reference{};
    std::uint32_t original_user_reference{};
    std::uint32_t quantity{};
    std::uint64_t price_1e4{};
    std::uint64_t match_number{};
    std::uint64_t order_reference{};
    std::uint16_t reject_reason{};
    char event_code{};
    char reason{};
    char side{};
    char order_state{};
    char display{};
    char capacity{};
    char time_in_force{};
    char intermarket_sweep{};
    char cross_type{};
    char liquidity_flag{};
    char aiq_strategy{};
    std::uint32_t secondary_quantity{};
    std::span<const std::byte> firm{};
    std::span<const std::byte> symbol{};
    std::span<const std::byte> client_order_id{};
    std::span<const std::byte> appendage{};
    std::span<const std::byte> raw_message{};
};

// Field-level parser for the OUCH 5.0 host messages documented by Nasdaq's
// October 2025 specification. The input is one message body carried in a
// SoupBinTCP Sequenced Data Packet. Span fields refer to the input buffer and
// are valid only while that buffer remains valid.
[[nodiscard]] ResponseView decode_response(std::span<const std::byte> message) noexcept;

} // namespace hft::order_entry::ouch5
