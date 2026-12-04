#include "hft/feed/coinbase_l2.hpp"

#include <algorithm>
#include <charconv>
#include <limits>
#include <utility>
#include <vector>

namespace hft::feed::coinbase {
namespace {

constexpr std::uint64_t decimal_scale = 100'000'000ULL;
constexpr std::size_t maximum_json_tokens = 1'000'000;
constexpr std::size_t maximum_nesting_depth = 64;
constexpr std::size_t maximum_levels_per_side = 200'000;
constexpr std::size_t no_token = std::numeric_limits<std::size_t>::max();

enum class JsonKind : std::uint8_t { Object, Array, String, Primitive };

struct JsonToken {
    JsonKind kind{};
    std::size_t begin{};
    std::size_t end{};
    std::size_t subtree_end{};
};

class JsonDocument final {
public:
    explicit JsonDocument(std::string_view input) : input_(input) {
        tokens_.reserve(std::min(input.size() / 8U + 16U, maximum_json_tokens));
    }

    [[nodiscard]] bool parse() {
        skip_space();
        if (!parse_value(0)) return false;
        skip_space();
        return offset_ == input_.size() && tokens_.size() == tokens_[0].subtree_end;
    }

    [[nodiscard]] const JsonToken& operator[](std::size_t index) const noexcept {
        return tokens_[index];
    }

    [[nodiscard]] std::string_view text(std::size_t index) const noexcept {
        const auto& token = tokens_[index];
        return input_.substr(token.begin, token.end - token.begin);
    }

    [[nodiscard]] std::size_t member(std::size_t object,
                                     std::string_view name) const noexcept {
        if (object >= tokens_.size() || tokens_[object].kind != JsonKind::Object)
            return no_token;
        for (auto key = object + 1U; key < tokens_[object].subtree_end;) {
            const auto value = key + 1U;
            if (value >= tokens_[object].subtree_end) return no_token;
            if (tokens_[key].kind == JsonKind::String && text(key) == name) return value;
            key = tokens_[value].subtree_end;
        }
        return no_token;
    }

    [[nodiscard]] bool is(std::size_t index, JsonKind kind) const noexcept {
        return index < tokens_.size() && tokens_[index].kind == kind;
    }

    [[nodiscard]] std::size_t first_child(std::size_t index) const noexcept {
        return index < tokens_.size() ? index + 1U : no_token;
    }

private:
    void skip_space() noexcept {
        while (offset_ < input_.size()) {
            const char ch = input_[offset_];
            if (ch != ' ' && ch != '\t' && ch != '\r' && ch != '\n') break;
            ++offset_;
        }
    }

    [[nodiscard]] std::size_t add(JsonKind kind, std::size_t begin) {
        if (tokens_.size() >= maximum_json_tokens) return no_token;
        tokens_.push_back({kind, begin, begin, 0});
        return tokens_.size() - 1U;
    }

    [[nodiscard]] bool parse_string() {
        if (offset_ >= input_.size() || input_[offset_] != '"') return false;
        ++offset_;
        const auto begin = offset_;
        std::size_t index = no_token;
        while (offset_ < input_.size()) {
            const auto ch = static_cast<unsigned char>(input_[offset_]);
            if (ch == '"') {
                const auto end = offset_++;
                index = add(JsonKind::String, begin);
                if (index == no_token) return false;
                tokens_[index].end = end;
                tokens_[index].subtree_end = tokens_.size();
                return true;
            }
            if (ch < 0x20U) return false;
            if (ch != '\\') {
                ++offset_;
                continue;
            }
            ++offset_;
            if (offset_ >= input_.size()) return false;
            const char escaped = input_[offset_++];
            if (escaped == '"' || escaped == '\\' || escaped == '/' || escaped == 'b' ||
                escaped == 'f' || escaped == 'n' || escaped == 'r' || escaped == 't')
                continue;
            if (escaped != 'u' || input_.size() - offset_ < 4U) return false;
            for (std::size_t i = 0; i < 4U; ++i) {
                const char hex = input_[offset_ + i];
                if (!((hex >= '0' && hex <= '9') || (hex >= 'a' && hex <= 'f') ||
                      (hex >= 'A' && hex <= 'F'))) return false;
            }
            offset_ += 4U;
        }
        return false;
    }

    [[nodiscard]] bool parse_primitive() {
        const auto begin = offset_;
        while (offset_ < input_.size()) {
            const char ch = input_[offset_];
            if (ch == ',' || ch == ']' || ch == '}' || ch == ' ' || ch == '\t' ||
                ch == '\r' || ch == '\n') break;
            ++offset_;
        }
        const auto value = input_.substr(begin, offset_ - begin);
        bool valid = value == "true" || value == "false" || value == "null";
        if (!valid && !value.empty()) {
            std::size_t cursor = 0;
            if (value[cursor] == '-') ++cursor;
            if (cursor < value.size() && value[cursor] == '0') {
                ++cursor;
                if (cursor < value.size() && value[cursor] >= '0' && value[cursor] <= '9')
                    return false;
            } else {
                const auto digit_begin = cursor;
                while (cursor < value.size() && value[cursor] >= '0' && value[cursor] <= '9')
                    ++cursor;
                if (cursor == digit_begin) return false;
            }
            if (cursor < value.size() && value[cursor] == '.') {
                ++cursor;
                const auto fraction_begin = cursor;
                while (cursor < value.size() && value[cursor] >= '0' && value[cursor] <= '9')
                    ++cursor;
                if (cursor == fraction_begin) return false;
            }
            if (cursor < value.size() && (value[cursor] == 'e' || value[cursor] == 'E')) {
                ++cursor;
                if (cursor < value.size() && (value[cursor] == '+' || value[cursor] == '-'))
                    ++cursor;
                const auto exponent_begin = cursor;
                while (cursor < value.size() && value[cursor] >= '0' && value[cursor] <= '9')
                    ++cursor;
                if (cursor == exponent_begin) return false;
            }
            valid = cursor == value.size();
        }
        if (!valid) return false;
        const auto index = add(JsonKind::Primitive, begin);
        if (index == no_token) return false;
        tokens_[index].end = offset_;
        tokens_[index].subtree_end = tokens_.size();
        return true;
    }

    [[nodiscard]] bool parse_value(std::size_t depth) {
        if (depth > maximum_nesting_depth) return false;
        skip_space();
        if (offset_ >= input_.size()) return false;
        const char ch = input_[offset_];
        if (ch == '"') return parse_string();
        if (ch != '{' && ch != '[') return parse_primitive();

        const bool object = ch == '{';
        const auto index = add(object ? JsonKind::Object : JsonKind::Array, offset_);
        if (index == no_token) return false;
        ++offset_;
        skip_space();
        const char close = object ? '}' : ']';
        if (offset_ < input_.size() && input_[offset_] == close) {
            ++offset_;
            tokens_[index].end = offset_;
            tokens_[index].subtree_end = tokens_.size();
            return true;
        }

        for (;;) {
            if (object) {
                if (!parse_string()) return false;
                skip_space();
                if (offset_ >= input_.size() || input_[offset_] != ':') return false;
                ++offset_;
                if (!parse_value(depth + 1U)) return false;
            } else if (!parse_value(depth + 1U)) {
                return false;
            }

            skip_space();
            if (offset_ >= input_.size()) return false;
            if (input_[offset_] == close) {
                ++offset_;
                tokens_[index].end = offset_;
                tokens_[index].subtree_end = tokens_.size();
                return true;
            }
            if (input_[offset_] != ',') return false;
            ++offset_;
            skip_space();
        }
    }

    std::string_view input_;
    std::vector<JsonToken> tokens_;
    std::size_t offset_{};
};

[[nodiscard]] bool read_decimal(const JsonDocument& document, std::size_t token,
                                std::uint64_t& output) noexcept {
    if (!document.is(token, JsonKind::String)) return false;
    return parse_fixed_decimal(document.text(token), output);
}

[[nodiscard]] bool read_sequence(const JsonDocument& document, std::size_t token,
                                 std::uint64_t& output) noexcept {
    if (!document.is(token, JsonKind::Primitive)) return false;
    const auto value = document.text(token);
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), output);
    return error == std::errc{} && end == value.data() + value.size();
}

[[nodiscard]] bool read_unsigned(const JsonDocument& document, std::size_t token,
                                 std::uint64_t& output) noexcept {
    if (!document.is(token, JsonKind::Primitive) && !document.is(token, JsonKind::String))
        return false;
    const auto value = document.text(token);
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), output);
    return error == std::errc{} && end == value.data() + value.size();
}

} // namespace

Level2Book::Level2Book(std::string product_id) : product_id_(std::move(product_id)) {
    if (!valid_product_id(product_id_)) product_id_.clear();
}

bool parse_fixed_decimal(std::string_view text, std::uint64_t& units) noexcept {
    if (text.empty()) return false;
    std::uint64_t whole = 0;
    std::uint64_t fraction = 0;
    std::size_t integer_digits = 0;
    std::size_t fraction_digits = 0;
    bool decimal_point = false;
    for (const char ch : text) {
        if (ch == '.' && !decimal_point) {
            decimal_point = true;
            continue;
        }
        if (ch < '0' || ch > '9') return false;
        const auto digit = static_cast<std::uint64_t>(ch - '0');
        if (decimal_point) {
            if (++fraction_digits > 8U) return false;
            fraction = fraction * 10U + digit;
        } else {
            ++integer_digits;
            if (whole > (std::numeric_limits<std::uint64_t>::max() - digit) / 10U)
                return false;
            whole = whole * 10U + digit;
        }
    }
    if (integer_digits == 0) return false;
    while (fraction_digits < 8U) {
        fraction *= 10U;
        ++fraction_digits;
    }
    if (whole > (std::numeric_limits<std::uint64_t>::max() - fraction) / decimal_scale)
        return false;
    units = whole * decimal_scale + fraction;
    return true;
}

std::string format_fixed_decimal(std::uint64_t units) {
    const auto whole = units / decimal_scale;
    auto fraction = units % decimal_scale;
    std::string result = std::to_string(whole);
    if (fraction == 0) return result;
    char digits[8]{};
    for (std::size_t i = 8U; i > 0; --i) {
        digits[i - 1U] = static_cast<char>('0' + fraction % 10U);
        fraction /= 10U;
    }
    std::size_t length = 8U;
    while (length > 0 && digits[length - 1U] == '0') --length;
    result.push_back('.');
    result.append(digits, length);
    return result;
}

bool valid_product_id(std::string_view product_id) noexcept {
    if (product_id.empty() || product_id.size() > 64U) return false;
    for (const char ch : product_id) {
        if (!((ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') ||
              ch == '-' || ch == '_')) return false;
    }
    return true;
}

MessageResult Level2Book::consume(std::string_view json) {
    JsonDocument document(json);
    if (product_id_.empty() || json.size() > 16U * 1024U * 1024U || !document.parse()) {
        reset();
        return {MessageStatus::Malformed, sequence_, 0};
    }

    const auto channel = document.member(0, "channel");
    if (document.is(channel, JsonKind::String) && document.text(channel) != "l2_data")
        return {MessageStatus::Ignored, sequence_, 0};

    const auto root_type = document.member(0, "type");
    if (document.is(root_type, JsonKind::String) && document.text(root_type) == "error") {
        reset();
        return {MessageStatus::ExchangeError, sequence_, 0};
    }
    if (!document.is(channel, JsonKind::String) || document.text(channel) != "l2_data")
        return {MessageStatus::Ignored, sequence_, 0};

    std::uint64_t sequence{};
    if (!read_sequence(document, document.member(0, "sequence_num"), sequence)) {
        reset();
        return {MessageStatus::Malformed, sequence_, 0};
    }
    const auto events = document.member(0, "events");
    if (!document.is(events, JsonKind::Array)) {
        reset();
        return {MessageStatus::Malformed, sequence_, 0};
    }

    MessageResult result{MessageStatus::Ignored, sequence, 0};
    for (auto event = document.first_child(events); event < document[events].subtree_end;
         event = document[event].subtree_end) {
        if (!document.is(event, JsonKind::Object)) {
            reset();
            return {MessageStatus::Malformed, sequence, 0};
        }
        const auto event_type = document.member(event, "type");
        const auto product = document.member(event, "product_id");
        if (!document.is(event_type, JsonKind::String) ||
            !document.is(product, JsonKind::String)) {
            reset();
            return {MessageStatus::Malformed, sequence, 0};
        }
        if (document.text(product) != product_id_) continue;
        const auto type = document.text(event_type);
        if (type != "snapshot" && type != "update") continue;

        const auto updates = document.member(event, "updates");
        if (!document.is(updates, JsonKind::Array)) {
            reset();
            return {MessageStatus::Malformed, sequence, 0};
        }
        const bool is_snapshot = type == "snapshot";
        if (is_snapshot) {
            bids_.clear();
            asks_.clear();
            synchronized_ = false;
        } else {
            if (!synchronized_) {
                reset();
                return {MessageStatus::UpdateBeforeSnapshot, sequence, 0};
            }
            if (sequence == sequence_) continue;
            if (sequence < sequence_) {
                reset();
                return {MessageStatus::SequenceRegression, sequence, 0};
            }
        }

        std::size_t event_updates = 0;
        for (auto update = document.first_child(updates);
             update < document[updates].subtree_end;
             update = document[update].subtree_end) {
            if (!document.is(update, JsonKind::Object)) {
                reset();
                return {MessageStatus::Malformed, sequence, event_updates};
            }
            const auto side_token = document.member(update, "side");
            const auto price_token = document.member(update, "price_level");
            const auto quantity_token = document.member(update, "new_quantity");
            if (!document.is(side_token, JsonKind::String)) {
                reset();
                return {MessageStatus::Malformed, sequence, event_updates};
            }
            const auto side = document.text(side_token);
            auto* levels = side == "bid" ? &bids_ : (side == "offer" || side == "ask") ? &asks_ : nullptr;
            std::uint64_t price_units{};
            std::uint64_t quantity_units{};
            if (levels == nullptr || !read_decimal(document, price_token, price_units) ||
                price_units == 0 || !read_decimal(document, quantity_token, quantity_units)) {
                reset();
                return {MessageStatus::Malformed, sequence, event_updates};
            }

            const auto found = levels->find(price_units);
            if (quantity_units == 0) {
                if (found != levels->end()) levels->erase(found);
            } else {
                if (found == levels->end() && levels->size() >= maximum_levels_per_side) {
                    reset();
                    return {MessageStatus::Malformed, sequence, event_updates};
                }
                (*levels)[price_units] = quantity_units;
            }
            ++event_updates;
        }

        if (is_snapshot) {
            synchronized_ = true;
            applied_updates_ = 0;
            result.status = MessageStatus::Snapshot;
        } else {
            applied_updates_ += event_updates;
            result.status = MessageStatus::Update;
        }
        sequence_ = sequence;
        result.levels_updated += event_updates;
    }

    result.sequence = sequence;
    return result;
}

void Level2Book::reset() noexcept {
    bids_.clear();
    asks_.clear();
    sequence_ = 0;
    applied_updates_ = 0;
    synchronized_ = false;
}

DepthSnapshot Level2Book::snapshot() const noexcept {
    DepthSnapshot result{};
    result.synchronized = synchronized_;
    result.bid_levels = bids_.size();
    result.ask_levels = asks_.size();
    result.sequence = sequence_;
    result.updates = applied_updates_;
    if (!bids_.empty()) {
        const auto& best = *bids_.rbegin();
        result.best_bid = {true, best.first, best.second};
    }
    if (!asks_.empty()) {
        const auto& best = *asks_.begin();
        result.best_ask = {true, best.first, best.second};
    }
    return result;
}

PublicTradeDecoder::PublicTradeDecoder(std::string product_id)
    : product_id_(std::move(product_id)) {
    if (!valid_product_id(product_id_)) product_id_.clear();
}

TradeBatchResult PublicTradeDecoder::consume(std::string_view json) {
    JsonDocument document(json);
    if (product_id_.empty() || json.size() > 16U * 1024U * 1024U || !document.parse()) {
        reset();
        return {MessageStatus::Malformed};
    }

    const auto channel = document.member(0, "channel");
    if (document.is(channel, JsonKind::String) && document.text(channel) != "market_trades")
        return {MessageStatus::Ignored};
    const auto root_type = document.member(0, "type");
    if (document.is(root_type, JsonKind::String) && document.text(root_type) == "error") {
        reset();
        return {MessageStatus::ExchangeError};
    }
    if (!document.is(channel, JsonKind::String) || document.text(channel) != "market_trades")
        return {MessageStatus::Ignored};

    TradeBatchResult result{};
    if (!read_sequence(document, document.member(0, "sequence_num"), result.sequence)) {
        reset();
        result.status = MessageStatus::Malformed;
        return result;
    }
    const auto events = document.member(0, "events");
    if (!document.is(events, JsonKind::Array)) {
        reset();
        result.status = MessageStatus::Malformed;
        return result;
    }

    result.status = MessageStatus::Ignored;
    for (auto event = document.first_child(events); event < document[events].subtree_end;
         event = document[event].subtree_end) {
        if (!document.is(event, JsonKind::Object)) {
            reset();
            result.status = MessageStatus::Malformed;
            return result;
        }
        const auto event_type = document.member(event, "type");
        const auto trades = document.member(event, "trades");
        if (!document.is(event_type, JsonKind::String)) {
            reset();
            result.status = MessageStatus::Malformed;
            return result;
        }
        const auto type = document.text(event_type);
        if (type != "snapshot" && type != "update") continue;
        if (!document.is(trades, JsonKind::Array)) {
            reset();
            result.status = MessageStatus::Malformed;
            return result;
        }
        const bool is_snapshot = type == "snapshot";
        if (!is_snapshot && !initialized_) {
            reset();
            result.status = MessageStatus::UpdateBeforeSnapshot;
            return result;
        }
        if (!is_snapshot && result.sequence < last_sequence_) {
            reset();
            result.status = MessageStatus::SequenceRegression;
            return result;
        }

        const auto previous_trade_id = is_snapshot ? 0U : last_trade_id_;
        std::uint64_t latest_id = previous_trade_id;
        for (auto trade = document.first_child(trades); trade < document[trades].subtree_end;
             trade = document[trade].subtree_end) {
            if (!document.is(trade, JsonKind::Object)) {
                reset();
                result.status = MessageStatus::Malformed;
                return result;
            }
            const auto product = document.member(trade, "product_id");
            if (!document.is(product, JsonKind::String)) {
                reset();
                result.status = MessageStatus::Malformed;
                return result;
            }
            if (document.text(product) != product_id_) continue;

            std::uint64_t trade_id{};
            std::uint64_t price_units{};
            std::uint64_t quantity_units{};
            const auto side_token = document.member(trade, "side");
            const auto side = document.is(side_token, JsonKind::String)
                ? document.text(side_token) : std::string_view{};
            const auto normalized_side =
                side == "BUY" || side == "buy" ? TradeSide::Buy : TradeSide::Sell;
            if (!read_unsigned(document, document.member(trade, "trade_id"), trade_id) ||
                !read_decimal(document, document.member(trade, "price"), price_units) ||
                !read_decimal(document, document.member(trade, "size"), quantity_units) ||
                price_units == 0 || quantity_units == 0 ||
                (side != "BUY" && side != "SELL" && side != "buy" && side != "sell")) {
                reset();
                result.status = MessageStatus::Malformed;
                return result;
            }
            if (!is_snapshot && trade_id <= previous_trade_id) continue;

            ++result.trades;
            if (!result.has_latest_trade || trade_id > latest_id) {
                latest_id = trade_id;
                result.latest_trade = {trade_id, price_units, quantity_units, normalized_side};
                result.has_latest_trade = true;
            }
        }

        if (is_snapshot) {
            last_sequence_ = result.sequence;
            last_trade_id_ = latest_id;
            initialized_ = true;
            result.status = MessageStatus::Snapshot;
        } else {
            last_sequence_ = result.sequence;
            last_trade_id_ = std::max(last_trade_id_, latest_id);
            result.status = MessageStatus::Update;
        }
    }
    return result;
}

void PublicTradeDecoder::reset() noexcept {
    last_sequence_ = 0;
    last_trade_id_ = 0;
    initialized_ = false;
}

} // namespace hft::feed::coinbase
