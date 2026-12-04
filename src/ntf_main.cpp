#include "hft/net/nasdaq_ntf_client.hpp"

#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <string_view>
#include <utility>

namespace {

using hft::net::NasdaqNtfConfig;
using hft::net::NasdaqNtfResult;
using hft::net::NasdaqNtfStatus;

void usage(const char* program) {
    std::cout
        << "Usage:\n"
        << "  " << program << " --connect-only\n"
        << "  " << program << " --send-test-ioc SYMBOL SIDE QTY PRICE_1E4\n"
        << "       --max-qty N --max-notional-1e4 N --confirm-ntf\n\n"
        << "Required environment: NASDAQ_NTF_HOST, NASDAQ_NTF_PORT,\n"
        << "NASDAQ_NTF_USERNAME, NASDAQ_NTF_PASSWORD, NASDAQ_NTF_ENVIRONMENT=NTF.\n"
        << "Optional: NASDAQ_NTF_SESSION,\n"
        << "NASDAQ_NTF_SEQUENCE (defaults to 1), and for order submission,\n"
        << "NASDAQ_NTF_NEXT_USER_REF. Never pass credentials as command-line arguments.\n";
}

bool parse_u64(std::string_view text, std::uint64_t& value) noexcept {
    if (text.empty()) return false;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    return error == std::errc{} && end == text.data() + text.size();
}

const char* environment(const char* name) noexcept {
    return std::getenv(name);
}

bool read_required(const char* name, std::string& value) {
    const auto* found = environment(name);
    if (found == nullptr || *found == '\0') return false;
    value.assign(found);
    return true;
}

bool read_optional_u64(const char* name, std::uint64_t default_value,
                       std::uint64_t& value) noexcept {
    const auto* found = environment(name);
    if (found == nullptr || *found == '\0') {
        value = default_value;
        return true;
    }
    return parse_u64(found, value);
}

bool load_config(NasdaqNtfConfig& config) {
    std::string port_text;
    const auto* environment_name = environment("NASDAQ_NTF_ENVIRONMENT");
    if (environment_name == nullptr || std::string_view(environment_name) != "NTF")
        return false;
    if (!read_required("NASDAQ_NTF_HOST", config.host) ||
        !read_required("NASDAQ_NTF_PORT", port_text) ||
        !read_required("NASDAQ_NTF_USERNAME", config.username) ||
        !read_required("NASDAQ_NTF_PASSWORD", config.password))
        return false;
    std::uint64_t port{};
    if (!parse_u64(port_text, port) || port == 0U || port > UINT16_MAX) return false;
    config.port = static_cast<std::uint16_t>(port);
    if (const auto* session = environment("NASDAQ_NTF_SESSION"))
        config.requested_session = session;
    if (!read_optional_u64("NASDAQ_NTF_SEQUENCE", 1, config.requested_sequence) ||
        config.requested_sequence == 0U)
        return false;
    return true;
}

void wipe_secret(std::string& value) noexcept {
    volatile char* bytes = value.data();
    for (std::size_t index = 0; index < value.size(); ++index) bytes[index] = '\0';
    value.clear();
}

const char* status_name(NasdaqNtfStatus status) noexcept {
    switch (status) {
    case NasdaqNtfStatus::Ok: return "ok";
    case NasdaqNtfStatus::InvalidConfiguration: return "invalid-configuration";
    case NasdaqNtfStatus::AlreadyConnected: return "already-connected";
    case NasdaqNtfStatus::NotConnected: return "not-connected";
    case NasdaqNtfStatus::NotLoggedIn: return "not-logged-in";
    case NasdaqNtfStatus::LoginRejected: return "login-rejected";
    case NasdaqNtfStatus::RiskLimitRejected: return "risk-limit-rejected-before-send";
    case NasdaqNtfStatus::OrderAlreadySent: return "one-order-per-session-limit";
    case NasdaqNtfStatus::SendOutcomeUnknown: return "send-outcome-unknown";
    case NasdaqNtfStatus::Timeout: return "timeout";
    case NasdaqNtfStatus::PeerClosed: return "peer-closed";
    case NasdaqNtfStatus::EndOfSession: return "end-of-session";
    case NasdaqNtfStatus::MalformedSoupPacket: return "malformed-soup-packet";
    case NasdaqNtfStatus::UnsupportedOuchMessage: return "unsupported-ouch-message";
    case NasdaqNtfStatus::HandlerStopped: return "report-handler-stopped";
    case NasdaqNtfStatus::IoError: return "io-error";
    }
    return "unknown";
}

struct TestOrderOutcome {
    std::uint32_t user_reference{};
    std::uint64_t accepted_quantity{};
    std::uint64_t executed_quantity{};
    std::uint64_t canceled_quantity{};
    bool accepted{};
    bool rejected{};
    bool accepted_dead{};

    [[nodiscard]] bool settled() const noexcept {
        if (rejected || accepted_dead) return true;
        if (!accepted || accepted_quantity == 0U) return false;
        if (executed_quantity >= accepted_quantity) return true;
        return canceled_quantity >= accepted_quantity - executed_quantity;
    }
};

void add_quantity(std::uint64_t& total, std::uint32_t increment) noexcept {
    const auto maximum = std::numeric_limits<std::uint64_t>::max();
    total = increment > maximum - total ? maximum : total + increment;
}

bool print_report(void* context, const hft::net::NasdaqOuchReport& report) noexcept {
    auto* outcome = static_cast<TestOrderOutcome*>(context);
    const auto& message = report.message;
    std::cout << "ouch_report sequence=" << report.sequence
              << " type=" << message.type
              << " user_reference=" << message.user_reference
              << " quantity=" << message.quantity
              << " price_1e4=" << message.price_1e4;
    if (message.original_user_reference != 0U)
        std::cout << " original_user_reference=" << message.original_user_reference;
    if (message.match_number != 0U) std::cout << " match_number=" << message.match_number;
    if (message.type == 'J') std::cout << " reject_reason=" << message.reject_reason;
    if (message.type == 'S') std::cout << " event_code=" << message.event_code;
    if (message.reason != 0) std::cout << " reason=" << message.reason;
    if (message.order_state != 0) std::cout << " order_state=" << message.order_state;
    std::cout << '\n';
    if (outcome == nullptr || message.user_reference == 0U ||
        message.user_reference != outcome->user_reference) return true;
    if (message.type == 'A') {
        outcome->accepted = true;
        outcome->accepted_quantity = message.quantity;
        outcome->accepted_dead = message.quantity != 0U && message.order_state == 'D';
    } else if (message.type == 'J') {
        outcome->rejected = true;
    } else if (message.type == 'E') {
        add_quantity(outcome->executed_quantity, message.quantity);
    } else if (message.type == 'C' || message.type == 'D') {
        add_quantity(outcome->canceled_quantity, message.quantity);
    }
    return true;
}

int fail(const char* stage, const NasdaqNtfResult& result) {
    std::cerr << stage << " failed: " << status_name(result.status);
    if (result.error) std::cerr << " (" << result.error.message() << ')';
    if (result.login_reject_reason != 0)
        std::cerr << " reason=" << result.login_reject_reason;
    if (result.status == NasdaqNtfStatus::SendOutcomeUnknown)
        std::cerr << "; do not resend until the NTF order state is reconciled"
                  << " (user_reference=" << result.user_reference << ')';
    std::cerr << '\n';
    return 1;
}

} // namespace

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
        usage(argv[0]);
        return 0;
    }
    const bool connect_only = argc == 2 && std::string_view(argv[1]) == "--connect-only";
    const bool send_order = argc == 11 &&
        std::string_view(argv[1]) == "--send-test-ioc" &&
        std::string_view(argv[6]) == "--max-qty" &&
        std::string_view(argv[8]) == "--max-notional-1e4" &&
        std::string_view(argv[10]) == "--confirm-ntf";
    if (!connect_only && !send_order) {
        usage(argv[0]);
        return 2;
    }

    NasdaqNtfConfig config{};
    if (!load_config(config)) {
        wipe_secret(config.password);
        std::cerr << "missing or invalid NTF configuration; set the required NASDAQ_NTF_* "
                     "environment variables (values are never printed)\n";
        return 2;
    }

    hft::order_entry::ouch5::EnterOrder order{};
    TestOrderOutcome outcome{};
    if (send_order) {
        std::uint64_t quantity{};
        std::uint64_t price{};
        std::uint64_t max_quantity{};
        std::uint64_t max_notional{};
        std::uint64_t next_user_reference{};
        const auto* side_text = argv[3];
        const bool valid_side = std::string_view(side_text) == "B" ||
                                std::string_view(side_text) == "S";
        if (!valid_side || !parse_u64(argv[4], quantity) || quantity > UINT32_MAX ||
            !parse_u64(argv[5], price) || !parse_u64(argv[7], max_quantity) ||
            max_quantity == 0U || max_quantity > UINT32_MAX ||
            !parse_u64(argv[9], max_notional) || max_notional == 0U ||
            !read_optional_u64("NASDAQ_NTF_NEXT_USER_REF", 0, next_user_reference) ||
            next_user_reference == 0U || next_user_reference > UINT32_MAX) {
            wipe_secret(config.password);
            std::cerr << "invalid test order or missing NASDAQ_NTF_NEXT_USER_REF; "
                         "no connection or order was sent\n";
            return 2;
        }
        config.maximum_order_quantity = static_cast<std::uint32_t>(max_quantity);
        config.maximum_order_notional_1e4 = max_notional;
        config.next_user_reference = static_cast<std::uint32_t>(next_user_reference);
        outcome.user_reference = config.next_user_reference;
        order.side = side_text[0] == 'B' ? hft::order_entry::ouch5::Side::Buy
                                        : hft::order_entry::ouch5::Side::Sell;
        order.quantity = static_cast<std::uint32_t>(quantity);
        order.symbol = argv[2];
        order.price_1e4 = price;
        order.time_in_force = hft::order_entry::ouch5::TimeInForce::ImmediateOrCancel;
        order.capacity = 'A';
        order.client_order_id = "NTF-test";
    }

    // Session state is configured before construction and remains private to the
    // process. The environment password is erased from the client after login.
    hft::net::NasdaqNtfClient client(std::move(config));
    auto connected = client.connect_and_login(print_report, send_order ? &outcome : nullptr);
    if (connected.status != NasdaqNtfStatus::Ok) return fail("NTF login", connected);
    std::cout << "NTF login accepted next_response_sequence="
              << client.next_response_sequence() << '\n';

    if (send_order) {
        auto sent = client.send_test_ioc(order);
        if (sent.status != NasdaqNtfStatus::Ok) return fail("NTF test IOC", sent);
        std::cout << "NTF test IOC frame written user_reference=" << sent.user_reference
                  << "; this does not mean the host accepted or executed it\n";
        const auto service = client.service_for(std::chrono::seconds(3),
                                                print_report, &outcome);
        if (service.status != NasdaqNtfStatus::Ok) {
            if (!outcome.settled())
                std::cerr << "test order outcome may be uncertain for user_reference="
                          << sent.user_reference
                          << "; reconcile with the NTF order state before any retry\n";
            else
                std::cerr << "matching order reports account for the requested quantity, "
                             "but the NTF session ended abnormally\n";
            return fail("NTF report wait", service);
        }
        if (!outcome.settled()) {
            std::cerr << "order outcome is unconfirmed or only partially reported. "
                         "Do not resend until NTF state is reconciled\n";
            return 1;
        }
        std::cout << "test_order_state settled accepted=" << outcome.accepted
                  << " rejected=" << outcome.rejected
                  << " accepted_dead=" << outcome.accepted_dead
                  << " executed_shares=" << outcome.executed_quantity
                  << " canceled_shares=" << outcome.canceled_quantity << '\n';
    } else {
        std::cout << "connect-only mode; no order was sent\n";
        const auto service = client.service_for(std::chrono::seconds(2), print_report, nullptr);
        if (service.status != NasdaqNtfStatus::Ok)
            return fail("NTF session", service);
    }

    const auto logged_out = client.logout();
    if (logged_out.status != NasdaqNtfStatus::Ok) return fail("NTF logout", logged_out);
    return 0;
}
