#pragma once

#include "hft/feed/soupbintcp.hpp"
#include "hft/order_entry/ouch5.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <system_error>

namespace hft::net {

struct NasdaqNtfConfig {
    std::string host;
    std::uint16_t port{};
    std::string username;
    std::string password;
    std::string requested_session;
    std::uint64_t requested_sequence{1};
    std::uint32_t next_user_reference{};
    std::uint32_t maximum_order_quantity{};
    std::uint64_t maximum_order_notional_1e4{};
    std::chrono::milliseconds connect_timeout{5'000};
    std::chrono::milliseconds heartbeat_timeout{5'000};
};

enum class NasdaqNtfStatus : std::uint8_t {
    Ok,
    InvalidConfiguration,
    AlreadyConnected,
    NotConnected,
    NotLoggedIn,
    LoginRejected,
    RiskLimitRejected,
    OrderAlreadySent,
    SendOutcomeUnknown,
    Timeout,
    PeerClosed,
    EndOfSession,
    MalformedSoupPacket,
    UnsupportedOuchMessage,
    HandlerStopped,
    IoError
};

struct NasdaqNtfResult {
    NasdaqNtfStatus status{NasdaqNtfStatus::IoError};
    std::error_code error{};
    char login_reject_reason{};
    std::uint32_t user_reference{};
};

struct NasdaqOuchReport {
    std::uint64_t sequence{};
    hft::order_entry::ouch5::ResponseView message{};
};

using NasdaqOuchReportHandler = bool (*)(void* context,
                                         const NasdaqOuchReport& report) noexcept;

// Deliberately NTF-scoped. This client does not reconnect or retransmit an
// order after a socket failure because its send outcome may be ambiguous.
class NasdaqNtfClient final {
public:
    explicit NasdaqNtfClient(NasdaqNtfConfig config);
    ~NasdaqNtfClient();
    NasdaqNtfClient(const NasdaqNtfClient&) = delete;
    NasdaqNtfClient& operator=(const NasdaqNtfClient&) = delete;

    [[nodiscard]] NasdaqNtfResult connect_and_login(
        NasdaqOuchReportHandler handler = nullptr, void* context = nullptr) noexcept;
    [[nodiscard]] NasdaqNtfResult send_test_ioc(
        hft::order_entry::ouch5::EnterOrder order) noexcept;
    [[nodiscard]] NasdaqNtfResult service_for(
        std::chrono::milliseconds duration,
        NasdaqOuchReportHandler handler = nullptr, void* context = nullptr) noexcept;
    [[nodiscard]] NasdaqNtfResult logout() noexcept;

    [[nodiscard]] bool logged_in() const noexcept { return logged_in_; }
    [[nodiscard]] std::uint64_t next_response_sequence() const noexcept {
        return next_response_sequence_;
    }
    [[nodiscard]] const std::array<char, 10>& session() const noexcept {
        return accepted_.session;
    }

private:
    static bool packet_thunk(void* context,
                             const hft::feed::SoupPacket& packet) noexcept;
    bool on_packet(const hft::feed::SoupPacket& packet) noexcept;
    [[nodiscard]] NasdaqNtfResult wait_for_login() noexcept;
    [[nodiscard]] NasdaqNtfResult read_ready_packets(
        std::chrono::steady_clock::time_point deadline) noexcept;
    [[nodiscard]] NasdaqNtfResult send_frame(
        std::span<const std::byte> frame,
        std::chrono::steady_clock::time_point deadline) noexcept;
    void close_socket() noexcept;
    void wipe_password() noexcept;

    NasdaqNtfConfig config_;
    hft::feed::SoupStreamDecoder decoder_{};
    hft::feed::SoupLoginAccepted accepted_{};
    std::array<std::byte, 8'192> receive_buffer_{};
    int socket_{-1};
    std::uint64_t next_response_sequence_{};
    std::uint32_t sent_user_reference_{};
    bool connected_{};
    bool logged_in_{};
    bool login_rejected_{};
    char login_reject_reason_{};
    bool end_of_session_{};
    bool packet_failed_{};
    bool order_send_attempted_{};
    NasdaqNtfStatus packet_status_{NasdaqNtfStatus::Ok};
    NasdaqOuchReportHandler report_handler_{};
    void* report_context_{};
    std::chrono::steady_clock::time_point last_transmit_{};
    std::chrono::steady_clock::time_point last_receive_{};
};

} // namespace hft::net
