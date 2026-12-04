#include "hft/net/nasdaq_ntf_client.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <climits>
#include <cstring>
#include <limits>
#include <string_view>
#include <utility>

#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace hft::net {
namespace {

using Clock = std::chrono::steady_clock;

NasdaqNtfResult result(NasdaqNtfStatus status,
                       std::error_code error = {}) noexcept {
    return {status, error, 0, 0};
}

std::error_code system_error() noexcept {
    return {errno, std::generic_category()};
}

int timeout_ms(Clock::time_point deadline) noexcept {
    const auto now = Clock::now();
    if (now >= deadline) return 0;
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
        deadline - now + std::chrono::milliseconds(1)).count();
    return static_cast<int>(std::min<std::int64_t>(remaining, INT_MAX));
}

void secure_erase(std::span<std::byte> bytes) noexcept {
    volatile std::byte* output = bytes.data();
    for (std::size_t index = 0; index < bytes.size(); ++index)
        output[index] = std::byte{};
}

bool valid_config(const NasdaqNtfConfig& config) noexcept {
    return !config.host.empty() && config.port != 0U &&
           !config.username.empty() && config.username.size() <= 6U &&
           !config.password.empty() && config.password.size() <= 10U &&
           config.requested_session.size() <= 10U &&
           config.requested_sequence != 0U && config.connect_timeout.count() > 0 &&
           config.heartbeat_timeout.count() > 1'000;
}

} // namespace

NasdaqNtfClient::NasdaqNtfClient(NasdaqNtfConfig config)
    : config_(std::move(config)) {}

NasdaqNtfClient::~NasdaqNtfClient() {
    close_socket();
    wipe_password();
}

void NasdaqNtfClient::close_socket() noexcept {
    if (socket_ >= 0) {
        ::close(socket_);
        socket_ = -1;
    }
    connected_ = false;
    logged_in_ = false;
}

void NasdaqNtfClient::wipe_password() noexcept {
    volatile char* password = config_.password.data();
    for (std::size_t index = 0; index < config_.password.size(); ++index)
        password[index] = '\0';
    config_.password.clear();
}

NasdaqNtfResult NasdaqNtfClient::connect_and_login(
    NasdaqOuchReportHandler handler, void* context) noexcept {
    if (socket_ >= 0) return result(NasdaqNtfStatus::AlreadyConnected);
    if (!valid_config(config_)) return result(NasdaqNtfStatus::InvalidConfiguration);
    report_handler_ = handler;
    report_context_ = context;

    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    addrinfo* addresses = nullptr;
    std::array<char, 6> port_text{};
    const auto port_chars = std::to_chars(port_text.data(), port_text.data() + port_text.size(),
                                          config_.port);
    if (port_chars.ec != std::errc{}) return result(NasdaqNtfStatus::InvalidConfiguration);
    *port_chars.ptr = '\0';
    const int resolve_status = ::getaddrinfo(config_.host.c_str(), port_text.data(),
                                              &hints, &addresses);
    if (resolve_status != 0) return result(NasdaqNtfStatus::IoError,
        std::make_error_code(std::errc::host_unreachable));

    const auto connect_deadline = Clock::now() + config_.connect_timeout;
    std::error_code last_error = std::make_error_code(std::errc::host_unreachable);
    for (auto* address = addresses; address != nullptr; address = address->ai_next) {
        const int candidate = ::socket(address->ai_family, address->ai_socktype,
                                       address->ai_protocol);
        if (candidate < 0) {
            last_error = system_error();
            continue;
        }
        const int old_flags = ::fcntl(candidate, F_GETFL, 0);
        if (old_flags < 0 || ::fcntl(candidate, F_SETFL, old_flags | O_NONBLOCK) < 0) {
            last_error = system_error();
            ::close(candidate);
            continue;
        }
        const int connect_status = ::connect(candidate, address->ai_addr,
                                              address->ai_addrlen);
        if (connect_status != 0 && errno != EINPROGRESS) {
            last_error = system_error();
            ::close(candidate);
            continue;
        }
        if (connect_status != 0) {
            pollfd descriptor{candidate, POLLOUT, 0};
            const int ready = ::poll(&descriptor, 1, timeout_ms(connect_deadline));
            if (ready <= 0) {
                last_error = ready == 0 ? std::make_error_code(std::errc::timed_out)
                                        : system_error();
                ::close(candidate);
                if (ready == 0) break;
                continue;
            }
            int socket_error = 0;
            socklen_t error_length = sizeof(socket_error);
            if (::getsockopt(candidate, SOL_SOCKET, SO_ERROR, &socket_error,
                             &error_length) != 0 || socket_error != 0) {
                last_error = socket_error != 0
                    ? std::error_code(socket_error, std::generic_category()) : system_error();
                ::close(candidate);
                continue;
            }
        }
        socket_ = candidate;
        break;
    }
    ::freeaddrinfo(addresses);
    if (socket_ < 0) return result(NasdaqNtfStatus::IoError, last_error);

    int no_delay = 1;
    if (::setsockopt(socket_, IPPROTO_TCP, TCP_NODELAY, &no_delay, sizeof(no_delay)) != 0) {
        const auto error = system_error();
        close_socket();
        return result(NasdaqNtfStatus::IoError, error);
    }
#if defined(SO_NOSIGPIPE)
    int no_sigpipe = 1;
    if (::setsockopt(socket_, SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe,
                     sizeof(no_sigpipe)) != 0) {
        const auto error = system_error();
        close_socket();
        return result(NasdaqNtfStatus::IoError, error);
    }
#endif
    connected_ = true;

    std::array<std::byte, 49> login_frame{};
    std::size_t login_size = 0;
    if (!hft::feed::encode_soup_login_request(
            config_.username, config_.password, config_.requested_session,
            config_.requested_sequence, login_frame, login_size)) {
        secure_erase(login_frame);
        close_socket();
        wipe_password();
        return result(NasdaqNtfStatus::InvalidConfiguration);
    }
    auto sent = send_frame(std::span<const std::byte>(login_frame).first(login_size),
                           Clock::now() + config_.connect_timeout);
    secure_erase(login_frame);
    wipe_password();
    if (sent.status != NasdaqNtfStatus::Ok) {
        close_socket();
        return sent;
    }
    last_receive_ = Clock::now();
    return wait_for_login();
}

NasdaqNtfResult NasdaqNtfClient::wait_for_login() noexcept {
    const auto deadline = Clock::now() + config_.connect_timeout;
    while (Clock::now() < deadline) {
        const auto short_deadline = std::min(deadline, Clock::now() +
                                                        std::chrono::milliseconds(200));
        const auto read_result = read_ready_packets(short_deadline);
        if (login_rejected_) {
            auto rejected = result(NasdaqNtfStatus::LoginRejected);
            rejected.login_reject_reason = login_reject_reason_;
            close_socket();
            return rejected;
        }
        if (packet_failed_) {
            close_socket();
            return result(packet_status_);
        }
        if (logged_in_) return result(NasdaqNtfStatus::Ok);
        if (read_result.status != NasdaqNtfStatus::Timeout &&
            read_result.status != NasdaqNtfStatus::Ok) {
            close_socket();
            return read_result;
        }
    }
    close_socket();
    return result(NasdaqNtfStatus::Timeout, std::make_error_code(std::errc::timed_out));
}

bool NasdaqNtfClient::packet_thunk(void* context,
                                   const hft::feed::SoupPacket& packet) noexcept {
    return static_cast<NasdaqNtfClient*>(context)->on_packet(packet);
}

bool NasdaqNtfClient::on_packet(const hft::feed::SoupPacket& packet) noexcept {
    using hft::feed::SoupPacketType;
    if (packet.status != hft::feed::SoupStatus::Ok) {
        packet_failed_ = true;
        packet_status_ = NasdaqNtfStatus::MalformedSoupPacket;
        return false;
    }
    switch (packet.type) {
    case SoupPacketType::Debug:
    case SoupPacketType::ServerHeartbeat:
        return true;
    case SoupPacketType::LoginAccepted:
        if (logged_in_ || !hft::feed::decode_soup_login_accepted(packet, accepted_)) {
            packet_failed_ = true;
            packet_status_ = NasdaqNtfStatus::MalformedSoupPacket;
            return false;
        }
        next_response_sequence_ = accepted_.next_sequence;
        logged_in_ = true;
        return true;
    case SoupPacketType::LoginRejected:
        if (logged_in_ || !hft::feed::decode_soup_login_rejected(packet,
                                                                 login_reject_reason_)) {
            packet_failed_ = true;
            packet_status_ = NasdaqNtfStatus::MalformedSoupPacket;
            return false;
        }
        login_rejected_ = true;
        return false;
    case SoupPacketType::SequencedData: {
        if (!logged_in_ || next_response_sequence_ == 0U ||
            next_response_sequence_ == std::numeric_limits<std::uint64_t>::max()) {
            packet_failed_ = true;
            packet_status_ = NasdaqNtfStatus::MalformedSoupPacket;
            return false;
        }
        const auto decoded = hft::order_entry::ouch5::decode_response(packet.payload);
        if (decoded.status == hft::order_entry::ouch5::CodecStatus::Malformed) {
            packet_failed_ = true;
            packet_status_ = NasdaqNtfStatus::MalformedSoupPacket;
            return false;
        }
        if (decoded.status == hft::order_entry::ouch5::CodecStatus::UnsupportedType) {
            packet_failed_ = true;
            packet_status_ = NasdaqNtfStatus::UnsupportedOuchMessage;
            return false;
        }
        const NasdaqOuchReport report{next_response_sequence_, decoded};
        ++next_response_sequence_;
        if (report_handler_ != nullptr && !report_handler_(report_context_, report)) {
            packet_failed_ = true;
            packet_status_ = NasdaqNtfStatus::HandlerStopped;
            return false;
        }
        return true;
    }
    case SoupPacketType::EndOfSession:
        end_of_session_ = true;
        return false;
    case SoupPacketType::LoginRequest:
    case SoupPacketType::UnsequencedData:
    case SoupPacketType::ClientHeartbeat:
    case SoupPacketType::LogoutRequest:
        packet_failed_ = true;
        packet_status_ = NasdaqNtfStatus::MalformedSoupPacket;
        return false;
    }
    packet_failed_ = true;
    packet_status_ = NasdaqNtfStatus::MalformedSoupPacket;
    return false;
}

NasdaqNtfResult NasdaqNtfClient::read_ready_packets(Clock::time_point deadline) noexcept {
    pollfd descriptor{socket_, POLLIN, 0};
    const int ready = ::poll(&descriptor, 1, timeout_ms(deadline));
    if (ready == 0) return result(NasdaqNtfStatus::Timeout);
    if (ready < 0) {
        if (errno == EINTR) return result(NasdaqNtfStatus::Timeout);
        return result(NasdaqNtfStatus::IoError, system_error());
    }
    if ((descriptor.revents & POLLNVAL) != 0)
        return result(NasdaqNtfStatus::IoError,
                      std::make_error_code(std::errc::io_error));

    bool received_any = false;
    bool peer_closed = false;
    for (;;) {
        const auto received = ::recv(socket_, receive_buffer_.data(), receive_buffer_.size(),
                                     MSG_DONTWAIT);
        if (received > 0) {
            received_any = true;
            last_receive_ = Clock::now();
            const auto decoded = decoder_.feed(
                std::span<const std::byte>(receive_buffer_).first(
                    static_cast<std::size_t>(received)), packet_thunk, this);
            if (decoded.status == hft::feed::SoupStreamStatus::Malformed) {
                packet_failed_ = true;
                packet_status_ = NasdaqNtfStatus::MalformedSoupPacket;
            } else if (decoded.status == hft::feed::SoupStreamStatus::HandlerStopped &&
                       !login_rejected_ && !end_of_session_) {
                packet_failed_ = true;
                if (packet_status_ == NasdaqNtfStatus::Ok)
                    packet_status_ = NasdaqNtfStatus::HandlerStopped;
            }
            if (packet_failed_ || login_rejected_ || end_of_session_) break;
            continue;
        }
        if (received == 0) {
            // Drain and classify all bytes received before EOF. A final OUCH
            // report can arrive in the same readiness cycle as a close.
            peer_closed = true;
            break;
        }
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
        return result(NasdaqNtfStatus::IoError, system_error());
    }

    if (peer_closed && decoder_.has_partial_packet()) {
        packet_failed_ = true;
        packet_status_ = NasdaqNtfStatus::MalformedSoupPacket;
    }
    if (packet_failed_) return result(packet_status_);
    if (login_rejected_) {
        auto rejected = result(NasdaqNtfStatus::LoginRejected);
        rejected.login_reject_reason = login_reject_reason_;
        return rejected;
    }
    if (end_of_session_) return result(NasdaqNtfStatus::EndOfSession);
    if (peer_closed) return result(NasdaqNtfStatus::PeerClosed);
    if ((descriptor.revents & POLLERR) != 0) {
        int socket_error = 0;
        socklen_t error_length = sizeof(socket_error);
        if (::getsockopt(socket_, SOL_SOCKET, SO_ERROR, &socket_error, &error_length) != 0)
            return result(NasdaqNtfStatus::IoError, system_error());
        return result(NasdaqNtfStatus::IoError,
            socket_error != 0 ? std::error_code(socket_error, std::generic_category())
                              : std::make_error_code(std::errc::io_error));
    }
    if ((descriptor.revents & POLLHUP) != 0 && !received_any)
        return result(NasdaqNtfStatus::PeerClosed);
    return received_any ? result(NasdaqNtfStatus::Ok)
                        : result(NasdaqNtfStatus::Timeout);
}

NasdaqNtfResult NasdaqNtfClient::send_frame(
    std::span<const std::byte> frame, Clock::time_point deadline) noexcept {
    std::size_t offset = 0;
    while (offset < frame.size()) {
        int flags = 0;
#if defined(MSG_NOSIGNAL)
        flags |= MSG_NOSIGNAL;
#endif
        const auto sent = ::send(socket_, frame.data() + offset, frame.size() - offset, flags);
        if (sent > 0) {
            offset += static_cast<std::size_t>(sent);
            continue;
        }
        if (sent < 0 && errno == EINTR) continue;
        if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            pollfd descriptor{socket_, POLLOUT, 0};
            const int ready = ::poll(&descriptor, 1, timeout_ms(deadline));
            if (ready > 0 && (descriptor.revents & POLLOUT) != 0) continue;
            if (ready == 0) return result(NasdaqNtfStatus::Timeout,
                                           std::make_error_code(std::errc::timed_out));
            if (ready < 0 && errno == EINTR) continue;
            if (ready < 0) return result(NasdaqNtfStatus::IoError, system_error());
            int socket_error = 0;
            socklen_t error_length = sizeof(socket_error);
            if (::getsockopt(socket_, SOL_SOCKET, SO_ERROR, &socket_error, &error_length) != 0)
                return result(NasdaqNtfStatus::IoError, system_error());
            return result(NasdaqNtfStatus::IoError,
                socket_error != 0 ? std::error_code(socket_error, std::generic_category())
                                  : std::make_error_code(std::errc::broken_pipe));
        }
        return result(NasdaqNtfStatus::IoError, system_error());
    }
    last_transmit_ = Clock::now();
    return result(NasdaqNtfStatus::Ok);
}

NasdaqNtfResult NasdaqNtfClient::send_test_ioc(
    hft::order_entry::ouch5::EnterOrder order) noexcept {
    using namespace hft::order_entry::ouch5;
    if (!connected_) return result(NasdaqNtfStatus::NotConnected);
    if (!logged_in_) return result(NasdaqNtfStatus::NotLoggedIn);
    if (order_send_attempted_) return result(NasdaqNtfStatus::OrderAlreadySent);
    if (config_.next_user_reference == 0U || config_.maximum_order_quantity == 0U ||
        config_.maximum_order_notional_1e4 == 0U ||
        order.quantity == 0U || order.quantity > config_.maximum_order_quantity ||
        order.quantity > 999'999U || order.price_1e4 == 0U ||
        order.price_1e4 > maximum_limit_price_1e4 ||
        order.quantity > config_.maximum_order_notional_1e4 / order.price_1e4 ||
        order.time_in_force != TimeInForce::ImmediateOrCancel)
        return result(NasdaqNtfStatus::RiskLimitRejected);

    order.user_reference = config_.next_user_reference;
    std::array<std::byte, 256> ouch_message{};
    const auto encoded = encode_enter_order(order, ouch_message);
    if (encoded.status != CodecStatus::Ok)
        return result(NasdaqNtfStatus::RiskLimitRejected);

    std::array<std::byte, 260> frame{};
    std::size_t frame_size = 0;
    if (!hft::feed::encode_soup_unsequenced(
            std::span<const std::byte>(ouch_message).first(encoded.bytes_written),
            frame, frame_size))
        return result(NasdaqNtfStatus::RiskLimitRejected);

    order_send_attempted_ = true;
    sent_user_reference_ = order.user_reference;
    const auto sent = send_frame(std::span<const std::byte>(frame).first(frame_size),
                                 Clock::now() + std::chrono::seconds(1));
    secure_erase(ouch_message);
    secure_erase(frame);
    if (sent.status != NasdaqNtfStatus::Ok) {
        close_socket();
        auto unknown = result(NasdaqNtfStatus::SendOutcomeUnknown, sent.error);
        unknown.user_reference = sent_user_reference_;
        return unknown;
    }
    auto accepted_for_send = result(NasdaqNtfStatus::Ok);
    accepted_for_send.user_reference = sent_user_reference_;
    return accepted_for_send;
}

NasdaqNtfResult NasdaqNtfClient::service_for(
    std::chrono::milliseconds duration, NasdaqOuchReportHandler handler,
    void* context) noexcept {
    if (!connected_) return result(NasdaqNtfStatus::NotConnected);
    if (!logged_in_) return result(NasdaqNtfStatus::NotLoggedIn);
    if (duration.count() < 0) return result(NasdaqNtfStatus::InvalidConfiguration);
    report_handler_ = handler;
    report_context_ = context;
    const auto deadline = Clock::now() + duration;
    while (Clock::now() < deadline) {
        const auto now = Clock::now();
        if (now - last_receive_ >= config_.heartbeat_timeout) {
            close_socket();
            return result(NasdaqNtfStatus::Timeout,
                          std::make_error_code(std::errc::timed_out));
        }
        const auto heartbeat_due = last_transmit_ + std::chrono::milliseconds(900);
        const auto receive_timeout = last_receive_ + config_.heartbeat_timeout;
        const auto wait_until = std::min(deadline, std::min(heartbeat_due, receive_timeout));
        const auto read = read_ready_packets(wait_until);
        if (read.status != NasdaqNtfStatus::Ok && read.status != NasdaqNtfStatus::Timeout) {
            close_socket();
            return read;
        }
        if (read.status == NasdaqNtfStatus::Timeout && Clock::now() < deadline &&
            Clock::now() >= heartbeat_due) {
            std::array<std::byte, 3> heartbeat{};
            std::size_t heartbeat_size = 0;
            if (!hft::feed::encode_soup_control(hft::feed::SoupPacketType::ClientHeartbeat,
                                                heartbeat, heartbeat_size)) {
                close_socket();
                return result(NasdaqNtfStatus::MalformedSoupPacket);
            }
            const auto sent = send_frame(
                std::span<const std::byte>(heartbeat).first(heartbeat_size),
                Clock::now() + std::chrono::milliseconds(500));
            if (sent.status != NasdaqNtfStatus::Ok) {
                close_socket();
                return sent;
            }
        }
    }
    return result(NasdaqNtfStatus::Ok);
}

NasdaqNtfResult NasdaqNtfClient::logout() noexcept {
    if (!connected_) return result(NasdaqNtfStatus::NotConnected);
    std::array<std::byte, 3> logout_frame{};
    std::size_t logout_size = 0;
    if (!hft::feed::encode_soup_control(hft::feed::SoupPacketType::LogoutRequest,
                                        logout_frame, logout_size)) {
        close_socket();
        return result(NasdaqNtfStatus::MalformedSoupPacket);
    }
    const auto sent = send_frame(std::span<const std::byte>(logout_frame).first(logout_size),
                                 Clock::now() + std::chrono::milliseconds(500));
    close_socket();
    return sent;
}

} // namespace hft::net
