#include "hft/net/udp_multicast_receiver.hpp"

#include "hft/feed/moldudp64.hpp"

#include <array>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <string>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#if defined(__linux__)
#include <sys/uio.h>
#endif

namespace hft::net {
namespace {

std::error_code system_error() noexcept {
    return {errno, std::generic_category()};
}

} // namespace

UdpMulticastReceiver::~UdpMulticastReceiver() {
    if (socket_ >= 0) ::close(socket_);
}

std::error_code UdpMulticastReceiver::open(std::span<const char> group,
                                           std::uint16_t port,
                                           std::span<const char> interface_address,
                                           int receive_buffer_bytes) noexcept {
    if (socket_ >= 0) return std::make_error_code(std::errc::already_connected);
    if (group.empty() || port == 0 || receive_buffer_bytes <= 0)
        return std::make_error_code(std::errc::invalid_argument);

    try {
        const std::string group_text(group.data(), group.size());
        const std::string interface_text = interface_address.empty()
                                               ? std::string("0.0.0.0")
                                               : std::string(interface_address.data(), interface_address.size());
        in_addr group_addr{};
        in_addr interface_addr{};
        if (::inet_pton(AF_INET, group_text.c_str(), &group_addr) != 1 ||
            !IN_MULTICAST(ntohl(group_addr.s_addr)) ||
            ::inet_pton(AF_INET, interface_text.c_str(), &interface_addr) != 1)
            return std::make_error_code(std::errc::invalid_argument);

        socket_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (socket_ < 0) return system_error();

        int reuse = 1;
        if (::setsockopt(socket_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) != 0) {
            const auto error = system_error();
            ::close(socket_);
            socket_ = -1;
            return error;
        }
        (void)::setsockopt(socket_, SOL_SOCKET, SO_RCVBUF, &receive_buffer_bytes,
                           sizeof(receive_buffer_bytes));

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(port);
        address.sin_addr.s_addr = htonl(INADDR_ANY);
        if (::bind(socket_, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
            const auto error = system_error();
            ::close(socket_);
            socket_ = -1;
            return error;
        }

        ip_mreq membership{};
        membership.imr_multiaddr = group_addr;
        membership.imr_interface = interface_addr;
        if (::setsockopt(socket_, IPPROTO_IP, IP_ADD_MEMBERSHIP, &membership,
                         sizeof(membership)) != 0) {
            const auto error = system_error();
            ::close(socket_);
            socket_ = -1;
            return error;
        }
        return {};
    } catch (...) {
        if (socket_ >= 0) {
            ::close(socket_);
            socket_ = -1;
        }
        return std::make_error_code(std::errc::not_enough_memory);
    }
}

std::error_code UdpMulticastReceiver::request_retransmission(
    std::span<const std::byte> session, std::uint64_t first_sequence,
    std::uint16_t requested_count, std::span<const char> server_address,
    std::uint16_t server_port) noexcept {
    if (socket_ < 0 || session.size() != 10U || requested_count == 0U ||
        requested_count == UINT16_MAX || server_address.empty() || server_port == 0U)
        return std::make_error_code(std::errc::invalid_argument);

    std::array<char, INET_ADDRSTRLEN> address_text{};
    if (server_address.size() >= address_text.size())
        return std::make_error_code(std::errc::invalid_argument);
    std::memcpy(address_text.data(), server_address.data(), server_address.size());
    in_addr address{};
    if (::inet_pton(AF_INET, address_text.data(), &address) != 1)
        return std::make_error_code(std::errc::invalid_argument);

    std::array<std::byte, 20> request{};
    if (!feed::encode_moldudp64_request(session, first_sequence, requested_count, request))
        return std::make_error_code(std::errc::invalid_argument);

    sockaddr_in destination{};
    destination.sin_family = AF_INET;
    destination.sin_port = htons(server_port);
    destination.sin_addr = address;
    const auto sent = ::sendto(socket_, request.data(), request.size(), 0,
                               reinterpret_cast<const sockaddr*>(&destination), sizeof(destination));
    if (sent < 0) return system_error();
    if (static_cast<std::size_t>(sent) != request.size())
        return std::make_error_code(std::errc::io_error);
    return {};
}

void UdpMulticastReceiver::run(std::atomic<bool>& stop, PacketHandler handler,
                               void* context, std::error_code& error) noexcept {
    run_sockets(socket_, -1, stop, handler, context, error);
}

void UdpMulticastReceiver::run_with_backup(UdpMulticastReceiver& backup,
                                           std::atomic<bool>& stop,
                                           PacketHandler handler, void* context,
                                           std::error_code& error) noexcept {
    if (backup.socket_ < 0 || backup.socket_ == socket_) {
        error = std::make_error_code(std::errc::invalid_argument);
        return;
    }
    run_sockets(socket_, backup.socket_, stop, handler, context, error);
}

void UdpMulticastReceiver::run_sockets(int primary_socket, int backup_socket,
                                       std::atomic<bool>& stop, PacketHandler handler,
                                       void* context, std::error_code& error) noexcept {
    error.clear();
    if (primary_socket < 0 && backup_socket >= 0) {
        primary_socket = backup_socket;
        backup_socket = -1;
    }
    if (primary_socket < 0 || handler == nullptr) {
        error = std::make_error_code(std::errc::bad_file_descriptor);
        return;
    }

#if defined(__linux__)
    constexpr std::size_t batch_size = 16;
    constexpr std::size_t max_datagram = 2048;
    struct Batch {
        std::array<std::array<std::byte, max_datagram>, batch_size> buffers{};
        std::array<iovec, batch_size> vectors{};
        std::array<sockaddr_in, batch_size> peers{};
        std::array<mmsghdr, batch_size> messages{};
    };
    std::array<int, 2> sockets{primary_socket, backup_socket};
    const nfds_t descriptor_count = backup_socket >= 0 ? 2U : 1U;
    std::array<pollfd, 2> descriptors{};
    std::array<Batch, 2> batches{};
    for (nfds_t source = 0; source < descriptor_count; ++source) {
        descriptors[source] = {sockets[source], POLLIN, 0};
        auto& batch = batches[source];
        for (std::size_t index = 0; index < batch_size; ++index) {
            batch.vectors[index].iov_base = batch.buffers[index].data();
            batch.vectors[index].iov_len = batch.buffers[index].size();
            batch.messages[index].msg_hdr.msg_name = &batch.peers[index];
            batch.messages[index].msg_hdr.msg_namelen = sizeof(batch.peers[index]);
            batch.messages[index].msg_hdr.msg_iov = &batch.vectors[index];
            batch.messages[index].msg_hdr.msg_iovlen = 1;
        }
    }

    while (!stop.load(std::memory_order_relaxed)) {
        const int ready = ::poll(descriptors.data(), descriptor_count, 200);
        if (ready == 0) {
            if (!handler(context, {})) return;
            continue;
        }
        if (ready < 0) {
            if (errno == EINTR) continue;
            error = system_error();
            return;
        }
        for (nfds_t source = 0; source < descriptor_count; ++source) {
            if ((descriptors[source].revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                descriptors[source].fd = -1;
                sockets[source] = -1;
                if (descriptors[0].fd < 0 && (descriptor_count == 1U || descriptors[1].fd < 0)) {
                    error = std::make_error_code(std::errc::io_error);
                    return;
                }
                continue;
            }
            if ((descriptors[source].revents & POLLIN) == 0) continue;
            auto& batch = batches[source];
            for (auto& message : batch.messages) {
                message.msg_len = 0;
                message.msg_hdr.msg_flags = 0;
                message.msg_hdr.msg_namelen = sizeof(sockaddr_in);
            }
            const int received = ::recvmmsg(sockets[source], batch.messages.data(),
                                            static_cast<unsigned>(batch_size), MSG_DONTWAIT, nullptr);
            if (received < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) continue;
                descriptors[source].fd = -1;
                sockets[source] = -1;
                if (descriptors[0].fd < 0 && (descriptor_count == 1U || descriptors[1].fd < 0)) {
                    error = system_error();
                    return;
                }
                continue;
            }
            for (int index = 0; index < received; ++index) {
                const auto message_index = static_cast<std::size_t>(index);
                if ((batch.messages[message_index].msg_hdr.msg_flags & MSG_TRUNC) != 0) {
                    continue;
                }
                const auto length = static_cast<std::size_t>(batch.messages[message_index].msg_len);
                if (!handler(context, {batch.buffers[message_index].data(), length})) return;
            }
        }
    }
#else
    constexpr std::size_t max_datagram = 2048;
    std::array<int, 2> sockets{primary_socket, backup_socket};
    const nfds_t descriptor_count = backup_socket >= 0 ? 2U : 1U;
    std::array<pollfd, 2> descriptors{};
    std::array<std::array<std::byte, max_datagram>, 2> buffers{};
    for (nfds_t source = 0; source < descriptor_count; ++source)
        descriptors[source] = {sockets[source], POLLIN, 0};
    while (!stop.load(std::memory_order_relaxed)) {
        const int ready = ::poll(descriptors.data(), descriptor_count, 200);
        if (ready == 0) {
            if (!handler(context, {})) return;
            continue;
        }
        if (ready < 0) {
            if (errno == EINTR) continue;
            error = system_error();
            return;
        }
        for (nfds_t source = 0; source < descriptor_count; ++source) {
            if ((descriptors[source].revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                descriptors[source].fd = -1;
                sockets[source] = -1;
                if (descriptors[0].fd < 0 && (descriptor_count == 1U || descriptors[1].fd < 0)) {
                    error = std::make_error_code(std::errc::io_error);
                    return;
                }
                continue;
            }
            if ((descriptors[source].revents & POLLIN) == 0) continue;
            auto& buffer = buffers[source];
            const auto length = ::recv(sockets[source], buffer.data(), buffer.size(), MSG_TRUNC);
            if (length < 0) {
                if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
                descriptors[source].fd = -1;
                sockets[source] = -1;
                if (descriptors[0].fd < 0 && (descriptor_count == 1U || descriptors[1].fd < 0)) {
                    error = system_error();
                    return;
                }
                continue;
            }
            if (static_cast<std::size_t>(length) > buffer.size()) {
                continue;
            }
            if (!handler(context, {buffer.data(), static_cast<std::size_t>(length)})) return;
        }
    }
#endif
}

} // namespace hft::net
