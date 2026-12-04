#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>
#include <system_error>

namespace hft::net {

using PacketHandler = bool (*)(void* context, std::span<const std::byte> packet) noexcept;
// PacketHandler receives an empty span on each receive timeout as an idle tick.

class UdpMulticastReceiver final {
public:
    UdpMulticastReceiver() = default;
    ~UdpMulticastReceiver();
    UdpMulticastReceiver(const UdpMulticastReceiver&) = delete;
    UdpMulticastReceiver& operator=(const UdpMulticastReceiver&) = delete;

    [[nodiscard]] std::error_code open(std::span<const char> group,
                                       std::uint16_t port,
                                       std::span<const char> interface_address = {},
                                       int receive_buffer_bytes = 32 * 1024 * 1024) noexcept;
    [[nodiscard]] std::error_code request_retransmission(
        std::span<const std::byte> session, std::uint64_t first_sequence,
        std::uint16_t requested_count, std::span<const char> server_address,
        std::uint16_t server_port) noexcept;
    void run(std::atomic<bool>& stop, PacketHandler handler, void* context,
             std::error_code& error) noexcept;
    void run_with_backup(UdpMulticastReceiver& backup,
                         std::atomic<bool>& stop, PacketHandler handler,
                         void* context, std::error_code& error) noexcept;

private:
    static void run_sockets(int primary_socket, int backup_socket,
                            std::atomic<bool>& stop, PacketHandler handler,
                            void* context, std::error_code& error) noexcept;
    int socket_{-1};
};

} // namespace hft::net
