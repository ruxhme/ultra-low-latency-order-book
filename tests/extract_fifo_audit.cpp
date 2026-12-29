#include "hft/feed/binary_file.hpp"
#include <fstream>
#include <iostream>
#include <string_view>

namespace {
struct State {
    std::uint64_t record{};
    std::uint16_t locate{};
};

std::uint64_t number(std::span<const std::byte> wire, std::size_t offset, std::size_t width) {
    std::uint64_t value{};
    for (std::size_t i = 0; i < width; ++i)
        value = value * 256 + std::to_integer<unsigned char>(wire[offset + i]);
    return value;
}

bool extract(void* opaque, std::span<const std::byte> wire) noexcept {
    auto& state = *static_cast<State*>(opaque);
    ++state.record;
    const auto type = std::to_integer<char>(wire[0]);
    const auto locate = number(wire, 1, 2);
    if (type == 'R' && std::string_view(reinterpret_cast<const char*>(wire.data() + 11), 8) == "AAPL    ")
        state.locate = static_cast<std::uint16_t>(locate);
    if (type != 'S' && (state.locate == 0 || locate != state.locate)) return true;
    char flag = '-';
    std::uint64_t id{}, replacement{}, qty{}, price{};
    switch (type) {
    case 'A': case 'F':
        id = number(wire, 11, 8);
        flag = std::to_integer<char>(wire[19]);
        qty = number(wire, 20, 4);
        price = number(wire, 32, 4);
        break;
    case 'C':
        flag = std::to_integer<char>(wire[31]);
        price = number(wire, 32, 4);
        [[fallthrough]];
    case 'E': case 'X':
        qty = number(wire, 19, 4);
        [[fallthrough]];
    case 'D':
        id = number(wire, 11, 8);
        break;
    case 'U':
        id = number(wire, 11, 8);
        replacement = number(wire, 19, 8);
        qty = number(wire, 27, 4);
        price = number(wire, 31, 4);
        break;
    case 'H': flag = std::to_integer<char>(wire[19]); break;
    case 'S': flag = std::to_integer<char>(wire[11]); break;
    default: return true;
    }
    std::cout << state.record << '\t' << number(wire, 5, 6) << '\t' << type << '\t'
        << id << '\t' << replacement << '\t' << qty << '\t' << price << '\t' << flag << '\n';
    return std::cout.good();
}
}
int main(int argc, char** argv) {
    if (argc != 2) return 2;
    std::ios::sync_with_stdio(false);
    std::ifstream input(argv[1], std::ios::binary);
    State state{};
    const auto result = hft::feed::read_binary_file_buffered(input, extract, &state);
    return state.locate != 0 && result.messages == 282229684 &&
        result.status == hft::feed::BinaryFileStatus::MissingEndOfSession ? 0 : 1;
}
