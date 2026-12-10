#include <algorithm>
#include <array>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <numeric>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

std::uint32_t be(const unsigned char* field, int length) {
    std::uint32_t result = 0;
    while (length-- != 0) result = result * 256 + *field++;
    return result;
}

struct Instrument {
    std::string symbol;
    std::uint32_t max{};
    std::uint32_t gcd{};
    std::uint64_t updates{};
    std::uint32_t scale() const { return std::gcd(gcd, 100u); }
    std::uint32_t ticks() const { return max / scale(); }
};

int main(int argc, char** argv) {
    if (argc != 2) return 2;
    std::ifstream file(argv[1], std::ios::binary);
    if (!file) return 2;
    std::array<unsigned char, 2> size;
    std::array<unsigned char, 65535> message;
    std::vector<Instrument> instruments(65536);
    for (std::uint64_t record = 1; file.read(reinterpret_cast<char*>(size.data()), 2); ++record) {
        const auto bytes = be(size.data(), 2);
        if (bytes == 0) break;
        if (bytes < 11 || !file.read(reinterpret_cast<char*>(message.data()), bytes)) return 1;
        const auto locate = be(message.data() + 1, 2);
        auto& instrument = instruments[locate];
        if (message[0] == 'R' && bytes == 39) {
            instrument.symbol.assign(reinterpret_cast<const char*>(message.data()+11), 8);
            instrument.symbol.erase(instrument.symbol.find_last_not_of(' ') + 1);
        }
        if (std::string_view("AFECXDU").find(static_cast<char>(message[0])) == std::string_view::npos) continue;
        ++instrument.updates;
        const unsigned offset = message[0] == 'U' ? 31 : (message[0] == 'A' || message[0] == 'F') ? 32 : 0;
        if (offset != 0) {
            if (bytes < offset+4) return 1;
            const auto price = be(message.data() + offset, 4);
            instrument.max = std::max(instrument.max, price);
            instrument.gcd = std::gcd(instrument.gcd, price);
        }
        if (record == 7019814) {
            std::cerr << "prior_failure: type=" << message[0] << " locate=" << locate << " symbol=" << instrument.symbol;
            if (offset != 0) std::cerr << " raw_price=" << be(message.data()+offset,4);
            std::cerr << '\n';
        }
    }
    if (file.bad()) return 1;
    const Instrument* selected = nullptr;
    for (const auto symbol : {"AAPL", "MSFT", "AMD", "SPY", "QQQ", "NVDA", "AMZN"}) {
        for (const auto& instrument : instruments) {
            if (instrument.symbol != symbol) continue;
            std::cerr << "candidate=" << symbol << " scale=" << instrument.scale()
                      << " max_ticks=" << instrument.ticks() << " updates=" << instrument.updates << '\n';
            if (!selected && instrument.ticks() > 0 && instrument.ticks() <= 20000000 && instrument.updates > 1000)
                selected = &instrument;
        }
    }
    if (!selected) {
        for (const auto& instrument : instruments)
            if (!instrument.symbol.empty() && instrument.ticks() > 0 && instrument.ticks() <= 20000000 &&
                (!selected || instrument.updates > selected->updates)) selected = &instrument;
    }
    if (!selected) return 1;
    std::cout << selected->symbol << ' ' << selected->scale() << ' ' << selected->ticks() << '\n';
}
