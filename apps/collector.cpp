#include <iostream>
#include <string_view>

constexpr std::string_view kWebSocketURL = "wss://openapi.blofin.com/ws/public";
constexpr std::string_view kInstruument = "XAU-USDT";


int main() {
    std::cout << "Starting Market Data Collector...\n";
    std::cout << "Connecting to WebSocket URL: " << kWebSocketURL << "\n";
    std::cout << "Instrument: " << kInstruument << "\n";

    return 0;
}
