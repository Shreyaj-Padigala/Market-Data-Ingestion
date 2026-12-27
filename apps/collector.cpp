#include <chrono>
#include <csignal>
#include <iostream>
#include <string>
#include <thread>

#include "collect/blofin_client.hpp"

// Where we connect, and what we want to collect.
const std::string kWebSocketUrl = "wss://openapi.blofin.com/ws/public";
const std::string kInstrument = "XAU-USDT";

// Set to 1 when you press Ctrl+C, so we can shut down cleanly.
volatile std::sig_atomic_t stop_requested = 0;

void handle_stop_signal(int) { stop_requested = 1; }

int main() {
    std::signal(SIGINT, handle_stop_signal);
    std::signal(SIGTERM, handle_stop_signal);

    std::cerr << "Starting Market Data Collector...\n";
    std::cerr << "Connecting to WebSocket URL: " << kWebSocketUrl << '\n';
    std::cerr << "Instrument: " << kInstrument << '\n';
    std::cerr << "Press Ctrl+C to stop.\n";

    // For now, print every raw message. Later, this will save and queue them.
    BlofinClient client(kWebSocketUrl, kInstrument, [](const std::string& message) {
        std::cout << message << '\n';
    });

    client.start();

    // The client works in the background. Wait here until Ctrl+C.
    while (!stop_requested) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    client.stop();
    std::cerr << "Collector stopped.\n";
    return 0;
}
