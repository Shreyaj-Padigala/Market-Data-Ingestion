#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <exception>
#include <format>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>

#include "collect/blofin_client.hpp"
#include "collect/recording.hpp"

// Where we connect, and what we want to collect.
const std::string kWebSocketUrl = "wss://openapi.blofin.com/ws/public";
const std::string kInstrument = "XAU-USDT";

// Where recordings go, and how often we print progress.
const std::string kRecordingFolder = "data/recordings";
constexpr auto kStatusInterval = std::chrono::seconds(10);

// Set to 1 when you press Ctrl+C, so we can shut down cleanly.
volatile std::sig_atomic_t stop_requested = 0;

void handle_stop_signal(int) { stop_requested = 1; }

// Builds a file name like data/recordings/XAU-USDT_2026-12-27T170512Z.txt
// from the current UTC time. No colons, because Windows doesn't allow them in file names.
std::string make_recording_path() {
    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    return std::format("{}/{}_{:%Y-%m-%dT%H%M%S}Z.txt", kRecordingFolder, kInstrument, now);
}

int run() {
    std::signal(SIGINT, handle_stop_signal);
    std::signal(SIGTERM, handle_stop_signal);

    // Open the file before connecting, so a problem here stops us before we start.
    RecordingWriter writer(make_recording_path());

    std::cerr << "Starting Market Data Collector...\n";
    std::cerr << "Connecting to WebSocket URL: " << kWebSocketUrl << '\n';
    std::cerr << "Instrument: " << kInstrument << '\n';
    std::cerr << "Recording to: " << writer.path().string() << '\n';
    std::cerr << "Press Ctrl+C to stop.\n";

    // These are shared between BloFin's background thread and this main thread.
    // std::atomic values can be safely read and changed from both at once.
    std::atomic<std::uint64_t> saved_count{0};
    std::atomic<bool> write_failed{false};
    // A std::string isn't atomic, so a mutex makes sure only one thread uses it at a time.
    std::mutex error_mutex;
    std::string write_error;

    // This runs on BloFin's background thread, once per message.
    BlofinClient client(kWebSocketUrl, kInstrument, [&](const std::string& message) {
        const std::int64_t arrival_us = now_unix_us();  // Take the time first.
        if (write_failed) return;  // After a failed write, save nothing more.

        // An exception must not escape into the WebSocket library's thread (it would crash
        // the program), so catch it here and let the main thread report it.
        try {
            writer.write(arrival_us, message);
            ++saved_count;
        } catch (const std::exception& e) {
            {
                std::lock_guard lock(error_mutex);
                write_error = e.what();
            }
            write_failed = true;
        }
    });

    client.start();

    // The client works in the background. Wait here until Ctrl+C or a failed write,
    // printing progress every 10 seconds.
    auto next_status = std::chrono::steady_clock::now() + kStatusInterval;
    while (!stop_requested && !write_failed) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        if (std::chrono::steady_clock::now() >= next_status) {
            std::cerr << "Saved " << saved_count << " messages\n";
            next_status += kStatusInterval;
        }
    }

    // After stop() returns, the background thread is done, so no more messages arrive.
    client.stop();

    if (write_failed) {
        std::lock_guard lock(error_mutex);
        std::cerr << "Stopped because a write failed: " << write_error << '\n';
        return 1;
    }

    std::cerr << "Collector stopped. Saved " << saved_count << " messages to "
              << writer.path().string() << '\n';
    return 0;
}

int main() {
    // Catch errors like "can't create the recording file" and report them clearly.
    try {
        return run();
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
}
