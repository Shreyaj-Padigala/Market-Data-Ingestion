#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <exception>
#include <format>
#include <iostream>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>

#include "collect/blofin_client.hpp"
#include "collect/recording.hpp"
#include "queue/kafka_producer.hpp"

// Where we connect, and what we want to collect.
const std::string kWebSocketUrl = "wss://openapi.blofin.com/ws/public";
const std::string kInstrument = "XAU-USDT";

// Where recordings go, and how often we print progress.
const std::string kRecordingFolder = "data/recordings";
constexpr auto kStatusInterval = std::chrono::seconds(10);

// How long one message may wait for space in the Kafka queue. It's short, because the thread
// that waits is the one that receives and records messages.
constexpr auto kKafkaQueueWait = std::chrono::milliseconds(10);
// How long to wait for Kafka's last answers when stopping.
constexpr auto kKafkaFlushWait = std::chrono::seconds(10);

// Set to 1 when you press Ctrl+C, so we can shut down cleanly.
volatile std::sig_atomic_t stop_requested = 0;

void handle_stop_signal(int) { stop_requested = 1; }

// Builds a file name like data/recordings/XAU-USDT_2026-12-27T170512Z.txt
// from the current UTC time. No colons, because Windows doesn't allow them in file names.
std::string make_recording_path() {
    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    return std::format("{}/{}_{:%Y-%m-%dT%H%M%S}Z.txt", kRecordingFolder, kInstrument, now);
}

// Describes the Kafka counts for the progress line.
std::string kafka_status(const KafkaProducer& kafka) {
    const DeliveryCounts counts = kafka.counts();
    return std::format("Kafka: {} delivered, {} waiting, {} failed", counts.delivered,
                       counts.waiting(), counts.failed);
}

// Waits for the last answers, then reports how many messages didn't reach Kafka.
void finish_kafka(KafkaProducer& kafka, std::uint64_t saved) {
    if (kafka.counts().waiting() > 0) {
        std::cerr << "Waiting up to " << kKafkaFlushWait.count()
                  << " seconds for Kafka to confirm the last messages...\n";
    }
    kafka.flush(kKafkaFlushWait);

    // Compare with the recording, because it has every message.
    const std::uint64_t delivered = kafka.counts().delivered;
    std::cerr << "Kafka confirmed " << delivered << " of " << saved << " saved messages\n";
    if (delivered < saved) {
        std::cerr << "WARNING: " << saved - delivered
                  << " messages weren't delivered to Kafka. They are in the recording.\n";
    }
}

// `kafka_address` is empty if we should only record.
int run(const std::optional<std::string>& kafka_address) {
    std::signal(SIGINT, handle_stop_signal);
    std::signal(SIGTERM, handle_stop_signal);

    // Open the file before connecting, so a problem here stops us before we start.
    RecordingWriter writer(make_recording_path());

    std::cerr << "Starting Market Data Collector...\n";
    std::cerr << "Connecting to WebSocket URL: " << kWebSocketUrl << '\n';
    std::cerr << "Instrument: " << kInstrument << '\n';
    std::cerr << "Recording to: " << writer.path().string() << '\n';
    if (kafka_address) {
        std::cerr << "Sending to Kafka: " << *kafka_address << ", topic " << kRawTopic << '\n';
    }
    std::cerr << "Press Ctrl+C to stop.\n";

    // Must be created before the client, so it still exists while the client uses it.
    std::optional<KafkaProducer> kafka;
    if (kafka_address) kafka.emplace(*kafka_address, std::string(kRawTopic));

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
            return;  // Kafka only gets messages that are in the recording.
        }

        // The message is safe now, so a problem with Kafka must not stop the recording.
        // finish_kafka() finds every message that's missing, whatever the reason.
        if (kafka) {
            try {
                kafka->send(arrival_us, message, kKafkaQueueWait);
            } catch (const std::exception& e) {
                std::cerr << "WARNING: can't send a message to Kafka: " << e.what() << '\n';
            }
        }
    });

    client.start();

    // The client works in the background. Wait here until Ctrl+C or a failed write,
    // printing progress every 10 seconds.
    auto next_status = std::chrono::steady_clock::now() + kStatusInterval;
    bool kafka_has_problem = false;
    while (!stop_requested && !write_failed) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        if (std::chrono::steady_clock::now() >= next_status) {
            std::cerr << "Saved " << saved_count << " messages";
            if (kafka) std::cerr << ". " << kafka_status(*kafka);
            std::cerr << '\n';
            next_status += kStatusInterval;
        }

        // Tell the user once when Kafka stops working, and once when it works again.
        if (kafka) {
            const std::string problem = kafka->problem();
            if (!problem.empty() && !kafka_has_problem) {
                std::cerr << "WARNING: Kafka problem: " << problem
                          << "\n         Still recording. Messages wait in memory until Kafka "
                             "works again.\n";
            } else if (problem.empty() && kafka_has_problem) {
                std::cerr << "Kafka works again. " << kafka_status(*kafka) << '\n';
            }
            kafka_has_problem = !problem.empty();
        }
    }

    // After stop() returns, the background thread is done, so no more messages arrive.
    client.stop();

    if (kafka) finish_kafka(*kafka, saved_count);

    if (write_failed) {
        std::lock_guard lock(error_mutex);
        std::cerr << "Stopped because a write failed: " << write_error << '\n';
        return 1;
    }

    std::cerr << "Collector stopped. Saved " << saved_count << " messages to "
              << writer.path().string() << '\n';
    return 0;
}

int main(int argc, char** argv) {
    // The only setting is --kafka <address>, and it's optional.
    std::optional<std::string> kafka_address;
    if (argc == 3 && std::string_view(argv[1]) == "--kafka") {
        kafka_address = argv[2];
    } else if (argc != 1) {
        std::cerr << "Usage: collector [--kafka <address>]\n"
                     "Example: collector --kafka 127.0.0.1:9092\n";
        return 2;
    }

    // Catch errors like "can't create the recording file" and report them clearly.
    try {
        return run(kafka_address);
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
}
