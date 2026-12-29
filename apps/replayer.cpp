#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <format>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "clean/parser_pool.hpp"
#include "collect/recording.hpp"
#include "queue/kafka_producer.hpp"
#include "queue/kafka_topics.hpp"

// Sends a recording to a Kafka topic, as fast as possible or at its original speed.
// It refuses the live topic, because old messages must never get mixed with live ones.

namespace {

using Clock = std::chrono::steady_clock;

constexpr std::string_view kUsage =
    "Usage: replayer <recording file> --topic <name> [settings]\n"
    "  --kafka <address>   Kafka's address (127.0.0.1:9092)\n"
    "  --original-speed    Wait between messages, like when they were recorded\n";

constexpr auto kStatusInterval = std::chrono::seconds(10);
constexpr auto kTopicWait = std::chrono::seconds(10);
// How long one attempt to queue or confirm messages may take, before we look for Ctrl+C.
constexpr auto kSendWait = std::chrono::milliseconds(200);
// How long to wait for the last confirmations after Ctrl+C.
constexpr auto kStopWait = std::chrono::seconds(10);

constexpr std::size_t kThreads = 4;        // For counting the price updates.
constexpr std::size_t kParseBatch = 1024;  // Messages given to the pool at a time.

// Set to 1 when you press Ctrl+C, so we can shut down cleanly.
volatile std::sig_atomic_t stop_requested = 0;

void handle_stop_signal(int) { stop_requested = 1; }

struct Options {
    std::filesystem::path recording;
    std::string brokers = "127.0.0.1:9092";
    std::string topic;
    bool original_speed = false;
};

// Throws std::invalid_argument if a setting is wrong or missing.
Options read_options(int argc, char** argv) {
    Options options;
    for (int i = 1; i < argc; ++i) {
        const std::string_view name = argv[i];
        if (name == "--original-speed") {
            options.original_speed = true;
        } else if (name == "--kafka" || name == "--topic") {
            if (i + 1 == argc) throw std::invalid_argument(std::format("{} needs a value", name));
            (name == "--kafka" ? options.brokers : options.topic) = argv[++i];
        } else if (name.starts_with("--") || !options.recording.empty()) {
            throw std::invalid_argument(std::format("Unknown setting: {}", name));
        } else {
            options.recording = name;
        }
    }
    if (options.recording.empty()) throw std::invalid_argument("The recording file is missing");
    if (options.topic.empty()) throw std::invalid_argument("--topic is missing");
    if (options.topic == kRawTopic) {
        throw std::invalid_argument(std::format(
            "{} is the live topic, so replaying into it isn't allowed. Choose another one",
            kRawTopic));
    }
    return options;
}

// A whole recording in memory, so that reading the file doesn't slow down the sending.
struct Recording {
    std::vector<RecordedMessage> messages;
    // What had been sent after each message, so that we can also report on a part of it.
    std::vector<std::uint64_t> price_updates;
    std::vector<std::uint64_t> json_bytes;
};

Recording load(const std::filesystem::path& path) {
    Recording recording;
    RecordingReader reader(path);
    for (RecordedMessage message; reader.next(message);) {
        recording.messages.push_back(std::move(message));
    }
    if (recording.messages.empty()) throw std::runtime_error("The recording holds no messages");
    if (reader.skipped_lines() > 0) {
        std::cerr << "Skipped " << reader.skipped_lines() << " damaged lines\n";
    }

    // Count the price updates like parser_bench: price levels and trades.
    ParserPool pool(kThreads);
    std::vector<std::string_view> texts;
    std::uint64_t updates = 0;
    std::uint64_t bytes = 0;
    for (std::size_t begin = 0; begin < recording.messages.size(); begin += kParseBatch) {
        const std::size_t end = std::min(begin + kParseBatch, recording.messages.size());
        texts.clear();
        for (std::size_t i = begin; i < end; ++i) texts.push_back(recording.messages[i].json);
        for (const ParsedMessage& message : pool.parse(texts)) {
            updates += message.book.asks.size() + message.book.bids.size() + message.trades.size();
            recording.price_updates.push_back(updates);
        }
        for (const std::string_view text : texts) {
            bytes += text.size();
            recording.json_bytes.push_back(bytes);
        }
    }
    return recording;
}

// Waits until `time`, or until you press Ctrl+C.
void sleep_until(Clock::time_point time) {
    while (!stop_requested && Clock::now() < time) {
        std::this_thread::sleep_until(std::min(time, Clock::now() + kSendWait));
    }
}

std::string counts_text(const DeliveryCounts& counts) {
    return std::format("{} sent, {} delivered, {} waiting, {} failed", counts.submitted,
                       counts.delivered, counts.waiting(), counts.failed);
}

// Returns false if a message wasn't delivered, or if it was stopped early.
bool run(const Options& options) {
    std::signal(SIGINT, handle_stop_signal);
    std::signal(SIGTERM, handle_stop_signal);

    const Recording recording = load(options.recording);
    const std::vector<RecordedMessage>& messages = recording.messages;
    std::cerr << std::format("Sending {} messages to topic {} at {}, {}\n", messages.size(),
                             options.topic, options.brokers,
                             options.original_speed ? "at their original speed"
                                                    : "as fast as possible");

    // Before the clock starts, so that creating the topic doesn't count.
    create_topic(options.brokers, options.topic, kTopicWait);
    KafkaProducer producer(options.brokers, options.topic);

    const auto start = Clock::now();
    auto next_status = start + kStatusInterval;
    const auto print_progress = [&] {
        if (Clock::now() < next_status) return;
        std::cerr << counts_text(producer.counts());
        const std::string problem = producer.problem();
        if (!problem.empty()) std::cerr << ". PROBLEM: " << problem;
        std::cerr << '\n';
        next_status += kStatusInterval;
    };

    // The queue holds 100,000 messages. send() counts a message as failed if the queue stays
    // full, so wait for room first. This is the only thread that sends, so the room stays ours.
    constexpr std::uint64_t kMostWaiting = 90'000;
    auto send_time = start;
    for (std::size_t i = 0; i < messages.size() && !stop_requested; ++i) {
        if (options.original_speed && i > 0) {
            // The recorded clock is sometimes set back. Don't wait then.
            const auto pause = std::chrono::microseconds(messages[i].arrival_us -
                                                         messages[i - 1].arrival_us);
            send_time += std::max(pause, std::chrono::microseconds(0));
            sleep_until(send_time);
        }
        while (!stop_requested && producer.counts().waiting() >= kMostWaiting) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            print_progress();
        }
        if (stop_requested) break;
        producer.send(messages[i].arrival_us, messages[i].json, std::chrono::seconds(60));
        print_progress();
    }

    while (!stop_requested && !producer.flush(kSendWait)) print_progress();
    if (stop_requested) producer.flush(kStopWait);
    const auto end = Clock::now();

    const DeliveryCounts counts = producer.counts();
    const double seconds = std::chrono::duration<double>(end - start).count();
    // Messages are sent in order, so the speeds are about the first `submitted` of them.
    const std::size_t sent = counts.submitted;
    const double updates = sent == 0 ? 0 : static_cast<double>(recording.price_updates[sent - 1]);
    const double bytes = sent == 0 ? 0 : static_cast<double>(recording.json_bytes[sent - 1]);

    // benchmark.sh reads these lines, so change them together.
    std::cout << std::format("sent: {}\ndelivered: {}\nfailed: {}\n", counts.submitted,
                             counts.delivered, counts.failed);
    std::cout << std::format("price updates: {:.0f}\nMB of JSON: {:.3f}\n", updates, bytes / 1e6);
    std::cout << std::format("seconds: {:.3f}\nstarted at (steady clock): {:.3f}\n", seconds,
                             std::chrono::duration<double>(start.time_since_epoch()).count());
    std::cout << std::format(
        "messages/second: {:.0f}\nprice updates/second: {:.0f}\nMB/second: {:.1f}\n",
        static_cast<double>(sent) / seconds, updates / seconds, bytes / 1e6 / seconds);

    if (counts.delivered < counts.submitted) {
        std::cerr << "WARNING: " << counts.submitted - counts.delivered
                  << " messages weren't delivered. " << producer.problem() << '\n';
    }
    if (sent < messages.size()) {
        std::cerr << "Stopped early, after " << sent << " of " << messages.size()
                  << " messages\n";
    }
    return counts.delivered == messages.size();
}

}  // namespace

int main(int argc, char** argv) {
    Options options;
    try {
        options = read_options(argc, argv);
    } catch (const std::exception& e) {
        std::cerr << e.what() << "\n\n" << kUsage;
        return 2;
    }
    try {
        return run(options) ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
}
