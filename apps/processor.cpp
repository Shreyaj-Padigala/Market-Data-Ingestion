#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <exception>
#include <format>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include "process/processor.hpp"
#include "queue/kafka_producer.hpp"  // For kRawTopic.
#include "queue/kafka_topics.hpp"

// Reads raw messages from Kafka, cleans them, and saves them as Parquet files.
// You can stop it at any time, and start it again with the same settings to continue.

namespace {

using Clock = std::chrono::steady_clock;

constexpr auto kStatusInterval = std::chrono::seconds(10);
// How long one step may wait for new messages. It's short, so Ctrl+C works right away.
constexpr auto kStepWait = std::chrono::milliseconds(100);
// How long to wait for Kafka to confirm the last commit when stopping.
constexpr auto kFinishWait = std::chrono::seconds(5);

constexpr std::string_view kUsage =
    "Usage: processor --output <folder> [settings]\n"
    "  --kafka <address>     Kafka's address (127.0.0.1:9092)\n"
    "  --topic <name>        The topic to read (xauusdt.raw)\n"
    "  --group <name>        The name that Kafka remembers our position for (processor)\n"
    "  --save-messages <n>   Save after this many messages (50000)...\n"
    "  --save-seconds <n>    ...or after this many seconds, whichever comes first (900)\n"
    "  --stop-at-end         Stop when every message in the topic is saved\n"
    "  --stop-after <n>      Stop when the first n messages of the topic are saved\n";

// Set to 1 when you press Ctrl+C, so we can shut down cleanly.
volatile std::sig_atomic_t stop_requested = 0;

void handle_stop_signal(int) { stop_requested = 1; }

struct Options {
    ProcessorSettings settings;
    bool stop_at_end = false;
    std::optional<std::int64_t> stop_after;
};

// Reads a whole number of at least 1. Throws std::invalid_argument if it's anything else.
std::int64_t read_number(std::string_view name, std::string_view text) {
    std::int64_t value = 0;
    const char* end = text.data() + text.size();
    const auto [stopped_at, error] = std::from_chars(text.data(), end, value);
    if (error != std::errc{} || stopped_at != end || value < 1) {
        throw std::invalid_argument(
            std::format("{} needs a whole number of at least 1, not \"{}\"", name, text));
    }
    return value;
}

// Throws std::invalid_argument if a setting is wrong or missing.
Options read_options(int argc, char** argv) {
    Options options;
    ProcessorSettings& settings = options.settings;
    settings.brokers = "127.0.0.1:9092";
    settings.topic = kRawTopic;
    settings.group = "processor";

    for (int i = 1; i < argc; ++i) {
        const std::string_view name = argv[i];
        if (name == "--stop-at-end") {
            options.stop_at_end = true;
            continue;
        }
        // All the other settings have a value.
        if (i + 1 == argc) throw std::invalid_argument(std::format("{} needs a value", name));
        const std::string_view value = argv[++i];
        if (name == "--kafka") {
            settings.brokers = value;
        } else if (name == "--topic") {
            settings.topic = value;
        } else if (name == "--output") {
            settings.output = value;
        } else if (name == "--group") {
            settings.group = value;
        } else if (name == "--save-messages") {
            settings.save_messages = static_cast<std::size_t>(read_number(name, value));
        } else if (name == "--save-seconds") {
            settings.save_interval = std::chrono::seconds(read_number(name, value));
        } else if (name == "--stop-after") {
            options.stop_after = read_number(name, value);
        } else {
            throw std::invalid_argument(std::format("Unknown setting: {}", name));
        }
    }
    if (settings.output.empty()) throw std::invalid_argument("--output is missing");
    return options;
}

// Returns true once Kafka answers, or false if you pressed Ctrl+C first.
bool wait_for_kafka(const std::string& brokers) {
    bool told = false;
    while (!stop_requested) {
        if (kafka_is_running(brokers, std::chrono::seconds(2))) return true;
        if (!told) std::cerr << "Kafka isn't running at " << brokers << ". Waiting for it...\n";
        told = true;
    }
    return false;
}

std::string offset_text(std::optional<std::int64_t> offset) {
    return offset ? std::to_string(*offset) : "nothing yet";
}

void print_status(const ProcessorStatus& status) {
    std::cerr << std::format(
        "{} messages, {} price updates, {} waiting in Kafka, last saved offset: {}",
        status.messages, status.price_updates, status.waiting, offset_text(status.last_saved));
    if (status.damaged > 0) std::cerr << ", " << status.damaged << " damaged lines";
    if (status.missed > 0) std::cerr << ", " << status.missed << " MISSED";
    if (!status.problem.empty()) std::cerr << ". PROBLEM: " << status.problem;
    std::cerr << '\n';
}

void print_warnings(Processor& processor) {
    for (const std::string& warning : processor.take_warnings()) {
        std::cerr << "WARNING: " << warning << '\n';
    }
}

double seconds(Clock::duration time) { return std::chrono::duration<double>(time).count(); }

int run(const Options& options) {
    std::signal(SIGINT, handle_stop_signal);
    std::signal(SIGTERM, handle_stop_signal);

    const ProcessorSettings& settings = options.settings;
    std::cerr << "Reading Kafka topic " << settings.topic << " at " << settings.brokers
              << " as group " << settings.group << '\n';
    std::cerr << "Saving to: " << settings.output.string() << '\n';
    if (!wait_for_kafka(settings.brokers)) return 0;

    const auto start = Clock::now();
    Processor processor(settings);
    std::cerr << "Last saved offset: " << offset_text(processor.status().last_saved)
              << ". Press Ctrl+C to stop.\n";

    auto next_status = Clock::now() + kStatusInterval;
    bool had_problem = false;
    while (!stop_requested) {
        // Before reading, so that it also works if there's nothing left to do.
        if (options.stop_after && processor.next_offset() >= *options.stop_after) break;
        const std::size_t count = processor.step(kStepWait);
        print_warnings(processor);

        // Tell the user once when something goes wrong, and once when it works again.
        const std::string& problem = processor.status().problem;
        if (!problem.empty() && !had_problem) {
            std::cerr << "WARNING: Kafka problem: " << problem
                      << "\n         Waiting for Kafka. No message is lost.\n";
        } else if (problem.empty() && had_problem) {
            std::cerr << "Kafka works again.\n";
        }
        had_problem = !problem.empty();

        if (Clock::now() >= next_status) {
            print_status(processor.status());
            next_status = Clock::now() + kStatusInterval;
        }
        if (options.stop_at_end && count == 0 && processor.at_end()) break;
    }

    std::cerr << "Stopping. Saving the last messages...\n";
    processor.finish(kFinishWait);
    const auto end = Clock::now();

    const ProcessorStatus& status = processor.status();
    print_status(status);
    if (!processor.is_committed()) {
        std::cerr << "Kafka didn't confirm our position, so the next start reads more messages "
                     "again. Nothing is lost or saved twice.\n";
    }
    // benchmark.sh reads these lines, so change them together. Every program on this computer
    // sees the same steady clock, so the script can compare it with the replayer's.
    std::cout << std::format("replayed: {}\nmessages: {}\nprice updates: {}\nbatches: {}\n",
                             status.replayed, status.messages, status.price_updates,
                             status.batches);
    std::cout << std::format("seconds: {:.3f}\nsaved at (steady clock): {:.3f}\n",
                             seconds(end - start), seconds(end.time_since_epoch()));
    std::cout << std::format(
        "reading Kafka: {:.3f}\nparsing: {:.3f}\ncleaning and collecting: {:.3f}\nsaving: {:.3f}\n",
        seconds(status.times.reading), seconds(status.times.parsing),
        seconds(status.times.cleaning), seconds(status.times.saving));
    return 0;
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

    // Errors like "the disk is full" end the program. Everything that was saved stays saved.
    try {
        return run(options);
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
}
