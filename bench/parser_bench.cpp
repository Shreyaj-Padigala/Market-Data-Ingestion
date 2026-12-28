#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <format>
#include <fstream>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "clean/parser_pool.hpp"
#include "collect/recording.hpp"

// Measures how fast ParserPool parses recordings, with different numbers of threads.
// Usage: parser_bench <recording file> [more recording files]

namespace {

using Clock = std::chrono::steady_clock;  // Never jumps, unlike the time of day.

constexpr std::size_t kBatchSize = 1024;  // Messages given to the pool at a time.
constexpr auto kWarmUpTime = std::chrono::milliseconds(500);
constexpr auto kRunTime = std::chrono::seconds(3);
constexpr std::size_t kRepeats = 3;  // Odd, so there is always a middle result.

// All the messages, in memory.
struct Recording {
    std::vector<std::string> messages;
    std::uint64_t json_bytes = 0;
    std::uint64_t skipped_lines = 0;
};

// What parsing the whole recording once produces.
struct Totals {
    std::uint64_t price_updates = 0;
    std::uint64_t errors = 0;

    bool operator==(const Totals&) const = default;
};

// The results for one number of threads.
struct Measurement {
    std::size_t threads = 0;
    std::vector<double> passes_per_second;  // One for each repeat.
};

Recording load(std::span<char*> paths) {
    Recording recording;
    for (const char* path : paths) {
        RecordingReader reader(path);
        RecordedMessage message;
        while (reader.next(message)) {
            recording.json_bytes += message.json.size();
            recording.messages.push_back(std::move(message.json));
        }
        recording.skipped_lines += reader.skipped_lines();
    }
    if (recording.messages.empty()) throw std::runtime_error("The recordings hold no messages");
    return recording;
}

// 1, 2, 4, 8 and this computer's own thread count, in order and without repeats.
std::vector<std::size_t> thread_counts() {
    std::vector<std::size_t> counts = {1, 2, 4, 8};
    const std::size_t computer = std::thread::hardware_concurrency();  // 0 if unknown.
    if (computer > 0) counts.push_back(computer);
    std::sort(counts.begin(), counts.end());
    counts.erase(std::unique(counts.begin(), counts.end()), counts.end());
    return counts;
}

// Parses the whole recording once, one batch at a time, and hands each batch of results
// to `use_results`.
template <typename Function>
void parse_all(ParserPool& pool, std::span<const std::string_view> messages,
               Function use_results) {
    while (!messages.empty()) {
        const auto batch = messages.first(std::min(kBatchSize, messages.size()));
        use_results(pool.parse(batch));
        messages = messages.subspan(batch.size());
    }
}

// Parses the whole recording once and counts what came out. This isn't timed.
Totals count_totals(ParserPool& pool, std::span<const std::string_view> messages) {
    Totals totals;
    parse_all(pool, messages, [&](std::span<const ParsedMessage> results) {
        for (const ParsedMessage& message : results) {
            // A price update is one price level in a book message, or one trade.
            // These lists are empty for every other type, including tickers and errors.
            totals.price_updates +=
                message.book.asks.size() + message.book.bids.size() + message.trades.size();
            if (message.type == MessageType::error) ++totals.errors;
        }
    });
    return totals;
}

// Parses the whole recording again and again until `minimum` time has passed.
// Returns how many times per second it got through the recording.
double measure(ParserPool& pool, std::span<const std::string_view> messages,
               Clock::duration minimum) {
    std::uint64_t passes = 0;
    const auto start = Clock::now();
    Clock::duration elapsed{};
    do {
        parse_all(pool, messages, [](std::span<const ParsedMessage>) {});
        ++passes;
        elapsed = Clock::now() - start;
    } while (elapsed < minimum);
    return static_cast<double>(passes) / std::chrono::duration<double>(elapsed).count();
}

double middle(std::vector<double> values) {
    std::sort(values.begin(), values.end());
    return values[values.size() / 2];
}

std::string cpu_name() {
    std::ifstream file("/proc/cpuinfo");  // Only exists on Linux.
    std::string line;
    while (std::getline(file, line)) {
        const auto colon = line.find(": ");
        if (line.starts_with("model name") && colon != std::string::npos) {
            return line.substr(colon + 2);
        }
    }
    return "unknown";
}

// 1234567.8 -> "1,234,568"
std::string with_commas(double value) {
    std::string text = std::format("{:.0f}", value);
    for (auto i = static_cast<std::ptrdiff_t>(text.size()) - 3; i > 0; i -= 3) {
        text.insert(static_cast<std::size_t>(i), ",");
    }
    return text;
}

void run(std::span<char*> paths) {
#ifndef NDEBUG
    std::cout << "WARNING: this isn't a Release build, so the speeds mean nothing.\n\n";
#endif

    const Recording recording = load(paths);
    const std::vector<std::string_view> messages(recording.messages.begin(),
                                                 recording.messages.end());
    const auto message_count = static_cast<double>(messages.size());
    const auto json_bytes = static_cast<double>(recording.json_bytes);

    // Count once with one thread. Every other pool must get the same totals.
    const Totals totals = [&] {
        ParserPool pool(1);
        return count_totals(pool, messages);
    }();

    std::cout << "CPU:              " << cpu_name() << '\n';
    std::cout << "CPU threads:      " << std::thread::hardware_concurrency() << '\n';
    std::cout << "Messages:         " << with_commas(message_count) << '\n';
    std::cout << "Price updates:    " << with_commas(static_cast<double>(totals.price_updates))
              << '\n';
    std::cout << std::format("Average size:     {:.1f} bytes of JSON per message\n",
                             json_bytes / message_count);
    std::cout << "Parse errors:     " << totals.errors << '\n';
    std::cout << "Skipped lines:    " << recording.skipped_lines << '\n';
    std::cout << "Batch size:       " << kBatchSize << " messages\n\n";

    std::vector<Measurement> measurements;
    for (const std::size_t threads : thread_counts()) measurements.push_back({threads, {}});

    // Go through all the thread counts, then start again, instead of doing 3 runs in a row.
    // If the computer slows down as it warms up, that affects every thread count, not just one.
    for (std::size_t repeat = 1; repeat <= kRepeats; ++repeat) {
        for (Measurement& measurement : measurements) {
            ParserPool pool(measurement.threads);
            if (count_totals(pool, messages) != totals) {
                throw std::runtime_error("The totals changed with the number of threads");
            }
            measure(pool, messages, kWarmUpTime);  // Warm up, and ignore the speed.

            const double speed = measure(pool, messages, kRunTime);
            measurement.passes_per_second.push_back(speed);
            std::cout << std::format("Run {} of {}, {} threads: {} messages/s\n", repeat, kRepeats,
                                     measurement.threads, with_commas(speed * message_count))
                      << std::flush;
        }
    }

    std::cout << std::format("\nMiddle of {} runs (1 MB = 1,000,000 bytes of JSON):\n\n", kRepeats);
    std::cout << std::format("{:>7}  {:>12}  {:>15}  {:>8}  {:>7}\n", "Threads", "Messages/s",
                             "Price updates/s", "MB/s", "Speedup");
    const double one_thread = middle(measurements.front().passes_per_second);
    for (const Measurement& measurement : measurements) {
        const double speed = middle(measurement.passes_per_second);
        std::cout << std::format("{:>7}  {:>12}  {:>15}  {:>8.1f}  {:>6.2f}x\n", measurement.threads,
                                 with_commas(speed * message_count),
                                 with_commas(speed * static_cast<double>(totals.price_updates)),
                                 speed * json_bytes / 1'000'000.0, speed / one_thread);
    }
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Usage: parser_bench <recording file> [more recording files]\n";
        return 1;
    }

    try {
        run(std::span(argv + 1, static_cast<std::size_t>(argc - 1)));
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
    return 0;
}
