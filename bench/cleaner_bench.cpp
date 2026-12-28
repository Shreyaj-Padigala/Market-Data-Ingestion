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

#include "clean/cleaner.hpp"
#include "clean/parser_pool.hpp"
#include "collect/recording.hpp"

// Measures how fast the cleaner is alone, and together with 4 parser threads.
// Usage: cleaner_bench <recording file> [more recording files]

namespace {

using Clock = std::chrono::steady_clock;  // Never jumps, unlike the time of day.

constexpr std::size_t kParserThreads = 4;
constexpr std::size_t kBatchSize = 1024;  // Messages given to the pool at a time.
constexpr auto kWarmUpTime = std::chrono::milliseconds(500);
constexpr auto kRunTime = std::chrono::seconds(3);
constexpr std::size_t kRepeats = 3;  // Odd, so there is always a middle result.

// One recording file, in memory. Each file is a separate session with its own cleaner.
struct Session {
    std::vector<std::int64_t> arrival_us;
    std::vector<std::string> json;
    std::vector<std::string_view> views;  // Point into `json`, because the pool wants views.
    std::vector<ParsedMessage> parsed;    // The same messages, already parsed.
};

// What cleaning everything once produces.
struct Totals {
    std::uint64_t messages = 0;
    std::uint64_t accepted = 0;
    std::uint64_t rejected = 0;

    bool operator==(const Totals&) const = default;
};

// The three things we time. Each one goes through all the sessions once.
enum class Job { parse, clean, parse_and_clean };

struct Measurement {
    Job job;
    std::string_view name;
    std::vector<double> passes_per_second;  // One for each repeat.
};

std::vector<Session> load(std::span<char*> paths, ParserPool& pool) {
    std::vector<Session> sessions;
    for (const char* path : paths) {
        Session session;
        RecordingReader reader(path);
        RecordedMessage message;
        while (reader.next(message)) {
            session.arrival_us.push_back(message.arrival_us);
            session.json.push_back(std::move(message.json));
        }
        if (session.json.empty()) continue;

        // Make the views only now: `json` has stopped growing, so its texts won't move.
        session.views.assign(session.json.begin(), session.json.end());
        const auto results = pool.parse(session.views);
        session.parsed.assign(results.begin(), results.end());  // Copy: the pool reuses them.
        sessions.push_back(std::move(session));
    }
    if (sessions.empty()) throw std::runtime_error("The recordings hold no messages");
    return sessions;
}

void clean_batch(Cleaner& cleaner, std::span<const std::int64_t> arrival_us,
                 std::span<const ParsedMessage> messages) {
    for (std::size_t i = 0; i < messages.size(); ++i) cleaner.process(arrival_us[i], messages[i]);
}

// Does the job once for every session, one batch at a time.
// The totals stay 0 if the job doesn't clean anything.
Totals run_once(Job job, ParserPool& pool, std::span<const Session> sessions) {
    Totals totals;
    for (const Session& session : sessions) {
        Cleaner cleaner;  // A new one each time. An old one would reject every trade as repeated.
        const std::size_t count = session.views.size();
        for (std::size_t begin = 0; begin < count; begin += kBatchSize) {
            const std::size_t size = std::min(kBatchSize, count - begin);
            const auto arrival_us = std::span(session.arrival_us).subspan(begin, size);
            const auto views = std::span(session.views).subspan(begin, size);

            switch (job) {
                case Job::parse: pool.parse(views); break;
                case Job::clean:
                    clean_batch(cleaner, arrival_us,
                                std::span(session.parsed).subspan(begin, size));
                    break;
                case Job::parse_and_clean:
                    clean_batch(cleaner, arrival_us, pool.parse(views));
                    break;
            }
        }
        totals.messages += cleaner.counts().messages_in;
        totals.accepted += cleaner.counts().of(MessageOutcome::accepted);
        totals.rejected += cleaner.counts().messages_rejected();
    }
    return totals;
}

// Does the job again and again until `minimum` time has passed.
// Returns how many times per second it got through all the sessions.
double measure(Job job, ParserPool& pool, std::span<const Session> sessions,
               Clock::duration minimum) {
    std::uint64_t passes = 0;
    const auto start = Clock::now();
    Clock::duration elapsed{};
    do {
        run_once(job, pool, sessions);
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

    ParserPool pool(kParserThreads);
    const std::vector<Session> sessions = load(paths, pool);

    std::uint64_t messages = 0;
    std::uint64_t price_updates = 0;
    for (const Session& session : sessions) {
        messages += session.parsed.size();
        for (const ParsedMessage& message : session.parsed) {
            // Counted like in parser_bench: one price level in a book message, or one trade.
            price_updates +=
                message.book.asks.size() + message.book.bids.size() + message.trades.size();
        }
    }
    const auto message_count = static_cast<double>(messages);
    const auto price_update_count = static_cast<double>(price_updates);

    // Both ways of cleaning must give the same result, or we'd be comparing different work.
    const Totals totals = run_once(Job::clean, pool, sessions);
    if (totals.messages != messages || run_once(Job::parse_and_clean, pool, sessions) != totals) {
        throw std::runtime_error("The two ways of cleaning gave different totals");
    }

    std::cout << "CPU:              " << cpu_name() << '\n';
    std::cout << "CPU threads:      " << std::thread::hardware_concurrency() << '\n';
    std::cout << "Sessions:         " << sessions.size() << '\n';
    std::cout << "Messages:         " << with_commas(message_count) << '\n';
    std::cout << "Price updates:    " << with_commas(price_update_count) << '\n';
    std::cout << "Batch size:       " << kBatchSize << " messages\n\n";

    std::vector<Measurement> measurements = {
        {Job::parse, "Parsing alone, 4 threads", {}},
        {Job::clean, "Cleaning alone, 1 thread", {}},
        {Job::parse_and_clean, "Parsing + cleaning", {}},
    };
    static_assert(kParserThreads == 4, "Update the name above too");

    // Go through all the jobs, then start again, so that if the computer slows down
    // as it warms up, that affects every job and not just one.
    for (std::size_t repeat = 1; repeat <= kRepeats; ++repeat) {
        for (Measurement& measurement : measurements) {
            measure(measurement.job, pool, sessions, kWarmUpTime);  // Ignore this speed.
            const double speed = measure(measurement.job, pool, sessions, kRunTime);
            measurement.passes_per_second.push_back(speed);
            std::cout << std::format("Run {} of {}, {}: {} messages/s\n", repeat, kRepeats,
                                     measurement.name, with_commas(speed * message_count))
                      << std::flush;
        }
    }

    std::cout << std::format("\nMiddle of {} runs:\n\n", kRepeats);
    std::cout << std::format("{:<24}  {:>12}  {:>15}  {:>10}\n", "", "Messages/s",
                             "Price updates/s", "us/message");
    for (const Measurement& measurement : measurements) {
        const double speed = middle(measurement.passes_per_second);
        std::cout << std::format("{:<24}  {:>12}  {:>15}  {:>10.3f}\n", measurement.name,
                                 with_commas(speed * message_count),
                                 with_commas(speed * price_update_count),
                                 1'000'000.0 / (speed * message_count));
    }
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Usage: cleaner_bench <recording file> [more recording files]\n";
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
