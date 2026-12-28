#include <cstddef>
#include <cstdint>
#include <exception>
#include <format>
#include <iostream>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "clean/cleaner.hpp"
#include "clean/parser_pool.hpp"
#include "collect/recording.hpp"

// Cleans recordings and prints what happened to every message.
// Usage: clean_report <recording file> [more recording files]

namespace {

constexpr std::size_t kThreads = 4;       // For parsing. Cleaning always uses one thread.
constexpr std::size_t kBatchSize = 1024;  // Messages given to the pool at a time.
constexpr std::size_t kMaxExamples = 10;  // Problems shown for each file.

// How often our book agreed with BloFin's tickers.
struct TickerMatches {
    std::uint64_t compared = 0;
    std::uint64_t same_prices = 0;  // The best bid and best ask prices were both equal.
    std::uint64_t same_sizes = 0;   // The prices and both sizes were equal.
    std::uint64_t not_compared = 0;  // We had no trusted book, or one side was empty.
};

// Everything we want to know about one recording.
struct Report {
    CleanerCounts counts;
    TickerMatches tickers;
    std::uint64_t snapshots = 0;
    std::uint64_t skipped_lines = 0;
    std::vector<std::string> examples;  // The first few rejected or suspicious things.
    OrderBook final_book;
    bool final_book_in_sync = false;
};

// ---------- Printing numbers ----------

// Hundredths to text, without using double: 364659 -> "3646.59", -5 -> "-0.05"
std::string price_text(std::int64_t price) {
    const char* sign = price < 0 ? "-" : "";
    const std::int64_t whole = price / 100;
    const std::int64_t hundredths = price % 100;
    return std::format("{}{}.{:02}", sign, whole < 0 ? -whole : whole,
                       hundredths < 0 ? -hundredths : hundredths);
}

std::string level_text(const std::optional<PriceLevel>& level) {
    if (!level) return "none";
    return std::format("{} (size {})", price_text(level->price), level->size);
}

std::string percent_text(std::uint64_t part, std::uint64_t total) {
    if (total == 0) return "-";
    return std::format("{:.2f}%", 100.0 * static_cast<double>(part) / static_cast<double>(total));
}

void print_count(std::string_view label, std::uint64_t count) {
    std::cout << std::format("  {:<26}{:>10}\n", label, count);
}

// ---------- Cleaning one recording ----------

void compare_with_ticker(const Cleaner& cleaner, const Ticker& ticker, TickerMatches& matches) {
    const auto bid = cleaner.book().best_bid();
    const auto ask = cleaner.book().best_ask();
    if (!cleaner.book_in_sync() || !bid || !ask) {
        ++matches.not_compared;
        return;
    }

    ++matches.compared;
    if (bid->price != ticker.best_bid_price || ask->price != ticker.best_ask_price) return;
    ++matches.same_prices;
    if (bid->size == ticker.best_bid_size && ask->size == ticker.best_ask_size) {
        ++matches.same_sizes;
    }
}

// Remembers the first few problems, so we can look them up in the recording by arrival time.
void add_examples(const CleanResult& result, const ParsedMessage& message, Report& report) {
    const auto add = [&](const std::string& text) {
        if (report.examples.size() < kMaxExamples) {
            report.examples.push_back(std::format("arrived {}: {}", result.arrival_us, text));
        }
    };

    // Repeated tickers are normal, and would hide the interesting problems.
    if (is_rejected(result.outcome) && result.outcome != MessageOutcome::duplicate_ticker) {
        std::string text(name(result.outcome));
        if (!message.error.empty()) text += std::format(" ({})", message.error);
        if (message.type == MessageType::book) {
            text += std::format(" (prevSeqId {}, seqId {})", message.book.prev_seq_id,
                                message.book.seq_id);
        }
        add(text);
    }
    for (const CleanTrade& trade : result.trades) {
        if (is_rejected(trade.outcome) || trade.outcome == TradeOutcome::suspicious) {
            add(std::format("{}: trade {}, price {}, size {}", name(trade.outcome),
                            trade.trade.trade_id, price_text(trade.trade.price),
                            trade.trade.size));
        }
    }
}

Report clean_recording(const char* path, ParserPool& pool) {
    RecordingReader reader(path);
    Cleaner cleaner;  // A new one for each file, because each file is its own session.
    Report report;

    std::vector<RecordedMessage> recorded(kBatchSize);
    std::vector<std::string_view> batch;

    while (true) {
        // Read one batch.
        std::size_t count = 0;
        while (count < kBatchSize && reader.next(recorded[count])) ++count;
        if (count == 0) break;

        batch.clear();
        for (std::size_t i = 0; i < count; ++i) batch.push_back(recorded[i].json);

        // Parse it on several threads, then clean the results in order on this one.
        const std::span<const ParsedMessage> messages = pool.parse(batch);
        for (std::size_t i = 0; i < count; ++i) {
            const ParsedMessage& message = messages[i];
            const CleanResult& result = cleaner.process(recorded[i].arrival_us, message);

            if (message.type == MessageType::ticker) {
                compare_with_ticker(cleaner, message.ticker, report.tickers);
            }
            if (message.type == MessageType::book &&
                message.book.type == BookUpdate::Type::snapshot) {
                ++report.snapshots;
            }
            add_examples(result, message, report);
        }
    }

    report.counts = cleaner.counts();
    report.skipped_lines = reader.skipped_lines();
    report.final_book = cleaner.book();
    report.final_book_in_sync = cleaner.book_in_sync();
    return report;
}

// ---------- Printing the report ----------

void print_report(const char* path, const Report& report) {
    const CleanerCounts& counts = report.counts;
    std::cout << "File: " << path << "\n\nMessages\n";
    print_count("in", counts.messages_in);
    // Start at 0 and go through every outcome, so a new one can't be forgotten here.
    for (std::size_t i = 0; i < kMessageOutcomes; ++i) {
        const auto outcome = static_cast<MessageOutcome>(i);
        print_count(name(outcome), counts.of(outcome));
    }
    print_count("total rejected", counts.messages_rejected());
    const bool adds_up = counts.messages_in == counts.of(MessageOutcome::accepted) +
                                                   counts.of(MessageOutcome::ignored) +
                                                   counts.messages_rejected();
    std::cout << "  in = accepted + rejected + ignored: " << (adds_up ? "yes" : "NO!") << '\n';
    print_count("snapshots", report.snapshots);
    print_count("damaged lines skipped", report.skipped_lines);

    std::cout << "\nSingle trades\n";
    print_count("in", counts.trades_in);
    for (std::size_t i = 0; i < kTradeOutcomes; ++i) {
        const auto outcome = static_cast<TradeOutcome>(i);
        print_count(name(outcome), counts.of(outcome));
    }
    print_count("total rejected", counts.trades_rejected());

    const OrderBook& book = report.final_book;
    const auto spread = book.spread();
    std::cout << "\nFinal book" << (report.final_book_in_sync ? "" : " (NOT in sync!)") << '\n';
    std::cout << "  best bid  " << level_text(book.best_bid()) << '\n';
    std::cout << "  best ask  " << level_text(book.best_ask()) << '\n';
    std::cout << "  spread    " << (spread ? price_text(*spread) : "none") << '\n';

    const TickerMatches& tickers = report.tickers;
    std::cout << "\nBook compared with BloFin's tickers\n";
    print_count("compared", tickers.compared);
    std::cout << std::format("  {:<26}{:>10}  {}\n", "same prices", tickers.same_prices,
                             percent_text(tickers.same_prices, tickers.compared));
    std::cout << std::format("  {:<26}{:>10}  {}\n", "same prices and sizes", tickers.same_sizes,
                             percent_text(tickers.same_sizes, tickers.compared));
    print_count("not compared", tickers.not_compared);

    if (!report.examples.empty()) {
        std::cout << "\nFirst problems (without repeated tickers)\n";
        for (const std::string& example : report.examples) std::cout << "  " << example << '\n';
    }
    std::cout << '\n';
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Usage: clean_report <recording file> [more recording files]\n";
        return 1;
    }

    try {
        ParserPool pool(kThreads);  // Shared by all the files, because it remembers nothing.
        for (const char* path : std::span(argv + 1, static_cast<std::size_t>(argc - 1))) {
            print_report(path, clean_recording(path, pool));
        }
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
    return 0;
}
