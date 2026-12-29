#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <format>
#include <iostream>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <arrow/api.h>

#include "clean/cleaner.hpp"
#include "clean/parser_pool.hpp"
#include "collect/recording.hpp"
#include "store/parquet_writer.hpp"
#include "store/row_collector.hpp"

// Converts recordings to Parquet files, without Kafka.
// Usage: recording_to_parquet <output folder> <recording file> [more recording files]
//
// Each recording gets its own folder: data/parquet x.txt -> data/parquet/x/quotes/...
// If the program was stopped halfway, run it again and it continues after the last complete
// batch. Running it once more on a finished recording changes nothing.

namespace fs = std::filesystem;

namespace {

constexpr std::size_t kThreads = 4;        // For parsing. Everything else uses one thread.
constexpr std::size_t kParseBatch = 1024;  // Messages given to the pool at a time.

// Messages saved together, in one file per table. More means fewer and better compressed
// files, but also more memory: 50,000 messages have about 2.4 million book levels.
constexpr std::size_t kSaveBatch = 50'000;

// The collector only subscribes to this one (see apps/collector.cpp).
constexpr const char* kInstrument = "XAU-USDT";

// One number for each table.
using PerTable = std::array<std::uint64_t, kTables>;

struct Report {
    std::uint64_t messages = 0;
    std::uint64_t skipped_lines = 0;
    std::uint64_t batches_saved = 0;
    std::uint64_t batches_already_there = 0;
    std::size_t leftovers_removed = 0;

    PerTable rows{};  // Rows in the tables, including batches that were already there.

    // The rows there should be, worked out only from what the cleaner said.
    std::uint64_t expected_trades = 0;
    std::uint64_t expected_levels = 0;
    std::uint64_t expected_events = 0;
};

// ---------- Converting one recording ----------

Report convert(const fs::path& recording, const fs::path& output, ParserPool& pool) {
    RecordingReader reader(recording);  // First, so a wrong file name doesn't leave a folder.
    ParquetWriter writer(output);
    Cleaner cleaner;  // A new one for each recording, because each is its own session.
    RowCollector collector(kInstrument);
    Report report;
    report.leftovers_removed = writer.removed_files().size();

    // Everything up to here was saved by an earlier run. -1 means nothing was.
    const std::int64_t already_saved = writer.last_offset().value_or(-1);

    const auto finish_batch = [&] {
        const RowBatch batch = collector.finish();
        if (batch.empty()) return;
        for (const BatchPart& part : batch.parts) {
            for (std::size_t i = 0; i < kTables; ++i) {
                report.rows[i] += static_cast<std::uint64_t>(part.tables[i]->num_rows());
            }
        }
        if (batch.last_offset() <= already_saved) {
            ++report.batches_already_there;
        } else {
            writer.save(batch);
            ++report.batches_saved;
        }
    };

    std::vector<RecordedMessage> recorded(kParseBatch);
    std::vector<std::string_view> texts;
    std::int64_t offset = 0;  // The message number, starting at 0. Damaged lines don't count.

    while (true) {
        std::size_t count = 0;
        while (count < kParseBatch && reader.next(recorded[count])) ++count;
        if (count == 0) break;

        texts.clear();
        for (std::size_t i = 0; i < count; ++i) texts.push_back(recorded[i].json);

        // Parse on several threads, then clean and collect in order on this one.
        const std::span<const ParsedMessage> messages = pool.parse(texts);
        for (std::size_t i = 0; i < count; ++i, ++offset) {
            const ParsedMessage& message = messages[i];
            const CleanResult& result = cleaner.process(recorded[i].arrival_us, message);
            collector.add(offset, message, result, cleaner);

            if (message.type == MessageType::book && result.outcome == MessageOutcome::accepted) {
                report.expected_levels += message.book.bids.size() + message.book.asks.size();
                if (message.book.type == BookUpdate::Type::snapshot) ++report.expected_events;
            }

            // Messages that are already saved must still go through the cleaner, because it
            // needs them to know the order book. Ending a batch exactly at `already_saved`
            // keeps old and new messages apart.
            if (collector.messages() == kSaveBatch || offset == already_saved) finish_batch();
        }
    }
    finish_batch();  // The last batch is usually smaller.

    const CleanerCounts& counts = cleaner.counts();
    report.messages = counts.messages_in;
    report.skipped_lines = reader.skipped_lines();
    report.expected_trades = counts.trades_in - counts.trades_rejected();
    report.expected_events += counts.of(MessageOutcome::sequence_gap) +
                              counts.of(MessageOutcome::crossed_book) +
                              counts.of(MessageOutcome::parse_error) + counts.trades_rejected();
    return report;
}

// ---------- Printing the report ----------

// The total size of a table's Parquet files on the disk.
std::uintmax_t table_bytes(const fs::path& folder) {
    std::uintmax_t total = 0;
    for (const auto& entry : fs::recursive_directory_iterator(folder)) {
        if (entry.is_regular_file() && entry.path().extension() == ".parquet") {
            total += entry.file_size();
        }
    }
    return total;
}

std::string megabytes(std::uintmax_t bytes) {
    return std::format("{:.2f} MB", static_cast<double>(bytes) / 1e6);
}

// Returns false if a table doesn't have the number of rows that the cleaner's counts say.
bool print_report(const fs::path& recording, const fs::path& output, const Report& report) {
    std::cout << "Recording: " << recording.string() << '\n';
    std::cout << "Output:    " << output.string() << "\n\n";
    std::cout << std::format("  {:<24}{:>10}\n", "messages", report.messages);
    std::cout << std::format("  {:<24}{:>10}\n", "damaged lines skipped", report.skipped_lines);
    std::cout << std::format("  {:<24}{:>10}\n", "batches saved", report.batches_saved);
    std::cout << std::format("  {:<24}{:>10}\n", "batches already there",
                             report.batches_already_there);
    std::cout << std::format("  {:<24}{:>10}\n\n", "leftovers removed", report.leftovers_removed);

    if (report.messages == 0) {
        std::cout << "  No messages, so there are no tables.\n\n";
        return true;
    }

    // The cleaner doesn't count quotes, so there's nothing to compare them with here.
    const std::array<std::optional<std::uint64_t>, kTables> expected = {
        std::nullopt, report.expected_trades, report.expected_levels, report.expected_events};

    std::cout << std::format("  {:<14}{:>12}{:>16}{:>14}\n", "table", "rows", "cleaner says",
                             "file size");
    bool all_equal = true;
    std::uintmax_t total_bytes = 0;
    for (std::size_t i = 0; i < kTables; ++i) {
        const std::string_view table = name(static_cast<TableId>(i));
        const std::uintmax_t bytes = table_bytes(output / table);
        total_bytes += bytes;
        const bool equal = !expected[i] || *expected[i] == report.rows[i];
        if (!equal) all_equal = false;
        std::cout << std::format("  {:<14}{:>12}{:>16}{:>14}{}\n", table, report.rows[i],
                                 expected[i] ? std::to_string(*expected[i]) : "-",
                                 megabytes(bytes), equal ? "" : "  NOT EQUAL!");
    }

    const std::uintmax_t recording_bytes = fs::file_size(recording);
    std::cout << std::format("\n  recording {}, Parquet {} ({:.1f}% of the recording)\n\n",
                             megabytes(recording_bytes), megabytes(total_bytes),
                             100.0 * static_cast<double>(total_bytes) /
                                 static_cast<double>(recording_bytes));
    return all_equal;
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc < 3) {
        std::cerr << "Usage: recording_to_parquet <output folder> <recording file> "
                     "[more recording files]\n";
        return 1;
    }

    bool all_equal = true;
    try {
        ParserPool pool(kThreads);
        for (const char* argument : std::span(argv + 2, static_cast<std::size_t>(argc - 2))) {
            const fs::path recording = argument;
            // stem() is the file name without its folder and ".txt".
            const fs::path output = fs::path(argv[1]) / recording.stem();
            const Report report = convert(recording, output, pool);
            if (!print_report(recording, output, report)) all_equal = false;
        }
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
    return all_equal ? 0 : 1;
}
