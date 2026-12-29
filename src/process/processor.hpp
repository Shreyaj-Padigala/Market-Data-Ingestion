#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "clean/cleaner.hpp"
#include "clean/parser_pool.hpp"
#include "collect/recording.hpp"
#include "queue/kafka_consumer.hpp"
#include "store/parquet_writer.hpp"
#include "store/row_collector.hpp"

struct ProcessorSettings {
    std::string brokers;  // Kafka's address, like "127.0.0.1:9092".
    std::string topic;
    std::string group;             // The name that Kafka remembers our restart point for.
    std::filesystem::path output;  // The folder for the Parquet files.

    std::string instrument = "XAU-USDT";  // Saved in every file's metadata.
    std::size_t parser_threads = 4;
    std::size_t read_messages = 1024;  // The most messages read from Kafka at a time.

    // Save after this many new messages, or when the oldest unsaved one has waited this long,
    // whichever comes first.
    std::size_t save_messages = 50'000;
    std::chrono::milliseconds save_interval = std::chrono::minutes(15);

    // Called just before each change on the disk, and just before each commit.
    // It's for the tests, which use it to stop at every possible step.
    ParquetWriter::StepHook before_step = {};
};

// Where the time went. Together with waiting for new messages, this is all of it.
struct ProcessorTimes {
    std::chrono::nanoseconds reading{};   // Getting messages from Kafka, including waiting.
    std::chrono::nanoseconds parsing{};
    std::chrono::nanoseconds cleaning{};  // Cleaning and collecting rows.
    std::chrono::nanoseconds saving{};    // Writing Parquet files and committing.
};

struct ProcessorStatus {
    std::uint64_t messages = 0;       // New messages. Doesn't count `replayed`.
    std::uint64_t price_updates = 0;  // Price levels and trades in them, like parser_bench.
    std::uint64_t replayed = 0;       // Already saved, and only read to rebuild the book.
    std::uint64_t damaged = 0;        // New messages whose Kafka line was damaged.
    std::uint64_t missed = 0;         // Kafka deleted these before we could save them.
    std::uint64_t batches = 0;        // Batches saved.
    std::int64_t waiting = 0;         // Messages in Kafka that we haven't read yet.

    std::optional<std::int64_t> last_saved;     // Everything up to this offset is in Parquet.
    std::optional<std::int64_t> restart_point;  // The offset we last committed.

    std::string problem;  // What's wrong right now, or empty if everything is fine.
    ProcessorTimes times;
};

// Reads raw messages from Kafka, parses and cleans them, and saves the rows as Parquet files.
//
// Restarting: Parquet decides what's already saved. Kafka's committed offset only says where to
// start reading. We always commit the newest snapshot that is saved, because the order book can
// only be rebuilt from a snapshot. After a restart, the messages from there up to the last saved
// one are "replayed": they rebuild the book, but their rows are thrown away.
//
// So it's safe to stop at any moment, even with kill -9. A batch that isn't complete in Parquet
// is simply read from Kafka again.
//
// Use each processor from only one thread. (It has its own threads for parsing.)
class Processor {
public:
    // Opens the output folder, connects to Kafka, and finds out where to continue.
    // Throws std::runtime_error if Kafka can't be reached, if the folder belongs to another
    // Kafka cluster, topic or group, or if the topic ends before the last saved message.
    // The topic must already exist.
    explicit Processor(ProcessorSettings settings);

    // Saves nothing. Rows that weren't saved are read from Kafka again next time.
    // Call finish() first to stop cleanly.
    ~Processor() = default;

    Processor(const Processor&) = delete;
    Processor& operator=(const Processor&) = delete;

    // Reads and processes the next messages, after waiting at most `max_wait` for them. Saves
    // when it's time to. Returns how many messages it read: 0 if none came, or Kafka is down.
    // Throws std::runtime_error if a batch can't be saved or reading can't continue. After
    // that, don't use this processor again. Nothing is committed for the failed batch.
    std::size_t step(std::chrono::milliseconds max_wait);

    // Saves everything that isn't saved yet, and commits. Waits at most `max_wait` for Kafka's
    // answer. If Kafka is down, the rows are still saved, and the next start replays more.
    // Throws std::runtime_error if the batch can't be saved.
    void finish(std::chrono::milliseconds max_wait);

    // True if we have read every message that's in the topic right now. False if Kafka is down.
    bool at_end();

    // The offset we'll read next.
    std::int64_t next_offset() const { return consumer_.next_offset(); }

    // False if the newest saved snapshot couldn't be committed yet, because Kafka is down.
    bool is_committed() const {
        return !saved_snapshot_ || saved_snapshot_ == status_.restart_point;
    }

    const ProcessorStatus& status() const { return status_; }

    // Returns the warnings since the last call, like messages that Kafka deleted too early.
    std::vector<std::string> take_warnings() { return std::exchange(warnings_, {}); }

private:
    using Clock = std::chrono::steady_clock;

    // Throws if a save failed earlier. The rows of that batch are gone from memory, so going on
    // would leave a hole.
    void check_usable() const;

    // Compares the folder and the topic, and chooses where to start reading.
    void choose_start();

    // Parses the messages on several threads, then handles them one by one, in order.
    void process(std::span<const KafkaMessage> messages);
    void process_one(std::int64_t offset, std::int64_t arrival_us, const ParsedMessage& message);

    // Called when `missing` messages (maybe 0) are gone just before `offset`, or when the replay
    // couldn't rebuild a book that was fine. The book isn't trusted until the next snapshot.
    void report_missing(std::int64_t offset, std::int64_t missing);

    // Saves the collected rows. Doesn't commit, but remembers what can be committed now.
    void save_rows();
    // Commits the newest saved snapshot, if that hasn't been done yet. Doesn't throw if Kafka
    // doesn't answer: the rows are already safe, so step() just tries again later.
    void commit(std::chrono::milliseconds max_wait);

    ProcessorSettings settings_;
    ParquetWriter writer_;  // Before the consumer: it locks the folder, so we're the only one.
    KafkaConsumer consumer_;
    ParserPool pool_;
    Cleaner cleaner_;
    RowCollector collector_;

    // ---------- Continuing after a restart ----------
    std::int64_t first_new_ = 0;   // The first offset that wasn't saved when we started.
    bool replaying_ = false;       // True until we reach first_new_.
    bool book_was_fine_ = false;   // Whether the saved rows end with a book we could trust.
    std::optional<std::int64_t> next_offset_;  // What should come next. Empty until we read.

    // ---------- What to commit ----------
    bool save_failed_ = false;
    std::optional<std::int64_t> newest_snapshot_;  // The newest one the cleaner accepted.
    std::optional<std::int64_t> saved_snapshot_;   // The same, but only if it's saved.
    Clock::time_point next_commit_try_{};
    std::string commit_problem_;  // Empty if the last commit worked.

    std::int64_t last_arrival_us_ = 0;  // For damaged lines. 0 means there's none yet.
    std::optional<Clock::time_point> unsaved_since_;  // When the first unsaved message came.

    // Kept between batches, so their memory is reused.
    std::vector<RecordedMessage> lines_;
    std::vector<std::string_view> texts_;

    std::vector<std::string> warnings_;
    ProcessorStatus status_;
};
