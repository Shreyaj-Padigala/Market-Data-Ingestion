#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <arrow/type_fwd.h>

#include "clean/cleaner.hpp"
#include "clean/parser.hpp"
#include "common/messages.hpp"

// ---------- The four tables ----------

enum class TableId {
    quotes,       // The best bid and ask, each time one of them changed.
    trades,       // Every trade that the cleaner kept.
    book_levels,  // Every price level that changed in the order book.
    events,       // Snapshots and problems, to see where data is missing.
};
inline constexpr std::size_t kTables = static_cast<std::size_t>(TableId::events) + 1;

// The table's name, which is also its folder: "quotes", "trades", "book_levels" or "events".
std::string_view name(TableId table);

// ---------- A finished batch ----------

// Rows from messages that came one after another and arrived on the same UTC day.
struct BatchPart {
    std::int64_t first_offset = 0;
    std::int64_t last_offset = 0;  // Included in the part.
    std::chrono::sys_days date;    // The UTC day on which the messages arrived.

    // One Arrow table for each TableId. None is ever null, but a table can have 0 rows.
    std::array<std::shared_ptr<arrow::Table>, kTables> tables;

    const arrow::Table& table(TableId id) const { return *tables[static_cast<std::size_t>(id)]; }
};

// Everything that must be saved together, or not at all.
// It normally has one part. It has more if the messages crossed midnight UTC.
struct RowBatch {
    std::vector<BatchPart> parts;

    bool empty() const { return parts.empty(); }
    // Don't call these two on an empty batch.
    std::int64_t first_offset() const { return parts.front().first_offset; }
    std::int64_t last_offset() const { return parts.back().last_offset; }
};

// ---------- The collector ----------

// Turns cleaned messages into table rows, and keeps them in memory until finish().
// It never touches the disk: that's the ParquetWriter's job.
//
// Use each collector from only one thread, together with one cleaner.
class RowCollector {
public:
    // `instrument` is stored in every table's metadata, for example "XAU-USDT".
    explicit RowCollector(std::string instrument);
    ~RowCollector();

    // One collector follows one stream of messages, so it can't be copied.
    RowCollector(const RowCollector&) = delete;
    RowCollector& operator=(const RowCollector&) = delete;

    // Adds the rows for one message. Call it once for every message, right after
    // cleaner.process(), even if the message was rejected or ignored. Otherwise the offsets
    // in the file names would be wrong.
    //
    // `offset` is the message's position in its source, and must be higher than the last one.
    // `result` is what cleaner.process() returned for this message.
    // Throws std::invalid_argument for a bad offset, and std::runtime_error if Arrow fails,
    // for example because memory ran out. After an Arrow error, don't use the collector again.
    void add(std::int64_t offset, const ParsedMessage& message, const CleanResult& result,
             const Cleaner& cleaner);

    // Stores a "missed_messages" event with the next message that's added, before its own rows.
    // It means: something is missing just before this message, or we couldn't rebuild the book.
    // Call it together with cleaner.messages_are_missing(), before cleaner.process().
    void messages_are_missing() { missing_before_next_ = true; }

    // How many messages were added since the last finish().
    std::size_t messages() const { return messages_; }

    // Returns all rows collected so far, and starts a new, empty batch.
    // It still remembers the last quote, so a new batch doesn't repeat a quote that
    // didn't change.
    RowBatch finish();

private:
    // The best bid and ask at one moment. A side is std::nullopt if nobody is on it.
    struct Quote {
        std::optional<PriceLevel> bid;
        std::optional<PriceLevel> ask;
    };

    // The Arrow builders, one for each column. They're defined in the .cpp file, so that
    // files which include this header don't have to compile all of Arrow.
    struct Columns;

    // Ends the current part and puts it in batch_. Does nothing if no part was started.
    void finish_part();

    void add_book(std::int64_t offset, const BookUpdate& book, const CleanResult& result);
    void add_quote(std::int64_t offset, const BookUpdate& book, const CleanResult& result,
                   const Cleaner& cleaner);
    void add_trades(std::int64_t offset, const CleanResult& result);

    // `seq_id` and `exchange_time_ms` are empty if the message didn't have them.
    void add_event(std::int64_t offset, std::int64_t arrival_us,
                   std::optional<std::int64_t> exchange_time_ms, std::string_view type,
                   std::optional<std::int64_t> seq_id);

    std::unique_ptr<Columns> columns_;
    RowBatch batch_;  // The parts that are already finished.

    // The part that we're filling now. Empty if there isn't one.
    std::optional<std::chrono::sys_days> date_;
    std::int64_t first_offset_ = 0;

    std::optional<std::int64_t> last_offset_;  // Empty until the first message.
    std::size_t messages_ = 0;
    bool missing_before_next_ = false;  // Set by messages_are_missing().
    std::optional<Quote> last_quote_;  // The last quote we stored. Empty until the first one.
};
