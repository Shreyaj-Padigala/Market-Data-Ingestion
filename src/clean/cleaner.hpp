#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "clean/order_book.hpp"
#include "clean/parser.hpp"
#include "common/messages.hpp"

// ---------- What can happen to a message ----------

// Every message gets exactly one of these. Everything after `ignored` is a rejection.
enum class MessageOutcome {
    accepted,
    ignored,           // Valid, but holds no market data, like a subscribe reply.
    parse_error,       // The parser couldn't read it.
    before_snapshot,   // A book update, but we have no book to change yet.
    duplicate_update,  // A book update that we already have, or an older one.
    sequence_gap,      // At least one book update is missing before this one.
    out_of_sync,       // A book update after a gap or a crossed book: waiting for a snapshot.
    crossed_book,      // After this update, the best bid was at or above the best ask.
    no_good_trades,    // Every trade in the message was rejected.
    duplicate_ticker,  // Identical to the last ticker.
};
inline constexpr std::size_t kMessageOutcomes =
    static_cast<std::size_t>(MessageOutcome::duplicate_ticker) + 1;

// Every single trade gets exactly one of these. The first three are kept, the rest rejected.
enum class TradeOutcome {
    accepted,
    suspicious,       // Kept, but more than 5% from the middle of the book. Maybe a real crash!
    unchecked,        // Kept, but there was no trusted book to compare its price with.
    zero_price,
    zero_size,
    duplicate_trade,  // We already have a trade with this ID.
};
inline constexpr std::size_t kTradeOutcomes =
    static_cast<std::size_t>(TradeOutcome::duplicate_trade) + 1;

bool is_rejected(MessageOutcome outcome);
bool is_rejected(TradeOutcome outcome);

// A readable name for reports, like "sequence gap".
std::string_view name(MessageOutcome outcome);
std::string_view name(TradeOutcome outcome);

// ---------- The book sequence check ----------

enum class SequenceCheck {
    fine,             // The next message in the chain, or a snapshot.
    before_snapshot,  // An update, but there hasn't been a snapshot yet.
    duplicate,        // An update whose seqId isn't higher than the last one.
    gap,              // An update whose prevSeqId isn't the last seqId.
};

// Decides whether a book message follows the last one we accepted.
// `last_seq_id` is that message's seqId, or std::nullopt if there hasn't been a snapshot yet.
// It only answers the question. It doesn't change anything.
SequenceCheck check_sequence(std::optional<std::int64_t> last_seq_id, const BookUpdate& message);

// ---------- Counts ----------

struct CleanerCounts {
    std::uint64_t messages_in = 0;
    std::uint64_t trades_in = 0;  // Single trades. One message can hold several.

    // One count per outcome. Use the functions below to read them.
    std::array<std::uint64_t, kMessageOutcomes> messages{};
    std::array<std::uint64_t, kTradeOutcomes> trades{};

    std::uint64_t of(MessageOutcome outcome) const;
    std::uint64_t of(TradeOutcome outcome) const;

    // Every rejection added together, whatever the reason.
    std::uint64_t messages_rejected() const;
    std::uint64_t trades_rejected() const;
};

// ---------- Remembering trade IDs ----------

// Remembers the last `capacity` IDs. When it's full, each new ID replaces the oldest one,
// so its memory can't grow forever.
class RecentIds {
public:
    // Throws std::invalid_argument if capacity is 0.
    explicit RecentIds(std::size_t capacity);

    // Remembers the ID and returns true, or returns false if it's already remembered.
    bool add(std::int64_t id);

private:
    std::size_t capacity_;
    std::unordered_set<std::int64_t> ids_;  // Finds an ID quickly, but doesn't know its age.
    std::vector<std::int64_t> by_age_;      // Knows the age, but is slow to search.
    std::size_t oldest_ = 0;                // Where the oldest ID is, once by_age_ is full.
};

// ---------- The cleaner ----------

// One trade, and what we decided about it.
struct CleanTrade {
    Trade trade;
    TradeOutcome outcome = TradeOutcome::accepted;
};

// What the cleaner decided about one message.
struct CleanResult {
    std::int64_t arrival_us = 0;  // When we received it (microseconds since 1970 UTC).
    MessageOutcome outcome = MessageOutcome::ignored;
    std::vector<CleanTrade> trades;  // Every trade in the message, including rejected ones.
};

// Checks messages one at a time, in the order they arrived, and keeps the order book.
//
// Each cleaner must be used by only one thread. The order matters: an update only makes sense
// right after the one before it, so this work can't be shared between threads like parsing.
class Cleaner {
public:
    static constexpr std::size_t kRememberedTrades = 10'000;
    static constexpr std::int64_t kSuspiciousPercent = 5;

    // Checks one message, and changes the book if it's a good book message.
    // The result belongs to the cleaner, and the next call to process() overwrites it.
    // Copy anything you need to keep longer.
    const CleanResult& process(std::int64_t arrival_us, const ParsedMessage& message);

    // Remembers a trade that was accepted before this program started, so that it's still
    // rejected if it comes again. After a restart, call it for each saved trade, oldest first,
    // before the first process(). It doesn't change the counts.
    void remember_trade(std::int64_t trade_id) { trade_ids_.add(trade_id); }

    // Call this if messages are missing before the next one. We can't know what was in them, so
    // the book isn't trusted until the next snapshot, even if the next update seems to fit.
    void messages_are_missing();

    // Only trust the book while book_in_sync() is true. After a gap or a crossed book,
    // it keeps its old prices until the next snapshot, but they may be wrong.
    const OrderBook& book() const { return book_; }
    bool book_in_sync() const { return last_seq_id_.has_value() && !out_of_sync_; }

    const CleanerCounts& counts() const { return counts_; }

private:
    MessageOutcome process_book(const BookUpdate& message);
    MessageOutcome process_trades(const std::vector<Trade>& trades);
    MessageOutcome process_ticker(const Ticker& ticker);

    // Decides about one trade. Never looks at the other trades in the message.
    TradeOutcome check_trade(const Trade& trade);

    OrderBook book_;
    std::optional<std::int64_t> last_seq_id_;  // Empty until the first snapshot.
    bool out_of_sync_ = false;                 // True from a gap until the next snapshot.

    RecentIds trade_ids_{kRememberedTrades};
    std::optional<Ticker> last_ticker_;  // Empty until the first ticker.

    CleanResult result_;
    CleanerCounts counts_;
};
