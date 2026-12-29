#include "clean/cleaner.hpp"

#include <stdexcept>

// ---------- What can happen to a message ----------

bool is_rejected(MessageOutcome outcome) {
    return outcome != MessageOutcome::accepted && outcome != MessageOutcome::ignored;
}

bool is_rejected(TradeOutcome outcome) {
    return outcome != TradeOutcome::accepted && outcome != TradeOutcome::suspicious &&
           outcome != TradeOutcome::unchecked;
}

// These have no "default", so the compiler warns us if we add an outcome and forget its name.
std::string_view name(MessageOutcome outcome) {
    switch (outcome) {
        case MessageOutcome::accepted: return "accepted";
        case MessageOutcome::ignored: return "ignored";
        case MessageOutcome::parse_error: return "parse error";
        case MessageOutcome::before_snapshot: return "update before a snapshot";
        case MessageOutcome::duplicate_update: return "duplicate update";
        case MessageOutcome::sequence_gap: return "sequence gap";
        case MessageOutcome::out_of_sync: return "out of sync";
        case MessageOutcome::crossed_book: return "crossed book";
        case MessageOutcome::no_good_trades: return "no good trades";
        case MessageOutcome::duplicate_ticker: return "duplicate ticker";
    }
    return "unknown";
}

std::string_view name(TradeOutcome outcome) {
    switch (outcome) {
        case TradeOutcome::accepted: return "accepted";
        case TradeOutcome::suspicious: return "suspicious";
        case TradeOutcome::unchecked: return "unchecked";
        case TradeOutcome::zero_price: return "zero price";
        case TradeOutcome::zero_size: return "zero size";
        case TradeOutcome::duplicate_trade: return "duplicate trade";
    }
    return "unknown";
}

// ---------- The book sequence check ----------

SequenceCheck check_sequence(std::optional<std::int64_t> last_seq_id, const BookUpdate& message) {
    // A snapshot starts a fresh book, so nothing before it matters.
    if (message.type == BookUpdate::Type::snapshot) return SequenceCheck::fine;

    if (!last_seq_id) return SequenceCheck::before_snapshot;

    // This must come before the gap check. An old message's prevSeqId doesn't match either,
    // but we haven't missed anything.
    if (message.seq_id <= *last_seq_id) return SequenceCheck::duplicate;

    if (message.prev_seq_id != *last_seq_id) return SequenceCheck::gap;
    return SequenceCheck::fine;
}

// ---------- Counts ----------

std::uint64_t CleanerCounts::of(MessageOutcome outcome) const {
    return messages[static_cast<std::size_t>(outcome)];
}

std::uint64_t CleanerCounts::of(TradeOutcome outcome) const {
    return trades[static_cast<std::size_t>(outcome)];
}

std::uint64_t CleanerCounts::messages_rejected() const {
    std::uint64_t total = 0;
    for (std::size_t i = 0; i < messages.size(); ++i) {
        if (is_rejected(static_cast<MessageOutcome>(i))) total += messages[i];
    }
    return total;
}

std::uint64_t CleanerCounts::trades_rejected() const {
    std::uint64_t total = 0;
    for (std::size_t i = 0; i < trades.size(); ++i) {
        if (is_rejected(static_cast<TradeOutcome>(i))) total += trades[i];
    }
    return total;
}

// ---------- Remembering trade IDs ----------

RecentIds::RecentIds(std::size_t capacity) : capacity_(capacity) {
    if (capacity == 0) throw std::invalid_argument("RecentIds needs room for at least 1 ID");
}

bool RecentIds::add(std::int64_t id) {
    // insert() returns two things. The second says whether the ID was new.
    if (!ids_.insert(id).second) return false;

    if (by_age_.size() < capacity_) {
        by_age_.push_back(id);  // Still filling up.
        return true;
    }

    // Full: forget the oldest ID, and put the new one in its place.
    ids_.erase(by_age_[oldest_]);
    by_age_[oldest_] = id;
    oldest_ = (oldest_ + 1) % capacity_;  // % goes back to 0 after the last place.
    return true;
}

// ---------- The cleaner ----------

const CleanResult& Cleaner::process(std::int64_t arrival_us, const ParsedMessage& message) {
    ++counts_.messages_in;
    result_.arrival_us = arrival_us;
    result_.trades.clear();  // Keeps its memory for reuse.

    switch (message.type) {
        case MessageType::book: result_.outcome = process_book(message.book); break;
        case MessageType::trades: result_.outcome = process_trades(message.trades); break;
        case MessageType::ticker: result_.outcome = process_ticker(message.ticker); break;
        case MessageType::ignored: result_.outcome = MessageOutcome::ignored; break;
        case MessageType::error: result_.outcome = MessageOutcome::parse_error; break;
    }

    // The only place that counts messages, so each one is counted exactly once.
    ++counts_.messages[static_cast<std::size_t>(result_.outcome)];
    return result_;
}

void Cleaner::messages_are_missing() {
    // Before the first snapshot there's no book to distrust. Updates are rejected anyway then.
    if (last_seq_id_) out_of_sync_ = true;
}

MessageOutcome Cleaner::process_book(const BookUpdate& message) {
    const bool is_snapshot = message.type == BookUpdate::Type::snapshot;

    // After a gap, only a snapshot can help.
    if (out_of_sync_ && !is_snapshot) return MessageOutcome::out_of_sync;

    switch (check_sequence(last_seq_id_, message)) {
        case SequenceCheck::fine: break;
        case SequenceCheck::before_snapshot: return MessageOutcome::before_snapshot;
        case SequenceCheck::duplicate: return MessageOutcome::duplicate_update;
        case SequenceCheck::gap:
            out_of_sync_ = true;
            return MessageOutcome::sequence_gap;
    }

    book_.apply(message);
    last_seq_id_ = message.seq_id;

    if (is_snapshot) {
        out_of_sync_ = false;
        return MessageOutcome::accepted;
    }

    // We only know this after changing the book. The bad prices stay in it,
    // but nobody should use them, because book_in_sync() is now false.
    if (book_.is_crossed()) {
        out_of_sync_ = true;
        return MessageOutcome::crossed_book;
    }
    return MessageOutcome::accepted;
}

MessageOutcome Cleaner::process_trades(const std::vector<Trade>& trades) {
    bool kept_any = false;
    for (const Trade& trade : trades) {
        const TradeOutcome outcome = check_trade(trade);
        result_.trades.push_back({trade, outcome});

        ++counts_.trades_in;
        ++counts_.trades[static_cast<std::size_t>(outcome)];
        if (!is_rejected(outcome)) kept_any = true;
    }
    return kept_any ? MessageOutcome::accepted : MessageOutcome::no_good_trades;
}

TradeOutcome Cleaner::check_trade(const Trade& trade) {
    // These come first, so we don't remember the ID of a broken trade.
    // If BloFin sends it again with the right numbers, we still want it.
    if (trade.price == 0) return TradeOutcome::zero_price;
    if (trade.size == 0) return TradeOutcome::zero_size;
    if (!trade_ids_.add(trade.trade_id)) return TradeOutcome::duplicate_trade;

    const auto bid = book_.best_bid();
    const auto ask = book_.best_ask();
    if (!book_in_sync() || !bid || !ask) return TradeOutcome::unchecked;

    // This way of finding the middle can't go past the int64 limit, but (bid + ask) / 2 could.
    const std::int64_t middle = bid->price + (ask->price - bid->price) / 2;
    const std::int64_t distance =
        trade.price > middle ? trade.price - middle : middle - trade.price;

    // 5% of the middle is middle / 20. Dividing (instead of distance * 100) can't overflow either.
    constexpr std::int64_t divisor = 100 / kSuspiciousPercent;
    return distance > middle / divisor ? TradeOutcome::suspicious : TradeOutcome::accepted;
}

MessageOutcome Cleaner::process_ticker(const Ticker& ticker) {
    if (last_ticker_ == ticker) return MessageOutcome::duplicate_ticker;
    last_ticker_ = ticker;
    return MessageOutcome::accepted;  // The book isn't touched.
}
