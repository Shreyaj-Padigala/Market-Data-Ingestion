#include "clean/cleaner.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <ostream>
#include <random>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

// Lets GoogleTest print "gap" instead of a number when a check fails.
void PrintTo(SequenceCheck check, std::ostream* out) {
    switch (check) {
        case SequenceCheck::fine: *out << "fine"; return;
        case SequenceCheck::before_snapshot: *out << "before_snapshot"; return;
        case SequenceCheck::duplicate: *out << "duplicate"; return;
        case SequenceCheck::gap: *out << "gap"; return;
    }
    *out << "unknown";
}

void PrintTo(MessageOutcome outcome, std::ostream* out) { *out << name(outcome); }
void PrintTo(TradeOutcome outcome, std::ostream* out) { *out << name(outcome); }

namespace {

// Only the numbers matter for the sequence check, so these messages have no prices.
BookUpdate make_update(std::int64_t prev_seq_id, std::int64_t seq_id) {
    BookUpdate message;
    message.type = BookUpdate::Type::update;
    message.prev_seq_id = prev_seq_id;
    message.seq_id = seq_id;
    return message;
}

BookUpdate make_snapshot(std::int64_t seq_id) {
    BookUpdate message = make_update(0, seq_id);  // BloFin always sends prevSeqId 0 here.
    message.type = BookUpdate::Type::snapshot;
    return message;
}

}  // namespace

// ---------- The book sequence check ----------

// The first message

TEST(CheckSequenceTest, FirstSnapshotIsFine) {
    EXPECT_EQ(check_sequence(std::nullopt, make_snapshot(100)), SequenceCheck::fine);
}

TEST(CheckSequenceTest, UpdateBeforeAnySnapshotIsRejected) {
    EXPECT_EQ(check_sequence(std::nullopt, make_update(100, 101)), SequenceCheck::before_snapshot);
}

// "No snapshot yet" isn't the same as "the last seqId was 0".
TEST(CheckSequenceTest, UpdateBeforeAnySnapshotIsRejectedEvenIfItsNumbersStartAtZero) {
    EXPECT_EQ(check_sequence(std::nullopt, make_update(0, 1)), SequenceCheck::before_snapshot);
    EXPECT_EQ(check_sequence(std::nullopt, make_update(0, 0)), SequenceCheck::before_snapshot);
}

// Later snapshots

TEST(CheckSequenceTest, SnapshotIsFineWhateverItsNumber) {
    EXPECT_EQ(check_sequence(100, make_snapshot(500)), SequenceCheck::fine);  // Higher.
    EXPECT_EQ(check_sequence(100, make_snapshot(100)), SequenceCheck::fine);  // The same.
    EXPECT_EQ(check_sequence(100, make_snapshot(5)), SequenceCheck::fine);    // Lower.
}

// Updates that follow the last message

TEST(CheckSequenceTest, UpdateThatFollowsTheLastMessageIsFine) {
    EXPECT_EQ(check_sequence(100, make_update(100, 101)), SequenceCheck::fine);
}

// These are real numbers from sample_messages.txt. BloFin's seqIds don't go up by exactly 1.
TEST(CheckSequenceTest, SeqIdMayJumpIfPrevSeqIdMatches) {
    EXPECT_EQ(check_sequence(4118127835, make_update(4118127835, 4118127839)),
              SequenceCheck::fine);
    EXPECT_EQ(check_sequence(4118127839, make_update(4118127839, 4118127843)),
              SequenceCheck::fine);
}

// Duplicates

TEST(CheckSequenceTest, SameSeqIdIsADuplicate) {
    EXPECT_EQ(check_sequence(100, make_update(99, 100)), SequenceCheck::duplicate);
}

TEST(CheckSequenceTest, LowerSeqIdIsADuplicate) {
    EXPECT_EQ(check_sequence(100, make_update(49, 50)), SequenceCheck::duplicate);
}

// prevSeqId matches here, but seqId didn't go up, so this still isn't a new message.
TEST(CheckSequenceTest, SeqIdMustGoUpEvenIfPrevSeqIdMatches) {
    EXPECT_EQ(check_sequence(100, make_update(100, 100)), SequenceCheck::duplicate);
    EXPECT_EQ(check_sequence(100, make_update(100, 99)), SequenceCheck::duplicate);
}

// Gaps

TEST(CheckSequenceTest, MissingMessageIsAGap) {
    // We have 100. This update follows 105, so we missed everything from 101 to 105.
    EXPECT_EQ(check_sequence(100, make_update(105, 106)), SequenceCheck::gap);
}

// seqId is new, but it builds on an older message than ours, so the chain is still broken.
TEST(CheckSequenceTest, PrevSeqIdBelowTheLastOneIsAlsoAGap) {
    EXPECT_EQ(check_sequence(100, make_update(99, 101)), SequenceCheck::gap);
}

// The biggest numbers

TEST(CheckSequenceTest, WorksAtTheInt64Limit) {
    constexpr std::int64_t max = std::numeric_limits<std::int64_t>::max();
    EXPECT_EQ(check_sequence(max - 1, make_update(max - 1, max)), SequenceCheck::fine);
    EXPECT_EQ(check_sequence(max, make_update(max, max)), SequenceCheck::duplicate);
    EXPECT_EQ(check_sequence(0, make_update(max - 1, max)), SequenceCheck::gap);
}

// ---------- Making messages for the whole cleaner ----------

namespace {

using Levels = std::vector<PriceLevel>;

ParsedMessage book_message(BookUpdate book, Levels bids, Levels asks) {
    ParsedMessage message;
    message.type = MessageType::book;
    message.book = std::move(book);
    message.book.bids = std::move(bids);
    message.book.asks = std::move(asks);
    return message;
}

ParsedMessage snapshot(std::int64_t seq_id, Levels bids, Levels asks) {
    return book_message(make_snapshot(seq_id), std::move(bids), std::move(asks));
}

ParsedMessage update(std::int64_t prev_seq_id, std::int64_t seq_id, Levels bids, Levels asks) {
    return book_message(make_update(prev_seq_id, seq_id), std::move(bids), std::move(asks));
}

ParsedMessage trades_message(std::vector<Trade> trades) {
    ParsedMessage message;
    message.type = MessageType::trades;
    message.trades = std::move(trades);
    return message;
}

ParsedMessage trade_message(std::int64_t id, std::int64_t price, std::int64_t size) {
    return trades_message({{id, price, size}});
}

ParsedMessage ticker_message(std::int64_t bid, std::int64_t ask, std::int64_t time_ms) {
    ParsedMessage message;
    message.type = MessageType::ticker;
    message.ticker.best_bid_price = bid;
    message.ticker.best_ask_price = ask;
    message.ticker.exchange_time_ms = time_ms;
    return message;
}

ParsedMessage ignored_message() {
    ParsedMessage message;
    message.type = MessageType::ignored;
    return message;
}

ParsedMessage error_message() {
    ParsedMessage message;
    message.type = MessageType::error;
    message.error = "bad price";
    return message;
}

class CleanerTest : public ::testing::Test {
protected:
    MessageOutcome send(const ParsedMessage& message) {
        return cleaner_.process(1, message).outcome;
    }

    // Sends one trade and returns what the cleaner decided about it.
    TradeOutcome send_trade(std::int64_t id, std::int64_t price, std::int64_t size = 1) {
        return cleaner_.process(1, trade_message(id, price, size)).trades.at(0).outcome;
    }

    // seqId 100, best bid 99.90, best ask 100.10, so the middle is exactly 100.00.
    void send_good_snapshot() {
        ASSERT_EQ(send(snapshot(100, {{9'990, 5}, {9'980, 6}}, {{10'010, 7}, {10'020, 8}})),
                  MessageOutcome::accepted);
    }

    void expect_best(std::int64_t bid, std::int64_t ask) {
        ASSERT_TRUE(cleaner_.book().best_bid().has_value());
        ASSERT_TRUE(cleaner_.book().best_ask().has_value());
        EXPECT_EQ(cleaner_.book().best_bid()->price, bid);
        EXPECT_EQ(cleaner_.book().best_ask()->price, ask);
    }

    std::uint64_t count(MessageOutcome outcome) { return cleaner_.counts().of(outcome); }
    std::uint64_t count(TradeOutcome outcome) { return cleaner_.counts().of(outcome); }

    // Runs after every test, so each of them also checks that the counts add up.
    void TearDown() override {
        const CleanerCounts& counts = cleaner_.counts();
        EXPECT_EQ(counts.messages_in, counts.of(MessageOutcome::accepted) +
                                          counts.of(MessageOutcome::ignored) +
                                          counts.messages_rejected());
        EXPECT_EQ(counts.trades_in,
                  counts.of(TradeOutcome::accepted) + counts.of(TradeOutcome::suspicious) +
                      counts.of(TradeOutcome::unchecked) + counts.trades_rejected());
    }

    Cleaner cleaner_;
};

}  // namespace

// ---------- Book rules ----------

TEST_F(CleanerTest, GoodUpdatesChangeTheBook) {
    send_good_snapshot();
    EXPECT_TRUE(cleaner_.book_in_sync());

    EXPECT_EQ(send(update(100, 104, {{9'995, 1}}, {{10'010, 0}})), MessageOutcome::accepted);
    expect_best(9'995, 10'020);
    EXPECT_EQ(send(update(104, 105, {{9'995, 0}}, {})), MessageOutcome::accepted);
    expect_best(9'990, 10'020);
}

TEST_F(CleanerTest, UpdateBeforeAnySnapshotDoesNotTouchTheBook) {
    EXPECT_FALSE(cleaner_.book_in_sync());
    EXPECT_EQ(send(update(0, 1, {{9'990, 5}}, {})), MessageOutcome::before_snapshot);
    EXPECT_FALSE(cleaner_.book_in_sync());
    EXPECT_EQ(cleaner_.book().best_bid(), std::nullopt);

    send_good_snapshot();  // A snapshot still works afterwards.
    EXPECT_TRUE(cleaner_.book_in_sync());
}

TEST_F(CleanerTest, SnapshotWithALowerSeqIdStartsAFreshBook) {
    send_good_snapshot();
    EXPECT_EQ(send(snapshot(5, {{5'000, 1}}, {{5'010, 1}})), MessageOutcome::accepted);
    expect_best(5'000, 5'010);
    EXPECT_EQ(cleaner_.book().top_bids(10).size(), 1u);  // The old levels are gone.

    // Updates now follow the new number, not the old one.
    EXPECT_EQ(send(update(5, 6, {{5'001, 1}}, {})), MessageOutcome::accepted);
}

TEST_F(CleanerTest, DuplicateUpdateIsSkippedAndTheBookStaysInSync) {
    send_good_snapshot();
    EXPECT_EQ(send(update(100, 101, {{9'995, 1}}, {})), MessageOutcome::accepted);
    EXPECT_EQ(send(update(101, 102, {{9'995, 0}}, {})), MessageOutcome::accepted);

    // Applying this old update again would bring back a price that was removed.
    EXPECT_EQ(send(update(100, 101, {{9'995, 1}}, {})), MessageOutcome::duplicate_update);
    expect_best(9'990, 10'010);
    EXPECT_TRUE(cleaner_.book_in_sync());
    EXPECT_EQ(send(update(102, 103, {}, {})), MessageOutcome::accepted);
}

TEST_F(CleanerTest, RecoversFromAGapAtTheNextSnapshot) {
    send_good_snapshot();
    EXPECT_EQ(send(update(105, 106, {{9'999, 1}}, {})), MessageOutcome::sequence_gap);
    EXPECT_FALSE(cleaner_.book_in_sync());
    expect_best(9'990, 10'010);  // The rejected update didn't change the book.

    // Everything is rejected now, even updates that would fit the last good message (100)
    // or the one that revealed the gap (106).
    EXPECT_EQ(send(update(100, 101, {{9'999, 1}}, {})), MessageOutcome::out_of_sync);
    EXPECT_EQ(send(update(106, 107, {{9'999, 1}}, {})), MessageOutcome::out_of_sync);
    EXPECT_EQ(send(update(98, 99, {{9'999, 1}}, {})), MessageOutcome::out_of_sync);
    expect_best(9'990, 10'010);

    EXPECT_EQ(send(snapshot(200, {{9'000, 1}}, {{9'010, 1}})), MessageOutcome::accepted);
    EXPECT_TRUE(cleaner_.book_in_sync());
    EXPECT_EQ(send(update(200, 201, {{9'001, 1}}, {})), MessageOutcome::accepted);
    expect_best(9'001, 9'010);

    EXPECT_EQ(count(MessageOutcome::sequence_gap), 1u);  // One gap, however long it lasted.
    EXPECT_EQ(count(MessageOutcome::out_of_sync), 3u);
}

TEST_F(CleanerTest, CrossedBookIsRejectedUntilTheNextSnapshot) {
    for (const std::int64_t bid : {10'010, 10'011}) {  // Equal to the best ask, then above it.
        send_good_snapshot();
        EXPECT_EQ(send(update(100, 101, {{bid, 1}}, {})), MessageOutcome::crossed_book);
        EXPECT_FALSE(cleaner_.book_in_sync());
        // This would remove the bad price, but we no longer trust the book.
        EXPECT_EQ(send(update(101, 102, {{bid, 0}}, {})), MessageOutcome::out_of_sync);
    }
    send_good_snapshot();
    EXPECT_TRUE(cleaner_.book_in_sync());
    expect_best(9'990, 10'010);
}

TEST_F(CleanerTest, MissingMessagesMakeTheBookUntrustedUntilTheNextSnapshot) {
    send_good_snapshot();
    cleaner_.messages_are_missing();
    EXPECT_FALSE(cleaner_.book_in_sync());
    // This update fits the last one we had, but we still don't trust it.
    EXPECT_EQ(send(update(100, 101, {{9'995, 1}}, {})), MessageOutcome::out_of_sync);
    EXPECT_EQ(send_trade(1, 10'000), TradeOutcome::unchecked);

    send_good_snapshot();
    EXPECT_TRUE(cleaner_.book_in_sync());
    EXPECT_EQ(send(update(100, 101, {{9'995, 1}}, {})), MessageOutcome::accepted);
}

TEST_F(CleanerTest, MissingMessagesBeforeAnySnapshotChangeNothing) {
    cleaner_.messages_are_missing();
    EXPECT_EQ(send(update(0, 1, {}, {})), MessageOutcome::before_snapshot);
    send_good_snapshot();
    EXPECT_TRUE(cleaner_.book_in_sync());
}

TEST_F(CleanerTest, UpdateMayEmptyOneSide) {
    send_good_snapshot();
    EXPECT_EQ(send(update(100, 101, {}, {{10'010, 0}, {10'020, 0}})), MessageOutcome::accepted);
    EXPECT_EQ(cleaner_.book().best_ask(), std::nullopt);
    EXPECT_TRUE(cleaner_.book_in_sync());
}

// ---------- Trade rules ----------

TEST_F(CleanerTest, RepeatedTradeIdIsRejected) {
    send_good_snapshot();
    EXPECT_EQ(send_trade(1, 10'000), TradeOutcome::accepted);
    EXPECT_EQ(send(trade_message(1, 10'000, 1)), MessageOutcome::no_good_trades);
    EXPECT_EQ(count(TradeOutcome::duplicate_trade), 1u);
}

// After a reconnect, BloFin may send trades that we already have.
TEST_F(CleanerTest, TradeIdsAreRememberedAcrossSnapshots) {
    send_good_snapshot();
    EXPECT_EQ(send_trade(1, 10'000), TradeOutcome::accepted);
    send_good_snapshot();
    EXPECT_EQ(send_trade(1, 10'000), TradeOutcome::duplicate_trade);
}

TEST_F(CleanerTest, OnlyRemembersALimitedNumberOfTradeIds) {
    send_good_snapshot();
    const auto limit = static_cast<std::int64_t>(Cleaner::kRememberedTrades);
    for (std::int64_t id = 0; id <= limit; ++id) {  // One more than fits.
        ASSERT_EQ(send_trade(id, 10'000), TradeOutcome::accepted);
    }
    EXPECT_EQ(send_trade(1, 10'000), TradeOutcome::duplicate_trade);
    EXPECT_EQ(send_trade(0, 10'000), TradeOutcome::accepted);  // Forgotten.
}

TEST_F(CleanerTest, RejectsTradesFromBeforeARestart) {
    cleaner_.remember_trade(7);
    EXPECT_EQ(cleaner_.counts().trades_in, 0u);
    send_good_snapshot();
    EXPECT_EQ(send_trade(7, 10'000), TradeOutcome::duplicate_trade);
    EXPECT_EQ(send_trade(8, 10'000), TradeOutcome::accepted);
}

// Loading the IDs must leave the cleaner in the same state as seeing the trades did. That
// includes which ID is forgotten next.
TEST_F(CleanerTest, LoadedTradeIdsAreForgottenInTheSameOrder) {
    send_good_snapshot();
    const auto limit = static_cast<std::int64_t>(Cleaner::kRememberedTrades);
    for (std::int64_t id = 0; id < limit; ++id) cleaner_.remember_trade(id);
    EXPECT_EQ(send_trade(limit, 10'000), TradeOutcome::accepted);  // Pushes out 0, the oldest.
    EXPECT_EQ(send_trade(1, 10'000), TradeOutcome::duplicate_trade);
    EXPECT_EQ(send_trade(0, 10'000), TradeOutcome::accepted);
}

TEST_F(CleanerTest, OneBadTradeDoesNotAffectTheOthers) {
    send_good_snapshot();
    const CleanResult& result = cleaner_.process(
        1, trades_message({{1, 10'000, 1}, {2, 0, 1}, {3, 10'000, 0}, {1, 10'000, 1},
                           {4, 20'000, 1}, {5, 10'001, 2}}));

    EXPECT_EQ(result.outcome, MessageOutcome::accepted);
    const std::vector<TradeOutcome> expected = {
        TradeOutcome::accepted,        TradeOutcome::zero_price, TradeOutcome::zero_size,
        TradeOutcome::duplicate_trade, TradeOutcome::suspicious, TradeOutcome::accepted};
    ASSERT_EQ(result.trades.size(), expected.size());
    for (std::size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(result.trades[i].outcome, expected[i]) << "trade " << i;
    }
    EXPECT_EQ(result.trades[5].trade.trade_id, 5);
    EXPECT_EQ(cleaner_.counts().messages_in, 2u);  // The snapshot, and one trades message.
    EXPECT_EQ(cleaner_.counts().trades_in, 6u);
    EXPECT_EQ(cleaner_.counts().trades_rejected(), 3u);
}

TEST_F(CleanerTest, MessageWithOnlyBadTradesIsRejected) {
    EXPECT_EQ(send(trades_message({{1, 0, 1}, {2, 10'000, 0}})), MessageOutcome::no_good_trades);
}

TEST_F(CleanerTest, CorrectedTradeIsAcceptedAfterABrokenOne) {
    send_good_snapshot();
    EXPECT_EQ(send_trade(1, 0), TradeOutcome::zero_price);
    EXPECT_EQ(send_trade(1, 10'000, 0), TradeOutcome::zero_size);
    EXPECT_EQ(send_trade(1, 10'000), TradeOutcome::accepted);
}

// The middle is 100.00, so exactly 5% away is 95.00 and 105.00.
TEST_F(CleanerTest, TradeMoreThanFivePercentAwayIsKeptAsSuspicious) {
    send_good_snapshot();
    EXPECT_EQ(send_trade(1, 10'500), TradeOutcome::accepted);
    EXPECT_EQ(send_trade(2, 10'501), TradeOutcome::suspicious);
    EXPECT_EQ(send_trade(3, 9'500), TradeOutcome::accepted);
    EXPECT_EQ(send_trade(4, 9'499), TradeOutcome::suspicious);

    // A message with only a suspicious trade is still accepted, and the trade is unchanged.
    const CleanResult& result = cleaner_.process(1, trade_message(5, 1, 1));
    EXPECT_EQ(result.outcome, MessageOutcome::accepted);
    ASSERT_EQ(result.trades.size(), 1u);
    EXPECT_EQ(result.trades[0].outcome, TradeOutcome::suspicious);
    EXPECT_EQ(result.trades[0].trade.price, 1);
    EXPECT_EQ(cleaner_.counts().trades_rejected(), 0u);
}

TEST_F(CleanerTest, TradeIsUncheckedWithoutATrustedBook) {
    EXPECT_EQ(send_trade(1, 99'999), TradeOutcome::unchecked);  // No snapshot yet.

    send_good_snapshot();
    EXPECT_EQ(send(update(105, 106, {}, {})), MessageOutcome::sequence_gap);
    EXPECT_EQ(send_trade(2, 99'999), TradeOutcome::unchecked);  // Out of sync.

    EXPECT_EQ(send(snapshot(200, {{9'990, 1}}, {})), MessageOutcome::accepted);
    EXPECT_EQ(send_trade(3, 99'999), TradeOutcome::unchecked);  // No asks, so no middle.
}

TEST_F(CleanerTest, HugePricesDoNotOverflow) {
    constexpr std::int64_t max = std::numeric_limits<std::int64_t>::max();
    EXPECT_EQ(send(snapshot(1, {{max - 1, 1}}, {{max, 1}})), MessageOutcome::accepted);
    EXPECT_EQ(send_trade(1, max), TradeOutcome::accepted);
    EXPECT_EQ(send_trade(2, 1), TradeOutcome::suspicious);
}

// ---------- Ticker rules ----------

TEST_F(CleanerTest, OnlyATickerIdenticalToTheLastOneIsSkipped) {
    EXPECT_EQ(send(ticker_message(9'990, 10'010, 1)), MessageOutcome::accepted);
    EXPECT_EQ(send(ticker_message(9'990, 10'010, 1)), MessageOutcome::duplicate_ticker);
    EXPECT_EQ(send(ticker_message(9'990, 10'010, 2)), MessageOutcome::accepted);  // Newer.
    EXPECT_EQ(send(ticker_message(9'990, 10'010, 1)), MessageOutcome::accepted);  // Not the last.
}

TEST_F(CleanerTest, TickerNeverChangesTheBook) {
    EXPECT_EQ(send(ticker_message(1, 2, 1)), MessageOutcome::accepted);
    EXPECT_FALSE(cleaner_.book_in_sync());
    EXPECT_EQ(cleaner_.book().best_bid(), std::nullopt);

    send_good_snapshot();
    EXPECT_EQ(send(ticker_message(5'000, 5'001, 2)), MessageOutcome::accepted);
    expect_best(9'990, 10'010);
    EXPECT_TRUE(cleaner_.book_in_sync());
}

// ---------- Everything else ----------

TEST_F(CleanerTest, IgnoredAndBrokenMessagesHaveTheirOwnCounts) {
    send_good_snapshot();
    EXPECT_EQ(send(ignored_message()), MessageOutcome::ignored);
    EXPECT_EQ(send(error_message()), MessageOutcome::parse_error);
    EXPECT_EQ(cleaner_.counts().messages_in, 3u);
    EXPECT_EQ(cleaner_.counts().messages_rejected(), 1u);

    // A broken message might have been a book update, but we can't know that.
    // If it was, the next update won't fit, and we notice the gap then.
    EXPECT_TRUE(cleaner_.book_in_sync());
    EXPECT_EQ(send(update(101, 102, {}, {})), MessageOutcome::sequence_gap);
}

TEST_F(CleanerTest, ResultBelongsToThisMessageOnly) {
    EXPECT_EQ(cleaner_.process(111, trade_message(1, 10'000, 1)).trades.size(), 1u);

    const CleanResult& result = cleaner_.process(222, ignored_message());
    EXPECT_EQ(result.arrival_us, 222);
    EXPECT_TRUE(result.trades.empty());  // Nothing left over from the message before.
}

TEST(RecentIdsTest, ForgetsTheOldestIdFirst) {
    RecentIds ids(3);
    for (const std::int64_t id : {1, 2, 3}) EXPECT_TRUE(ids.add(id));
    for (const std::int64_t id : {1, 2, 3}) EXPECT_FALSE(ids.add(id));

    EXPECT_TRUE(ids.add(4));  // Forgets 1.
    EXPECT_FALSE(ids.add(2));
    EXPECT_FALSE(ids.add(3));
    EXPECT_TRUE(ids.add(1));  // Forgets 2.
    EXPECT_FALSE(ids.add(3));
    EXPECT_TRUE(ids.add(2));  // Forgets 3: we're back at the first place in the circle.
    EXPECT_FALSE(ids.add(4));
    EXPECT_TRUE(ids.add(3));
}

TEST(RecentIdsTest, NeedsRoomForAtLeastOneId) {
    EXPECT_THROW(RecentIds(0), std::invalid_argument);
}

// ---------- Long random test ----------

namespace {

// A pretend exchange with a very simple book: one size for each price from 0 to 199.
// Prices below 100 are bids and the rest are asks, so its book never crosses.
class PretendExchange {
public:
    // Changes a few random prices, and returns the message that describes the change.
    ParsedMessage next_update(std::mt19937& random) {
        const std::int64_t prev_seq_id = seq_id_;
        seq_id_ += 1 + static_cast<std::int64_t>(random() % 5);

        Levels bids;
        Levels asks;
        for (auto changes = random() % 8; changes > 0; --changes) {
            const std::size_t price = random() % sizes_.size();
            sizes_[price] = random() % 2 == 0 ? 0 : static_cast<std::int64_t>(random() % 1'000);
            Levels& side = price < 100 ? bids : asks;
            side.push_back({static_cast<std::int64_t>(price), sizes_[price]});
        }
        return update(prev_seq_id, seq_id_, std::move(bids), std::move(asks));
    }

    // The whole book. Its number can be lower or higher than the last one.
    ParsedMessage next_snapshot(std::mt19937& random) {
        seq_id_ = 1 + static_cast<std::int64_t>(random() % 1'000'000);
        return snapshot(seq_id_, bids(), asks());
    }

    Levels bids() const {
        Levels levels;
        for (std::int64_t price = 99; price >= 0; --price) add(levels, price);
        return levels;
    }

    Levels asks() const {
        Levels levels;
        for (std::int64_t price = 100; price < 200; ++price) add(levels, price);
        return levels;
    }

private:
    void add(Levels& levels, std::int64_t price) const {
        const std::int64_t size = sizes_[static_cast<std::size_t>(price)];
        if (size != 0) levels.push_back({price, size});
    }

    std::array<std::int64_t, 200> sizes_{};
    std::int64_t seq_id_ = 1;
};

void expect_levels(const Levels& actual, const Levels& expected) {
    ASSERT_EQ(actual.size(), expected.size());
    for (std::size_t i = 0; i < expected.size(); ++i) {
        ASSERT_EQ(actual[i].price, expected[i].price) << "level " << i;
        ASSERT_EQ(actual[i].size, expected[i].size) << "level " << i;
    }
}

}  // namespace

// Sends the exchange's messages over a bad connection that loses and repeats some of them.
// The cleaner must notice every problem, and its book must always match the exchange.
TEST_F(CleanerTest, SurvivesALongRandomBadConnection) {
    std::mt19937 random(12'345);  // Fixed, so a failure can always be repeated.
    PretendExchange exchange;
    std::optional<ParsedMessage> last_update;  // The last update that arrived.

    bool had_snapshot = false;
    bool in_sync = false;
    bool lost_one = false;  // A message was lost, but the cleaner can't know that yet.

    for (int i = 0; i < 100'000; ++i) {
        SCOPED_TRACE("step " + std::to_string(i));
        const auto dice = random() % 1'000;

        if (dice < 20 && last_update) {  // The connection repeats the last update.
            ASSERT_EQ(send(*last_update), !had_snapshot ? MessageOutcome::before_snapshot
                                          : !in_sync    ? MessageOutcome::out_of_sync
                                                        : MessageOutcome::duplicate_update);
        } else if (dice < 30 && i > 50) {  // A snapshot. There are none at the very start.
            ASSERT_EQ(send(exchange.next_snapshot(random)), MessageOutcome::accepted);
            had_snapshot = in_sync = true;
            lost_one = false;
            last_update.reset();  // Its number belongs to the old book.
        } else {
            ParsedMessage message = exchange.next_update(random);
            if (dice < 35) {  // The connection loses this one.
                lost_one = true;
                continue;
            }
            const MessageOutcome expected = !had_snapshot ? MessageOutcome::before_snapshot
                                            : !in_sync    ? MessageOutcome::out_of_sync
                                            : lost_one    ? MessageOutcome::sequence_gap
                                                          : MessageOutcome::accepted;
            ASSERT_EQ(send(message), expected);
            if (lost_one) in_sync = false;
            last_update = std::move(message);
        }

        ASSERT_EQ(cleaner_.book_in_sync(), in_sync);
        if (in_sync && !lost_one) {
            expect_levels(cleaner_.book().top_bids(200), exchange.bids());
            expect_levels(cleaner_.book().top_asks(200), exchange.asks());
        }
        if (HasFailure()) return;  // Stop at the first difference.
    }

    // Prove that the test really covered each case many times.
    for (const MessageOutcome outcome :
         {MessageOutcome::accepted, MessageOutcome::duplicate_update,
          MessageOutcome::sequence_gap, MessageOutcome::out_of_sync}) {
        EXPECT_GT(count(outcome), 100u) << name(outcome);
    }
    EXPECT_GT(count(MessageOutcome::before_snapshot), 10u);
}
