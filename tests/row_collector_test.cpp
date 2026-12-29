#include "store/row_collector.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <arrow/api.h>
#include <gtest/gtest.h>

using namespace std::chrono_literals;

namespace {

// ---------- Making messages ----------

constexpr std::int64_t kSecond = 1'000'000;  // In microseconds, like arrival times.
constexpr std::int64_t kNoon = 1'798'372'800 * kSecond;      // 2026-12-27 12:00:00 UTC.
constexpr std::int64_t kMidnight = 1'798'416'000 * kSecond;  // 2026-12-28 00:00:00 UTC.
constexpr std::int64_t kExchangeMs = 1'798'372'799'900;      // BloFin's time in every message.

using Levels = std::vector<PriceLevel>;

ParsedMessage make_book(BookUpdate::Type type, std::int64_t prev_seq_id, std::int64_t seq_id,
                        Levels bids, Levels asks) {
    ParsedMessage message;
    message.type = MessageType::book;
    message.book = {type, kExchangeMs, seq_id, prev_seq_id, std::move(asks), std::move(bids)};
    return message;
}

ParsedMessage make_snapshot(std::int64_t seq_id, Levels bids, Levels asks) {
    return make_book(BookUpdate::Type::snapshot, 0, seq_id, std::move(bids), std::move(asks));
}

ParsedMessage make_update(std::int64_t prev_seq_id, std::int64_t seq_id, Levels bids,
                          Levels asks) {
    return make_book(BookUpdate::Type::update, prev_seq_id, seq_id, std::move(bids),
                     std::move(asks));
}

ParsedMessage make_trades(std::vector<Trade> trades) {
    ParsedMessage message;
    message.type = MessageType::trades;
    message.trades = std::move(trades);
    return message;
}

ParsedMessage make_empty(MessageType type) {
    ParsedMessage message;
    message.type = type;
    return message;
}

// A cleaner and a collector that work together, like in the real program.
struct Stream {
    Cleaner cleaner;
    RowCollector collector{"XAU-USDT"};
    std::int64_t next_offset = 0;

    void add(const ParsedMessage& message, std::int64_t arrival_us = kNoon) {
        const CleanResult& result = cleaner.process(arrival_us, message);
        collector.add(next_offset++, message, result, cleaner);
    }

    // Ends the batch, and returns its only part.
    BatchPart finish_one_part() {
        RowBatch batch = collector.finish();
        if (batch.parts.size() != 1) throw std::runtime_error("Expected exactly one part");
        return batch.parts[0];
    }
};

// ---------- Reading columns ----------

// Returns a column's values. A null becomes std::nullopt.
template <typename ArrowArray>
auto read_column(const arrow::Table& table, const std::string& name) {
    using Value = std::decay_t<decltype(std::declval<ArrowArray>().GetView(0))>;
    std::vector<std::optional<Value>> values;
    const auto column = table.GetColumnByName(name);
    if (!column) throw std::runtime_error("There is no column " + name);
    // Arrow can split a column into several pieces, called chunks.
    for (const auto& chunk : column->chunks()) {
        const auto& array = dynamic_cast<const ArrowArray&>(*chunk);  // Throws on a wrong type.
        for (std::int64_t i = 0; i < array.length(); ++i) {
            if (array.IsNull(i)) {
                values.push_back(std::nullopt);
            } else {
                values.push_back(array.GetView(i));
            }
        }
    }
    return values;
}

// GetView() on text gives a std::string_view into the table, so copy it.
std::vector<std::string> texts(const arrow::Table& table, const std::string& name) {
    std::vector<std::string> values;
    for (const auto& value : read_column<arrow::StringArray>(table, name)) {
        values.emplace_back(value.value_or("null"));
    }
    return values;
}

auto doubles(const arrow::Table& table, const std::string& name) {
    return read_column<arrow::DoubleArray>(table, name);
}
auto numbers(const arrow::Table& table, const std::string& name) {
    return read_column<arrow::Int64Array>(table, name);
}
auto times(const arrow::Table& table, const std::string& name) {
    return read_column<arrow::TimestampArray>(table, name);
}

// The types we expect back. nullopt means null.
using Doubles = std::vector<std::optional<double>>;
using Numbers = std::vector<std::optional<std::int64_t>>;
using Bools = std::vector<std::optional<bool>>;
using Texts = std::vector<std::string>;

}  // namespace

// ---------- Prices and times ----------

// EXPECT_EQ on doubles means exactly equal, not "almost". That's what we want here.
TEST(RowCollectorTest, PricesBecomeTheSameDoubleAsWritingThemInCode) {
    Stream stream;
    stream.add(make_snapshot(1, {{364659, 1}, {364658, 1}}, {{364680, 1}, {364700, 1}}));
    const BatchPart part = stream.finish_one_part();
    EXPECT_EQ(doubles(part.table(TableId::book_levels), "price"),
              (Doubles{3646.59, 3646.58, 3646.8, 3647.0}));
    EXPECT_EQ(doubles(part.table(TableId::quotes), "bid_price"), Doubles{3646.59});
    EXPECT_EQ(doubles(part.table(TableId::quotes), "ask_price"), Doubles{3646.8});
}

// Goes through every price from 0.00 to 10,000.00. std::stod reads text like Python does.
TEST(RowCollectorTest, EveryPriceUpToTenThousandIsExact) {
    Levels bids;
    for (std::int64_t price = 0; price <= 1'000'000; ++price) bids.push_back({price, 1});
    Stream stream;
    stream.add(make_snapshot(1, std::move(bids), {}));

    const BatchPart part = stream.finish_one_part();
    const Doubles prices = doubles(part.table(TableId::book_levels), "price");
    ASSERT_EQ(prices.size(), 1'000'001u);
    for (std::size_t i = 0; i < prices.size(); ++i) {
        const std::string hundredths = std::to_string(100 + i % 100).substr(1);  // 5 -> "05"
        ASSERT_EQ(prices[i], std::stod(std::to_string(i / 100) + "." + hundredths));
    }
}

TEST(RowCollectorTest, TimesAreRealUtcTimestamps) {
    Stream stream;
    stream.add(make_snapshot(1, {{100, 1}}, {{200, 1}}), kNoon + 123'456);
    const BatchPart part = stream.finish_one_part();
    for (const TableId id : {TableId::quotes, TableId::book_levels, TableId::events}) {
        const arrow::Table& table = part.table(id);
        EXPECT_TRUE(table.schema()->GetFieldByName("arrival_time")->type()->Equals(
            arrow::timestamp(arrow::TimeUnit::MICRO, "UTC")));
        EXPECT_TRUE(table.schema()->GetFieldByName("exchange_time")->type()->Equals(
            arrow::timestamp(arrow::TimeUnit::MILLI, "UTC")));
        EXPECT_EQ(times(table, "arrival_time").at(0), kNoon + 123'456);
        EXPECT_EQ(times(table, "exchange_time").at(0), kExchangeMs);
    }
}

TEST(RowCollectorTest, EveryTableHasTheNotesAboutItsData) {
    Stream stream;
    stream.add(make_empty(MessageType::ticker));
    const BatchPart part = stream.finish_one_part();
    for (const auto& table : part.tables) {
        const auto metadata = table->schema()->metadata();
        ASSERT_NE(metadata, nullptr);
        EXPECT_EQ(metadata->Get("instrument").ValueOr(""), "XAU-USDT");
        EXPECT_EQ(metadata->Get("price_unit").ValueOr(""), "USDT per XAU");
        EXPECT_EQ(metadata->Get("size_unit").ValueOr(""), "contracts");
        EXPECT_EQ(metadata->Get("contract_size").ValueOr(""), "1 contract = 0.001 XAU");
    }
}

// ---------- Quotes ----------

TEST(RowCollectorTest, OneQuoteForEachChangeOfTheBestPriceOrSize) {
    Stream stream;
    stream.add(make_snapshot(1, {{100, 5}, {90, 5}}, {{200, 7}}));  // The first quote.
    stream.add(make_update(1, 2, {{90, 6}}, {}));                   // Not the best: no quote.
    stream.add(make_update(2, 3, {{100, 4}}, {}));                  // A new size.
    stream.add(make_update(3, 4, {{100, 0}}, {}));                  // 90 is now the best bid.
    stream.add(make_update(4, 5, {}, {{150, 1}}));                  // A new best ask.
    stream.add(make_update(5, 6, {}, {}));                          // Nothing changed.

    const BatchPart part = stream.finish_one_part();
    const arrow::Table& quotes = part.table(TableId::quotes);
    EXPECT_EQ(numbers(quotes, "message_offset"), (Numbers{0, 2, 3, 4}));
    EXPECT_EQ(doubles(quotes, "bid_price"), (Doubles{1.0, 1.0, 0.9, 0.9}));
    EXPECT_EQ(numbers(quotes, "bid_size"), (Numbers{5, 4, 6, 6}));
    EXPECT_EQ(doubles(quotes, "ask_price"), (Doubles{2.0, 2.0, 2.0, 1.5}));
    EXPECT_EQ(numbers(quotes, "ask_size"), (Numbers{7, 7, 7, 1}));
}

TEST(RowCollectorTest, AnEmptySideIsNullAndNotZero) {
    Stream stream;
    stream.add(make_snapshot(1, {{100, 5}}, {{200, 7}}));
    stream.add(make_update(1, 2, {}, {{200, 0}}));
    const BatchPart part = stream.finish_one_part();
    const arrow::Table& quotes = part.table(TableId::quotes);
    EXPECT_EQ(doubles(quotes, "bid_price"), (Doubles{1.0, 1.0}));
    EXPECT_EQ(doubles(quotes, "ask_price"), (Doubles{2.0, std::nullopt}));
    EXPECT_EQ(numbers(quotes, "ask_size"), (Numbers{7, std::nullopt}));
}

TEST(RowCollectorTest, ANewBatchDoesntRepeatAnUnchangedQuote) {
    Stream stream;
    stream.add(make_snapshot(1, {{100, 5}}, {{200, 7}}));
    stream.finish_one_part();
    stream.add(make_update(1, 2, {{90, 1}}, {}));
    EXPECT_EQ(stream.finish_one_part().table(TableId::quotes).num_rows(), 0);
}

// ---------- Book levels ----------

TEST(RowCollectorTest, StoresEveryChangedLevelAndRemovedPrices) {
    Stream stream;
    stream.add(make_snapshot(10, {{100, 5}}, {{200, 7}}));
    stream.add(make_update(10, 12, {{100, 0}, {95, 3}}, {{210, 8}}));

    const BatchPart part = stream.finish_one_part();
    const arrow::Table& levels = part.table(TableId::book_levels);
    EXPECT_EQ(numbers(levels, "message_offset"), (Numbers{0, 0, 1, 1, 1}));
    EXPECT_EQ(numbers(levels, "seq_id"), (Numbers{10, 10, 12, 12, 12}));
    EXPECT_EQ(read_column<arrow::BooleanArray>(levels, "is_snapshot"),
              (Bools{true, true, false, false, false}));
    EXPECT_EQ(texts(levels, "side"), (Texts{"bid", "ask", "bid", "bid", "ask"}));
    EXPECT_EQ(doubles(levels, "price"), (Doubles{1.0, 2.0, 1.0, 0.95, 2.1}));
    EXPECT_EQ(numbers(levels, "size"), (Numbers{5, 7, 0, 3, 8}));
}

// ---------- Trades ----------

TEST(RowCollectorTest, StoresKeptTradesAndTurnsRejectedOnesIntoEvents) {
    Stream stream;
    stream.add(make_trades({{1, 364659, 2, Side::buy, 1000}}));  // No book yet: unchecked.
    stream.add(make_snapshot(1, {{364600, 1}}, {{364700, 1}}));
    stream.add(make_trades({
        {2, 364680, 3, Side::sell, 1001},  // Accepted.
        {3, 500000, 4, Side::buy, 1002},   // Far from the book: suspicious.
        {2, 364680, 3, Side::sell, 1003},  // A duplicate.
        {4, 364680, 0, Side::sell, 1004},  // Size 0.
    }));

    const BatchPart part = stream.finish_one_part();
    const arrow::Table& trades = part.table(TableId::trades);
    EXPECT_EQ(numbers(trades, "message_offset"), (Numbers{0, 2, 2}));
    EXPECT_EQ(times(trades, "exchange_time"), (Numbers{1000, 1001, 1002}));
    EXPECT_EQ(numbers(trades, "trade_id"), (Numbers{1, 2, 3}));
    EXPECT_EQ(doubles(trades, "price"), (Doubles{3646.59, 3646.8, 5000.0}));
    EXPECT_EQ(numbers(trades, "size"), (Numbers{2, 3, 4}));
    EXPECT_EQ(texts(trades, "side"), (Texts{"buy", "sell", "buy"}));
    EXPECT_EQ(texts(trades, "check"), (Texts{"unchecked", "accepted", "suspicious"}));

    const arrow::Table& events = part.table(TableId::events);
    EXPECT_EQ(texts(events, "type"), (Texts{"snapshot", "rejected_trade", "rejected_trade"}));
    EXPECT_EQ(times(events, "exchange_time"), (Numbers{kExchangeMs, 1003, 1004}));
    EXPECT_EQ(numbers(events, "seq_id"), (Numbers{1, std::nullopt, std::nullopt}));
}

// ---------- Events ----------

TEST(RowCollectorTest, ALongGapIsOnlyItsStartAndTheSnapshotThatEndsIt) {
    Stream stream;
    stream.add(make_snapshot(1, {{100, 5}}, {{200, 7}}));
    stream.add(make_update(8, 9, {{110, 1}}, {}));  // We missed something.
    for (std::int64_t i = 9; i < 109; ++i) stream.add(make_update(i, i + 1, {{120, i}}, {}));
    stream.add(make_snapshot(200, {{130, 5}}, {{200, 7}}));

    const BatchPart part = stream.finish_one_part();
    const arrow::Table& events = part.table(TableId::events);
    EXPECT_EQ(texts(events, "type"), (Texts{"snapshot", "gap", "snapshot"}));
    EXPECT_EQ(numbers(events, "message_offset"), (Numbers{0, 1, 102}));
    EXPECT_EQ(numbers(events, "seq_id"), (Numbers{1, 9, 200}));

    // Nothing from the gap itself is in the other tables.
    EXPECT_EQ(numbers(part.table(TableId::quotes), "message_offset"), (Numbers{0, 102}));
    EXPECT_EQ(numbers(part.table(TableId::book_levels), "message_offset"),
              (Numbers{0, 0, 102, 102}));
}

TEST(RowCollectorTest, ACrossedBookIsAnEventWithoutQuotesOrLevels) {
    Stream stream;
    stream.add(make_snapshot(1, {{100, 5}}, {{200, 7}}));
    stream.add(make_update(1, 2, {{250, 1}}, {}));  // The best bid is above the best ask.
    const BatchPart part = stream.finish_one_part();
    EXPECT_EQ(texts(part.table(TableId::events), "type"), (Texts{"snapshot", "crossed_book"}));
    EXPECT_EQ(part.table(TableId::quotes).num_rows(), 1);
    EXPECT_EQ(part.table(TableId::book_levels).num_rows(), 2);
}

TEST(RowCollectorTest, AParseErrorHasNoExchangeTimeOrSeqId) {
    Stream stream;
    stream.add(make_empty(MessageType::error));
    const BatchPart part = stream.finish_one_part();
    const arrow::Table& events = part.table(TableId::events);
    EXPECT_EQ(texts(events, "type"), Texts{"parse_error"});
    EXPECT_EQ(times(events, "arrival_time"), Numbers{kNoon});
    EXPECT_EQ(times(events, "exchange_time"), Numbers{std::nullopt});
    EXPECT_EQ(numbers(events, "seq_id"), Numbers{std::nullopt});
}

TEST(RowCollectorTest, MissedMessagesAreOneEventBeforeTheNextMessage) {
    Stream stream;
    stream.add(make_snapshot(1, {{100, 5}}, {{200, 7}}));
    stream.cleaner.messages_are_missing();
    stream.collector.messages_are_missing();
    stream.next_offset = 50;
    // It fits the snapshot, but we don't trust the book anymore, so it has no other rows.
    stream.add(make_update(1, 2, {{110, 1}}, {}));
    stream.add(make_snapshot(9, {{130, 5}}, {{200, 7}}));

    const BatchPart part = stream.finish_one_part();
    const arrow::Table& events = part.table(TableId::events);
    EXPECT_EQ(texts(events, "type"), (Texts{"snapshot", "missed_messages", "snapshot"}));
    EXPECT_EQ(numbers(events, "message_offset"), (Numbers{0, 50, 51}));
    EXPECT_EQ(times(events, "exchange_time"),
              (Numbers{kExchangeMs, std::nullopt, kExchangeMs}));
    EXPECT_EQ(numbers(events, "seq_id"), (Numbers{1, std::nullopt, 9}));
    EXPECT_EQ(numbers(part.table(TableId::quotes), "message_offset"), (Numbers{0, 51}));
    EXPECT_EQ(numbers(part.table(TableId::book_levels), "message_offset"),
              (Numbers{0, 0, 51, 51}));
}

// The message after the hole can itself be the snapshot that ends it. The order of the two
// events matters: the last one says that the book is fine.
TEST(RowCollectorTest, MissedMessagesComeBeforeASnapshotInTheSameMessage) {
    Stream stream;
    stream.cleaner.messages_are_missing();
    stream.collector.messages_are_missing();
    EXPECT_TRUE(stream.collector.finish().empty());  // It waits for a message, also here.
    stream.add(make_snapshot(1, {{100, 5}}, {{200, 7}}), kMidnight);

    const BatchPart part = stream.finish_one_part();
    const arrow::Table& events = part.table(TableId::events);
    EXPECT_EQ(texts(events, "type"), (Texts{"missed_messages", "snapshot"}));
    EXPECT_EQ(times(events, "arrival_time"), (Numbers{kMidnight, kMidnight}));
    EXPECT_EQ(part.table(TableId::quotes).num_rows(), 1);
}

// ---------- Batches and parts ----------

TEST(RowCollectorTest, MessagesWithoutRowsStillCountAndGiveEmptyTables) {
    Stream stream;
    stream.add(make_empty(MessageType::ignored));
    stream.add(make_empty(MessageType::ticker));
    stream.add(make_update(5, 6, {{100, 1}}, {}));  // Before any snapshot, so it's rejected.
    EXPECT_EQ(stream.collector.messages(), 3u);

    const BatchPart part = stream.finish_one_part();
    EXPECT_EQ(part.first_offset, 0);
    EXPECT_EQ(part.last_offset, 2);
    for (const auto& table : part.tables) {
        ASSERT_NE(table, nullptr);
        EXPECT_EQ(table->num_rows(), 0);
        EXPECT_GT(table->num_columns(), 3);  // The columns are there, even without rows.
    }
    EXPECT_EQ(stream.collector.messages(), 0u);
}

TEST(RowCollectorTest, WithoutMessagesTheBatchIsEmpty) {
    RowCollector collector("XAU-USDT");
    EXPECT_TRUE(collector.finish().empty());
}

TEST(RowCollectorTest, SplitsABatchExactlyAtMidnightUtc) {
    Stream stream;
    stream.add(make_snapshot(1, {{100, 5}}, {{200, 7}}), kMidnight - 1);  // 1 us before.
    stream.add(make_update(1, 2, {{100, 6}}, {}), kMidnight);
    stream.add(make_empty(MessageType::ticker), kMidnight + 1);  // No rows, but it counts.

    const RowBatch batch = stream.collector.finish();
    ASSERT_EQ(batch.parts.size(), 2u);
    EXPECT_EQ(batch.first_offset(), 0);
    EXPECT_EQ(batch.last_offset(), 2);

    const BatchPart& before = batch.parts[0];
    EXPECT_EQ(before.date, std::chrono::sys_days(2026y / 12 / 27));
    EXPECT_EQ(before.first_offset, 0);
    EXPECT_EQ(before.last_offset, 0);
    EXPECT_EQ(numbers(before.table(TableId::quotes), "bid_size"), Numbers{5});

    const BatchPart& after = batch.parts[1];
    EXPECT_EQ(after.date, std::chrono::sys_days(2026y / 12 / 28));
    EXPECT_EQ(after.first_offset, 1);
    EXPECT_EQ(after.last_offset, 2);
    EXPECT_EQ(numbers(after.table(TableId::quotes), "bid_size"), Numbers{6});
}

// WSL's clock is sometimes set back a few seconds, and that can happen just after midnight.
TEST(RowCollectorTest, AClockSetBackOverMidnightGivesThreeParts) {
    Stream stream;
    for (const std::int64_t arrival_us : {kMidnight - 1, kMidnight + 1, kMidnight - 1}) {
        stream.add(make_empty(MessageType::error), arrival_us);
    }
    const RowBatch batch = stream.collector.finish();
    ASSERT_EQ(batch.parts.size(), 3u);
    for (std::size_t i = 0; i < 3; ++i) {
        // No two parts share an offset, so their files can't have the same name.
        EXPECT_EQ(batch.parts[i].first_offset, static_cast<std::int64_t>(i));
        EXPECT_EQ(batch.parts[i].last_offset, static_cast<std::int64_t>(i));
        EXPECT_EQ(batch.parts[i].table(TableId::events).num_rows(), 1);
    }
    EXPECT_EQ(batch.parts[0].date, batch.parts[2].date);
}

TEST(RowCollectorTest, OffsetsMustGoUpButMayJump) {
    Cleaner cleaner;
    RowCollector collector("XAU-USDT");
    const ParsedMessage message = make_empty(MessageType::error);
    const CleanResult& result = cleaner.process(kNoon, message);

    EXPECT_THROW(collector.add(-1, message, result, cleaner), std::invalid_argument);
    collector.add(5, message, result, cleaner);
    EXPECT_THROW(collector.add(5, message, result, cleaner), std::invalid_argument);
    EXPECT_THROW(collector.add(4, message, result, cleaner), std::invalid_argument);
    collector.add(9, message, result, cleaner);  // Kafka can have deleted what's in between.

    const RowBatch batch = collector.finish();
    EXPECT_EQ(batch.first_offset(), 5);
    EXPECT_EQ(batch.last_offset(), 9);
    // Still true in the next batch.
    EXPECT_THROW(collector.add(9, message, result, cleaner), std::invalid_argument);
}
