#include "clean/parser_pool.hpp"

#include <cstddef>
#include <filesystem>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include "collect/recording.hpp"

namespace {

// ---------- Making messages ----------

// A trade whose ID we choose, so we can tell the messages apart and check their order.
std::string make_trade(std::size_t id) {
    return R"({"arg":{"channel":"trades","instId":"XAU-USDT"},"data":[{"tradeId":")" +
           std::to_string(id) + R"(","price":"3646.55","size":"16","side":"buy","ts":"100"}]})";
}

// A book update with this many asks. 700 asks make a message of about 15 KB.
std::string make_book(std::size_t seq_id, std::size_t ask_count) {
    std::string json = R"({"arg":{"channel":"books","instId":"XAU-USDT"},"action":"update",)"
                       R"("data":{"asks":[)";
    for (std::size_t i = 0; i < ask_count; ++i) {
        if (i > 0) json += ',';
        json += R"(["3631.75",")" + std::to_string(i) + R"("])";
    }
    return json + R"(],"bids":[],"ts":"100","prevSeqId":"1","seqId":")" + std::to_string(seq_id) +
           R"("}})";
}

// Real messages, small and big made-up ones, and some bad ones, all mixed together.
std::vector<std::string> make_mixed_messages(std::size_t count) {
    RecordingReader reader(std::filesystem::path(TEST_DATA_DIR) / "sample_messages.txt");
    std::vector<std::string> samples;
    RecordedMessage recorded;
    while (reader.next(recorded)) samples.push_back(recorded.json);
    if (samples.empty()) throw std::runtime_error("sample_messages.txt has no messages");

    std::vector<std::string> messages;
    for (std::size_t i = 0; i < count; ++i) {
        if (i % 50 == 7) {
            messages.push_back(make_book(i, 700));
        } else if (i % 20 == 3) {
            messages.push_back(make_trade(i) + "}");  // Bad: one bracket too many.
        } else if (i % 2 == 0) {
            messages.push_back(samples[i / 2 % samples.size()]);
        } else {
            messages.push_back(make_trade(i));
        }
    }
    return messages;
}

// ---------- Checking results ----------

void expect_same_levels(const std::vector<PriceLevel>& actual,
                        const std::vector<PriceLevel>& expected) {
    ASSERT_EQ(actual.size(), expected.size());
    for (std::size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(actual[i].price, expected[i].price) << "level " << i;
        EXPECT_EQ(actual[i].size, expected[i].size) << "level " << i;
    }
}

// Compares every field, including the ones that should be empty for this type.
void expect_same_message(const ParsedMessage& actual, const ParsedMessage& expected) {
    EXPECT_EQ(actual.type, expected.type);
    EXPECT_EQ(actual.error, expected.error);

    EXPECT_EQ(actual.book.type, expected.book.type);
    EXPECT_EQ(actual.book.exchange_time_ms, expected.book.exchange_time_ms);
    EXPECT_EQ(actual.book.seq_id, expected.book.seq_id);
    EXPECT_EQ(actual.book.prev_seq_id, expected.book.prev_seq_id);
    expect_same_levels(actual.book.asks, expected.book.asks);
    expect_same_levels(actual.book.bids, expected.book.bids);

    ASSERT_EQ(actual.trades.size(), expected.trades.size());
    for (std::size_t i = 0; i < expected.trades.size(); ++i) {
        EXPECT_EQ(actual.trades[i].trade_id, expected.trades[i].trade_id);
        EXPECT_EQ(actual.trades[i].price, expected.trades[i].price);
        EXPECT_EQ(actual.trades[i].size, expected.trades[i].size);
        EXPECT_EQ(actual.trades[i].side, expected.trades[i].side);
        EXPECT_EQ(actual.trades[i].exchange_time_ms, expected.trades[i].exchange_time_ms);
    }

    EXPECT_EQ(actual.ticker.last_price, expected.ticker.last_price);
    EXPECT_EQ(actual.ticker.last_size, expected.ticker.last_size);
    EXPECT_EQ(actual.ticker.best_bid_price, expected.ticker.best_bid_price);
    EXPECT_EQ(actual.ticker.best_bid_size, expected.ticker.best_bid_size);
    EXPECT_EQ(actual.ticker.best_ask_price, expected.ticker.best_ask_price);
    EXPECT_EQ(actual.ticker.best_ask_size, expected.ticker.best_ask_size);
    EXPECT_EQ(actual.ticker.exchange_time_ms, expected.ticker.exchange_time_ms);
}

// Parses the messages with the pool and with a single Parser. Both must agree on every one.
void expect_same_as_one_parser(ParserPool& pool, std::span<const std::string> messages) {
    const std::vector<std::string_view> batch(messages.begin(), messages.end());
    const auto results = pool.parse(batch);
    ASSERT_EQ(results.size(), messages.size());

    Parser parser;
    for (std::size_t i = 0; i < messages.size(); ++i) {
        SCOPED_TRACE("message " + std::to_string(i));  // Printed if a check below fails.
        expect_same_message(results[i], parser.parse(messages[i]));
    }
}

}  // namespace

// ---------- Tests that run with 1, 2, 4 and 8 threads ----------

class ParserPoolTest : public ::testing::TestWithParam<std::size_t> {
protected:
    ParserPool pool_{GetParam()};
};

INSTANTIATE_TEST_SUITE_P(Threads, ParserPoolTest, ::testing::Values(1, 2, 4, 8),
                         ::testing::PrintToStringParamName());

TEST_P(ParserPoolTest, HasTheRightNumberOfThreads) {
    EXPECT_EQ(pool_.thread_count(), GetParam());
}

TEST_P(ParserPoolTest, MatchesOneParser) {
    expect_same_as_one_parser(pool_, make_mixed_messages(1000));
}

// Doesn't use a second Parser: the trade IDs alone show that the order is right.
TEST_P(ParserPoolTest, KeepsTheOrder) {
    std::vector<std::string> messages;
    for (std::size_t i = 0; i < 5000; ++i) messages.push_back(make_trade(i));

    const std::vector<std::string_view> batch(messages.begin(), messages.end());
    const auto results = pool_.parse(batch);
    ASSERT_EQ(results.size(), messages.size());
    for (std::size_t i = 0; i < results.size(); ++i) {
        ASSERT_EQ(results[i].trades.size(), 1u) << "message " << i;
        ASSERT_EQ(results[i].trades[0].trade_id, static_cast<std::int64_t>(i));
    }
}

TEST_P(ParserPoolTest, EmptyBatch) {
    EXPECT_TRUE(pool_.parse({}).empty());
    expect_same_as_one_parser(pool_, make_mixed_messages(10));  // The pool still works.
}

TEST_P(ParserPoolTest, OneMessage) {
    expect_same_as_one_parser(pool_, std::vector{make_trade(42)});
}

TEST_P(ParserPoolTest, FewerMessagesThanThreads) {
    // Each book is bigger than a chunk, so there are 3 chunks, and with 4 or 8 threads
    // some threads find nothing to do.
    expect_same_as_one_parser(
        pool_, std::vector{make_book(1, 700), make_book(2, 700), make_book(3, 700)});
}

// Growing and shrinking batches check that no old result is left behind in reused memory.
TEST_P(ParserPoolTest, ManyBatchesInARow) {
    const std::vector<std::string> messages = make_mixed_messages(300);
    const std::span<const std::string> all(messages);
    for (std::size_t round = 0; round < 200; ++round) {
        SCOPED_TRACE("round " + std::to_string(round));
        const std::size_t size = round * 37 % 100;         // 0 to 99 messages.
        expect_same_as_one_parser(pool_, all.subspan(round, size));  // Start somewhere new.
    }
}

TEST_P(ParserPoolTest, BadMessageOnlyAffectsItsOwnPosition) {
    constexpr std::size_t count = 200;
    for (const std::size_t bad : {std::size_t{0}, count / 2, count - 1}) {
        std::vector<std::string> messages;
        for (std::size_t i = 0; i < count; ++i) messages.push_back(make_trade(i));
        messages[bad].resize(messages[bad].size() / 2);  // Cut the message in half.

        const std::vector<std::string_view> batch(messages.begin(), messages.end());
        const auto results = pool_.parse(batch);
        ASSERT_EQ(results.size(), count);
        for (std::size_t i = 0; i < count; ++i) {
            SCOPED_TRACE("bad message " + std::to_string(bad) + ", checking " + std::to_string(i));
            if (i == bad) {
                EXPECT_EQ(results[i].type, MessageType::error);
                EXPECT_EQ(results[i].error, "not a valid JSON object");
                EXPECT_TRUE(results[i].trades.empty());
            } else {
                EXPECT_EQ(results[i].type, MessageType::trades);
                EXPECT_EQ(results[i].error, "");
                ASSERT_EQ(results[i].trades.size(), 1u);
                EXPECT_EQ(results[i].trades[0].trade_id, static_cast<std::int64_t>(i));
            }
        }
    }
}

// If a pool hangs here, the test never ends, and ctest stops it when its time limit is up.
TEST_P(ParserPoolTest, StartsAndStopsManyTimes) {
    const std::vector<std::string> messages = make_mixed_messages(5);
    const std::vector<std::string_view> batch(messages.begin(), messages.end());
    for (int i = 0; i < 300; ++i) {
        ParserPool unused(GetParam());  // Destroyed right away, maybe before its threads run.
        ParserPool used(GetParam());
        ASSERT_EQ(used.parse(batch).size(), batch.size());
    }
}

// ---------- Other tests ----------

TEST(ParserPoolSetupTest, RejectsZeroThreads) {
    EXPECT_THROW(ParserPool(0), std::invalid_argument);
}
