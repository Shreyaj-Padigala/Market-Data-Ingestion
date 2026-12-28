#include "clean/parser.hpp"

#include <filesystem>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include "collect/recording.hpp"

namespace {

// One good message of each kind, small enough to read. The tests below break them on purpose.
const std::string kBook =
    R"({"arg":{"channel":"books","instId":"XAU-USDT"},"action":"update","data":{)"
    R"("asks":[["3631.75","18890"]],"bids":[["3631.58","4"],["3631.5","0"]],)"
    R"("ts":"1798415749393","prevSeqId":"10","seqId":"14"}})";
const std::string kTrades =
    R"({"arg":{"channel":"trades","instId":"XAU-USDT"},"data":[)"
    R"({"tradeId":"1","price":"3646.55","size":"16","side":"buy","ts":"100"},)"
    R"({"tradeId":"2","price":"3646.5","size":"3","side":"sell","ts":"101"}]})";
const std::string kTicker =
    R"({"arg":{"channel":"tickers","instId":"XAU-USDT"},"data":[{"last":"3631.7","lastSize":"6",)"
    R"("askPrice":"3631.75","askSize":"18890","bidPrice":"3631.74","bidSize":"47767",)"
    R"("ts":"1798415744291"}]})";
const std::string kSubscribeReply =
    R"({"event":"subscribe","arg":{"channel":"books","instId":"XAU-USDT"}})";

// Returns `text` with the first `from` changed to `to`. Fails the test if `from` isn't there,
// so a typo in a test can't make it pass by accident.
std::string replace(std::string text, std::string_view from, std::string_view to) {
    const auto position = text.find(from);
    if (position == std::string::npos) {
        ADD_FAILURE() << "\"" << from << "\" is not in: " << text;
        return text;
    }
    return text.replace(position, from.size(), to);
}

// Checks that the message is an error, has a reason, and left no data behind.
void expect_error(Parser& parser, std::string_view json) {
    const ParsedMessage& message = parser.parse(json);
    EXPECT_EQ(message.type, MessageType::error) << "message: " << json;
    EXPECT_FALSE(message.error.empty()) << "message: " << json;
    EXPECT_TRUE(message.book.asks.empty());
    EXPECT_TRUE(message.book.bids.empty());
    EXPECT_EQ(message.book.seq_id, 0);
    EXPECT_EQ(message.book.exchange_time_ms, 0);
    EXPECT_TRUE(message.trades.empty());
    EXPECT_EQ(message.ticker.last_price, 0);
    EXPECT_EQ(message.ticker.exchange_time_ms, 0);
}

void expect_level(const PriceLevel& level, std::int64_t price, std::int64_t size) {
    EXPECT_EQ(level.price, price);
    EXPECT_EQ(level.size, size);
}

std::vector<std::string> read_samples() {
    RecordingReader reader(std::filesystem::path(TEST_DATA_DIR) / "sample_messages.txt");
    std::vector<std::string> samples;
    RecordedMessage message;
    while (reader.next(message)) samples.push_back(message.json);
    return samples;
}

}  // namespace

// ---------- Real BloFin messages ----------

class SampleParserTest : public ::testing::Test {
protected:
    void SetUp() override { ASSERT_EQ(samples_.size(), 10u); }

    std::vector<std::string> samples_ = read_samples();
    Parser parser_;
};

TEST_F(SampleParserTest, EveryLineHasTheRightType) {
    const std::vector<MessageType> expected = {
        MessageType::trades,  MessageType::ignored, MessageType::book,   MessageType::ignored,
        MessageType::ignored, MessageType::book,    MessageType::ticker, MessageType::book,
        MessageType::book,    MessageType::ticker,
    };
    for (std::size_t i = 0; i < samples_.size(); ++i) {
        const ParsedMessage& message = parser_.parse(samples_[i]);
        EXPECT_EQ(message.type, expected[i]) << "line " << i + 1;
        EXPECT_EQ(message.error, "") << "line " << i + 1;
    }
}

TEST_F(SampleParserTest, ReadsTheTrade) {
    const ParsedMessage& message = parser_.parse(samples_[0]);
    ASSERT_EQ(message.trades.size(), 1u);
    const Trade& trade = message.trades[0];
    EXPECT_EQ(trade.trade_id, 4113632750);
    EXPECT_EQ(trade.price, 364655);
    EXPECT_EQ(trade.size, 16);
    EXPECT_EQ(trade.side, Side::buy);
    EXPECT_EQ(trade.exchange_time_ms, 1798411740450);
}

TEST_F(SampleParserTest, ReadsTheTicker) {
    const ParsedMessage& message = parser_.parse(samples_[6]);
    ASSERT_EQ(message.type, MessageType::ticker);
    EXPECT_EQ(message.ticker.last_price, 363170);
    EXPECT_EQ(message.ticker.last_size, 6);
    EXPECT_EQ(message.ticker.best_bid_price, 363174);
    EXPECT_EQ(message.ticker.best_bid_size, 47767);
    EXPECT_EQ(message.ticker.best_ask_price, 363175);
    EXPECT_EQ(message.ticker.best_ask_size, 18890);
    EXPECT_EQ(message.ticker.exchange_time_ms, 1798415744291);
}

TEST_F(SampleParserTest, ReadsTheSnapshot) {
    const ParsedMessage& message = parser_.parse(samples_[2]);
    ASSERT_EQ(message.type, MessageType::book);
    const BookUpdate& book = message.book;
    EXPECT_EQ(book.type, BookUpdate::Type::snapshot);
    EXPECT_EQ(book.exchange_time_ms, 1798415748885);
    EXPECT_EQ(book.seq_id, 4118127835);
    EXPECT_EQ(book.prev_seq_id, 0);

    ASSERT_EQ(book.asks.size(), 5u);
    expect_level(book.asks[0], 363175, 21658);
    expect_level(book.asks[1], 363176, 7377);
    expect_level(book.asks[2], 363177, 8608);
    expect_level(book.asks[3], 363178, 10898);
    expect_level(book.asks[4], 363179, 2);

    ASSERT_EQ(book.bids.size(), 5u);
    expect_level(book.bids[0], 363174, 47767);
    expect_level(book.bids[1], 363160, 1);
    expect_level(book.bids[2], 363158, 2);
    expect_level(book.bids[3], 363157, 2);
    expect_level(book.bids[4], 363156, 4);
}

// This update also has two levels with size 0, which must be kept.
TEST_F(SampleParserTest, ReadsAnUpdateAndKeepsSizeZero) {
    const ParsedMessage& message = parser_.parse(samples_[7]);
    ASSERT_EQ(message.type, MessageType::book);
    const BookUpdate& book = message.book;
    EXPECT_EQ(book.type, BookUpdate::Type::update);
    EXPECT_EQ(book.exchange_time_ms, 1798415749661);
    EXPECT_EQ(book.seq_id, 4118127843);
    EXPECT_EQ(book.prev_seq_id, 4118127839);

    ASSERT_EQ(book.asks.size(), 6u);
    expect_level(book.asks[0], 363188, 1761);
    expect_level(book.asks[1], 363397, 0);
    expect_level(book.asks[2], 363467, 151);
    expect_level(book.asks[3], 363528, 0);
    expect_level(book.asks[4], 368776, 124599);
    expect_level(book.asks[5], 368783, 154710);

    ASSERT_EQ(book.bids.size(), 2u);
    expect_level(book.bids[0], 363149, 292);
    expect_level(book.bids[1], 363129, 6);
}

TEST_F(SampleParserTest, MessageCutOffAnywhereIsAnError) {
    for (const std::string& sample : samples_) {
        for (std::size_t length = 0; length < sample.size(); ++length) {
            // Copy the piece into memory of exactly that size, so that AddressSanitizer
            // notices if the parser reads even one character too far.
            const std::vector<char> piece(sample.begin(),
                                          sample.begin() + static_cast<std::ptrdiff_t>(length));
            expect_error(parser_, std::string_view(piece.data(), piece.size()));
        }
    }
}

// ---------- Good messages ----------

TEST(ParserTest, KeepsEveryTradeInOrder) {
    Parser parser;
    const ParsedMessage& message = parser.parse(kTrades);
    ASSERT_EQ(message.type, MessageType::trades);
    ASSERT_EQ(message.trades.size(), 2u);
    EXPECT_EQ(message.trades[0].trade_id, 1);
    EXPECT_EQ(message.trades[0].side, Side::buy);
    EXPECT_EQ(message.trades[1].trade_id, 2);
    EXPECT_EQ(message.trades[1].price, 364650);
    EXPECT_EQ(message.trades[1].side, Side::sell);
}

TEST(ParserTest, IgnoresExtraFields) {
    Parser parser;
    const std::string extra = R"("new":{"a":[1,2.5,null]},"ts":)";
    EXPECT_EQ(parser.parse(replace(kBook, R"("ts":)", extra)).type, MessageType::book);
    EXPECT_EQ(parser.parse(replace(kTrades, R"("ts":)", extra)).type, MessageType::trades);
    EXPECT_EQ(parser.parse(replace(kTicker, R"("ts":)", extra)).type, MessageType::ticker);
}

TEST(ParserTest, OldDataNeverLeaksIntoTheNextMessage) {
    Parser parser;
    ASSERT_EQ(parser.parse(kBook).type, MessageType::book);
    ASSERT_EQ(parser.parse(kTrades).type, MessageType::trades);
    ASSERT_EQ(parser.parse(kTicker).type, MessageType::ticker);

    const ParsedMessage& message = parser.parse(kSubscribeReply);
    EXPECT_EQ(message.type, MessageType::ignored);
    EXPECT_TRUE(message.book.asks.empty());
    EXPECT_TRUE(message.book.bids.empty());
    EXPECT_TRUE(message.trades.empty());
    EXPECT_EQ(message.ticker.last_price, 0);
}

// ---------- Bad messages ----------

TEST(ParserTest, RejectsBrokenJson) {
    Parser parser;
    for (const std::string_view bad :
         {"", " ", "hello", "{", "}", "{}", "[]", "null", "123", "\"text\"", "{\"arg\":}"}) {
        expect_error(parser, bad);
    }
    expect_error(parser, kBook + "}");
    expect_error(parser, kBook + kBook);
    expect_error(parser, replace(kBook, ":", " "));
}

TEST(ParserTest, RejectsMissingFields) {
    // Renaming a field makes the original one missing.
    const auto expect_all_needed = [](const std::string& good,
                                      const std::vector<std::string>& fields) {
        Parser parser;
        for (const std::string& field : fields) {
            expect_error(parser, replace(good, '"' + field + "\":", "\"renamed\":"));
        }
    };
    expect_all_needed(kBook, {"arg", "channel", "action", "data", "asks", "bids", "ts", "seqId",
                              "prevSeqId"});
    expect_all_needed(kTrades, {"arg", "channel", "data", "tradeId", "price", "size", "side", "ts"});
    expect_all_needed(kTicker, {"arg", "channel", "data", "last", "lastSize", "bidPrice", "bidSize",
                                "askPrice", "askSize", "ts"});
}

TEST(ParserTest, RejectsBadPrices) {
    Parser parser;
    // The quotes are included, so this also covers a number, null and a list instead of text.
    for (const std::string_view bad : {R"("")", R"("3631.123")", R"("-3631.5")", R"("abc")",
                                       R"("3631.")", R"("99999999999999999999")", "3631.5", "null",
                                       "[]"}) {
        expect_error(parser, replace(kBook, R"("3631.75")", bad));
        expect_error(parser, replace(kBook, R"("3631.5")", bad));  // The very last level.
        expect_error(parser, replace(kTrades, R"("3646.55")", bad));
        expect_error(parser, replace(kTrades, R"("3646.5")", bad));  // The second trade.
        expect_error(parser, replace(kTicker, R"("3631.7")", bad));
        expect_error(parser, replace(kTicker, R"("3631.74")", bad));
        expect_error(parser, replace(kTicker, R"("3631.75")", bad));
    }
}

TEST(ParserTest, RejectsBadSizesIdsAndTimes) {
    Parser parser;
    for (const std::string_view bad : {R"("")", R"("1.5")", R"("-1")", R"("x")", "1", "null"}) {
        expect_error(parser, replace(kBook, R"("18890")", bad));
        expect_error(parser, replace(kBook, R"("14")", bad));
        expect_error(parser, replace(kBook, R"("10")", bad));
        expect_error(parser, replace(kBook, R"("1798415749393")", bad));
        expect_error(parser, replace(kTrades, R"("16")", bad));
        expect_error(parser, replace(kTrades, R"("2")", bad));
        expect_error(parser, replace(kTicker, R"("47767")", bad));
        expect_error(parser, replace(kTicker, R"("1798415744291")", bad));
    }
}

TEST(ParserTest, RejectsWrongShapes) {
    Parser parser;
    expect_error(parser, replace(kBook, R"(["3631.75","18890"])", R"(["3631.75"])"));
    expect_error(parser, replace(kBook, R"(["3631.75","18890"])", R"(["3631.75","1","2"])"));
    expect_error(parser, replace(kBook, R"(["3631.75","18890"])", R"("3631.75")"));
    expect_error(parser, R"({"arg":{"channel":"books"},"action":"update","data":[]})");
    expect_error(parser, R"({"arg":{"channel":"trades"},"data":[]})");
    expect_error(parser, R"({"arg":{"channel":"trades"},"data":[5]})");
    expect_error(parser, R"({"arg":{"channel":"tickers"},"data":[]})");
    expect_error(parser, R"({"arg":{"channel":"tickers"},"data":{}})");
}

TEST(ParserTest, RejectsUnknownNames) {
    Parser parser;
    expect_error(parser, replace(kBook, "\"books\"", "\"candles\""));
    expect_error(parser, replace(kBook, "\"update\"", "\"delete\""));
    expect_error(parser, replace(kTrades, "\"sell\"", "\"SELL\""));
    expect_error(parser, R"({"event":"error","code":"60012","msg":"Invalid request"})");
}

TEST(ParserTest, SaysWhyAMessageIsBad) {
    Parser parser;
    EXPECT_EQ(parser.parse("{").error, "not a valid JSON object");
    EXPECT_EQ(parser.parse(replace(kTrades, "3646.55", "abc")).error, "missing or bad price");
}

TEST(ParserTest, GoodMessageStillWorksRightAfterABadOne) {
    Parser parser;
    const std::vector<std::string> bad_messages = {
        "", kBook.substr(0, kBook.size() / 2), replace(kBook, "\"0\"", "\"x\""),
        replace(kTrades, "3646.5\"", "x\""), replace(kTicker, "\"ts\"", "\"renamed\"")};

    for (const std::string& bad : bad_messages) {
        expect_error(parser, bad);
        const ParsedMessage& book = parser.parse(kBook);
        ASSERT_EQ(book.type, MessageType::book);
        EXPECT_EQ(book.error, "");
        ASSERT_EQ(book.book.asks.size(), 1u);
        expect_level(book.book.asks[0], 363175, 18890);
        ASSERT_EQ(book.book.bids.size(), 2u);
        expect_level(book.book.bids[1], 363150, 0);

        expect_error(parser, bad);
        const ParsedMessage& trades = parser.parse(kTrades);
        ASSERT_EQ(trades.type, MessageType::trades);
        EXPECT_EQ(trades.trades.size(), 2u);

        expect_error(parser, bad);
        const ParsedMessage& ticker = parser.parse(kTicker);
        ASSERT_EQ(ticker.type, MessageType::ticker);
        EXPECT_EQ(ticker.ticker.last_price, 363170);
    }
}
