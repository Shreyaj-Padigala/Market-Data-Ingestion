#include "store/parquet_reader.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <vector>

#include <gtest/gtest.h>

#include "clean/cleaner.hpp"
#include "collect/recording.hpp"  // For now_unix_us().
#include "store/parquet_writer.hpp"
#include "store/row_collector.hpp"

namespace fs = std::filesystem;

namespace {

constexpr std::int64_t kMidnight = 1'798'416'000'000'000;  // 2026-12-28 00:00:00 UTC.
using Ids = std::vector<std::int64_t>;

ParsedMessage trades(const Ids& ids) {
    ParsedMessage message;
    message.type = MessageType::trades;
    for (const std::int64_t id : ids) message.trades.push_back({id, 364680, 3, Side::sell, 1000});
    return message;
}

ParsedMessage snapshot(std::int64_t seq_id) {
    ParsedMessage message;
    message.type = MessageType::book;
    message.book = {BookUpdate::Type::snapshot, 1000, seq_id, 0, {{364680, 7}}, {{364659, 5}}};
    return message;
}

ParsedMessage update(std::int64_t seq_id, std::int64_t prev_seq_id, std::int64_t bid = 364659) {
    ParsedMessage message;
    message.type = MessageType::book;
    message.book = {BookUpdate::Type::update, 1000, seq_id, prev_seq_id, {}, {{bid, 6}}};
    return message;
}

// Gives each test its own empty folder with a writer, and deletes it afterwards.
class ParquetReaderTest : public ::testing::Test {
protected:
    ParquetReaderTest()
        : folder_(fs::temp_directory_path() /
                  ("mdi_reader_" +
                   std::string(
                       ::testing::UnitTest::GetInstance()->current_test_info()->name()) +
                   "_" + std::to_string(now_unix_us()))),
          writer_(folder_) {}

    void TearDown() override {
        std::error_code ignored;
        fs::remove_all(folder_, ignored);
    }

    // Processes one message. The offsets are 0, 1, 2...
    void add(const ParsedMessage& message) {
        const CleanResult& result = cleaner_.process(arrival_us_, message);
        collector_.add(next_offset_++, message, result, cleaner_);
    }
    void save() { writer_.save(collector_.finish()); }

    fs::path folder_;
    ParquetWriter writer_;
    Cleaner cleaner_;
    RowCollector collector_{"XAU-USDT"};
    std::int64_t next_offset_ = 0;
    std::int64_t arrival_us_ = kMidnight - 1'000'000;
};

}  // namespace

// ---------- Trade IDs ----------

TEST_F(ParquetReaderTest, AnEmptyFolderHasNoTradesAndNoBook) {
    EXPECT_EQ(newest_trade_ids(folder_, 100, 10), Ids{});
    EXPECT_FALSE(saved_book_is_trusted(folder_));
}

TEST_F(ParquetReaderTest, FindsTheNewestTradesBeforeAnOffset) {
    add(trades({50, 40}));  // Offset 0. The IDs aren't sorted, and must keep their order.
    add(trades({60}));      // 1
    save();
    add(trades({10}));      // 2
    arrival_us_ = kMidnight;
    add(trades({70, 80}));  // 3, on the next day, so this batch has two files.
    save();
    add(trades({90}));      // 4
    save();

    EXPECT_EQ(newest_trade_ids(folder_, 100, 100), (Ids{50, 40, 60, 10, 70, 80, 90}));
    EXPECT_EQ(newest_trade_ids(folder_, 4, 100), (Ids{50, 40, 60, 10, 70, 80}));
    EXPECT_EQ(newest_trade_ids(folder_, 3, 100), (Ids{50, 40, 60, 10}));  // Not 3 itself.
    EXPECT_EQ(newest_trade_ids(folder_, 0, 100), Ids{});
    // When there are too many, keep the newest, also in the middle of a message.
    EXPECT_EQ(newest_trade_ids(folder_, 4, 3), (Ids{10, 70, 80}));
    EXPECT_EQ(newest_trade_ids(folder_, 4, 1), (Ids{80}));
}

TEST_F(ParquetReaderTest, RejectedTradesArentRemembered) {
    ParsedMessage message = trades({1, 2, 1});
    message.trades[1].size = 0;  // Rejected. If it comes again with a size, we want it.
    add(message);
    save();
    EXPECT_EQ(newest_trade_ids(folder_, 100, 100), (Ids{1}));
}

// ---------- The order book ----------

TEST_F(ParquetReaderTest, KnowsWhetherTheBookCouldBeTrusted) {
    add(trades({1}));
    save();
    EXPECT_FALSE(saved_book_is_trusted(folder_));  // No snapshot yet.

    add(snapshot(10));
    save();
    EXPECT_TRUE(saved_book_is_trusted(folder_));

    add(update(11, 10));
    add(ParsedMessage{});  // A parse error says nothing about the book.
    save();
    EXPECT_TRUE(saved_book_is_trusted(folder_));

    add(update(20, 15));  // A gap.
    save();
    EXPECT_FALSE(saved_book_is_trusted(folder_));

    add(trades({2}));  // No events in this batch, so it must look in an older one.
    save();
    EXPECT_FALSE(saved_book_is_trusted(folder_));

    add(snapshot(30));
    save();
    EXPECT_TRUE(saved_book_is_trusted(folder_));

    cleaner_.messages_are_missing();
    collector_.messages_are_missing();
    add(trades({3}));
    save();
    EXPECT_FALSE(saved_book_is_trusted(folder_));

    cleaner_.messages_are_missing();
    collector_.messages_are_missing();
    add(snapshot(30));  // Missed messages and a snapshot, both at the same offset.
    save();
    EXPECT_TRUE(saved_book_is_trusted(folder_));

    add(update(31, 30, 364700));  // The bid is above the ask: a crossed book.
    save();
    EXPECT_FALSE(saved_book_is_trusted(folder_));
}

// ---------- Problems with the files ----------

TEST_F(ParquetReaderTest, IgnoresFilesWithoutAManifest) {
    add(trades({1}));
    save();
    add(trades({2}));
    save();
    fs::remove(folder_ / "_manifests/000000000001-000000000001.json");
    EXPECT_EQ(newest_trade_ids(folder_, 100, 100), (Ids{1}));
}

TEST_F(ParquetReaderTest, AMissingOrDamagedFileThrows) {
    add(trades({1}));
    save();
    const fs::path file =
        folder_ / "trades/date=2026-12-27/000000000000-000000000000.parquet";
    ASSERT_TRUE(fs::exists(file));
    std::ofstream(file, std::ios::binary) << "damaged";
    EXPECT_THROW(newest_trade_ids(folder_, 100, 100), std::runtime_error);
    fs::remove(file);
    EXPECT_THROW(newest_trade_ids(folder_, 100, 100), std::runtime_error);

    std::ofstream(folder_ / "_manifests/000000000000-000000000000.json") << "{\"files\": [";
    EXPECT_THROW(newest_trade_ids(folder_, 100, 100), std::runtime_error);
    EXPECT_THROW(saved_book_is_trusted(folder_), std::runtime_error);
}
