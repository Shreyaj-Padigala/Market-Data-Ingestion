// The processor, and above all: does it continue correctly after a restart? These tests need a
// running Kafka, like the ones in kafka_test.cpp, and are skipped without it.
//
// Most of them compare the tables with "expected" ones. Those are made without Kafka, without
// restarts and without the processor: the same messages, straight through a cleaner.

#include "process/processor.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <format>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <gtest/gtest.h>
#include <librdkafka/rdkafka.h>
#include <parquet/arrow/reader.h>

#include "queue/kafka_producer.hpp"
#include "queue/kafka_topics.hpp"

using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

const std::string kBrokers = "127.0.0.1:9092";
constexpr auto kLongWait = 20s;
constexpr std::int64_t kStartUs = 1'798'372'800'000'000;  // 2026-12-27 12:00:00 UTC.

// ---------- Making messages, as BloFin sends them ----------

const std::string kSubscribed =
    R"({"event":"subscribe","arg":{"channel":"books","instId":"XAU-USDT"}})";
// Its line in Kafka doesn't end with }, so it's damaged.
const std::string kDamaged = R"({"arg":{"chan)";

std::string book(std::string_view action, int prev_seq_id, int seq_id, std::string_view bid,
                 std::string_view ask) {
    return std::format(
        R"({{"arg":{{"channel":"books","instId":"XAU-USDT"}},"action":"{}","data":{{)"
        R"("asks":[["{}","7"]],"bids":[["{}","{}"]],"ts":"1798372799900",)"
        R"("prevSeqId":"{}","seqId":"{}"}}}})",
        action, ask, bid, seq_id, prev_seq_id, seq_id);
}
std::string snapshot(int seq_id) { return book("snapshot", 0, seq_id, "3646.5", "3646.9"); }
std::string update(int prev_seq_id, int seq_id) {
    return book("update", prev_seq_id, seq_id, "3646.6", "3646.8");
}
std::string trade(int id) {
    return std::format(
        R"({{"arg":{{"channel":"trades","instId":"XAU-USDT"}},"data":[{{"instId":"XAU-USDT",)"
        R"("tradeId":"{}","price":"3646.7","size":"2","side":"buy","ts":"1798372799900"}}]}})",
        id);
}

// A bit of everything: two snapshots, repeated trades, a damaged line, and a gap.
const std::vector<std::string> kStream = {
    kSubscribed,     //  0
    trade(1),        //  1  No book yet, so it's unchecked.
    snapshot(10),    //  2
    trade(2),        //  3
    update(10, 11),  //  4
    kDamaged,        //  5
    update(11, 12),  //  6
    snapshot(20),    //  7
    trade(3),        //  8
    trade(1),        //  9  A repeat from before both snapshots.
    update(20, 21),  // 10
    update(25, 26),  // 11  A gap.
    trade(4),        // 12
    update(26, 27),  // 13  Rejected, because of the gap.
    snapshot(30),    // 14
    trade(3),        // 15  A repeat from before the last snapshot.
    update(30, 31),  // 16
};

std::int64_t size_of(const std::vector<std::string>& messages) {
    return static_cast<std::int64_t>(messages.size());
}

// ---------- Tables ----------

using Tables = std::array<std::shared_ptr<arrow::Table>, kTables>;

// The rows that these messages should give.
Tables expected_tables(const std::vector<std::string>& messages) {
    Parser parser;
    Cleaner cleaner;
    RowCollector collector("XAU-USDT");
    std::int64_t arrival_us = kStartUs;
    for (std::int64_t i = 0; i < size_of(messages); ++i) {
        const std::string& json = messages[static_cast<std::size_t>(i)];
        if (json != kDamaged) arrival_us = kStartUs + i;
        const ParsedMessage message = json == kDamaged ? ParsedMessage{} : parser.parse(json);
        collector.add(i, message, cleaner.process(arrival_us, message), cleaner);
    }
    const RowBatch batch = collector.finish();
    if (batch.parts.size() != 1) throw std::runtime_error("Expected exactly one part");
    return batch.parts[0].tables;
}

// Every saved row of every table, in order.
Tables saved_tables(const fs::path& output) {
    Tables tables;
    for (std::size_t i = 0; i < kTables; ++i) {
        std::vector<fs::path> files;
        const fs::path folder = output / name(static_cast<TableId>(i));
        for (const auto& entry : fs::recursive_directory_iterator(folder)) {
            if (entry.is_regular_file()) files.push_back(entry.path());
        }
        std::sort(files.begin(), files.end());
        std::vector<std::shared_ptr<arrow::Table>> parts;
        for (const fs::path& path : files) {
            const auto file = arrow::io::ReadableFile::Open(path.string()).ValueOrDie();
            const auto reader =
                parquet::arrow::OpenFile(file, arrow::default_memory_pool()).ValueOrDie();
            parts.push_back(reader->ReadTable().ValueOrDie());
        }
        tables[i] = arrow::ConcatenateTables(parts).ValueOrDie();
    }
    return tables;
}

void expect_same(const Tables& actual, const Tables& expected) {
    for (std::size_t i = 0; i < kTables; ++i) {
        EXPECT_TRUE(actual[i]->Equals(*expected[i]))
            << name(static_cast<TableId>(i)) << " is\n"
            << actual[i]->ToString() << "\nbut should be\n"
            << expected[i]->ToString();
    }
}

std::vector<std::string> event_types(const fs::path& output) {
    std::vector<std::string> types;
    const auto table = saved_tables(output)[static_cast<std::size_t>(TableId::events)];
    for (const auto& chunk : table->GetColumnByName("type")->chunks()) {
        const auto& texts = dynamic_cast<const arrow::StringArray&>(*chunk);
        for (std::int64_t i = 0; i < texts.length(); ++i) types.push_back(texts.GetString(i));
    }
    return types;
}
using Texts = std::vector<std::string>;

std::map<std::string, std::string> all_files(const fs::path& folder) {
    std::map<std::string, std::string> files;
    for (const auto& entry : fs::recursive_directory_iterator(folder)) {
        if (!entry.is_regular_file()) continue;
        std::ifstream file(entry.path(), std::ios::binary);
        files[entry.path().string()] = {std::istreambuf_iterator<char>(file), {}};
    }
    return files;
}

// Makes Kafka delete every message before `offset`, as if they got too old.
void delete_before(const std::string& topic, std::int64_t offset) {
    char error[512] = "";
    rd_kafka_conf_t* conf = rd_kafka_conf_new();
    rd_kafka_conf_set(conf, "bootstrap.servers", kBrokers.c_str(), error, sizeof(error));
    const std::unique_ptr<rd_kafka_t, decltype(&rd_kafka_destroy)> connection(
        rd_kafka_new(RD_KAFKA_PRODUCER, conf, error, sizeof(error)), rd_kafka_destroy);
    ASSERT_NE(connection, nullptr) << error;
    const std::unique_ptr<rd_kafka_queue_t, decltype(&rd_kafka_queue_destroy)> queue(
        rd_kafka_queue_new(connection.get()), rd_kafka_queue_destroy);
    rd_kafka_topic_partition_list_t* before = rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_list_add(before, topic.c_str(), 0)->offset = offset;
    rd_kafka_DeleteRecords_t* request = rd_kafka_DeleteRecords_new(before);
    rd_kafka_topic_partition_list_destroy(before);
    rd_kafka_DeleteRecords(connection.get(), &request, 1, nullptr, queue.get());
    rd_kafka_DeleteRecords_destroy(request);
    const std::unique_ptr<rd_kafka_event_t, decltype(&rd_kafka_event_destroy)> answer(
        rd_kafka_queue_poll(queue.get(), 20'000), rd_kafka_event_destroy);
    ASSERT_NE(answer, nullptr);
    ASSERT_EQ(rd_kafka_event_error(answer.get()), RD_KAFKA_RESP_ERR_NO_ERROR)
        << rd_kafka_event_error_string(answer.get());
}

struct Stop : std::runtime_error {
    Stop() : std::runtime_error("Stopped by the test") {}
};

}  // namespace

// ---------- The tests' tools ----------

class ProcessorNeedsKafka : public testing::Test {
protected:
    void SetUp() override {
        if (!kafka_is_running(kBrokers, 5s)) {
            if (std::getenv("REQUIRE_KAFKA") != nullptr) {
                FAIL() << "Kafka isn't running at " << kBrokers << ", but REQUIRE_KAFKA is set";
            }
            GTEST_SKIP() << "Kafka isn't running at " << kBrokers
                         << ". Start it with: docker compose up -d --wait";
        }
        topic_.emplace(kBrokers, "test");
        folder_ = fs::temp_directory_path() / ("mdi_" + topic_->name());
        ASSERT_TRUE(fs::create_directory(folder_));
    }

    void TearDown() override {
        std::error_code ignored;
        if (!folder_.empty()) fs::remove_all(folder_, ignored);
    }

    void send(const std::vector<std::string>& messages) {
        KafkaProducer producer(kBrokers, topic_->name());
        for (const std::string& json : messages) {
            ASSERT_TRUE(producer.send(kStartUs + sent_++, json, kLongWait));
        }
        ASSERT_TRUE(producer.flush(kLongWait)) << producer.problem();
        ASSERT_EQ(producer.counts().delivered, messages.size());
    }

    // `run` gives each run in one test its own group and its own folder.
    ProcessorSettings settings(const std::string& run) const {
        ProcessorSettings settings;
        settings.brokers = kBrokers;
        settings.topic = topic_->name();
        settings.group = run;
        settings.output = folder_ / run;
        settings.parser_threads = 2;
        settings.read_messages = kStream.size();  // So a full read never has to wait for more.
        return settings;
    }

    // Reads exactly `count` messages, and doesn't save them unless the batch is full.
    static void read(Processor& processor, std::int64_t count) {
        for (std::int64_t i = 0; i < count; ++i) ASSERT_EQ(processor.step(kLongWait), 1u);
    }

    // Starts a processor, reads to the end of the topic, saves and commits.
    static ProcessorStatus run_to_end(const ProcessorSettings& settings) {
        Processor processor(settings);
        while (processor.status().waiting > 0) processor.step(20ms);
        processor.finish(kLongWait);
        return processor.status();
    }

    // Where this run's group would continue.
    std::int64_t committed(const std::string& run) const {
        return KafkaConsumer(kBrokers, topic_->name(), run).next_offset();
    }

    std::optional<TemporaryTopic> topic_;
    fs::path folder_;
    std::int64_t sent_ = 0;
};

// ---------- Without a restart ----------

TEST_F(ProcessorNeedsKafka, SavesTheRightRowsAndCounts) {
    send(kStream);
    ProcessorSettings settings = this->settings("a");
    settings.save_messages = 5;
    const ProcessorStatus status = run_to_end(settings);

    expect_same(saved_tables(settings.output), expected_tables(kStream));
    EXPECT_EQ(status.messages, 17u);
    EXPECT_EQ(status.price_updates, 24u);  // 9 book messages with 2 levels each, and 6 trades.
    EXPECT_EQ(status.damaged, 1u);
    EXPECT_EQ(status.replayed, 0u);
    EXPECT_EQ(status.batches, 4u);  // 5 + 5 + 5 + 2.
    EXPECT_EQ(status.last_saved, 16);
    EXPECT_EQ(status.restart_point, 14);
    EXPECT_EQ(status.waiting, 0);
    EXPECT_EQ(status.problem, "");
    EXPECT_EQ(committed("a"), 14);
}

TEST_F(ProcessorNeedsKafka, SavesWhenAMessageHasWaitedLongEnough) {
    send(kStream);
    ProcessorSettings settings = this->settings("a");
    settings.read_messages = 1;
    settings.save_interval = 300ms;
    Processor processor(settings);
    read(processor, 1);
    EXPECT_EQ(processor.status().batches, 0u);
    std::this_thread::sleep_for(300ms);
    read(processor, 1);
    EXPECT_EQ(processor.status().batches, 1u);
    EXPECT_EQ(processor.status().last_saved, 1);
}

TEST_F(ProcessorNeedsKafka, DamagedLinesAtTheStartUseTheNextGoodTime) {
    send({kDamaged, kDamaged, snapshot(10)});
    run_to_end(settings("a"));
    const Tables tables = saved_tables(folder_ / "a");
    const auto& events = tables[static_cast<std::size_t>(TableId::events)];
    const auto times = events->GetColumnByName("arrival_time");
    ASSERT_EQ(times->length(), 3);
    for (std::int64_t i = 0; i < 3; ++i) {
        const auto time = times->GetScalar(i).ValueOrDie();
        EXPECT_EQ(dynamic_cast<const arrow::TimestampScalar&>(*time).value, kStartUs + 2);
    }
    EXPECT_EQ(event_types(folder_ / "a"), (Texts{"parse_error", "parse_error", "snapshot"}));
}

// ---------- Restarting ----------

// Stops after every possible number of messages: before, at and after each snapshot, inside
// the gap, and around the repeated trades and the damaged line.
TEST_F(ProcessorNeedsKafka, ContinuesCorrectlyAfterAStopAtAnyMessage) {
    send(kStream);
    const Tables expected = expected_tables(kStream);
    for (std::int64_t count = 1; count < size_of(kStream); ++count) {
        SCOPED_TRACE("Stopped after " + std::to_string(count) + " messages");
        ProcessorSettings settings = this->settings("stop" + std::to_string(count));
        settings.read_messages = 1;

        const std::int64_t last = count - 1;
        std::optional<std::int64_t> restart;  // The newest snapshot up to `last`.
        for (const std::int64_t snapshot : {2, 7, 14}) {
            if (snapshot <= last) restart = snapshot;
        }
        {
            Processor processor(settings);
            read(processor, count);
            processor.finish(kLongWait);
            EXPECT_EQ(processor.status().last_saved, last);
            EXPECT_EQ(processor.status().restart_point, restart);
        }
        EXPECT_EQ(committed(settings.group), restart.value_or(0));

        settings.read_messages = kStream.size();
        const ProcessorStatus status = run_to_end(settings);
        EXPECT_EQ(status.replayed, static_cast<std::uint64_t>(last - restart.value_or(0) + 1));
        EXPECT_EQ(status.messages, static_cast<std::uint64_t>(size_of(kStream) - count));
        expect_same(saved_tables(settings.output), expected);
    }
}

TEST_F(ProcessorNeedsKafka, RestartsAtASnapshotAtOffsetZero) {
    const std::vector<std::string> messages = {snapshot(10), update(10, 11), trade(1),
                                               update(11, 12)};
    send(messages);
    ProcessorSettings settings = this->settings("a");
    settings.read_messages = 1;
    {
        Processor processor(settings);
        read(processor, 2);
        processor.finish(kLongWait);
        EXPECT_EQ(processor.status().restart_point, 0);
    }
    const ProcessorStatus status = run_to_end(settings);
    EXPECT_EQ(status.replayed, 2u);
    expect_same(saved_tables(settings.output), expected_tables(messages));
}

TEST_F(ProcessorNeedsKafka, StartingAgainAtTheEndChangesNothing) {
    send(kStream);
    run_to_end(settings("a"));
    const auto before = all_files(folder_ / "a");
    const ProcessorStatus status = run_to_end(settings("a"));
    EXPECT_EQ(status.messages, 0u);
    EXPECT_EQ(all_files(folder_ / "a"), before);
}

// ---------- Crashes ----------

TEST_F(ProcessorNeedsKafka, ACrashBeforeSavingLosesNothing) {
    send(kStream);
    ProcessorSettings settings = this->settings("a");
    settings.read_messages = 1;
    {
        Processor processor(settings);
        read(processor, 12);
        EXPECT_EQ(processor.status().last_saved, std::nullopt);
    }  // Destroyed without finish(), like a crash.
    run_to_end(settings);
    expect_same(saved_tables(settings.output), expected_tables(kStream));
}

TEST_F(ProcessorNeedsKafka, ACrashBetweenSavingAndCommittingRepeatsNothing) {
    send(kStream);
    ProcessorSettings settings = this->settings("a");
    settings.save_messages = 4;
    int commits = 0;
    settings.before_step = [&](std::string_view step) {
        if (step.starts_with("commit") && ++commits == 2) throw Stop();
    };
    {
        Processor processor(settings);
        EXPECT_THROW(processor.step(kLongWait), Stop);
        EXPECT_EQ(processor.status().last_saved, 7);     // The second batch is saved...
        EXPECT_EQ(processor.status().restart_point, 2);  // ...but only the first is committed.
    }
    EXPECT_EQ(committed("a"), 2);
    settings.before_step = {};
    EXPECT_EQ(run_to_end(settings).replayed, 6u);  // 2 to 7.
    expect_same(saved_tables(settings.output), expected_tables(kStream));
}

// Stops just before every single change on the disk and every commit. That takes a while, so
// it's four tests that can run at the same time. Each takes every fourth step.
constexpr int kShares = 4;
class ProcessorCrashNeedsKafka : public ProcessorNeedsKafka,
                                 public testing::WithParamInterface<int> {};
INSTANTIATE_TEST_SUITE_P(Share, ProcessorCrashNeedsKafka, testing::Range(0, kShares));

TEST_P(ProcessorCrashNeedsKafka, ACrashAtAnyStepLosesAndRepeatsNothing) {
    send(kStream);
    const Tables expected = expected_tables(kStream);
    int step_number = GetParam();
    for (bool crashed = true; crashed; step_number += kShares) {
        SCOPED_TRACE("Crashed before step " + std::to_string(step_number));
        ProcessorSettings settings = this->settings("crash" + std::to_string(step_number));
        settings.save_messages = 9;  // Two batches: a full one, and the rest.
        std::string stopped_at;
        settings.before_step = [&, left = step_number](std::string_view step) mutable {
            if (left-- == 0) {
                stopped_at = step;
                throw Stop();
            }
        };
        crashed = false;
        try {
            run_to_end(settings);
        } catch (const Stop&) {
            crashed = true;
        }
        SCOPED_TRACE(stopped_at);

        settings.before_step = {};
        run_to_end(settings);
        expect_same(saved_tables(settings.output), expected);
        if (testing::Test::HasFailure()) return;  // One example is enough.
        fs::remove_all(settings.output);
    }
    EXPECT_GT(step_number, 60);  // Two batches, each with 4 tables, 2 lists and a commit.
}

TEST_F(ProcessorNeedsKafka, AFailedSaveStopsAndCommitsNothing) {
    send(kStream);
    ProcessorSettings settings = this->settings("a");
    settings.save_messages = 5;
    int tables = 0;
    settings.before_step = [&](std::string_view step) {
        // The first batch has 4 tables, so this is in the middle of the second.
        if (step.starts_with("write") && step.find(".parquet") != std::string_view::npos &&
            ++tables == 6) {
            throw std::runtime_error("Disk full");
        }
    };
    {
        Processor processor(settings);
        EXPECT_THROW(processor.step(kLongWait), std::runtime_error);
        EXPECT_EQ(processor.status().last_saved, 4);
        // It can't go on by mistake, or say that everything is saved.
        EXPECT_THROW(processor.step(100ms), std::runtime_error);
        EXPECT_THROW(processor.finish(100ms), std::runtime_error);
    }
    EXPECT_EQ(committed("a"), 2);  // The snapshot in the first batch, and not 7.

    settings.before_step = {};
    run_to_end(settings);
    expect_same(saved_tables(settings.output), expected_tables(kStream));
}

// ---------- Protection against mixing data ----------

TEST_F(ProcessorNeedsKafka, RefusesAFolderFromAnotherClusterTopicOrGroup) {
    send(kStream);
    const ProcessorSettings original = settings("a");
    run_to_end(original);

    ProcessorSettings other_group = original;
    other_group.group = "b";
    EXPECT_THROW(Processor{other_group}, std::runtime_error);

    const TemporaryTopic topic(kBrokers, "test");
    ProcessorSettings other_topic = original;
    other_topic.topic = topic.name();
    EXPECT_THROW(Processor{other_topic}, std::runtime_error);

    // We only have one cluster, so change the saved ID instead. Do the same with the topic's ID,
    // which is what happens when a topic is deleted and created again.
    const fs::path source = original.output / "_manifests/source";
    std::ifstream file(source);
    const std::string text{std::istreambuf_iterator<char>(file), {}};
    for (const std::string line : {"cluster: ", "topic ID: "}) {
        SCOPED_TRACE(line);
        std::string changed = text;
        changed.replace(changed.find(line) + line.size(), 3, "XXX");
        std::ofstream(source) << changed;
        const auto before = all_files(original.output);
        EXPECT_THROW(Processor{original}, std::runtime_error);
        EXPECT_EQ(all_files(original.output), before);
    }
    std::ofstream(source) << text;
    EXPECT_NO_THROW(Processor{original});
}

TEST_F(ProcessorNeedsKafka, RefusesATopicThatEndsTooEarly) {
    send(kStream);
    run_to_end(settings("a"));
    // Pretend that we also saved offsets 17 to 99, which Kafka never had.
    const fs::path manifests = folder_ / "a/_manifests";
    fs::copy(manifests / "000000000000-000000000016.json",
             manifests / "000000000017-000000000099.json");
    try {
        Processor processor(settings("a"));
        ADD_FAILURE() << "It accepted the topic";
    } catch (const std::runtime_error& e) {
        EXPECT_NE(std::string(e.what()).find("already ends before"), std::string::npos)
            << e.what();
    }
}

TEST_F(ProcessorNeedsKafka, ANewFolderWithAnOldGroupStartsAtTheBeginning) {
    send(kStream);
    ProcessorSettings settings = this->settings("a");
    run_to_end(settings);
    ASSERT_EQ(committed("a"), 14);
    settings.output = folder_ / "new";
    run_to_end(settings);
    expect_same(saved_tables(settings.output), expected_tables(kStream));
}

// ---------- Messages that Kafka deleted ----------

TEST_F(ProcessorNeedsKafka, ReportsMessagesThatWereDeletedBeforeWeSavedThem) {
    send(kStream);
    ProcessorSettings settings = this->settings("a");
    settings.read_messages = 1;
    {
        Processor processor(settings);
        read(processor, 5);  // 0 to 4. The snapshot is at 2.
        processor.finish(kLongWait);
    }
    delete_before(topic_->name(), 10);  // So 5 to 9 are gone, with the snapshot at 7.

    settings.read_messages = kStream.size();
    Processor processor(settings);
    while (!processor.at_end()) processor.step(50ms);
    processor.finish(kLongWait);
    EXPECT_EQ(processor.status().missed, 5u);
    EXPECT_EQ(processor.status().replayed, 0u);
    const auto warnings = processor.take_warnings();
    ASSERT_EQ(warnings.size(), 1u);
    EXPECT_NE(warnings[0].find("deleted 5 messages"), std::string::npos) << warnings[0];

    // The updates at 10, 11 and 13 have no rows. The snapshot at 14 makes everything fine, and
    // the trade at 15 isn't a repeat for us, because the first one was deleted.
    EXPECT_EQ(event_types(settings.output), (Texts{"snapshot", "missed_messages", "snapshot"}));
    // The file names must show the hole too.
    EXPECT_TRUE(
        fs::exists(settings.output / "_manifests/000000000010-000000000016.json"));
}

TEST_F(ProcessorNeedsKafka, ReportsABookThatCantBeRebuilt) {
    // Everything is saved up to 4, but the snapshot at 0 will be gone.
    send({snapshot(10), update(10, 11), trade(1), update(11, 12), trade(2)});
    ProcessorSettings settings = this->settings("a");
    run_to_end(settings);
    delete_before(topic_->name(), 3);
    send({update(12, 13), trade(1)});

    std::vector<std::string> warnings;
    {
        Processor processor(settings);
        while (!processor.at_end()) processor.step(50ms);
        processor.finish(kLongWait);
        EXPECT_EQ(processor.status().missed, 0u);  // We already had them.
        EXPECT_EQ(processor.status().replayed, 2u);
        warnings = processor.take_warnings();
    }
    ASSERT_EQ(warnings.size(), 1u);
    EXPECT_NE(warnings[0].find("rebuild"), std::string::npos) << warnings[0];
    // Trade 1 is still recognized, although Kafka deleted the first one.
    EXPECT_EQ(event_types(settings.output),
              (Texts{"snapshot", "missed_messages", "rejected_trade"}));

    // Now the saved rows already say that the book is bad, so another restart adds no event.
    send({update(13, 14), snapshot(20)});
    run_to_end(settings);
    EXPECT_EQ(event_types(settings.output),
              (Texts{"snapshot", "missed_messages", "rejected_trade", "snapshot"}));
}

TEST_F(ProcessorNeedsKafka, ReportsAHoleAtTheVeryBeginning) {
    send(kStream);
    delete_before(topic_->name(), 14);
    const ProcessorStatus status = run_to_end(settings("a"));
    EXPECT_EQ(status.missed, 14u);
    EXPECT_EQ(event_types(folder_ / "a"), (Texts{"missed_messages", "snapshot"}));
}
