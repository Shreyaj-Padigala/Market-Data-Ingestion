// These tests need a running Kafka (docker compose up -d --wait). Without it, they're skipped.
// If the environment variable REQUIRE_KAFKA is set, they fail instead. CI uses that, so it can
// never skip them without anyone noticing.
//
// Every test uses its own temporary topic, so they can all run at the same time.

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <librdkafka/rdkafka.h>

#include "collect/recording.hpp"
#include "queue/kafka_consumer.hpp"
#include "queue/kafka_producer.hpp"
#include "queue/kafka_topics.hpp"

using namespace std::chrono_literals;

namespace {

const std::string kBrokers = "127.0.0.1:9092";

// A long limit for things that should work. It's only reached if something is broken.
constexpr auto kLongWait = 20s;

std::string test_json(std::int64_t number) { return "{\"n\":" + std::to_string(number) + "}"; }

// The line that message number `number` should have in Kafka.
std::string test_line(std::int64_t number) {
    return message_to_line(1000 + number, test_json(number));
}

// Sends messages number 0, 1, 2... and waits until Kafka has confirmed them all.
void send_messages(const std::string& topic, std::int64_t count) {
    KafkaProducer producer(kBrokers, topic);
    for (std::int64_t i = 0; i < count; ++i) {
        ASSERT_TRUE(producer.send(1000 + i, test_json(i), kLongWait));
    }
    ASSERT_TRUE(producer.flush(kLongWait)) << producer.problem();
    ASSERT_EQ(producer.counts().delivered, static_cast<std::uint64_t>(count));
    ASSERT_EQ(producer.counts().failed, 0u);
}

// Checks that the batch is exactly the messages from `first` up to, but not including, `end`.
void expect_messages(const std::vector<KafkaMessage>& batch, std::int64_t first,
                     std::int64_t end) {
    ASSERT_EQ(batch.size(), static_cast<std::size_t>(end - first));
    for (std::int64_t i = first; i < end; ++i) {
        const KafkaMessage& message = batch[static_cast<std::size_t>(i - first)];
        ASSERT_EQ(message.offset, i);
        ASSERT_EQ(message.line, test_line(i));
    }
}

}  // namespace

// The name appears in ctest's list of skipped tests, so it says what's missing.
class NeedsKafka : public testing::Test {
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
    }

    const std::string& topic() const { return topic_->name(); }

private:
    std::optional<TemporaryTopic> topic_;  // Empty if the test is skipped.
};

// ---------- Sending and reading ----------

TEST_F(NeedsKafka, MessagesComeBackCompleteUnchangedAndInOrder) {
    // More than one batch in each direction.
    send_messages(topic(), 5000);

    KafkaConsumer consumer(kBrokers, topic(), "group");
    expect_messages(consumer.read_batch(3000, kLongWait), 0, 3000);
    expect_messages(consumer.read_batch(2000, kLongWait), 3000, 5000);
    EXPECT_TRUE(consumer.read_batch(1, 500ms).empty());  // Nothing extra.
    EXPECT_EQ(consumer.missed(), 0u);
    EXPECT_EQ(consumer.problem(), "");
}

TEST_F(NeedsKafka, SpecialCharactersAndLongMessagesStayTheSame) {
    const std::string special = "{\"text\":\"\\n \\\"quotes\\\" \xE2\x82\xAC\"}";
    const std::string with_zero_byte("{\"a\0b\"}", 7);
    const std::string large = "{\"text\":\"" + std::string(500'000, 'x') + "\"}";

    KafkaProducer producer(kBrokers, topic());
    producer.send(1, special, kLongWait);
    producer.send(2, with_zero_byte, kLongWait);
    producer.send(3, large, kLongWait);
    ASSERT_TRUE(producer.flush(kLongWait));

    KafkaConsumer consumer(kBrokers, topic(), "group");
    const auto batch = consumer.read_batch(3, kLongWait);
    ASSERT_EQ(batch.size(), 3u);
    EXPECT_EQ(batch[0].line, message_to_line(1, special));
    EXPECT_EQ(batch[1].line, message_to_line(2, with_zero_byte));
    EXPECT_EQ(batch[2].line, message_to_line(3, large));
}

TEST_F(NeedsKafka, TooLargeMessageIsCountedAsFailed) {
    KafkaProducer producer(kBrokers, topic());
    // Kafka's limit is about 1 MB. The message must not disappear without a trace.
    EXPECT_FALSE(producer.send(1, "{" + std::string(2'000'000, 'x') + "}", kLongWait));
    EXPECT_EQ(producer.counts().submitted, 1u);
    EXPECT_EQ(producer.counts().failed, 1u);
    EXPECT_NE(producer.problem(), "");
}

TEST_F(NeedsKafka, EmptyTopicGivesAnEmptyBatchAfterTheTimeLimit) {
    KafkaConsumer consumer(kBrokers, topic(), "group");
    const auto start = std::chrono::steady_clock::now();
    EXPECT_TRUE(consumer.read_batch(10, 300ms).empty());
    EXPECT_GE(std::chrono::steady_clock::now() - start, 300ms);
}

// ---------- Committing ----------

TEST_F(NeedsKafka, ContinuesAfterTheCommittedMessage) {
    send_messages(topic(), 100);
    {
        KafkaConsumer consumer(kBrokers, topic(), "group");
        const auto half = consumer.read_batch(50, kLongWait);
        expect_messages(half, 0, 50);
        consumer.commit(half.back().offset);
    }
    KafkaConsumer consumer(kBrokers, topic(), "group");
    expect_messages(consumer.read_batch(50, kLongWait), 50, 100);
}

TEST_F(NeedsKafka, MessagesReadAfterTheCommitComeAgain) {
    send_messages(topic(), 100);
    {
        KafkaConsumer consumer(kBrokers, topic(), "group");
        expect_messages(consumer.read_batch(80, kLongWait), 0, 80);
        consumer.commit(29);  // We read 80, but only finished 30.
    }
    KafkaConsumer consumer(kBrokers, topic(), "group");
    expect_messages(consumer.read_batch(70, kLongWait), 30, 100);
}

TEST_F(NeedsKafka, WithoutACommitItStartsAgainAtTheBeginning) {
    send_messages(topic(), 10);
    {
        KafkaConsumer consumer(kBrokers, topic(), "group");
        expect_messages(consumer.read_batch(10, kLongWait), 0, 10);
    }
    KafkaConsumer consumer(kBrokers, topic(), "group");
    expect_messages(consumer.read_batch(10, kLongWait), 0, 10);
}

TEST_F(NeedsKafka, GroupsDontAffectEachOther) {
    send_messages(topic(), 10);
    KafkaConsumer first(kBrokers, topic(), "first");
    expect_messages(first.read_batch(10, kLongWait), 0, 10);
    first.commit(9);

    KafkaConsumer second(kBrokers, topic(), "second");
    expect_messages(second.read_batch(10, kLongWait), 0, 10);
}

TEST_F(NeedsKafka, CantCommitAMessageThatWasntRead) {
    send_messages(topic(), 10);
    KafkaConsumer consumer(kBrokers, topic(), "group");
    expect_messages(consumer.read_batch(5, kLongWait), 0, 5);
    EXPECT_THROW(consumer.commit(5), std::runtime_error);
    EXPECT_THROW(consumer.commit(-1), std::runtime_error);
    EXPECT_NO_THROW(consumer.commit(4));
}

// ---------- Topics ----------

TEST_F(NeedsKafka, CreatingATopicTwiceKeepsItsMessages) {
    send_messages(topic(), 10);
    EXPECT_NO_THROW(create_topic(kBrokers, topic(), kLongWait));
    KafkaConsumer consumer(kBrokers, topic(), "group");
    expect_messages(consumer.read_batch(10, kLongWait), 0, 10);
}

TEST_F(NeedsKafka, ProducerCreatesAMissingTopic) {
    const std::string name = topic();
    delete_topic(kBrokers, name, kLongWait);
    send_messages(name, 10);  // The fixture's TemporaryTopic deletes it again at the end.
    KafkaConsumer consumer(kBrokers, name, "group");
    expect_messages(consumer.read_batch(10, kLongWait), 0, 10);
}

TEST_F(NeedsKafka, RefusesATopicWithSeveralPartitions) {
    // Our own code can't make such a topic, so add a second partition with librdkafka.
    char error[512] = "";
    rd_kafka_conf_t* conf = rd_kafka_conf_new();
    rd_kafka_conf_set(conf, "bootstrap.servers", kBrokers.c_str(), error, sizeof(error));
    const std::unique_ptr<rd_kafka_t, decltype(&rd_kafka_destroy)> connection(
        rd_kafka_new(RD_KAFKA_PRODUCER, conf, error, sizeof(error)), rd_kafka_destroy);
    ASSERT_NE(connection, nullptr) << error;
    const std::unique_ptr<rd_kafka_queue_t, decltype(&rd_kafka_queue_destroy)> queue(
        rd_kafka_queue_new(connection.get()), rd_kafka_queue_destroy);
    rd_kafka_NewPartitions_t* partitions =
        rd_kafka_NewPartitions_new(topic().c_str(), 2, error, sizeof(error));
    ASSERT_NE(partitions, nullptr) << error;
    rd_kafka_CreatePartitions(connection.get(), &partitions, 1, nullptr, queue.get());
    rd_kafka_event_destroy(rd_kafka_queue_poll(queue.get(), 20'000));
    rd_kafka_NewPartitions_destroy(partitions);

    // The new partition can take a moment to appear, so try for a while.
    bool refused = false;
    for (int attempt = 0; attempt < 50 && !refused; ++attempt) {
        try {
            create_topic(kBrokers, topic(), kLongWait);
            std::this_thread::sleep_for(100ms);
        } catch (const std::runtime_error& e) {
            refused = std::string(e.what()).find("has 2 partitions") != std::string::npos;
            ASSERT_TRUE(refused) << e.what();
        }
    }
    EXPECT_TRUE(refused);
}

TEST_F(NeedsKafka, TemporaryTopicIsDeletedAfterAnException) {
    std::string name;
    try {
        const TemporaryTopic temporary(kBrokers, "test");
        name = temporary.name();
        throw std::runtime_error("on purpose");
    } catch (const std::runtime_error&) {
    }
    EXPECT_THROW(delete_topic(kBrokers, name, kLongWait), std::runtime_error);  // Already gone.
}

TEST_F(NeedsKafka, ReadingAMissingTopicThrows) {
    EXPECT_THROW(KafkaConsumer(kBrokers, "tmp-does-not-exist", "group"), std::runtime_error);
}
