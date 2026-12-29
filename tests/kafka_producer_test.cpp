// What the producer does when Kafka is down. These tests don't need Kafka: they use a port
// where nothing is listening. The tests that do need Kafka are in kafka_test.cpp.

#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <thread>

#include <gtest/gtest.h>

#include "queue/kafka_producer.hpp"
#include "queue/kafka_topics.hpp"

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

namespace {

const std::string kNoKafkaHere = "127.0.0.1:1";
constexpr std::uint64_t kQueueSize = 100'000;  // The limit set in kafka_producer.cpp.

}  // namespace

TEST(KafkaDown, NothingSentMeansNothingToWaitFor) {
    KafkaProducer producer(kNoKafkaHere, "topic");
    EXPECT_TRUE(producer.flush(0ms));
    EXPECT_EQ(producer.counts().submitted, 0u);
}

TEST(KafkaDown, MessagesWaitAndDontCountAsDelivered) {
    KafkaProducer producer(kNoKafkaHere, "topic");
    for (int i = 0; i < 3; ++i) EXPECT_TRUE(producer.send(100, "{}", 0ms));

    const DeliveryCounts counts = producer.counts();
    EXPECT_EQ(counts.submitted, 3u);
    EXPECT_EQ(counts.delivered, 0u);
    EXPECT_EQ(counts.failed, 0u);
    EXPECT_EQ(counts.waiting(), 3u);
}

TEST(KafkaDown, FlushStopsAtItsTimeLimit) {
    KafkaProducer producer(kNoKafkaHere, "topic");
    producer.send(100, "{}", 0ms);

    const auto start = Clock::now();
    EXPECT_FALSE(producer.flush(200ms));
    const auto time = Clock::now() - start;
    EXPECT_GE(time, 200ms);
    EXPECT_LT(time, 5s);  // Generous, because the computer running the test can be busy.
    EXPECT_EQ(producer.counts().waiting(), 1u);
}

TEST(KafkaDown, FullQueueWaitsThenCountsAFailure) {
    KafkaProducer producer(kNoKafkaHere, "topic");
    for (std::uint64_t i = 0; i < kQueueSize; ++i) {
        ASSERT_TRUE(producer.send(100, "{}", 0ms)) << "message " << i;
    }

    // There's no room for one more. It must wait for the whole time, and then say so.
    const auto start = Clock::now();
    EXPECT_FALSE(producer.send(100, "{}", 100ms));
    EXPECT_GE(Clock::now() - start, 100ms);

    const DeliveryCounts counts = producer.counts();
    EXPECT_EQ(counts.submitted, kQueueSize + 1);
    EXPECT_EQ(counts.failed, 1u);
    EXPECT_EQ(counts.waiting(), kQueueSize);
}

TEST(KafkaDown, ReportsTheProblem) {
    KafkaProducer producer(kNoKafkaHere, "topic");
    const auto deadline = Clock::now() + 20s;
    while (producer.problem().empty() && Clock::now() < deadline) {
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_NE(producer.problem(), "");
}

TEST(KafkaDown, WarnsAboutMessagesLostWhenClosing) {
    testing::internal::CaptureStderr();
    {
        KafkaProducer producer(kNoKafkaHere, "topic");
        producer.send(100, "{}", 0ms);
        producer.send(200, "{}", 0ms);
    }
    const std::string printed = testing::internal::GetCapturedStderr();
    EXPECT_NE(printed.find("before Kafka confirmed 2 messages"), std::string::npos) << printed;
}

TEST(KafkaDown, RejectsALineBreakWithoutCountingIt) {
    KafkaProducer producer(kNoKafkaHere, "topic");
    EXPECT_THROW(producer.send(100, "{\n}", 0ms), std::runtime_error);
    EXPECT_EQ(producer.counts().submitted, 0u);
}

TEST(KafkaDown, TopicFunctionsNoticeIt) {
    EXPECT_FALSE(kafka_is_running(kNoKafkaHere, 200ms));
    EXPECT_THROW(create_topic(kNoKafkaHere, "topic", 200ms), std::runtime_error);
    EXPECT_THROW(delete_topic(kNoKafkaHere, "topic", 200ms), std::runtime_error);
}
