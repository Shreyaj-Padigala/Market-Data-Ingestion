#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <librdkafka/rdkafkacpp.h>

// One message read from Kafka.
struct KafkaMessage {
    std::int64_t offset = 0;  // Its position in the topic: 0, 1, 2...
    std::string line;         // The same text as a line in a recording. See line_to_message().
};

// Reads messages from a Kafka topic with one partition, in order.
//
// Reading doesn't remove messages from Kafka. Instead, Kafka remembers one number for each
// group: the offset where that group continues after a restart. Saving that number is called
// committing, and here it only happens when you call commit().
//
// So commit only after the messages are safely stored. If the program stops before that, it
// reads the same messages again next time: some can come twice, but none are lost.
//
// Use each consumer from only one thread, and run only one consumer per group at a time.
class KafkaConsumer : private RdKafka::EventCb {
public:
    // `brokers` is Kafka's address, like "127.0.0.1:9092". `group` is the name that Kafka
    // remembers the offset for. Continues at the group's committed offset. A new group starts
    // at the oldest message.
    // Throws std::runtime_error if Kafka can't be reached or the topic doesn't exist.
    KafkaConsumer(const std::string& brokers, const std::string& topic, const std::string& group);

    // Closes the connection. Doesn't commit anything.
    ~KafkaConsumer() override;

    // One consumer owns one connection and one position, so it can't be copied.
    KafkaConsumer(const KafkaConsumer&) = delete;
    KafkaConsumer& operator=(const KafkaConsumer&) = delete;

    // Returns the next messages: at most `max_messages`, after waiting at most `max_wait`.
    // Returns fewer, or none, if not enough arrived in time. If Kafka goes down, it returns
    // none until Kafka is back. Call problem() to tell that apart from a quiet market.
    // Throws std::runtime_error if reading can't continue, for example if the topic was deleted.
    std::vector<KafkaMessage> read_batch(std::size_t max_messages,
                                         std::chrono::milliseconds max_wait);

    // Tells Kafka that everything up to and including `last_offset` is done, and waits until
    // Kafka has saved that. After a restart, the group continues at the next message.
    // It has no time limit of its own, so if Kafka is down it can wait until Kafka is back.
    // Throws std::runtime_error if it didn't work. Then the old committed offset still counts.
    void commit(std::int64_t last_offset);

    // How many messages Kafka deleted before we could read them, because they got too old or
    // took too much space. Should always be 0. If it isn't, get them from the recordings.
    std::uint64_t missed() const { return missed_; }

    // What's wrong right now, or empty if everything is fine.
    // It becomes empty again when a new message arrives.
    const std::string& problem() const { return problem_; }

private:
    // librdkafka calls this from inside read_batch() when there's a problem, like a lost
    // connection. It's the same thread, so problem_ doesn't need a mutex here.
    void event_cb(RdKafka::Event& event) override;

    std::string topic_;
    std::unique_ptr<RdKafka::KafkaConsumer> consumer_;
    std::int64_t next_offset_ = 0;  // The offset we expect to read next.
    std::uint64_t missed_ = 0;
    std::string problem_;
};
