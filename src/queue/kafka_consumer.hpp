#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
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

    // Tells Kafka that after a restart, the group must continue AT `offset`, so that message is
    // read again. (commit() continues one after it.) `offset` can be 0.
    // Waits at most `max_wait`. Returns false if Kafka didn't confirm it. Then the old committed
    // offset probably still counts, and you can try again. See problem() for the reason.
    // Throws std::runtime_error if that message hasn't been read yet.
    bool commit_restart_at(std::int64_t offset, std::chrono::milliseconds max_wait);

    // The offset we expect to read next. Before the first read_batch(), it's where we start.
    std::int64_t next_offset() const { return next_offset_; }

    // Ignores the committed offset, and starts at the oldest message in Kafka instead.
    // Call it before the first read_batch(). It doesn't change what's committed.
    // Throws std::runtime_error if that didn't work.
    void start_at_oldest();

    // Asks Kafka where the topic ends: one after its newest message.
    // Returns std::nullopt if Kafka doesn't answer within `max_wait`.
    std::optional<std::int64_t> end_offset(std::chrono::milliseconds max_wait);

    // How many messages in Kafka we haven't read yet, as far as we know. It doesn't ask Kafka,
    // so it's quick, but it can be too low while Kafka is down.
    std::int64_t waiting() const;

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

    // Starts reading at next_offset_.
    void start_reading();

    std::string topic_;
    std::unique_ptr<RdKafka::KafkaConsumer> consumer_;
    std::int64_t next_offset_ = 0;  // The offset we expect to read next.
    std::int64_t oldest_ = 0;       // The oldest message in Kafka when we connected.
    std::int64_t end_ = 0;          // Where the topic ended when we last asked.
    std::uint64_t missed_ = 0;
    std::string problem_;
};
