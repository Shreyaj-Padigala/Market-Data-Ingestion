#pragma once

#include <chrono>
#include <string>

// Creating and deleting Kafka topics. In all of these, `brokers` is Kafka's address, like
// "127.0.0.1:9092", and `max_wait` is the longest time to wait for Kafka's answer.

// Returns true if Kafka answers within `max_wait`.
bool kafka_is_running(const std::string& brokers, std::chrono::milliseconds max_wait);

// Makes sure the topic exists and has exactly one partition, because Kafka only keeps messages
// in order inside one partition. Changes nothing if the topic is already there.
// Throws std::runtime_error if Kafka can't be reached, or if the topic already exists with
// more than one partition.
void create_topic(const std::string& brokers, const std::string& topic,
                  std::chrono::milliseconds max_wait);

// Deletes the topic and every message in it. This can't be undone!
// Throws std::runtime_error if Kafka can't be reached, or if the topic doesn't exist.
void delete_topic(const std::string& brokers, const std::string& topic,
                  std::chrono::milliseconds max_wait);

// Two IDs that Kafka makes up itself, so they're different even if the names are the same.
struct KafkaIds {
    std::string cluster;  // One Kafka installation. It's new if Kafka's data was wiped.
    std::string topic;    // One topic. It's new if the topic was deleted and created again.
};

// Asks Kafka for these IDs.
// Throws std::runtime_error if Kafka can't be reached, or if the topic doesn't exist.
KafkaIds kafka_ids(const std::string& brokers, const std::string& topic,
                   std::chrono::milliseconds max_wait);

// A new topic with a unique name, for tests and kafka_check. It's deleted automatically when
// this object is destroyed, so it's cleaned up even if something fails halfway.
class TemporaryTopic {
public:
    // Creates a topic named "tmp-<purpose>-<unique number>".
    // Throws std::runtime_error if that fails.
    TemporaryTopic(std::string brokers, const std::string& purpose);

    // Prints a warning with the topic's name if it can't be deleted.
    ~TemporaryTopic();

    // Each object deletes its own topic, so a copy would delete the same one twice.
    TemporaryTopic(const TemporaryTopic&) = delete;
    TemporaryTopic& operator=(const TemporaryTopic&) = delete;

    const std::string& name() const { return name_; }

private:
    std::string brokers_;
    std::string name_;
};
