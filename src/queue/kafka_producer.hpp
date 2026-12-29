#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>

#include <librdkafka/rdkafkacpp.h>

// The topic that holds every raw BloFin message, in the order it arrived.
inline constexpr std::string_view kRawTopic = "xauusdt.raw";

// What happened to the messages we were asked to send.
struct DeliveryCounts {
    std::uint64_t submitted = 0;  // Every message given to send().
    std::uint64_t delivered = 0;  // Kafka confirmed that it saved these.
    std::uint64_t failed = 0;     // We gave up on these.

    // Neither confirmed nor failed yet.
    std::uint64_t waiting() const { return submitted - delivered - failed; }
};

// Sends raw messages to one Kafka topic, in order.
//
// send() only puts a message in a queue in our own memory. librdkafka (the Kafka library) sends
// the queue to Kafka in batches, in the background, and tells us later what happened to each
// message. So a message only counts as delivered once Kafka has confirmed it.
class KafkaProducer : private RdKafka::DeliveryReportCb, private RdKafka::EventCb {
public:
    // `brokers` is Kafka's address, like "127.0.0.1:9092".
    // Kafka doesn't have to be running yet: messages wait in the queue until it is.
    // The topic is created with one partition if it doesn't exist.
    // Throws std::runtime_error if a setting is wrong.
    KafkaProducer(const std::string& brokers, const std::string& topic);

    // Doesn't wait for messages that are still in the queue, so call flush() first.
    // If any are lost this way, it prints a warning.
    ~KafkaProducer() override;

    // One producer owns one connection and one queue, so it can't be copied.
    KafkaProducer(const KafkaProducer&) = delete;
    KafkaProducer& operator=(const KafkaProducer&) = delete;

    // Queues one message, with the same text as a line in a recording.
    // If the queue is full, it keeps trying for up to `max_wait`. If there's still no room, it
    // counts the message as failed and returns false, so the caller always knows.
    // Throws std::runtime_error if the JSON contains a line break.
    bool send(std::int64_t arrival_us, std::string_view json, std::chrono::milliseconds max_wait);

    // Waits until Kafka has answered for every message, but never longer than `max_wait`.
    // Returns true if nothing is waiting anymore. Check counts() for failures.
    bool flush(std::chrono::milliseconds max_wait);

    // Can be called at any time, from any thread.
    DeliveryCounts counts() const;

    // What's wrong right now, like "all brokers are down". Empty if everything is fine.
    // It becomes empty again when Kafka confirms a new message.
    std::string problem() const;

private:
    // librdkafka calls these two from inside poll(): one for each message that was delivered
    // or failed, and one for general problems, like a lost connection.
    void dr_cb(RdKafka::Message& message) override;
    void event_cb(RdKafka::Event& event) override;

    // Runs on poll_thread_: creates the topic if needed, then keeps calling poll().
    void run(std::stop_token stop);

    void set_problem(std::string text);

    std::string brokers_;
    std::string topic_;

    // These are changed on one thread and read on another.
    std::atomic<std::uint64_t> submitted_{0};
    std::atomic<std::uint64_t> delivered_{0};
    std::atomic<std::uint64_t> failed_{0};
    std::atomic<bool> topic_ready_{false};  // True once the topic exists with one partition.
    mutable std::mutex problem_mutex_;  // Protects problem_, because a string isn't atomic.
    std::string problem_;

    // The order of these two matters. C++ destroys members from the bottom up, so the thread
    // stops before the producer it uses is gone.
    std::unique_ptr<RdKafka::Producer> producer_;
    std::jthread poll_thread_;
};
