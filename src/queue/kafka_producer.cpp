#include "queue/kafka_producer.hpp"

#include <algorithm>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <utility>

#include "collect/recording.hpp"
#include "queue/kafka_topics.hpp"

namespace {

using Clock = std::chrono::steady_clock;

// We always send to partition 0, the only one.
constexpr std::int32_t kPartition = 0;

// How long one attempt to create the topic may take, and how long to wait before the next.
constexpr auto kTopicTimeout = std::chrono::seconds(2);
constexpr int kTopicRetryMs = 1000;

// Changes one setting. Throws if librdkafka doesn't accept it.
void set(RdKafka::Conf& conf, const std::string& name, const std::string& value) {
    std::string error;
    if (conf.set(name, value, error) != RdKafka::Conf::CONF_OK) {
        throw std::runtime_error("Wrong Kafka setting " + name + ": " + error);
    }
}

}  // namespace

KafkaProducer::KafkaProducer(const std::string& brokers, const std::string& topic)
    : brokers_(brokers), topic_(topic) {
    const std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    set(*conf, "bootstrap.servers", brokers);

    // --- Never lose, repeat or reorder ---
    // Every message gets a sequence number. If a retry sends one twice, Kafka notices and keeps
    // only one, and it refuses messages that arrive in the wrong order.
    set(*conf, "enable.idempotence", "true");
    // Only count a message as saved when every copy of it is saved. (We have one server, so
    // there's one copy. Idempotence needs this setting anyway.)
    set(*conf, "acks", "all");

    // --- Batches ---
    // Wait up to 50 ms for more messages, then send them together. That's much less work than
    // one request for each message.
    set(*conf, "linger.ms", "50");

    // --- When Kafka is down ---
    // Keep retrying each message for up to 1 hour, then report it as failed.
    set(*conf, "message.timeout.ms", "3600000");
    // Wait up to 30 minutes for the topic to exist, because we create it once Kafka is up.
    // Don't make this longer than 35 minutes! librdkafka 2.3.0 turns it into microseconds, which
    // then don't fit in 32 bits, and every message fails immediately.
    set(*conf, "topic.metadata.propagation.max.ms", "1800000");
    // Meanwhile, messages wait in memory. The queue is full at 100,000 messages (over
    // 2 hours of XAU-USDT) or 256 MB, whichever comes first.
    set(*conf, "queue.buffering.max.messages", "100000");
    set(*conf, "queue.buffering.max.kbytes", "262144");

    // Tell librdkafka to call our dr_cb() and event_cb().
    std::string error;
    if (conf->set("dr_cb", static_cast<RdKafka::DeliveryReportCb*>(this), error) !=
            RdKafka::Conf::CONF_OK ||
        conf->set("event_cb", static_cast<RdKafka::EventCb*>(this), error) !=
            RdKafka::Conf::CONF_OK) {
        throw std::runtime_error("Can't set up the Kafka callbacks: " + error);
    }

    producer_.reset(RdKafka::Producer::create(conf.get(), error));
    if (!producer_) throw std::runtime_error("Can't create the Kafka producer: " + error);

    // Start the thread last, when everything it uses is ready.
    poll_thread_ = std::jthread([this](std::stop_token stop) { run(stop); });
}

KafkaProducer::~KafkaProducer() {
    // Stop polling first, so the counts can't change anymore.
    poll_thread_.request_stop();
    poll_thread_.join();

    const std::uint64_t lost = counts().waiting();
    if (lost > 0) {
        std::cerr << "Warning: the Kafka producer closed before Kafka confirmed " << lost
                  << " messages\n";
    }
}

bool KafkaProducer::send(std::int64_t arrival_us, std::string_view json,
                         std::chrono::milliseconds max_wait) {
    std::string line = message_to_line(arrival_us, json);
    const auto deadline = Clock::now() + max_wait;

    // Count it before sending. Otherwise it could be delivered before it's submitted.
    ++submitted_;

    while (true) {
        // RK_MSG_COPY: librdkafka makes its own copy, so `line` can go away after this.
        const RdKafka::ErrorCode error = producer_->produce(
            topic_, kPartition, RdKafka::Producer::RK_MSG_COPY,
            line.data(), line.size(),
            nullptr, 0,  // No key. Keys only matter with several partitions.
            0,           // Timestamp: now. Kafka deletes by age, so an old time would be risky.
            nullptr);
        if (error == RdKafka::ERR_NO_ERROR) return true;

        // Only a full queue is worth retrying, because it gets emptier as Kafka confirms.
        if (error != RdKafka::ERR__QUEUE_FULL || Clock::now() >= deadline) {
            ++failed_;
            set_problem("Can't queue a message: " + RdKafka::err2str(error));
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

bool KafkaProducer::flush(std::chrono::milliseconds max_wait) {
    const auto deadline = Clock::now() + max_wait;
    while (counts().waiting() > 0) {
        const auto left =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
        if (left.count() <= 0) return false;

        // This also stops librdkafka from waiting for fuller batches.
        producer_->flush(static_cast<int>(left.count()));

        // poll_thread_ can still be busy counting the last answers, so give it a moment.
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

DeliveryCounts KafkaProducer::counts() const {
    // Read `submitted` last. Other threads can add messages while we read, and this way
    // waiting() can be a little too high, but never below zero.
    DeliveryCounts counts;
    counts.delivered = delivered_;
    counts.failed = failed_;
    counts.submitted = submitted_;
    return counts;
}

std::string KafkaProducer::problem() const {
    std::lock_guard lock(problem_mutex_);
    return problem_;
}

void KafkaProducer::set_problem(std::string text) {
    std::lock_guard lock(problem_mutex_);
    problem_ = std::move(text);
}

void KafkaProducer::dr_cb(RdKafka::Message& message) {
    if (message.err() == RdKafka::ERR_NO_ERROR) {
        ++delivered_;
        // A confirmed message means Kafka works. A wrong topic is still a problem, though.
        if (topic_ready_) set_problem("");
    } else {
        ++failed_;
        set_problem("A message wasn't delivered: " + message.errstr());
    }
}

void KafkaProducer::event_cb(RdKafka::Event& event) {
    // There are other events too, like log texts, but we only need the errors.
    if (event.type() == RdKafka::Event::EVENT_ERROR) {
        // librdkafka's long text guesses at causes, like wrong security settings, even when
        // Kafka is just restarting. The short text only says what happened.
        set_problem(RdKafka::err2str(event.err()));
    }
}

void KafkaProducer::run(std::stop_token stop) {
    while (!stop.stop_requested()) {
        if (!topic_ready_) {
            try {
                create_topic(brokers_, topic_, kTopicTimeout);
                topic_ready_ = true;
                set_problem("");
            } catch (const std::exception& e) {
                set_problem(e.what());
            }
        }
        // Calls dr_cb() and event_cb() for everything that happened. If nothing did, it waits.
        // The wait is short enough to notice a stop request soon.
        producer_->poll(topic_ready_ ? 100 : kTopicRetryMs);
    }
}
