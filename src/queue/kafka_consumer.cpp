#include "queue/kafka_consumer.hpp"

#include <algorithm>
#include <format>
#include <stdexcept>

namespace {

using Clock = std::chrono::steady_clock;

// We always read partition 0, the only one.
constexpr std::int32_t kPartition = 0;

// How long to wait for Kafka's answers while starting.
constexpr int kStartTimeoutMs = 10'000;

// Changes one setting. Throws if librdkafka doesn't accept it.
void set(RdKafka::Conf& conf, const std::string& name, const std::string& value) {
    std::string error;
    if (conf.set(name, value, error) != RdKafka::Conf::CONF_OK) {
        throw std::runtime_error("Wrong Kafka setting " + name + ": " + error);
    }
}

// Errors that don't go away by waiting.
bool is_permanent(RdKafka::ErrorCode error) {
    return error == RdKafka::ERR__FATAL || error == RdKafka::ERR__UNKNOWN_TOPIC ||
           error == RdKafka::ERR__UNKNOWN_PARTITION ||
           error == RdKafka::ERR_UNKNOWN_TOPIC_OR_PART;
}

}  // namespace

KafkaConsumer::KafkaConsumer(const std::string& brokers, const std::string& topic,
                             const std::string& group)
    : topic_(topic) {
    const std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    set(*conf, "bootstrap.servers", brokers);
    set(*conf, "group.id", group);

    // Never commit by itself. Only our commit() does.
    set(*conf, "enable.auto.commit", "false");
    set(*conf, "enable.auto.offset.store", "false");

    // If the message we want was deleted, continue at the oldest one that's left.
    // read_batch() notices the jump and counts it in missed_.
    set(*conf, "auto.offset.reset", "earliest");

    // Tell librdkafka to call our event_cb().
    std::string error;
    if (conf->set("event_cb", static_cast<RdKafka::EventCb*>(this), error) !=
        RdKafka::Conf::CONF_OK) {
        throw std::runtime_error("Can't set up the Kafka callback: " + error);
    }

    consumer_.reset(RdKafka::KafkaConsumer::create(conf.get(), error));
    if (!consumer_) throw std::runtime_error("Can't create the Kafka consumer: " + error);

    // Ask which messages Kafka has: from `oldest` up to, but not including, `end`.
    std::int64_t oldest = 0;
    std::int64_t end = 0;
    RdKafka::ErrorCode result =
        consumer_->query_watermark_offsets(topic_, kPartition, &oldest, &end, kStartTimeoutMs);
    if (result != RdKafka::ERR_NO_ERROR) {
        throw std::runtime_error("Can't read Kafka topic " + topic_ + ": " +
                                 RdKafka::err2str(result));
    }

    // Ask where this group should continue.
    const std::unique_ptr<RdKafka::TopicPartition> position(
        RdKafka::TopicPartition::create(topic_, kPartition));
    std::vector<RdKafka::TopicPartition*> positions{position.get()};
    result = consumer_->committed(positions, kStartTimeoutMs);
    if (result == RdKafka::ERR_NO_ERROR) result = position->err();
    if (result != RdKafka::ERR_NO_ERROR) {
        throw std::runtime_error("Can't get the committed offset of group " + group + ": " +
                                 RdKafka::err2str(result));
    }

    // A negative number means that this group never committed anything.
    const std::int64_t committed = position->offset();
    next_offset_ = committed < 0 ? oldest : committed;
    if (next_offset_ > end) {
        throw std::runtime_error(std::format(
            "Group {} should continue at offset {}, but Kafka topic {} ends at {}. "
            "Was the topic deleted and created again?",
            group, next_offset_, topic_, end));
    }
    if (next_offset_ < oldest) {
        missed_ = static_cast<std::uint64_t>(oldest - next_offset_);
        next_offset_ = oldest;
    }

    // Read this partition from here. We choose it ourselves, so Kafka doesn't have to divide
    // partitions between consumers first, which takes several seconds.
    position->set_offset(next_offset_);
    result = consumer_->assign(positions);
    if (result != RdKafka::ERR_NO_ERROR) {
        throw std::runtime_error("Can't start reading Kafka topic " + topic_ + ": " +
                                 RdKafka::err2str(result));
    }
}

KafkaConsumer::~KafkaConsumer() { consumer_->close(); }

std::vector<KafkaMessage> KafkaConsumer::read_batch(std::size_t max_messages,
                                                    std::chrono::milliseconds max_wait) {
    const auto deadline = Clock::now() + max_wait;
    std::vector<KafkaMessage> batch;

    while (batch.size() < max_messages) {
        const auto left =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
        // Kafka sends messages in large blocks, and librdkafka keeps them in memory, so most
        // of these calls return right away. With 0 ms left, it only takes what's already here.
        const int wait_ms = static_cast<int>(std::max<std::int64_t>(left.count(), 0));
        const std::unique_ptr<RdKafka::Message> message(consumer_->consume(wait_ms));

        if (message->err() == RdKafka::ERR_NO_ERROR) {
            const std::int64_t offset = message->offset();
            if (offset < next_offset_) {
                throw std::runtime_error(std::format(
                    "Kafka topic {} went back from offset {} to {}. Was it created again?",
                    topic_, next_offset_, offset));
            }
            // Offsets have no holes, so a jump means that Kafka deleted messages.
            missed_ += static_cast<std::uint64_t>(offset - next_offset_);
            next_offset_ = offset + 1;
            batch.push_back(
                {offset, std::string(static_cast<const char*>(message->payload()),
                                     message->len())});
            problem_.clear();
        } else if (is_permanent(message->err())) {
            throw std::runtime_error("Can't read Kafka topic " + topic_ + ": " +
                                     message->errstr());
        } else if (message->err() != RdKafka::ERR__TIMED_OUT) {
            problem_ = message->errstr();  // librdkafka keeps trying by itself.
        }

        if (message->err() != RdKafka::ERR_NO_ERROR && Clock::now() >= deadline) break;
    }
    return batch;
}

void KafkaConsumer::commit(std::int64_t last_offset) {
    if (last_offset < 0 || last_offset >= next_offset_) {
        throw std::runtime_error(
            std::format("Can't commit offset {}, because it hasn't been read yet", last_offset));
    }

    // Kafka wants the offset to continue at, so that's one after the last message.
    const std::unique_ptr<RdKafka::TopicPartition> position(
        RdKafka::TopicPartition::create(topic_, kPartition, last_offset + 1));
    std::vector<RdKafka::TopicPartition*> positions{position.get()};
    RdKafka::ErrorCode result = consumer_->commitSync(positions);
    if (result == RdKafka::ERR_NO_ERROR) result = position->err();
    if (result != RdKafka::ERR_NO_ERROR) {
        throw std::runtime_error(std::format("Can't commit offset {}: {}", last_offset,
                                             RdKafka::err2str(result)));
    }
}

void KafkaConsumer::event_cb(RdKafka::Event& event) {
    if (event.type() == RdKafka::Event::EVENT_ERROR) problem_ = RdKafka::err2str(event.err());
}
