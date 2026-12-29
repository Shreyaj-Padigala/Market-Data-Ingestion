#include "queue/kafka_consumer.hpp"

#include <algorithm>
#include <format>
#include <stdexcept>

#include <librdkafka/rdkafka.h>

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
    RdKafka::ErrorCode result =
        consumer_->query_watermark_offsets(topic_, kPartition, &oldest_, &end_, kStartTimeoutMs);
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
    next_offset_ = committed < 0 ? oldest_ : committed;
    if (next_offset_ > end_) {
        throw std::runtime_error(std::format(
            "Group {} should continue at offset {}, but Kafka topic {} ends at {}. "
            "Was the topic deleted and created again?",
            group, next_offset_, topic_, end_));
    }
    if (next_offset_ < oldest_) {
        missed_ = static_cast<std::uint64_t>(oldest_ - next_offset_);
        next_offset_ = oldest_;
    }
    start_reading();
}

KafkaConsumer::~KafkaConsumer() { consumer_->close(); }

void KafkaConsumer::start_reading() {
    // We choose the partition ourselves, so Kafka doesn't have to divide partitions between
    // consumers first, which takes several seconds.
    const std::unique_ptr<RdKafka::TopicPartition> position(
        RdKafka::TopicPartition::create(topic_, kPartition, next_offset_));
    const RdKafka::ErrorCode result = consumer_->assign({position.get()});
    if (result != RdKafka::ERR_NO_ERROR) {
        throw std::runtime_error("Can't start reading Kafka topic " + topic_ + ": " +
                                 RdKafka::err2str(result));
    }
}

void KafkaConsumer::start_at_oldest() {
    next_offset_ = oldest_;
    missed_ = 0;  // Nothing is skipped anymore. A later jump still counts.
    start_reading();
}

std::optional<std::int64_t> KafkaConsumer::end_offset(std::chrono::milliseconds max_wait) {
    std::int64_t oldest = 0;
    std::int64_t end = 0;
    const RdKafka::ErrorCode result = consumer_->query_watermark_offsets(
        topic_, kPartition, &oldest, &end, static_cast<int>(max_wait.count()));
    if (result != RdKafka::ERR_NO_ERROR) return std::nullopt;
    end_ = end;
    return end;
}

std::int64_t KafkaConsumer::waiting() const {
    // Kafka also tells us where the topic ends each time it sends messages, and librdkafka
    // remembers that. It's negative if there's no answer yet, so max() ignores it then.
    std::int64_t oldest = 0;
    std::int64_t end = 0;
    if (consumer_->get_watermark_offsets(topic_, kPartition, &oldest, &end) !=
        RdKafka::ERR_NO_ERROR) {
        end = 0;
    }
    return std::max<std::int64_t>(std::max(end, end_) - next_offset_, 0);
}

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

bool KafkaConsumer::commit_restart_at(std::int64_t offset, std::chrono::milliseconds max_wait) {
    if (offset < 0 || offset >= next_offset_) {
        throw std::runtime_error(
            std::format("Can't restart at offset {}, because it hasn't been read yet", offset));
    }

    // commitSync() has no time limit, so use librdkafka's C interface: it puts the answer in a
    // queue, and we decide how long to wait for it. Kafka wants the offset to continue at,
    // which is exactly `offset`, so there's no + 1 here.
    const std::unique_ptr<rd_kafka_topic_partition_list_t,
                          decltype(&rd_kafka_topic_partition_list_destroy)>
        positions(rd_kafka_topic_partition_list_new(1), rd_kafka_topic_partition_list_destroy);
    rd_kafka_topic_partition_list_add(positions.get(), topic_.c_str(), kPartition)->offset = offset;

    rd_kafka_t* connection = consumer_->c_ptr();
    const std::unique_ptr<rd_kafka_queue_t, decltype(&rd_kafka_queue_destroy)> queue(
        rd_kafka_queue_new(connection), rd_kafka_queue_destroy);
    rd_kafka_resp_err_t error =
        rd_kafka_commit_queue(connection, positions.get(), queue.get(), nullptr, nullptr);

    if (error == RD_KAFKA_RESP_ERR_NO_ERROR) {
        const std::unique_ptr<rd_kafka_event_t, decltype(&rd_kafka_event_destroy)> answer(
            rd_kafka_queue_poll(queue.get(), static_cast<int>(max_wait.count())),
            rd_kafka_event_destroy);
        if (!answer) {
            error = RD_KAFKA_RESP_ERR__TIMED_OUT;
        } else {
            error = rd_kafka_event_error(answer.get());
            // The request can work while our partition still has an error of its own.
            const auto* results = rd_kafka_event_topic_partition_list(answer.get());
            if (error == RD_KAFKA_RESP_ERR_NO_ERROR && results != nullptr && results->cnt > 0) {
                error = results->elems[0].err;
            }
        }
    }
    if (error == RD_KAFKA_RESP_ERR_NO_ERROR) {
        problem_.clear();  // Kafka answered, so it works again.
        return true;
    }
    problem_ = std::format("Can't commit offset {}: {}", offset, rd_kafka_err2str(error));
    return false;
}

void KafkaConsumer::event_cb(RdKafka::Event& event) {
    if (event.type() == RdKafka::Event::EVENT_ERROR) problem_ = RdKafka::err2str(event.err());
}
