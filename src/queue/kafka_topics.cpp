#include "queue/kafka_topics.hpp"

#include <algorithm>
#include <cstddef>
#include <exception>
#include <format>
#include <iostream>
#include <memory>
#include <random>
#include <stdexcept>
#include <thread>
#include <utility>

#include <librdkafka/rdkafka.h>

#include "collect/recording.hpp"  // For now_unix_us().

// librdkafka's C++ interface can't create or delete topics, so this file uses its C interface.

namespace {

using Clock = std::chrono::steady_clock;

// A C library makes you free everything yourself, each thing with its own function.
// With this, a std::unique_ptr calls the right function for us, even after an exception.
template <auto free_function>
struct FreeWith {
    void operator()(auto* pointer) const { free_function(pointer); }
};
using Connection = std::unique_ptr<rd_kafka_t, FreeWith<rd_kafka_destroy>>;
using Settings = std::unique_ptr<rd_kafka_conf_t, FreeWith<rd_kafka_conf_destroy>>;
using AnswerQueue = std::unique_ptr<rd_kafka_queue_t, FreeWith<rd_kafka_queue_destroy>>;
using Options = std::unique_ptr<rd_kafka_AdminOptions_t, FreeWith<rd_kafka_AdminOptions_destroy>>;
using Answer = std::unique_ptr<rd_kafka_event_t, FreeWith<rd_kafka_event_destroy>>;
using NewTopic = std::unique_ptr<rd_kafka_NewTopic_t, FreeWith<rd_kafka_NewTopic_destroy>>;
using OldTopic = std::unique_ptr<rd_kafka_DeleteTopic_t, FreeWith<rd_kafka_DeleteTopic_destroy>>;
using TopicNames =
    std::unique_ptr<rd_kafka_TopicCollection_t, FreeWith<rd_kafka_TopicCollection_destroy>>;
using TopicHandle = std::unique_ptr<rd_kafka_topic_t, FreeWith<rd_kafka_topic_destroy>>;

// Prepares a connection. This doesn't contact Kafka yet, so it works even if Kafka is down.
Connection connect(const std::string& brokers) {
    char error[512] = "";
    Settings settings(rd_kafka_conf_new());
    if (rd_kafka_conf_set(settings.get(), "bootstrap.servers", brokers.c_str(), error,
                          sizeof(error)) != RD_KAFKA_CONF_OK) {
        throw std::runtime_error(std::format("Wrong Kafka address: {}", error));
    }
    // Don't let librdkafka print its own messages. We report problems ourselves.
    rd_kafka_conf_set_log_cb(settings.get(), nullptr);

    Connection connection(
        rd_kafka_new(RD_KAFKA_PRODUCER, settings.get(), error, sizeof(error)));
    if (!connection) throw std::runtime_error(std::format("Can't set up Kafka: {}", error));

    settings.release();  // The connection owns the settings now, and will free them.
    return connection;
}

// How much time is left, in milliseconds. Never negative.
int ms_left(Clock::time_point deadline) {
    const auto left =
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
    return static_cast<int>(std::max<std::int64_t>(left.count(), 0));
}

Options make_options(rd_kafka_t* connection, rd_kafka_admin_op_t operation, int timeout_ms) {
    Options options(rd_kafka_AdminOptions_new(connection, operation));
    char error[512] = "";
    if (rd_kafka_AdminOptions_set_request_timeout(options.get(), std::max(timeout_ms, 1), error,
                                                  sizeof(error)) != RD_KAFKA_RESP_ERR_NO_ERROR) {
        throw std::runtime_error(std::format("Wrong Kafka time limit: {}", error));
    }
    return options;
}

// Waits for Kafka's answer to a create or delete request. Throws if we didn't get one.
Answer wait_for_answer(rd_kafka_queue_t* queue, const std::string& action) {
    // -1 means no time limit here. The request has its own limit, and when that's reached
    // librdkafka puts an error in the queue, so this can't wait forever.
    Answer answer(rd_kafka_queue_poll(queue, -1));
    if (!answer) throw std::runtime_error(action + ": no answer from Kafka");
    if (rd_kafka_event_error(answer.get()) != RD_KAFKA_RESP_ERR_NO_ERROR) {
        throw std::runtime_error(action + ": " + rd_kafka_event_error_string(answer.get()));
    }
    return answer;
}

// Asks how many partitions the topic has. A topic that was only just created can be unknown
// for a moment, so keep asking until the deadline.
int count_partitions(rd_kafka_t* connection, const std::string& topic,
                     Clock::time_point deadline) {
    const TopicHandle handle(rd_kafka_topic_new(connection, topic.c_str(), nullptr));
    if (!handle) throw std::runtime_error("Wrong Kafka topic name: " + topic);

    while (true) {
        const rd_kafka_metadata_t* metadata = nullptr;
        rd_kafka_resp_err_t error = rd_kafka_metadata(connection, 0, handle.get(), &metadata,
                                                      std::max(ms_left(deadline), 1));
        int partitions = 0;
        if (error == RD_KAFKA_RESP_ERR_NO_ERROR) {
            if (metadata->topic_cnt == 1) {
                error = metadata->topics[0].err;
                partitions = metadata->topics[0].partition_cnt;
            }
            rd_kafka_metadata_destroy(metadata);
        }
        if (error == RD_KAFKA_RESP_ERR_NO_ERROR && partitions > 0) return partitions;

        if (Clock::now() >= deadline) {
            throw std::runtime_error(std::format("Can't check Kafka topic {}: {}", topic,
                                                 rd_kafka_err2str(error)));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

}  // namespace

bool kafka_is_running(const std::string& brokers, std::chrono::milliseconds max_wait) {
    const Connection connection = connect(brokers);
    const rd_kafka_metadata_t* metadata = nullptr;
    const auto error = rd_kafka_metadata(connection.get(), 0, nullptr, &metadata,
                                         static_cast<int>(max_wait.count()));
    if (error != RD_KAFKA_RESP_ERR_NO_ERROR) return false;
    rd_kafka_metadata_destroy(metadata);
    return true;
}

void create_topic(const std::string& brokers, const std::string& topic,
                  std::chrono::milliseconds max_wait) {
    const auto deadline = Clock::now() + max_wait;
    const std::string action = "Can't create Kafka topic " + topic;
    const Connection connection = connect(brokers);

    char error[512] = "";
    // 1 partition, and 1 copy of it, because we only have one Kafka server.
    const NewTopic new_topic(rd_kafka_NewTopic_new(topic.c_str(), 1, 1, error, sizeof(error)));
    if (!new_topic) throw std::runtime_error(action + ": " + error);

    const Options options =
        make_options(connection.get(), RD_KAFKA_ADMIN_OP_CREATETOPICS, ms_left(deadline));
    const AnswerQueue queue(rd_kafka_queue_new(connection.get()));
    rd_kafka_NewTopic_t* topics[] = {new_topic.get()};
    rd_kafka_CreateTopics(connection.get(), topics, 1, options.get(), queue.get());
    const Answer answer = wait_for_answer(queue.get(), action);

    // The request arrived, but Kafka also gives a separate result for each topic in it.
    std::size_t count = 0;
    const auto* results = rd_kafka_CreateTopics_result_topics(
        rd_kafka_event_CreateTopics_result(answer.get()), &count);
    for (std::size_t i = 0; i < count; ++i) {
        const auto result = rd_kafka_topic_result_error(results[i]);
        // "Already exists" is fine. We check its partitions below.
        if (result != RD_KAFKA_RESP_ERR_NO_ERROR &&
            result != RD_KAFKA_RESP_ERR_TOPIC_ALREADY_EXISTS) {
            throw std::runtime_error(action + ": " + rd_kafka_err2str(result));
        }
    }

    const int partitions = count_partitions(connection.get(), topic, deadline);
    if (partitions != 1) {
        throw std::runtime_error(std::format(
            "Kafka topic {} has {} partitions, but it must have exactly 1 to keep messages in order",
            topic, partitions));
    }
}

void delete_topic(const std::string& brokers, const std::string& topic,
                  std::chrono::milliseconds max_wait) {
    const std::string action = "Can't delete Kafka topic " + topic;
    const Connection connection = connect(brokers);

    const OldTopic old_topic(rd_kafka_DeleteTopic_new(topic.c_str()));
    const Options options = make_options(connection.get(), RD_KAFKA_ADMIN_OP_DELETETOPICS,
                                         static_cast<int>(max_wait.count()));
    const AnswerQueue queue(rd_kafka_queue_new(connection.get()));
    rd_kafka_DeleteTopic_t* topics[] = {old_topic.get()};
    rd_kafka_DeleteTopics(connection.get(), topics, 1, options.get(), queue.get());
    const Answer answer = wait_for_answer(queue.get(), action);

    std::size_t count = 0;
    const auto* results = rd_kafka_DeleteTopics_result_topics(
        rd_kafka_event_DeleteTopics_result(answer.get()), &count);
    for (std::size_t i = 0; i < count; ++i) {
        const auto result = rd_kafka_topic_result_error(results[i]);
        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
            throw std::runtime_error(action + ": " + rd_kafka_err2str(result));
        }
    }
}

KafkaIds kafka_ids(const std::string& brokers, const std::string& topic,
                   std::chrono::milliseconds max_wait) {
    const auto deadline = Clock::now() + max_wait;
    const std::string action = "Can't get the ID of Kafka topic " + topic;
    const Connection connection = connect(brokers);

    const char* names[] = {topic.c_str()};
    const TopicNames topics(rd_kafka_TopicCollection_of_topic_names(names, 1));
    const Options options =
        make_options(connection.get(), RD_KAFKA_ADMIN_OP_DESCRIBETOPICS, ms_left(deadline));
    const AnswerQueue queue(rd_kafka_queue_new(connection.get()));
    rd_kafka_DescribeTopics(connection.get(), topics.get(), options.get(), queue.get());
    const Answer answer = wait_for_answer(queue.get(), action);

    std::size_t count = 0;
    const auto* results = rd_kafka_DescribeTopics_result_topics(
        rd_kafka_event_DescribeTopics_result(answer.get()), &count);
    if (count != 1) throw std::runtime_error(action + ": unexpected answer from Kafka");
    const rd_kafka_error_t* error = rd_kafka_TopicDescription_error(results[0]);
    if (rd_kafka_error_code(error) != RD_KAFKA_RESP_ERR_NO_ERROR) {
        throw std::runtime_error(action + ": " + rd_kafka_error_string(error));
    }

    KafkaIds ids;
    // These two return null if something is wrong, and a string can't be made from that.
    const char* topic_id =
        rd_kafka_Uuid_base64str(rd_kafka_TopicDescription_topic_id(results[0]));
    if (topic_id != nullptr) ids.topic = topic_id;
    if (char* cluster = rd_kafka_clusterid(connection.get(), ms_left(deadline))) {
        ids.cluster = cluster;
        rd_kafka_mem_free(connection.get(), cluster);
    }
    if (ids.topic.empty() || ids.cluster.empty()) {
        throw std::runtime_error(action + ": Kafka didn't send one");
    }
    return ids;
}

// ---------- TemporaryTopic ----------

TemporaryTopic::TemporaryTopic(std::string brokers, const std::string& purpose)
    // The time alone isn't enough: two tests can start in the same microsecond.
    : brokers_(std::move(brokers)),
      name_(std::format("tmp-{}-{}{:010}", purpose, now_unix_us(), std::random_device{}())) {
    create_topic(brokers_, name_, std::chrono::seconds(15));
}

TemporaryTopic::~TemporaryTopic() {
    // An exception must not leave a destructor, because that can end the whole program.
    try {
        delete_topic(brokers_, name_, std::chrono::seconds(15));
    } catch (const std::exception& e) {
        std::cerr << "Warning: temporary topic left behind. " << e.what() << '\n';
    }
}
