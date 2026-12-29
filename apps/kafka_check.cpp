// Sends a whole recording through Kafka and checks that it comes back exactly the same.
// It uses its own temporary topic, so it never touches the real one.

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <format>
#include <iostream>
#include <string>
#include <vector>

#include "collect/recording.hpp"
#include "queue/kafka_consumer.hpp"
#include "queue/kafka_producer.hpp"
#include "queue/kafka_topics.hpp"

using Clock = std::chrono::steady_clock;
using Seconds = std::chrono::duration<double>;

const std::string kDefaultAddress = "127.0.0.1:9092";

// If Kafka makes no progress for this long, something is wrong, so stop.
constexpr auto kMaxWait = std::chrono::seconds(30);
constexpr std::size_t kBatchSize = 10'000;

void print_speed(const std::string& what, std::size_t messages, std::size_t bytes,
                 Seconds time) {
    std::cout << std::format("{}: {:.2f} s, {:.0f} messages/s, {:.1f} MB/s\n", what,
                             time.count(), static_cast<double>(messages) / time.count(),
                             static_cast<double>(bytes) / 1e6 / time.count());
}

// Returns true if everything came back complete, unchanged and in order.
bool check(const std::string& path, const std::string& brokers) {
    // Read the whole recording into memory first, so we measure Kafka and not the disk.
    RecordingReader reader(path);
    std::vector<RecordedMessage> messages;
    std::size_t bytes = 0;
    for (RecordedMessage message; reader.next(message);) {
        bytes += message_to_line(message.arrival_us, message.json).size();
        messages.push_back(message);
    }
    std::cout << std::format("Recording: {} messages, {:.1f} MB, {} damaged lines skipped\n",
                             messages.size(), static_cast<double>(bytes) / 1e6,
                             reader.skipped_lines());
    if (messages.empty()) {
        std::cerr << "There's nothing to check.\n";
        return false;
    }

    // Deleted automatically at the end of this function, also if something goes wrong.
    const TemporaryTopic topic(brokers, "check");
    std::cout << "Temporary topic: " << topic.name() << '\n';

    // --- Send ---
    {
        KafkaProducer producer(brokers, topic.name());
        const auto start = Clock::now();
        for (const RecordedMessage& message : messages) {
            if (!producer.send(message.arrival_us, message.json, kMaxWait)) {
                std::cerr << "Sending failed: " << producer.problem() << '\n';
                return false;
            }
        }
        // The time includes Kafka's confirmations. Without them, nothing is really sent.
        const bool finished = producer.flush(kMaxWait);
        const Seconds time = Clock::now() - start;

        const DeliveryCounts counts = producer.counts();
        if (!finished || counts.delivered != messages.size()) {
            std::cerr << std::format("Kafka only confirmed {} of {} messages: {}\n",
                                     counts.delivered, messages.size(), producer.problem());
            return false;
        }
        print_speed("Sending", messages.size(), bytes, time);
    }

    // --- Read back and compare ---
    KafkaConsumer consumer(brokers, topic.name(), topic.name());
    Seconds read_time{0};  // Only counts reading, not our comparing.
    std::size_t received = 0;
    while (received < messages.size()) {
        const auto start = Clock::now();
        // Never ask for more than what's left, or the last batch would wait for messages that
        // don't exist.
        const std::vector<KafkaMessage> batch = consumer.read_batch(
            std::min(kBatchSize, messages.size() - received), kMaxWait);
        read_time += Clock::now() - start;
        if (batch.empty()) break;

        for (const KafkaMessage& message : batch) {
            // Comparing with the message at the same position checks the content and the order.
            // Checking the offset too means that nothing is missing or extra in between.
            const RecordedMessage& expected = messages[received];
            if (message.offset != static_cast<std::int64_t>(received) ||
                message.line != message_to_line(expected.arrival_us, expected.json)) {
                std::cerr << std::format("Message {} (offset {}) is different from the recording\n",
                                         received, message.offset);
                return false;
            }
            ++received;
        }
    }
    print_speed("Reading", received, bytes, read_time);

    // There must be nothing after the last message, like a repeat.
    const bool extra = !consumer.read_batch(1, std::chrono::seconds(1)).empty();

    std::cout << std::format("Sent {}, received {}\n", messages.size(), received);
    if (received != messages.size() || extra || consumer.missed() > 0) {
        std::cerr << (extra ? "Kafka has more messages than we sent\n" : "Messages are missing\n");
        return false;
    }
    return true;
}

int main(int argc, char** argv) {
    if (argc < 2 || argc > 3) {
        std::cerr << "Usage: kafka_check <recording> [Kafka address, default " << kDefaultAddress
                  << "]\n";
        return 2;
    }

    try {
        if (check(argv[1], argc == 3 ? argv[2] : kDefaultAddress)) {
            std::cout << "PASSED: the count, order and content all match exactly\n";
            return 0;
        }
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << '\n';
    }
    std::cout << "FAILED\n";
    return 1;
}
