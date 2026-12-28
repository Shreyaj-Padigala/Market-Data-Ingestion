#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <span>
#include <stop_token>
#include <string_view>
#include <thread>
#include <vector>

#include "clean/parser.hpp"

// Parses batches of messages on several threads, and keeps the results in order.
//
// The threads start once, in the constructor, and sleep between batches.
// Each thread has its own Parser.
class ParserPool {
public:
    // Throws std::invalid_argument if thread_count is 0.
    explicit ParserPool(std::size_t thread_count);

    // The threads hold a pointer to this pool, so it can't be copied or moved.
    ParserPool(const ParserPool&) = delete;
    ParserPool& operator=(const ParserPool&) = delete;

    // There is no destructor to write: threads_ stops and joins its threads by itself.

    // Parses every message, and waits until all of them are done.
    // Result number i always belongs to batch[i]. A bad message gives MessageType::error
    // in its own position, and doesn't affect the others.
    //
    // The results belong to the pool, and the next call to parse() overwrites them.
    // Copy anything you need to keep longer. The text in `batch` is only used during the call.
    //
    // Call this from one thread at a time.
    std::span<const ParsedMessage> parse(std::span<const std::string_view> batch);

    std::size_t thread_count() const { return threads_.size(); }

private:
    // What each thread runs: sleep, help with a batch, repeat until told to stop.
    void run(std::stop_token stop);

    // Takes chunks of the current batch and parses them until none are left.
    void parse_chunks(Parser& parser);

    // Splits batch_ into chunks with a similar number of bytes.
    void make_chunks();

    // ---------- The current batch ----------
    // parse() fills these in while the threads sleep. The threads then read batch_ and
    // chunk_ends_, and write to results_, but never two threads to the same result.
    std::span<const std::string_view> batch_;
    std::vector<std::size_t> chunk_ends_;  // Chunk c stops just before message chunk_ends_[c].
    std::vector<ParsedMessage> results_;   // Only ever grows, so its memory is reused.
    std::atomic<std::size_t> next_chunk_ = 0;  // The next chunk that nobody has taken.

    // ---------- Sleeping and waking up ----------
    std::mutex mutex_;                         // Protects the two numbers below.
    std::uint64_t batch_number_ = 0;           // Goes up by 1 when a new batch is ready.
    std::size_t threads_working_ = 0;          // Threads that haven't finished this batch yet.
    std::condition_variable_any batch_ready_;  // Wakes the threads. "_any" accepts a stop_token.
    std::condition_variable batch_done_;       // Wakes parse().

    // Must stay last. Members are destroyed from last to first, so the threads
    // have ended before anything they use is destroyed.
    std::vector<std::jthread> threads_;
};
