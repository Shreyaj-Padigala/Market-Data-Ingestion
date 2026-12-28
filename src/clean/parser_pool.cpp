#include "clean/parser_pool.hpp"

#include <stdexcept>

namespace {

// A chunk is finished once it holds at least this many bytes of JSON.
// Smaller chunks share the work more evenly. Bigger chunks mean fewer trips to get more work.
constexpr std::size_t kChunkBytes = 8 * 1024;

}  // namespace

ParserPool::ParserPool(std::size_t thread_count) {
    if (thread_count == 0) throw std::invalid_argument("ParserPool needs at least 1 thread");

    threads_.reserve(thread_count);
    for (std::size_t i = 0; i < thread_count; ++i) {
        // jthread sees that the function takes a stop_token, and passes in its own.
        threads_.emplace_back([this](std::stop_token stop) { run(stop); });
    }
}

std::span<const ParsedMessage> ParserPool::parse(std::span<const std::string_view> batch) {
    if (batch.empty()) return {};

    // Prepare the batch. All the threads are asleep or about to be, so nothing else uses this.
    // If memory runs out here, we throw before the threads have been told about the batch.
    if (results_.size() < batch.size()) results_.resize(batch.size());
    batch_ = batch;
    make_chunks();
    next_chunk_ = 0;

    // Tell the threads. Locking the mutex also makes sure they see everything we wrote above.
    std::unique_lock lock(mutex_);
    threads_working_ = threads_.size();
    ++batch_number_;
    batch_ready_.notify_all();

    // Sleep until the last thread is done. wait() unlocks the mutex while it sleeps.
    batch_done_.wait(lock, [this] { return threads_working_ == 0; });

    // results_ can be longer than this batch, so return only the part we filled in.
    return {results_.data(), batch.size()};
}

void ParserPool::make_chunks() {
    chunk_ends_.clear();  // Keeps its memory for reuse.

    std::size_t bytes = 0;
    for (std::size_t i = 0; i < batch_.size(); ++i) {
        bytes += batch_[i].size();
        const bool last_message = i + 1 == batch_.size();
        if (bytes >= kChunkBytes || last_message) {
            chunk_ends_.push_back(i + 1);
            bytes = 0;
        }
    }
}

void ParserPool::run(std::stop_token stop) {
    Parser parser;  // This thread's own parser. No other thread can reach it.
    std::uint64_t last_batch = 0;

    while (true) {
        {
            // Sleep until there is a new batch, or the pool is being destroyed.
            std::unique_lock lock(mutex_);
            const bool new_batch = batch_ready_.wait(
                lock, stop, [&] { return batch_number_ != last_batch; });
            if (!new_batch) return;  // Told to stop.
            last_batch = batch_number_;
        }  // Unlocks the mutex, so the threads can parse at the same time.

        parse_chunks(parser);

        // The last thread to finish wakes parse().
        const std::lock_guard lock(mutex_);
        --threads_working_;
        if (threads_working_ == 0) batch_done_.notify_one();
    }
}

void ParserPool::parse_chunks(Parser& parser) {
    while (true) {
        // Take the next chunk. ++ on an atomic is one step, so no two threads get the same one.
        const std::size_t chunk = next_chunk_++;
        if (chunk >= chunk_ends_.size()) return;

        const std::size_t begin = chunk == 0 ? 0 : chunk_ends_[chunk - 1];
        const std::size_t end = chunk_ends_[chunk];
        for (std::size_t i = begin; i < end; ++i) {
            try {
                // Copying into an old result reuses the memory its vectors already have.
                results_[i] = parser.parse(batch_[i]);
            } catch (...) {
                // parse() never throws, but the copy does if memory runs out.
                results_[i] = ParsedMessage{};  // Drop anything that was half copied.
                results_[i].error = "out of memory";
            }
        }
    }
}
