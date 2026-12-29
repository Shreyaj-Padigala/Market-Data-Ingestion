#include "process/processor.hpp"

#include <algorithm>
#include <format>
#include <stdexcept>

#include "queue/kafka_topics.hpp"
#include "store/parquet_reader.hpp"

namespace {

// How long to wait for Kafka's answers while starting.
constexpr auto kStartWait = std::chrono::seconds(10);
// How long to wait for a commit, and how long until we try a failed one again. We can't read
// while we wait, but messages are safe in Kafka meanwhile.
constexpr auto kCommitWait = std::chrono::seconds(5);
constexpr auto kCommitRetry = std::chrono::seconds(10);
// How long to wait when we ask where the topic ends.
constexpr auto kEndWait = std::chrono::seconds(2);

}  // namespace

// ---------- Starting ----------

Processor::Processor(ProcessorSettings settings)
    : settings_(std::move(settings)),
      writer_(settings_.output, settings_.before_step),
      consumer_(settings_.brokers, settings_.topic, settings_.group),
      pool_(settings_.parser_threads),
      collector_(settings_.instrument) {
    choose_start();
}

void Processor::choose_start() {
    // Kafka's names can be reused, but its IDs can't. See KafkaIds.
    const KafkaIds ids = kafka_ids(settings_.brokers, settings_.topic, kStartWait);
    writer_.check_source(std::format("cluster: {}\ntopic: {}\ntopic ID: {}\ngroup: {}\n",
                                     ids.cluster, settings_.topic, ids.topic, settings_.group));

    status_.last_saved = writer_.last_offset();
    status_.waiting = consumer_.waiting();
    if (status_.last_saved) {
        // The consumer asked for this when it connected.
        const std::int64_t end = consumer_.next_offset() + consumer_.waiting();
        if (end <= *status_.last_saved) {
            throw std::runtime_error(std::format(
                "{} has messages up to offset {}, but Kafka topic {} already ends before offset "
                "{}. Did Kafka lose data?",
                settings_.output.string(), *status_.last_saved, settings_.topic, end));
        }
        first_new_ = *status_.last_saved + 1;
        replaying_ = true;
        book_was_fine_ = saved_book_is_trusted(settings_.output);
    }

    // We only commit snapshots that are saved. So if Kafka wants to continue after the last
    // saved message, that commit doesn't belong to these files, for example because you chose a
    // new folder. Following it would skip messages, so start at the beginning instead.
    if (consumer_.next_offset() >= first_new_) consumer_.start_at_oldest();
}

// ---------- Reading ----------

std::size_t Processor::step(std::chrono::milliseconds max_wait) {
    check_usable();
    const auto start = Clock::now();
    // Ask for no more than we know is there. Otherwise read_batch() would wait for a full batch
    // while the last few messages are already here. If nothing is there, wait for one.
    const auto known = static_cast<std::size_t>(std::max<std::int64_t>(consumer_.waiting(), 1));
    const std::vector<KafkaMessage> messages =
        consumer_.read_batch(std::min(settings_.read_messages, known), max_wait);
    status_.times.reading += Clock::now() - start;

    if (!messages.empty()) process(messages);

    if (unsaved_since_ && Clock::now() - *unsaved_since_ >= settings_.save_interval) {
        save_rows();
        commit(kCommitWait);
    }
    // Only does something if an earlier commit failed.
    if (Clock::now() >= next_commit_try_) commit(kCommitWait);

    status_.waiting = consumer_.waiting();
    status_.problem = commit_problem_.empty() ? consumer_.problem() : commit_problem_;
    return messages.size();
}

bool Processor::at_end() {
    const std::optional<std::int64_t> end = consumer_.end_offset(kEndWait);
    return end && consumer_.next_offset() >= *end;
}

void Processor::finish(std::chrono::milliseconds max_wait) {
    check_usable();
    save_rows();
    commit(max_wait);
}

void Processor::check_usable() const {
    if (save_failed_) {
        throw std::runtime_error("An earlier batch couldn't be saved. Make a new Processor");
    }
}

// ---------- Processing ----------

void Processor::process(std::span<const KafkaMessage> messages) {
    const auto start = Clock::now();

    // Split each line into its time and its JSON. A damaged line gets empty text, which the
    // parser turns into an error. So every message keeps its own place, and its own offset.
    if (lines_.size() < messages.size()) lines_.resize(messages.size());
    texts_.clear();
    for (std::size_t i = 0; i < messages.size(); ++i) {
        if (!line_to_message(messages[i].line, lines_[i])) {
            lines_[i].arrival_us = 0;
            lines_[i].json.clear();
        }
        texts_.push_back(lines_[i].json);
    }

    // A damaged line gets the time of the message before it. If the very first line is damaged,
    // use the first good one after it. That's the closest we have.
    if (last_arrival_us_ == 0) {
        for (std::size_t i = 0; i < messages.size() && last_arrival_us_ == 0; ++i) {
            last_arrival_us_ = lines_[i].arrival_us;
        }
        if (last_arrival_us_ == 0) last_arrival_us_ = now_unix_us();
    }

    const std::span<const ParsedMessage> parsed = pool_.parse(texts_);
    const auto parsed_at = Clock::now();
    status_.times.parsing += parsed_at - start;

    const auto saving_before = status_.times.saving;
    for (std::size_t i = 0; i < messages.size(); ++i) {
        const bool damaged = lines_[i].arrival_us == 0;
        if (!damaged) last_arrival_us_ = lines_[i].arrival_us;
        if (damaged && messages[i].offset >= first_new_) ++status_.damaged;
        process_one(messages[i].offset, last_arrival_us_, parsed[i]);
    }
    // Saving happens inside this loop, but it's counted separately.
    status_.times.cleaning +=
        (Clock::now() - parsed_at) - (status_.times.saving - saving_before);
}

void Processor::process_one(std::int64_t offset, std::int64_t arrival_us,
                            const ParsedMessage& message) {
    if (!next_offset_) {
        // The first message. Trades from here on come by again, so load only the ones before it.
        if (status_.last_saved) {
            for (const std::int64_t id :
                 newest_trade_ids(settings_.output, offset, Cleaner::kRememberedTrades)) {
                cleaner_.remember_trade(id);
            }
        }
        // It may be before first_new_, but if it's later, everything in between is missing.
        next_offset_ = std::min(offset, first_new_);
    }

    const bool is_new = offset >= first_new_;
    const bool after_hole = offset > *next_offset_;
    // Messages from before first_new_ are saved, so they aren't really missing.
    const std::int64_t missing =
        is_new && after_hole ? offset - std::max(*next_offset_, first_new_) : 0;
    next_offset_ = offset + 1;

    bool book_lost = false;
    if (is_new && replaying_) {
        collector_.finish();  // Throw these rows away: they're already saved.
        replaying_ = false;
        // Kafka may have deleted the snapshot that we needed.
        book_lost = book_was_fine_ && (after_hole || !cleaner_.book_in_sync());
    }

    if (missing > 0 || book_lost) {
        report_missing(offset, missing);
    } else if (after_hole) {
        cleaner_.messages_are_missing();  // Still replaying. We'll see later if it matters.
    }

    const CleanResult& result = cleaner_.process(arrival_us, message);
    collector_.add(offset, message, result, cleaner_);
    if (message.type == MessageType::book && message.book.type == BookUpdate::Type::snapshot &&
        result.outcome == MessageOutcome::accepted) {
        newest_snapshot_ = offset;
    }

    const bool batch_is_full = collector_.messages() >= settings_.save_messages;
    if (!is_new) {
        ++status_.replayed;
        if (batch_is_full) collector_.finish();  // Don't fill the memory with rows we don't need.
        return;
    }
    ++status_.messages;
    status_.price_updates +=
        message.book.asks.size() + message.book.bids.size() + message.trades.size();
    if (!unsaved_since_) unsaved_since_ = Clock::now();
    if (batch_is_full) {
        save_rows();
        commit(kCommitWait);
    }
}

void Processor::report_missing(std::int64_t offset, std::int64_t missing) {
    if (missing > 0) {
        // End the batch before the hole. Then no file name says that we have these messages.
        save_rows();
        status_.missed += static_cast<std::uint64_t>(missing);
        warnings_.push_back(std::format(
            "Kafka deleted {} messages before we could save them (offsets {} to {}). The order "
            "book can't be trusted until the next snapshot. Look for them in the recordings.",
            missing, offset - missing, offset - 1));
    } else {
        warnings_.push_back(std::format(
            "Kafka already deleted the messages that we need to rebuild the order book. No "
            "message is missing, but from offset {} the book can't be trusted until the next "
            "snapshot.",
            offset));
    }
    cleaner_.messages_are_missing();
    collector_.messages_are_missing();
}

// ---------- Saving ----------

void Processor::save_rows() {
    if (replaying_) return;  // Everything we have is already saved.
    const auto start = Clock::now();
    const RowBatch batch = collector_.finish();
    if (batch.empty()) return;

    // If save() throws, nothing below happens: nothing is committed, and save_failed_ stays true.
    save_failed_ = true;
    writer_.save(batch);
    save_failed_ = false;

    ++status_.batches;
    status_.last_saved = writer_.last_offset();
    unsaved_since_.reset();
    // Every message so far is saved now, and so is the newest snapshot.
    saved_snapshot_ = newest_snapshot_;
    status_.times.saving += Clock::now() - start;
}

void Processor::commit(std::chrono::milliseconds max_wait) {
    // Without a snapshot there's no good place to restart, so commit nothing. Then the next
    // start continues at the older commit, or at the oldest message.
    if (is_committed()) return;

    const auto start = Clock::now();
    if (settings_.before_step) {
        settings_.before_step(std::format("commit {}", *saved_snapshot_));
    }
    if (consumer_.commit_restart_at(*saved_snapshot_, max_wait)) {
        status_.restart_point = saved_snapshot_;
        commit_problem_.clear();
    } else {
        commit_problem_ = consumer_.problem();
    }
    next_commit_try_ = Clock::now() + kCommitRetry;
    status_.times.saving += Clock::now() - start;
}
