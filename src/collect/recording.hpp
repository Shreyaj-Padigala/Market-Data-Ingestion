#pragma once

#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>

// A recording is a text file with one message per line:
//   <arrival time in microseconds since 1970 UTC> <raw JSON>
// Example:
//   1798390800123456 {"arg":{"channel":"trades","instId":"XAU-USDT"},"data":[...]}

// One message read back from a recording.
struct RecordedMessage {
    std::int64_t arrival_us = 0;  // When we received it (microseconds since 1970 UTC).
    std::string json;             // The raw message, exactly as BloFin sent it.
};

// The current time in microseconds since 1970 UTC.
std::int64_t now_unix_us();

// These two turn a message into one line of text and back. Recordings and Kafka both use them,
// so a Kafka message always holds exactly the same text as a line in a recording.

// Builds "<arrival time> <raw JSON>", without a line break at the end.
// Throws std::runtime_error if the JSON contains a line break, because then it isn't one line.
std::string message_to_line(std::int64_t arrival_us, std::string_view json);

// Splits a line (without its line break) back into arrival time and JSON.
// Returns false and leaves `out` unchanged if the line is damaged.
bool line_to_message(std::string_view line, RecordedMessage& out);

// Saves messages to a new recording file.
class RecordingWriter {
public:
    // Creates the file (and any missing folders).
    // Throws std::runtime_error if the file already exists or can't be created.
    explicit RecordingWriter(const std::filesystem::path& path);
    ~RecordingWriter();

    // One writer owns one open file, so it can't be copied.
    RecordingWriter(const RecordingWriter&) = delete;
    RecordingWriter& operator=(const RecordingWriter&) = delete;

    // Saves one message as one line, then flushes it so it reaches the OS right away.
    // Throws std::runtime_error if the message can't be saved.
    void write(std::int64_t arrival_us, std::string_view json);

    const std::filesystem::path& path() const { return path_; }

private:
    std::filesystem::path path_;
    std::FILE* file_ = nullptr;
};

// Reads messages back from a recording, in the order they were saved.
class RecordingReader {
public:
    // Throws std::runtime_error if the file can't be opened.
    explicit RecordingReader(const std::filesystem::path& path);

    // Reads the next good message into `out`. Damaged lines are skipped and counted.
    // Returns false when there are no more messages.
    bool next(RecordedMessage& out);

    // How many damaged lines have been skipped so far.
    std::uint64_t skipped_lines() const { return skipped_lines_; }

private:
    std::ifstream in_;
    std::uint64_t skipped_lines_ = 0;
};
