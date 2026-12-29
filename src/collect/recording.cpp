#include "collect/recording.hpp"

#include <cerrno>
#include <charconv>
#include <chrono>
#include <stdexcept>
#include <system_error>

namespace {

// Turns a C library error number (errno) into readable text, like "File exists".
std::string error_text(int error_number) {
    return std::error_code(error_number, std::generic_category()).message();
}

}  // namespace

std::int64_t now_unix_us() {
    using namespace std::chrono;
    // In C++20, system_clock counts time since 1970-01-01 UTC.
    return duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
}

// ---------- One message as one line of text ----------

std::string message_to_line(std::int64_t arrival_us, std::string_view json) {
    // A line break inside the message would split it over two lines and damage a recording.
    if (json.find('\n') != std::string_view::npos) {
        throw std::runtime_error("Message contains a line break, so it can't be saved on one line");
    }

    std::string line = std::to_string(arrival_us);
    line += ' ';
    line += json;
    return line;
}

bool line_to_message(std::string_view line, RecordedMessage& out) {
    // The time and the JSON are separated by the first space.
    const auto space = line.find(' ');
    if (space == std::string_view::npos) return false;

    // The time must be a positive whole number, with nothing else mixed in.
    const char* time_begin = line.data();
    const char* time_end = line.data() + space;
    std::int64_t arrival_us = 0;
    const auto [stopped_at, error] = std::from_chars(time_begin, time_end, arrival_us);
    if (error != std::errc{} || stopped_at != time_end || arrival_us <= 0) return false;

    // BloFin messages are JSON objects, so a good one starts with { and ends with }.
    const std::string_view json = line.substr(space + 1);
    if (json.size() < 2 || json.front() != '{' || json.back() != '}') return false;

    out.arrival_us = arrival_us;
    out.json.assign(json);
    return true;
}

// ---------- RecordingWriter ----------

RecordingWriter::RecordingWriter(const std::filesystem::path& path) : path_(path) {
    // Create any missing folders, like data/recordings/. Throws if that fails.
    if (path_.has_parent_path()) {
        std::filesystem::create_directories(path_.parent_path());
    }

    // "wbx" means: write, binary (no newline changes on Windows),
    // and fail if the file already exists, so we never overwrite a recording.
    file_ = std::fopen(path_.string().c_str(), "wbx");
    if (file_ == nullptr) {
        const int error_number = errno;  // Save it before anything else can change it.
        throw std::runtime_error("Can't create recording " + path_.string() + ": " +
                                 error_text(error_number));
    }
}

RecordingWriter::~RecordingWriter() {
    // Every message was already flushed, so closing just releases the file.
    if (file_ != nullptr) std::fclose(file_);
}

void RecordingWriter::write(std::int64_t arrival_us, std::string_view json) {
    // Build the whole line first, so it goes to the file in a single write.
    std::string line = message_to_line(arrival_us, json);
    line += '\n';

    // fflush hands the data to the operating system now, so it survives if our program
    // crashes. (It isn't a guarantee against a power cut; that would need fsync, which is slow.)
    const bool written = std::fwrite(line.data(), 1, line.size(), file_) == line.size();
    if (!written || std::fflush(file_) != 0) {
        const int error_number = errno;
        throw std::runtime_error("Can't write to recording " + path_.string() + ": " +
                                 error_text(error_number));
    }
}

// ---------- RecordingReader ----------

RecordingReader::RecordingReader(const std::filesystem::path& path)
    : in_(path, std::ios::binary) {
    if (!in_) {
        throw std::runtime_error("Can't open recording " + path.string());
    }
}

bool RecordingReader::next(RecordedMessage& out) {
    std::string line;
    while (std::getline(in_, line)) {
        // If getline hit the end of the file before a '\n', the line was never finished,
        // e.g. the program crashed mid-write. Treat it as damaged.
        const bool finished = !in_.eof();

        if (finished && line_to_message(line, out)) return true;
        ++skipped_lines_;  // Damaged: count it and try the next line.
    }
    return false;  // No more lines.
}
