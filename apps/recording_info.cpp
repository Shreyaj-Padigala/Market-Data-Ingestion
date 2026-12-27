#include <cstdint>
#include <exception>
#include <filesystem>
#include <format>
#include <iostream>

#include "collect/recording.hpp"

// Reads a recording and prints a short summary of it.
// Usage: recording_info <recording file>
int main(int argc, char* argv[]) {
    if (argc != 2) {
        std::cerr << "Usage: recording_info <recording file>\n";
        return 1;
    }
    const std::filesystem::path path = argv[1];

    try {
        RecordingReader reader(path);

        // Go through every good message once, keeping running totals.
        std::uint64_t count = 0;
        std::uint64_t total_json_bytes = 0;
        std::int64_t first_us = 0;
        std::int64_t last_us = 0;

        RecordedMessage message;
        while (reader.next(message)) {
            if (count == 0) first_us = message.arrival_us;
            last_us = message.arrival_us;
            total_json_bytes += message.json.size();
            ++count;
        }

        // Duration is the time from the first message to the last one.
        const double duration_s = static_cast<double>(last_us - first_us) / 1'000'000.0;
        const double avg_bytes = count > 0 ? static_cast<double>(total_json_bytes) / count : 0.0;
        const double per_second = duration_s > 0 ? count / duration_s : 0.0;

        std::cout << "File:             " << path.string() << '\n';
        std::cout << "File size:        " << std::filesystem::file_size(path) << " bytes\n";
        std::cout << "Messages:         " << count << '\n';
        std::cout << "Skipped lines:    " << reader.skipped_lines() << '\n';
        std::cout << std::format("Duration:         {:.3f} s\n", duration_s);
        std::cout << std::format("Average size:     {:.1f} bytes of JSON per message\n", avg_bytes);
        std::cout << std::format("Messages/second:  {:.2f}\n", per_second);
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
    return 0;
}
