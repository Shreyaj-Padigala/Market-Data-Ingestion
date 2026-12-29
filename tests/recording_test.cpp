#include "collect/recording.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <string>
#include <vector>

#include <gtest/gtest.h>

namespace fs = std::filesystem;

namespace {

// Gives each test its own empty folder, and deletes it afterwards.
class RecordingTest : public ::testing::Test {
protected:
    void SetUp() override {
        const auto* test = ::testing::UnitTest::GetInstance()->current_test_info();
        const std::string name = "mdi_" + std::string(test->name()) + "_" +
                                 std::to_string(now_unix_us());
        folder_ = fs::temp_directory_path() / name;
        ASSERT_TRUE(fs::create_directory(folder_));
    }

    void TearDown() override {
        std::error_code ignored;
        fs::remove_all(folder_, ignored);
    }

    // Creates a file with exactly this text, to imitate damaged recordings.
    fs::path make_file(const std::string& text) {
        const fs::path path = folder_ / "recording.txt";
        std::ofstream(path, std::ios::binary) << text;
        return path;
    }

    fs::path folder_;
};

std::string read_file(const fs::path& path) {
    std::ifstream file(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
}

// Reads every good message from a recording.
std::vector<RecordedMessage> read_all(RecordingReader& reader) {
    std::vector<RecordedMessage> messages;
    RecordedMessage message;
    while (reader.next(message)) messages.push_back(message);
    return messages;
}

}  // namespace

// ---------- Saving ----------

TEST_F(RecordingTest, ReadsBackWhatWasSavedInOrder) {
    const fs::path path = folder_ / "recording.txt";
    {
        RecordingWriter writer(path);
        writer.write(100, R"({"price":"3646.59"})");
        writer.write(200, R"({"text":"spaces are kept"})");
        writer.write(300, "{}");
    }

    RecordingReader reader(path);
    const auto messages = read_all(reader);

    ASSERT_EQ(messages.size(), 3u);
    EXPECT_EQ(messages[0].arrival_us, 100);
    EXPECT_EQ(messages[0].json, R"({"price":"3646.59"})");
    EXPECT_EQ(messages[1].arrival_us, 200);
    EXPECT_EQ(messages[1].json, R"({"text":"spaces are kept"})");
    EXPECT_EQ(messages[2].arrival_us, 300);
    EXPECT_EQ(messages[2].json, "{}");
    EXPECT_EQ(reader.skipped_lines(), 0u);
}

TEST_F(RecordingTest, SavesEachMessageRightAway) {
    const fs::path path = folder_ / "recording.txt";
    RecordingWriter writer(path);
    writer.write(100, "{}");

    // The writer is still open, but the message must already be in the file.
    EXPECT_EQ(read_file(path), "100 {}\n");
}

TEST_F(RecordingTest, NeverOverwritesAnExistingFile) {
    const fs::path path = make_file("100 {}\n");

    EXPECT_THROW(RecordingWriter writer(path), std::runtime_error);
    EXPECT_EQ(read_file(path), "100 {}\n");
}

TEST_F(RecordingTest, CreatesMissingFolders) {
    const fs::path path = folder_ / "data" / "recordings" / "recording.txt";
    RecordingWriter writer(path);

    EXPECT_TRUE(fs::exists(path));
}

TEST_F(RecordingTest, RejectsMessageWithLineBreak) {
    const fs::path path = folder_ / "recording.txt";
    RecordingWriter writer(path);

    EXPECT_THROW(writer.write(100, "{\n}"), std::runtime_error);
    EXPECT_EQ(read_file(path), "");
}

// ---------- Reading damaged files ----------

TEST_F(RecordingTest, SkipsLastLineCutOffByACrash) {
    RecordingReader reader(make_file("100 {\"a\":1}\n200 {\"b\":"));
    const auto messages = read_all(reader);

    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0].arrival_us, 100);
    EXPECT_EQ(reader.skipped_lines(), 1u);
}

TEST_F(RecordingTest, SkipsLastLineMissingOnlyItsLineBreak) {
    RecordingReader reader(make_file("100 {}\n200 {}"));

    EXPECT_EQ(read_all(reader).size(), 1u);
    EXPECT_EQ(reader.skipped_lines(), 1u);
}

TEST_F(RecordingTest, SkipsDamagedLinesAndKeepsReading) {
    RecordingReader reader(make_file(
        "100 {}\n"
        "no time here\n"
        "12x {}\n"
        "-5 {}\n"
        "150 {\"cut\":\n"
        "\n"
        "200 {}\n"));
    const auto messages = read_all(reader);

    ASSERT_EQ(messages.size(), 2u);
    EXPECT_EQ(messages[0].arrival_us, 100);
    EXPECT_EQ(messages[1].arrival_us, 200);
    EXPECT_EQ(reader.skipped_lines(), 5u);
}

TEST_F(RecordingTest, EmptyFileHasNoMessages) {
    RecordingReader reader(make_file(""));

    EXPECT_TRUE(read_all(reader).empty());
    EXPECT_EQ(reader.skipped_lines(), 0u);
}

TEST_F(RecordingTest, MissingFileIsAnError) {
    EXPECT_THROW(RecordingReader reader(folder_ / "missing.txt"), std::runtime_error);
}

// ---------- One message as one line of text (also used by Kafka) ----------

TEST(LineTest, BuildsTimeSpaceJsonWithoutALineBreak) {
    EXPECT_EQ(message_to_line(1798390800123456, R"({"a":1})"), R"(1798390800123456 {"a":1})");
}

TEST(LineTest, RejectsALineBreakInTheJson) {
    EXPECT_THROW(message_to_line(100, "{\n}"), std::runtime_error);
}

TEST(LineTest, SplitsAtTheFirstSpaceOnly) {
    RecordedMessage message;
    ASSERT_TRUE(line_to_message(R"(100 {"text":"two  spaces"})", message));
    EXPECT_EQ(message.arrival_us, 100);
    EXPECT_EQ(message.json, R"({"text":"two  spaces"})");
}

TEST(LineTest, DamagedLinesAreRefusedAndLeaveTheMessageUnchanged) {
    for (const std::string line : {
             "",
             "100",                       // No JSON.
             "100 ",
             "{}",                        // No time.
             " {}",
             "0 {}",                      // Not a real time.
             "-100 {}",
             "+100 {}",
             "10x0 {}",
             "99999999999999999999 {}",   // Too large for 64 bits.
             "100  {}",                   // Two spaces.
             "100 {",                     // Cut off.
             "100 {}\r",                  // A Windows line ending.
         }) {
        RecordedMessage message{42, "before"};
        EXPECT_FALSE(line_to_message(line, message)) << "line: \"" << line << '"';
        EXPECT_EQ(message.arrival_us, 42) << "line: \"" << line << '"';
        EXPECT_EQ(message.json, "before") << "line: \"" << line << '"';
    }
}

TEST_F(RecordingTest, SavesTheSharedLinePlusALineBreak) {
    const fs::path path = folder_ / "recording.txt";
    RecordingWriter writer(path);
    writer.write(100, R"({"a":1})");

    EXPECT_EQ(read_file(path), message_to_line(100, R"({"a":1})") + "\n");
}

// ---------- Real BloFin messages ----------

TEST(SampleMessagesTest, ReadsEveryLine) {
    RecordingReader reader(fs::path(TEST_DATA_DIR) / "sample_messages.txt");
    const auto messages = read_all(reader);

    EXPECT_EQ(messages.size(), 10u);
    EXPECT_EQ(reader.skipped_lines(), 0u);
}

TEST(SampleMessagesTest, SplittingAndBuildingALineGivesTheSameText) {
    std::ifstream file(fs::path(TEST_DATA_DIR) / "sample_messages.txt", std::ios::binary);
    int lines = 0;
    for (std::string line; std::getline(file, line); ++lines) {
        RecordedMessage message;
        ASSERT_TRUE(line_to_message(line, message));
        EXPECT_EQ(message_to_line(message.arrival_us, message.json), line);
    }
    EXPECT_EQ(lines, 10);
}
