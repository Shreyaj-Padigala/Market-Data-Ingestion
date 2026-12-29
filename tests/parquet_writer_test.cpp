#include "store/parquet_writer.hpp"

#include <algorithm>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <sys/resource.h>  // setrlimit()
#include <sys/wait.h>      // waitpid()
#include <unistd.h>        // fork()

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <gtest/gtest.h>
#include <parquet/arrow/reader.h>
#include <parquet/file_reader.h>

#include "collect/recording.hpp"  // For now_unix_us().

namespace fs = std::filesystem;

namespace {

constexpr std::int64_t kMidnight = 1'798'416'000'000'000;  // 2026-12-28 00:00:00 UTC.

// Makes a batch of 5 messages that crosses midnight, starting at offset `first`:
//   first part:  a snapshot and an update
//   second part: a trade, a message without rows, and a parse error
RowBatch make_batch(std::int64_t first) {
    Cleaner cleaner;
    RowCollector collector("XAU-USDT");
    std::int64_t offset = first;
    std::int64_t arrival_us = kMidnight - 2;
    const auto add = [&](const ParsedMessage& message) {
        const CleanResult& result = cleaner.process(arrival_us++, message);
        collector.add(offset++, message, result, cleaner);
    };

    ParsedMessage snapshot;
    snapshot.type = MessageType::book;
    snapshot.book = {BookUpdate::Type::snapshot, 1000, 10, 0, {{364680, 7}, {364700, 8}},
                     {{364659, 5}}};
    add(snapshot);

    ParsedMessage update;
    update.type = MessageType::book;
    update.book = {BookUpdate::Type::update, 1001, 11, 10, {{364680, 0}, {364700, 0}}, {}};
    add(update);  // Nobody sells anymore, so this quote has nulls.

    ParsedMessage trades;
    trades.type = MessageType::trades;
    trades.trades = {{first + 1, 364680, 3, Side::sell, 1002}};
    add(trades);

    ParsedMessage ignored;
    ignored.type = MessageType::ignored;
    add(ignored);
    add(ParsedMessage{});  // A parse error, because that's the default type.
    return collector.finish();
}
constexpr std::int64_t kBatchMessages = 5;

// ---------- Looking at the disk ----------

std::string read_file(const fs::path& path) {
    std::ifstream file(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
}

void make_file(const fs::path& path, const std::string& text) {
    fs::create_directories(path.parent_path());
    std::ofstream(path, std::ios::binary) << text;
}

// Every file in a folder: its path and everything in it. Two equal results mean that the
// folders hold exactly the same files.
std::map<std::string, std::string> all_files(const fs::path& folder) {
    std::map<std::string, std::string> files;
    for (const auto& entry : fs::recursive_directory_iterator(folder)) {
        if (entry.is_regular_file()) {
            files[entry.path().lexically_relative(folder).string()] = read_file(entry.path());
        }
    }
    return files;
}

std::unique_ptr<parquet::arrow::FileReader> open_parquet(const fs::path& path) {
    const auto file = arrow::io::ReadableFile::Open(path.string()).ValueOrDie();
    return parquet::arrow::OpenFile(file, arrow::default_memory_pool()).ValueOrDie();
}

// ---------- Stopping the program ----------

constexpr int kStopped = 42;

// Runs `work` in a copy of this program (a child process), and returns its exit code.
int run_in_child(const std::function<void()>& work) {
    const pid_t child = fork();
    if (child == 0) {
        try {
            work();
        } catch (...) {
            _exit(1);
        }
        _exit(0);
    }
    int status = 0;
    waitpid(child, &status, 0);
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

// A hook that ends the program just before step number `stop_at`. _exit() stops at once,
// without destructors or cleaning up, like a crash.
ParquetWriter::StepHook stop_before(std::size_t stop_at) {
    return [stop_at, step = std::size_t{0}](std::string_view) mutable {
        if (step++ == stop_at) _exit(kStopped);
    };
}

// Gives each test its own empty folder, and deletes it afterwards.
class ParquetWriterTest : public ::testing::Test {
protected:
    void SetUp() override {
        const auto* test = ::testing::UnitTest::GetInstance()->current_test_info();
        folder_ = fs::temp_directory_path() /
                  ("mdi_" + std::string(test->name()) + "_" + std::to_string(now_unix_us()));
        ASSERT_TRUE(fs::create_directory(folder_));
        output_ = folder_ / "output";
    }

    void TearDown() override {
        std::error_code ignored;
        fs::remove_all(folder_, ignored);
    }

    // Saves the first batch to a new folder, and the second one too if you want.
    void save_batches(const fs::path& output, bool second) {
        ParquetWriter writer(output);
        writer.save(first_);
        if (second) writer.save(second_);
    }

    // The steps of saving the second batch.
    std::vector<std::string> steps_of_second_save() {
        const fs::path output = folder_ / "steps";
        save_batches(output, false);
        std::vector<std::string> steps;
        ParquetWriter writer(output,
                             [&](std::string_view step) { steps.emplace_back(step); });
        writer.save(second_);
        return steps;
    }

    fs::path folder_;
    fs::path output_;
    const RowBatch first_ = make_batch(0);
    const RowBatch second_ = make_batch(kBatchMessages);
};

// The number of the step that makes the batch complete: giving the manifest its real name.
std::size_t manifest_step(const std::vector<std::string>& steps) {
    const auto found = std::find_if(steps.begin(), steps.end(), [](const std::string& step) {
        return step.starts_with("rename") && step.ends_with(".json.tmp");
    });
    if (found == steps.end()) throw std::runtime_error("No step renames the manifest");
    return static_cast<std::size_t>(found - steps.begin());
}

}  // namespace

// ---------- Saving and reading back ----------

TEST_F(ParquetWriterTest, SavedRowsReadBackExactly) {
    ParquetWriter writer(output_);
    const std::vector<SavedFile> files = writer.save(first_);
    ASSERT_EQ(files.size(), 2 * kTables);  // Two days, and every table in each.

    std::size_t next = 0;
    for (const BatchPart& part : first_.parts) {
        for (std::size_t i = 0; i < kTables; ++i, ++next) {
            const SavedFile& file = files[next];
            SCOPED_TRACE(file.path.string());  // Printed if one of the checks below fails.
            const arrow::Table& original = part.table(file.table);
            EXPECT_EQ(file.rows, original.num_rows());
            EXPECT_EQ(file.bytes, fs::file_size(file.path));

            const auto reader = open_parquet(file.path);
            const auto loaded = reader->ReadTable().ValueOrDie();
            // The same column names, types, values and nulls.
            EXPECT_TRUE(loaded->Equals(original)) << loaded->ToString();

            // The notes, like the instrument and the units.
            const auto notes = original.schema()->metadata();
            const auto loaded_notes = loaded->schema()->metadata();
            ASSERT_NE(loaded_notes, nullptr);
            for (std::int64_t n = 0; n < notes->size(); ++n) {
                EXPECT_EQ(loaded_notes->Get(notes->key(n)).ValueOr("missing"), notes->value(n));
            }
        }
    }
}

TEST_F(ParquetWriterTest, PricesReadBackAsTheRightDoubles) {
    ParquetWriter writer(output_);
    for (const SavedFile& file : writer.save(first_)) {
        if (file.table != TableId::book_levels || file.rows == 0) continue;
        const auto table = open_parquet(file.path)->ReadTable().ValueOrDie();
        const auto column = table->GetColumnByName("price")->chunk(0);
        const auto& prices = dynamic_cast<const arrow::DoubleArray&>(*column);
        ASSERT_EQ(prices.length(), 5);
        EXPECT_EQ(prices.Value(0), 3646.59);
        EXPECT_EQ(prices.Value(1), 3646.8);
        EXPECT_EQ(prices.Value(2), 3647.0);
        return;
    }
    FAIL() << "No book_levels were saved";
}

TEST_F(ParquetWriterTest, UsesZstd) {
    ParquetWriter writer(output_);
    int columns = 0;
    for (const SavedFile& file : writer.save(first_)) {
        const auto metadata = open_parquet(file.path)->parquet_reader()->metadata();
        for (int group = 0; group < metadata->num_row_groups(); ++group) {
            for (int column = 0; column < metadata->num_columns(); ++column, ++columns) {
                EXPECT_EQ(metadata->RowGroup(group)->ColumnChunk(column)->compression(),
                          parquet::Compression::ZSTD);
            }
        }
    }
    EXPECT_GT(columns, 0);
}

TEST_F(ParquetWriterTest, ABatchAcrossMidnightHasTheRightFilesAndOneManifest) {
    save_batches(output_, false);
    std::set<std::string> expected = {"_manifests/lock",
                                      "_manifests/000000000000-000000000004.json"};
    for (const std::string table : {"quotes", "trades", "book_levels", "events"}) {
        expected.insert(table + "/date=2026-12-27/000000000000-000000000001.parquet");
        expected.insert(table + "/date=2026-12-28/000000000002-000000000004.parquet");
    }
    std::set<std::string> found;
    for (const auto& [path, content] : all_files(output_)) found.insert(path);
    EXPECT_EQ(found, expected);
}

TEST_F(ParquetWriterTest, AnEmptyBatchSavesNothing) {
    ParquetWriter writer(output_);
    EXPECT_TRUE(writer.save(RowBatch{}).empty());
    EXPECT_EQ(writer.last_offset(), std::nullopt);
    EXPECT_EQ(all_files(output_).size(), 1u);  // Only the lock.
}

// ---------- Continuing, and never overwriting ----------

TEST_F(ParquetWriterTest, ANewWriterFindsTheLastCompleteOffset) {
    {
        ParquetWriter writer(output_);
        EXPECT_EQ(writer.last_offset(), std::nullopt);
        writer.save(first_);
        EXPECT_EQ(writer.last_offset(), 4);
        writer.save(second_);
        EXPECT_EQ(writer.last_offset(), 9);
    }
    const ParquetWriter writer(output_);
    EXPECT_EQ(writer.last_offset(), 9);
    EXPECT_TRUE(writer.removed_files().empty());
}

TEST_F(ParquetWriterTest, RefusesABatchThatIsAlreadySaved) {
    save_batches(output_, true);
    const auto before = all_files(output_);
    ParquetWriter writer(output_);
    EXPECT_THROW(writer.save(first_), std::invalid_argument);
    EXPECT_THROW(writer.save(second_), std::invalid_argument);
    EXPECT_THROW(writer.save(make_batch(9)), std::invalid_argument);  // Only offset 9 is double.
    EXPECT_EQ(all_files(output_), before);

    writer.save(make_batch(10));  // A refused batch doesn't break the writer.
    EXPECT_EQ(writer.last_offset(), 14);
}

TEST_F(ParquetWriterTest, OnlyOneWriterCanUseAFolder) {
    {
        const ParquetWriter writer(output_);
        EXPECT_THROW(ParquetWriter{output_}, std::runtime_error);
    }
    EXPECT_NO_THROW(ParquetWriter{output_});  // The first one is gone.
}

TEST_F(ParquetWriterTest, DoesntTouchAnUnknownFileWithTheSameName) {
    const std::string name = "trades/date=2026-12-28/000000000002-000000000004.parquet";
    make_file(output_ / name, "not ours");
    {
        ParquetWriter writer(output_);
        EXPECT_THROW(writer.save(first_), std::runtime_error);
    }
    const ParquetWriter writer(output_);  // Its clean-up must leave the file alone too.
    EXPECT_EQ(writer.last_offset(), std::nullopt);
    EXPECT_EQ(all_files(output_), (std::map<std::string, std::string>{
                                      {name, "not ours"}, {"_manifests/lock", ""}}));
}

// ---------- Crashes ----------

// Stops the program before every single step of saving a batch. Afterwards, the batch must be
// either completely there or completely gone, and saving it again must work.
TEST_F(ParquetWriterTest, ACrashAtAnyStepLeavesACompleteBatchOrNone) {
    const std::vector<std::string> steps = steps_of_second_save();
    const std::size_t complete_after = manifest_step(steps);
    ASSERT_GT(steps.size(), 40u);  // 8 files need at least this many.

    save_batches(folder_ / "one", false);
    save_batches(folder_ / "two", true);
    auto one_batch = all_files(folder_ / "one");
    auto two_batches = all_files(folder_ / "two");
    // Someone else's file, which must survive everything.
    one_batch["quotes/date=2026-12-27/mine.parquet"] = "mine";
    two_batches["quotes/date=2026-12-27/mine.parquet"] = "mine";

    for (std::size_t i = 0; i < steps.size(); ++i) {
        SCOPED_TRACE("Stopped before: " + steps[i]);
        const fs::path output = folder_ / ("crash" + std::to_string(i));
        fs::copy(folder_ / "one", output, fs::copy_options::recursive);
        make_file(output / "quotes/date=2026-12-27/mine.parquet", "mine");

        ASSERT_EQ(run_in_child([&] {
                      ParquetWriter writer(output, stop_before(i));
                      writer.save(second_);
                  }),
                  kStopped);

        ParquetWriter writer(output);  // Cleans up.
        if (i > complete_after) {
            EXPECT_EQ(writer.last_offset(), 9);
            EXPECT_EQ(all_files(output), two_batches);
        } else {
            EXPECT_EQ(writer.last_offset(), 4);
            EXPECT_EQ(all_files(output), one_batch);
            writer.save(second_);
            EXPECT_EQ(all_files(output), two_batches);
        }
        fs::remove_all(output);
    }
}

// The clean-up can crash too. Then the next one must finish the job.
TEST_F(ParquetWriterTest, ACrashWhileCleaningUpIsHarmless) {
    const std::size_t complete_after = manifest_step(steps_of_second_save());
    save_batches(folder_ / "one", false);
    const auto one_batch = all_files(folder_ / "one");

    // The worst moment: every file has its real name, but there's no manifest yet.
    fs::copy(folder_ / "one", folder_ / "crashed", fs::copy_options::recursive);
    ASSERT_EQ(run_in_child([&] {
                  ParquetWriter writer(folder_ / "crashed", stop_before(complete_after));
                  writer.save(second_);
              }),
              kStopped);

    std::size_t crashes = 0;
    while (true) {
        const fs::path output = folder_ / ("again" + std::to_string(crashes));
        fs::copy(folder_ / "crashed", output, fs::copy_options::recursive);
        const int exit_code =
            run_in_child([&] { ParquetWriter writer(output, stop_before(crashes)); });

        const ParquetWriter writer(output);
        EXPECT_EQ(writer.last_offset(), 4);
        EXPECT_EQ(all_files(output), one_batch);
        if (exit_code != kStopped) {
            EXPECT_EQ(exit_code, 0);
            break;  // The clean-up has no more steps, so it wasn't stopped.
        }
        ++crashes;
    }
    EXPECT_EQ(crashes, 10u);  // 8 tables' files, the manifest's temporary file and the list.
}

TEST_F(ParquetWriterTest, ADamagedListDeletesNothing) {
    save_batches(output_, false);
    make_file(folder_ / "outside.parquet", "important");
    for (const std::string line :
         {"../outside.parquet", "/etc/passwd", "quotes", "_manifests/lock/x",
          "other/date=2026-12-27/000000000005-000000000009.parquet",
          "quotes/date=2026-12-27/notes.parquet"}) {
        SCOPED_TRACE(line);
        make_file(output_ / "_manifests/000000000005-000000000009.pending", line + "\n");
        const auto before = all_files(folder_);
        EXPECT_THROW(ParquetWriter{output_}, std::runtime_error);
        EXPECT_EQ(all_files(folder_), before);
    }
}

// ---------- Where the messages came from ----------

TEST_F(ParquetWriterTest, RemembersItsSourceAndRefusesAnother) {
    {
        ParquetWriter writer(output_);
        writer.check_source("topic: a\n");
        writer.save(first_);
    }
    const auto before = all_files(output_);
    EXPECT_EQ(before.at("_manifests/source"), "topic: a\n");

    ParquetWriter writer(output_);
    EXPECT_NO_THROW(writer.check_source("topic: a\n"));
    try {
        writer.check_source("topic: b\n");
        ADD_FAILURE() << "It accepted another source";
    } catch (const std::runtime_error& e) {
        // The message must show both, so you can see what's different.
        const std::string text = e.what();
        EXPECT_NE(text.find("topic: a"), std::string::npos) << text;
        EXPECT_NE(text.find("topic: b"), std::string::npos) << text;
    }
    EXPECT_EQ(all_files(output_), before);
}

TEST_F(ParquetWriterTest, RefusesDataWithoutASource) {
    save_batches(output_, false);
    const auto before = all_files(output_);
    ParquetWriter writer(output_);
    EXPECT_THROW(writer.check_source("topic: a\n"), std::runtime_error);
    EXPECT_EQ(all_files(output_), before);
}

TEST_F(ParquetWriterTest, ACrashWhileSavingTheSourceIsHarmless) {
    std::size_t crashes = 0;
    while (true) {
        const fs::path output = folder_ / ("source" + std::to_string(crashes));
        fs::create_directories(output / "_manifests");
        const int exit_code = run_in_child([&] {
            ParquetWriter writer(output, stop_before(crashes));
            writer.check_source("topic: a\n");
        });

        ParquetWriter writer(output);
        EXPECT_NO_THROW(writer.check_source("topic: a\n"));
        EXPECT_EQ(all_files(output), (std::map<std::string, std::string>{
                                         {"_manifests/lock", ""},
                                         {"_manifests/source", "topic: a\n"}}));
        if (exit_code != kStopped) {
            EXPECT_EQ(exit_code, 0);
            break;  // It finished before the stop.
        }
        ++crashes;
    }
    EXPECT_EQ(crashes, 5u);  // Create, write, flush, rename, and flush the folder.
}

// ---------- Failed writes ----------

// Like the crash test, but each step fails with an error, and the program keeps running.
TEST_F(ParquetWriterTest, AfterAnErrorTheWriterStopsAndANewOneCleansUp) {
    const std::vector<std::string> steps = steps_of_second_save();
    const std::size_t complete_after = manifest_step(steps);
    save_batches(folder_ / "one", false);
    const auto one_batch = all_files(folder_ / "one");

    for (std::size_t i = 0; i < steps.size(); ++i) {
        SCOPED_TRACE("Error at: " + steps[i]);
        const fs::path output = folder_ / ("error" + std::to_string(i));
        fs::copy(folder_ / "one", output, fs::copy_options::recursive);
        {
            ParquetWriter writer(output, [i, step = std::size_t{0}](std::string_view) mutable {
                if (step++ == i) throw std::runtime_error("Disk error");
            });
            EXPECT_THROW(writer.save(second_), std::runtime_error);
            EXPECT_THROW(writer.save(second_), std::runtime_error);  // It refuses to go on.
        }
        const ParquetWriter writer(output);
        EXPECT_EQ(writer.last_offset(), i > complete_after ? 9 : 4);
        if (i <= complete_after) {
            EXPECT_EQ(all_files(output), one_batch);
        }
        fs::remove_all(output);
    }
}

// A real failed write. We can't fill the disk in a test, but Linux can limit how large this
// program's files may get, and then a write fails halfway in the same way.
TEST_F(ParquetWriterTest, ReportsAWriteThatFailsHalfway) {
    save_batches(output_, false);
    const auto before = all_files(output_);

    // In a child process, so the limit doesn't affect the other tests.
    const int exit_code = run_in_child([&] {
        std::signal(SIGXFSZ, SIG_IGN);  // Give us an error instead of ending the program.
        const rlimit limit{1000, 1000};  // Bytes. Every Parquet file is larger.
        if (setrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(2);

        ParquetWriter writer(output_);
        try {
            writer.save(second_);
        } catch (const std::runtime_error& e) {
            // The message must say which file, and Linux's reason.
            const std::string text = e.what();
            const bool clear = text.find(".parquet") != std::string::npos &&
                               text.find("File too large") != std::string::npos;
            _exit(clear && writer.last_offset() == 4 ? kStopped : 3);
        }
    });
    EXPECT_EQ(exit_code, kStopped);

    ParquetWriter writer(output_);
    EXPECT_FALSE(writer.removed_files().empty());
    EXPECT_EQ(all_files(output_), before);
    EXPECT_NO_THROW(writer.save(second_));
}
