#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <string_view>
#include <vector>

#include "store/row_collector.hpp"

// One Parquet file that was saved.
struct SavedFile {
    TableId table = TableId::quotes;
    std::filesystem::path path;
    std::int64_t rows = 0;
    std::uintmax_t bytes = 0;
};

// Saves batches of rows as Parquet files. Each batch is saved completely, or not at all.
//
// The files in the output folder:
//   quotes/date=2026-12-27/000000000000-000000049999.parquet   (the same for each table)
//   _manifests/000000000000-000000049999.json      This batch is complete.
//   _manifests/000000000000-000000049999.pending   This batch was started. Lists its files.
//   _manifests/lock                                Stops two writers from using one folder.
//   _manifests/source                              Where the messages came from, if we know.
//
// The numbers are the first and last message offset. The zeros in front make the names sort
// in the right order. Pandas ignores names that start with "_" or ".".
//
// How a batch is saved. "Flushed" means that the data is really on the disk (fsync), so it
// survives a power cut:
//   1. Write and flush the .pending file, so we always know which files are ours.
//   2. Write each table to a temporary file (its name starts with "."), and flush it.
//   3. Rename the temporary files to their real names, and flush the folders.
//   4. Write and flush the manifest under a temporary name, then rename it to .json.
//      A rename happens completely or not at all, so this is the moment that the batch counts.
//   5. Delete the .pending file.
//
// If the program stops before the rename in step 4 is done, the next writer deletes the files
// listed in .pending, and the batch must be saved again. After it, the batch is complete.
//
// Works on Linux only. Use each writer from only one thread.
class ParquetWriter {
public:
    // Called just before each change on the disk, with a short description of it.
    // It's for the tests, which use it to stop the program at every possible step.
    using StepHook = std::function<void(std::string_view step)>;

    // Opens the output folder, or creates it. Removes what an unfinished batch left behind,
    // and finds the last complete offset. Outside _manifests, it only deletes files that a
    // writer listed in a .pending file, so your own files are safe.
    // Throws std::runtime_error if the folder can't be used, or another writer is using it.
    explicit ParquetWriter(std::filesystem::path output, StepHook before_step = {});

    // Lets another writer use the folder. Doesn't save or delete anything.
    ~ParquetWriter();

    // One writer owns one output folder, so it can't be copied.
    ParquetWriter(const ParquetWriter&) = delete;
    ParquetWriter& operator=(const ParquetWriter&) = delete;

    // The last offset of the newest complete batch, or std::nullopt if there is none.
    // After a restart, continue with the message after this one.
    std::optional<std::int64_t> last_offset() const { return last_offset_; }

    // Makes sure that this folder only ever holds messages from one source. `source` can be any
    // text that describes it. The first time, the text is saved in the folder. After that, it
    // must be exactly the same. Call this before save().
    // Throws std::runtime_error if the text is different, or if the folder already has batches
    // but no source, because then we can't know where they came from. Nothing changes then.
    void check_source(std::string_view source);

    // The leftover files that the constructor deleted.
    const std::vector<std::filesystem::path>& removed_files() const { return removed_files_; }

    // Saves one batch. When this returns, the batch is complete and safely on the disk.
    // Returns the files it made: one for each table in each part, even for tables without
    // rows. An empty batch saves nothing.
    //
    // Throws std::invalid_argument if the batch doesn't start after last_offset(), because
    // those messages are already saved. Nothing changes on the disk then.
    //
    // Throws std::runtime_error if anything can't be written, for example because the disk is
    // full. After that, this writer refuses to save more. Make a new one: it cleans up, and its
    // last_offset() says whether the batch still has to be saved.
    std::vector<SavedFile> save(const RowBatch& batch);

private:
    // Finishes or undoes each batch that has a .pending file.
    void clean_up_unfinished();

    // Sets last_offset_ from the names of the manifests.
    void find_last_offset();

    // Does the work of save(), after it has checked the batch.
    std::vector<SavedFile> save_files(const RowBatch& batch);

    std::filesystem::path output_;
    std::filesystem::path manifests_;  // <output>/_manifests
    StepHook before_step_;  // Never empty. Without a hook, it's a function that does nothing.

    int lock_file_ = -1;  // Linux's number for the open lock file. -1 means it isn't open.
    std::optional<std::int64_t> last_offset_;
    std::vector<std::filesystem::path> removed_files_;
    bool failed_ = false;  // True after a failed save.
};
