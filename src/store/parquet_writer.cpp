#include "store/parquet_writer.hpp"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <format>
#include <fstream>
#include <iterator>
#include <set>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

#include <fcntl.h>     // open()
#include <sys/file.h>  // flock()
#include <unistd.h>    // write(), fsync(), close()

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>

namespace fs = std::filesystem;

namespace {

using StepHook = ParquetWriter::StepHook;

// ---------- Errors ----------

// Throws an error with Linux's reason, like "No space left on device".
[[noreturn]] void fail(std::string_view action, const fs::path& path, int error_number) {
    throw std::runtime_error(std::format("Can't {} {}: {}", action, path.string(),
                                         std::generic_category().message(error_number)));
}

// The same for Arrow and Parquet, which return a Status instead of using errno.
void check(const arrow::Status& status, std::string_view action, const fs::path& path) {
    if (!status.ok()) {
        throw std::runtime_error(
            std::format("Can't {} {}: {}", action, path.string(), status.ToString()));
    }
}

// ---------- File names ----------

// The first and last offset, as in the file names: "000000000000-000000049999".
std::string range_text(std::int64_t first, std::int64_t last) {
    return std::format("{:012}-{:012}", first, last);
}

// Reads that text back, and returns the last offset.
// Returns std::nullopt if it isn't exactly what range_text() would write.
std::optional<std::int64_t> last_offset_in(std::string_view range) {
    const auto dash = range.find('-');
    if (dash == std::string_view::npos) return std::nullopt;

    const auto read = [](std::string_view text) -> std::optional<std::int64_t> {
        std::int64_t value = 0;
        const char* end = text.data() + text.size();
        const auto [stopped_at, error] = std::from_chars(text.data(), end, value);
        if (error != std::errc{} || stopped_at != end) return std::nullopt;
        return value;
    };
    const auto first = read(range.substr(0, dash));
    const auto last = read(range.substr(dash + 1));
    if (!first || !last || range_text(*first, *last) != range) return std::nullopt;
    return last;
}

// If `name` is a range followed by `ending`, returns the range. Otherwise returns empty text.
std::string_view range_before(std::string_view name, std::string_view ending) {
    if (!name.ends_with(ending)) return {};
    name.remove_suffix(ending.size());
    return last_offset_in(name) ? name : std::string_view{};
}

// "quotes/x.parquet" -> "quotes/.x.parquet.tmp"
fs::path temporary_path(const fs::path& path) {
    return path.parent_path() / ("." + path.filename().string() + ".tmp");
}

// True if `path` looks like <table>/date=<day>/<range>.parquet. We check this before we delete
// anything, so a damaged .pending file can never make us delete something else.
bool is_table_file(const fs::path& path) {
    const std::vector<fs::path> pieces(path.begin(), path.end());
    if (pieces.size() != 3) return false;

    bool known_table = false;
    for (std::size_t i = 0; i < kTables; ++i) {
        if (pieces[0] == name(static_cast<TableId>(i))) known_table = true;
    }
    return known_table && pieces[1].string().starts_with("date=") &&
           !range_before(pieces[2].string(), ".parquet").empty();
}

// ---------- Safe changes on the disk ----------

// Waits until everything in an open file is really on the disk.
void flush(int file, const fs::path& path) {
    if (::fsync(file) != 0) fail("flush", path, errno);
}

// The same for a folder. A folder is a list of names, so this makes new, renamed and deleted
// names permanent.
void flush_folder(const fs::path& folder) {
    const int file = ::open(folder.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (file < 0) fail("open folder", folder, errno);
    const int result = ::fsync(file);
    const int error_number = errno;  // Save it, because close() can change it.
    ::close(file);
    if (result != 0) fail("flush folder", folder, error_number);
}

// Creates a folder, and the folders above it, if they don't exist yet.
void make_folder(const fs::path& folder, const StepHook& before_step) {
    if (fs::is_directory(folder)) return;
    make_folder(folder.parent_path(), before_step);
    before_step("create folder " + folder.string());
    fs::create_directory(folder);
    flush_folder(folder.parent_path());
}

// Creates a file, and returns its number. O_EXCL makes this fail if the file already exists,
// so it can never overwrite one.
int create_file(const fs::path& path, const StepHook& before_step) {
    before_step("create " + path.string());
    const int file = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (file < 0) fail("create", path, errno);
    return file;
}

void rename_file(const fs::path& from, const fs::path& to, const StepHook& before_step) {
    before_step("rename " + from.string());
    fs::rename(from, to);  // Throws if it fails.
}

// Saves a small text file completely or not at all: writes a temporary file, then renames it.
void save_text(const fs::path& path, std::string_view text, const StepHook& before_step) {
    const fs::path temporary = path.string() + ".tmp";
    const int file = create_file(temporary, before_step);
    try {
        before_step("write " + temporary.string());
        while (!text.empty()) {
            // write() may save only a part, so repeat it with the rest.
            const auto written = ::write(file, text.data(), text.size());
            if (written < 0 && errno == EINTR) continue;  // Interrupted, not broken.
            if (written < 0) fail("write", temporary, errno);
            text.remove_prefix(static_cast<std::size_t>(written));
        }
        before_step("flush " + temporary.string());
        flush(file, temporary);
    } catch (...) {
        ::close(file);
        throw;
    }
    if (::close(file) != 0) fail("close", temporary, errno);

    rename_file(temporary, path, before_step);
    before_step("flush the folder of " + path.string());
    flush_folder(path.parent_path());
}

// Writes one table to a new Parquet file, flushes it, and returns its size in bytes.
std::uintmax_t write_parquet(const arrow::Table& table, const fs::path& path,
                             const StepHook& before_step) {
    const int file = create_file(path, before_step);
    auto opened = arrow::io::FileOutputStream::Open(file);
    if (!opened.ok()) ::close(file);
    check(opened.status(), "open", path);
    const auto output = *opened;  // From here, Arrow closes the file, also after an error.

    const auto settings =
        parquet::WriterProperties::Builder().compression(parquet::Compression::ZSTD)->build();
    // Also saves Arrow's own description of the columns, so they read back exactly the same.
    const auto arrow_settings = parquet::ArrowWriterProperties::Builder().store_schema()->build();

    before_step("write " + path.string());
    check(parquet::arrow::WriteTable(table, arrow::default_memory_pool(), output,
                                     parquet::DEFAULT_MAX_ROW_GROUP_LENGTH, settings,
                                     arrow_settings),
          "write", path);

    before_step("flush " + path.string());
    flush(output->file_descriptor(), path);
    check(output->Close(), "close", path);
    return fs::file_size(path);
}

// ---------- The manifest ----------

// Needs no escaping, because our paths only hold letters, digits and the characters _ = - . /
std::string manifest_text(const RowBatch& batch, const std::vector<SavedFile>& files,
                          const fs::path& output) {
    std::string text = std::format("{{\n  \"first_offset\": {},\n  \"last_offset\": {},\n"
                                   "  \"files\": [\n",
                                   batch.first_offset(), batch.last_offset());
    for (std::size_t i = 0; i < files.size(); ++i) {
        const SavedFile& file = files[i];
        text += std::format("    {{\"table\": \"{}\", \"path\": \"{}\", \"rows\": {}, "
                            "\"bytes\": {}}}{}\n",
                            name(file.table), file.path.lexically_relative(output).string(),
                            file.rows, file.bytes, i + 1 < files.size() ? "," : "");
    }
    return text + "  ]\n}\n";
}

}  // namespace

// ---------- Opening the folder ----------

ParquetWriter::ParquetWriter(fs::path output, StepHook before_step)
    : output_(fs::absolute(output).lexically_normal()),
      manifests_(output_ / "_manifests"),
      before_step_(before_step ? std::move(before_step) : [](std::string_view) {}) {
    make_folder(manifests_, before_step_);

    // Linux gives this lock to one writer at a time, and takes it back when the program ends,
    // even after a crash. The lock file itself stays, and is always empty.
    const fs::path lock = manifests_ / "lock";
    lock_file_ = ::open(lock.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (lock_file_ < 0) fail("open", lock, errno);

    // If a constructor throws, the destructor doesn't run, so we must close the file here.
    try {
        if (::flock(lock_file_, LOCK_EX | LOCK_NB) != 0) {
            if (errno != EWOULDBLOCK) fail("lock", lock, errno);
            throw std::runtime_error("Another writer is already using " + output_.string());
        }
        clean_up_unfinished();
        find_last_offset();
    } catch (...) {
        ::close(lock_file_);
        throw;
    }
}

ParquetWriter::~ParquetWriter() { ::close(lock_file_); }  // Closing also unlocks it.

void ParquetWriter::clean_up_unfinished() {
    const auto remove = [&](const fs::path& path) {
        if (!fs::exists(path)) return;
        before_step_("delete " + path.string());
        fs::remove(path);
        removed_files_.push_back(path);
    };

    // Make the list first, because we're going to change the folder.
    std::vector<fs::path> entries;
    for (const auto& entry : fs::directory_iterator(manifests_)) entries.push_back(entry.path());

    for (const fs::path& entry : entries) {
        const std::string file_name = entry.filename().string();

        // A list, manifest or source that never got its real name.
        if (file_name == "source.tmp" || !range_before(file_name, ".pending.tmp").empty() ||
            !range_before(file_name, ".json.tmp").empty()) {
            remove(entry);
            continue;
        }

        const std::string_view range = range_before(file_name, ".pending");
        if (range.empty()) continue;  // Not a list of ours.

        // Without a manifest, the batch isn't complete, so delete its files.
        if (!fs::exists(manifests_ / (std::string(range) + ".json"))) {
            std::ifstream list(entry);
            std::vector<fs::path> files;
            for (std::string line; std::getline(list, line);) {
                if (!is_table_file(line)) {
                    throw std::runtime_error("Unexpected line in " + entry.string() + ": " + line);
                }
                files.push_back(output_ / line);
            }
            if (!list.eof()) throw std::runtime_error("Can't read " + entry.string());

            std::set<fs::path> folders;
            for (const fs::path& file : files) {
                remove(temporary_path(file));
                remove(file);
                if (fs::is_directory(file.parent_path())) folders.insert(file.parent_path());
            }
            // Make this permanent before we delete the list. Otherwise a power cut could bring
            // the files back without the list that says they're ours.
            for (const fs::path& folder : folders) flush_folder(folder);
        }
        remove(entry);
    }
    flush_folder(manifests_);
}

void ParquetWriter::find_last_offset() {
    for (const auto& entry : fs::directory_iterator(manifests_)) {
        const std::string file_name = entry.path().filename().string();
        const std::string_view range = range_before(file_name, ".json");
        if (range.empty()) continue;
        const std::int64_t last = *last_offset_in(range);
        last_offset_ = std::max(last_offset_.value_or(last), last);
    }
}

void ParquetWriter::check_source(std::string_view source) {
    const fs::path path = manifests_ / "source";
    if (!fs::exists(path)) {
        if (last_offset_) {
            throw std::runtime_error(std::format(
                "{} already holds data, but doesn't say where it came from. Use another folder",
                output_.string()));
        }
        save_text(path, source, before_step_);
        return;
    }

    std::ifstream file(path, std::ios::binary);
    const std::string saved{std::istreambuf_iterator<char>(file), {}};
    if (!file) throw std::runtime_error("Can't read " + path.string());
    if (saved != source) {
        throw std::runtime_error(std::format(
            "{} holds data from another source, so nothing was saved.\nThe folder has:\n{}\n"
            "But now we have:\n{}",
            output_.string(), saved, source));
    }
}

// ---------- Saving a batch ----------

std::vector<SavedFile> ParquetWriter::save(const RowBatch& batch) {
    if (failed_) {
        throw std::runtime_error("An earlier batch couldn't be saved. Make a new ParquetWriter "
                                 "to clean up first");
    }
    if (batch.empty()) return {};
    if (last_offset_ && batch.first_offset() <= *last_offset_) {
        throw std::invalid_argument(
            std::format("The batch starts at offset {}, but everything up to {} is already saved",
                        batch.first_offset(), *last_offset_));
    }

    // If save_files() throws, the last two lines don't run, so failed_ stays true.
    failed_ = true;
    std::vector<SavedFile> files = save_files(batch);
    last_offset_ = batch.last_offset();
    failed_ = false;
    return files;
}

std::vector<SavedFile> ParquetWriter::save_files(const RowBatch& batch) {
    // Decide the names of all the files before we make any.
    std::vector<SavedFile> files;
    std::string list;
    for (const BatchPart& part : batch.parts) {
        const std::string range = range_text(part.first_offset, part.last_offset);
        for (std::size_t i = 0; i < kTables; ++i) {
            const auto id = static_cast<TableId>(i);
            const std::string path =  // %F gives 2026-12-27.
                std::format("{}/date={:%F}/{}.parquet", name(id), part.date, range);
            files.push_back({id, output_ / path, part.table(id).num_rows(), 0});
            list += path + '\n';
        }
    }

    // A file that's already here isn't from us, or its manifest was deleted. Don't touch it,
    // and don't put it on the list, because a clean-up would delete it.
    for (const SavedFile& file : files) {
        for (const fs::path& path : {file.path, temporary_path(file.path)}) {
            if (fs::exists(path)) fail("create", path, EEXIST);
        }
    }

    const std::string range = range_text(batch.first_offset(), batch.last_offset());
    const fs::path pending = manifests_ / (range + ".pending");

    // 1. The list of files.
    save_text(pending, list, before_step_);

    // 2. The temporary files.
    auto file = files.begin();
    for (const BatchPart& part : batch.parts) {
        for (std::size_t i = 0; i < kTables; ++i, ++file) {
            make_folder(file->path.parent_path(), before_step_);
            file->bytes = write_parquet(part.table(file->table), temporary_path(file->path),
                                        before_step_);
        }
    }

    // 3. Their real names. A set holds each folder only once.
    std::set<fs::path> folders;
    for (const SavedFile& saved : files) {
        rename_file(temporary_path(saved.path), saved.path, before_step_);
        folders.insert(saved.path.parent_path());
    }
    for (const fs::path& folder : folders) {
        before_step_("flush folder " + folder.string());
        flush_folder(folder);
    }

    // 4. The manifest. When it gets its real name, the batch is complete.
    save_text(manifests_ / (range + ".json"), manifest_text(batch, files, output_), before_step_);

    // 5. The list isn't needed anymore. If a power cut brings it back, that's harmless: the
    // next writer sees the manifest, and only deletes the list.
    before_step_("delete " + pending.string());
    fs::remove(pending);
    return files;
}
