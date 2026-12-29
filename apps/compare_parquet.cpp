#include <algorithm>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <iostream>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
#include <simdjson.h>

#include "store/row_collector.hpp"

// Checks that two output folders hold exactly the same rows, in the same order. The rows can be
// divided over files in a different way, because that depends on when each batch was saved.
// Usage: compare_parquet <folder> <other folder>
// The exit code is 0 if they're the same, and 1 if not.

namespace fs = std::filesystem;

namespace {

void check(const arrow::Status& status, const fs::path& path) {
    if (!status.ok()) throw std::runtime_error(path.string() + ": " + status.ToString());
}

// The files of one table, in the order of their messages, as listed in the manifests.
std::vector<fs::path> files_of(const fs::path& folder, std::string_view table) {
    std::vector<fs::path> manifests;
    for (const auto& entry : fs::directory_iterator(folder / "_manifests")) {
        const fs::path& path = entry.path();
        if (path.extension() == ".json") manifests.push_back(path);
        if (path.extension() == ".pending" || path.extension() == ".tmp") {
            throw std::runtime_error("An unfinished batch was left behind: " + path.string());
        }
    }
    std::sort(manifests.begin(), manifests.end());

    std::vector<fs::path> files;
    simdjson::dom::parser parser;
    for (const fs::path& manifest : manifests) {
        // With exceptions, simdjson throws if anything here is missing or has the wrong type.
        const simdjson::dom::element json = parser.load(manifest.string());
        for (const simdjson::dom::element file : json["files"].get_array()) {
            if (std::string_view(file["table"]) == table) {
                files.push_back(folder / std::string_view(file["path"]));
            }
        }
    }

    // A file without a manifest would give extra rows to anyone who reads the whole folder.
    const std::set<fs::path> listed(files.begin(), files.end());
    for (const auto& entry : fs::recursive_directory_iterator(folder / table)) {
        if (entry.is_regular_file() && !listed.contains(entry.path())) {
            throw std::runtime_error("Not in any manifest: " + entry.path().string());
        }
    }
    return files;
}

std::shared_ptr<arrow::Table> load(const fs::path& folder, std::string_view table) {
    std::vector<std::shared_ptr<arrow::Table>> parts;
    for (const fs::path& path : files_of(folder, table)) {
        const auto file = arrow::io::ReadableFile::Open(path.string());
        check(file.status(), path);
        const auto reader = parquet::arrow::OpenFile(*file, arrow::default_memory_pool());
        check(reader.status(), path);
        const auto part = (*reader)->ReadTable();
        check(part.status(), path);
        parts.push_back(*part);
    }
    if (parts.empty()) throw std::runtime_error(folder.string() + " has no complete batches");
    const auto all = arrow::ConcatenateTables(parts);
    check(all.status(), folder);
    return *all;
}

// Finds the first row that's different, with binary search: the part before it is equal.
std::int64_t first_difference(const arrow::Table& a, const arrow::Table& b) {
    std::int64_t same = 0;
    std::int64_t limit = std::min(a.num_rows(), b.num_rows());
    while (same < limit) {
        const std::int64_t count = (limit - same + 1) / 2;
        if (a.Slice(same, count)->Equals(*b.Slice(same, count))) {
            same += count;
        } else {
            limit = same + count - 1;
        }
    }
    return same;
}

bool compare(const fs::path& first, const fs::path& second) {
    bool all_same = true;
    for (std::size_t i = 0; i < kTables; ++i) {
        const std::string_view table = name(static_cast<TableId>(i));
        const auto a = load(first, table);
        const auto b = load(second, table);
        if (a->Equals(*b)) {
            std::cout << table << ": " << a->num_rows() << " rows, all identical\n";
            continue;
        }
        all_same = false;
        const std::int64_t row = first_difference(*a, *b);
        std::cout << table << ": DIFFERENT. " << a->num_rows() << " rows and " << b->num_rows()
                  << " rows, and row " << row << " is the first that differs:\n"
                  << a->Slice(row, 1)->ToString() << "\nand\n"
                  << b->Slice(row, 1)->ToString() << '\n';
    }
    return all_same;
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc != 3) {
        std::cerr << "Usage: compare_parquet <folder> <other folder>\n";
        return 2;
    }
    try {
        return compare(argv[1], argv[2]) ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
}
