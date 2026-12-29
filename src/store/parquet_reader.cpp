#include "store/parquet_reader.hpp"

#include <algorithm>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
#include <simdjson.h>

#include "store/row_collector.hpp"

namespace fs = std::filesystem;

namespace {

// Throws if Arrow or Parquet reports a problem.
void check(const arrow::Status& status, const fs::path& path) {
    if (!status.ok()) {
        throw std::runtime_error("Can't read " + path.string() + ": " + status.ToString());
    }
}

// The manifests of all complete batches, newest first. Their names start with the first offset,
// with zeros in front, so sorting the names is enough.
std::vector<fs::path> manifests_newest_first(const fs::path& output) {
    std::vector<fs::path> manifests;
    for (const auto& entry : fs::directory_iterator(output / "_manifests")) {
        if (entry.path().extension() == ".json") manifests.push_back(entry.path());
    }
    std::sort(manifests.begin(), manifests.end(), std::greater<>());
    return manifests;
}

// The files of one table in one batch, in the order they were written.
// There's more than one if the batch crossed midnight.
std::vector<fs::path> files_in(const fs::path& manifest, const fs::path& output, TableId table) {
    simdjson::dom::parser parser;
    simdjson::dom::array entries;
    if (parser.load(manifest.string())["files"].get(entries) != simdjson::SUCCESS) {
        throw std::runtime_error("Damaged manifest: " + manifest.string());
    }

    std::vector<fs::path> files;
    for (const simdjson::dom::element entry : entries) {
        std::string_view entry_table;
        std::string_view path;
        if (entry["table"].get(entry_table) != simdjson::SUCCESS ||
            entry["path"].get(path) != simdjson::SUCCESS) {
            throw std::runtime_error("Damaged manifest: " + manifest.string());
        }
        if (entry_table == name(table)) files.push_back(output / path);
    }
    return files;
}

// Two columns of one file. Reading only the columns we need is quick, because Parquet stores
// each column separately.
struct TwoColumns {
    std::shared_ptr<arrow::Array> first;
    std::shared_ptr<arrow::Array> second;
};

TwoColumns read_columns(const fs::path& path, const std::string& first,
                        const std::string& second) {
    const auto file = arrow::io::ReadableFile::Open(path.string());
    check(file.status(), path);
    const auto reader = parquet::arrow::OpenFile(*file, arrow::default_memory_pool());
    check(reader.status(), path);

    std::shared_ptr<arrow::Schema> schema;
    check((*reader)->GetSchema(&schema), path);
    const std::vector<int> wanted = {schema->GetFieldIndex(first), schema->GetFieldIndex(second)};
    if (wanted[0] < 0 || wanted[1] < 0) {
        throw std::runtime_error("Can't read " + path.string() + ": a column is missing");
    }

    const auto table = (*reader)->ReadTable(wanted);
    check(table.status(), path);
    // A large column can come in several pieces. This makes one array of each.
    const auto batch = (*table)->CombineChunksToBatch();
    check(batch.status(), path);
    return {(*batch)->GetColumnByName(first), (*batch)->GetColumnByName(second)};
}

// Arrow's arrays don't say their type, so ask for the one we expect. Throws if it's another.
template <typename ArrayType>
const ArrayType& as(const std::shared_ptr<arrow::Array>& column, const fs::path& path) {
    const auto* typed = dynamic_cast<const ArrayType*>(column.get());
    if (typed == nullptr) {
        throw std::runtime_error("Can't read " + path.string() + ": wrong column type");
    }
    return *typed;
}

}  // namespace

std::vector<std::int64_t> newest_trade_ids(const fs::path& output, std::int64_t before_offset,
                                           std::size_t count) {
    std::vector<std::int64_t> ids;  // Newest first, while we're collecting them.

    for (const fs::path& manifest : manifests_newest_first(output)) {
        std::vector<fs::path> files = files_in(manifest, output, TableId::trades);
        std::reverse(files.begin(), files.end());
        for (const fs::path& path : files) {
            const TwoColumns columns = read_columns(path, "message_offset", "trade_id");
            const auto& offsets = as<arrow::Int64Array>(columns.first, path);
            const auto& trade_ids = as<arrow::Int64Array>(columns.second, path);
            for (std::int64_t row = offsets.length() - 1; row >= 0 && ids.size() < count; --row) {
                if (offsets.Value(row) < before_offset) ids.push_back(trade_ids.Value(row));
            }
        }
        if (ids.size() >= count) break;
    }

    std::reverse(ids.begin(), ids.end());
    return ids;
}

bool saved_book_is_trusted(const fs::path& output) {
    for (const fs::path& manifest : manifests_newest_first(output)) {
        std::vector<fs::path> files = files_in(manifest, output, TableId::events);
        std::reverse(files.begin(), files.end());
        for (const fs::path& path : files) {
            const TwoColumns columns = read_columns(path, "message_offset", "type");
            const auto& types = as<arrow::StringArray>(columns.second, path);
            for (std::int64_t row = types.length() - 1; row >= 0; --row) {
                const std::string_view type = types.GetView(row);
                if (type == "snapshot") return true;
                if (type == "gap" || type == "crossed_book" || type == "missed_messages") {
                    return false;
                }
                // The other events, like parse_error, say nothing about the book.
            }
        }
    }
    return false;
}
