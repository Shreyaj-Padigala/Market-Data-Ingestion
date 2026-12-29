#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <vector>

// Reads back what a ParquetWriter saved. The processor needs this after a restart, to continue
// as if it had never stopped.
//
// Both functions only look at complete batches (the ones with a manifest), start at the newest,
// and stop as soon as they know enough. `output` is the writer's output folder. Open the writer
// first, because it cleans up unfinished batches, and keeps other writers out.
//
// They throw std::runtime_error if a file is missing or damaged.

// The IDs of the last `count` saved trades from messages before `before_offset`, oldest first.
// Returns fewer if there aren't that many.
std::vector<std::int64_t> newest_trade_ids(const std::filesystem::path& output,
                                           std::int64_t before_offset, std::size_t count);

// True if the order book could be trusted after the last saved message: the newest event about
// the book is a snapshot, and not a gap, a crossed book or missed messages.
// False if there was no snapshot at all.
bool saved_book_is_trusted(const std::filesystem::path& output);
