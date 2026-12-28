#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

// Strict text-to-number functions for the values inside BloFin messages.
// Both return std::nullopt if anything at all is wrong with the text.

// Reads a price and returns it in hundredths:
//   "3646.59" -> 364659, "3646.8" -> 364680, "3647" -> 364700
// Rejects empty text, more than 2 decimals, a missing digit on either side of the dot,
// a second dot, signs, spaces, letters, and prices too big for int64.
std::optional<std::int64_t> parse_price(std::string_view text);

// Reads a whole number, for sizes, IDs and times: "21658" -> 21658
// Only the digits 0-9 are allowed. Rejects empty text and numbers too big for int64.
std::optional<std::int64_t> parse_whole_number(std::string_view text);
