#include "clean/parse_number.hpp"

#include <charconv>
#include <limits>
#include <system_error>

std::optional<std::int64_t> parse_price(std::string_view text) {
    // The part before the dot, or all of the text if there is no dot.
    const auto dot = text.find('.');
    const auto whole = parse_whole_number(text.substr(0, dot));
    if (!whole) return std::nullopt;

    // The part after the dot, in hundredths: ".59" -> 59, ".8" -> 80, no dot -> 0
    std::int64_t hundredths = 0;
    if (dot != std::string_view::npos) {
        const std::string_view decimals = text.substr(dot + 1);
        if (decimals.size() > 2) return std::nullopt;

        const auto value = parse_whole_number(decimals);
        if (!value) return std::nullopt;
        hundredths = decimals.size() == 1 ? *value * 10 : *value;
    }

    // Check that whole * 100 + hundredths fits before calculating it,
    // because going past the int64 limit is undefined behavior.
    constexpr std::int64_t max = std::numeric_limits<std::int64_t>::max();
    if (*whole > (max - hundredths) / 100) return std::nullopt;
    return *whole * 100 + hundredths;
}

std::optional<std::int64_t> parse_whole_number(std::string_view text) {
    // from_chars accepts a minus sign, so check the first character ourselves.
    if (text.empty() || text.front() < '0' || text.front() > '9') return std::nullopt;

    const char* begin = text.data();
    const char* end = begin + text.size();
    std::int64_t value = 0;
    const auto [stopped_at, error] = std::from_chars(begin, end, value);

    // An error here means the number is too big. Stopping early means there was a non-digit.
    if (error != std::errc{} || stopped_at != end) return std::nullopt;
    return value;
}
