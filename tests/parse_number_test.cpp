#include "clean/parse_number.hpp"

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>

#include <gtest/gtest.h>

namespace {

constexpr std::int64_t kMaxInt64 = std::numeric_limits<std::int64_t>::max();

}  // namespace

// ---------- parse_price: good prices ----------

TEST(ParsePriceTest, ReadsTwoDecimals) {
    EXPECT_EQ(parse_price("3646.59"), 364659);
    EXPECT_EQ(parse_price("3646.05"), 364605);
    EXPECT_EQ(parse_price("3646.00"), 364600);
}

TEST(ParsePriceTest, OneDecimalMeansTenths) {
    EXPECT_EQ(parse_price("3646.8"), 364680);
    EXPECT_EQ(parse_price("3646.0"), 364600);
}

TEST(ParsePriceTest, ReadsWholePrices) {
    EXPECT_EQ(parse_price("3647"), 364700);
    EXPECT_EQ(parse_price("5"), 500);
}

TEST(ParsePriceTest, ReadsPricesBelowOne) {
    EXPECT_EQ(parse_price("0.01"), 1);
    EXPECT_EQ(parse_price("0.5"), 50);
    EXPECT_EQ(parse_price("0"), 0);
}

TEST(ParsePriceTest, AllowsLeadingZeros) {
    EXPECT_EQ(parse_price("007.50"), 750);
}

// The text usually sits inside a longer JSON message, so only the characters in the view count.
TEST(ParsePriceTest, StopsAtTheEndOfTheView) {
    const std::string_view longer = "3646.5999";
    EXPECT_EQ(parse_price(longer.substr(0, 4)), 364600);
    EXPECT_EQ(parse_price(longer.substr(0, 6)), 364650);
    EXPECT_EQ(parse_price(longer.substr(0, 7)), 364659);
}

// ---------- parse_price: bad prices ----------

TEST(ParsePriceTest, RejectsEmptyText) {
    EXPECT_EQ(parse_price(""), std::nullopt);
    EXPECT_EQ(parse_price(std::string_view{}), std::nullopt);
}

TEST(ParsePriceTest, RejectsMoreThanTwoDecimals) {
    EXPECT_EQ(parse_price("3646.591"), std::nullopt);
    EXPECT_EQ(parse_price("3646.590"), std::nullopt);  // Strict, even if the extra digit is 0.
}

TEST(ParsePriceTest, RejectsMissingDigitNextToTheDot) {
    EXPECT_EQ(parse_price("3646."), std::nullopt);
    EXPECT_EQ(parse_price(".59"), std::nullopt);
    EXPECT_EQ(parse_price("."), std::nullopt);
}

TEST(ParsePriceTest, RejectsTwoDots) {
    EXPECT_EQ(parse_price("36.46.59"), std::nullopt);
    EXPECT_EQ(parse_price("3646..5"), std::nullopt);
    EXPECT_EQ(parse_price("3646.5."), std::nullopt);
}

TEST(ParsePriceTest, RejectsSigns) {
    EXPECT_EQ(parse_price("-3646.59"), std::nullopt);
    EXPECT_EQ(parse_price("+3646.59"), std::nullopt);
    EXPECT_EQ(parse_price("3646.-5"), std::nullopt);
    EXPECT_EQ(parse_price("3646.+5"), std::nullopt);
    EXPECT_EQ(parse_price("-"), std::nullopt);
}

TEST(ParsePriceTest, RejectsSpaces) {
    EXPECT_EQ(parse_price(" 3646.59"), std::nullopt);
    EXPECT_EQ(parse_price("3646.59 "), std::nullopt);
    EXPECT_EQ(parse_price("3646.5 "), std::nullopt);
    EXPECT_EQ(parse_price("36 46"), std::nullopt);
    EXPECT_EQ(parse_price(" "), std::nullopt);
}

TEST(ParsePriceTest, RejectsLettersAndOtherCharacters) {
    EXPECT_EQ(parse_price("abc"), std::nullopt);
    EXPECT_EQ(parse_price("3646.5a"), std::nullopt);
    EXPECT_EQ(parse_price("36x46.59"), std::nullopt);
    EXPECT_EQ(parse_price("1e5"), std::nullopt);
    EXPECT_EQ(parse_price("0x10"), std::nullopt);
    EXPECT_EQ(parse_price("nan"), std::nullopt);
    EXPECT_EQ(parse_price("3,646.59"), std::nullopt);
}

// The biggest int64 is 9223372036854775807, so the biggest price is 92233720368547758.07.
TEST(ParsePriceTest, ReadsTheBiggestPriceThatFits) {
    EXPECT_EQ(parse_price("92233720368547758.07"), kMaxInt64);
    EXPECT_EQ(parse_price("92233720368547758"), kMaxInt64 - 7);
}

TEST(ParsePriceTest, RejectsPricesTooBigForInt64) {
    EXPECT_EQ(parse_price("92233720368547758.08"), std::nullopt);  // Too big by 0.01.
    EXPECT_EQ(parse_price("92233720368547758.1"), std::nullopt);
    EXPECT_EQ(parse_price("92233720368547759"), std::nullopt);
    EXPECT_EQ(parse_price("9223372036854775807"), std::nullopt);  // Fits until it's scaled up.
    EXPECT_EQ(parse_price(std::string(100, '9')), std::nullopt);
}

// ---------- parse_whole_number ----------

TEST(ParseWholeNumberTest, ReadsWholeNumbers) {
    EXPECT_EQ(parse_whole_number("0"), 0);
    EXPECT_EQ(parse_whole_number("21658"), 21658);
    EXPECT_EQ(parse_whole_number("1798415749393"), 1798415749393);
    EXPECT_EQ(parse_whole_number("007"), 7);
}

TEST(ParseWholeNumberTest, StopsAtTheEndOfTheView) {
    EXPECT_EQ(parse_whole_number(std::string_view("12345").substr(0, 3)), 123);
}

TEST(ParseWholeNumberTest, RejectsAnythingButDigits) {
    for (const std::string_view bad :
         {"", " ", "-5", "+5", "-", "5.5", "5.", " 5", "5 ", "1 2", "abc", "12x", "1e5", "0x10"}) {
        EXPECT_EQ(parse_whole_number(bad), std::nullopt) << "text: \"" << bad << '"';
    }
}

TEST(ParseWholeNumberTest, ChecksTheInt64Limit) {
    EXPECT_EQ(parse_whole_number("9223372036854775807"), kMaxInt64);
    EXPECT_EQ(parse_whole_number("9223372036854775808"), std::nullopt);
    EXPECT_EQ(parse_whole_number(std::string(100, '9')), std::nullopt);
}
