#include "clean/order_book.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

namespace {

// More levels than any book in these tests has, so this asks for the whole side.
constexpr std::size_t kAll = 1'000'000;

using Levels = std::vector<PriceLevel>;

BookUpdate snapshot(Levels bids, Levels asks) {
    BookUpdate message;
    message.type = BookUpdate::Type::snapshot;
    message.bids = std::move(bids);
    message.asks = std::move(asks);
    return message;
}

BookUpdate update(Levels bids, Levels asks) {
    BookUpdate message = snapshot(std::move(bids), std::move(asks));
    message.type = BookUpdate::Type::update;
    return message;
}

void expect_levels(const Levels& actual, const Levels& expected) {
    ASSERT_EQ(actual.size(), expected.size());
    for (std::size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(actual[i].price, expected[i].price) << "level " << i;
        EXPECT_EQ(actual[i].size, expected[i].size) << "level " << i;
    }
}

void expect_level(const std::optional<PriceLevel>& actual, const PriceLevel& expected) {
    ASSERT_TRUE(actual.has_value());
    EXPECT_EQ(actual->price, expected.price);
    EXPECT_EQ(actual->size, expected.size);
}

// A small book that most tests start from. The levels are out of order on purpose.
class OrderBookTest : public ::testing::Test {
protected:
    void SetUp() override {
        book_.apply(snapshot({{9'900, 4}, {10'000, 7}, {9'800, 1}},      // Bids.
                             {{10'300, 2}, {10'100, 5}, {10'200, 3}}));  // Asks.
    }

    OrderBook book_;
};

}  // namespace

// ---------- Snapshots ----------

TEST_F(OrderBookTest, SnapshotFillsTheBookBestPriceFirst) {
    expect_levels(book_.top_bids(kAll), {{10'000, 7}, {9'900, 4}, {9'800, 1}});
    expect_levels(book_.top_asks(kAll), {{10'100, 5}, {10'200, 3}, {10'300, 2}});
}

TEST_F(OrderBookTest, SnapshotReplacesTheWholeBook) {
    book_.apply(snapshot({{5'000, 1}}, {{5'100, 2}}));

    expect_levels(book_.top_bids(kAll), {{5'000, 1}});
    expect_levels(book_.top_asks(kAll), {{5'100, 2}});
}

TEST_F(OrderBookTest, EmptySnapshotEmptiesTheBook) {
    book_.apply(snapshot({}, {}));

    EXPECT_TRUE(book_.top_bids(kAll).empty());
    EXPECT_TRUE(book_.top_asks(kAll).empty());
}

TEST_F(OrderBookTest, SizeZeroInASnapshotIsNotStored) {
    book_.apply(snapshot({{5'000, 0}, {4'900, 1}}, {}));

    expect_levels(book_.top_bids(kAll), {{4'900, 1}});
}

// ---------- Updates ----------

TEST_F(OrderBookTest, UpdateReplacesTheSizeInsteadOfAddingToIt) {
    book_.apply(update({{10'000, 9}}, {{10'200, 1}}));

    expect_levels(book_.top_bids(kAll), {{10'000, 9}, {9'900, 4}, {9'800, 1}});
    expect_levels(book_.top_asks(kAll), {{10'100, 5}, {10'200, 1}, {10'300, 2}});
}

TEST_F(OrderBookTest, UpdateAddsNewPricesInTheRightPlace) {
    book_.apply(update({{10'050, 1}, {9'850, 2}}, {{10'060, 3}, {10'400, 4}}));

    expect_levels(book_.top_bids(kAll),
                  {{10'050, 1}, {10'000, 7}, {9'900, 4}, {9'850, 2}, {9'800, 1}});
    expect_levels(book_.top_asks(kAll),
                  {{10'060, 3}, {10'100, 5}, {10'200, 3}, {10'300, 2}, {10'400, 4}});
}

TEST_F(OrderBookTest, SizeZeroRemovesThePrice) {
    book_.apply(update({{10'000, 0}}, {{10'100, 0}}));

    expect_level(book_.best_bid(), {9'900, 4});  // The next best price takes over.
    expect_level(book_.best_ask(), {10'200, 3});
    EXPECT_EQ(book_.top_bids(kAll).size(), 2u);
    EXPECT_EQ(book_.top_asks(kAll).size(), 2u);
}

TEST_F(OrderBookTest, RemovingAMissingPriceDoesNothing) {
    book_.apply(update({{1, 0}}, {{99'999, 0}}));

    EXPECT_EQ(book_.top_bids(kAll).size(), 3u);
    EXPECT_EQ(book_.top_asks(kAll).size(), 3u);
}

TEST_F(OrderBookTest, EmptyUpdateDoesNothing) {
    book_.apply(update({}, {}));

    EXPECT_EQ(book_.top_bids(kAll).size(), 3u);
    EXPECT_EQ(book_.top_asks(kAll).size(), 3u);
}

// The same price can be a bid now and an ask later, so the sides must not share anything.
TEST_F(OrderBookTest, TheSidesAreSeparate) {
    book_.apply(update({{10'100, 0}}, {{10'000, 0}}));  // Each price is on the other side.

    expect_level(book_.best_bid(), {10'000, 7});
    expect_level(book_.best_ask(), {10'100, 5});
}

// ---------- Best prices, spread and top levels ----------

TEST_F(OrderBookTest, GivesTheBestPricesAndTheSpread) {
    expect_level(book_.best_bid(), {10'000, 7});
    expect_level(book_.best_ask(), {10'100, 5});
    EXPECT_EQ(book_.spread(), 100);
    EXPECT_FALSE(book_.is_crossed());
}

TEST_F(OrderBookTest, TopLevelsStopAtTheCount) {
    expect_levels(book_.top_bids(2), {{10'000, 7}, {9'900, 4}});
    expect_levels(book_.top_asks(2), {{10'100, 5}, {10'200, 3}});
    EXPECT_TRUE(book_.top_bids(0).empty());
    EXPECT_TRUE(book_.top_asks(0).empty());
}

TEST(EmptyOrderBookTest, HasNoPrices) {
    const OrderBook book;
    EXPECT_EQ(book.best_bid(), std::nullopt);
    EXPECT_EQ(book.best_ask(), std::nullopt);
    EXPECT_EQ(book.spread(), std::nullopt);
    EXPECT_FALSE(book.is_crossed());
    EXPECT_TRUE(book.top_bids(5).empty());
    EXPECT_TRUE(book.top_asks(5).empty());
}

TEST_F(OrderBookTest, OneEmptySideIsSafe) {
    book_.apply(snapshot({{10'000, 7}}, {}));
    expect_level(book_.best_bid(), {10'000, 7});
    EXPECT_EQ(book_.best_ask(), std::nullopt);
    EXPECT_EQ(book_.spread(), std::nullopt);
    EXPECT_FALSE(book_.is_crossed());

    book_.apply(snapshot({}, {{10'100, 5}}));
    EXPECT_EQ(book_.best_bid(), std::nullopt);
    expect_level(book_.best_ask(), {10'100, 5});
    EXPECT_EQ(book_.spread(), std::nullopt);
    EXPECT_FALSE(book_.is_crossed());
}

TEST_F(OrderBookTest, IsCrossedWhenTheBidReachesTheAsk) {
    book_.apply(update({{10'099, 1}}, {}));
    EXPECT_EQ(book_.spread(), 1);
    EXPECT_FALSE(book_.is_crossed());

    book_.apply(update({{10'100, 1}}, {}));  // Equal counts as crossed.
    EXPECT_EQ(book_.spread(), 0);
    EXPECT_TRUE(book_.is_crossed());

    book_.apply(update({{10'150, 1}}, {}));
    EXPECT_EQ(book_.spread(), -50);
    EXPECT_TRUE(book_.is_crossed());
}

// ---------- Long random test ----------

namespace {

// A second order book, written to be obviously right instead of fast. It keeps each side in
// an unsorted list and looks at every level each time. It shares no code with OrderBook,
// so the same mistake is unlikely to be in both.
class SimpleBook {
public:
    void apply(const BookUpdate& message) {
        if (message.type == BookUpdate::Type::snapshot) {
            bids_.clear();
            asks_.clear();
        }
        for (const PriceLevel& level : message.bids) set(bids_, level);
        for (const PriceLevel& level : message.asks) set(asks_, level);
    }

    Levels bids() const {
        Levels sorted = bids_;
        std::ranges::sort(sorted, std::ranges::greater{}, &PriceLevel::price);
        return sorted;
    }

    Levels asks() const {
        Levels sorted = asks_;
        std::ranges::sort(sorted, std::ranges::less{}, &PriceLevel::price);
        return sorted;
    }

private:
    static void set(Levels& side, const PriceLevel& level) {
        std::erase_if(side, [&](const PriceLevel& old) { return old.price == level.price; });
        if (level.size != 0) side.push_back(level);
    }

    Levels bids_;
    Levels asks_;
};

Levels first_levels(const Levels& levels, std::size_t count) {
    return {levels.begin(),
            levels.begin() + static_cast<std::ptrdiff_t>(std::min(count, levels.size()))};
}

// Makes random messages. A fixed seed gives the same messages on every run,
// so a failure can always be repeated.
class RandomMessages {
public:
    explicit RandomMessages(std::uint32_t seed) : random_(seed) {}

    BookUpdate next() {
        if (number(1, 100) == 1) return snapshot(levels(0, 40, 0), levels(0, 40, 60));
        return update(levels(0, 6, 0), levels(0, 6, 60));
    }

private:
    std::int64_t number(std::int64_t low, std::int64_t high) {
        return std::uniform_int_distribution<std::int64_t>(low, high)(random_);
    }

    // Only 80 different prices per side, so messages often hit a price that already exists.
    // Bids are 1 to 80 and asks are 61 to 140, so they sometimes cross.
    Levels levels(std::int64_t fewest, std::int64_t most, std::int64_t offset) {
        Levels result;
        for (std::int64_t i = number(fewest, most); i > 0; --i) {
            const std::int64_t size = number(1, 2) == 1 ? 0 : number(1, 1'000);
            result.push_back({offset + number(1, 80), size});
        }
        return result;
    }

    std::mt19937 random_;
};

}  // namespace

TEST(OrderBookRandomTest, AlwaysMatchesTheSimpleBook) {
    RandomMessages messages(12'345);
    OrderBook book;
    SimpleBook simple;

    // How often the interesting cases came up, to prove that the test really covers them.
    int crossed = 0;
    int empty_side = 0;

    for (int i = 0; i < 100'000; ++i) {
        SCOPED_TRACE("message " + std::to_string(i));
        const BookUpdate message = messages.next();
        book.apply(message);
        simple.apply(message);

        const Levels bids = simple.bids();
        const Levels asks = simple.asks();
        expect_levels(book.top_bids(kAll), bids);
        expect_levels(book.top_asks(kAll), asks);
        expect_levels(book.top_bids(3), first_levels(bids, 3));
        expect_levels(book.top_asks(3), first_levels(asks, 3));

        ASSERT_EQ(book.best_bid().has_value(), !bids.empty());
        ASSERT_EQ(book.best_ask().has_value(), !asks.empty());
        if (!bids.empty()) expect_level(book.best_bid(), bids.front());
        if (!asks.empty()) expect_level(book.best_ask(), asks.front());

        if (bids.empty() || asks.empty()) {
            ++empty_side;
            EXPECT_EQ(book.spread(), std::nullopt);
            EXPECT_FALSE(book.is_crossed());
        } else {
            EXPECT_EQ(book.spread(), asks.front().price - bids.front().price);
            EXPECT_EQ(book.is_crossed(), bids.front().price >= asks.front().price);
            if (book.is_crossed()) ++crossed;
        }

        if (HasFailure()) return;  // Stop at the first difference. The rest would only be noise.
    }

    EXPECT_GT(crossed, 100);
    EXPECT_GT(empty_side, 100);
}
