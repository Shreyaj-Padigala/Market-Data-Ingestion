#pragma once

#include <cstdint>
#include <vector>

// The typed form of BloFin's messages, shared by every part of the project.
//
// Units used everywhere:
//   price: hundredths, so 3646.59 is stored as 364659
//   size:  whole contracts
//   time:  milliseconds since 1970 UTC, from the exchange's clock

// One price in the order book, and how many contracts are waiting there.
struct PriceLevel {
    std::int64_t price = 0;
    std::int64_t size = 0;  // In an update, 0 means "remove this price".
};

// A change to the order book, or a full copy of it.
struct BookUpdate {
    enum class Type {
        snapshot,  // The full book: replaces everything we had.
        update,    // Only the prices that changed.
    };

    Type type = Type::update;
    std::int64_t exchange_time_ms = 0;
    std::int64_t seq_id = 0;       // This message's number.
    std::int64_t prev_seq_id = 0;  // The number of the message before it (0 for a snapshot).
    std::vector<PriceLevel> asks;  // Sell orders. Can be empty in an update.
    std::vector<PriceLevel> bids;  // Buy orders. Can be empty in an update.
};

enum class Side { buy, sell };

// One completed trade.
struct Trade {
    std::int64_t trade_id = 0;
    std::int64_t price = 0;
    std::int64_t size = 0;
    Side side = Side::buy;
    std::int64_t exchange_time_ms = 0;
};

// The latest trade and the best prices at one moment.
struct Ticker {
    std::int64_t last_price = 0;
    std::int64_t last_size = 0;
    std::int64_t best_bid_price = 0;  // The highest price a buyer offers.
    std::int64_t best_bid_size = 0;
    std::int64_t best_ask_price = 0;  // The lowest price a seller accepts.
    std::int64_t best_ask_size = 0;
    std::int64_t exchange_time_ms = 0;

    // Lets us write a == b. The compiler compares every field for us.
    bool operator==(const Ticker&) const = default;
};
