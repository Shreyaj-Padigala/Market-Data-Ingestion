#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <vector>

#include "common/messages.hpp"

// Every price where someone is waiting to buy (bids) or sell (asks), and how many contracts.
//
// The book only stores what it's told. It doesn't check sequence numbers: the cleaner
// decides whether a message can be trusted before giving it to the book.
//
// Prices are in hundredths, as everywhere in this project (see messages.hpp).
class OrderBook {
public:
    // A snapshot replaces the whole book. An update sets the size at each price it lists,
    // and size 0 removes that price. Removing a price that isn't there does nothing.
    void apply(const BookUpdate& message);

    // The highest price a buyer offers, and the lowest price a seller accepts.
    // std::nullopt if that side is empty.
    std::optional<PriceLevel> best_bid() const;
    std::optional<PriceLevel> best_ask() const;

    // Best ask minus best bid, in hundredths. std::nullopt if either side is empty.
    // It's 0 or negative if the book is crossed.
    std::optional<std::int64_t> spread() const;

    // True if the best bid is at or above the best ask. Those orders would have traded with
    // each other, so in a real book this means that we have missed something.
    // False if either side is empty.
    bool is_crossed() const;

    // The best `count` levels of one side, best price first.
    // Returns fewer if that side doesn't have that many.
    std::vector<PriceLevel> top_bids(std::size_t count) const;
    std::vector<PriceLevel> top_asks(std::size_t count) const;

private:
    // Price -> size. A map keeps itself sorted by price, so the best price is always first.
    // Bids use std::greater to sort from high to low, because the best bid is the highest.
    std::map<std::int64_t, std::int64_t, std::greater<>> bids_;
    std::map<std::int64_t, std::int64_t> asks_;
};
