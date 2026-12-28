#include "clean/order_book.hpp"

#include <algorithm>

namespace {

// The bids and asks are different types, because they're sorted differently.
// "typename Levels" lets one function work for both: the compiler makes a copy for each.

// Sets the size at each price. Size 0 removes the price.
template <typename Levels>
void set_levels(Levels& side, const std::vector<PriceLevel>& changes) {
    for (const PriceLevel& level : changes) {
        if (level.size == 0) {
            side.erase(level.price);  // Does nothing if the price isn't there.
        } else {
            side.insert_or_assign(level.price, level.size);
        }
    }
}

// The first level is the best one, because each side is sorted best price first.
template <typename Levels>
std::optional<PriceLevel> best_level(const Levels& side) {
    if (side.empty()) return std::nullopt;
    const auto& [price, size] = *side.begin();
    return PriceLevel{price, size};
}

template <typename Levels>
std::vector<PriceLevel> top_levels(const Levels& side, std::size_t count) {
    std::vector<PriceLevel> top;
    top.reserve(std::min(count, side.size()));
    for (const auto& [price, size] : side) {
        if (top.size() == count) break;
        top.push_back({price, size});
    }
    return top;
}

}  // namespace

void OrderBook::apply(const BookUpdate& message) {
    if (message.type == BookUpdate::Type::snapshot) {
        bids_.clear();
        asks_.clear();
    }
    // A snapshot is now just an update to an empty book.
    set_levels(bids_, message.bids);
    set_levels(asks_, message.asks);
}

std::optional<PriceLevel> OrderBook::best_bid() const { return best_level(bids_); }

std::optional<PriceLevel> OrderBook::best_ask() const { return best_level(asks_); }

std::optional<std::int64_t> OrderBook::spread() const {
    if (bids_.empty() || asks_.empty()) return std::nullopt;
    return asks_.begin()->first - bids_.begin()->first;  // In a map, "first" is the price.
}

bool OrderBook::is_crossed() const {
    const auto gap = spread();
    return gap && *gap <= 0;
}

std::vector<PriceLevel> OrderBook::top_bids(std::size_t count) const {
    return top_levels(bids_, count);
}

std::vector<PriceLevel> OrderBook::top_asks(std::size_t count) const {
    return top_levels(asks_, count);
}
