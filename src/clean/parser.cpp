#include "clean/parser.hpp"

#include <cstdint>

#include "clean/parse_number.hpp"

namespace {

namespace dom = simdjson::dom;

// ---------- Reading one field ----------
// Each function returns false if the field is missing, has the wrong type or has a bad value.
// BloFin sends numbers as text, like "price":"3646.59", so we read text and convert it.

bool read_text(dom::object object, std::string_view key, std::string_view& out) {
    return object[key].get(out) == simdjson::SUCCESS;
}

bool read_price(dom::object object, std::string_view key, std::int64_t& out) {
    std::string_view text;
    if (!read_text(object, key, text)) return false;
    const auto value = parse_price(text);
    if (!value) return false;
    out = *value;
    return true;
}

bool read_whole_number(dom::object object, std::string_view key, std::int64_t& out) {
    std::string_view text;
    if (!read_text(object, key, text)) return false;
    const auto value = parse_whole_number(text);
    if (!value) return false;
    out = *value;
    return true;
}

// ---------- Reading each kind of message ----------
// Each function returns the reason it failed, or empty text if everything went well.

// Reads one side of the book: [["3631.75","21658"],["3631.76","7377"],...]
std::string_view read_levels(dom::object data, std::string_view key,
                             std::vector<PriceLevel>& out) {
    dom::array levels;
    if (data[key].get(levels) != simdjson::SUCCESS) return "missing or bad asks or bids";

    for (const dom::element element : levels) {
        dom::array level;
        if (element.get(level) != simdjson::SUCCESS || level.size() != 2) {
            return "bad price level";
        }

        std::string_view price_text;
        std::string_view size_text;
        if (level.at(0).get(price_text) != simdjson::SUCCESS ||
            level.at(1).get(size_text) != simdjson::SUCCESS) {
            return "bad price level";
        }

        const auto price = parse_price(price_text);
        if (!price) return "bad price in a price level";
        const auto size = parse_whole_number(size_text);
        if (!size) return "bad size in a price level";

        // Size 0 is kept: it means "remove this price".
        out.push_back({*price, *size});
    }
    return {};
}

std::string_view read_book(dom::object root, BookUpdate& out) {
    std::string_view action;
    if (!read_text(root, "action", action)) return "missing or bad action";
    if (action == "snapshot") {
        out.type = BookUpdate::Type::snapshot;
    } else if (action == "update") {
        out.type = BookUpdate::Type::update;
    } else {
        return "unknown book action";
    }

    dom::object data;
    if (root["data"].get(data) != simdjson::SUCCESS) return "missing or bad data";
    if (!read_whole_number(data, "ts", out.exchange_time_ms)) return "missing or bad ts";
    if (!read_whole_number(data, "seqId", out.seq_id)) return "missing or bad seqId";
    if (!read_whole_number(data, "prevSeqId", out.prev_seq_id)) return "missing or bad prevSeqId";

    if (const auto error = read_levels(data, "asks", out.asks); !error.empty()) return error;
    return read_levels(data, "bids", out.bids);
}

std::string_view read_trades(dom::object root, std::vector<Trade>& out) {
    dom::array data;
    if (root["data"].get(data) != simdjson::SUCCESS) return "missing or bad data";

    for (const dom::element element : data) {
        dom::object fields;
        if (element.get(fields) != simdjson::SUCCESS) return "bad trade";

        Trade trade;
        if (!read_whole_number(fields, "tradeId", trade.trade_id)) return "missing or bad tradeId";
        if (!read_price(fields, "price", trade.price)) return "missing or bad price";
        if (!read_whole_number(fields, "size", trade.size)) return "missing or bad size";
        if (!read_whole_number(fields, "ts", trade.exchange_time_ms)) return "missing or bad ts";

        std::string_view side;
        if (!read_text(fields, "side", side)) return "missing or bad side";
        if (side == "buy") {
            trade.side = Side::buy;
        } else if (side == "sell") {
            trade.side = Side::sell;
        } else {
            return "unknown side";
        }

        out.push_back(trade);
    }

    if (out.empty()) return "no trades in the message";
    return {};
}

std::string_view read_ticker(dom::object root, Ticker& out) {
    // BloFin wraps the ticker in a list, but the list always holds exactly one.
    dom::array data;
    if (root["data"].get(data) != simdjson::SUCCESS) return "missing or bad data";
    if (data.size() != 1) return "expected exactly one ticker";

    dom::object fields;
    if (data.at(0).get(fields) != simdjson::SUCCESS) return "bad ticker";
    if (!read_price(fields, "last", out.last_price)) return "missing or bad last";
    if (!read_whole_number(fields, "lastSize", out.last_size)) return "missing or bad lastSize";
    if (!read_price(fields, "bidPrice", out.best_bid_price)) return "missing or bad bidPrice";
    if (!read_whole_number(fields, "bidSize", out.best_bid_size)) return "missing or bad bidSize";
    if (!read_price(fields, "askPrice", out.best_ask_price)) return "missing or bad askPrice";
    if (!read_whole_number(fields, "askSize", out.best_ask_size)) return "missing or bad askSize";
    if (!read_whole_number(fields, "ts", out.exchange_time_ms)) return "missing or bad ts";
    return {};
}

// ---------- Working out what the message is ----------

std::string_view read_message(dom::parser& json_parser, std::string_view json,
                              ParsedMessage& out) {
    if (json.empty()) return "empty message";

    // simdjson checks the whole message here, so cut-off or broken JSON stops at this line.
    dom::object root;
    if (json_parser.parse(json.data(), json.size()).get(root) != simdjson::SUCCESS) {
        return "not a valid JSON object";
    }

    // Replies to our own requests have an "event" field. Market data doesn't.
    dom::element event;
    if (root["event"].get(event) == simdjson::SUCCESS) {
        std::string_view name;
        if (event.get(name) != simdjson::SUCCESS || name != "subscribe") {
            return "unexpected event";  // For example, BloFin refused our subscription.
        }
        out.type = MessageType::ignored;
        return {};
    }

    dom::object arg;
    std::string_view channel;
    if (root["arg"].get(arg) != simdjson::SUCCESS || !read_text(arg, "channel", channel)) {
        return "missing or bad channel";
    }

    if (channel == "books") {
        out.type = MessageType::book;
        return read_book(root, out.book);
    }
    if (channel == "trades") {
        out.type = MessageType::trades;
        return read_trades(root, out.trades);
    }
    if (channel == "tickers") {
        out.type = MessageType::ticker;
        return read_ticker(root, out.ticker);
    }
    return "unknown channel";
}

// Goes back to an empty error result.
// clear() empties a vector but keeps its memory, so the next message can reuse it.
void reset(ParsedMessage& message) noexcept {
    message.type = MessageType::error;
    message.book.type = BookUpdate::Type::update;
    message.book.exchange_time_ms = 0;
    message.book.seq_id = 0;
    message.book.prev_seq_id = 0;
    message.book.asks.clear();
    message.book.bids.clear();
    message.trades.clear();
    message.ticker = {};
    message.error = {};
}

}  // namespace

const ParsedMessage& Parser::parse(std::string_view json) noexcept {
    reset(message_);

    std::string_view error;
    try {
        error = read_message(json_parser_, json, message_);
    } catch (...) {
        // Our code doesn't throw, but growing a vector does if memory runs out.
        error = "out of memory";
    }

    if (!error.empty()) {
        reset(message_);  // Throw away anything we read before the problem.
        message_.error = error;
    }
    return message_;
}
