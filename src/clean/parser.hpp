#pragma once

#include <string_view>
#include <vector>

#include <simdjson.h>

#include "common/messages.hpp"

// What a message turned out to be.
enum class MessageType {
    book,     // Read `book`.
    trades,   // Read `trades`.
    ticker,   // Read `ticker`.
    ignored,  // Valid, but holds no market data, like a subscribe reply.
    error,    // Couldn't be used. Read `error` for the reason.
};

// The result of parsing one message.
// Only the field that matches `type` is filled in. The others are empty or zero.
struct ParsedMessage {
    MessageType type = MessageType::error;
    BookUpdate book;
    std::vector<Trade> trades;  // One message can hold several trades.
    Ticker ticker;
    std::string_view error;  // A short, fixed reason, like "bad price".
};

// Turns raw BloFin JSON into typed structs.
//
// A parser reuses its memory for every message, so make one and keep it.
// Each parser must be used by only one thread.
class Parser {
public:
    // Parses one message. Never throws: a bad message gives MessageType::error.
    // The result belongs to the parser, and the next call to parse() overwrites it.
    // Copy anything you need to keep longer.
    const ParsedMessage& parse(std::string_view json) noexcept;

private:
    simdjson::dom::parser json_parser_;
    ParsedMessage message_;
};
