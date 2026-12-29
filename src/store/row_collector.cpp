#include "store/row_collector.hpp"

#include <format>
#include <stdexcept>
#include <utility>

#include <arrow/api.h>

namespace {

// ---------- Arrow's errors ----------

// Arrow doesn't throw. Its functions return a Status that says whether they worked.
// This turns a bad one into an exception, like in the rest of the project.
void check(const arrow::Status& status) {
    if (!status.ok()) throw std::runtime_error("Arrow error: " + status.ToString());
}

// ---------- Converting values ----------

// The only place where a price becomes a double.
// 364659 and 100 are both exact as doubles, so the result is the double closest to 3646.59.
// Writing 3646.59 in Python gives that same double, so == works in pandas.
double to_double(std::int64_t price) { return static_cast<double>(price) / 100.0; }

// The UTC day of an arrival time. floor() rounds down, to midnight.
std::chrono::sys_days utc_day(std::int64_t arrival_us) {
    using namespace std::chrono;
    return floor<days>(sys_time<microseconds>(microseconds(arrival_us)));
}

// ---------- Column types ----------

using TypePtr = std::shared_ptr<arrow::DataType>;
using FieldPtr = std::shared_ptr<arrow::Field>;

// Real timestamps, so pandas shows dates instead of huge numbers.
TypePtr arrival_type() { return arrow::timestamp(arrow::TimeUnit::MICRO, "UTC"); }
TypePtr exchange_type() { return arrow::timestamp(arrow::TimeUnit::MILLI, "UTC"); }

// A field is a column's name and type, and whether it can be null ("there is no value").
FieldPtr always(std::string name, TypePtr type) {
    return arrow::field(std::move(name), std::move(type), /*nullable=*/false);
}
FieldPtr nullable(std::string name, TypePtr type) {
    return arrow::field(std::move(name), std::move(type), /*nullable=*/true);
}

// ---------- Building one column ----------

template <typename Builder, typename T>
void append(Builder& column, const T& value) {
    check(column.Append(value));
}

// The same for a value that can be missing.
template <typename Builder, typename T>
void append(Builder& column, const std::optional<T>& value) {
    check(value ? column.Append(*value) : column.AppendNull());
}

// Returns the column's values, and empties the builder so it can be used again.
std::shared_ptr<arrow::Array> take(arrow::ArrayBuilder& column) {
    std::shared_ptr<arrow::Array> values;
    check(column.Finish(&values));
    return values;
}

// ---------- The columns of each table ----------

// The three columns that every table starts with.
struct CommonColumns {
    arrow::Int64Builder message_offset;
    arrow::TimestampBuilder arrival_time{arrival_type(), arrow::default_memory_pool()};
    arrow::TimestampBuilder exchange_time{exchange_type(), arrow::default_memory_pool()};

    void add(std::int64_t offset, std::int64_t arrival_us,
             std::optional<std::int64_t> exchange_time_ms) {
        append(message_offset, offset);
        append(arrival_time, arrival_us);
        append(exchange_time, exchange_time_ms);
    }
};

struct QuoteColumns {
    CommonColumns common;
    arrow::DoubleBuilder bid_price;
    arrow::Int64Builder bid_size;
    arrow::DoubleBuilder ask_price;
    arrow::Int64Builder ask_size;
};

struct TradeColumns {
    CommonColumns common;
    arrow::Int64Builder trade_id;
    arrow::DoubleBuilder price;
    arrow::Int64Builder size;
    arrow::StringBuilder side;
    arrow::StringBuilder check;
};

struct LevelColumns {
    CommonColumns common;
    arrow::Int64Builder seq_id;
    arrow::BooleanBuilder is_snapshot;
    arrow::StringBuilder side;
    arrow::DoubleBuilder price;
    arrow::Int64Builder size;
};

struct EventColumns {
    CommonColumns common;
    arrow::StringBuilder type;
    arrow::Int64Builder seq_id;
};

// ---------- Building one table ----------

// Puts the common columns and a table's own columns together. `fields` and `columns` describe
// the same columns in the same order.
std::shared_ptr<arrow::Table> make_table(
    CommonColumns& common, const std::vector<FieldPtr>& fields,
    const std::vector<arrow::ArrayBuilder*>& columns,
    const std::shared_ptr<const arrow::KeyValueMetadata>& metadata) {
    std::vector<FieldPtr> all_fields = {
        always("message_offset", arrow::int64()),
        always("arrival_time", arrival_type()),
        nullable("exchange_time", exchange_type()),
    };
    std::vector<std::shared_ptr<arrow::Array>> all_columns = {
        take(common.message_offset),
        take(common.arrival_time),
        take(common.exchange_time),
    };

    all_fields.insert(all_fields.end(), fields.begin(), fields.end());
    for (arrow::ArrayBuilder* column : columns) all_columns.push_back(take(*column));

    auto table = arrow::Table::Make(arrow::schema(all_fields, metadata), all_columns);
    check(table->Validate());  // For example, every column must have the same number of rows.
    return table;
}

}  // namespace

// ---------- The tables' names ----------

// This has no "default", so the compiler warns us if we add a table and forget its name.
std::string_view name(TableId table) {
    switch (table) {
        case TableId::quotes: return "quotes";
        case TableId::trades: return "trades";
        case TableId::book_levels: return "book_levels";
        case TableId::events: return "events";
    }
    return "unknown";
}

// ---------- RowCollector ----------

struct RowCollector::Columns {
    QuoteColumns quotes;
    TradeColumns trades;
    LevelColumns levels;
    EventColumns events;

    // Notes about the data. They're saved inside every Parquet file.
    std::shared_ptr<const arrow::KeyValueMetadata> metadata;
};

RowCollector::RowCollector(std::string instrument) : columns_(std::make_unique<Columns>()) {
    columns_->metadata = arrow::key_value_metadata(
        {"instrument", "price_unit", "size_unit", "contract_size", "message_offset",
         "arrival_time", "exchange_time"},
        {std::move(instrument), "USDT per XAU", "contracts", "1 contract = 0.001 XAU",
         "position of the message in its source, starting at 0",
         "UTC, microseconds, from our own clock", "UTC, milliseconds, from BloFin's clock"});
}

// Only here does the compiler know how to destroy Columns, so this can't be in the header.
RowCollector::~RowCollector() = default;

void RowCollector::add(std::int64_t offset, const ParsedMessage& message,
                       const CleanResult& result, const Cleaner& cleaner) {
    if (offset < 0 || (last_offset_ && offset <= *last_offset_)) {
        throw std::invalid_argument(std::format("Message offset {} must be higher than {}", offset,
                                                last_offset_.value_or(-1)));
    }

    // A new UTC day needs a new part, because each day has its own folder.
    const auto date = utc_day(result.arrival_us);
    if (date_ != date) {
        finish_part();
        date_ = date;
        first_offset_ = offset;
    }
    last_offset_ = offset;
    ++messages_;

    if (missing_before_next_) {
        add_event(offset, result.arrival_us, std::nullopt, "missed_messages", std::nullopt);
        missing_before_next_ = false;
    }

    switch (message.type) {
        case MessageType::book:
            add_book(offset, message.book, result);
            add_quote(offset, message.book, result, cleaner);
            break;
        case MessageType::trades: add_trades(offset, result); break;
        case MessageType::error:
            add_event(offset, result.arrival_us, std::nullopt, "parse_error", std::nullopt);
            break;
        case MessageType::ticker: break;  // Quotes already hold the same prices.
        case MessageType::ignored: break;
    }
}

void RowCollector::add_book(std::int64_t offset, const BookUpdate& book,
                            const CleanResult& result) {
    const bool is_snapshot = book.type == BookUpdate::Type::snapshot;
    const auto event = [&](std::string_view type) {
        add_event(offset, result.arrival_us, book.exchange_time_ms, type, book.seq_id);
    };

    // The cleaner reports a gap or crossed book only once. Every update after it is
    // out_of_sync, which has no event, so a long period is only its start and a snapshot.
    if (result.outcome == MessageOutcome::sequence_gap) event("gap");
    if (result.outcome == MessageOutcome::crossed_book) event("crossed_book");
    if (result.outcome != MessageOutcome::accepted) return;
    if (is_snapshot) event("snapshot");

    LevelColumns& levels = columns_->levels;
    const auto add_side = [&](const std::vector<PriceLevel>& changes, std::string_view side) {
        for (const PriceLevel& level : changes) {
            levels.common.add(offset, result.arrival_us, book.exchange_time_ms);
            append(levels.seq_id, book.seq_id);
            append(levels.is_snapshot, is_snapshot);
            append(levels.side, side);
            append(levels.price, to_double(level.price));
            append(levels.size, level.size);  // 0 means that the price was removed.
        }
    };
    add_side(book.bids, "bid");
    add_side(book.asks, "ask");
}

void RowCollector::add_quote(std::int64_t offset, const BookUpdate& book,
                             const CleanResult& result, const Cleaner& cleaner) {
    if (!cleaner.book_in_sync()) return;  // The prices may be wrong.

    const auto same = [](const std::optional<PriceLevel>& a, const std::optional<PriceLevel>& b) {
        if (!a || !b) return !a && !b;  // Two empty sides are the same.
        return a->price == b->price && a->size == b->size;
    };
    const Quote quote{cleaner.book().best_bid(), cleaner.book().best_ask()};
    if (last_quote_ && same(last_quote_->bid, quote.bid) && same(last_quote_->ask, quote.ask)) {
        return;
    }
    last_quote_ = quote;

    // An empty side gives nulls, because a price of 0 would look like a real price.
    const auto price = [](const std::optional<PriceLevel>& level) {
        return level ? std::optional(to_double(level->price)) : std::nullopt;
    };
    const auto size = [](const std::optional<PriceLevel>& level) {
        return level ? std::optional(level->size) : std::nullopt;
    };

    QuoteColumns& quotes = columns_->quotes;
    quotes.common.add(offset, result.arrival_us, book.exchange_time_ms);
    append(quotes.bid_price, price(quote.bid));
    append(quotes.bid_size, size(quote.bid));
    append(quotes.ask_price, price(quote.ask));
    append(quotes.ask_size, size(quote.ask));
}

void RowCollector::add_trades(std::int64_t offset, const CleanResult& result) {
    TradeColumns& trades = columns_->trades;
    for (const CleanTrade& clean : result.trades) {
        const Trade& trade = clean.trade;
        if (is_rejected(clean.outcome)) {
            add_event(offset, result.arrival_us, trade.exchange_time_ms, "rejected_trade",
                      std::nullopt);
            continue;
        }
        trades.common.add(offset, result.arrival_us, trade.exchange_time_ms);
        append(trades.trade_id, trade.trade_id);
        append(trades.price, to_double(trade.price));
        append(trades.size, trade.size);
        append(trades.side, std::string_view(trade.side == Side::buy ? "buy" : "sell"));
        append(trades.check, name(clean.outcome));  // "accepted", "suspicious" or "unchecked".
    }
}

void RowCollector::add_event(std::int64_t offset, std::int64_t arrival_us,
                             std::optional<std::int64_t> exchange_time_ms, std::string_view type,
                             std::optional<std::int64_t> seq_id) {
    EventColumns& events = columns_->events;
    events.common.add(offset, arrival_us, exchange_time_ms);
    append(events.type, type);
    append(events.seq_id, seq_id);
}

void RowCollector::finish_part() {
    if (!date_) return;

    BatchPart part;
    part.first_offset = first_offset_;
    part.last_offset = *last_offset_;
    part.date = *date_;

    const auto set = [&](TableId id, std::shared_ptr<arrow::Table> table) {
        part.tables[static_cast<std::size_t>(id)] = std::move(table);
    };
    const auto& metadata = columns_->metadata;

    QuoteColumns& quotes = columns_->quotes;
    set(TableId::quotes,
        make_table(quotes.common,
                   {nullable("bid_price", arrow::float64()), nullable("bid_size", arrow::int64()),
                    nullable("ask_price", arrow::float64()), nullable("ask_size", arrow::int64())},
                   {&quotes.bid_price, &quotes.bid_size, &quotes.ask_price, &quotes.ask_size},
                   metadata));

    TradeColumns& trades = columns_->trades;
    set(TableId::trades,
        make_table(trades.common,
                   {always("trade_id", arrow::int64()), always("price", arrow::float64()),
                    always("size", arrow::int64()), always("side", arrow::utf8()),
                    always("check", arrow::utf8())},
                   {&trades.trade_id, &trades.price, &trades.size, &trades.side, &trades.check},
                   metadata));

    LevelColumns& levels = columns_->levels;
    set(TableId::book_levels,
        make_table(levels.common,
                   {always("seq_id", arrow::int64()), always("is_snapshot", arrow::boolean()),
                    always("side", arrow::utf8()), always("price", arrow::float64()),
                    always("size", arrow::int64())},
                   {&levels.seq_id, &levels.is_snapshot, &levels.side, &levels.price,
                    &levels.size},
                   metadata));

    EventColumns& events = columns_->events;
    set(TableId::events,
        make_table(events.common,
                   {always("type", arrow::utf8()), nullable("seq_id", arrow::int64())},
                   {&events.type, &events.seq_id}, metadata));

    batch_.parts.push_back(std::move(part));
    date_.reset();
}

RowBatch RowCollector::finish() {
    finish_part();
    messages_ = 0;
    return std::exchange(batch_, {});  // Returns the batch, and leaves an empty one behind.
}
