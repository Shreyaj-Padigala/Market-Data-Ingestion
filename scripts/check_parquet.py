"""Checks the Parquet files that recording_to_parquet made, and prints what's in them.

Usage: python scripts/check_parquet.py <folder of one recording> [more folders]
Needs: pandas and pyarrow. It only reads, and never changes a file.

It doesn't share any code with the C++ program, so a mistake there can't hide itself here.
The exit code is 0 if everything is fine, and 1 if it found a problem.
"""

import heapq
import json
import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

TABLES = ["quotes", "trades", "book_levels", "events"]
QUOTE_COLUMNS = ["bid_price", "bid_size", "ask_price", "ask_size"]
MAX_EXAMPLES = 5  # Rows shown for each problem.
CHUNK = 200_000  # Rows of book_levels turned into Python values at a time, to save memory.


class Results:
    """Prints the result of each check, and counts the problems."""

    def __init__(self):
        self.problems = 0

    def check(self, description, bad, total=None):
        """`bad` holds everything that's wrong: a list, or some rows of a table."""
        of_total = f" (looked at {total:,})" if total is not None else ""
        if len(bad) == 0:
            print(f"  ok       {description}{of_total}")
            return
        self.problems += 1
        print(f"  PROBLEM  {description}: {len(bad):,} wrong{of_total}")
        self.show(bad)

    def note(self, description, unusual):
        """For things that are worth knowing, but that BloFin can cause without any mistake."""
        if len(unusual) > 0:
            print(f"  note     {description}: {len(unusual):,}")
            self.show(unusual)

    @staticmethod
    def show(rows):
        if isinstance(rows, pd.DataFrame):
            text = rows.head(MAX_EXAMPLES).to_string()
        else:
            text = "\n".join(str(row) for row in rows[:MAX_EXAMPLES])
        print("             " + text.replace("\n", "\n             "))


# ---------- Files and batches ----------


def check_files(folder, results):
    """Compares the manifests with the files. Returns the good files of each table, in order."""
    print("\nFiles and batches")
    # The names start with the first offset, with zeros in front, so sorting them is enough.
    manifests = [json.loads(path.read_text())
                 for path in sorted((folder / "_manifests").glob("*.json"))]
    results.check("there is at least one complete batch", [] if manifests else [str(folder)])

    # Each batch must start right after the one before it.
    missing = []
    expected_first = 0
    for manifest in manifests:
        if manifest["first_offset"] != expected_first:
            missing.append(f"expected offset {expected_first}, but the next batch starts at "
                           f"{manifest['first_offset']}")
        expected_first = manifest["last_offset"] + 1
    results.check("no missing or overlapping batches", missing, len(manifests))

    files = {table: [] for table in TABLES}
    damaged = []
    listed = set()
    for manifest in manifests:
        for entry in manifest["files"]:
            path = folder / entry["path"]
            listed.add(path)
            if not path.exists():
                damaged.append(f"missing: {entry['path']}")
            elif path.stat().st_size != entry["bytes"]:
                damaged.append(f"wrong size: {entry['path']}")
            elif pq.read_metadata(path).num_rows != entry["rows"]:
                damaged.append(f"wrong number of rows: {entry['path']}")
            else:
                files[entry["table"]].append(path)
    results.check("every file has the size and rows from its manifest", damaged, len(listed))

    # rglob() also finds the writer's temporary files, whose names start with a dot.
    on_disk = [path for table in TABLES for path in (folder / table).rglob("*") if path.is_file()]
    extra = [path for path in on_disk if path not in listed]
    extra += (folder / "_manifests").glob("*.pending")
    results.check("no files from unfinished batches", [str(path) for path in extra])
    return files


def load(files):
    """Reads one table. Each file's name and folder must agree with the rows in it."""
    parts = []
    misplaced = []
    for path in files:
        # partitioning=None: don't make an extra column out of the folder name (date=...).
        part = pd.read_parquet(path, partitioning=None)
        first, last = (int(number) for number in path.stem.split("-"))
        day = path.parent.name.removeprefix("date=")
        right = (part["message_offset"].between(first, last)
                 & (part["arrival_time"].dt.floor("D") == pd.Timestamp(day, tz="UTC")))
        if not right.all():
            misplaced.append(f"{(~right).sum()} rows don't belong in {path}")
        parts.append(part)
    return pd.concat(parts, ignore_index=True), misplaced


# ---------- Printing ----------


def print_table(name, table):
    print(f"\n{name}: {len(table):,} rows")
    if table.empty:
        return
    print(table.head(3).to_string(index=False))

    numbers = [column for column in ["bid_price", "bid_size", "ask_price", "ask_size",
                                     "price", "size"] if column in table]
    if numbers:
        statistics = table[numbers].describe().loc[["mean", "min", "50%", "max"]]
        print(statistics.rename(index={"50%": "median"}).round(2).to_string())
    for column in ["side", "check", "type", "is_snapshot"]:
        if column in table:
            counts = table[column].value_counts()
            print(f"  {column}: " + ", ".join(f"{key} {count:,}" for key, count in counts.items()))
    if name == "quotes":
        spread = table["ask_price"] - table["bid_price"]
        print(f"  spread: mean {spread.mean():.4f}, median {spread.median():.2f}, "
              f"max {spread.max():.2f}")


# ---------- The order book ----------


class Side:
    """One side of the order book. `choose` is max for bids and min for asks."""

    def __init__(self, choose):
        self.choose = choose
        self.clear()

    def clear(self):
        self.sizes = {}  # Price -> size.
        self.best_price = None  # None means that we have to search for it.

    def set(self, price, size):
        if size == 0:  # The price was removed.
            self.sizes.pop(price, None)
            if price == self.best_price:
                self.best_price = None
        else:
            self.sizes[price] = size
            if self.best_price is not None:
                self.best_price = self.choose(self.best_price, price)

    def best(self):
        """Returns (price, size), or two Nones if this side is empty."""
        if not self.sizes:
            return None, None
        # Searching the whole side is slow, so only do it after the best price was removed.
        if self.best_price is None:
            self.best_price = self.choose(self.sizes)
        return self.best_price, self.sizes[self.best_price]


def level_rows(levels):
    """Gives the rows of book_levels one by one, as plain Python values."""
    for start in range(0, len(levels), CHUNK):
        chunk = levels.iloc[start:start + CHUNK]
        yield from zip(*(chunk[column].tolist()
                         for column in ["message_offset", "side", "price", "size"]))


def rebuild_quotes(levels, events):
    """Rebuilds the order book from book_levels. Returns each change of the best prices as
    (message_offset, bid_price, bid_size, ask_price, ask_size)."""
    bids, asks = Side(max), Side(min)
    quotes = []

    def finish_message(offset):
        quote = bids.best() + asks.best()
        if not quotes or quote != quotes[-1][1:]:
            quotes.append((offset, *quote))

    # A snapshot replaces the whole book. A snapshot of an empty book has no rows in
    # book_levels, so give it one here that changes nothing.
    snapshots = set(events.loc[events["type"] == "snapshot", "message_offset"].tolist())
    empty = snapshots - set(levels["message_offset"].unique().tolist())
    rows = level_rows(levels)
    if empty:
        extra = [(offset, "bid", 0.0, 0) for offset in sorted(empty)]
        rows = heapq.merge(rows, extra, key=lambda row: row[0])

    current = None
    for offset, side, price, size in rows:
        if offset != current:  # A new message starts here, so the one before it is complete.
            if current is not None:
                finish_message(current)
            current = offset
            if offset in snapshots:
                bids.clear()
                asks.clear()
        (bids if side == "bid" else asks).set(price, size)
    if current is not None:
        finish_message(current)
    return quotes


def check_book(quotes, levels, events, results):
    # NaN is how pandas shows "no value". Use None instead, because NaN is never equal to NaN.
    stored = quotes[["message_offset", *QUOTE_COLUMNS]].astype(object)
    stored = stored.where(stored.notna(), None)
    stored = {row[0]: row for row in stored.itertuples(index=False, name=None)}
    rebuilt = {row[0]: row for row in rebuild_quotes(levels, events)}

    wrong = [f"offset {offset}: quotes has {stored.get(offset)}, the book gives "
             f"{rebuilt.get(offset)}"
             for offset in sorted(stored.keys() | rebuilt.keys())
             if stored.get(offset) != rebuilt.get(offset)]
    results.check("the rebuilt order book gives exactly the same quotes", wrong, len(rebuilt))

    marked = set(levels.loc[levels["is_snapshot"], "message_offset"].unique().tolist())
    snapshots = set(events.loc[events["type"] == "snapshot", "message_offset"].tolist())
    results.check("every snapshot in book_levels has an event", sorted(marked - snapshots),
                  len(marked))


# ---------- The rows ----------


def check_rows(tables, results):
    # What makes a row unique in each table. Two rejected trades in one message can give two
    # equal events, and that's right, so they aren't checked.
    events = tables["events"]
    unique = {
        "quotes": (tables["quotes"], ["message_offset"]),
        "trades": (tables["trades"], ["trade_id"]),
        "book_levels": (tables["book_levels"], ["message_offset", "side", "price"]),
        "events": (events[events["type"] != "rejected_trade"], ["message_offset", "type"]),
    }
    for name, (table, columns) in unique.items():
        results.check(f"{name}: no duplicates of {' + '.join(columns)}",
                      table[table.duplicated(columns, keep=False)], len(table))

    for name, table in tables.items():
        backwards = table["message_offset"].diff() < 0
        results.check(f"{name}: message_offset never goes backwards", table[backwards], len(table))
        backwards = table["arrival_time"].diff() < pd.Timedelta(0)
        results.check(f"{name}: arrival_time never goes backwards", table[backwards], len(table))
        # Compare with the last known time, because exchange_time can be empty.
        times = table["exchange_time"].dropna()
        results.note(f"{name}: BloFin's exchange_time goes backwards",
                     table.loc[times.index[times.diff() < pd.Timedelta(0)]])

    quotes = tables["quotes"]
    results.check("quotes: the bid is always below the ask",
                  quotes[quotes["bid_price"] >= quotes["ask_price"]], len(quotes))


# ---------- One recording ----------


def check_folder(folder):
    print(f"==== {folder}")
    results = Results()
    files = check_files(folder, results)
    if not all(files.values()):
        print("\nAt least one table has no usable files, so the rows can't be checked.")
        return max(results.problems, 1)

    print("\nMetadata")
    for key, value in pq.read_metadata(files["quotes"][0]).metadata.items():
        if key != b"ARROW:schema":  # Arrow's own description, which isn't readable text.
            print(f"  {key.decode()}: {value.decode()}")

    tables = {}
    misplaced = []
    for name in TABLES:
        tables[name], wrong = load(files[name])
        misplaced += wrong
        print_table(name, tables[name])

    print("\nRows")
    results.check("every row is in the right file and date folder", misplaced)
    check_rows(tables, results)
    check_book(tables["quotes"], tables["book_levels"], tables["events"], results)

    print(f"\n{'Everything is fine' if results.problems == 0 else 'PROBLEMS FOUND'}: "
          f"{results.problems} problems\n")
    return results.problems


def main():
    if len(sys.argv) < 2:
        sys.exit("Usage: python check_parquet.py <folder of one recording> [more folders]")
    problems = 0
    for argument in sys.argv[1:]:
        if not (Path(argument) / "_manifests").is_dir():
            print(f"{argument} isn't a folder made by recording_to_parquet: it has no _manifests")
            problems += 1
            continue
        problems += check_folder(Path(argument))
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
