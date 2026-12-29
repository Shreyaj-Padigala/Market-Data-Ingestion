"""Makes a recording with everything that can go wrong, for crash_test.sh.

Usage: python3 scripts/make_recording.py <new file> <number of messages>

It's always the same for the same number of messages. It has snapshots, gaps, crossed books,
repeated trades, broken JSON and damaged lines, and it crosses midnight UTC halfway.
"""

import json
import random
import sys

MIDNIGHT_US = 1_798_416_000_000_000  # 2026-12-28 00:00:00 UTC.
STEP_US = 100_000


def book(action, previous, number, bids, asks):
    def levels(side):
        return [[f"{price / 100:.2f}", str(size)] for price, size in side]
    return {"arg": {"channel": "books", "instId": "XAU-USDT"}, "action": action,
            "data": {"asks": levels(asks), "bids": levels(bids), "ts": "1798415999000",
                     "prevSeqId": str(previous), "seqId": str(number)}}


def trade(number):
    return {"arg": {"channel": "trades", "instId": "XAU-USDT"},
            "data": [{"instId": "XAU-USDT", "tradeId": str(number), "price": "3650.00",
                      "size": str(number % 9 + 1), "side": "buy", "ts": "1798415999000"}]}


def main():
    if len(sys.argv) != 3:
        sys.exit("Usage: python3 make_recording.py <new file> <number of messages>")
    count = int(sys.argv[2])
    rng = random.Random(1)
    arrival = MIDNIGHT_US - count // 2 * STEP_US
    number = 100  # The last seqId.
    trades = 0

    with open(sys.argv[1], "x", encoding="utf-8", newline="\n") as file:
        for i in range(count):
            chance = rng.random()
            if i == 0:
                message = {"event": "subscribe", "arg": {"channel": "books"}}
            elif i == 1 or chance < 0.005:  # A snapshot, about every 200 messages.
                number += 1
                bids = [(364_990 - 10 * n, rng.randint(1, 99)) for n in range(50)]
                asks = [(365_010 + 10 * n, rng.randint(1, 99)) for n in range(50)]
                message = book("snapshot", 0, number, bids, asks)
            elif chance < 0.007:  # A gap: one update is missing before this one.
                message = book("update", number + 1, number + 2, [(364_990, 5)], [])
                number += 2
            elif chance < 0.008:  # A crossed book.
                message = book("update", number, number + 1, [(366_000, 5)], [])
                number += 1
            elif chance < 0.15:
                trades += 1
                message = trade(trades)
            elif chance < 0.17 and trades > 0:  # A repeated trade, sometimes a very old one.
                message = trade(rng.randint(max(1, trades - 500), trades))
            elif chance < 0.175:
                message = {"arg": {"channel": "unknown"}}
            else:
                bids = [(364_990 - 10 * rng.randrange(50), rng.randint(0, 99)) for _ in range(5)]
                asks = [(365_010 + 10 * rng.randrange(50), rng.randint(0, 99)) for _ in range(5)]
                message = book("update", number, number + 1, bids, asks)
                number += 1
            arrival += rng.randrange(2 * STEP_US)
            file.write(f"{arrival} {json.dumps(message, separators=(',', ':'))}\n")
            if chance > 0.999:
                file.write("a damaged line\n")


if __name__ == "__main__":
    main()
