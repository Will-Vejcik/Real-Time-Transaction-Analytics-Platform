"""
Transaction generator (Step 1, Person A).

Creates realistic fake trades and sends them to the Kafka topic 'transactions'.
It also plants problems on purpose so we can later check if our pipeline catches them:
  - duplicates:        the exact same message sent twice (same transaction_id)
  - huge_size:         an order far bigger than normal
  - off_market_price:  a price far away from the current market price
  - rapid_fire:        one account sending a burst of trades within one second

The answers ("ground truth") go to a separate CSV file, NOT into the messages,
so the rest of the system can't cheat by reading the label.

Examples:
  python transaction_generator.py --count 20 --dry-run          # print, don't send
  python transaction_generator.py --count 100000 --rate 0       # send 100k as fast as possible
  python transaction_generator.py --count 5000 --rate 100       # 100 per second, like a live feed
"""
import argparse
import csv
import json
import math
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

TOPIC = "transactions"

# Starting prices. Placeholder until the real market feed (Person B) is connected.
BASE_PRICES = {"BTC-USD": 60000.0, "ETH-USD": 3000.0, "SOL-USD": 150.0}
# How often each symbol is traded (BTC most popular).
SYMBOL_WEIGHTS = {"BTC-USD": 0.5, "ETH-USD": 0.35, "SOL-USD": 0.15}

NUM_ACCOUNTS = 2000


class TransactionGenerator:
    """Makes the stream of transactions. Knows nothing about Kafka, so it's easy to test."""

    def __init__(self, seed=42, dup_rate=0.01, anomaly_rate=0.005,
                 start_time=None, events_per_second=100):
        self.rng = random.Random(seed)
        self.dup_rate = dup_rate
        self.anomaly_rate = anomaly_rate
        self.prices = dict(BASE_PRICES)
        self.clock = start_time or datetime.now(timezone.utc)
        self.step = timedelta(seconds=1 / events_per_second)
        self.symbols = list(SYMBOL_WEIGHTS)
        self.weights = list(SYMBOL_WEIGHTS.values())

    # ---- helpers -------------------------------------------------------
    def _new_id(self):
        # Seeded, so the same seed always gives the same IDs.
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _tick(self):
        """Move the simulated clock forward and nudge every price a little (random walk)."""
        self.clock += self.step
        for s in self.prices:
            self.prices[s] *= math.exp(self.rng.gauss(0, 0.0005))

    def _normal_trade(self, account_id=None, symbol=None):
        symbol = symbol or self.rng.choices(self.symbols, self.weights)[0]
        market = self.prices[symbol]
        # Most orders are small, a few are big: log-normal dollar size, median about $500.
        notional = self.rng.lognormvariate(math.log(500), 1.2)
        price = market * (1 + self.rng.gauss(0, 0.0005))  # within a few cents of market
        return {
            "transaction_id": self._new_id(),
            "timestamp": self.clock.isoformat(),
            "account_id": account_id or f"ACC{self.rng.randint(1, NUM_ACCOUNTS):05d}",
            "symbol": symbol,
            "side": self.rng.choice(["buy", "sell"]),
            "quantity": round(notional / price, 6),
            "price": round(price, 2),
        }

    # ---- planted anomalies ---------------------------------------------
    def _huge_size(self):
        tx = self._normal_trade()
        tx["quantity"] = round(tx["quantity"] * self.rng.uniform(200, 1000), 6)
        return [(tx, "huge_size")]

    def _off_market_price(self):
        tx = self._normal_trade()
        tx["price"] = round(tx["price"] * self.rng.choice([0.75, 0.8, 1.2, 1.25]), 2)
        return [(tx, "off_market_price")]

    def _rapid_fire(self):
        account = f"ACC{self.rng.randint(1, NUM_ACCOUNTS):05d}"
        symbol = self.rng.choices(self.symbols, self.weights)[0]
        burst = []
        for _ in range(self.rng.randint(8, 15)):
            tx = self._normal_trade(account_id=account, symbol=symbol)
            burst.append((tx, "rapid_fire"))
            self.clock += timedelta(milliseconds=self.rng.randint(20, 80))
        return burst

    # ---- main stream ---------------------------------------------------
    def stream(self, count):
        """
        Yields (message, label) pairs until `count` unique transactions are made.
        label is None for normal trades, otherwise the planted problem type.
        Duplicates are extra on top of `count`.
        """
        made = 0
        while made < count:
            self._tick()
            if self.rng.random() < self.anomaly_rate:
                kind = self.rng.choice([self._huge_size, self._off_market_price, self._rapid_fire])
                batch = kind()[: count - made]
            else:
                batch = [(self._normal_trade(), None)]

            for tx, label in batch:
                made += 1
                yield tx, label
                if self.rng.random() < self.dup_rate:
                    yield dict(tx), "duplicate"


# ---- Kafka sending -----------------------------------------------------
def make_producer(args):
    from confluent_kafka import Producer  # imported here so --dry-run and tests work without it

    failures = []

    def on_delivery(err, msg):
        if err is not None:
            failures.append(err)

    producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})
    return producer, on_delivery, failures


def main():
    p = argparse.ArgumentParser(description="Send fake transactions to Kafka.")
    p.add_argument("--count", type=int, default=1000, help="unique transactions to make")
    p.add_argument("--rate", type=float, default=100, help="messages per second (0 = as fast as possible)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--dup-rate", type=float, default=0.01, help="share of messages sent twice")
    p.add_argument("--anomaly-rate", type=float, default=0.005, help="chance each step plants an anomaly")
    p.add_argument("--bootstrap", default="localhost:9092", help="Kafka address")
    p.add_argument("--ground-truth", default="data/ground_truth.csv")
    p.add_argument("--dry-run", action="store_true", help="print messages instead of sending")
    args = p.parse_args()

    gen = TransactionGenerator(seed=args.seed, dup_rate=args.dup_rate,
                               anomaly_rate=args.anomaly_rate,
                               events_per_second=args.rate or 1000)

    producer = on_delivery = None
    failures = []
    if not args.dry_run:
        producer, on_delivery, failures = make_producer(args)

    os.makedirs(os.path.dirname(args.ground_truth) or ".", exist_ok=True)
    sent, labels = 0, {}
    start = time.monotonic()

    with open(args.ground_truth, "w", newline="") as f:
        truth = csv.writer(f)
        truth.writerow(["transaction_id", "label"])

        for tx, label in gen.stream(args.count):
            if label:
                truth.writerow([tx["transaction_id"], label])
                labels[label] = labels.get(label, 0) + 1

            if args.dry_run:
                print(json.dumps(tx), f"  <- {label}" if label else "")
            else:
                while True:
                    try:
                        # Key = symbol, so all trades for one symbol stay in order.
                        producer.produce(TOPIC, key=tx["symbol"], value=json.dumps(tx),
                                         on_delivery=on_delivery)
                        break
                    except BufferError:      # local send queue is full: wait a moment
                        producer.poll(0.5)
                producer.poll(0)
            sent += 1

            if args.rate > 0:                # pace ourselves to the target rate
                wait = sent / args.rate - (time.monotonic() - start)
                if wait > 0:
                    time.sleep(wait)
            if sent % 10000 == 0:
                print(f"... {sent} messages sent")

    if producer:
        producer.flush()

    print(f"\nSent {sent} messages ({args.count} unique) in {time.monotonic() - start:.1f}s")
    print("Planted:", labels or "none")
    print(f"Ground truth written to {args.ground_truth}")
    if failures:
        print(f"WARNING: {len(failures)} messages failed to deliver. First error: {failures[0]}")


if __name__ == "__main__":
    main()