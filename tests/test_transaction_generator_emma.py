"""Run with:  pytest   (no Kafka needed)"""
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from transaction_generator_emma import BASE_PRICES, TransactionGenerator  # noqa: E402

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
FIELDS = {"transaction_id", "timestamp", "account_id", "symbol", "side", "quantity", "price"}


def make(count=5000, **kw):
    return list(TransactionGenerator(seed=7, start_time=START, **kw).stream(count))


def test_same_seed_gives_same_data():
    assert make(500) == make(500)


def test_unique_count_matches_request():
    out = make(5000)
    unique_ids = {tx["transaction_id"] for tx, label in out if label != "duplicate"}
    assert len(unique_ids) == 5000


def test_every_message_has_the_agreed_fields():
    for tx, _ in make(1000):
        assert set(tx) == FIELDS
        assert tx["symbol"] in BASE_PRICES
        assert tx["side"] in ("buy", "sell")
        assert tx["quantity"] > 0 and tx["price"] > 0


def test_duplicates_are_exact_copies_of_an_earlier_message():
    out = make(5000)
    seen = {}
    dups = 0
    for tx, label in out:
        if label == "duplicate":
            dups += 1
            assert seen[tx["transaction_id"]] == tx
        else:
            seen[tx["transaction_id"]] = tx
    assert dups > 0


def test_all_anomaly_types_get_planted():
    labels = {label for _, label in make(20000)}
    assert {"huge_size", "off_market_price", "rapid_fire", "duplicate"} <= labels


def test_no_anomalies_when_rates_are_zero():
    assert all(label is None for _, label in make(2000, dup_rate=0, anomaly_rate=0))