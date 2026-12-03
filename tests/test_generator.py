import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.generate_data import (  # noqa: E402
    generate_customers, generate_merchants, generate_transactions)


def _make(n=50, seed=42):
    rng = random.Random(seed)
    customers = generate_customers(rng, 10)
    merchants = generate_merchants(rng, 5)
    txns = generate_transactions(rng, customers, merchants, n, "2026-11-25", 8)
    return customers, merchants, txns


def test_generator_is_deterministic():
    _, _, a = _make()
    _, _, b = _make()
    assert a == b


def test_generator_columns_and_amounts():
    _, _, txns = _make()
    assert len(txns) == 50
    required = {"transaction_id", "customer_id", "merchant_id", "timestamp",
                "amount_usd", "currency", "merchant_category", "channel",
                "device_id", "country", "is_fraud_label"}
    assert required <= set(txns[0].keys())
    assert all(t["amount_usd"] > 0 for t in txns)
    assert all(t["is_fraud_label"] in (0, 1) for t in txns)
    assert len({t["transaction_id"] for t in txns}) == 50


def test_generator_different_seed_differs():
    _, _, a = _make(seed=42)
    _, _, b = _make(seed=99)
    assert a != b


def test_customers_and_merchants_have_ids():
    customers, merchants, _ = _make()
    assert customers[0]["customer_id"] == "CUST-0001"
    assert merchants[0]["merchant_id"] == "MERC-001"
    assert all(c["home_country"] for c in customers)
