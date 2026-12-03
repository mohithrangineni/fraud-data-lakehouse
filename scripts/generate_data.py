#!/usr/bin/env python3
"""Generate synthetic fraud-lakehouse data.

All data is synthetic and seeded — same seed, same output. No real
personal data, no employer data, no real card numbers.

Outputs (under data/raw/):
  customers.csv    — 200 synthetic customers (CUST-0001 …)
  merchants.csv    — 50 synthetic merchants (MERC-001 …)
  transactions.csv — N synthetic transactions (TXN-00000001 …)

The fraud label is generated from the same risk signals the pipeline
scores on (high amount, night, foreign country, new device, velocity),
so the label and the pipeline's fraud_flag mostly agree — by design.
The point of this project is the pipeline engineering, not a tuned model.
"""
from __future__ import annotations

import argparse
import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import load_config, project_root, resolve  # noqa: E402

COUNTRIES = ["US", "US", "US", "US", "CA", "GB", "DE", "IN", "SG", "AE"]
CATEGORIES = ["grocery", "electronics", "travel", "dining", "retail",
              "crypto", "gambling", "fuel", "health", "streaming"]
CHANNELS = ["online", "in_store", "mobile"]
CURRENCIES = ["USD"]


def generate_customers(rng: random.Random, n: int) -> list[dict]:
    customers = []
    for i in range(1, n + 1):
        customers.append({
            "customer_id": f"CUST-{i:04d}",
            "home_country": rng.choice(COUNTRIES),
            "account_age_days": rng.randint(30, 3650),
            "credit_limit_usd": rng.choice([1000, 2500, 5000, 10000, 20000]),
        })
    return customers


def generate_merchants(rng: random.Random, n: int) -> list[dict]:
    merchants = []
    for i in range(1, n + 1):
        merchants.append({
            "merchant_id": f"MERC-{i:03d}",
            "merchant_category": rng.choice(CATEGORIES),
            "merchant_country": rng.choice(COUNTRIES),
        })
    return merchants


def generate_transactions(rng: random.Random, customers, merchants,
                          n_rows: int, start_date: str, n_days: int) -> list[dict]:
    start = datetime.fromisoformat(start_date)
    cust_by_id = {c["customer_id"]: c for c in customers}
    rows: list[dict] = []
    # Track per-customer recent timestamps for the velocity signal.
    recent: dict[str, list[datetime]] = {}
    seen_devices: dict[str, set[str]] = {}
    for i in range(1, n_rows + 1):
        cust = rng.choice(customers)
        merch = rng.choice(merchants)
        ts = start + timedelta(
            days=rng.randrange(n_days),
            hours=rng.randrange(24),
            minutes=rng.randrange(60),
            seconds=rng.randrange(60),
        )
        # Log-normal-ish amounts: mostly small, occasionally very large.
        amount = round(min(rng.lognormvariate(4.2, 1.1), 12000.0), 2)
        amount = max(amount, 1.0)
        device_id = f"DEV-{rng.randrange(1, 400):04d}"
        is_new_device = device_id not in seen_devices.setdefault(cust["customer_id"], set())
        seen_devices[cust["customer_id"]].add(device_id)
        # Foreign transaction ~15% of the time.
        country = cust["home_country"] if rng.random() > 0.15 else rng.choice(COUNTRIES)
        # Velocity: transactions by this customer in the previous hour.
        history = recent.setdefault(cust["customer_id"], [])
        txns_last_hour = sum(1 for t in history if 0 <= (ts - t).total_seconds() <= 3600)
        history.append(ts)
        # Fraud-pattern injection (~4% of rows): a small population that
        # combines the risk signals at once (large amount, night hour,
        # foreign country, unseen device, high-risk category, online).
        # Without this, 1,000 sparse transactions almost never stack
        # enough signals to cross the fraud threshold — which is itself
        # a realistic property of the scoring, not a bug in it.
        # These rows are labelled fraud (90% of the time).
        is_pattern = rng.random() < 0.04
        if is_pattern:
            ts = ts.replace(hour=rng.randrange(0, 6))
            amount = round(rng.uniform(1500, 9000), 2)
            country = rng.choice([c for c in COUNTRIES
                                  if c != cust["home_country"]])
            device_id = f"DEV-9{rng.randrange(100, 999):03d}"
            is_new_device = True
            merch = rng.choice([m for m in merchants
                                if m["merchant_category"] in ("crypto", "gambling")]
                               or [merch])
            channel = "online"
            is_fraud_label = 1 if rng.random() < 0.9 else 0
        else:
            # Synthetic label: fraud probability rises with the risk signals.
            fraud_prob = 0.01
            if amount > 5000:
                fraud_prob += 0.25
            if ts.hour <= 5:
                fraud_prob += 0.05
            if country != cust["home_country"]:
                fraud_prob += 0.10
            if is_new_device:
                fraud_prob += 0.05
            if txns_last_hour > 3:
                fraud_prob += 0.20
            if merch["merchant_category"] in ("crypto", "gambling"):
                fraud_prob += 0.10
            is_fraud_label = 1 if rng.random() < fraud_prob else 0
            channel = rng.choice(CHANNELS)
        rows.append({
            "transaction_id": f"TXN-{i:08d}",
            "customer_id": cust["customer_id"],
            "merchant_id": merch["merchant_id"],
            "timestamp": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "amount_usd": amount,
            "currency": "USD",
            "merchant_category": merch["merchant_category"],
            "channel": channel,
            "device_id": device_id,
            "country": country,
            "is_fraud_label": is_fraud_label,
        })
    rows.sort(key=lambda r: r["timestamp"])
    # Re-number IDs after sorting so IDs are in timestamp order.
    for j, r in enumerate(rows, start=1):
        r["transaction_id"] = f"TXN-{j:08d}"
    return rows


def _write_csv(path: Path, rows: list[dict]) -> None:
    import csv
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    cfg = load_config()
    gen = cfg.get("generator", {})
    parser = argparse.ArgumentParser(description="Generate synthetic transaction data")
    parser.add_argument("--rows", type=int, default=gen.get("default_rows", 1000))
    parser.add_argument("--seed", type=int, default=gen.get("seed", 42))
    parser.add_argument("--customers", type=int, default=gen.get("n_customers", 200))
    parser.add_argument("--merchants", type=int, default=gen.get("n_merchants", 50))
    parser.add_argument("--start-date", default=gen.get("start_date", "2026-11-25"))
    parser.add_argument("--days", type=int, default=gen.get("n_days", 8))
    args = parser.parse_args()

    rng = random.Random(args.seed)
    customers = generate_customers(rng, args.customers)
    merchants = generate_merchants(rng, args.merchants)
    txns = generate_transactions(rng, customers, merchants,
                                 args.rows, args.start_date, args.days)
    root = project_root()
    _write_csv(root / "data" / "raw" / "customers.csv", customers)
    _write_csv(root / "data" / "raw" / "merchants.csv", merchants)
    _write_csv(root / "data" / "raw" / "transactions.csv", txns)
    n_fraud = sum(r["is_fraud_label"] for r in txns)
    print(f"[generate] wrote data/raw/customers.csv ({len(customers)} rows)")
    print(f"[generate] wrote data/raw/merchants.csv ({len(merchants)} rows)")
    print(f"[generate] wrote data/raw/transactions.csv ({len(txns)} rows, "
          f"{n_fraud} labelled fraud, {n_fraud / len(txns):.1%})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
