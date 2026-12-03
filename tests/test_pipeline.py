import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import load_config  # noqa: E402
from src.pipeline import (  # noqa: E402
    build_fraud_summary, transform, write_partitioned)
from src.risk import is_fraud, score_transaction  # noqa: E402


def test_risk_high_amount_and_foreign():
    # $6,000 + foreign country = 35 + 20 = 55 (daytime, known device, no velocity)
    score = score_transaction(6000, 14, "GB", "US", False, 0, "retail", "in_store")
    assert score == 55
    assert is_fraud(score) == 0


def test_risk_maxes_out_and_flags_fraud():
    # $6,000 + night + foreign + new device + velocity + crypto + online = 105 -> capped 100
    score = score_transaction(6000, 2, "GB", "US", True, 5, "crypto", "online")
    assert score == 100
    assert is_fraud(score) == 1


def test_risk_small_domestic_is_low():
    score = score_transaction(25, 14, "US", "US", False, 0, "grocery", "in_store")
    assert score == 0
    assert is_fraud(score) == 0


def _small_frame():
    txns = pd.DataFrame([
        {"transaction_id": "TXN-00000001", "customer_id": "CUST-0001",
         "merchant_id": "MERC-001", "timestamp": "2026-11-25 10:00:00",
         "amount_usd": 100.0, "currency": "USD", "merchant_category": "grocery",
         "channel": "in_store", "device_id": "DEV-0001", "country": "US",
         "is_fraud_label": 0},
        {"transaction_id": "TXN-00000002", "customer_id": "CUST-0001",
         "merchant_id": "MERC-002", "timestamp": "2026-11-25 10:20:00",
         "amount_usd": 9000.0, "currency": "USD", "merchant_category": "crypto",
         "channel": "online", "device_id": "DEV-0002", "country": "GB",
         "is_fraud_label": 1},
        # Exact duplicate of row 1 — pipeline must drop it.
        {"transaction_id": "TXN-00000001", "customer_id": "CUST-0001",
         "merchant_id": "MERC-001", "timestamp": "2026-11-25 10:00:00",
         "amount_usd": 100.0, "currency": "USD", "merchant_category": "grocery",
         "channel": "in_store", "device_id": "DEV-0001", "country": "US",
         "is_fraud_label": 0},
    ])
    customers = pd.DataFrame([
        {"customer_id": "CUST-0001", "home_country": "US",
         "account_age_days": 500, "credit_limit_usd": 5000}])
    return txns, customers


def test_transform_dedupes_and_scores():
    txns, customers = _small_frame()
    df = transform(txns, customers, load_config())
    assert len(df) == 2  # duplicate removed
    assert set(df.columns) >= {"risk_score", "fraud_flag", "transaction_date",
                               "is_high_value", "is_night", "txns_last_hour"}
    big = df[df["transaction_id"] == "TXN-00000002"].iloc[0]
    assert big["fraud_flag"] == 1
    assert big["is_high_value"] == 1
    small = df[df["transaction_id"] == "TXN-00000001"].iloc[0]
    assert small["fraud_flag"] == 0


def test_transform_velocity_counts_prior_hour():
    txns, customers = _small_frame()
    df = transform(txns, customers, load_config())
    # Second txn is 20 min after the first for the same customer.
    second = df[df["transaction_id"] == "TXN-00000002"].iloc[0]
    assert second["txns_last_hour"] == 1


def test_fraud_summary_totals_match():
    txns, customers = _small_frame()
    df = transform(txns, customers, load_config())
    summary = build_fraud_summary(df)
    assert len(summary) == 1
    assert summary.iloc[0]["total_transactions"] == 2
    assert summary.iloc[0]["fraud_transactions"] == 1
    assert summary.iloc[0]["total_amount_usd"] == pytest.approx(9100.0)


def test_write_partitioned_creates_dt_dirs(tmp_path):
    txns, customers = _small_frame()
    df = transform(txns, customers, load_config())
    out = tmp_path / "transactions"
    partitions = write_partitioned(df, out)
    assert len(partitions) == 1
    assert (out / "dt=2026-11-25" / "part-00000.csv").exists()
