"""Batch pipeline (pandas engine).

Steps: load raw CSVs -> clean -> dedupe -> enrich (date/hour, flags) ->
velocity features -> risk score (src.risk) -> partitioned writes ->
daily fraud summary + customer features.

Partitioned layout (Delta Lake / Iceberg-style directory partitioning;
plain CSV files inside each partition so the demo needs no Delta/JVM):
    data/processed/transactions/dt=YYYY-MM-DD/part-00000.csv

If PySpark + Java are available, main.py can dispatch to
src/spark_pipeline.py instead — same logic, Spark DataFrame API.
"""
from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd

from src.config import load_config, project_root, resolve
from src.risk import is_fraud, score_transaction


def load_raw(cfg: dict) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    txns = pd.read_csv(resolve(cfg, "raw_transactions"))
    customers = pd.read_csv(resolve(cfg, "raw_customers"))
    merchants = pd.read_csv(resolve(cfg, "raw_merchants"))
    return txns, customers, merchants


def add_velocity_features(df: pd.DataFrame) -> pd.DataFrame:
    """Count each customer's transactions in the trailing 1 hour.

    Implemented with a per-customer sorted scan — the pandas equivalent
    of a Spark window: partition by customer_id, order by timestamp,
    rangeBetween(-3600s, 0).
    """
    df = df.sort_values(["customer_id", "timestamp"]).reset_index(drop=True)
    counts: list[int] = []
    # Group timestamps per customer; for each row count prior rows <= 1h ago.
    for _, group in df.groupby("customer_id", sort=False):
        times = pd.to_datetime(group["timestamp"]).tolist()
        left = 0
        for right, t in enumerate(times):
            while (t - times[left]).total_seconds() > 3600:
                left += 1
            counts.append(right - left)  # prior txns in last hour, excl. self
    # groupby(sort=False) order is first-appearance order, which matches
    # the sorted frame's row order per customer; rebuild in frame order.
    df["_velocity_tmp"] = 0
    idx = 0
    for _, group in df.groupby("customer_id", sort=False):
        df.loc[group.index, "_velocity_tmp"] = counts[idx:idx + len(group)]
        idx += len(group)
    df = df.rename(columns={"_velocity_tmp": "txns_last_hour"})
    return df


def transform(txns: pd.DataFrame, customers: pd.DataFrame,
              cfg: dict) -> pd.DataFrame:
    df = txns.copy()
    n_in = len(df)
    # --- clean ---
    df = df.drop_duplicates(subset=["transaction_id"])
    n_dupes = n_in - len(df)
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df = df.dropna(subset=["transaction_id", "customer_id", "timestamp"])
    df = df[df["amount_usd"] > 0]
    # --- enrich ---
    df["transaction_date"] = df["timestamp"].dt.date.astype(str)
    df["hour"] = df["timestamp"].dt.hour
    df["is_high_value"] = (df["amount_usd"] > 1000).astype(int)
    df["is_night"] = ((df["hour"] >= 0) & (df["hour"] <= 5)).astype(int)
    # --- join customer home country (for the foreign-transaction signal) ---
    home = customers.set_index("customer_id")["home_country"].to_dict()
    df["home_country"] = df["customer_id"].map(home)
    # --- velocity + new-device signals ---
    df = add_velocity_features(df)
    seen: dict[str, set[str]] = {}
    is_new: list[bool] = []
    for cust, dev in zip(df["customer_id"], df["device_id"]):
        devices = seen.setdefault(cust, set())
        is_new.append(dev not in devices)
        devices.add(dev)
    df["is_new_device"] = is_new
    # --- risk score (shared logic with the streaming consumer) ---
    threshold = cfg.get("risk", {}).get("fraud_threshold", 70)
    df["risk_score"] = [
        score_transaction(amount, hour, country, home_c, new_dev, vel, cat, ch)
        for amount, hour, country, home_c, new_dev, vel, cat, ch in zip(
            df["amount_usd"], df["hour"], df["country"], df["home_country"],
            df["is_new_device"], df["txns_last_hour"],
            df["merchant_category"], df["channel"])
    ]
    df["fraud_flag"] = df["risk_score"].apply(lambda s: is_fraud(s, threshold))
    df = df.drop(columns=["home_country", "is_new_device"])
    # --- final column order = the schema contract in config.yaml ---
    expected = cfg.get("data_quality", {}).get("expected_columns") or list(df.columns)
    extra = [c for c in df.columns if c not in expected]
    cols = [c for c in expected if c in df.columns] + extra
    df = df[cols]
    df.attrs["duplicates_removed"] = n_dupes
    return df


def build_fraud_summary(df: pd.DataFrame) -> pd.DataFrame:
    summary = (
        df.groupby("transaction_date")
        .agg(total_transactions=("transaction_id", "count"),
             total_amount_usd=("amount_usd", "sum"),
             fraud_transactions=("fraud_flag", "sum"),
             avg_risk_score=("risk_score", "mean"),
             high_value_transactions=("is_high_value", "sum"))
        .reset_index()
    )
    summary["fraud_rate"] = (
        summary["fraud_transactions"] / summary["total_transactions"]).round(4)
    summary["total_amount_usd"] = summary["total_amount_usd"].round(2)
    summary["avg_risk_score"] = summary["avg_risk_score"].round(2)
    return summary[["transaction_date", "total_transactions", "total_amount_usd",
                    "fraud_transactions", "fraud_rate", "avg_risk_score",
                    "high_value_transactions"]]


def build_customer_features(df: pd.DataFrame) -> pd.DataFrame:
    feats = (
        df.groupby("customer_id")
        .agg(total_transactions=("transaction_id", "count"),
             total_amount_usd=("amount_usd", "sum"),
             avg_amount_usd=("amount_usd", "mean"),
             max_amount_usd=("amount_usd", "max"),
             fraud_transactions=("fraud_flag", "sum"),
             avg_risk_score=("risk_score", "mean"),
             max_txns_last_hour=("txns_last_hour", "max"),
             distinct_countries=("country", "nunique"),
             distinct_devices=("device_id", "nunique"))
        .reset_index()
    )
    feats["fraud_rate"] = (
        feats["fraud_transactions"] / feats["total_transactions"]).round(4)
    return feats.round(2)


def write_partitioned(df: pd.DataFrame, out_dir: Path) -> list[str]:
    """Write one CSV per dt= partition (Delta/Iceberg-style layout)."""
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    partitions: list[str] = []
    for date, part in df.groupby("transaction_date"):
        pdir = out_dir / f"dt={date}"
        pdir.mkdir(parents=True, exist_ok=True)
        part.to_csv(pdir / "part-00000.csv", index=False)
        partitions.append(str(pdir))
    return partitions


def run_pipeline(cfg: dict | None = None) -> dict:
    cfg = cfg or load_config()
    txns, customers, _merchants = load_raw(cfg)
    n_in = len(txns)
    df = transform(txns, customers, cfg)
    processed = resolve(cfg, "processed_dir")
    processed.mkdir(parents=True, exist_ok=True)
    partitions = write_partitioned(df, processed / "transactions")
    summary = build_fraud_summary(df)
    summary.to_csv(resolve(cfg, "fraud_summary"), index=False)
    feats = build_customer_features(df)
    feats.to_csv(resolve(cfg, "customer_features"), index=False)
    result = {
        "engine": "pandas",
        "rows_in": n_in,
        "rows_out": len(df),
        "duplicates_removed": int(df.attrs.get("duplicates_removed", 0)),
        "fraud_flagged": int(df["fraud_flag"].sum()),
        "fraud_rate": round(float(df["fraud_flag"].mean()), 4),
        "mean_risk_score": round(float(df["risk_score"].mean()), 2),
        "partitions": partitions,
        "summary_path": str(resolve(cfg, "fraud_summary")),
        "features_path": str(resolve(cfg, "customer_features")),
    }
    print(f"[pipeline] loaded {n_in} rows -> {len(df)} clean rows "
          f"({result['duplicates_removed']} duplicates removed)")
    print(f"[pipeline] fraud_flag rate: {result['fraud_rate']:.1%} "
          f"({result['fraud_flagged']} flagged) | "
          f"mean risk_score: {result['mean_risk_score']}")
    print(f"[pipeline] wrote partitioned output to "
          f"{processed / 'transactions'} ({len(partitions)} partitions)")
    print(f"[pipeline] wrote {result['summary_path']}")
    print(f"[pipeline] wrote {result['features_path']}")
    return result


if __name__ == "__main__":
    run_pipeline()
