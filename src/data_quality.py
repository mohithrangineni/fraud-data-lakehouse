"""Data-quality checks (Great-Expectations-style, dependency-free).

Checks (each returns a {name, passed, detail} dict):
  1. row_count_positive   — processed table is non-empty
  2. schema_matches       — all expected columns present (config.yaml)
  3. no_null_keys         — no nulls in transaction_id / customer_id / timestamp
  4. no_duplicate_ids     — transaction_id is unique
  5. amount_positive      — every amount_usd > 0
  6. risk_score_in_range  — every risk_score in [0, 100]
  7. fraud_rate_in_bounds — fraud rate within [min, max] from config

Writes a JSON report to data/processed/dq_report.json and exits
non-zero (via main.py) when any check fails, so Airflow can fail the DAG.
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from src.config import load_config, resolve


def load_processed(cfg: dict) -> pd.DataFrame:
    base = resolve(cfg, "processed_dir") / "transactions"
    parts = sorted(base.glob("dt=*/part-*.csv"))
    if not parts:
        raise FileNotFoundError(
            f"No partitioned output found under {base} — run the pipeline first "
            "(python3 main.py run).")
    return pd.concat([pd.read_csv(p) for p in parts], ignore_index=True)


def run_checks(cfg: dict | None = None) -> dict:
    cfg = cfg or load_config()
    dq = cfg.get("data_quality", {})
    expected = dq.get("expected_columns", [])
    checks: list[dict] = []
    try:
        df = load_processed(cfg)
    except FileNotFoundError as exc:
        report = {"passed": False, "checks": [
            {"name": "processed_table_exists", "passed": False, "detail": str(exc)}]}
        _write_report(cfg, report)
        return report

    def add(name: str, passed: bool, detail: str) -> None:
        checks.append({"name": name, "passed": bool(passed), "detail": detail})

    add("row_count_positive", len(df) > 0, f"{len(df)} rows")
    missing = [c for c in expected if c not in df.columns]
    add("schema_matches", not missing,
        f"{len(expected) - len(missing)}/{len(expected)} expected columns present"
        + (f"; missing: {missing}" if missing else ""))
    key_cols = ["transaction_id", "customer_id", "timestamp"]
    nulls = int(df[key_cols].isna().sum().sum()) if all(c in df.columns for c in key_cols) else -1
    add("no_null_keys", nulls == 0, f"{nulls} nulls in {key_cols}")
    dupes = int(df["transaction_id"].duplicated().sum()) if "transaction_id" in df.columns else -1
    add("no_duplicate_ids", dupes == 0, f"{dupes} duplicate transaction_ids")
    min_amt = float(df["amount_usd"].min()) if "amount_usd" in df.columns else 0.0
    add("amount_positive", min_amt > 0, f"min amount {min_amt}")
    if "risk_score" in df.columns:
        add("risk_score_in_range",
            bool(df["risk_score"].between(0, 100).all()),
            f"min {int(df['risk_score'].min())}, max {int(df['risk_score'].max())}")
    else:
        add("risk_score_in_range", False, "risk_score column missing")
    if "fraud_flag" in df.columns:
        rate = float(df["fraud_flag"].mean())
        lo, hi = dq.get("fraud_rate_min", 0.001), dq.get("fraud_rate_max", 0.20)
        add("fraud_rate_in_bounds", lo <= rate <= hi,
            f"fraud rate {rate:.3f} (bounds {lo}-{hi})")
    else:
        add("fraud_rate_in_bounds", False, "fraud_flag column missing")

    report = {"passed": all(c["passed"] for c in checks), "checks": checks}
    _write_report(cfg, report)
    for c in checks:
        print(f"[dq] {'PASS' if c['passed'] else 'FAIL'}  {c['name']}: {c['detail']}")
    print(f"[dq] {sum(c['passed'] for c in checks)}/{len(checks)} checks passed "
          f"— report: {resolve(cfg, 'dq_report')}")
    return report


def _write_report(cfg: dict, report: dict) -> Path:
    path = resolve(cfg, "dq_report")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2))
    return path


if __name__ == "__main__":
    raise SystemExit(0 if run_checks()["passed"] else 1)
