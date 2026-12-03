"""Shared fixtures: make sure generated + processed data exist for tests.

Tests that only need in-memory data do not use these fixtures.
Integration tests (streaming end-to-end, DQ) depend on
`generated_data` / `processed_data`, which generate the seeded
dataset and run the pandas pipeline on demand if the files are
not already present — so `pytest` passes on a fresh checkout too.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


@pytest.fixture(scope="session")
def generated_data():
    from src.config import load_config, resolve
    from scripts.generate_data import (
        generate_customers, generate_merchants, generate_transactions)
    import csv
    import random

    cfg = load_config()
    raw_txn = resolve(cfg, "raw_transactions")
    if not raw_txn.exists():
        rng = random.Random(42)
        customers = generate_customers(rng, 200)
        merchants = generate_merchants(rng, 50)
        txns = generate_transactions(rng, customers, merchants,
                                     1000, "2026-11-25", 8)
        for path, rows in [
                (resolve(cfg, "raw_customers"), customers),
                (resolve(cfg, "raw_merchants"), merchants),
                (raw_txn, txns)]:
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
                w.writeheader()
                w.writerows(rows)
    return cfg


@pytest.fixture(scope="session")
def processed_data(generated_data):
    from src.config import resolve
    from src.pipeline import run_pipeline
    cfg = generated_data
    summary = resolve(cfg, "fraud_summary")
    if not summary.exists():
        run_pipeline(cfg)
    return cfg
