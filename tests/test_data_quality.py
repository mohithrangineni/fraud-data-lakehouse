import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import resolve  # noqa: E402
from src.data_quality import run_checks  # noqa: E402


def test_dq_all_checks_pass(processed_data):
    report = run_checks(processed_data)
    assert report["passed"] is True
    assert len(report["checks"]) == 7
    assert all(c["passed"] for c in report["checks"])
    names = {c["name"] for c in report["checks"]}
    assert names == {"row_count_positive", "schema_matches", "no_null_keys",
                     "no_duplicate_ids", "amount_positive",
                     "risk_score_in_range", "fraud_rate_in_bounds"}


def test_dq_report_file_written(processed_data):
    run_checks(processed_data)
    path = resolve(processed_data, "dq_report")
    assert path.exists()
    assert json.loads(path.read_text())["passed"] is True


def test_dq_fails_gracefully_without_processed_output(tmp_path):
    cfg = {"paths": {"processed_dir": str(tmp_path / "processed"),
                     "dq_report": str(tmp_path / "dq_report.json")},
           "data_quality": {"expected_columns": ["transaction_id"]}}
    report = run_checks(cfg)
    assert report["passed"] is False
    assert report["checks"][0]["name"] == "processed_table_exists"
