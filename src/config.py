"""Load config.yaml and resolve project paths.

All paths in config.yaml are relative to the project root
(the directory containing main.py / config.yaml).
"""
from __future__ import annotations

import os
from pathlib import Path

try:
    import yaml
except ImportError:  # pragma: no cover - PyYAML is in requirements.txt
    yaml = None


def project_root() -> Path:
    return Path(__file__).resolve().parent.parent


def load_config(path: str | Path | None = None) -> dict:
    cfg_path = Path(path) if path else project_root() / "config.yaml"
    if yaml is None or not cfg_path.exists():
        return {"paths": {}, "risk": {"fraud_threshold": 70, "max_score": 100},
                "data_quality": {"fraud_rate_min": 0.001, "fraud_rate_max": 0.20,
                                 "expected_columns": []}}
    with open(cfg_path) as f:
        return yaml.safe_load(f) or {}


def resolve(cfg: dict, key: str) -> Path:
    """Resolve a config paths.<key> entry to an absolute path."""
    rel = cfg.get("paths", {}).get(key, "")
    return project_root() / rel


def ensure_dirs(cfg: dict) -> None:
    for key in ("raw_dir", "streaming_dir", "processed_dir"):
        resolve(cfg, key).mkdir(parents=True, exist_ok=True)
    (resolve(cfg, "processed_dir") / "transactions").mkdir(parents=True, exist_ok=True)
    (resolve(cfg, "processed_dir") / "streaming").mkdir(parents=True, exist_ok=True)
