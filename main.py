#!/usr/bin/env python3
"""Fraud Data Lakehouse — CLI entry point.

Usage:
    python3 main.py all                # generate + run + stream + dq
    python3 main.py generate           # synthetic data only
    python3 main.py run [--engine pandas|spark]
    python3 main.py stream [--events 50]
    python3 main.py dq                 # data-quality checks (exit 1 on failure)
    python3 scripts/generate_data.py --rows 1000 --seed 42   # generator directly

Spark: --engine spark needs PySpark + Java. Without them the command
prints a clear message and falls back to the pandas engine instead of
crashing — see README.md "Spark mode".
"""
from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from src.config import ensure_dirs, load_config  # noqa: E402


def _spark_available() -> tuple[bool, str]:
    if shutil.which("java") is None:
        return False, "Java not found on PATH"
    try:
        import pyspark  # noqa: F401
    except ImportError:
        return False, "PySpark not installed (pip install pyspark==3.5.* + a JDK)"
    return True, ""


def cmd_generate(args) -> int:
    cmd = [sys.executable, "scripts/generate_data.py",
           "--rows", str(args.rows), "--seed", str(args.seed)]
    return subprocess.call(cmd)


def cmd_run(args) -> int:
    cfg = load_config()
    ensure_dirs(cfg)
    if args.engine == "spark":
        ok, reason = _spark_available()
        if not ok:
            print(f"[engine] Spark requested but unavailable ({reason}); "
                  "falling back to the pandas engine.")
            args.engine = "pandas"
        else:
            from src.spark_pipeline import run_spark_pipeline
            from src.config import resolve
            result = run_spark_pipeline(
                str(resolve(cfg, "raw_dir")), str(resolve(cfg, "processed_dir")))
            print(f"[pipeline] {result}")
            return 0
    from src.pipeline import run_pipeline
    run_pipeline(cfg)
    return 0


def cmd_stream(args) -> int:
    from src.streaming import run_streaming
    run_streaming(n_events=args.events, cfg=load_config())
    return 0


def cmd_dq(_args) -> int:
    from src.data_quality import run_checks
    return 0 if run_checks()["passed"] else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Fraud Data Lakehouse")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("generate", help="Generate synthetic data")
    p.add_argument("--rows", type=int, default=1000)
    p.add_argument("--seed", type=int, default=42)
    p.set_defaults(func=cmd_generate)

    p = sub.add_parser("run", help="Run the batch pipeline")
    p.add_argument("--engine", choices=["pandas", "spark"], default="pandas")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("stream", help="Run the Kafka-style streaming simulation")
    p.add_argument("--events", type=int, default=50)
    p.set_defaults(func=cmd_stream)

    p = sub.add_parser("dq", help="Run data-quality checks")
    p.set_defaults(func=cmd_dq)

    p = sub.add_parser("all", help="generate + run + stream + dq")
    p.add_argument("--rows", type=int, default=1000)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--events", type=int, default=50)

    def _all(args) -> int:
        for fn in (cmd_generate, cmd_run, cmd_stream, cmd_dq):
            rc = fn(args)
            if rc != 0:
                return rc
        return 0

    p.set_defaults(func=_all)
    args = parser.parse_args()
    # `all` reuses the other commands' arg names.
    if args.command == "all":
        args.engine = "pandas"
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
