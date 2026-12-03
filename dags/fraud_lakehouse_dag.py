"""Airflow DAG — Fraud Data Lakehouse (daily).

    generate_data >> run_pipeline >> data_quality >> build_marts
    generate_data >> run_streaming >> data_quality

Schedule: daily at 02:00 UTC. Retries: 2, retry delay 5 min.
The DQ task fails the DAG on a failed check (data_quality exits 1),
so bad data never reaches the marts.

Imports are guarded: importing this file without Airflow installed
prints a warning instead of crashing, so the module can be syntax-
checked locally (python3 -m py_compile dags/fraud_lakehouse_dag.py).
To run it for real, install apache-airflow and point AIRFLOW_HOME /
dags_folder at this directory.
"""
from __future__ import annotations

import os
import subprocess
import sys

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
    from airflow.utils.dates import days_ago
    AIRFLOW_AVAILABLE = True
except ImportError:  # pragma: no cover - Airflow not required for the demo
    AIRFLOW_AVAILABLE = False
    print("[dag] apache-airflow not installed; DAG definition skipped. "
          "Install it to schedule this pipeline for real.", file=sys.stderr)

PROJECT_DIR = os.environ.get(
    "FRAUD_LAKEHOUSE_DIR",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

if AIRFLOW_AVAILABLE:
    default_args = {
        "owner": "mohith-rangineni",
        "retries": 2,
        "retry_delay": __import__("datetime").timedelta(minutes=5),
        "start_date": days_ago(1),
    }

    with DAG(
        dag_id="fraud_lakehouse_daily",
        default_args=default_args,
        schedule_interval="0 2 * * *",
        catchup=False,
        tags=["fraud", "lakehouse", "portfolio"],
        description="Synthetic fraud lakehouse: generate, transform, score, DQ, marts.",
    ) as dag:
        generate = BashOperator(
            task_id="generate_synthetic_data",
            bash_command=f"cd {PROJECT_DIR} && python3 scripts/generate_data.py --rows 1000 --seed 42",
        )
        run_pipeline = BashOperator(
            task_id="run_pipeline",
            bash_command=f"cd {PROJECT_DIR} && python3 main.py run",
        )
        run_streaming = BashOperator(
            task_id="run_streaming_simulation",
            bash_command=f"cd {PROJECT_DIR} && python3 main.py stream --events 50",
        )
        data_quality = BashOperator(
            task_id="data_quality_checks",
            # main.py dq exits 1 on failure -> Airflow marks the task failed.
            bash_command=f"cd {PROJECT_DIR} && python3 main.py dq",
        )
        build_marts = BashOperator(
            task_id="build_dbt_marts",
            # With dbt installed: `dbt run --project-dir models`.
            # Kept as an echo so the DAG parses/runs without dbt; swap in
            # the dbt command when the warehouse is connected.
            bash_command=(
                f"cd {PROJECT_DIR} && echo 'dbt run --project-dir models "
                "(uncomment the real command once dbt + Snowflake are connected)'"
            ),
        )

        generate >> [run_pipeline, run_streaming] >> data_quality >> build_marts
