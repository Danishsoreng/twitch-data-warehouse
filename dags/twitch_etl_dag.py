"""
twitch_etl_dag.py
Daily DAG: extract top games/streams from Twitch Helix -> transform -> load
into the DuckDB warehouse (staging + fact layers).

Naming convention: <domain>_<layer>_dag.py for DAG files, task_ids as verbs
(extract_*, transform_*, load_*) so Airflow's graph view reads as a pipeline.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent / "src"))

from extract import run_extraction  # noqa: E402
from transform import transform_run  # noqa: E402
from load import load_run  # noqa: E402
import pandas as pd  # noqa: E402

default_args = {
    "owner": "danish_soreng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _extract(**context):
    paths = run_extraction(top_n_games=10, streams_per_game=20)
    context["ti"].xcom_push(key="games_path", value=str(paths["games"]))
    context["ti"].xcom_push(key="streams_path", value=str(paths["streams"]))


def _transform(**context):
    ti = context["ti"]
    games_path = ti.xcom_pull(key="games_path", task_ids="extract_twitch_data")
    streams_path = ti.xcom_pull(key="streams_path", task_ids="extract_twitch_data")

    games_raw = pd.read_parquet(games_path)
    streams_raw = pd.read_parquet(streams_path)

    staged = transform_run(games_raw, streams_raw)
    staged_dir = Path(games_path).parent
    for name, df in staged.items():
        df.to_parquet(staged_dir / f"{name}.parquet", index=False)
    ti.xcom_push(key="staged_dir", value=str(staged_dir))


def _load(**context):
    ti = context["ti"]
    staged_dir = Path(ti.xcom_pull(key="staged_dir", task_ids="transform_twitch_data"))
    staged = {
        "stg_games": pd.read_parquet(staged_dir / "stg_games.parquet"),
        "stg_streams": pd.read_parquet(staged_dir / "stg_streams.parquet"),
    }
    load_run(staged)


with DAG(
    dag_id="twitch_daily_etl",
    description="Extract top games/streams from Twitch Helix, clean, and load into DuckDB warehouse",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["twitch", "etl", "portfolio"],
) as dag:

    extract_twitch_data = PythonOperator(
        task_id="extract_twitch_data",
        python_callable=_extract,
    )

    transform_twitch_data = PythonOperator(
        task_id="transform_twitch_data",
        python_callable=_transform,
    )

    load_twitch_data = PythonOperator(
        task_id="load_twitch_data",
        python_callable=_load,
    )

    extract_twitch_data >> transform_twitch_data >> load_twitch_data
