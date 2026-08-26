"""
load.py
Loads staged DataFrames into a local DuckDB warehouse, then builds the fact
layer on top via SQL (see sql/fact/*.sql).

Schema layers:
  raw     -- as close to the API response as practical (handled in extract.py's parquet snapshots)
  staging -- cleaned, typed, deduplicated (stg_games, stg_streams)
  fact    -- analytics-ready tables (fct_stream_snapshots, fct_top_games_daily)
"""
from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "twitch_warehouse.duckdb"
SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def get_connection(db_path: Path = DB_PATH) -> duckdb.DuckDBPyConnection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path))


def load_staging(con: duckdb.DuckDBPyConnection, tables: dict[str, pd.DataFrame]) -> None:
    """Replace staging tables with the latest cleaned DataFrames."""
    for table_name, df in tables.items():
        con.register("tmp_df", df)
        con.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM tmp_df")
        con.unregister("tmp_df")


def run_sql_file(con: duckdb.DuckDBPyConnection, path: Path) -> None:
    sql = path.read_text()
    con.execute(sql)


def build_fact_layer(con: duckdb.DuckDBPyConnection) -> None:
    """Run every .sql file under sql/fact/ in filename order to build fact tables."""
    for sql_file in sorted((SQL_DIR / "fact").glob("*.sql")):
        run_sql_file(con, sql_file)


def load_run(staged: dict[str, pd.DataFrame], db_path: Path = DB_PATH) -> None:
    con = get_connection(db_path)
    try:
        load_staging(con, staged)
        build_fact_layer(con)
    finally:
        con.close()
