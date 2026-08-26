# Twitch Data Warehouse & Analytics Pipeline

A scheduled ETL pipeline that pulls live data from the Twitch Helix API, cleans
it, and loads it into a layered DuckDB warehouse for analytics — top games,
top streamers, and viewer trends.

## Architecture

```
Twitch Helix API
      │
      ▼
  extract.py  ──►  data/raw/<date>/*.parquet        (raw snapshots)
      │
      ▼
 transform.py ──►  stg_games, stg_streams            (cleaned, typed, deduped)
      │
      ▼
   load.py    ──►  fct_stream_snapshots               (DuckDB, fact layer)
                    fct_top_games_daily
```

Orchestrated with an Airflow DAG (`dags/twitch_etl_dag.py`) running daily:
`extract_twitch_data >> transform_twitch_data >> load_twitch_data`.

## Stack

Python, Apache Airflow, Pandas, DuckDB, SQL. Snowflake migration is planned
as a next step — the fact-layer SQL is written to be portable.

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env   # add your Twitch Client ID/Secret from dev.twitch.tv/console/apps
python src/extract.py  # one-off run outside Airflow, for local testing
```

To run under Airflow, point `AIRFLOW_HOME`'s `dags/` folder at this repo's
`dags/` directory (or symlink `twitch_etl_dag.py` in).

## Tests

The transform and load logic is covered by `tests/test_pipeline.py` using
fixture data shaped like real Helix API responses, so the pipeline logic can
be verified without live credentials:

```bash
pip install pytest
pytest tests/
```

## Data model

- **stg_games / stg_streams** — cleaned, typed, deduplicated staging tables
- **fct_stream_snapshots** — one row per stream observation (grain: `stream_id, extracted_at`)
- **fct_top_games_daily** — daily rollup per game: live stream count, total/avg
  viewers, max single-stream viewer count

## Status

Core pipeline (extract → transform → load → fact tables) is built and tested
against fixture data. Not yet run continuously in production against live
Twitch credentials — next steps are a scheduled Airflow deployment and the
Snowflake migration.
