"""
transform.py
Cleans raw Twitch extracts and shapes them into the staging schema:
- stg_games: one row per game snapshot
- stg_streams: one row per stream snapshot, with viewer counts and tags cleaned
"""
from __future__ import annotations

import pandas as pd


def clean_games(raw_games: pd.DataFrame) -> pd.DataFrame:
    """Normalize the raw /games/top payload into stg_games shape."""
    if raw_games.empty:
        return pd.DataFrame(columns=["game_id", "game_name", "box_art_url", "extracted_at"])

    df = raw_games.rename(columns={"id": "game_id", "name": "game_name"}).copy()
    df["game_id"] = df["game_id"].astype(str)
    df["extracted_at"] = pd.to_datetime(df["extracted_at"], utc=True)
    return df[["game_id", "game_name", "box_art_url", "extracted_at"]]


def clean_streams(raw_streams: pd.DataFrame) -> pd.DataFrame:
    """Normalize the raw /streams payload into stg_streams shape."""
    expected_cols = [
        "stream_id", "user_id", "user_login", "user_name", "game_id",
        "game_name", "title", "viewer_count", "started_at", "language",
        "is_mature", "extracted_at",
    ]
    if raw_streams.empty:
        return pd.DataFrame(columns=expected_cols)

    df = raw_streams.rename(columns={"id": "stream_id"}).copy()

    # Type coercion — Helix returns viewer_count as int already, but be defensive
    df["viewer_count"] = pd.to_numeric(df["viewer_count"], errors="coerce").fillna(0).astype(int)
    df["started_at"] = pd.to_datetime(df["started_at"], utc=True, errors="coerce")
    df["extracted_at"] = pd.to_datetime(df["extracted_at"], utc=True)

    # Drop rows with no stream_id or negative/zero viewers (defensive against bad payloads)
    df = df[df["stream_id"].notna()]
    df = df[df["viewer_count"] >= 0]

    # Deduplicate on (stream_id, extracted_at) in case of retried requests within a run
    df = df.drop_duplicates(subset=["stream_id", "extracted_at"])

    for col in expected_cols:
        if col not in df.columns:
            df[col] = None

    return df[expected_cols]


def transform_run(games_raw: pd.DataFrame, streams_raw: pd.DataFrame) -> dict[str, pd.DataFrame]:
    return {
        "stg_games": clean_games(games_raw),
        "stg_streams": clean_streams(streams_raw),
    }
