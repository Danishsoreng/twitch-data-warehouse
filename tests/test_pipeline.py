"""
test_pipeline.py
Tests the transform and load layers against fixture data shaped like real
Twitch Helix responses, so the pipeline logic is verified without needing
live API credentials.
"""
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent / "src"))

import pandas as pd  # noqa: E402
from transform import clean_games, clean_streams, transform_run  # noqa: E402
from load import get_connection, load_staging, build_fact_layer  # noqa: E402


def fixture_raw_games() -> pd.DataFrame:
    return pd.DataFrame([
        {"id": "509658", "name": "Just Chatting", "box_art_url": "url1", "extracted_at": "2026-08-26T10:00:00+00:00"},
        {"id": "33214", "name": "Fortnite", "box_art_url": "url2", "extracted_at": "2026-08-26T10:00:00+00:00"},
    ])


def fixture_raw_streams() -> pd.DataFrame:
    return pd.DataFrame([
        {
            "id": "s1", "user_id": "u1", "user_login": "streamerone", "user_name": "StreamerOne",
            "game_id": "509658", "game_name": "Just Chatting", "title": "chatting",
            "viewer_count": 15000, "started_at": "2026-08-26T08:00:00Z", "language": "en",
            "is_mature": False, "extracted_at": "2026-08-26T10:00:00+00:00",
        },
        {
            "id": "s1", "user_id": "u1", "user_login": "streamerone", "user_name": "StreamerOne",  # duplicate on purpose
            "game_id": "509658", "game_name": "Just Chatting", "title": "chatting",
            "viewer_count": 15000, "started_at": "2026-08-26T08:00:00Z", "language": "en",
            "is_mature": False, "extracted_at": "2026-08-26T10:00:00+00:00",
        },
        {
            "id": "s2", "user_id": "u2", "user_login": "prostreamer", "user_name": "ProStreamer",
            "game_id": "33214", "game_name": "Fortnite", "title": "ranked grind",
            "viewer_count": 8200, "started_at": "2026-08-26T09:00:00Z", "language": "en",
            "is_mature": False, "extracted_at": "2026-08-26T10:00:00+00:00",
        },
    ])


def test_clean_games_renames_and_types():
    out = clean_games(fixture_raw_games())
    assert list(out.columns) == ["game_id", "game_name", "box_art_url", "extracted_at"]
    assert out["game_id"].tolist() == ["509658", "33214"]
    assert out["extracted_at"].dtype.kind == "M"  # datetime


def test_clean_streams_dedupes_and_types():
    out = clean_streams(fixture_raw_streams())
    assert len(out) == 2  # the exact duplicate row was dropped
    assert out["viewer_count"].dtype.kind in ("i", "u")
    assert set(out["stream_id"]) == {"s1", "s2"}


def test_clean_streams_handles_empty():
    out = clean_streams(pd.DataFrame())
    assert out.empty
    assert "viewer_count" in out.columns


def test_load_run_builds_fact_tables(tmp_path):
    staged = transform_run(fixture_raw_games(), fixture_raw_streams())
    db_path = tmp_path / "test_warehouse.duckdb"

    con = get_connection(db_path)
    load_staging(con, staged)
    build_fact_layer(con)

    snapshots = con.execute("SELECT * FROM fct_stream_snapshots").fetchdf()
    assert len(snapshots) == 2

    daily = con.execute("SELECT * FROM fct_top_games_daily ORDER BY total_viewers DESC").fetchdf()
    assert len(daily) == 2
    assert daily.iloc[0]["game_name"] == "Just Chatting"
    assert daily.iloc[0]["total_viewers"] == 15000
    con.close()


if __name__ == "__main__":
    test_clean_games_renames_and_types()
    test_clean_streams_dedupes_and_types()
    test_clean_streams_handles_empty()
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        test_load_run_builds_fact_tables(Path(d))
    print("All tests passed.")
