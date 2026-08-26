"""
extract.py
Pulls raw data from the Twitch Helix API: top games and top streams per game.

Auth: Twitch uses OAuth2 client-credentials flow. Requires TWITCH_CLIENT_ID and
TWITCH_CLIENT_SECRET as environment variables (see .env.example).
"""
from __future__ import annotations

import os
import time
import logging
from datetime import datetime, timezone
from pathlib import Path

import requests
import pandas as pd

logger = logging.getLogger(__name__)

TOKEN_URL = "https://id.twitch.tv/oauth2/token"
BASE_URL = "https://api.twitch.tv/helix"
RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"


class TwitchAuthError(RuntimeError):
    pass


def get_access_token(client_id: str, client_secret: str, session: requests.Session | None = None) -> str:
    """Fetch an app access token via the client-credentials grant."""
    session = session or requests.Session()
    resp = session.post(
        TOKEN_URL,
        params={
            "client_id": client_id,
            "client_secret": client_secret,
            "grant_type": "client_credentials",
        },
        timeout=10,
    )
    if resp.status_code != 200:
        raise TwitchAuthError(f"Twitch auth failed ({resp.status_code}): {resp.text}")
    return resp.json()["access_token"]


def _headers(client_id: str, token: str) -> dict:
    return {"Client-Id": client_id, "Authorization": f"Bearer {token}"}


def fetch_top_games(client_id: str, token: str, first: int = 20, session: requests.Session | None = None) -> pd.DataFrame:
    """GET /helix/games/top — returns the current top games by viewer count."""
    session = session or requests.Session()
    resp = session.get(f"{BASE_URL}/games/top", headers=_headers(client_id, token), params={"first": first}, timeout=10)
    resp.raise_for_status()
    data = resp.json().get("data", [])
    df = pd.DataFrame(data)
    df["extracted_at"] = datetime.now(timezone.utc).isoformat()
    return df


def fetch_top_streams(client_id: str, token: str, game_id: str, first: int = 20, session: requests.Session | None = None) -> pd.DataFrame:
    """GET /helix/streams — returns live streams for a given game_id, sorted by viewer count."""
    session = session or requests.Session()
    resp = session.get(
        f"{BASE_URL}/streams",
        headers=_headers(client_id, token),
        params={"game_id": game_id, "first": first},
        timeout=10,
    )
    resp.raise_for_status()
    data = resp.json().get("data", [])
    df = pd.DataFrame(data)
    if not df.empty:
        df["extracted_at"] = datetime.now(timezone.utc).isoformat()
    return df


def run_extraction(top_n_games: int = 10, streams_per_game: int = 20) -> dict[str, Path]:
    """
    Full extraction run: fetch top games, then top streams per game.
    Writes raw JSON-ish parquet snapshots to data/raw/ partitioned by run date.
    Returns a dict of the file paths written, for the transform step to pick up.
    """
    client_id = os.environ["TWITCH_CLIENT_ID"]
    client_secret = os.environ["TWITCH_CLIENT_SECRET"]

    session = requests.Session()
    token = get_access_token(client_id, client_secret, session)

    run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    out_dir = RAW_DATA_DIR / run_date
    out_dir.mkdir(parents=True, exist_ok=True)

    games_df = fetch_top_games(client_id, token, first=top_n_games, session=session)
    games_path = out_dir / "games.parquet"
    games_df.to_parquet(games_path, index=False)
    logger.info("Wrote %s top games to %s", len(games_df), games_path)

    all_streams = []
    for game_id in games_df["id"]:
        time.sleep(0.2)  # basic rate-limit courtesy; Helix allows ~800 req/min
        streams_df = fetch_top_streams(client_id, token, game_id, first=streams_per_game, session=session)
        if not streams_df.empty:
            all_streams.append(streams_df)

    streams_path = out_dir / "streams.parquet"
    if all_streams:
        streams_df = pd.concat(all_streams, ignore_index=True)
    else:
        streams_df = pd.DataFrame()
    streams_df.to_parquet(streams_path, index=False)
    logger.info("Wrote %s streams to %s", len(streams_df), streams_path)

    return {"games": games_path, "streams": streams_path}


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_extraction()
