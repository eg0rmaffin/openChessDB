#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os, sys, time, argparse, sqlite3, pathlib, json
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict, Any, List, Tuple
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ROOT = pathlib.Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "db" / "players.sqlite"

LEADERBOARD_URL_TPL = "https://lichess.org/player/top/{n}/rapid"
USER_GAMES_URL_TPL  = "https://lichess.org/api/games/user/{username}"

def now_ms() -> int:
    return int(time.time() * 1000)

def open_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    return conn

def upsert_player(cur: sqlite3.Cursor, username: str, discovered_by: str,
                  seen_utc_ms: Optional[int], window_start_ms: int) -> str:
    username_l = username.lower()
    ts = now_ms()
    cur.execute("""
        SELECT username, next_since_ms, active, last_seen_ms, elo_peak_rapid
        FROM players WHERE username = ?
    """, (username_l,))
    row = cur.fetchone()
    if row is None:
        cur.execute("""
            INSERT INTO players (username, active, elo_peak_rapid, last_seen_ms, next_since_ms, discovered_by, added_ms, updated_ms)
            VALUES (?, 1, NULL, ?, ?, ?, ?, ?)
        """, (username_l, seen_utc_ms, window_start_ms, discovered_by, ts, ts))
        return "insert"
    else:
        _, next_since, active, last_seen, elo_peak = row
        new_last_seen = last_seen
        if seen_utc_ms is not None:
            new_last_seen = max(last_seen or 0, seen_utc_ms)
        cur.execute("""
            UPDATE players
            SET updated_ms = ?, last_seen_ms = ?, active = 1
            WHERE username = ?
        """, (ts, new_last_seen, username_l))
        return "update"

def build_retrying_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=0.8,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET"])
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s

def seed_leaderboard(session: requests.Session, token: str, top_n: int) -> List[str]:
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.lichess.v3+json",
        "User-Agent": "openChessBase-refresh/1.3"
    }
    url = LEADERBOARD_URL_TPL.format(n=top_n)
    r = session.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    data = r.json()
    return [u["id"] for u in data.get("users", []) if "id" in u]

def ndjson_stream_user_games(
    session: requests.Session,
    token: str,
    username: str,
    since_ms: Optional[int],
    max_games: int,
    sleep_ms: int
):
    params = {
        "perfType": "rapid",
        "rated": "true",
        "max": str(max_games),
        "moves": "false",
        "clocks": "false",
        "evals": "false",
        "opening": "false",
    }
    if since_ms is not None:
        params["since"] = str(since_ms)

    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/x-ndjson",
        "User-Agent": "openChessBase-refresh/1.3"
    }
    url = USER_GAMES_URL_TPL.format(username=username)

    time.sleep(sleep_ms / 1000.0)

    with session.get(url, headers=headers, params=params, stream=True, timeout=60) as r:
        r.raise_for_status()
        for raw in r.iter_lines(decode_unicode=False):
            if not raw:
                continue
            line = raw.decode("utf-8", "ignore")
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            yield obj

def pick_players_and_elos(game: Dict[str, Any]) -> Tuple[Optional[Tuple[str,int]], Optional[Tuple[str,int]], Optional[int]]:
    players = game.get("players", {}) or {}
    w = players.get("white", {}) if isinstance(players, dict) else {}
    b = players.get("black", {}) if isinstance(players, dict) else {}

    def extract(p):
        user = p.get("user") or {}
        uid = None
        if isinstance(user, dict):
            uid = user.get("id") or user.get("name")
        rating = p.get("rating")
        return (uid, rating) if uid and isinstance(rating, int) else None

    white = extract(w)
    black = extract(b)
    utc_ms = game.get("lastMoveAt") or game.get("createdAt")
    try:
        utc_ms = int(utc_ms) if utc_ms is not None else None
    except Exception:
        utc_ms = None
    return white, black, utc_ms

def main():
    print("== refreshPlayers: start ==", flush=True)
    load_dotenv()
    token = os.getenv("LICHESS_TOKEN")
    if not token:
        print("❌ LICHESS_TOKEN not set in .env", file=sys.stderr)
        sys.exit(1)

    ap = argparse.ArgumentParser(description="Discover/refresh rapid 2200+ players into players.sqlite (NDJSON-based)")
    ap.add_argument("--days", type=int, default=14, help="lookback window (days)")
    ap.add_argument("--fallbackDays", type=int, default=90, help="fallback lookback if window yields 0 games")
    ap.add_argument("--probeNoSince", action="store_true", help="if still 0 games, try without since (last N)")
    ap.add_argument("--topN", type=int, default=100, help="rapid leaderboard size")
    ap.add_argument("--minElo", type=int, default=2200, help="Elo threshold for elite")
    ap.add_argument("--maxGamesPerUser", type=int, default=40, help="cap games fetched per seed user")
    ap.add_argument("--sleepMs", type=int, default=1000, help="throttle between user requests (ms)")
    args = ap.parse_args()

    window_ms = int(timedelta(days=args.days).total_seconds() * 1000)
    _now = now_ms()
    since_ms = _now - window_ms

    print(f"window: last {args.days} days | minElo: {args.minElo} | topN: {args.topN}", flush=True)
    print(f"since_ms={since_ms} (~ {datetime.utcfromtimestamp(since_ms/1000).isoformat()}Z)", flush=True)

    session = build_retrying_session()

    try:
        seeds = seed_leaderboard(session, token, args.topN)
    except Exception as e:
        print(f"❌ failed to get leaderboard: {e}", file=sys.stderr)
        sys.exit(2)

    print(f"seeds: {len(seeds)} users", flush=True)

    seeds_inserted = seeds_updated = 0
    snowball_new_total = snowball_updated_total = 0
    discovered_set = set()

    with open_db() as conn:
        cur = conn.cursor()
        for u in seeds:
            res = upsert_player(cur, u, "leaderboard", None, since_ms)
            seeds_inserted += (res == "insert")
            seeds_updated  += (res == "update")
        conn.commit()

        for i, u in enumerate(seeds, start=1):
            print(f"[{i}/{len(seeds)}] seed={u} → fetching rated-rapid NDJSON…", flush=True)
            cnt_seen = 0
            snowball_new_for_seed = 0

            def fetch_once(since_param: Optional[int], label: str):
                nonlocal cnt_seen, snowball_new_for_seed, snowball_new_total, snowball_updated_total
                try:
                    for game in ndjson_stream_user_games(
                        session=session, token=token, username=u,
                        since_ms=since_param, max_games=args.maxGamesPerUser, sleep_ms=args.sleepMs
                    ):
                        white, black, utc_ms = pick_players_and_elos(game)
                        upsert_player(cur, u, "leaderboard", utc_ms, since_ms)

                        for side in (white, black):
                            if not side: 
                                continue
                            name, elo = side
                            if elo is None or elo < args.minElo:
                                continue
                            key = name.lower()
                            if key not in discovered_set:
                                res = upsert_player(cur, name, "snowball", utc_ms, since_ms)
                                discovered_set.add(key)
                                if res == "insert":
                                    snowball_new_for_seed += 1
                                    snowball_new_total += 1
                                else:
                                    snowball_updated_total += 1
                        cnt_seen += 1
                except requests.HTTPError as he:
                    if he.response is not None and he.response.status_code == 429:
                        print(f"  ! 429 for {u} during {label}, backoff 5s…", file=sys.stderr, flush=True)
                        conn.commit()
                        time.sleep(5)
                    else:
                        print(f"  ! HTTP error for {u} during {label}: {he}", file=sys.stderr, flush=True)
                        conn.commit()
                except Exception as e:
                    print(f"  ! error for {u} during {label}: {e}", file=sys.stderr, flush=True)
                    conn.commit()

            fetch_once(since_ms, "window")
            if cnt_seen == 0 and args.fallbackDays > 0:
                wide_since = now_ms() - int(timedelta(days=args.fallbackDays).total_seconds() * 1000)
                print(f"  ↪ no games in {args.days}d, trying fallback {args.fallbackDays}d…", flush=True)
                fetch_once(wide_since, "fallback")
            if cnt_seen == 0 and args.probeNoSince:
                print(f"  ↪ still 0, trying without since (last {args.maxGamesPerUser})…", flush=True)
                fetch_once(None, "nosince")

            conn.commit()
            print(f"  ✓ ok, seen {cnt_seen} games, snowball +{snowball_new_for_seed}", flush=True)

    print(f"done. seeds: +{seeds_inserted} inserted, ~{seeds_updated} updated | "
          f"snowball: +{snowball_new_total} new, ~{snowball_updated_total} updated", flush=True)

if __name__ == "__main__":
    main()
