#!/usr/bin/env python3
# -*- coding: utf-8 -*-

# ingest-only: без PGN, только метаданные игр в SQLite + пассивный snowball

import os, sys, time, argparse, sqlite3, pathlib, json
from datetime import datetime, timedelta
from typing import Optional, Dict, Any
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ROOT = pathlib.Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "db" / "players.sqlite"

USER_GAMES_URL_TPL = "https://lichess.org/api/games/user/{username}"

# ---------- DB ----------
def now_ms() -> int:
    return int(time.time() * 1000)

def open_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    return conn

def insert_game(cur: sqlite3.Cursor, g: Dict[str, Any], source: str) -> bool:
    gid = g.get("id")
    if not gid:
        return False

    perf = g.get("perf")
    rated = 1 if g.get("rated") else 0
    players = g.get("players", {}) or {}
    w = players.get("white", {}) if isinstance(players, dict) else {}
    b = players.get("black", {}) if isinstance(players, dict) else {}
    w_user = (w.get("user") or {})
    b_user = (b.get("user") or {})
    white = (w_user.get("id") or w_user.get("name") or "").lower()
    black = (b_user.get("id") or b_user.get("name") or "").lower()
    white_elo = w.get("rating")
    black_elo = b.get("rating")
    utc_ms = g.get("lastMoveAt") or g.get("createdAt")
    try:
        utc_ms = int(utc_ms) if utc_ms is not None else None
    except Exception:
        utc_ms = None

    cur.execute("""
        INSERT OR IGNORE INTO games
          (id, utc_ms, rated, perf, white, black, white_elo, black_elo, ingested_ms, source)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (gid, utc_ms, rated, perf, white, black, white_elo, black_elo, now_ms(), source))
    return cur.rowcount == 1

def bump_player_seen(cur: sqlite3.Cursor, username: str, last_game_ms: Optional[int]):
    u = username.lower()
    ts = now_ms()
    if last_game_ms is None:
        cur.execute("UPDATE players SET updated_ms=? WHERE username=?", (ts, u))
        return
    cur.execute("""
        UPDATE players
        SET last_seen_ms = CASE
             WHEN last_seen_ms IS NULL THEN ?
             WHEN last_seen_ms < ? THEN ?
             ELSE last_seen_ms END,
            updated_ms = ?
        WHERE username = ?
    """, (last_game_ms, last_game_ms, last_game_ms, ts, u))

def upsert_player(cur: sqlite3.Cursor, username: str, discovered_by: str,
                  seen_utc_ms: Optional[int], window_start_ms: int, elo_at_game: Optional[int] = None) -> str:
    u = (username or "").lower()
    ts = now_ms()
    cur.execute("SELECT username, last_seen_ms, elo_peak_rapid FROM players WHERE username=?", (u,))
    row = cur.fetchone()
    if row is None:
        cur.execute("""
          INSERT INTO players (username, active, elo_peak_rapid, last_seen_ms, next_since_ms, discovered_by, added_ms, updated_ms)
          VALUES (?, 1, ?, ?, ?, ?, ?, ?)
        """, (u, elo_at_game, seen_utc_ms, window_start_ms, discovered_by, ts, ts))
        return "insert"
    else:
        _, last_seen, peak = row
        new_last = max(last_seen or 0, seen_utc_ms) if seen_utc_ms else last_seen
        new_peak = max(peak or 0, elo_at_game or 0) if elo_at_game else peak
        cur.execute("""
          UPDATE players
          SET active=1, last_seen_ms=?, elo_peak_rapid=?, updated_ms=?
          WHERE username=?
        """, (new_last, new_peak, ts, u))
        return "update"

# ---------- HTTP ----------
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

def ndjson_stream_user_games(
    session: requests.Session,
    token: str,
    username: str,
    since_ms: Optional[int],
    max_games: int,
    sleep_ms: int,
):
    """
    Инджест без PGN: просим только метаданные, moves=false, pgnInJson не запрашиваем.
    """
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
        "User-Agent": "openChessBase-ingest/1.0"
    }
    url = USER_GAMES_URL_TPL.format(username=username)

    time.sleep(sleep_ms / 1000.0)

    with session.get(url, headers=headers, params=params, stream=True, timeout=60) as r:
        r.raise_for_status()
        for raw in r.iter_lines(decode_unicode=False):
            if not raw:
                continue
            try:
                obj = json.loads(raw.decode("utf-8", "ignore"))
            except json.JSONDecodeError:
                continue
            yield obj

# ---------- filters ----------
def is_bot_side(side: Dict[str, Any]) -> bool:
    user = side.get("user") or {}
    if not isinstance(user, dict):
        return False
    if user.get("title") == "BOT":
        return True
    return bool(user.get("bot"))

def accept_by_elo(game: Dict[str, Any], min_elo: int, both_sides: bool, exclude_bots: bool) -> bool:
    players = (game.get("players") or {})
    w = players.get("white", {}) if isinstance(players, dict) else {}
    b = players.get("black", {}) if isinstance(players, dict) else {}
    if exclude_bots and (is_bot_side(w) or is_bot_side(b)):
        return False

    def rating(p):
        r = p.get("rating")
        return int(r) if isinstance(r, int) else None

    rw, rb = rating(w), rating(b)
    if rw is None or rb is None:
        return False
    return (rw >= min_elo and rb >= min_elo) if both_sides else (rw >= min_elo or rb >= min_elo)

# ---------- main ----------
def main():
    load_dotenv()
    token = os.getenv("LICHESS_TOKEN")
    if not token:
        print("❌ LICHESS_TOKEN not set in .env", file=sys.stderr)
        sys.exit(1)

    ap = argparse.ArgumentParser(description="INGEST ONLY: rapid+rated metadata → SQLite (no PGN)")
    ap.add_argument("--mode", choices=["latestN", "window"], default="latestN",
                    help="latestN: take last N games per player (no since); window: lookback window")
    ap.add_argument("--perUserMax", type=int, default=50, help="N games per player when mode=latestN")
    ap.add_argument("--days", type=int, default=14, help="lookback window if mode=window or cursor empty")
    ap.add_argument("--capPlayers", type=int, default=400, help="max players to process per run")
    ap.add_argument("--sleepMs", type=int, default=800, help="throttle between users (ms)")
    ap.add_argument("--minElo", type=int, default=2200, help="rating threshold (rapid, at game time)")
    ap.add_argument("--bothSides", action="store_true", help="require both players >= minElo (default: any side)")
    ap.add_argument("--excludeBots", action="store_true", help="skip games with BOT side")
    ap.add_argument("--passiveSnowballCap", type=int, default=1000,
                    help="max newly upserted players (>=minElo) discovered passively during ingest; 0 disables")
    args = ap.parse_args()

    session = build_retrying_session()

    window_ms = int(timedelta(days=args.days).total_seconds() * 1000)
    window_since = now_ms() - window_ms

    print("== ingest_recent start ==")
    print(f"mode={args.mode} | perUserMax={args.perUserMax} | minElo={args.minElo} | bothSides={bool(args.bothSides)}")
    print(f"capPlayers={args.capPlayers} | sleepMs={args.sleepMs} | excludeBots={bool(args.excludeBots)}")

    processed_players = 0
    total_seen = 0
    total_inserted = 0
    total_dupe_skipped = 0
    snowball_new = 0
    snowball_upd = 0

    with open_db() as conn:
        cur = conn.cursor()

        # активные игроки (самые свежие сначала)
        cur.execute("""
            SELECT username, COALESCE(next_since_ms, ?) AS since_ms
            FROM players
            WHERE active = 1
            ORDER BY COALESCE(last_seen_ms, 0) DESC, updated_ms DESC
            LIMIT ?
        """, (window_since, args.capPlayers))
        rows = cur.fetchall()

        for idx, (username, since_ms_from_db) in enumerate(rows, start=1):
            username = username.lower()
            if args.mode == "latestN":
                since_for_req = None
                per_user_max = args.perUserMax
            else:
                since_for_req = int(since_ms_from_db or window_since)
                per_user_max = 1000

            print(f"[{idx}/{len(rows)}] user={username} mode={args.mode} since={since_for_req} perUserMax={per_user_max}")
            inserted_for_user = 0
            seen_for_user = 0
            last_game_ms = None

            try:
                for game in ndjson_stream_user_games(
                    session=session, token=token, username=username,
                    since_ms=since_for_req, max_games=per_user_max, sleep_ms=args.sleepMs
                ):
                    if not accept_by_elo(game, args.minElo, args.bothSides, args.excludeBots):
                        continue

                    new_row = insert_game(cur, game, source="ingest latestN" if args.mode=="latestN" else "ingest window")
                    if new_row:
                        inserted_for_user += 1
                    else:
                        total_dupe_skipped += 1

                    ts = game.get("lastMoveAt") or game.get("createdAt")
                    try:
                        ts = int(ts) if ts is not None else None
                    except Exception:
                        ts = None
                    if ts:
                        last_game_ms = max(last_game_ms or 0, ts)

                    # пассивный snowball
                    if args.passiveSnowballCap != 0 and snowball_new < args.passiveSnowballCap:
                        players = game.get("players", {}) or {}
                        for side_key in ("white", "black"):
                            side = players.get(side_key, {})
                            user = (side.get("user") or {})
                            name = (user.get("id") or user.get("name"))
                            elo  = side.get("rating")
                            if name and isinstance(elo, int) and elo >= args.minElo:
                                res = upsert_player(cur, name, "snowball", last_game_ms, window_since, elo_at_game=elo)
                                if res == "insert":
                                    snowball_new += 1
                                else:
                                    snowball_upd += 1

                    seen_for_user += 1

                bump_player_seen(cur, username, last_game_ms)
                conn.commit()

            except requests.HTTPError as he:
                if he.response is not None and he.response.status_code == 429:
                    print(f"  ! 429 for {username}, backoff 5s…", file=sys.stderr)
                    conn.commit(); time.sleep(5)
                else:
                    print(f"  ! HTTP error for {username}: {he}", file=sys.stderr); conn.commit()
            except Exception as e:
                print(f"  ! error for {username}: {e}", file=sys.stderr); conn.commit()

            print(f"  ✓ seen={seen_for_user}, inserted={inserted_for_user}")
            processed_players += 1
            total_seen += seen_for_user
            total_inserted += inserted_for_user

    print("== ingest_recent done ==")
    print(f"players processed: {processed_players}/{len(rows)} | games seen: {total_seen} | new inserted: {total_inserted} | dupes skipped: {total_dupe_skipped}")
    print(f"passive snowball: +{snowball_new} new, ~{snowball_upd} updated (cap {args.passiveSnowballCap})")

if __name__ == "__main__":
    main()
