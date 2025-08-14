#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os, sys, time, argparse, sqlite3, pathlib, json, collections
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List, Tuple, Deque, Set
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ROOT = pathlib.Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "db" / "players.sqlite"

LEADERBOARD_URL_TPL = "https://lichess.org/player/top/{n}/rapid"
USER_GAMES_URL_TPL  = "https://lichess.org/api/games/user/{username}"

# ---------- DB ----------
def now_ms() -> int:
    return int(time.time() * 1000)

def open_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    return conn

def upsert_player(cur: sqlite3.Cursor, username: str, discovered_by: str,
                  seen_utc_ms: Optional[int], window_start_ms: int) -> str:
    u = (username or "").lower()
    ts = now_ms()
    cur.execute("""SELECT username, last_seen_ms FROM players WHERE username = ?""", (u,))
    row = cur.fetchone()
    if row is None:
        cur.execute("""
          INSERT INTO players (username, active, elo_peak_rapid, last_seen_ms, next_since_ms, discovered_by, added_ms, updated_ms)
          VALUES (?, 1, NULL, ?, ?, ?, ?, ?)
        """, (u, seen_utc_ms, window_start_ms, discovered_by, ts, ts))
        return "insert"
    else:
        _, last_seen = row
        if seen_utc_ms is not None:
            new_last = max(last_seen or 0, seen_utc_ms)
        else:
            new_last = last_seen
        cur.execute("""
          UPDATE players
          SET active=1, last_seen_ms=?, updated_ms=?
          WHERE username=?
        """, (new_last, ts, u))
        return "update"

def bump_next_since(cur: sqlite3.Cursor, username: str, new_since_ms: int, last_game_ms: Optional[int]):
    u = username.lower()
    ts = now_ms()
    if last_game_ms is not None:
        cur.execute("""
          UPDATE players
          SET next_since_ms=?, last_seen_ms=CASE
               WHEN last_seen_ms IS NULL THEN ?
               WHEN last_seen_ms < ? THEN ?
               ELSE last_seen_ms END,
              updated_ms=?
          WHERE username=?
        """, (new_since_ms, last_game_ms, last_game_ms, last_game_ms, ts, u))
    else:
        cur.execute("""UPDATE players SET next_since_ms=?, updated_ms=? WHERE username=?""",
                    (new_since_ms, ts, u))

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

def ndjson_stream_user_games(session: requests.Session, token: str, username: str,
                             since_ms: Optional[int], max_games: int, sleep_ms: int):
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
        "User-Agent": "openChessBase-expand/1.0"
    }
    url = USER_GAMES_URL_TPL.format(username=username)
    time.sleep(sleep_ms / 1000.0)
    with session.get(url, headers=headers, params=params, stream=True, timeout=60) as r:
        r.raise_for_status()
        for raw in r.iter_lines(decode_unicode=False):
            if not raw: 
                continue
            try:
                yield json.loads(raw.decode("utf-8", "ignore"))
            except json.JSONDecodeError:
                continue

def get_leaderboard(session: requests.Session, token: str, top_n: int) -> List[str]:
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.lichess.v3+json",
        "User-Agent": "openChessBase-expand/1.0"
    }
    url = LEADERBOARD_URL_TPL.format(n=top_n)
    r = session.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    data = r.json()
    return [u["id"] for u in data.get("users", []) if "id" in u]

# ---------- helpers ----------
def pick_candidates(game: Dict[str,Any]) -> Tuple[List[Tuple[str,int]], Optional[int]]:
    players = (game.get("players") or {})
    w = players.get("white", {}) if isinstance(players, dict) else {}
    b = players.get("black", {}) if isinstance(players, dict) else {}
    def extract(p):
        user = p.get("user") or {}
        name = (user.get("id") or user.get("name"))
        rating = p.get("rating")
        if name and isinstance(rating, int):
            return (name, rating)
        return None
    cand = []
    ww = extract(w); bb = extract(b)
    if ww: cand.append(ww)
    if bb: cand.append(bb)
    ts = game.get("lastMoveAt") or game.get("createdAt")
    try: ts = int(ts) if ts is not None else None
    except: ts = None
    return cand, ts

# ---------- main ----------
def main():
    load_dotenv()
    token = os.getenv("LICHESS_TOKEN")
    if not token:
        print("❌ LICHESS_TOKEN not set in .env", file=sys.stderr)
        sys.exit(1)

    ap = argparse.ArgumentParser(description="DB-driven snowball: expand elite player pool from existing DB players")
    ap.add_argument("--days", type=int, default=14, help="lookback window (days) for discovery")
    ap.add_argument("--minElo", type=int, default=2200, help="rating threshold to admit opponents")
    ap.add_argument("--capQueue", type=int, default=1500, help="max total players to process per run (BFS)")
    ap.add_argument("--capStart", type=int, default=400, help="how many starting players to seed from DB")
    ap.add_argument("--maxGamesPerUser", type=int, default=60, help="max games to read per player in discovery")
    ap.add_argument("--sleepMs", type=int, default=800, help="throttle between requests (ms)")
    ap.add_argument("--seedTopN", type=int, default=0, help="optionally add leaderboard seeds (0 = skip)")
    ap.add_argument("--fallbackDays", type=int, default=60, help="if empty window, a second try with wider window")
    args = ap.parse_args()

    window_ms = int(timedelta(days=args.days).total_seconds() * 1000)
    since_default = now_ms() - window_ms

    session = build_retrying_session()

    # ---- initial queue from DB (active players) ----
    queue: Deque[str] = collections.deque()
    visited: Set[str] = set()
    discovered_set: Set[str] = set()

    with open_db() as conn:
        cur = conn.cursor()
        cur.execute("""
          SELECT username FROM players
          WHERE active=1
          ORDER BY COALESCE(last_seen_ms,0) DESC, updated_ms DESC
          LIMIT ?
        """, (args.capStart,))
        for (u,) in cur.fetchall():
            u = u.lower()
            queue.append(u)
            visited.add(u)   # чтобы не закинуть дубль снова
        conn.commit()

    # optional: add leaderboard seeds
    if args.seedTopN > 0:
        try:
            seeds = get_leaderboard(session, token, args.seedTopN)
            for u in seeds:
                u = u.lower()
                if u not in visited:
                    queue.append(u)
                    visited.add(u)
        except Exception as e:
            print(f"warn: leaderboard fetch failed: {e}", file=sys.stderr)

    print(f"== expand_players start ==")
    print(f"start queue={len(queue)} | capQueue={args.capQueue} | minElo={args.minElo} | window={args.days}d")

    processed = 0
    inserts = updates = 0
    total_seen_games = 0
    total_new_discovered = 0

    with open_db() as conn:
        cur = conn.cursor()

        while queue and processed < args.capQueue:
            u = queue.popleft()
            processed += 1
            print(f"[{processed}] scan {u} …")

            seen_games = 0
            new_for_u = 0
            last_ms = None

            def fetch_once(since_ms: Optional[int], label: str):
                nonlocal seen_games, new_for_u, last_ms, inserts, updates, total_seen_games, total_new_discovered
                try:
                    for game in ndjson_stream_user_games(session, token, u, since_ms, args.maxGamesPerUser, args.sleepMs):
                        cand, ts = pick_candidates(game)
                        if ts:
                            last_ms = max(last_ms or 0, ts)
                        # mark activity for u
                        upsert_player(cur, u, "snowball" if processed>1 else "leaderboard", ts, since_default)
                        for name, elo in cand:
                            if elo >= args.minElo:
                                res = upsert_player(cur, name, "snowball", ts, since_default)
                                if name.lower() not in discovered_set:
                                    discovered_set.add(name.lower())
                                    if res == "insert":
                                        new_for_u += 1
                                        total_new_discovered += 1
                                        # BFS push
                                        if len(queue) + processed < args.capQueue:
                                            queue.append(name.lower())
                                if res == "insert":
                                    inserts += 1
                                else:
                                    updates += 1
                        seen_games += 1
                        total_seen_games += 1
                except requests.HTTPError as he:
                    if he.response is not None and he.response.status_code == 429:
                        print(f"  ! 429 on {u} during {label}, sleep 5s", file=sys.stderr)
                        conn.commit(); time.sleep(5)
                    else:
                        print(f"  ! HTTP {he} on {u} during {label}", file=sys.stderr)
                        conn.commit()
                except Exception as e:
                    print(f"  ! err on {u} during {label}: {e}", file=sys.stderr)
                    conn.commit()

            # main window
            fetch_once(since_default, "window")
            if seen_games == 0 and args.fallbackDays > 0:
                wide_since = now_ms() - int(timedelta(days=args.fallbackDays).total_seconds() * 1000)
                print(f"  ↪ no games in {args.days}d → fallback {args.fallbackDays}d")
                fetch_once(wide_since, "fallback")

            # move cursor for u
            new_since = (last_ms + 1) if last_ms else now_ms()
            bump_next_since(cur, u, new_since, last_ms)
            conn.commit()

            print(f"  ✓ seen={seen_games}, new_discovered={new_for_u}, queue_now={len(queue)}")

    print(f"== expand_players done ==")
    print(f"processed={processed} | seen_games={total_seen_games} | players inserted={inserts} updated={updates} | newly discovered via snowball={total_new_discovered}")
    print("tip: run periodically; then run fetch_recent.py to dump PGN.")
    
if __name__ == "__main__":
    main()
