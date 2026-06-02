#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os, sys, time, argparse, sqlite3, pathlib, json, collections, random
from datetime import timedelta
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
                  seen_utc_ms: Optional[int], window_start_ms: int,
                  elo_at_game: Optional[int] = None) -> str:
    """
    Апсерт игрока: активируем, обновляем last_seen и ПИК Elo (если пришёл).
    next_since_ms не трогаем тут — им рулит bump_next_since().
    """
    u = (username or "").lower()
    ts = now_ms()
    cur.execute("""SELECT username, last_seen_ms, elo_peak_rapid FROM players WHERE username = ?""", (u,))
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

def bump_next_since(cur: sqlite3.Cursor, username: str, new_since_ms: int, last_game_ms: Optional[int]):
    """
    Сдвигаем персональный курсор; при необходимости подтягиваем last_seen_ms вперёд.
    """
    u = username.lower()
    ts = now_ms()
    if last_game_ms is not None:
        cur.execute("""
          UPDATE players
          SET next_since_ms=?,
              last_seen_ms = CASE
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
                             since_ms: Optional[int], max_games: int,
                             sleep_ms: int, jitter_ms: int):
    # лёгкий джиттер чтоб не биться в такт
    delay = max(0, sleep_ms + random.randint(-jitter_ms, jitter_ms))
    time.sleep(delay / 1000.0)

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
        "User-Agent": "openChessBase-expand/1.1"
    }
    url = USER_GAMES_URL_TPL.format(username=username)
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
        "User-Agent": "openChessBase-expand/1.1"
    }
    url = LEADERBOARD_URL_TPL.format(n=top_n)
    r = session.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    data = r.json()
    return [u["id"] for u in data.get("users", []) if "id" in u]

# ---------- helpers ----------
def is_bot_side(side: Dict[str, Any]) -> bool:
    user = (side.get("user") or {})
    if not isinstance(user, dict):
        return False
    return user.get("title") == "BOT" or bool(user.get("bot"))

def pick_candidates(game: Dict[str,Any], exclude_bots: bool) -> Tuple[List[Tuple[str,int]], Optional[int]]:
    players = (game.get("players") or {})
    w = players.get("white", {}) if isinstance(players, dict) else {}
    b = players.get("black", {}) if isinstance(players, dict) else {}

    cand: List[Tuple[str,int]] = []

    def ext(p):
        if exclude_bots and is_bot_side(p):
            return None
        user = p.get("user") or {}
        name = (user.get("id") or user.get("name"))
        rating = p.get("rating")
        if name and isinstance(rating, int):
            return (str(name).lower(), int(rating))
        return None

    ww = ext(w); bb = ext(b)
    if ww: cand.append(ww)
    if bb: cand.append(bb)

    ts = game.get("lastMoveAt") or game.get("createdAt")
    try:
        ts = int(ts) if ts is not None else None
    except Exception:
        ts = None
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
    ap.add_argument("--perUserDiscoverCap", type=int, default=20, help="max newly discovered players to enqueue from one source user")
    ap.add_argument("--maxGamesPerUser", type=int, default=60, help="max games to read per player in discovery")
    ap.add_argument("--sleepMs", type=int, default=800, help="throttle between requests (ms)")
    ap.add_argument("--jitterMs", type=int, default=250, help="± jitter for sleepMs to reduce 429")
    ap.add_argument("--seedTopN", type=int, default=0, help="optionally add leaderboard seeds (0 = skip)")
    ap.add_argument("--fallbackDays", type=int, default=60, help="if empty window, a second try with wider window")
    ap.add_argument("--excludeBots", action="store_true", help="skip BOT accounts from discovery")
    args = ap.parse_args()

    window_ms = int(timedelta(days=args.days).total_seconds() * 1000)
    since_default = now_ms() - window_ms

    session = build_retrying_session()

    # ---- initial queue from DB (active players, по курсору) ----
    queue: Deque[str] = collections.deque()
    visited: Set[str] = set()
    discovered_set: Set[str] = set()

    with open_db() as conn:
        cur = conn.cursor()
        cur.execute("""
          SELECT username
          FROM players
          WHERE active=1
          ORDER BY COALESCE(next_since_ms,0) ASC, COALESCE(last_seen_ms,0) ASC
          LIMIT ?
        """, (args.capStart,))
        for (u,) in cur.fetchall():
            u = u.lower()
            queue.append(u)
            visited.add(u)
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
    total_429 = 0

    with open_db() as conn:
        cur = conn.cursor()

        while queue and processed < args.capQueue:
            u = queue.popleft()
            processed += 1

            # снимаем персональные курсоры юзера
            cur.execute("SELECT last_seen_ms, next_since_ms FROM players WHERE username=?", (u,))
            row = cur.fetchone()
            last_seen_ms, next_since_ms = (row if row else (None, None))

            # санити: если курсор отстал от last_seen — подхватим от last_seen+1
            since_candidate = since_default
            if next_since_ms is not None:
                since_candidate = max(since_candidate, int(next_since_ms))
            if last_seen_ms is not None:
                since_candidate = max(since_candidate, int(last_seen_ms) + 1)

            # не уходим в будущее: Lichess игнорит future-since, но мы всё равно страхуемся
            since_param = max(since_default, since_candidate)

            print(f"[{processed}] scan {u} … since={since_param}")

            seen_games = 0
            new_for_u = 0
            last_ms = None

            def fetch_once(since_ms: Optional[int], label: str):
                nonlocal seen_games, new_for_u, last_ms, inserts, updates, total_seen_games, total_new_discovered, total_429
                try:
                    for game in ndjson_stream_user_games(session, token, u, since_ms, args.maxGamesPerUser, args.sleepMs, args.jitterMs):
                        # кандидаты (с Elo, без ботов по желанию)
                        cand, ts = pick_candidates(game, exclude_bots=args.excludeBots)
                        if ts:
                            last_ms = max(last_ms or 0, ts)

                        # помечаем активность исходника
                        upsert_player(cur, u, "snowball", ts, since_default)

                        # раздаём снежок
                        for name, elo in cand:
                            if elo < args.minElo:
                                continue
                            res = upsert_player(cur, name, "snowball", ts, since_default, elo_at_game=elo)
                            newly_seen = (name not in discovered_set)
                            if newly_seen:
                                discovered_set.add(name)
                                if res == "insert":
                                    # локальный кап новичков с одного источника
                                    if new_for_u < args.perUserDiscoverCap and (len(queue) + processed) < args.capQueue:
                                        queue.append(name)
                                    new_for_u += 1
                                    total_new_discovered += 1
                            if res == "insert":
                                inserts += 1
                            else:
                                updates += 1

                        seen_games += 1
                        total_seen_games += 1
                except requests.HTTPError as he:
                    if he.response is not None and he.response.status_code == 429:
                        total_429 += 1
                        print(f"  ! 429 on {u} during {label}, sleep 5s", file=sys.stderr)
                        conn.commit(); time.sleep(5)
                    else:
                        print(f"  ! HTTP {he} on {u} during {label}", file=sys.stderr)
                        conn.commit()
                except Exception as e:
                    print(f"  ! err on {u} during {label}: {e}", file=sys.stderr)
                    conn.commit()

            # основное окно: персональный курсор
            fetch_once(since_param, "cursor")

            # если пусто — расширяем окно (fallback)
            if seen_games == 0 and args.fallbackDays > 0:
                wide_since = now_ms() - int(timedelta(days=args.fallbackDays).total_seconds() * 1000)
                print(f"  ↪ no games since={since_param} → fallback {args.fallbackDays}d (since={wide_since})")
                fetch_once(wide_since, "fallback")

            # сдвигаем курсор у пользователя
            new_since = (last_ms + 1) if last_ms else now_ms()
            bump_next_since(cur, u, new_since, last_ms)
            conn.commit()

            print(f"  ✓ seen={seen_games}, new_discovered={new_for_u}, queue_now={len(queue)}")

    print(f"== expand_players done ==")
    print(f"processed={processed} | seen_games={total_seen_games} | players inserted={inserts} updated={updates} | newly discovered via snowball={total_new_discovered} | 429={total_429}")
    print("tip: run periodically; then run ingest/fetch to fill games/PGN.")

if __name__ == "__main__":
    main()
