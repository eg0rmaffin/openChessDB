#!/usr/bin/env python3
# -*- coding: utf-8 -*-

# ingest-only: без PGN, только метаданные игр в SQLite + пассивный snowball

import os, sys, time, argparse, sqlite3, pathlib, json, random
from datetime import timedelta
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

def _jitter_sleep(ms: int):
    # +-30% джиттер, чтобы не попадать в «резонанс» с лимитами
    j = ms + int(random.uniform(-0.3, 0.3) * ms)
    time.sleep(max(0, j) / 1000.0)

def ndjson_stream_user_games(
    session: requests.Session,
    token: str,
    username: str,
    since_ms: Optional[int],
    max_games: int,
    sleep_ms: int,
):
    # Инджест без PGN: только метаданные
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
        "User-Agent": "openChessBase-ingest/1.1",
        "Connection": "close",
    }
    url = USER_GAMES_URL_TPL.format(username=username)

    _jitter_sleep(sleep_ms)

    # Раздельные таймауты: (connect, read) — меньше «залипаний»
    with session.get(url, headers=headers, params=params, stream=True, timeout=(10, 20)) as r:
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
    ap.add_argument("--mode", choices=["latestN", "window"], default="window",
                    help="latestN: брать N последних; window: ходить по курсору next_since_ms")
    ap.add_argument("--perUserMax", type=int, default=80, help="кап по вставкам на пользователя")
    ap.add_argument("--days", type=int, default=30, help="lookback window если курсор пуст")
    ap.add_argument("--fallbackDays", type=int, default=90, help="шире окно, если в основном окне пусто")
    ap.add_argument("--capPlayers", type=int, default=1000, help="сколько игроков обработать за прогон")
    ap.add_argument("--sleepMs", type=int, default=700, help="троттлинг между пользователями (мс)")
    ap.add_argument("--minElo", type=int, default=2200, help="порог рейтинга на момент партии")
    ap.add_argument("--bothSides", action="store_true", help="требовать >=minElo у обоих")
    ap.add_argument("--excludeBots", action="store_true", help="пропускать игры с BOT")
    ap.add_argument("--orderBy", choices=["cursor","recent","random"], default="cursor",
                    help="cursor=по next_since_ms; recent=по последней активности; random=случайно")
    ap.add_argument("--passiveSnowballCap", type=int, default=1000,
                    help="лимит новых игроков из пассивного снежного кома (0=off)")
    ap.add_argument("--advanceOnEmpty", action="store_true", default=True)
    ap.add_argument("--no-advanceOnEmpty", dest="advanceOnEmpty", action="store_false")
    args = ap.parse_args()

    session = build_retrying_session()

    window_ms = int(timedelta(days=args.days).total_seconds() * 1000)
    window_since = now_ms() - window_ms

    print("== ingest_recent start ==")
    print(f"mode={args.mode} | perUserMax={args.perUserMax} | minElo={args.minElo} | bothSides={bool(args.bothSides)}")
    print(f"capPlayers={args.capPlayers} | sleepMs={args.sleepMs} | excludeBots={bool(args.excludeBots)} | orderBy={args.orderBy}")

    processed_players = 0
    total_seen = 0
    total_inserted = 0
    total_dupe_skipped = 0
    snowball_new = 0
    snowball_upd = 0

    with open_db() as conn:
        cur = conn.cursor()

        # планировщик
        if args.orderBy == "cursor":
            cur.execute("""
                SELECT username, COALESCE(next_since_ms, ?) AS since_ms
                FROM players
                WHERE active = 1
                ORDER BY since_ms ASC, updated_ms ASC
                LIMIT ?
            """, (window_since, args.capPlayers))
        elif args.orderBy == "recent":
            cur.execute("""
                SELECT username, COALESCE(next_since_ms, ?) AS since_ms
                FROM players
                WHERE active = 1
                ORDER BY COALESCE(last_seen_ms,0) DESC, updated_ms DESC
                LIMIT ?
            """, (window_since, args.capPlayers))
        else:  # random
            cur.execute("""
                SELECT username, COALESCE(next_since_ms, ?) AS since_ms
                FROM players
                WHERE active = 1
                ORDER BY RANDOM()
                LIMIT ?
            """, (window_since, args.capPlayers))

        rows = cur.fetchall()

        for idx, (username, since_ms_from_db) in enumerate(rows, start=1):
            username = username.lower()

            # вычисляем курсор запроса
            if args.mode == "latestN":
                # просим у API не слишком мало и не слишком много
                since_for_req = None
                api_max = min(max(args.perUserMax * 4, args.perUserMax), 120)
            else:
                since_for_req = int(since_ms_from_db or window_since)
                api_max = 1000

            print(f"[{idx}/{len(rows)}] user={username} mode={args.mode} since={since_for_req} apiMax={api_max}")
            inserted_for_user = 0
            seen_for_user = 0
            any_seen_ts = None  # последний timestamp ЛЮБОЙ увиденной игры

            def try_fetch(since_val: Optional[int], label: str):
                nonlocal inserted_for_user, seen_for_user, any_seen_ts, total_dupe_skipped, snowball_new, snowball_upd
                try:
                    for game in ndjson_stream_user_games(
                        session=session, token=token, username=username,
                        since_ms=since_val, max_games=api_max, sleep_ms=args.sleepMs
                    ):
                        # запоминаем ts любой увиденной игры (даже если отфильтровали по Эло)
                        ts = game.get("lastMoveAt") or game.get("createdAt")
                        try:
                            ts = int(ts) if ts is not None else None
                        except Exception:
                            ts = None
                        if ts:
                            any_seen_ts = max(any_seen_ts or 0, ts)

                        # фильтр по рейтингу
                        if not accept_by_elo(game, args.minElo, args.bothSides, args.excludeBots):
                            seen_for_user += 1
                            if args.mode != "latestN" and inserted_for_user >= args.perUserMax:
                                break
                            continue

                        # вставка
                        new_row = insert_game(cur, game, source=f"ingest {label}")
                        if new_row:
                            inserted_for_user += 1
                        else:
                            total_dupe_skipped += 1

                        # пассивный snowball
                        if args.passiveSnowballCap != 0 and snowball_new < args.passiveSnowballCap:
                            players = game.get("players", {}) or {}
                            for side_key in ("white", "black"):
                                side = players.get(side_key, {})
                                user = (side.get("user") or {})
                                name = (user.get("id") or user.get("name"))
                                elo  = side.get("rating")
                                if name and isinstance(elo, int) and elo >= args.minElo:
                                    res = upsert_player(cur, name, "snowball", any_seen_ts, window_since, elo_at_game=elo)
                                    if res == "insert":
                                        snowball_new += 1
                                    else:
                                        snowball_upd += 1

                        seen_for_user += 1

                        # локальный кап по вставкам
                        if inserted_for_user >= args.perUserMax:
                            break

                except requests.HTTPError as he:
                    if he.response is not None and he.response.status_code == 429:
                        print(f"  ! 429 for {username}, backoff 5s…", file=sys.stderr)
                        conn.commit(); time.sleep(5)
                    elif he.response is not None and he.response.status_code == 404:
                        # профиль удалён/переименован — выключаем этого игрока
                        print(f"  ! 404 {username} — deactivating", file=sys.stderr)
                        cur.execute("UPDATE players SET active=0, updated_ms=? WHERE username=?", (now_ms(), username))
                        conn.commit()
                    else:
                        print(f"  ! HTTP error for {username}: {he}", file=sys.stderr); conn.commit()
                except Exception as e:
                    print(f"  ! error for {username}: {e}", file=sys.stderr); conn.commit()

            # основной проход
            try_fetch(since_for_req, "window" if args.mode=="window" else "latestN")

            # fallback, если совсем пусто (только в режиме window)
            if seen_for_user == 0 and args.mode == "window" and args.fallbackDays > 0:
                fb_since = now_ms() - int(timedelta(days=args.fallbackDays).total_seconds() * 1000)
                print(f"  ↪ no games in {args.days}d, fallback {args.fallbackDays}d …")
                try_fetch(fb_since, "fallback")

            # апдейтим курсоры/последнюю активность
            bump_player_seen(cur, username, any_seen_ts)

            # двигаем next_since:
            if args.mode == "latestN":
                # в latestN курсор не важен, но чтобы не циклилось — подвинем к now
                ns = now_ms()
            else:
                if any_seen_ts:
                    ns = any_seen_ts + 1
                else:
                    ns = now_ms() if args.advanceOnEmpty else (since_for_req or window_since)
            bump_next_since(cur, username, ns, any_seen_ts)

            conn.commit()

            print(f"  ✓ seen={seen_for_user}, inserted={inserted_for_user}, last_ts={any_seen_ts}")
            processed_players += 1
            total_seen += seen_for_user
            total_inserted += inserted_for_user

    print("== ingest_recent done ==")
    print(f"players processed: {processed_players}/{len(rows)} | games seen: {total_seen} | new inserted: {total_inserted} | dupes skipped: {total_dupe_skipped}")
    print(f"passive snowball: +{snowball_new} new, ~{snowball_upd} updated (cap {args.passiveSnowballCap})")

if __name__ == "__main__":
    main()
