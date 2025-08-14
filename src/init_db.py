#!/usr/bin/env python3
import sqlite3
import pathlib
import time

DB_PATH = pathlib.Path(__file__).resolve().parents[1] / "db" / "players.sqlite"
DB_PATH.parent.mkdir(parents=True, exist_ok=True)

V1_DDL = [
    # players
    """
    CREATE TABLE IF NOT EXISTS players (
        username         TEXT PRIMARY KEY,          -- lichess id (lowercase)
        active           INTEGER NOT NULL DEFAULT 1,
        elo_peak_rapid   INTEGER,                   -- опционально
        last_seen_ms     INTEGER,                   -- когда видели rapid rated игру
        next_since_ms    INTEGER,                   -- курсор: с какого момента тянуть дальше
        discovered_by    TEXT,                      -- leaderboard | snowball | pinned
        added_ms         INTEGER NOT NULL,
        updated_ms       INTEGER NOT NULL
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_players_active_seen ON players(active, last_seen_ms);",

    # games
    """
    CREATE TABLE IF NOT EXISTS games (
        id           TEXT PRIMARY KEY,  -- lichess game id из [Site "https://lichess.org/<id>"]
        utc_ms       INTEGER NOT NULL,
        rated        INTEGER NOT NULL,  -- 1/0
        perf         TEXT NOT NULL,     -- 'rapid'
        white        TEXT NOT NULL,
        black        TEXT NOT NULL,
        white_elo    INTEGER,
        black_elo    INTEGER,
        ingested_ms  INTEGER NOT NULL,  -- когда мы подсосали игру
        source       TEXT               -- fetch_recent vX / импорт и т.п.
        -- sha1_moves TEXT UNIQUE       -- можно включить как fallback ключ
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_games_perf_time ON games(perf, utc_ms);",
    "CREATE INDEX IF NOT EXISTS idx_games_players ON games(white, black);"
]

def get_user_version(cur: sqlite3.Cursor) -> int:
    cur.execute("PRAGMA user_version;")
    return cur.fetchone()[0]

def set_user_version(cur: sqlite3.Cursor, ver: int) -> None:
    cur.execute(f"PRAGMA user_version = {ver};")

def migrate_to_v1(cur: sqlite3.Cursor) -> None:
    for ddl in V1_DDL:
        cur.execute(ddl)

def main():
    now_ms = int(time.time() * 1000)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")  # баланс скорость/надёжность
        cur = conn.cursor()

        ver = get_user_version(cur)
        print(f"DB: {DB_PATH}")
        print(f"current schema version: {ver}")

        if ver == 0:
            print("→ applying migration v1 ...")
            migrate_to_v1(cur)
            set_user_version(cur, 1)
            conn.commit()
            print("✅ migrated to v1")
        else:
            print("✅ no migration needed")

        # минимальные sanity-инсерты при первом запуске (опционально)
        if ver == 0:
            # пример: можно засеять таблицу players кем-то пиннутым
            pass

if __name__ == "__main__":
    main()
