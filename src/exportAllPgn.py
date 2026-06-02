#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os, sys, sqlite3, pathlib, argparse, time, random
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ROOT     = pathlib.Path(__file__).resolve().parents[1]
DB_PATH  = ROOT / "db" / "players.sqlite"
OUT_DIR  = ROOT / "data"

API_A = "https://lichess.org/games/export/_ids"
API_B = "https://lichess.org/api/games/export/_ids"
API_ONE = "https://lichess.org/api/game/export/{}"

def build_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=0.7,
        status_forcelist=(429,500,502,503,504),
        allowed_methods=frozenset(["GET","POST"])
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s

def has_pgn_headers(pgn: str) -> bool:
    # минимальная проверка: есть ли заголовок PGN
    return any(line.startswith("[Event ") for line in pgn.splitlines())

# ----- четыре способа батча -----
def post_ids_comma(session: requests.Session, token: str, url: str, ids, params, timeout=(10,60)) -> str:
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/x-chess-pgn",
        "User-Agent": "openChessBase-export/1.2",
    }
    # ВАЖНО: строка "id1,id2,...", без ключа
    data = ",".join(ids)
    with session.post(url, headers=headers, data=data, params=params, timeout=timeout) as r:
        if r.status_code == 429: raise requests.HTTPError("429", response=r)
        r.raise_for_status()
        return r.text

def post_ids_textplain(session, token, url, ids, params, timeout=(10,60)) -> str:
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/x-chess-pgn",
        "User-Agent": "openChessBase-export/1.2",
        "Content-Type": "text/plain; charset=utf-8",
    }
    body = ("\n".join(ids)).encode("utf-8")
    with session.post(url, headers=headers, data=body, params=params, timeout=timeout) as r:
        if r.status_code == 429: raise requests.HTTPError("429", response=r)
        r.raise_for_status()
        return r.text

def post_ids_formkey(session, token, url, ids, params, timeout=(10,60)) -> str:
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/x-chess-pgn",
        "User-Agent": "openChessBase-export/1.2",
        "Content-Type": "application/x-www-form-urlencoded; charset=utf-8",
    }
    with session.post(url, headers=headers, data={"ids": ",".join(ids)}, params=params, timeout=timeout) as r:
        if r.status_code == 429: raise requests.HTTPError("429", response=r)
        r.raise_for_status()
        return r.text

def get_single_fallback(session, token, ids, params, timeout=(10,60)) -> str:
    # медленный, но гарантированный путь
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/x-chess-pgn",
        "User-Agent": "openChessBase-export/1.2",
    }
    chunks = []
    for gid in ids:
        with session.get(API_ONE.format(gid), headers=headers, params=params, timeout=timeout) as r:
            if r.status_code == 429: raise requests.HTTPError("429", response=r)
            r.raise_for_status()
            chunks.append(r.text if r.text.endswith("\n") else (r.text + "\n"))
        # микрослип, чтобы точно не клацать 429
        time.sleep(0.15 + random.uniform(0,0.15))
    return "".join(chunks)

def fetch_batch(session, token, ids, params):
    # последовательные фолбэки
    for url in (API_A, API_B):
        try:
            p = post_ids_comma(session, token, url, ids, params)
            if has_pgn_headers(p): return p
        except requests.HTTPError as he:
            if not (he.response is not None and he.response.status_code == 429):
                # попробуем другие формы тела даже при иных ошибках
                pass

        p = post_ids_textplain(session, token, url, ids, params)
        if has_pgn_headers(p): return p

        p = post_ids_formkey(session, token, url, ids, params)
        if has_pgn_headers(p): return p

    # крайний случай — по одному
    return get_single_fallback(session, token, ids, params)

def load_all_ids_sorted(db_path: pathlib.Path):
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute("SELECT id FROM games ORDER BY utc_ms ASC;")
        return [r[0] for r in cur.fetchall()]
    finally:
        conn.close()

def main():
    load_dotenv()
    token = os.getenv("LICHESS_TOKEN")
    if not token:
        print("❌ LICHESS_TOKEN not set in .env", file=sys.stderr)
        sys.exit(1)

    ap = argparse.ArgumentParser(description="Export ALL games to a single plain-text PGN.")
    ap.add_argument("--out", type=pathlib.Path, default=OUT_DIR / "all_rapid_rated.pgn")
    ap.add_argument("--chunk", type=int, default=220, help="IDs per batch")
    ap.add_argument("--sleepMs", type=int, default=850, help="throttle between batches")
    ap.add_argument("--opening", action="store_true", help="include opening tags")
    ap.add_argument("--clocks", action="store_true", help="include clocks")
    ap.add_argument("--evals", action="store_true", help="include engine evals (heavy)")
    ap.add_argument("--literate", action="store_true", help="include comments/literate")
    args = ap.parse_args()

    args.out.parent.mkdir(parents=True, exist_ok=True)

    ids = load_all_ids_sorted(DB_PATH)
    if not ids:
        print("No games in DB."); return
    total = len(ids)

    # параметры экспорта (moves — по умолчанию есть)
    params = {
        "moves": "true",
        "opening": "true" if args.opening else "false",
        "clocks": "true" if args.clocks else "false",
        "evals": "true" if args.evals else "false",
        "literate": "true" if args.literate else "false",
    }

    if args.out.exists(): args.out.unlink()

    session = build_session()
    print(f"Exporting {total} games → {args.out}")

    done = 0
    batches = (total + args.chunk - 1) // args.chunk
    with open(args.out, "w", encoding="utf-8") as fout:
        for bi in range(batches):
            lo = bi * args.chunk
            hi = min((bi+1)*args.chunk, total)
            batch = ids[lo:hi]

            tries = 0
            while True:
                try:
                    pgn = fetch_batch(session, token, batch, params)
                    if not has_pgn_headers(pgn):
                        raise RuntimeError("Empty batch (no [Event]) after all fallbacks")
                    fout.write(pgn)
                    if not pgn.endswith("\n"): fout.write("\n")
                    done += len(batch)
                    print(f"[{bi+1}/{batches}] +{len(batch)} → {done}/{total}")
                    break
                except requests.HTTPError as he:
                    if he.response is not None and he.response.status_code == 429:
                        wait = args.sleepMs + 1800 + int(random.uniform(0,400))
                        print(f"  ! 429, backoff {wait} ms …", file=sys.stderr)
                        time.sleep(wait/1000.0)
                        continue
                    raise
                except Exception as e:
                    tries += 1
                    if tries <= 3:
                        wait = (args.sleepMs*(tries+1)) + int(random.uniform(0,400))
                        print(f"  ! batch {bi+1} failed: {e} → retry in {wait} ms", file=sys.stderr)
                        time.sleep(wait/1000.0)
                        continue
                    raise

            # базовый троттлинг
            sleep = args.sleepMs + int(random.uniform(-0.25, 0.25) * args.sleepMs)
            time.sleep(max(0, sleep)/1000.0)

    print("✅ Done. Import the .pgn into ChessBase.")

if __name__ == "__main__":
    main()
