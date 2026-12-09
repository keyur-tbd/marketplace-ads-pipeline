"""Fill mp_sales.platform_gmv for rows loaded before the column existed (2026-12-09).

Every sales file in the ledger is downloaded again and read with the normal
reader. platform_gmv sits outside row_hash, so each re-built row hashes to the row
already stored, and the value is written onto that row in place -- nothing is
inserted, nothing duplicated.

Disk: the database runs close to the shared ETL stop (etl_disk_check halts every
pipeline at 85% of the _disk budget). An UPDATE writes a new version of each row,
so rows are written in batches and the table is VACUUMed after each one: the next
batch reuses the space the last one freed, and the table grows by about one batch,
not by its own size. The run stops by itself above --max-gib.

Resumable: finished Drive file ids are appended to --state; re-run to continue.

    python backfill_platform_gmv.py [--limit N] [--batch-rows 400000] [--max-gib 63]
"""
import argparse
import json
import logging
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from dotenv import load_dotenv

HERE = os.path.dirname(os.path.abspath(__file__))
# A file trashed in Drive since it was loaded 404s on every attempt: do not spend ~2.5 min on retries.
os.environ.setdefault("MP_DOWNLOAD_ATTEMPTS", "2")
load_dotenv(os.path.join(HERE, ".env"))
sys.path.insert(0, HERE)

from mp import drive  # noqa: E402
from mp.dbadmin import connect  # noqa: E402
from mp.readers import read_file  # noqa: E402
from mp.sink import build_rows  # noqa: E402
from mp.sources import SOURCES  # noqa: E402

log = logging.getLogger("backfill_platform_gmv")


def db_gib(cur) -> float:
    cur.execute("select pg_database_size(current_database()) / 1024.0 ^ 3")
    return float(cur.fetchone()[0])


def flush(conn, pending, max_gib):
    """Write one batch of (row_hash, value) and vacuum. Returns rows updated."""
    if not pending:
        return 0
    cur = conn.cursor()
    hashes = [h for h, _ in pending]
    values = [v for _, v in pending]
    cur.execute("create temp table if not exists gmv_fill (h text primary key, v numeric)")
    cur.execute("truncate gmv_fill")
    for i in range(0, len(hashes), 50000):
        cur.execute("insert into gmv_fill select * from unnest(%s::text[], %s::numeric[]) on conflict (h) do nothing",
                    (hashes[i:i + 50000], values[i:i + 50000]))
    cur.execute("""update public.mp_sales m set platform_gmv = t.v
                   from gmv_fill t
                   where m.row_hash = t.h and m.platform_gmv is distinct from t.v""")
    updated = cur.rowcount
    conn.commit()
    t = time.time()
    conn.autocommit = True
    cur.execute("vacuum public.mp_sales")
    conn.autocommit = False
    size = db_gib(cur)
    log.info("batch: %d values, %d rows updated, vacuum %.0fs, database %.2f GiB",
             len(pending), updated, time.time() - t, size)
    if size > max_gib:
        raise SystemExit(f"database at {size:.2f} GiB, above --max-gib {max_gib}: stopping")
    return updated


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", default=os.path.join(HERE, "cache", "platform_gmv_backfill.done"))
    ap.add_argument("--limit", type=int, help="at most N files this run")
    ap.add_argument("--batch-rows", type=int, default=400000)
    ap.add_argument("--max-gib", type=float, default=63.0)
    ap.add_argument("--workers", type=int, default=6)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    os.makedirs(os.path.dirname(args.state), exist_ok=True)
    done = set()
    if os.path.exists(args.state):
        with open(args.state, encoding="utf-8") as fh:
            done = {line.strip() for line in fh if line.strip()}

    conn = connect(timeout=900)
    cur = conn.cursor()
    cur.execute("set statement_timeout = 0")
    start = db_gib(cur)
    log.info("database %.2f GiB at start, limit %.2f", start, args.max_gib)
    if start > args.max_gib:
        raise SystemExit("already above --max-gib")

    # Newest loads first: the months people look at fill in first.
    cur.execute("""select source_key, drive_file_id, max(source_file), max(loaded_at)
                   from mp_loaded_files
                   where source_key like 'sales_%%' and rows_written > 0
                   group by 1, 2 order by 4 desc""")
    files = [r for r in cur.fetchall()
             if r[1] not in done and SOURCES.get(r[0]) is not None and SOURCES[r[0]].value]
    conn.commit()
    if args.limit:
        files = files[:args.limit]
    log.info("%d files to read (%d already done)", len(files), len(done))

    # Downloads and parsing run on a few threads (each with its own Drive client: the
    # API client is not thread-safe); the database writes stay on this one.
    local = threading.local()

    def fetch(item):
        key, fid, name, _ = item
        src = SOURCES[key]
        if not hasattr(local, "svc"):
            local.svc = drive.build_service()
        try:
            path = drive.download(local.svc, {"id": fid, "name": name, "size": 0})
        except Exception as exc:  # noqa: BLE001 - trashed or gone: nothing to fill
            log.warning("[%s] %s: download failed (%s), skipped", key, name, str(exc)[:120])
            return fid, [], True
        try:
            occ, out = {}, []
            for batch in read_file(path, src, {"id": fid, "name": name, "path": name}):
                rows, _ = build_rows(batch, src.fixed_types(), occ, raw=False)
                out += [(r["row_hash"], r["platform_gmv"]) for r in rows if r.get("platform_gmv") is not None]
            return fid, out, True
        except Exception as exc:  # noqa: BLE001
            log.warning("[%s] %s: read failed (%s), left for a re-run", key, name, str(exc)[:120])
            return fid, [], False
        finally:
            drive.discard(path)

    pending, finished, total_updated = [], [], 0
    def results(pool):
        # in chunks, so the threads never run far ahead of the writes (memory stays bounded)
        step = args.workers * 8
        for i in range(0, len(files), step):
            yield from pool.map(fetch, files[i:i + step])

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
      for n, (fid, values, ok) in enumerate(results(pool), 1):
        pending += values
        if ok:
            finished.append(fid)
        if n % 50 == 0:
            log.info("%d/%d files read", n, len(files))
        if len(pending) >= args.batch_rows:
            total_updated += flush(conn, pending, args.max_gib)
            with open(args.state, "a", encoding="utf-8") as fh:
                fh.writelines(f + "\n" for f in finished)
            pending, finished = [], []
    total_updated += flush(conn, pending, args.max_gib)
    with open(args.state, "a", encoding="utf-8") as fh:
        fh.writelines(f + "\n" for f in finished)
    log.info("done: %d rows updated", total_updated)
    return 0


if __name__ == "__main__":
    sys.exit(main())
