"""The ecom team's product category -> public.ref_tbd_sku_category, for Birbal (migration 635).

    python -m mp.tbd_category --check     # read and report, write nothing
    python -m mp.tbd_category --run       # load the workbook if it changed in Drive, then re-place every item

Harshil keeps "SKU Master (All Platform).xlsx" in the sales root's "All Master" folder (which the sales sync skips on
purpose). Its "Category" column splits Breads into BREAD, DAILY BREADS and INDIAN BREADS; Birbal shows it as "TBD
category" beside the ERP category and never instead of it (owner, 2026-12-31, ticket T-0031).

Read: tab "UNIQUE SKU master" (every platform SKU once), plus the SKUs only the newest month of tab "SKU Master"
carries (new listings land there first). Nothing else is read: the workbook's COGS is NOT Birbal's COGS.
A workbook with a missing tab or column, or with far fewer SKUs than we hold, writes nothing and fails the step.
"""
from __future__ import annotations

import argparse
import datetime as dt
import io
import logging
import os
import sys
from typing import Dict, List, Tuple

import openpyxl
from googleapiclient.http import MediaIoBaseDownload

from . import dbadmin
from .drive import PROJECT, _list_children, build_service
from .sink import load_dotenv
from .sources import SALES_ROOT_FOLDER_ID

logger = logging.getLogger("mp.tbd_category")

FOLDER = "All Master"
WORKBOOK = "SKU Master (All Platform).xlsx"
MIN_KEEP = 0.7   # a load holding under 70% of the SKUs we have is a broken file, not a clean-up


class Unreadable(Exception):
    """The workbook is not the shape this loader knows."""


def _clean(v):
    s = " ".join(str(v).split()) if v is not None else ""
    return s or None


def _code(v):
    # a numeric SKU may come back as 637034.0
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    s = _clean(v)
    return s.upper() if s else None


def _tab(wb, name: str, needed: List[str]):
    if name not in wb.sheetnames:
        raise Unreadable(f'tab "{name}" is missing')
    rows = wb[name].iter_rows(values_only=True)
    head = [(_clean(c) or "").upper() for c in next(rows, [])]
    missing = [c for c in needed if c not in head]
    if missing:
        raise Unreadable(f'tab "{name}" has no column {", ".join(missing)}')
    at = [head.index(c) for c in needed]
    return ([r[i] if i < len(r) else None for i in at] for r in rows)


def parse(data: bytes) -> Dict[Tuple[str, str], tuple]:
    """(platform, sku) -> (product, parent product, category, parent category)"""
    wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    out: Dict[Tuple[str, str], tuple] = {}

    def add(platform, sku, name, parent, cat, parent_cat):
        key = (_code(platform), _code(sku))
        if all(key) and _code(cat) and key not in out:
            out[key] = (_clean(name), _clean(parent), _code(cat), _code(parent_cat))

    cols = ["PRODUCT NAME", "PARENT SKU NAME", "CATEGORY", "PARENT CATEGORY"]
    for platform, sku, *rest in _tab(wb, "UNIQUE SKU master", ["PLATFORM", "SKU"] + cols):
        add(platform, sku, *rest)
    monthly = [r for r in _tab(wb, "SKU Master", ["MONTH", "ECOMM", "SKU"] + cols) if isinstance(r[0], dt.datetime)]
    if monthly:
        newest = max(r[0] for r in monthly)
        for month, platform, sku, *rest in monthly:
            if month == newest:
                add(platform, sku, *rest)
    if not out:
        raise Unreadable("no SKU with a category")
    return out


def find(svc) -> dict:
    for folder in _list_children(svc, SALES_ROOT_FOLDER_ID):
        if folder["name"].strip().lower() == FOLDER.lower():
            for f in _list_children(svc, folder["id"]):
                if f["name"].strip().lower() == WORKBOOK.lower():
                    return f
    raise Unreadable(f"{FOLDER}/{WORKBOOK} is not in Drive")


def download(svc, file_id: str) -> bytes:
    buf = io.BytesIO()
    req = MediaIoBaseDownload(buf, svc.files().get_media(fileId=file_id, supportsAllDrives=True))
    done = False
    while not done:
        _, done = req.next_chunk()
    return buf.getvalue()


def run(write: bool) -> None:
    svc = build_service()
    meta = find(svc)
    modified = svc.files().get(fileId=meta["id"], fields="modifiedTime", supportsAllDrives=True).execute()["modifiedTime"]
    conn = dbadmin.connect()
    try:
        cur = conn.cursor()
        cur.execute("select count(*), max(file_modified) >= cast(%s as timestamptz) from public.ref_tbd_sku_category", (modified,))
        held, current = cur.fetchone()
        if current and write:
            logger.info("Workbook unchanged since %s (%s SKUs held)", modified, held)
        else:
            rows = parse(download(svc, meta["id"]))
            cats: Dict[str, int] = {}
            for v in rows.values():
                cats[v[2]] = cats.get(v[2], 0) + 1
            logger.info("%s SKUs read: %s", len(rows), ", ".join(f"{k} {n}" for k, n in sorted(cats.items(), key=lambda x: -x[1])))
            if held and len(rows) < MIN_KEEP * held:
                raise Unreadable(f"only {len(rows)} SKUs against {held} held: nothing written")
            if not write:
                return
            keys = list(rows)
            cols = [[k[0] for k in keys], [k[1] for k in keys]] + [[rows[k][i] for k in keys] for i in range(4)]
            cur.execute("delete from public.ref_tbd_sku_category")
            cur.execute(
                "insert into public.ref_tbd_sku_category (platform, platform_sku_code, product_name, parent_product, category,"
                " parent_category, file_modified) select u.*, cast(%s as timestamptz) from unnest(cast(%s as text[]), cast(%s as text[]),"
                " cast(%s as text[]), cast(%s as text[]), cast(%s as text[]), cast(%s as text[])) u", (modified, *cols))
        if write:
            # every run, changed or not: a newly mapped platform SKU can place an item that had no category
            cur.execute("select app.refresh_item_tbd_category()")
            logger.info("Items: %s", cur.fetchone()[0])
            conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--run", action="store_true")
    args = ap.parse_args()
    if args.check == args.run:
        ap.error("pick --check or --run")
    load_dotenv(os.path.join(PROJECT, ".env"))
    try:
        run(write=args.run)
    except Unreadable as e:
        logger.error("TBD category not loaded: %s", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
