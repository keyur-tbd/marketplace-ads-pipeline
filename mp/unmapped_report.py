"""Weekly mail: sell-out product codes with no ERP item (2026-12-09).

A new platform listing reaches mp_sales the day it sells, but Birbal values it only once
warehouse.platform_sku_map names its ERP item. Until then the Secondary Sales board
counts its units under '(unmapped)' with no MRP billing, and the gap grows unnoticed
(the Christmas range sat unmapped for three weeks: Rs 9.9 L of Blinkit's November).

This lists every unmapped code sold in the last WINDOW_DAYS days, biggest first, with a
suggested ERP item and the SQL to map it. The suggestion is a guess from names: the
candidates are the items invoiced in the last 120 days, scored against the item's name
and the names other platforms' already-mapped listings of it carry. Check it before
running the insert.

    python -m mp.unmapped_report            # print it
    python -m mp.unmapped_report --send     # mail it (UNMAPPED_MAIL_TO, comma separated)
    python -m mp.unmapped_report --send --weekly   # mail only on Mondays (IST); the 15:00 sync runs this daily
"""
from __future__ import annotations

import argparse
import logging
import os
import re
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Set, Tuple

from . import dbadmin

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from etl_alerts import send_mail  # noqa: E402

logger = logging.getLogger(__name__)

WINDOW_DAYS = 60
IST = timezone(timedelta(hours=5, minutes=30))

#: Words every listing carries, or that say nothing about which product it is.
STOP = {
    "the", "baker", "bakers", "s", "dozen", "tbd", "g", "gm", "gms", "gram", "grams", "kg", "ml", "pcs", "pc",
    "piece", "pieces", "pack", "of", "with", "and", "for", "a", "in", "no", "x", "0", "new", "special", "gift",
    "healthy", "fresh", "freshly", "baked", "handmade", "veg", "palm", "oil", "preservatives",
    "preservative", "trans", "fat", "transfat", "zero", "maida", "whole", "wheat", "atta", "rich", "source",
}
# "eggless" is NOT a stop word: it is what tells Plum Cake (Eggless) 170 g from Plum Cake 400 g.

#: Word weights (rarer = stronger), set by suggest_pool(); 1.0 for a word it has not seen.
IDF: Dict[str, float] = {}


def tokens(text: str) -> Set[str]:
    words = re.findall(r"[a-z]+|\d+", (text or "").lower())
    out = set()
    for w in words:
        if w in STOP or (w.isdigit() and len(w) > 4):
            continue
        if len(w) > 3 and w.endswith("s") and not w.isdigit():
            w = w[:-1]   # cookies = cookie
        out.add(w)
    return out


def score(listing: Set[str], candidate: Set[str]) -> float:
    """Weighted Jaccard: a shared rare word (scoopie, gingerbread) counts more than a common one (cookie)."""
    if not listing or not candidate:
        return 0.0
    def weight(ws): return sum(IDF.get(w, 1.0) for w in ws)
    shared = listing & candidate
    base = weight(shared) / weight(listing | candidate)
    # a matching pack size (400, 170, 80 ...) is strong evidence between two cakes of one name
    if any(w.isdigit() for w in shared):
        base += 0.25
    return base


def suggest_pool(names: Dict[str, Tuple[str, float]], listing_words: Dict[str, Set[str]]) -> None:
    """Word weights over the candidate items: log(items / items using the word)."""
    import math
    docs = [tokens(n) | listing_words.get(i, set()) for i, (n, _) in names.items()]
    count: Dict[str, int] = defaultdict(int)
    for d in docs:
        for w in d:
            count[w] += 1
    IDF.clear()
    IDF.update({w: 1.0 + math.log(len(docs) / c) for w, c in count.items()})


def gather(cur) -> Tuple[List[tuple], Dict[str, Tuple[str, float]], Dict[str, Set[str]]]:
    since = (datetime.now(IST).date() - timedelta(days=WINDOW_DAYS)).isoformat()
    # first sale over ALL history, not the window: the refresh after mapping must start there
    cur.execute("""
        select w.platform, w.sku_code, w.sku_name, w.qty, w.pgmv,
               (select min(x.sale_date) from public.mp_sales x
                 where x.platform = w.platform and x.sku_code = w.sku_code) as first_sold,
               w.last_sold
          from (select m.platform, m.sku_code, max(m.sku_name) as sku_name, sum(m.qty) as qty,
                       sum(m.platform_gmv) as pgmv, max(m.sale_date) as last_sold
                  from public.mp_sales m
                  left join warehouse.platform_sku_map map
                    on map.platform = m.platform and map.platform_sku_code = m.sku_code
                 where m.sale_date >= %s and map.erp_item_no is null and m.sku_code is not null
                 group by 1, 2
                having sum(m.qty) > 0) w
         order by w.qty desc""", (since,))
    unmapped = cur.fetchall()
    # candidate items: what we invoiced lately, by its board name, with the last 45 days' units -- the
    # tie-break between an active code and a dormant one of the same name (TG/0037 vs FG/0060, plum cake)
    cur.execute("""
        select item_no, max(product_name), coalesce(sum(qty) filter (where sale_date >= current_date - 45), 0)
          from warehouse.sales_daily
         where stream = 'primary' and sale_date >= current_date - 120 and item_no like any (array['FG/%%', 'TG/%%'])
         group by 1
        having sum(qty) > 0""")
    names = {item: (name or item, float(recent or 0)) for item, name, recent in cur.fetchall()}
    # the names other platforms' mapped listings of each item carry
    cur.execute("""
        select map.erp_item_no, m.sku_name
          from (select distinct platform, sku_code, sku_name from public.mp_sales
                 where sale_date >= current_date - 120 and sku_name is not null) m
          join warehouse.platform_sku_map map
            on map.platform = m.platform and map.platform_sku_code = m.sku_code""")
    listing_words: Dict[str, Set[str]] = defaultdict(set)
    for item, sku_name in cur.fetchall():
        listing_words[item] |= tokens(sku_name)
    return unmapped, names, listing_words


def suggest(sku_name: str, names: Dict[str, Tuple[str, float]], listing_words: Dict[str, Set[str]]) -> Tuple[str, float]:
    words = tokens(sku_name)
    best, best_key = "", (0.0, 0.0)
    for item, (name, recent) in names.items():
        s = max(score(words, tokens(name)), score(words, listing_words.get(item, set())))
        if (round(s, 3), recent) > best_key:
            best, best_key = item, (round(s, 3), recent)
    return best, best_key[0]


def build() -> Tuple[str, str, int]:
    today = datetime.now(IST).date()
    conn = dbadmin.connect(timeout=300)
    try:
        cur = conn.cursor()
        cur.execute("set statement_timeout = '240s'")
        unmapped, names, listing_words = gather(cur)
        suggest_pool(names, listing_words)
    finally:
        conn.close()

    lines = [f"Sell-out products with no ERP item, sold in the last {WINDOW_DAYS} days ({today:%d %b %Y}); units are those days' sales", ""]
    if not unmapped:
        return f"Birbal unmapped products {today:%d %b}: none", "\n".join(lines + ["Every product sold is mapped."]), 0

    units = sum(float(r[3] or 0) for r in unmapped)
    gmv = sum(float(r[4] or 0) for r in unmapped)
    lines += [
        f"{len(unmapped)} platform product code(s), {units:,.0f} units"
        + (f", Rs {gmv / 1e5:,.2f} L at the platforms' own GMV" if gmv else "")
        + ", count on the Secondary Sales board as '(unmapped)' with no MRP billing.",
        "Each suggestion is a guess from the names (items invoiced in the last 120 days). Check it, then run the SQL below.",
        "",
    ]
    inserts, earliest = [], None
    for platform, code, sku_name, qty, pgmv, first, last in unmapped:
        item, conf = suggest(sku_name or "", names, listing_words)
        tag = "likely" if conf >= 0.5 else ("possible" if conf >= 0.25 else "no good match")
        lines.append(f"- {platform} {code}: {sku_name or '(no name)'}")
        lines.append(f"    {float(qty):,.0f} units"
                     + (f", platform GMV Rs {float(pgmv):,.0f}" if pgmv else "")
                     + f", sold {first:%d %b} to {last:%d %b}"
                     + (f"; suggested {item} {names[item][0]} ({tag})" if item and conf >= 0.25 else "; no suggestion"))
        if item and conf >= 0.25:
            inserts.append(f"  ('{platform}', '{code}', '{item}', 'manual: ratified {today:%Y-%m-%d}'),  -- {(sku_name or '')[:60]}")
            earliest = first if earliest is None or first < earliest else earliest
    if inserts:
        inserts[-1] = inserts[-1].replace("),  --", ")   --", 1)
        lines += [
            "",
            "SQL for the suggestions (delete any line that is wrong; as a Birbal migration, or run as the admin login):",
            "",
            "insert into warehouse.platform_sku_map (platform, platform_sku_code, erp_item_no, source) values",
            *inserts,
            "on conflict (platform, platform_sku_code) do nothing;",
            f"select app.refresh_sales_facts(date '{earliest:%Y-%m-%d}');   -- the board changes only after this",
        ]
    subject = f"Birbal unmapped products {today:%d %b}: {len(unmapped)} code(s), {units:,.0f} units"
    return subject, "\n".join(lines + ["", "-- Birbal (weekly, after the Monday 3 PM marketplace sync)"]), len(unmapped)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--send", action="store_true")
    ap.add_argument("--weekly", action="store_true", help="send only on Mondays (IST)")
    args = ap.parse_args()
    subject, body, n = build()
    print(subject)
    print(body)
    if not args.send:
        return 0
    if args.weekly and datetime.now(IST).weekday() != 0:
        print("not Monday: not mailed")
        return 0
    if not n:
        print("nothing unmapped: not mailed")
        return 0
    to = [x.strip() for x in os.environ.get("UNMAPPED_MAIL_TO", "").split(",") if x.strip()]
    ok = send_mail(subject, body, to)
    print("mailed to " + ", ".join(to) if ok else "NOT mailed (no recipients or no Gmail credentials)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
