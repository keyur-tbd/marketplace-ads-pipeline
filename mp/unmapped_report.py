"""Weekly mail: sell-out product codes with no ERP item (2026-12-09).

A new platform listing reaches mp_sales the day it sells, but Birbal values it only once
warehouse.platform_sku_map names its ERP item. Until then the Secondary Sales board
counts its units under '(unmapped)' with no MRP billing, and the gap grows unnoticed
(the Christmas range sat unmapped for three weeks: Rs 9.9 L of Blinkit's November).

This lists every unmapped code sold in the last WINDOW_DAYS days, biggest first, with a
suggested ERP item, and attaches an Excel to map them with (2026-12-11): sheet "Map these",
one row per code, its "ERP item" column a dropdown of our open FG/TG items with the likely
suggestions already picked. The team checks it, picks the rest and uploads it on Birbal's
Secondary Sales board ("Upload product mapping", Birbal migration 509), which saves the
mapping and rebuilds the board from each code's first sale. The suggestion is a guess from
names: the candidates are the items invoiced in the last 120 days, scored against the item's
name and the names other platforms' already-mapped listings of it carry.

Since 2026-12-30 the same mail and Excel also list what is missing from Birbal's masters: COGS,
MRP, category, city and T1/T2 (mp/master_gaps.py), one sheet each after "Map these". It is
mailed when any of them, or the product mapping, has a gap.

    python -m mp.unmapped_report            # print it
    python -m mp.unmapped_report --xlsx x.xlsx   # print it and write the Excel
    python -m mp.unmapped_report --send     # mail it (UNMAPPED_MAIL_TO, comma separated)
    python -m mp.unmapped_report --send --weekly   # mail only on Mondays (IST); the 16:30 sync runs this daily
"""
from __future__ import annotations

import argparse
import io
import logging
import os
import re
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Set, Tuple

from . import dbadmin, master_gaps

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from etl_alerts import send_mail  # noqa: E402

logger = logging.getLogger(__name__)

WINDOW_DAYS = 60
IST = timezone(timedelta(hours=5, minutes=30))
BIRBAL_SALES_URL = "https://birbal-five.vercel.app/sales"
XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
SHEET = "Map these"   # Birbal's js/sku-map-upload.js finds the sheet and its columns by these names
COLUMNS = ["Platform", "Platform code", "Product name on the platform", "ERP item", "Birbal's suggestion",
           "How sure", "Units", "Platform GMV (Rs)", "First sold", "Last sold"]
WIDTHS = [13, 19, 46, 42, 34, 14, 9, 15, 11, 11]
BUTTON = "Upload product mapping"


def steps(url: str = BIRBAL_SALES_URL) -> List[str]:
    """What to do with the Excel, in order; the sheet and the mail both carry these."""
    return [
        "Go down the yellow \"ERP item\" column. Where Birbal has already picked an item, check it is the right one.",
        "Where the cell is blank, click it and pick the item from the dropdown. Leave it blank to skip that code.",
        "Save the file as it is (.xlsx). Do not rename the sheet or the column headings.",
        f"Open Birbal's Secondary Sales board: {url}",
        f"Click \"{BUTTON}\" in the row of buttons at the top of the board, and choose this file.",
        "Check the list Birbal shows, then click \"Map\". The board counts these products within about two hours.",
    ]


NO_BUTTON = (f"No \"{BUTTON}\" button on the board? Your login needs the \"SKU mapping\" access: "
             "ask a Birbal admin to tick it.")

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

#: Item -> MRP per unit on our invoices, set by gather(). It tells two packs of one product apart (Protein
#: Chips Rs 40 and 22g Rs 25) when the listing's name does not. Only platforms whose GMV is units x MRP.
MRP: Dict[str, float] = {}
MRP_PLATFORMS = {"Blinkit", "Instamart", "Zepto", "Big Basket"}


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
        select item_no, max(product_name), coalesce(sum(qty) filter (where sale_date >= current_date - 45), 0),
               sum(mrp_billing) filter (where kind = 'invoice' and qty > 0)
                 / nullif(sum(qty) filter (where kind = 'invoice' and qty > 0), 0)
          from warehouse.sales_daily
         where stream = 'primary' and sale_date >= current_date - 120 and item_no like any (array['FG/%%', 'TG/%%'])
         group by 1
        having sum(qty) > 0""")
    found = cur.fetchall()
    names = {item: (name or item, float(recent or 0)) for item, name, recent, _ in found}
    MRP.clear()
    MRP.update({item: float(mrp) for item, _, _, mrp in found if mrp})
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
    # the Excel's dropdown: every open finished / traded good in the ERP (Birbal accepts no other)
    cur.execute("""
        select "No", coalesce(nullif(btrim("Description"), ''), "No") from public.bc_item_card
         where "No" ~ '^(FG|TG)/' and not coalesce("Blocked", false)
         order by 1""")
    items = [(no, name) for no, name in cur.fetchall()]
    return unmapped, names, listing_words, items


def item_label(no: str, name: str) -> str:
    """What the dropdown shows and the cell holds; Birbal reads the code before the dot."""
    return f"{no} · {name}"[:250]


def name_lines(text: str, width: int) -> int:
    """Rows a wrapped cell needs, near enough for Excel's default font."""
    return max(1, -(-len(text or "") // max(1, width - 2)))


def workbook(rows: List[dict], items: List[Tuple[str, str]], today, sections: List[dict] = (),
             options: Dict[str, List[str]] = None) -> bytes:
    """The Excel to map with: 'Map these' (ERP item = dropdown) and a hidden 'Items' list.

    Birbal finds the sheet by its name and the columns by their headings, so the rows above the
    heading row and the order of the columns are free; the headings themselves are not."""
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter
    from openpyxl.worksheet.datavalidation import DataValidation

    ncol = len(COLUMNS)
    wb = Workbook()
    ws = wb.active
    ws.title = SHEET
    ws.sheet_view.showGridLines = False
    for i, w in enumerate(WIDTHS, 1):
        ws.column_dimensions[get_column_letter(i)].width = w

    def band(row: int, text: str, font: Font, fill: PatternFill = None, height: float = None):
        ws.merge_cells(start_row=row, start_column=1, end_row=row, end_column=ncol)
        c = ws.cell(row=row, column=1, value=text)
        c.font = font
        c.alignment = Alignment(wrap_text=True, vertical="center", indent=1)
        if fill:
            for i in range(1, ncol + 1):
                ws.cell(row=row, column=i).fill = fill
        if height:
            ws.row_dimensions[row].height = height
        return c

    navy = PatternFill("solid", fgColor="1F3A5F")
    pale = PatternFill("solid", fgColor="F3F6FA")
    units = sum(r["units"] or 0 for r in rows)
    band(1, f"Products sold on the platforms that Birbal cannot match to an ERP item  ·  {today:%d %b %Y}",
         Font(bold=True, size=14, color="FFFFFF"), navy, 30)
    band(2, f"{len(rows)} product code(s), {units:,.0f} units sold in the last {WINDOW_DAYS} days. Until each one is "
            "mapped, the Secondary Sales board shows it as '(unmapped)' with no MRP billing.",
         Font(size=11, color="333333"), pale, 34)
    band(3, "What to do", Font(bold=True, size=12, color="1F3A5F"), pale, 22)
    row = 4
    for n, text in enumerate(steps(), 1):
        c = band(row, f"{n}.  {text}", Font(size=11), pale, 20)
        if BIRBAL_SALES_URL in text:
            c.hyperlink = BIRBAL_SALES_URL
            c.font = Font(size=11, color="0B5CAD", underline="single")
        row += 1
    band(row, NO_BUTTON, Font(size=10, italic=True, color="666666"), pale, 20)
    head = row + 2

    thin = Side(style="thin", color="D0D5DD")
    box = Border(left=thin, right=thin, top=thin, bottom=thin)
    for i, name in enumerate(COLUMNS, 1):
        c = ws.cell(row=head, column=i, value=name)
        c.font = Font(bold=True, color="FFFFFF")
        c.fill = navy
        c.alignment = Alignment(wrap_text=True, vertical="center", horizontal="center" if i > 5 else "left")
        c.border = box
    ws.row_dimensions[head].height = 32
    pick_col = COLUMNS.index("ERP item") + 1
    ws.cell(row=head, column=pick_col, value="ERP item").fill = PatternFill("solid", fgColor="B7791F")
    pick_fill = PatternFill("solid", fgColor="FFF4CC")
    sure_fill = {"likely": "DDF3E4", "possible": "FDEBC8", "no good match": "ECEEF1"}
    for n, r in enumerate(rows, head + 1):
        values = [r["platform"], r["code"], r["name"], r["pick"], r["suggestion"], r["how_sure"],
                  r["units"], r["gmv"], r["first"], r["last"]]
        for i, v in enumerate(values, 1):
            c = ws.cell(row=n, column=i, value=v)
            c.border = box
            c.alignment = Alignment(wrap_text=True, vertical="top",
                                    horizontal="right" if i in (7, 8) else ("center" if i in (6, 9, 10) else "left"))
        ws.cell(row=n, column=7).number_format = "#,##0"
        ws.cell(row=n, column=8).number_format = "#,##0"
        ws.cell(row=n, column=9).number_format = "dd-mmm-yy"
        ws.cell(row=n, column=10).number_format = "dd-mmm-yy"
        ws.cell(row=n, column=pick_col).fill = pick_fill
        ws.cell(row=n, column=6).fill = PatternFill("solid", fgColor=sure_fill.get(r["how_sure"], "FFFFFF"))
        lines = max(name_lines(r["name"], WIDTHS[2]), name_lines(r["pick"], WIDTHS[3]),
                    name_lines(r["suggestion"], WIDTHS[4]))
        ws.row_dimensions[n].height = min(120, max(20, 15 * lines + 4))
    ws.freeze_panes = ws.cell(row=head + 1, column=3)   # heading row and the two code columns stay put
    if rows:
        ws.auto_filter.ref = f"A{head}:{get_column_letter(ncol)}{head + len(rows)}"
    ws.page_setup.orientation = "landscape"
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.print_title_rows = f"{head}:{head}"

    lst = wb.create_sheet("Items")
    lst["A1"] = "ERP item (open FG / TG items in the ERP)"
    for n, (no, name) in enumerate(items, 2):
        lst.cell(row=n, column=1, value=item_label(no, name))
    lst.column_dimensions["A"].width = 60
    lst.sheet_state = "hidden"

    if rows and items:
        dv = DataValidation(type="list", formula1=f"=Items!$A$2:$A${len(items) + 1}", allow_blank=True,
                            showErrorMessage=True, errorTitle="Not an ERP item",
                            error="Pick an item from the list, or leave the cell blank to skip this code.",
                            showInputMessage=True, promptTitle="ERP item",
                            prompt="Pick our item for this platform product. Blank = skip.")
        ws.add_data_validation(dv)
        letter = get_column_letter(pick_col)
        dv.add(f"{letter}{head + 1}:{letter}{head + len(rows)}")
    master_gaps.add_sheets(wb, sections, options or {})
    if not rows and len(wb.sheetnames) > 2:   # nothing to map: open on the first gap instead
        ws.sheet_state = "hidden"
        wb.active = 2
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def mail_html(rows: List[dict], today, units: float, gmv: float, sections: List[dict] = ()) -> str:
    """The mail as a table: the plain-text body stays as the fallback."""
    from html import escape as e
    td = "padding:7px 10px;border-bottom:1px solid #e3e6ea;vertical-align:top;font-size:13px;"
    th = "padding:7px 10px;text-align:left;background:#1F3A5F;color:#fff;font-size:12px;"
    tone = {"likely": "#1a7f3c", "possible": "#a15c00", "no good match": "#777"}
    foot = ['<p style="color:#777;font-size:12px;margin-top:14px;">Birbal, weekly, after the Monday 4:30 PM marketplace sync.</p>',
            "</div>"]
    out = ['<div style="font-family:Segoe UI,Arial,sans-serif;color:#1c1c1c;max-width:860px;font-size:14px;line-height:1.5;">',
           f'<h2 style="font-size:18px;margin:0 0 6px;">Birbal product mapping, {today:%d %b %Y}</h2>',
           f'<p style="margin:0 0 14px;">{summary(len(rows), sections)}. Sales of the last {WINDOW_DAYS} days.</p>']
    if not rows:
        return "\n".join(out + [master_gaps.html(sections)] + foot)
    out += ['<h3 style="font-size:16px;margin:0 0 4px;color:#1F3A5F;">Products to map</h3>',
           f'<p style="margin:0 0 14px;"><b>{len(rows)}</b> platform product code(s), <b>{units:,.0f}</b> units sold in the last '
           f'{WINDOW_DAYS} days' + (f', Rs {gmv / 1e5:,.2f} L at the platforms\' own GMV' if gmv else '')
           + ', have no ERP item. Until they are mapped the Secondary Sales board shows them as "(unmapped)" with no MRP billing.</p>',
           '<div style="background:#F3F6FA;border:1px solid #d9e0e8;border-radius:8px;padding:12px 16px;margin:0 0 16px;">',
           '<div style="font-weight:600;color:#1F3A5F;margin-bottom:4px;">What to do</div>',
           '<ol style="margin:0;padding-left:20px;">',
           '<li>Open the attached Excel.</li>']
    for text in steps(""):
        if text.rstrip().endswith(":"):
            out.append(f'<li>{e(text)}<a href="{BIRBAL_SALES_URL}">{BIRBAL_SALES_URL}</a></li>')
        else:
            out.append(f"<li>{e(text)}</li>")
    out += ["</ol>", f'<div style="color:#666;font-size:12px;margin-top:8px;">{e(NO_BUTTON)}</div>', "</div>",
            '<table style="border-collapse:collapse;width:100%;">', "<tr>"]
    for i, label in enumerate(["Platform", "Code", "Product on the platform", "Units", "GMV (Rs)", "Sold", "Birbal's suggestion"]):
        out.append(f'<th style="{th}{"text-align:right;" if i in (3, 4) else ""}">{label}</th>')
    out.append("</tr>")
    for r in rows:
        sold = f"{r['first']:%d %b} to {r['last']:%d %b}"
        sug = (f'{e(r["suggestion"])}<br><span style="color:{tone.get(r["how_sure"], "#777")};font-size:12px;">'
               f'{e(r["how_sure"])}{", picked in the Excel" if r["pick"] else ", pick it yourself"}</span>'
               if r["suggestion"] else '<span style="color:#777;">no suggestion, pick it yourself</span>')
        out.append("<tr>"
                   f'<td style="{td}white-space:nowrap;">{e(r["platform"])}</td>'
                   f'<td style="{td}font-family:Consolas,monospace;font-size:12px;">{e(r["code"])}</td>'
                   f'<td style="{td}">{e(r["name"] or "(no name)")}</td>'
                   f'<td style="{td}text-align:right;white-space:nowrap;">{r["units"]:,.0f}</td>'
                   f'<td style="{td}text-align:right;white-space:nowrap;">{(format(r["gmv"], ",.0f") if r["gmv"] else "")}</td>'
                   f'<td style="{td}white-space:nowrap;">{sold}</td>'
                   f'<td style="{td}">{sug}</td>'
                   "</tr>")
    out += ["</table>", master_gaps.html(sections)] + foot
    return "\n".join(out)


def summary(unmapped: int, sections: List[dict]) -> str:
    """'1 product to map, 3 COGS missing, ...': every check by name, so a clean one reads as checked."""
    parts = [f"{unmapped} product{'' if unmapped == 1 else 's'} to map"]
    for s in sections:
        parts.append(f"{s['title']}: " + ("not checked" if s["error"] else str(len(s["rows"]))))
    return ", ".join(parts)


def suggest(sku_name: str, names: Dict[str, Tuple[str, float]], listing_words: Dict[str, Set[str]],
            price: float = None) -> Tuple[str, float]:
    """price: the listing's MRP per unit, where the platform reports it; an item with another MRP scores half."""
    words = tokens(sku_name)
    best, best_key = "", (0.0, 0.0)
    for item, (name, recent) in names.items():
        s = max(score(words, tokens(name)), score(words, listing_words.get(item, set())))
        if price and MRP.get(item) and abs(MRP[item] / price - 1) > 0.15:
            s *= 0.5
        if (round(s, 3), recent) > best_key:
            best, best_key = item, (round(s, 3), recent)
    return best, best_key[0]


def build() -> Tuple[str, str, int, bytes, str]:
    today = datetime.now(IST).date()
    conn = dbadmin.connect(timeout=300)
    try:
        cur = conn.cursor()
        cur.execute("set statement_timeout = '240s'")
        unmapped, names, listing_words, items = gather(cur)
        suggest_pool(names, listing_words)
        conn.commit()
        sections = master_gaps.gather(conn, WINDOW_DAYS)
        options = master_gaps.lists(conn)
    finally:
        conn.close()

    lines = [f"Sell-out products with no ERP item, sold in the last {WINDOW_DAYS} days ({today:%d %b %Y}); units are those days' sales", ""]
    gaps = master_gaps.total(sections)
    subject = f"Birbal product mapping {today:%d %b}: {len(unmapped)} to map, {gaps} other gap{'' if gaps == 1 else 's'}"
    failed = sum(1 for s in sections if s["error"])
    if failed:
        subject += f", {failed} check{'' if failed == 1 else 's'} failed"
    foot = ["", "-- Birbal (weekly, after the Monday 4:30 PM marketplace sync)"]
    if not unmapped:
        body = "\n".join(lines + ["Every product sold is mapped."] + master_gaps.text(sections) + foot)
        xlsx = workbook([], items, today, sections, options) if gaps else b""
        return subject, body, gaps + failed, xlsx, mail_html([], today, 0, 0, sections)

    units = sum(float(r[3] or 0) for r in unmapped)
    gmv = sum(float(r[4] or 0) for r in unmapped)
    open_items = {no: name for no, name in items}
    lines += [
        f"{len(unmapped)} platform product code(s), {units:,.0f} units"
        + (f", Rs {gmv / 1e5:,.2f} L at the platforms' own GMV" if gmv else "")
        + ", count on the Secondary Sales board as '(unmapped)' with no MRP billing.",
        "",
        "What to do:",
        "  1. Open the attached Excel.",
        *[f"  {n}. {t}" for n, t in enumerate(steps(), 2)],
        "  " + NO_BUTTON,
        "",
    ]
    sheet_rows = []
    for platform, code, sku_name, qty, pgmv, first, last in unmapped:
        price = float(pgmv) / float(qty) if pgmv and platform in MRP_PLATFORMS else None
        item, conf = suggest(sku_name or "", names, listing_words, price)
        tag = "likely" if conf >= 0.5 else ("possible" if conf >= 0.25 else "no good match")
        suggested = item if item and conf >= 0.25 else ""
        label = item_label(suggested, open_items[suggested]) if suggested in open_items else ""
        lines.append(f"- {platform} {code}: {sku_name or '(no name)'}")
        lines.append(f"    {float(qty):,.0f} units"
                     + (f", platform GMV Rs {float(pgmv):,.0f}" if pgmv else "")
                     + f", sold {first:%d %b} to {last:%d %b}"
                     + (f"; suggested {item} {names[item][0]} ({tag})" if suggested else "; no suggestion"))
        sheet_rows.append({
            "platform": platform, "code": code, "name": sku_name or "", "units": float(qty or 0),
            "gmv": float(pgmv) if pgmv is not None else None, "first": first, "last": last,
            "suggestion": (f"{item} {names[item][0]}" if suggested else ""), "how_sure": tag,
            "pick": label if tag == "likely" else "",
        })
    xlsx = workbook(sheet_rows, items, today, sections, options)
    body = "\n".join(lines + master_gaps.text(sections) + foot)
    return subject, body, len(unmapped) + gaps + failed, xlsx, mail_html(sheet_rows, today, units, gmv, sections)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--send", action="store_true")
    ap.add_argument("--weekly", action="store_true", help="send only on Mondays (IST)")
    ap.add_argument("--also", default="", help="with --weekly: extra dates to send on, YYYY-MM-DD, comma separated")
    ap.add_argument("--xlsx", help="also write the Excel here (to look at it)")
    ap.add_argument("--html", help="also write the mail's HTML body here (to look at it)")
    args = ap.parse_args()
    subject, body, n, xlsx, html = build()
    print(subject)
    print(body)
    if args.xlsx and xlsx:
        with open(args.xlsx, "wb") as fh:
            fh.write(xlsx)
        print("Excel written to " + args.xlsx)
    if args.html and html:
        with open(args.html, "w", encoding="utf-8") as fh:
            fh.write(html)
        print("Mail HTML written to " + args.html)
    if not args.send:
        return 0
    now = datetime.now(IST)
    extra = [d.strip() for d in args.also.split(",")]
    if args.weekly and now.weekday() != 0 and now.date().isoformat() not in extra:
        print("not Monday: not mailed")
        return 0
    if not n:
        print("nothing missing: not mailed")
        return 0
    to = [x.strip() for x in os.environ.get("UNMAPPED_MAIL_TO", "").split(",") if x.strip()]
    ok = send_mail(subject, body, to, [(f"Birbal product mapping {datetime.now(IST):%d %b %Y}.xlsx", xlsx, XLSX_MIME)] if xlsx else None, html=html)
    print("mailed to " + ", ".join(to) if ok else "NOT mailed (no recipients or no Gmail credentials)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
