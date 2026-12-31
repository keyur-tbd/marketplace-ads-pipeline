"""Products missing from the ecom team's SKU Master, mailed on request (Birbal 635).

    python -m mp.tbd_missing_mail                         # show it, send nothing
    python -m mp.tbd_missing_mail --send [--test-to a@b]  # mail it to TBD_MISSING_MAIL_TO

Birbal shows these as "Not in TBD master". Adding them to the workbook is all it takes: the next marketplace sync places them.
"""
from __future__ import annotations

import argparse
import io
import logging
import os
import sys

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill

from . import dbadmin
from .zepto_po_mail import XLSX, day, num, rows

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from etl_alerts import send_mail  # noqa: E402

SQL = """
with m as (select t.item_no, max(m.product_name) as product, max(m.category) as erp_category from warehouse.item_tbd_category t
             join warehouse.master_item m using (code) where t.basis = 'none' group by 1),
p as (select t.item_no, sum(f.po_qty) as units, max(f.po_date) as last_po from warehouse.fill_rate_lines f
        join warehouse.item_tbd_category t on t.code = f.erp_item_no where t.basis = 'none' and f.po_date >= current_date - 90 group by 1)
select m.item_no, m.product, m.erp_category, p.units, p.last_po from m left join p using (item_no) order by p.units desc nulls last, m.item_no"""


ON_GITHUB = os.environ.get("GITHUB_ACTIONS") == "true"   # this repo and its run logs are PUBLIC: never print a mail's contents there


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--send", action="store_true")
    ap.add_argument("--test-to", default="")
    ap.add_argument("--save", default="")
    args = ap.parse_args()
    if ON_GITHUB and args.send and not os.environ.get("GMAIL_REFRESH_TOKEN"):
        print("No Gmail login in the environment; nothing was mailed.")   # send_mail would log the whole mail instead
        return 1
    conn = dbadmin.connect()
    try:
        data = rows(conn.cursor(), SQL)
    finally:
        conn.close()
    if not data:
        print("Every product is in the SKU Master; nothing to mail.")
        return 0
    live = [r for r in data if r["units"]]
    wb = Workbook()
    ws = wb.active
    ws.title = "Missing from SKU Master"
    ws.append(["Item no.", "Product", "ERP category", "Units ordered, last 90 days", "Last PO", "TBD category (please fill)"])
    for c in ws[1]:
        c.font, c.fill, c.alignment = Font(bold=True, color="FFFFFF"), PatternFill("solid", fgColor="1F4E8C"), Alignment(wrap_text=True, vertical="center")
    for r in data:
        ws.append([r["item_no"], r["product"], r["erp_category"], float(r["units"]) if r["units"] else None, r["last_po"], None])
    for row in ws.iter_rows(min_row=2):
        row[3].number_format, row[4].number_format = "#,##0", "dd mmm yyyy"
    for col, w in zip("ABCDEF", (11, 40, 16, 18, 14, 26)):
        ws.column_dimensions[col].width = w
    ws.freeze_panes = "A2"
    buf = io.BytesIO()
    wb.save(buf)
    if args.save:
        with open(os.path.join(args.save, "missing.xlsx"), "wb") as fh:
            fh.write(buf.getvalue())

    subject = f"{len(data)} products are missing from the SKU Master (All Platform)"
    body = "\n".join([
        "Hi Harshil,", "",
        "Birbal now shows the TBD category from your SKU Master (All Platform) file, beside the ERP category.",
        f"{len(data)} products are not in the file, so Birbal shows them as \"Not in TBD master\". The full list is attached.", "",
        f"Please add these {len(live)} first. They were ordered in the last 90 days:" if live else "None of them was ordered in the last 90 days.",
        *[f"- {r['item_no']} {r['product']}: {num(r['units'])} units, last PO {day(r['last_po'])}" for r in live], "",
        "The others have had no PO in the last 90 days. Many are old combos, hampers and samples, so add only the ones we still sell.", "",
        "What to do: add each product to the \"UNIQUE SKU master\" tab with its Platform, SKU code, Product Name and Category. Use the same product name as in the attached list. "
        "Birbal picks it up at the next marketplace sync.", "", "Thank you,", "Birbal"])
    print("The mail is ready." if ON_GITHUB else subject + "\n\n" + body)
    if not args.send:
        return 0
    to = [a.strip() for a in (args.test_to.strip() or os.environ.get("TBD_MISSING_MAIL_TO", "")).split(",") if a.strip()]
    if to and send_mail(subject, body, to, [("Products missing from SKU Master.xlsx", buf.getvalue(), XLSX)]):
        print("Mailed.")
        return 0
    print("Not mailed: no recipient, or Gmail refused.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
