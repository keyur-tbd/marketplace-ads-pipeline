"""Zepto POs, mailed every day at 3 pm IST (Birbal ticket T-0032, migration 636).

    python -m mp.zepto_po_mail                        # show the mail, send nothing (--save DIR keeps the Excel)
    python -m mp.zepto_po_mail --send                 # mail it once a day (ZEPTO_PO_MAIL_TO)
    python -m mp.zepto_po_mail --send --test-to a@b.c # one address instead; not recorded as sent

What it says comes from the two views Birbal's own Zepto POs board reads (warehouse.zepto_po_pairs, warehouse.zepto_po_lines),
so the mail and the board cannot disagree. The period ends yesterday: Zepto raises POs until about 2 pm, so today is not whole.
Sent once: the day is claimed in public.birbal_zepto_po_mail before sending and released if Gmail refuses.
"""
from __future__ import annotations

import argparse
import datetime as dt
import html
import io
import logging
import os
import sys

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from . import dbadmin

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from etl_alerts import send_mail  # noqa: E402

DAYS = 7
TREND = 14
STALE_HOURS = 30
BOARD = "https://birbal-five.vercel.app/scm-fill?view=zpo"
XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
TODAY = "(now() at time zone 'Asia/Kolkata')::date"


def day(d) -> str:
    return f"{d.day} {d:%b %Y}" if d else ""


def num(v) -> str:
    """Indian digit groups: 1,78,006"""
    s = str(abs(int(round(float(v or 0)))))
    head, tail = s[:-3], s[-3:]
    while len(head) > 2:
        tail, head = head[-2:] + "," + tail, head[:-2]
    return ("-" if float(v or 0) < 0 else "") + (head + "," if head else "") + tail


def pct(now, before) -> str:
    return "" if not before else f"{100 * (float(now) - float(before)) / float(before):+.0f}%"


def rows(cur, sql: str, args=()):
    cur.execute(sql, args)
    names = [c[0] for c in cur.description]
    return [dict(zip(names, r)) for r in cur.fetchall()]


def read() -> dict:
    conn = dbadmin.connect()
    try:
        cur = conn.cursor()
        d = {"pairs": rows(cur, "select * from warehouse.zepto_po_pairs where period_days = %s", (DAYS,))}
        d["trend"] = rows(cur, "select zepto_warehouse, po_date, sum(qty) as qty from warehouse.zepto_po_lines where delivery <> 'Cancelled'"
                               f" and po_date between {TODAY} - {TREND} and {TODAY} - 1 group by 1, 2")
        d["open"] = rows(cur, "select po_no, po_date, expiry_date, status, zepto_warehouse, count(*) as lines, sum(qty) as qty, sum(amount) as amount"
                              " from warehouse.zepto_po_lines where delivery = 'Open' group by 1, 2, 3, 4, 5 order by 3, 1")
        d["raw"] = rows(cur, "select po_no, po_date, po_raised_at, expiry_date, status, delivery, zepto_warehouse, storage, vendor_name, sku, item_no,"
                             " product_name, category, tbd_category, qty, asn_qty, grn_qty, landing_cost, amount from warehouse.zepto_po_lines"
                             f" where po_date >= {TODAY} - 30 order by po_date desc, po_no, product_name")
        d["read_at"] = rows(cur, f"select max(read_at) as t from warehouse.zepto_po_lines where from_portal and po_date > {TODAY} - 60")[0]["t"]
        return d
    finally:
        conn.close()


def workbook(d: dict) -> bytes:
    wb = Workbook()
    wb.remove(wb.active)

    def sheet(name, note, head, body, widths=()):
        ws = wb.create_sheet(name)
        ws.append([note])
        ws["A1"].font = Font(italic=True, color="555555")
        ws.append(head)
        for c in ws[2]:
            c.font, c.fill = Font(bold=True, color="FFFFFF"), PatternFill("solid", fgColor="1F4E8C")
            c.alignment = Alignment(wrap_text=True, vertical="center")
        for r in body:
            # text that starts like a formula stays text
            ws.append([float(v) if type(v).__name__ == "Decimal" else ("'" + v if isinstance(v, str) and v[:1] in "=+@" else v) for v in r])
        for i in range(len(head)):
            ws.column_dimensions[get_column_letter(i + 1)].width = widths[i] if i < len(widths) else 13
        for row in ws.iter_rows(min_row=3):
            for c in row:
                if isinstance(c.value, (dt.date, dt.datetime)):
                    c.number_format = "dd mmm yyyy hh:mm" if isinstance(c.value, dt.datetime) else "dd mmm yyyy"
                elif isinstance(c.value, (int, float)):
                    c.number_format = "#,##0.##" if isinstance(c.value, float) and c.value % 1 else "#,##0"
        ws.freeze_panes = "B3"
        ws.auto_filter.ref = f"A2:{get_column_letter(len(head))}{ws.max_row}"

    p = d["pairs"]
    period = f"{day(p[0]['from_day'])} to {day(p[0]['to_day'])}"
    none, drops = no_po(p), dropped(p)
    sheet("No PO", f"SKUs Zepto ordered before for the warehouse, with no PO from {period}. Overdue = past 1.5 times the usual gap.",
          ["Product", "Item no.", "TBD category", "Zepto warehouse", "Overdue", "Units in the 7 days before", "Last PO", "Days since", "Usual gap (days)"],
          [[r["product_name"], r["item_no"], r["tbd_category"], r["zepto_warehouse"], "Yes" if r["overdue"] else "", r["prev_qty"], r["last_po"], r["days_since"], r["usual_gap"]] for r in none],
          (36, 11, 18, 36))
    sheet("PO drops", f"30% or more below the {DAYS} days before. Period {period}.",
          ["Product", "Item no.", "TBD category", "Zepto warehouse", "Units now", "Units before", "Units less", "Last PO"],
          [[r["product_name"], r["item_no"], r["tbd_category"], r["zepto_warehouse"], r["qty"], r["prev_qty"], r["prev_qty"] - r["qty"], r["last_po"]] for r in drops],
          (36, 11, 18, 36))
    whs = warehouses(p)
    skus = sorted({(r["product_name"], r["sku"]) for r in p})
    cell = {(r["sku"], r["zepto_warehouse"]): r for r in p}
    sheet("SKU x warehouse", f"Units ordered, {period}. 0 = ordered before, nothing now; empty = not ordered there recently.",
          ["Product", "Total"] + [w for w, *_ in whs],
          [[n, sum(float(r["qty"]) for r in p if r["sku"] == s)] + [cell[(s, w)]["qty"] if (s, w) in cell else None for w, *_ in whs] for n, s in skus], (36,))
    days = sorted({r["po_date"] for r in d["trend"]})
    at = {(r["zepto_warehouse"], r["po_date"]): r["qty"] for r in d["trend"]}
    sheet("Warehouse by day", "Units ordered each day; empty = no PO that day.",
          ["Zepto warehouse", f"Last {DAYS} days", "Before", "Change %"] + [day(x) for x in days],
          [[w, now, before, round(100 * (now - before) / before) if before else None] + [at.get((w, x)) for x in days] for w, now, before in whs], (38,))
    sheet("Open POs", "Not delivered and not expired, the nearest expiry first.",
          ["PO No.", "PO date", "Expiry", "Zepto status", "Zepto warehouse", "Lines", "Units", "Value"],
          [[r[k] for k in ("po_no", "po_date", "expiry_date", "status", "zepto_warehouse", "lines", "qty", "amount")] for r in d["open"]], (13, 13, 13, 27, 36))
    head = {"po_no": "PO No.", "po_date": "PO date", "po_raised_at": "PO raised at", "expiry_date": "PO expiry", "status": "Zepto status", "delivery": "Delivery",
            "zepto_warehouse": "Zepto warehouse", "storage": "Fresh / Dry", "vendor_name": "Vendor", "sku": "Zepto SKU", "item_no": "Item no.", "product_name": "Product",
            "category": "ERP category", "tbd_category": "TBD category", "qty": "Units ordered", "asn_qty": "ASN units", "grn_qty": "GRN units", "landing_cost": "Landing cost", "amount": "Amount"}
    sheet("Raw PO lines", "Every PO line of the last 30 days and today, from Zepto's portal.", list(head.values()), [[r[k] for k in head] for r in d["raw"]], (13, 13, 18, 13, 26, 11, 36, 10, 30, 38, 11, 34))
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def no_po(p):
    return sorted((r for r in p if r["movement"] == "No PO"), key=lambda r: (not r["overdue"], -r["prev_qty"], -r["days_since"]))


def dropped(p):
    return sorted((r for r in p if r["movement"] == "Dropped"), key=lambda r: r["qty"] - r["prev_qty"])


def warehouses(p):
    by = {}
    for r in p:
        e = by.setdefault(r["zepto_warehouse"], [0.0, 0.0])
        e[0] += float(r["qty"])
        e[1] += float(r["prev_qty"])
    return sorted(((w, a, b) for w, (a, b) in by.items()), key=lambda x: -x[1])


def compose(d: dict):
    p = d["pairs"]
    now, before = sum(float(r["qty"]) for r in p), sum(float(r["prev_qty"]) for r in p)
    none, drops, whs = no_po(p), dropped(p), warehouses(p)
    late = [r for r in none if r["overdue"]]
    down = sorted((w for w in whs if w[2] and w[1] < w[2] * 0.7), key=lambda w: w[1] - w[2])
    read_at = d["read_at"].astimezone(IST)
    seen = f"{day(read_at)}, {read_at:%I:%M %p}".replace(", 0", ", ")
    stale = dt.datetime.now(dt.timezone.utc) - d["read_at"] > dt.timedelta(hours=STALE_HOURS)
    period = f"{day(p[0]['from_day'])} to {day(p[0]['to_day'])}"
    # the subject names the day whose POs are complete
    subject = f"Zepto POs to {day(p[0]['to_day'])}: {num(now)} units, {len(late)} SKU-warehouse pairs overdue for a PO"
    facts = [f"Zepto ordered {num(now)} units from {period}" + (f", {pct(now, before)} on the {DAYS} days before ({num(before)})." if before else "."),
             f"{len(late)} SKU-warehouse pairs are overdue for a PO; {len(none)} had no PO in all.",
             f"{len(drops)} pairs dropped by 30% or more: {num(sum(r['prev_qty'] - r['qty'] for r in drops))} units less.",
             f"{len(d['open'])} POs are open for delivery: {num(sum(r['qty'] for r in d['open']))} units."]
    if stale:
        facts.insert(0, f"Please note: Zepto's portal was last read on {seen}, so newer POs are missing.")
    tables = [
        ("Overdue for a PO (top 10)", ["Product", "Zepto warehouse", "Units before", "Last PO", "Days since", "Usual gap"],
         [[r["product_name"], r["zepto_warehouse"], num(r["prev_qty"]), day(r["last_po"]), r["days_since"], r["usual_gap"]] for r in late[:10]]),
        ("Biggest drops (top 10)", ["Product", "Zepto warehouse", "Units now", "Units before", "Change"],
         [[r["product_name"], r["zepto_warehouse"], num(r["qty"]), num(r["prev_qty"]), pct(r["qty"], r["prev_qty"])] for r in drops[:10]]),
        ("Warehouses down 30% or more", ["Zepto warehouse", "Units now", "Units before", "Change"], [[w, num(a), num(b), pct(a, b)] for w, a, b in down[:10]])]
    end = [f"The Excel has the full lists, SKU by warehouse, each warehouse by day, the open POs and every raw PO line of the last 30 days. Portal read: {seen}.", f"Board: {BOARD}"]
    text = ["Hi team,", ""] + ["- " + f for f in facts] + [""]
    page = ["<div style='font-family:Arial,sans-serif;font-size:14px;color:#222'><p>Hi team,</p><ul>" + "".join(f"<li>{html.escape(f)}</li>" for f in facts) + "</ul>"]
    for title, head, body in tables:
        if not body:
            continue
        text += [title] + ["  " + " | ".join(str(c if c is not None else "") for c in r) for r in body] + [""]
        td = "border:1px solid #ddd;padding:4px 8px"
        page.append(f"<p><b>{html.escape(title)}</b></p><table style='border-collapse:collapse;font-size:13px'><tr>"
                    + "".join(f"<th style='{td};background:#1F4E8C;color:#fff;text-align:left'>{html.escape(x)}</th>" for x in head) + "</tr>"
                    + "".join("<tr>" + "".join(f"<td style='{td}'>{html.escape(str(c if c is not None else ''))}</td>" for c in r) + "</tr>" for r in body) + "</table>")
    page.append(f"<p>{html.escape(end[0])}</p><p><a href='{BOARD}'>Open the Zepto POs board in Birbal</a></p><p>Birbal</p></div>")
    return subject, "\n".join(text + end + ["", "Birbal"]), "".join(page)


def record(sql: str, args) -> bool:
    conn = dbadmin.connect()
    try:
        cur = conn.cursor()
        cur.execute(sql, args)
        won = cur.fetchone() is not None
        conn.commit()
        return won
    finally:
        conn.close()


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
    d = read()
    if not d["pairs"] or not d["read_at"]:
        print("No Zepto POs to report; nothing was mailed.")
        return 1
    subject, text, page = compose(d)
    book = workbook(d)
    name = f"Zepto POs to {day(d['pairs'][0]['to_day'])}.xlsx"
    print("The mail is ready." if ON_GITHUB else f"{subject}\n{name}, {len(book):,} bytes")
    if args.save:
        with open(os.path.join(args.save, "zepto.xlsx"), "wb") as fh:
            fh.write(book)
        with open(os.path.join(args.save, "zepto.html"), "w", encoding="utf-8") as fh:
            fh.write("<meta charset=utf-8>" + page)
    if not args.send:
        if not ON_GITHUB:
            print(text)
        return 0
    test_to = args.test_to.strip()
    to = [a.strip() for a in (test_to or os.environ.get("ZEPTO_PO_MAIL_TO", "")).split(",") if a.strip()]
    if not to:
        print("ZEPTO_PO_MAIL_TO is empty; nothing was mailed.")
        return 1
    if not test_to and not record(f"insert into public.birbal_zepto_po_mail (mail_date, mailed_to) values ({TODAY}, %s) on conflict do nothing returning mail_date", (", ".join(to),)):
        print("Already mailed today; not sending again.")
        return 0
    if send_mail(subject, text, to, [(name, book, XLSX)], html=page):
        print("Mailed.")
        return 0
    if not test_to:
        record(f"delete from public.birbal_zepto_po_mail where mail_date = {TODAY} returning mail_date", ())
    print("Gmail did not accept the mail; see the error above.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
