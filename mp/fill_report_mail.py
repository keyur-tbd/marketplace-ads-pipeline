"""Wednesday's fill rate report, mailed at 1 pm IST (Birbal ticket 12, 2026-12-16).

    python -m mp.fill_report_mail                  # show what would go out, send nothing
    python -m mp.fill_report_mail --send           # mail today's report once (FILL_REPORT_MAIL_TO, comma separated)
    python -m mp.fill_report_mail --send --test-to a@b.com   # mail it to one address instead; not recorded as sent

Birbal builds the report (its api/cron/fill-report.js, 12:45 IST on Wednesdays) and leaves the PDF and the words of the
mail in public.birbal_fill_report. This repo holds birbal@'s send-only Gmail login, so the sending happens here, started
by pg_cron `birbal-fill-report-mail` at 13:00 IST.

Sent once: the row is claimed (mailed_at) before sending and released if Gmail refuses, so a re-run never mails twice.
No row by the end of the wait, or a refused send, ends the run in error: the Actions tab shows it red.
"""
from __future__ import annotations

import argparse
import base64
import logging
import os
import sys
import time

from . import dbadmin

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from etl_alerts import send_mail  # noqa: E402

TODAY = "(now() at time zone 'Asia/Kolkata')::date"
WAIT_MINUTES = 20


def load_today():
    conn = dbadmin.connect()
    try:
        cur = conn.cursor()
        cur.execute(f"select report_date, file_name, subject, body, pdf_base64, mailed_at from public.birbal_fill_report where report_date = {TODAY}")
        return cur.fetchone()
    finally:
        conn.close()


def claim(report_date, recipients: str) -> bool:
    """True if this run is the one that sends it."""
    conn = dbadmin.connect()
    try:
        cur = conn.cursor()
        cur.execute("update public.birbal_fill_report set mailed_at = now(), mailed_to = %s "
                    "where report_date = %s and mailed_at is null returning report_date", (recipients, report_date))
        won = cur.fetchone() is not None
        conn.commit()
        return won
    finally:
        conn.close()


def release(report_date) -> None:
    conn = dbadmin.connect()
    try:
        conn.cursor().execute("update public.birbal_fill_report set mailed_at = null, mailed_to = null where report_date = %s", (report_date,))
        conn.commit()
    finally:
        conn.close()


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--send", action="store_true")
    ap.add_argument("--test-to", default="")
    ap.add_argument("--wait", type=int, default=WAIT_MINUTES, help="minutes to wait for today's report")
    args = ap.parse_args()

    deadline = time.time() + args.wait * 60
    row = load_today()
    while row is None and time.time() < deadline:
        print("Today's report is not there yet; looking again in a minute.", flush=True)
        time.sleep(60)
        row = load_today()
    if row is None:
        print("No fill rate report was built today, so nothing was mailed. Check Birbal's /api/cron/fill-report log.")
        return 1

    report_date, file_name, subject, body, pdf_base64, mailed_at = row
    pdf = base64.b64decode(pdf_base64)
    if not pdf.startswith(b"%PDF"):
        print("The stored report is not a PDF; nothing was mailed.")
        return 1
    test_to = args.test_to.strip()
    to = [a.strip() for a in (test_to or os.environ.get("FILL_REPORT_MAIL_TO", "")).split(",") if a.strip()]
    print(f"{subject}: {file_name}, {len(pdf):,} bytes, for {len(to)} recipient(s)")
    if not args.send:
        print(body)
        return 0
    if not to:
        print("FILL_REPORT_MAIL_TO is empty; nothing was mailed.")
        return 1
    if not test_to:
        if mailed_at is not None or not claim(report_date, ", ".join(to)):
            print("Already mailed today; not sending again.")
            return 0
    if send_mail(subject, body, to, [(file_name, pdf, "application/pdf")]):
        print("Mailed." if not test_to else "Test mail sent; today's report still counts as not mailed.")
        return 0
    if not test_to:
        release(report_date)
    print("Gmail did not accept the mail; see the error above.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
