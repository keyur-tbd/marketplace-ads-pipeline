"""What else is missing in Birbal's masters: COGS, MRP, category, city, T1/T2 (2026-12-30).

Extra sections of the Monday product-mapping mail (mp/unmapped_report.py). Each check looks at
what was sold or invoiced in the last WINDOW_DAYS days and lists what Birbal could not value or
place. Read only. A check that fails says so in the mail instead of stopping it: an unread check
must never look like "nothing missing".

  COGS      sold FG/TG item with no rate that month (public.v_cogs_rate), a rate loaded by hand as
            temporary, or a store the MIS cannot give a COGS city. No rate is ever shown.
  MRP       units sold that carry no MRP. Credit notes are left out: they never carry one. Codes with
            no ERP item are left out: they are on the "Map these" sheet.
  Category  open FG/TG item with no sub-category or MIS group, sold or not, so that a new item is
            classed before its first sale: the ERP keeps an item blocked until it is approved, so
            blocked items still waiting for approval are listed and retired ones are not.
  City      sell-out city with no state or warehouse. NO_CITY are platforms' own "no city" labels.
  T1/T2     delivery location invoiced but not in public.ref_location_tier.
"""
from __future__ import annotations

import logging
from typing import Dict, List

logger = logging.getLogger(__name__)

NO_CITY = ["pan india", "nocity", "no city", "unknown", "(none)", ""]
MIN_RATES = 20   # a month with fewer costed items than this has no costing tab yet

COGS_RATES = """
    select to_char(s.month, 'Mon YYYY'), s.item_no, s.name, s.platforms, s.units,
           case when t.item_no is not null then 'Temporary rate, please confirm' else 'No rate' end
      from (select date_trunc('month', sale_date)::date as month, item_no, max(product_name) as name,
                   string_agg(distinct platform, ', ') as platforms,
                   greatest(coalesce(sum(qty) filter (where stream = 'primary'), 0),
                            coalesce(sum(qty) filter (where stream = 'secondary'), 0)) as units
              from warehouse.sales_daily
             where sale_date >= date_trunc('month', current_date - {days}) and qty > 0
               and kind in ('invoice', 'sale') and item_no ~ '^(FG|TG)/'
             group by 1, 2) s
      left join (select distinct month, item_no from public.v_cogs_rate) r
        on r.month = s.month and r.item_no = s.item_no
      left join (select distinct month, item_no from public.cogs_rm_pm where starts_with(source_file, 'temporary')) t
        on t.month = s.month and t.item_no = s.item_no
     where (r.item_no is null or t.item_no is not null)
       and s.month in (select month from public.v_cogs_rate group by month having count(distinct item_no) >= {min})
     order by s.month desc, s.units desc"""

COGS_NO_TAB = """
    select to_char(m.month, 'Mon YYYY'), '', 'All products', '', m.units, 'No rates loaded for this month yet'
      from (select date_trunc('month', sale_date)::date as month, sum(qty) as units
              from warehouse.sales_daily
             where sale_date >= date_trunc('month', current_date - {days}) and qty > 0
               and kind = 'invoice' and item_no ~ '^(FG|TG)/'
             group by 1) m
     where (select count(distinct r.item_no) from public.v_cogs_rate r where r.month = m.month) < {min}
     order by m.month desc"""

COGS_STORES = """
    select to_char(max("Month"), 'Mon YYYY'), '', "Ship to Name", max("Party Name"), sum("Sale Qty"),
           'Store has no COGS city'
      from public.mv_mis_sales
     where cogs_city is null and "Month" >= date_trunc('month', current_date - {days})
     group by "Ship to Name"
    having sum(abs("Sale Qty")) > 0
     order by 5 desc"""

MRP = """
    select case stream when 'primary' then 'Invoices' else 'Platform sell-out' end, platform, item_no,
           max(product_name), sum(qty - coalesce(priced_qty, 0)), min(sale_date), max(sale_date)
      from warehouse.sales_daily
     where sale_date >= current_date - {days} and qty > coalesce(priced_qty, 0)
       and kind in ('invoice', 'sale') and item_no <> '(unmapped)'
     group by stream, platform, item_no
     order by 5 desc"""

CATEGORY = """
    select m.code, m.name, m.category, c."Approval_Status", coalesce(s.units, 0), m.subcategory, m.mis_group
      from (select code, max(product_name) as name, max(category) as category,
                   max(subcategory) as subcategory, max(mis_group) as mis_group
              from warehouse.master_item
             where code ~ '^(FG|TG)/' and not is_old_code
             group by code) m
      join public.bc_item_card c on c."No" = m.code 
       and (not coalesce(c."Blocked", false) or coalesce(c."Approval_Status", '') <> 'Approved')
      left join (select item_no, sum(qty) as units from warehouse.sales_daily
                  where stream = 'primary' and kind = 'invoice' and sale_date >= current_date - {days}
                  group by 1) s on s.item_no = m.code
     where m.category is null or m.subcategory is null or m.mis_group is null
     order by 5 desc, 1"""

CITY = """
    select platform, city, sum(qty), max(sale_date),
           case when coalesce(state, 'Unknown') = 'Unknown' then 'State' else 'Warehouse' end, null
      from warehouse.sales_city_daily
     where stream = 'secondary' and sale_date >= current_date - {days}
       and (coalesce(state, 'Unknown') = 'Unknown' or coalesce(warehouse, 'Unknown') = 'Unknown')
       and lower(btrim(coalesce(city, ''))) not in ({no_city})
     group by 1, 2, 5
    having sum(qty) > 0
     order by 3 desc"""

TIER = """
    select p.cust, p.code, p.name, a.city, a.pin, p.last, null
      from (select "Customer Code/TransToCode" as cust, coalesce("Ship to Address Code", '') as code,
                   max("Ship to Name") as name, max(effective_date) as last
              from public.v_mis_register_lines
             where effective_date >= current_date - {days} and "Quantity" > 0
               and coalesce("Ship to Address Code", '') <> ''
             group by 1, 2) p
      left join (select "Customer_No" as cust, "Code" as code, max("City") as city, max("Post_Code") as pin
                   from public.bc_ship_to_address group by 1, 2) a on a.cust = p.cust and a.code = p.code
     where not exists (select 1 from public.ref_location_tier t
                        where t.customer_no = p.cust and t.ship_to_code = p.code)
     order by p.name"""

#: One sheet and one mail block each. fill = {column: what its dropdown offers}.
SECTIONS = [
    {"key": "cogs", "title": "COGS missing", "sheet": "COGS",
     "sql": [COGS_NO_TAB, COGS_RATES, COGS_STORES],
     "why": "These sales show no material cost, so their margin looks too high.",
     "todo": "The costing team adds the item to that month's tab of the \"Product COGS w/o tax\" sheet, with the ERP "
             "code and exact ERP name. For a store, reply with its city.",
     "columns": ["Month", "ERP item", "Product or store", "Sold on", "Units", "What is missing"],
     "widths": [12, 12, 46, 40, 11, 32], "fill": {}},
    {"key": "mrp", "title": "MRP missing", "sheet": "MRP", "sql": [MRP],
     "why": "These units are not counted in MRP billing.",
     "todo": "Fill the MRP column and reply with the file.",
     "columns": ["Sales", "Platform", "ERP item", "Product", "Units without MRP", "First sold", "Last sold", "MRP (Rs)"],
     "widths": [18, 18, 12, 44, 13, 12, 12, 13], "fill": {"MRP (Rs)": None}},
    {"key": "category", "title": "Category missing", "sheet": "Category", "sql": [CATEGORY],
     "why": "These items show without a category on the boards and in the MIS, including new items not sold yet.",
     "todo": "Pick the sub-category and MIS group, and reply with the file.",
     "columns": ["ERP item", "Product", "ERP category", "ERP status", "Units invoiced", "Sub-category", "MIS group"],
     "widths": [12, 46, 18, 21, 13, 30, 30], "fill": {"Sub-category": "subcategory", "MIS group": "mis_group"}},
    {"key": "city", "title": "City mapping missing", "sheet": "City", "sql": [CITY],
     "why": "These cities' sell-out shows under an unknown state or warehouse.",
     "todo": "Pick the state, and reply with the file.",
     "columns": ["Platform", "City", "Units", "Last sold", "What is missing", "State"],
     "widths": [16, 34, 11, 12, 18, 28], "fill": {"State": "state"}},
    {"key": "tier", "title": "T1 / T2 missing", "sheet": "T1 T2", "sql": [TIER],
     "why": "These delivery locations have no T1 or T2 tag in Birbal.",
     "todo": "Pick T1 or T2, and reply with the file. T1 is a city with our warehouse and its outskirts, plus Chennai "
             "and Pune. Every other city is T2.",
     "columns": ["Customer", "Ship-to code", "Delivery location", "City in ERP", "PIN in ERP", "Last invoiced", "T1 or T2"],
     "widths": [12, 15, 46, 22, 12, 13, 11], "fill": {"T1 or T2": "tier"}},
]

LISTS = {
    "subcategory": "select distinct mis_category from public.ref_mis_category where mis_category is not null order by 1",
    "mis_group": "select distinct category from public.ref_mis_category where category is not null order by 1",
    "state": "select distinct state from warehouse.master_city where state is not null and state <> 'Unknown' order by 1",
}


def gather(conn, days: int) -> List[Dict]:
    """SECTIONS with their rows; 'error' instead when a check could not run."""
    out = []
    # constants of this file, written into the SQL: pg8000 takes no named parameters
    params = {"days": int(days), "min": MIN_RATES, "no_city": ", ".join(f"'{c}'" for c in NO_CITY)}
    for spec in SECTIONS:
        rows, error = [], ""
        try:
            cur = conn.cursor()
            for sql in spec["sql"]:
                cur.execute(sql.format(**params))
                rows += cur.fetchall()
            conn.commit()
        except Exception as exc:                                     # noqa: BLE001
            conn.rollback()
            rows, error = [], str(exc).strip().splitlines()[0][:200]
            logger.error("check %s failed: %s", spec["key"], error)
        out.append({**spec, "rows": [list(r) for r in rows], "error": error})
    return out


def lists(conn) -> Dict[str, List[str]]:
    """What the Excel's dropdowns offer; a list that cannot be read is left empty (type it instead)."""
    out = {"tier": ["T1", "T2"]}
    for key, sql in LISTS.items():
        try:
            cur = conn.cursor()
            cur.execute(sql)
            out[key] = [r[0] for r in cur.fetchall()]
            conn.commit()
        except Exception as exc:                                     # noqa: BLE001
            conn.rollback()
            logger.error("dropdown list %s failed: %s", key, exc)
            out[key] = []
    return out


def total(sections: List[Dict]) -> int:
    return sum(len(s["rows"]) for s in sections)


def show(v) -> str:
    if v is None:
        return ""
    if hasattr(v, "strftime"):
        return f"{v:%d %b}"
    if isinstance(v, str):
        return v
    return f"{float(v):,.0f}"


def text(sections: List[Dict]) -> List[str]:
    out = []
    for s in sections:
        out += ["", f"{s['title']}: " + ("COULD NOT BE CHECKED this time" if s["error"] else str(len(s["rows"]) or "none"))]
        if s["rows"]:
            out += [f"  {s['why']} {s['todo']}"]
            out += ["  - " + " | ".join(filter(None, (show(v) for v in r))) for r in s["rows"]]
    return out


def html(sections: List[Dict], limit: int = 15) -> str:
    from html import escape as e
    td = "padding:6px 10px;border-bottom:1px solid #e3e6ea;vertical-align:top;font-size:13px;"
    th = "padding:6px 10px;text-align:left;background:#1F3A5F;color:#fff;font-size:12px;"
    out = []
    for s in sections:
        count = "could not be checked" if s["error"] else (len(s["rows"]) or "none")
        out.append(f'<h3 style="font-size:16px;margin:24px 0 4px;color:#1F3A5F;">{e(s["title"])}: {count}</h3>')
        if s["error"]:
            out.append('<p style="margin:0;color:#a15c00;">This check failed this week, so there may be gaps it did not list.</p>')
        if not s["rows"]:
            continue
        cols = [i for i, c in enumerate(s["columns"]) if c not in s["fill"]]   # the blanks to fill are in the Excel
        num = {i for i in cols if any(not isinstance(r[i], str) and r[i] is not None and not hasattr(r[i], "strftime")
                                      for r in s["rows"])}
        out.append(f'<p style="margin:0 0 8px;">{e(s["why"])} <b>To fix:</b> {e(s["todo"])}</p>')
        out.append('<table style="border-collapse:collapse;width:100%;"><tr>' + "".join(
            f'<th style="{th}{"text-align:right;" if i in num else ""}">{e(s["columns"][i])}</th>' for i in cols) + "</tr>")
        for r in s["rows"][:limit]:
            out.append("<tr>" + "".join(
                f'<td style="{td}{"text-align:right;" if i in num else ""}">{e(show(r[i]))}</td>' for i in cols) + "</tr>")
        out.append("</table>")
        if len(s["rows"]) > limit:
            out.append(f'<p style="margin:6px 0 0;color:#666;font-size:12px;">and {len(s["rows"]) - limit} more, on the '
                       f'"{e(s["sheet"])}" sheet of the Excel.</p>')
    return "\n".join(out)


def add_sheets(wb, sections: List[Dict], options: Dict[str, List[str]]) -> None:
    """One sheet per section that found something; the yellow columns are the ones to fill."""
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter
    from openpyxl.worksheet.datavalidation import DataValidation

    navy, amber, yellow = (PatternFill("solid", fgColor=c) for c in ("1F3A5F", "B7791F", "FFF4CC"))
    thin = Side(style="thin", color="D0D5DD")
    box = Border(left=thin, right=thin, top=thin, bottom=thin)
    lst, where = None, {}
    for s in sections:
        if not s["rows"]:
            continue
        ws = wb.create_sheet(s["sheet"])
        ws.sheet_view.showGridLines = False
        ncol, head, last = len(s["columns"]), 4, 4 + len(s["rows"])
        for i, w in enumerate(s["widths"], 1):
            ws.column_dimensions[get_column_letter(i)].width = w
        for row, value, font, height in ((1, f"{s['title']}: {len(s['rows'])}", Font(bold=True, size=14, color="1F3A5F"), 26),
                                         (2, f"{s['why']} {s['todo']}", Font(size=11, color="333333"), 48)):
            ws.merge_cells(start_row=row, start_column=1, end_row=row, end_column=ncol)
            c = ws.cell(row=row, column=1, value=value)
            c.font, c.alignment = font, Alignment(wrap_text=True, vertical="center")
            ws.row_dimensions[row].height = height
        for i, name in enumerate(s["columns"], 1):
            c = ws.cell(row=head, column=i, value=name)
            c.font, c.border = Font(bold=True, color="FFFFFF"), box
            c.fill = amber if name in s["fill"] else navy
            c.alignment = Alignment(wrap_text=True, vertical="center")
        for n, r in enumerate(s["rows"], head + 1):
            for i, v in enumerate(r, 1):
                if v is not None and not isinstance(v, str) and not hasattr(v, "strftime"):
                    v = float(v)
                c = ws.cell(row=n, column=i, value=v)
                c.border, c.alignment = box, Alignment(wrap_text=True, vertical="top")
                if hasattr(v, "strftime"):
                    c.number_format = "dd-mmm-yy"
                elif isinstance(v, float):
                    c.number_format = "#,##0"
                if s["columns"][i - 1] in s["fill"]:
                    c.fill = yellow
        for name, key in s["fill"].items():
            values = options.get(key) or []
            if not values:
                continue
            if key not in where:
                lst = lst or wb.create_sheet("Lists")
                lst.sheet_state = "hidden"
                col = len(where) + 1
                for n, v in enumerate(values, 1):
                    lst.cell(row=n, column=col, value=v)
                where[key] = f"=Lists!${get_column_letter(col)}$1:${get_column_letter(col)}${len(values)}"
            # a new category or state may be right, so anything else can still be typed
            dv = DataValidation(type="list", formula1=where[key], allow_blank=True, showErrorMessage=key == "tier")
            ws.add_data_validation(dv)
            letter = get_column_letter(s["columns"].index(name) + 1)
            dv.add(f"{letter}{head + 1}:{letter}{last}")
        ws.freeze_panes = ws.cell(row=head + 1, column=1)
        ws.auto_filter.ref = f"A{head}:{get_column_letter(ncol)}{last}"
        ws.page_setup.orientation, ws.page_setup.fitToWidth, ws.page_setup.fitToHeight = "landscape", 1, 0
        ws.sheet_properties.pageSetUpPr.fitToPage = True
