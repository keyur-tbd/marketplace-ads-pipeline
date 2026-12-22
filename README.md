# Market Place Data → Supabase

Pushes the marketplace offers / off-invoice / ads-spend splits from the Google
Drive folder **Market Place Data**, the raw per-platform ads exports from
**Visibility Data**, and the secondary sales from **New Power BI Format Daily
Sales**, into Supabase, so the platform portals never have to be integrated
directly. The data keeps flowing into Drive exactly as it does today; this
pipeline picks it up from there.

Three Drive roots are walked (`ROOTS` in `mp/sources.py`), each with folder
names that are skipped at index time so their files never even appear in the
file list: under Market Place Data, **"Not to be uploaded in Supabase"** and the
two frozen copies, **"5) Sales Raw Data"** and **"4) Ads Raw Data"**; under the
sales root, the **"2024"** year folders, **"Old Data"** and **"All Master"**
(history and a SKU master that Power BI keeps but Supabase does not need). The
Visibility Data root excludes nothing.

Each root reads where the uploaders actually file the data, rather than asking
anyone to maintain a copy for Supabase. Both copies that used to sit under
Market Place Data are now frozen: sales on 2026-09-07, raw ads on 2026-09-09.

## Order

Sources are processed in the sequence the numbered Drive folders give:

| # | Drive folder | What it is | Tables |
|---|---|---|---|
| 1 | `1) Discount Split Data` | Offers/discount, processed end file | `mp_discount_split` |
| 2 | `2) Off Invoice Split Data` | Off-invoice, processed end file | `mp_off_invoice_split` |
| 3 | `3) Ads Split Data` | Ads spend, processed end file | `mp_ads_split` |
| 4 | `Visibility Data` (separate root) | Raw platform exports, 6 platforms | 32 tables |
| 5 | `New Power BI Format Daily Sales` (separate root) | Daily secondary sales, 10 platforms | `mp_sales` |

Files with **"split"** in the name are the processed end files — they are the
reporting layer. Everything under `Visibility Data` is the untouched platform
export, kept as the audit / drill-down layer.

### 4) Raw ads — the 2026-09-09 folder move

The raw exports moved from `Market Place Data/4) Ads Raw Data` to the uploaders'
own **Visibility Data** folder. The tree was reorganised, not just renamed:
platform folders sit at the top, and each platform's section folder changed
(`Amazon Visibility Data` → `Visibility MoM Data`, `BB Visibility Data` →
`New Data`, `Flipkart` → `Flipkart Minutes`, and Zepto's one flat folder split
into `KBA / PCA / PDA Raw Files`). The source folders in `mp/sources.py` name
only the **platform and the report**, letting the ordered-subsequence match in
`drive.files_for` absorb whatever section folder sits in between — so the next
reshuffle of that middle level does not silently empty a source.

The new folder is a **copy**: not one of its 4,129 files shares a Drive id with
the old ones, though 3,416 are byte-identical to files already loaded. Since the
ledger keys on Drive file id, `seed_ads_ledger.py` carried it across on
(source, name, byte size) — 3,558 rows — exactly as the sales cutover did. Note
this was belt-and-braces rather than a correctness fix: `row_hash` excludes
provenance, so re-reading the copies would have collapsed onto the same rows
anyway. What seeding avoided was days of re-downloading (~3.5 GB of Instamart
alone) that could not finish inside a 330-minute job.

Report types in the new folder that no source claims, and that were never loaded
from the old one: `Big Basket/New Data/Keyword Level Data` (166 files),
`Instamart/Timing` (225), `Blinkit/Daily x Visibility MoM Data/Display Assets`
(8), `Zepto/…/Campaign wise MoM Data` (37) and `Exhaust Time Report` (1). Each
would need its own table and a `--discover` pass; none is a regression.


### The September 2026 cutoff

"Visibility Data" holds much more than `4) Ads Raw Data` ever did — archive
folders the uploaders keep (`Amazon/Old Data`, `Instamart/Old Visibility data`,
`Zepto/…/Nov-24 To Aug-25 Files`), months that were never loaded, and a few
master workbooks. After the cutover all of it read as "never loaded". The
decision on 2026-09-09 was that **only data from September 2026 onward loads**;
everything older stays in Drive.

`--since` cannot express that alone. It keeps any file whose name carries no
parseable date, on purpose — dropping those would lose the bulk back-history
files that legitimately have range names. Here those are precisely what must not
load (`2023 & 2025.csv`, `Zepto_Master.xlsx`, `01-May To 28-May-26.csv`). So the
cutoff was applied to the ledger instead: `tombstone_pre_sep26_ads.py` wrote 77
`mp_loaded_files` rows with `rows_written = 0`, one per pending file that could
not prove it was from September 2026 or later.

Tombstones were preferred over putting `--since` on the cron, which would also
silently ignore a late correction to an August file forever. The workflow
therefore carries no cutoff flag: anything genuinely new still loads normally.

`tombstone_pre_sep26_ads.py` is a **cutover tool, not pipeline logic** — running
it again would tombstone any new undated file, which is wrong outside this one
migration.

Two things the cutover got wrong, recorded so the tables can be read honestly:

The first pass of `tombstone_pre_sep26_ads.py` keyed "already loaded" on
`drive_file_id` alone, but `mp_loaded_files` is keyed on
**(table_name, drive_file_id)**. The five `blinkit_vis_*` sources read one
workbook into five tables, so a file loaded for one of them looked done for all
five, and three sources got no tombstones at all. Their August files then loaded:
25,493 rows across `blinkit_vis_product_listing`, `_product_recommendation` and
`_product_shelf` (`Aug-26.xls`, `31-Aug-26.xls`). Fixed; the lookup is now keyed
on the pair.

That left two August exports in those three tables. The new folder's
`Aug-26.xls` is not the old root's file: it covers **Aug 1-30** where the old
one covered only **Aug 17-26**, with revised metrics. `row_hash` collapses only
byte-identical rows, so both survived and any August total double-counted the
overlapping window - 15,572 campaign-days in `product_listing` alone, 14,767 of
them with different numbers. Resolved on 2026-09-09 by deleting the **older,
partial** export (2,781 rows, `drive_file_id 1Z1r6jKz...`) and keeping the
complete one. `blinkit_vis_masthead` and `_banner_listing` had no rows from the
old workbook at all, so they were left alone. August now reads as one export per
table: Aug 1-30 plus `31-Aug-26.xls` for Aug 31, with no campaign-day sourced
from two files.

The old file's `mp_loaded_files` rows were deliberately **kept**. Its folder is
frozen and excluded, so they are inert - but if `4) Ads Raw Data` is ever
un-excluded, the ledger is what stops that partial export loading back in.

The second is inherent to a one-shot tombstone: files uploaded to Drive between
the tombstone and the run were never candidates. `llam4n3id2.csv` arrived that
way and loaded 29 rows into `fk_pca_placement`; its name carries no date, so
what period it covers is unknown.

One consequence to know when reading the tables: the 36 historical
`Amazon/Old Data/Search term Impression` files had already loaded (184,742 rows
into `amz_search_term_impression`) before the cutoff was set, and were left in
place deliberately rather than deleted. That table therefore carries back-history
its siblings do not.

**Scootsy is Instamart.** The rename is applied to platform *values* inside the
data, not just to folder names, via `PLATFORM_ALIASES` in `mp/sources.py`.

### 5) Sales — one table, six columns

**Where it reads from.** The sales sources read the uploader's own Drive folder,
**New Power BI Format Daily Sales**, laid out as
`<platform>/[<report>/]<year>/<Mon-YY>/<file>`. That is the folder the person
maintains for Power BI anyway, so nothing has to be copied into a second folder
for Supabase. Until 2026-09-07 they read `Market Place Data/5) Sales Raw Data`,
a hand-made copy of the same files; every one of the 2,630 files loaded from it
was byte-identical to its Power BI original, so the cutover carried the
`mp_loaded_files` ledger across (`seed_sales_ledger.py`) instead of re-reading
anything. The old copy is frozen and excluded. The only sales the pipeline
declines from that folder are the "2024" year folders, "Old Data" and
"All Master" — see `ROOTS`.

The sales folder is handled differently from the ads folders, on purpose. Rather
than one table per report with every column discovered, all ten platforms
land in **one table, `mp_sales`**, with exactly the columns named in
`Sales Column Name for All Platform.xlsx`:

| Column | Source, per platform |
|---|---|
| `platform` | the spec's label — `Amazon PI`, `BB Daily`, `BB Gamma Sales`, `BB Instant Sales`, `Blinkit`, `Flipkart`, `Instamart`, `Zepto`, `First Club`, `Amazon Vendor Central` |
| `sku_code` | asin / source_product_id / source_sku_id / item_id / sku_code / item_code / sku_number … |
| `sku_name` | itemName / sku_name / sku_description / item_name / product_name / product_title … |
| `sale_date` | a date column, the file name, or (Amazon PI) composed from orderDay + orderMonth + orderYear |
| `qty` | netUnits / quantity / total_quantity / qty_sold / units_sold / shipped_units … |
| `sub_city` | city / city_name / source_city_name / location_city (none for Vendor Central) |

**Everything else in those files is dropped at read time** — MRP, GMV,
categories, store ids, brand, EAN never reach Postgres, and there is no
`raw_data` on this table. The mapping lives in `mp/sources.py` as a `select`
dict per source (projection mode), so it is identical locally and on GitHub
Actions. Scootsy is loaded as `platform = 'Instamart'`.

Header detection for these sources anchors on the mapped columns themselves,
which is what lets Amazon Vendor Central's metadata row be skipped and makes a
file with none of the mapped columns get reported as misfiled instead of loaded
as nulls.

Three "Power BI Upload" monthly rollups (BB, Flipkart, Amazon — the "Last Year
Sales/2025" folders, covering the months before the daily exports begin) are not
in the spec and are mapped by analogy; see the `note` on each in `mp/sources.py`.

**No store column, by decision.** Only Instamart exports a store identifier
(`store_id`, `area_name`); every other platform's finest geography is city
(First Club's `fcn` is a sequential order reference, Amazon PI's `postalcode`
is the delivery pincode, Amazon Vendor's `spoke` is empty). A column present
for one platform of ten was judged not worth adding. Two consequences:

- On Instamart, `COUNT(*)` counts sale lines across stores, not distinct
  SKU-days — 74% of its rows are identical on the six columns because they are
  different stores. `SUM(qty)` is correct; that is what the repeats are for.
- Adding a column later means a **purge and reload** of the affected platform,
  not a backfill: dropped columns are gone at read time (no `raw_data` here),
  and a new hashed column changes every row's identity. Instamart is ~2 hours.

## Setup

`.env` next to this README (real environment variables always win):

```
SUPABASE_URL=https://xxxxxxxx.supabase.co
SUPABASE_SERVICE_ROLE_KEY=eyJhbGci...     # service role: bypasses RLS for writes
SUPABASE_LOG_TABLE=workflow_logs
```

`token.json` is a Google OAuth token with the `drive` scope, for an account
**all three** Drive roots are shared with (currently
`marketing@thebakersdozen.in`; the sales and Visibility Data roots are owned by
the uploaders' accounts and shared to it). A root that is not shared with this
account fails as a Drive **404, not a 403** — "no permission" and "no such
folder" are indistinguishable, so check sharing first when a root goes missing.

## Usage

```bash
python -m mp.pipeline --list-sources     # every source and its table
python -m mp.pipeline --refresh-index    # re-walk Drive (needed when months are added)
python -m mp.pipeline --index            # per-source file counts, from cache
python -m mp.pipeline --discover         # sample real files -> column types
python -m mp.pipeline --print-schema     # writes schema.sql; paste into Supabase
python -m mp.pipeline --check            # credentials, tables, Drive access
python -m mp.pipeline --run --dry-run    # parse everything, write nothing
python -m mp.pipeline --run --source ads_split
python -m mp.pipeline --run              # full backfill
```

Useful flags: `--source KEY` (repeatable; accepts a key, a prefix, or a platform),
`--limit N` files per source, `--since YYYY-MM`, `--reload` to re-read files
already loaded, `--purge-cache`.

## How it holds up

- **Idempotent, without losing repeated line items.** This is the subtle part.
  Two different things get called "a duplicate" and they need opposite handling:

  - *The same row arriving twice* — a re-run, or a day that appears both in a
    daily export and inside a bulk back-history file covering that period.
    Must not be stored twice.
  - *A genuinely repeated line* — one SKU with four separate discount events in
    a month that happen to share an amount. Must all be kept, because they sum.
    Collapsing them silently understates the total.

  `row_hash` is a sha256 of the row's **content plus which copy it is** within
  its file. Provenance (`source_file`, `drive_file_id`, `source_path`) is
  deliberately excluded, so the same row from a daily and from a bulk file
  collides and the upsert keeps one. `processed_at` is excluded too, or every
  run would fork every row. Replaying a file reproduces the same copy numbers,
  so re-running is a no-op.

  Verified: the split tables were loaded twice, the second time with `--reload`
  forcing a full re-read, and both the row counts and the summed amounts were
  identical to the source files.

  The `REPEATS` column in the run summary counts rows that were the 2nd or later
  identical copy. They are kept, not dropped — the count is there so an
  unexpected value is visible.
- **Nothing is silently dropped.** Columns without a typed column still land in
  `raw_data` (jsonb) and are queryable as `raw_data->>'key'`. To promote one,
  re-run `--discover` and apply the `alter table` it emits.
- **Writes are verified, not assumed.** `upsert` counts a batch as written the
  moment the HTTP call returns success — which is not the same as the rows being
  there. Two Amazon files were once reported as fully written, logged no error,
  and landed nothing; 1,906 rows that only surfaced during reconciliation. After
  each file, one row hash per batch is probed against the table, and a file that
  fails is left out of the ledger so the next run retries it.
- **Safe resume.** `mp_loaded_files` records a file only after every one of its
  batches succeeded and was verified, so an interrupted run re-reads exactly the
  files that did not finish. Skipping on "does this table already have rows from
  that file name" is not good enough — a file killed part-way looks loaded.
- **Identifiers stay text.** `campaign_id`, `item_id`, `fsn_id`, ASINs and
  friends are forced to text so long ids never become `3.23E+12`.
- Each run writes one `workflow_logs` record.

## The awkward bits, and where they are handled

All in `mp/readers.py` unless noted:

- **No date column at all.** Big Basket, Zepto and the Flipkart dailies date
  their data only in the file name (`08-Aug-26.xlsx`). Parsed by
  `date_from_filename`, which also copes with `May -25.xlsx` and refuses to
  guess at ranges like `Feb To Dec-25`.
- **Flipkart preamble.** The daily CSVs open with `Start Time` / `End Time`
  lines before the header; the back-history pulls do not. `detect_csv_header_row`
  finds the header per file, and the preamble timestamp is preferred over the
  file name as the report date.
- **Back-history in range-named folders.** `PLA/Feb-25 To Dec-25 Data/<report>/`
  sits *between* the platform folder and the report folder. `drive.files_for`
  matches folder segments as an ordered subsequence so those files still reach
  the right table — a plain prefix match missed 41 MB of Flipkart history.
- **Multi-sheet workbooks.** Blinkit ships one workbook a month with 5–7 sheets,
  each a different ad format with its own columns; each sheet is its own source
  and its own table.
- **Blank leading rows.** Some split-file months start with a blank row, so
  `find_header_row` locates the header instead of assuming row 0.
- **Truncated sheet names.** Amazon cuts sheet names to 31 chars
  (`Sponsored_Products_Advertised_p`), so sheets are matched tolerantly.
- **Size.** Instamart is ~3.5 GB across 18 monthly CSVs — read in chunks rather
  than loaded whole.
- **A misfiled export.** `PLA/Monthly - Keyword wise Format/Aug-26/23-Aug-26.csv`
  is actually a *placement* report. Loading it would put 365 rows of the wrong
  shape into the keyword table with every real column null. Any file sharing
  less than `SHAPE_MIN_OVERLAP` of its source's core columns is skipped and
  reported, both when discovering the schema and when loading. **This one should
  be moved to the placement folder in Drive** — the guard is a safety net, not a
  fix.

## Storage

The full load is ~7.3M rows. As first written that was ~15 GB of Postgres;
it is ~5.2 GB now. Two decisions account for the difference:

- `raw_data` holds **only overflow** — keys with no typed column of their own,
  and NULL when there are none. Storing the whole row there duplicated every
  value that already had a column.
- **No GIN index on `raw_data`.** It is the most expensive index available here
  and it would be indexing a column that is usually NULL. If something in
  `raw_data` needs querying, promote it to a typed column (`--discover`) rather
  than adding the index.

Zepto is ~60% of the total on its own (~5M rows from 1,073 daily workbooks).

## Running it on GitHub Actions

`.github/workflows/marketplace-sync.yml` runs the sync every 4 hours and on
demand. Since 2026-10-29 it is **started by the database's clock, not GitHub's**:
Supabase pg_cron job `mp-sync-dispatch` (`pg_cron_mp_sync_dispatch.sql`, applied
by hand as postgres) POSTs a `workflow_dispatch` through pg_net at 04:30, 08:30,
12:30, 16:30, 20:30 and 00:30 IST, and the 16:30 one asks for the data-gaps mail.
Each run first compares Drive with the load ledger (`--changes`); when no file is new
or edited it skips the sync and says "Nothing new to append" on the run page.
GitHub honoured the workflow's own three-a-day schedule 4-6 hours late, so
yesterday's sell-out files (uploaded ~10:00 IST) reached `mp_sales` after Birbal's
13:30 IST sales-facts refresh and the boards ran two days behind. One GitHub
schedule a day (12:30 UTC) stays as a fallback. The token is the ERP sync's vault
secret `github_bc_sync_dispatch` (a keyur-tbd fine-grained token whose repository
list must include this repo); every request lands in `public.mp_sync_dispatch_log`
with GitHub's status (204 = accepted, 401/403/404 = token trouble).

**Where does it get the files?** From the same Google Drive folder, over the
Drive API. Drive is the source whether it runs here or on your laptop — nothing
about the data path changes. What differs is that a runner is discarded
afterwards, so `cache/` does not survive between runs. That is fine: the
`mp_loaded_files` ledger means a run downloads only files it has never loaded,
so a monthly sync pulls the new month rather than the 5 GB of back-history.

Set `MP_KEEP_CACHE=0` there (the workflow does) so each file is deleted once
processed — a runner has ~14 GB of disk and Instamart's monthly CSVs are ~350 MB
each.

Secrets required:

| Secret | Purpose |
|---|---|
| `GOOGLE_TOKEN_JSON` | contents of `token.json`; the OAuth refresh token works headlessly |
| `SUPABASE_URL`, `SUPABASE_SERVICE_ROLE_KEY` | the load itself |
| `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` | optional, for the size report and `--apply-schema` |

**Do the first backfill locally.** It moved ~22M rows over about two days, which
does not fit in a job (6h ceiling). Backfill once from a workstation, then let
the workflow keep it current. The workflow never passes `--reload` for the same
reason.

### The P&L sheets (`mp.sheets`, `sheet-sync.yml`)

Two Google Sheets are not Drive files to download but live tables the P&L is
keyed on, so they have their own module and workflow:

| Source key | Sheet | Tables |
|---|---|---|
| `campaign_master` | Ecom Campaign Master (`1oDQXCOi…DA94cI`, owned by instamart@) | `ref_ads_campaign`, `ref_ads_name_map` |
| `pnl_feeder` | P&L Feeder File (`1NScaI-Y…WSjSY`) | the seven `pnl_*` cost tables |

```
python -m mp.sheets --check                      # parse, write nothing
python -m mp.sheets --run                        # load whatever changed
python -m mp.sheets --run --source pnl_feeder --force
```

Incremental: a sheet whose Drive `modifiedTime` has not moved since its last load
is skipped (`public.sheet_sync_state` holds it, with what the last load inserted
and updated), and a changed sheet only writes rows whose values differ. Nothing
is deleted -- a campaign removed from the sheet keeps its mapping so its past
spend keeps its product. The workflow runs at 08:30 and 17:30 IST, half an hour
before each `o2c_refresh()` beat re-keys the P&L (Birbal migrations 066-068).
Needs `GOOGLE_TOKEN_JSON` (with the spreadsheets scope) and the `PG*` secrets.

## Source data worth fixing in Drive

Found while loading; the pipeline copes with all of them, but they are real:

- **A misfiled export.** `PLA/Monthly - Keyword wise Format/Aug-26/23-Aug-26.csv`
  is a *placement* report. It is skipped (28% column match) rather than loaded
  into the keyword table; move it to the placement folder and it will load.
- **A typo.** The Ads split says `FLIPKART MIINUTES` where the Discount split
  says `FLIPKART MINUTES`. Both normalise to `FLIPKART MINUTES`.
- **Instamart same-period pairs.** `Jan-26 Part 1/2`, `Aug-26-1/2` and
  `APR 1-30`/`APR 2 -30` are complementary splits, not duplicates — only ~7
  campaigns of ~200 are shared. **Sum across both**, or those months are
  understated by roughly half.
- **Triplicated Zepto files.** `26-Sep-2025.xlsx` exists under `PCA`, `PDA` and
  `KBA Raw Files`, two byte-identical. Dedup handles it; the folder layout
  appears to duplicate uploads.
- **Excel serial dates.** One Amazon budget export writes part of its Date column
  as text (`Feb 2, 2025`) and part as raw serials (`45824`). Both are parsed.
- **A 1-Sep export filed under August.** Sales root,
  `Amazon PI/Grocery - Snacks Food/2026/Aug-26/ASIN_wise_Sales_..._01-09-2026 ... food.csv`
  is the 1 September export under its raw portal name. Amazon PI dates rows from
  columns inside the file, so it loads correctly and its rows collide with
  `Sep-26/01-Sep-26.csv` on hash; still, it belongs in the September folder.
- **First Club re-uploads.** 24, 25 and 26 Aug 2026 were replaced with different
  content after the first load. Handled at cutover by reloading the platform.

## Layout

```
mp/sources.py    the registry: folder, sheet, header, date rule, per source
mp/drive.py      Drive auth, one cached tree walk, download cache
mp/readers.py    file -> normalized rows (the messy-format handling)
mp/schema.py     samples files -> column types -> CREATE TABLE SQL
mp/sink.py       Supabase: typed rows, row_hash, upsert, workflow_logs
mp/pipeline.py   CLI
seed_sales_ledger.py  one-off: carried the mp_sales ledger over to the Power BI
                 sales root on 2026-09-07 (kept for the audit trail)
index.json       cached Drive tree (all three roots)
discovered.json  cached column types per table
schema.sql       generated; paste into the Supabase SQL editor
cache/           downloaded files (safe to delete)
```

## Disk guard (shared across every pipeline)

This repo writes to a Supabase volume shared with the Business Central sync and
the GRN schedulers. Before it writes, it asks the database whether it is
allowed. **If you get an email titled `[WARN]` or `[STOP] Supabase disk`, start
here.**

```sql
-- this pipeline genuinely needs more room, and the volume has space:
UPDATE etl_disk_policy SET budget_gb = 30 WHERE pipeline = 'marketplace';

-- you resized the Supabase volume (do this EVERY time you resize):
UPDATE etl_disk_policy SET budget_gb = 100 WHERE pipeline = '_disk';

-- someone else should get the emails:
UPDATE etl_alert_config SET recipients = ARRAY['birbal@thebakersdozen.in'];
```

A `[STOP]` means this pipeline is refusing to write until you do one of those.
Nothing is lost: it stops before writing, and the next run continues.

`etl_alerts.py` is **identical in every pipeline repo** - do not add per-repo
logic to it. Everything configurable lives in Postgres (`etl_disk_policy`,
`etl_alert_config`), so budgets, thresholds and recipients change with an
`UPDATE` and no deploy, for all pipelines at once.

Two behaviours worth knowing:

- **It fails OPEN.** If the guard cannot run - no credentials in that step, the
  database unreachable - it logs an error and lets the pipeline continue. A
  guard that breaks a working pipeline is worse than one that cannot check.
  Grep the logs for `Disk guard could not run` if you suspect it is asleep.
- **Budgets grow themselves** into genuinely unallocated volume space, so a
  pipeline that is legitimately growing is not blocked by a number somebody
  guessed months ago. It can never grow past the volume ceiling, so this is
  not a way of turning the guard off.

Full documentation, including how the budgets were sized:
https://github.com/keyur-tbd/bc-supabase-sync#disk-alerts-and-auto-budgeting---start-here-if-you-got-an-email

## Birbal reads these tables (shared across every pipeline)

Since 2026-09-03 the Supabase project this writes to also backs **Birbal**
(`birbal-tbdai/birbal-mission-control`), the app the business asks questions in
plain language. Birbal never reads `public` directly: it reads one `select *`
view per table in a separate `warehouse` schema, plus a dictionary row per table
that tells it what the columns mean. Two consequences for this repo.

**A new table, or a new column, is invisible to Birbal until somebody exposes
it.** A view freezes its column list at CREATE time, and the exposure list is an
array inside a function - so nothing errors anywhere. The table simply does not
exist as far as the business is concerned, and an answer quietly leaves the new
column out. After applying the DDL this repo prints, run as `postgres`:

```sql
select app.sync_warehouse_views();   -- mirror new tables and columns
select app.sync_role_grants();       -- re-grant: the mirror drops grants
```

and add or update that table's row in `warehouse.warehouse_meta`. A column
nobody described there is a column Birbal will not use correctly.

**Never DROP or rename a table this pipeline owns.** A `warehouse` view depends
on it, so a plain `DROP` fails and `DROP ... CASCADE` deletes Birbal's view
without a word - that is how the BC sync went red on 2026-09-04. Add columns;
never replace tables. The writes themselves are safe by construction: every row
upserts on `row_hash`, so a reader never sees a half-loaded table.

Exposed today: `mp_sales`, `mp_discount_split`,
`mp_off_invoice_split`, `mp_ads_split` and every per-platform ads table this
pipeline loads. `mp_loaded_files` is bookkeeping and deliberately not exposed.
`python -m mp.pipeline --print-schema` writes the DDL to `schema.sql`.

Full contract, and the checks to run after a schema change:
https://github.com/keyur-tbd/bc-supabase-sync#who-reads-this-database-birbal
