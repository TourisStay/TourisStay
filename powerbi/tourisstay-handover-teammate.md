# TourisStay — Handover: Power BI Dashboard (Build the 4 Pages)

From: Mohamed Ebrahim (Data Analyst)
To: teammate continuing the dashboard


## 1. Files you are receiving

| File | What it is | Required? |
| --- | --- | --- |
| `TourisStay_Dashboard.pbix` | The dashboard file — model + data + measures + theme. This is the file to work in. | Yes |
| `TourisStay_Theme.json` | The report theme (5 colours + Segoe UI). Already applied in the .pbix; keep it in case you need to re-apply it (View → Themes → Browse for themes). | Optional |
| `datapath_20261203_0207.dump` (39.7 MB) | PostgreSQL dump of the database (snapshot 2026-12-03 02:07 EET). SHA-256: `c978f234cf62fd77ea28f2ec6d3470b6d6d22919e44f5549126836f9d19fbb6c` | Only if you need the database (see §3) |
| This handover doc | What is done, what is left, and the exact page specs. | Yes |

**Open the .pbix** by double-clicking it (Power BI Desktop). Press **Ctrl+S**
after every work session — the file on disk is the only copy.

## 2. Current state of the .pbix (what is DONE)

### Tables (7, all Import mode)

| Table | Rows | Notes |
| --- | --- | --- |
| dim\_cities | 30 | country, city, snapshot\_date |
| dim\_hosts | 204,254 | country, city, host\_id, host\_listings\_count, host\_category |
| dim\_listings | 468,824 | country, city, listing\_id, host\_id, neighbourhood, name, room\_type, minimum\_nights, license\_status, geom, price, availability\_365 |
| dim\_neighbourhoods | 1,544 | country, city, neighbourhood, geom, area\_m2 |
| fact\_calendar\_365 | 46,462 | country, city, neighbourhood, room\_type, month, listing\_count, priced\_days, available\_days, avg\_price, median\_price, availability\_rate (monthly aggregates, no listing\_id) |
| dim\_listings\_geo | 468,824 | listing\_id, longitude, latitude (from `ST_X/ST_Y(geom)`) |
| dim\_neighbourhoods\_geo | 1,544 | country, city, neighbourhood, longitude, latitude (centroids) |

`fact_listing_metrics` is NOT loaded — it is empty (0 rows). It is the Data
Scientist's table (Occupancy, RevPAL, clusters). Do not build it yourself.
What it should contain, what it blocks, and exactly how to add it when it
arrives: see §6.

### Relationships (7, all active)

- `dim_listings[host_key]` → `dim_hosts[host_key]` (Many-to-One, Single)
- `dim_listings[city_key]` → `dim_cities[city_key]` (Many-to-One, Single)
- `dim_listings[neighbourhood_key]` → `dim_neighbourhoods[neighbourhood_key]` (Many-to-One, Single)
- `fact_calendar_365[city_key]` → `dim_cities[city_key]` (Many-to-One, Single)
- `fact_calendar_365[neighbourhood_key]` → `dim_neighbourhoods[neighbourhood_key]` (Many-to-One, Single)
- `dim_listings[listing_id]` ↔ `dim_listings_geo[listing_id]` (One-to-One, Both)
- `dim_neighbourhoods[neighbourhood_key]` ↔ `dim_neighbourhoods_geo[neighbourhood_key]` (One-to-One, Both)

The `*_key` columns are hidden calculated columns joining the composite keys
with `"|"` (e.g. `country & "|" & city`), because Power BI does not support
multi-column relationships directly. Do not delete them.

### Measures (15, all in the `_Measures` table, QA-verified against SQL)

| Measure | Value (overall, unsliced) |
| --- | --- |
| Total Listings | 468,824 |
| Total Hosts | 204,254 |
| Total Cities | 30 |
| Average ADR | 18,374.71 |
| Median ADR | 232.5 |
| Commercial Listings | 324,742 |
| Commercial Host Ratio | 69.3% |
| Full-Time Listings | 312,163 |
| Full-Time Rental Share | 66.6% |
| Density per km² | 174.41 (overall; verify per neighbourhood) |
| Monthly Median Price | BLANK (see §5) |
| Monthly Avg Price | BLANK (see §5) |
| Monthly Availability Rate | 66.4% |
| Unlicensed Listings | 560 |
| Unlicensed Share | 0.1% |

### Pages

- **Page 1 is to be named "Market Landscape"** (rename it if it still says
  "Page 1") and the theme is applied.
  **No visuals have been built yet on any page.** Building the 4 pages is
  the remaining work (§4).
- File → Options → Data Load → "Autodetect new relationships after data
  is loaded" is **unchecked** — leave it unchecked (auto-detect hung for
  \~1 hour on 468k rows).

## 3. The database (only if you need it)

**You do NOT need the database to build the pages** — all data is already
inside the .pbix (Import mode). You need it only if you want to refresh the
data or run SQL checks.

Setup on your machine (Windows, PowerShell 5.1):

```powershell
# 0. Install Docker Desktop if needed, open it, wait until it is running.

# 1. Create and start the container (first time only):
docker run -d --name datapath -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=datapath -p 5432:5432 postgis/postgis:16-3.4

# 2. Copy the dump file into the container (fix the path to where you saved it):
docker cp C:\path\to\datapath_20261203_0207.dump datapath:/datapath_20261203_0207.dump

# 3. Restore it:
docker exec -it datapath pg_restore -U postgres -d datapath --clean --if-exists --no-owner /datapath_20261203_0207.dump

# 4. Verify (must return 468824):
docker exec -it datapath psql -U postgres -d datapath -c "SELECT COUNT(*) FROM dim_listings;"

# Every following day, just start the container (Docker Desktop must be running first):
docker start datapath
docker ps
```

Connection (Power BI / psql): host `localhost`, port `5432`, database
`datapath`, user `postgres`, password `postgres`.

Expected row counts: dim\_cities 30, dim\_hosts 204,254, dim\_listings
468,824, dim\_neighbourhoods 1,544, fact\_calendar\_365 46,462,
fact\_listing\_metrics 0.

## 4. What to build — the 4 pages (1920×1080 each)

One .pbix, one consistent theme (already applied). Every number on a page
must come from the `_Measures` table or a direct column — never type a
number in by hand.

### Page 1 — Market Landscape (rename the page if it still says "Page 1"; empty)

- **7 KPI cards:** Total Listings, Total Hosts, Total Cities, Average ADR,
  Median ADR, Commercial Host Ratio, Full-Time Rental Share.
- **Donut** (or stacked bar): room-type distribution —
  `dim_listings[room_type]` vs `[Total Listings]`.
- **Bar chart:** top cities by `[Total Listings]` (`dim_cities[city]`).
- **Bar chart:** top cities by `[Median ADR]` (`dim_cities[city]`).
- **Slicers:** `dim_cities[city]`, `dim_listings[room_type]`.
- **Text box (Methodology):** "Scope: all 30 cities (as of each city's
  snapshot date, 14–29 Sep 2026). Occupancy and RevPAL cannot be computed
  from current data (no reviews\_per\_month column; fact\_listing\_metrics
  pending Data Science)."

### Page 2 — Geo Map (create new page)

- **Map visual:** bubble map using `dim_neighbourhoods_geo[latitude]` /
  `dim_neighbourhoods_geo[longitude]` (and/or
  `dim_listings_geo[latitude]` / `dim_listings_geo[longitude]`).
- **Bubble Size =&#32;`[Total Listings]`** (always — this is what makes the
  city slicer filter out other cities).
- **Legend:** `dim_listings[room_type]` (for the listings map) or
  `dim_cities[city]`.
- **Slicer:** `dim_cities[city]`.

### Page 3 — Commercialization & Housing Impact (create new page)

- **3 KPI cards:** Commercial Host Ratio, Unlicensed Share, Full-Time
  Rental Share.
- **Chart / table:** `[Density per km²]` by
  `dim_neighbourhoods[neighbourhood]`, with a `dim_cities[city]` slicer.
- **3 placeholder cards (no numbers):** empty Card / Text-box visuals for
  Occupancy, RevPAL, and Clusters, each labelled exactly:
  "Waiting for fact\_listing\_metrics (Data Science)".

### Page 4 — 365-Day Price Calendar (create new page)

- **Line chart:** `fact_calendar_365[month]` on X-axis with
  `[Monthly Median Price]` and `[Monthly Avg Price]`. NOTE: this will
  show blank until the calendar price data is fixed (§5) — build it
  anyway.
- **Line chart:** `[Monthly Availability Rate]` by month.
- **Slicers:** `dim_cities[city]`, `dim_listings[room_type]` (or
  `fact_calendar_365[room_type]`).
- **Text box:** "Monthly values are aggregates of monthly data, not
  per-listing prices. Note: avg\_price and median\_price in
  fact\_calendar\_365 are currently NULL across all 46,462 rows
  (priced\_days = 0)."

## 5. Known data issues (do NOT try to fix these in Power BI)

1. **`fact_calendar_365`&#32;prices are ALL NULL** (46,462 rows,
   `priced_days = 0` in the database). That is why Monthly Median Price
   and Monthly Avg Price return BLANK. The price charts on Page 4 will
   be empty until the Data Engineer fixes the calendar data. Report it
   to the DE, do not invent prices.
2. **Average ADR (18,374.71) is heavily skewed by outliers**; Median ADR
   (232.5) is the honest headline number. Use the median when presenting
   prices.
3. **Occupancy cannot be computed** — there is no `reviews_per_month`
   column anywhere. `availability_rate` is availability, not occupancy.
   Do not invent an occupancy number.
4. **`fact_listing_metrics`&#32;is still empty** — Occupancy, RevPAL and
   clusters wait on the Data Scientist.

## 6. Waiting on Data Science — `fact_listing_metrics` (what to do when it arrives)

### 6.1 What we are still waiting for

- **One table:&#32;`fact_listing_metrics`, owned by the Data Scientist.** It is
  the ONLY missing data input for the dashboard. Right now it has 0 rows
  in the database.
- **Expected contents (from the project plan):** per-listing **Occupancy**,
  **RevPAL** (Revenue per Available Listing), and a **cluster assignment**
  for each listing, plus licence detail. Expected grain: \*\*one row per
  listing\*\*, joined on `listing_id`.
- **⚠️ The exact column names have NOT been confirmed** — the DS has not
  delivered the table or its schema yet. Do NOT assume column names.
  When it arrives, read the actual column names first (§6.3 step 2) and
  adjust the DAX below to match them.
- Licence detail is mostly already covered: `license_status` lives in
  `dim_listings` and Unlicensed Share (560 listings, 0.1%) is already
  built. The genuinely new pieces are **Occupancy, RevPAL, and clusters**.

### 6.2 What is blocked until it arrives

- **Page 3:** the 3 placeholder cards (Occupancy, RevPAL, Clusters) stay
  as placeholders labelled "Waiting for fact\_listing\_metrics (Data
  Science)". Do not fill them with any other number.
- **Occupancy cannot be computed any other way:** the plan's formula
  needs `reviews_per_month`, which exists nowhere in the database.
  `availability_rate` is NOT occupancy — never present it as such.
- **RevPAL cannot be computed either:** it needs booked nights (from
  Occupancy) × ADR.
- **Cluster analysis** (which listings group together, how clusters differ
  on price / occupancy) waits entirely on the cluster column.
- **Everything else on all 4 pages can be finished WITHOUT this table.**
  Do not wait for it to build the rest.
- Note: the blank price charts on Page 4 are a DIFFERENT issue —
  `fact_calendar_365` prices are NULL (Data Engineer data, §5.1), not
  Data Science. Do not confuse the two.

### 6.3 How to add it when it arrives (step by step)

1. **Get the delivery from the DS.** Expected form, in order of
   preference: (a) the table already loaded in the `datapath` database,
   (b) a `.sql` file to run against the database, (c) a CSV file, (d) a
   new dump to restore (§3). If the form is unclear, ask the DS — do not
   guess.
2. **Check it in the database FIRST** (psql or any SQL client), before
   touching Power BI:

```sql
   SELECT COUNT(*) FROM fact_listing_metrics;  -- expect 468824 (one row per listing)
   SELECT * FROM fact_listing_metrics LIMIT 5;  -- read the ACTUAL column names
   SELECT COUNT(*) FROM fact_listing_metrics WHERE listing_id IS NULL;  -- expect 0
```

   If the count is far from 468,824, or the grain is not per-listing
   (e.g. monthly, or per city / neighbourhood), **STOP and ask Mohamed**
   before wiring it in — do not force a wrong join.

3. **Load it into Power BI:** Get Data → PostgreSQL database → Server
   `localhost`, Database `datapath` → select `fact_listing_metrics` →
   Import → Load. (If it arrived as CSV: Get Data → Text/CSV → load it,
   then check the column types.) Keep "Autodetect new relationships"
   unchecked (§2).
4. **Create the relationship** in Model view:
   `dim_listings[listing_id]` ↔ `fact_listing_metrics[listing_id]`. If it
   is one row per listing it will be One-to-One (Both) — that is correct,
   same as the geo tables.
5. **Add measures in the&#32;`_Measures`&#32;table.** Adjust the column names to
   the ACTUAL delivered names — the names below are placeholders:

```dax
   Occupancy Rate = AVERAGE ( fact_listing_metrics[occupancy_rate] )
   RevPAL = AVERAGE ( fact_listing_metrics[revpal] )
```

   For clusters, use the delivered cluster column directly as a chart
   category / legend (e.g. bar chart: cluster vs `[Total Listings]`,
   and average Occupancy Rate / RevPAL by cluster). Do not invent
   cluster names.

6. **Replace the 3 placeholder cards on Page 3** with real visuals: a KPI
   card for Occupancy Rate, a KPI card for RevPAL, and a chart of
   listings by cluster. Delete the "Waiting for fact\_listing\_metrics"
   labels on those three visuals only.
7. **Update the Methodology text box on Page 1:** remove the sentence
   saying Occupancy and RevPAL cannot be computed, and name the DS table
   as the source instead.
8. **QA (mandatory):** compare each new measure against SQL — they must
   match exactly:

```sql
   SELECT AVG(occupancy_rate) FROM fact_listing_metrics;
   SELECT AVG(revpal) FROM fact_listing_metrics;
   SELECT COUNT(*) FROM fact_listing_metrics;
   SELECT cluster_column, COUNT(*) FROM fact_listing_metrics GROUP BY cluster_column;  -- use the real column name
```

   Also check NULLs: \`SELECT COUNT(\*) FROM fact\_listing\_metrics WHERE
   occupancy\_rate IS NULL;\` — if a large share is NULL, say so in the
   report; do not hide it.

9. **Press Ctrl+S.** The dashboard is then complete on the data side.

## 7. QA before calling it done

Compare every card/visual against these SQL-verified numbers (must match
exactly):

- Total Listings: 468,824
- Median ADR: 232.5
- Average ADR: 18,374.712371
- Commercial Listings: 324,742 (69.3%)
- Full-Time Listings: 312,163 (66.6%)
- Unlicensed Listings: 560 (0.1%)
- Monthly Availability Rate: 66.4% (0.663881)
- Monthly Median / Avg Price: NULL / BLANK (expected — see §5)
- Top neighbourhood densities: Palermo 574.23, Centro Storico 796.23,
  Westminster 370.26, Primary Urban Center 25.64, Beyoglu 769.59

SQL to re-check (PostgreSQL):

```sql
SELECT COUNT(*) FROM dim_listings;  -- 468824
SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY price) FROM dim_listings;  -- 232.5
SELECT COUNT(*) FROM dim_listings l
JOIN dim_hosts h ON l.country = h.country AND l.city = h.city AND l.host_id = h.host_id
WHERE h.host_category = 'Commercial';  -- 324742
SELECT COUNT(*) FROM dim_listings WHERE availability_365 > 180;  -- 312163
SELECT COUNT(*) FROM dim_listings WHERE license_status = 'Unlicensed';  -- 560
```

## 8. Rules

- **Never hand-edit the .pbix binary** (never unzip and rewrite the
  DataModel). Model/DAX edits go through Power BI Desktop or Tabular
  Editor 2 only.
- **Never fabricate data.** No invented prices, counts, occupancy, or
  city names. If a value is unknown, leave it blank and label it.
- **Save with Ctrl+S** — the file on disk is the deliverable.
- Scope is all 30 cities; city is a filter/slicer, never a single-city
  focus. Snapshot dates differ per city (14–29 Sep 2026).