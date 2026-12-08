# Listing metrics (occupancy, RevPAL, price clusters, compliance)

`modeling/run_models.py` computes one row of metrics per cleaned listing.
`etl/load_metrics.py` loads them into `public.fact_listing_metrics`, and four
materialized views expose them to Power BI.

## Run order

Run from the repository root. Bash and Git Bash shown; in Git Bash, run
`export MSYS_NO_PATHCONV=1` first.

1. **Apply the migration** (once per existing database; a fresh database
   already has the columns from `init.sql`; safe to run again):

   ```
   docker exec -i datapath psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 < database_geo/migrations/003_add_metrics_columns.sql
   ```

2. **Compute the metrics.** This runs on your machine or in Colab, not in the
   ETL container, which has no scikit-learn:

   ```
   pip install pandas numpy pyarrow scikit-learn
   python modeling/run_models.py
   ```

   It reads `data/cleaned/listings.parquet` and writes
   `data/cleaned/listing_metrics.parquet` plus `listing_metrics_report.json/.md`.
   In Colab, pass `--input` and `--output`, then copy the parquet file back
   to `data/cleaned/`.

3. **Load them:**

   ```
   docker compose run --rm etl-pipeline python load_metrics.py
   ```

4. **Apply the views, then refresh them:**

   ```
   docker exec -i datapath psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 < database_geo/views.sql
   docker compose run --rm etl-pipeline python refresh_views.py
   ```

5. **Run `etl/verify_database.py`** if it exists. It is not in the repository
   yet.

6. **Export and share:**

   ```
   bash scripts/export_dump.sh          # or: powershell -ExecutionPolicy Bypass -File scripts\export_dump.ps1
   docker compose run --rm etl-pipeline python export_views.py
   ```

   Then send the new files in `data/exports/`.

Rebuild the ETL image after changing anything in `etl/`:
`docker compose build etl-pipeline`.

## What the numbers mean

| column | rule |
|---|---|
| `est_occupancy` | San Francisco model: `reviews_per_month / 0.50 * 3 / 30`, capped at 1.0. NULL when there are no reviews (`reviews_per_month` is NULL or negative). `minimum_nights` is not used. |
| `est_booked_nights_month` | `est_occupancy * 30` |
| `revpal` | `est_occupancy * 30 * price`: estimated gross revenue for a 30-day month, in the city's **local currency**. It is not converted, so it can't be compared across countries. |
| `price_cluster` | K-Means on standardized log(price), run **per city**, with k from 3 to 6 chosen by silhouette score. 0 is the cheapest tier. A cluster number means different prices in different cities. NULL for cities with fewer than 50 priced listings. |
| `compliance_flag` | TRUE: an Unlicensed entire home available more than 90 days a year. FALSE: the license is known and not all three conditions hold. NULL: the license is unknown, or a missing room type or availability decides the answer. |

The constants (`REVIEW_RATE`, `AVG_STAY_NIGHTS`, `DAYS`, `OCCUPANCY_CAP`) and
the source column names (`COLUMNS`) are at the top of `run_models.py`. The
entire-home value comes from `ENTIRE_HOME_VALUE` (default `Entire home/apt`).

## Views

| view | grain | reads |
|---|---|---|
| `vw_listing_metrics` | country, city, listing_id | dim_listings, dim_hosts, fact_listing_metrics |
| `vw_metrics_summary` | country, city, neighbourhood, room_type | dim_listings, fact_listing_metrics (active listings only) |
| `vw_cluster_summary` | country, city, price_cluster | dim_listings, fact_listing_metrics (active listings only) |
| `vw_seasonality` | country, city, room_type, month | fact_calendar_365 |

`seasonal_index` is `avg_price_month / avg_price_year`, both weighted by
priced days. The current calendar data has no prices, so it is NULL until a
calendar with prices is loaded.
