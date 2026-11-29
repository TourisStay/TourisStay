-- =============================================================================
-- TourisStay: monthly aggregation of the 365-day calendar (task B5)
--
-- Fills public.fact_calendar_365 from staging.calendar_365 joined to
-- public.dim_listings, one city at a time. Run by etl/aggregate_calendar.py,
-- which executes each named block below with these parameters:
--     %(country)s, %(city)s   the city being processed
--     %(price_basis)s         'all' or 'available'
--
-- Rows excluded, each counted once, in this order:
--   1. is_gap_filled = true             (rows created by task A4 for gaps)
--   2. out_of_window = true             (outside the city's 365-day window)
--   3. listing not in dim_listings      (listing dropped by cleaning)
--   4. listing has NULL neighbourhood or room_type (cannot be grouped)
-- Rows flagged price_outlier are kept.
--
-- Price basis: 'all' uses every remaining row with a price; 'available' uses
-- only remaining rows with available = true and a price.
-- Reads only; the only table written is public.fact_calendar_365.
-- =============================================================================


-- name: city_stats
-- Daily rows read and excluded for one city.
WITH c AS (
    SELECT c.listing_id, c.available,
           coalesce(c.is_gap_filled, false)                         AS gap,
           NOT coalesce(c.is_gap_filled, false)
               AND coalesce(c.out_of_window, false)                 AS oow,
           l.listing_id IS NULL                                     AS no_dim,
           l.listing_id IS NOT NULL
               AND (l.neighbourhood IS NULL OR l.room_type IS NULL) AS no_group
    FROM staging.calendar_365 c
    LEFT JOIN public.dim_listings l
           ON l.country = c.country AND l.city = c.city AND l.listing_id = c.listing_id
    WHERE c.country = %(country)s AND c.city = %(city)s
), k AS (
    SELECT *, NOT gap AND NOT oow AND no_dim               AS excl_no_dim,
              NOT gap AND NOT oow AND no_group             AS excl_no_group,
              NOT gap AND NOT oow AND NOT no_dim AND NOT no_group AS kept
    FROM c
)
SELECT count(*)                                              AS daily_rows_read,
       count(*) FILTER (WHERE gap)                           AS excluded_gap_rows,
       count(*) FILTER (WHERE oow)                           AS excluded_out_of_window_rows,
       count(*) FILTER (WHERE excl_no_dim)                   AS excluded_not_in_dim_listings_rows,
       count(DISTINCT listing_id) FILTER (WHERE excl_no_dim) AS excluded_not_in_dim_listings_listings,
       count(*) FILTER (WHERE excl_no_group)                 AS excluded_no_group_rows,
       count(DISTINCT listing_id) FILTER (WHERE excl_no_group) AS excluded_no_group_listings,
       count(*) FILTER (WHERE kept)                          AS remaining_rows,
       count(*) FILTER (WHERE kept AND available)            AS remaining_available_true,
       count(*) FILTER (WHERE kept AND NOT available)        AS remaining_available_false,
       count(*) FILTER (WHERE kept AND available IS NULL)    AS remaining_available_unknown
FROM k;


-- name: partial_months
-- Distinct days per month in the city's window (gap and out-of-window rows
-- excluded), compared with the number of days in the month.
SELECT month,
       count(DISTINCT date)                                             AS days,
       extract(day FROM month + interval '1 month - 1 day')::int        AS days_in_month
FROM (SELECT date, date_trunc('month', date)::date AS month
      FROM staging.calendar_365
      WHERE country = %(country)s AND city = %(city)s
        AND is_gap_filled IS NOT TRUE AND out_of_window IS NOT TRUE) d
GROUP BY month
ORDER BY month;


-- name: delete_city
DELETE FROM public.fact_calendar_365
WHERE country = %(country)s AND city = %(city)s;


-- name: insert_city
INSERT INTO public.fact_calendar_365 (
    country, city, neighbourhood, room_type, month,
    listing_count, priced_days, available_days,
    avg_price, median_price, availability_rate)
WITH base AS (
    SELECT c.listing_id, c.available, c.price,
           l.neighbourhood, l.room_type,
           date_trunc('month', c.date)::date AS month,
           (c.price IS NOT NULL
            AND (%(price_basis)s = 'all' OR c.available IS TRUE)) AS contributes
    FROM staging.calendar_365 c
    JOIN public.dim_listings l
      ON l.country = c.country AND l.city = c.city AND l.listing_id = c.listing_id
    WHERE c.country = %(country)s AND c.city = %(city)s
      AND c.is_gap_filled IS NOT TRUE
      AND c.out_of_window IS NOT TRUE
      AND l.neighbourhood IS NOT NULL
      AND l.room_type IS NOT NULL
)
SELECT %(country)s, %(city)s, neighbourhood, room_type, month,
       count(DISTINCT listing_id)                                    AS listing_count,
       count(*) FILTER (WHERE contributes)                           AS priced_days,
       count(*) FILTER (WHERE available)                             AS available_days,
       round((avg(price) FILTER (WHERE contributes))::numeric, 2)    AS avg_price,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY price)
              FILTER (WHERE contributes))::numeric, 2)               AS median_price,
       round(count(*) FILTER (WHERE available)::numeric
             / nullif(count(available), 0), 4)                       AS availability_rate
FROM base
GROUP BY neighbourhood, room_type, month;


-- name: city_summary
-- What was written for one city.
SELECT count(*)                                                       AS monthly_rows_written,
       coalesce(sum(available_days), 0)                               AS sum_available_days,
       count(*) FILTER (WHERE avg_price IS NULL)                      AS groups_null_price,
       min(avg_price)                                                 AS avg_price_min,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY avg_price)         AS avg_price_median,
       max(avg_price)                                                 AS avg_price_max,
       array_agg(DISTINCT month ORDER BY month)                       AS months
FROM public.fact_calendar_365
WHERE country = %(country)s AND city = %(city)s;
