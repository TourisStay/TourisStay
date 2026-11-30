-- =============================================================================
-- TourisStay: materialized views for Power BI (task B6)
--
-- Rerunnable: every view is dropped (CASCADE) and recreated WITH DATA, so the
-- file can be applied again after a definition change. Refresh the data with
-- etl/refresh_views.py.
--
-- Fixed rules
--   * Active listing = dim_listings.price IS NOT NULL. Every KPI uses it.
--   * Ratios divide by all active listings. Listings with a NULL host_category
--     or license_status count in the denominator, never in a numerator.
--   * A ratio whose denominator is zero is NULL, never 0.
--   * No medians (Power BI computes them from vw_listings), no geometry
--     columns, and nothing reads fact_listing_metrics.
--   * Every view has a unique index on its grain, so it can be refreshed
--     CONCURRENTLY. Grains with nullable columns use NULLS NOT DISTINCT.
-- =============================================================================

DROP MATERIALIZED VIEW IF EXISTS public.vw_listings CASCADE;
DROP MATERIALIZED VIEW IF EXISTS public.vw_kpi_summary CASCADE;
DROP MATERIALIZED VIEW IF EXISTS public.vw_neighbourhood_density CASCADE;
DROP MATERIALIZED VIEW IF EXISTS public.vw_host_concentration CASCADE;
DROP MATERIALIZED VIEW IF EXISTS public.vw_price_calendar CASCADE;


-- -----------------------------------------------------------------------------
-- vw_listings: one row per listing (country, city, listing_id)
-- -----------------------------------------------------------------------------
CREATE MATERIALIZED VIEW public.vw_listings AS
SELECT l.country,
       l.city,
       l.listing_id,
       l.host_id,
       l.neighbourhood,
       l.name,
       l.room_type,
       l.minimum_nights,
       l.license_status,
       l.price,
       l.availability_365,
       ST_Y(l.geom)              AS latitude,
       ST_X(l.geom)              AS longitude,
       h.host_category,
       h.host_listings_count,
       n.area_m2,
       (l.price IS NOT NULL)     AS is_active
FROM public.dim_listings l
LEFT JOIN public.dim_hosts h
       ON h.country = l.country AND h.city = l.city AND h.host_id = l.host_id
LEFT JOIN public.dim_neighbourhoods n
       ON n.country = l.country AND n.city = l.city AND n.neighbourhood = l.neighbourhood
WITH DATA;

CREATE UNIQUE INDEX vw_listings_grain_uix
    ON public.vw_listings (country, city, listing_id);

COMMENT ON MATERIALIZED VIEW public.vw_listings IS
    'One row per listing with host category, neighbourhood area, coordinates as numbers and is_active (price IS NOT NULL); Power BI computes medians from it.';


-- -----------------------------------------------------------------------------
-- vw_kpi_summary: active-listing KPIs per (country, city, room_type)
-- -----------------------------------------------------------------------------
CREATE MATERIALIZED VIEW public.vw_kpi_summary AS
WITH a AS (
    SELECT l.country, l.city, l.room_type, l.price, l.availability_365, h.host_category
    FROM public.dim_listings l
    LEFT JOIN public.dim_hosts h
           ON h.country = l.country AND h.city = l.city AND h.host_id = l.host_id
    WHERE l.price IS NOT NULL
)
SELECT country,
       city,
       room_type,
       count(*)                                                     AS active_listings,
       round(avg(price), 2)                                         AS avg_price,
       count(*) FILTER (WHERE host_category = 'Commercial')         AS commercial_listings,
       round(count(*) FILTER (WHERE host_category = 'Commercial')::numeric
             / nullif(count(*), 0), 4)                              AS commercial_host_ratio,
       count(*) FILTER (WHERE availability_365 > 180)               AS full_time_listings,
       round(count(*) FILTER (WHERE availability_365 > 180)::numeric
             / nullif(count(*), 0), 4)                              AS full_time_rental_share
FROM a
GROUP BY country, city, room_type
WITH DATA;

CREATE UNIQUE INDEX vw_kpi_summary_grain_uix
    ON public.vw_kpi_summary (country, city, room_type) NULLS NOT DISTINCT;

COMMENT ON MATERIALIZED VIEW public.vw_kpi_summary IS
    'Active listings, mean price, commercial-host ratio and full-time rental share (availability_365 > 180) per city and room type.';


-- -----------------------------------------------------------------------------
-- vw_neighbourhood_density: every neighbourhood in dim_neighbourhoods, with
-- active-listing density. No geometry column; the shape is GeoJSON text.
-- -----------------------------------------------------------------------------
CREATE MATERIALIZED VIEW public.vw_neighbourhood_density AS
WITH a AS (
    SELECT country, city, neighbourhood,
           count(*)              AS active_listings,
           round(avg(price), 2)  AS avg_price
    FROM public.dim_listings
    WHERE price IS NOT NULL AND neighbourhood IS NOT NULL
    GROUP BY country, city, neighbourhood
)
SELECT n.country,
       n.city,
       n.neighbourhood,
       coalesce(a.active_listings, 0)                               AS active_listings,
       a.avg_price,
       n.area_m2,
       round(n.area_m2 / 1000000, 6)                                AS area_km2,
       round(coalesce(a.active_listings, 0)
             / nullif(n.area_m2 / 1000000, 0), 4)                   AS density_per_km2,
       ST_AsGeoJSON(n.geom)::text                                   AS geojson
FROM public.dim_neighbourhoods n
LEFT JOIN a
       ON a.country = n.country AND a.city = n.city AND a.neighbourhood = n.neighbourhood
WITH DATA;

CREATE UNIQUE INDEX vw_neighbourhood_density_grain_uix
    ON public.vw_neighbourhood_density (country, city, neighbourhood);

COMMENT ON MATERIALIZED VIEW public.vw_neighbourhood_density IS
    'Every neighbourhood with active listings (0 if none), mean price, land area in m2 and km2, listings per km2 and the boundary as GeoJSON text.';


-- -----------------------------------------------------------------------------
-- vw_host_concentration: host and license mix per (country, city,
-- neighbourhood). Listings whose neighbourhood is NULL (not found in
-- dim_neighbourhoods) form their own NULL group, so city totals add up.
--
-- Distinct dim_listings.room_type values found when this view was written:
--   'Entire home/apt', 'Private room', 'Hotel room', 'Shared room'
-- The entire-home value used below is 'Entire home/apt'.
-- -----------------------------------------------------------------------------
CREATE MATERIALIZED VIEW public.vw_host_concentration AS
WITH a AS (
    SELECT l.country, l.city, l.neighbourhood, l.room_type, l.license_status,
           l.availability_365, h.host_category
    FROM public.dim_listings l
    LEFT JOIN public.dim_hosts h
           ON h.country = l.country AND h.city = l.city AND h.host_id = l.host_id
    WHERE l.price IS NOT NULL
)
SELECT country,
       city,
       neighbourhood,
       count(*)                                                     AS active_listings,
       count(*) FILTER (WHERE host_category = 'Commercial')         AS commercial_listings,
       count(*) FILTER (WHERE host_category = 'Individual')         AS individual_listings,
       count(*) FILTER (WHERE host_category IS NULL)                AS unknown_host_category_listings,
       round(count(*) FILTER (WHERE host_category = 'Commercial')::numeric
             / nullif(count(*), 0), 4)                              AS commercial_host_ratio,
       count(*) FILTER (WHERE license_status = 'Licensed')          AS licensed_listings,
       count(*) FILTER (WHERE license_status = 'Unlicensed')        AS unlicensed_listings,
       count(*) FILTER (WHERE license_status = 'Exempt')            AS exempt_listings,
       count(*) FILTER (WHERE license_status IS NULL)               AS unknown_license_listings,
       count(*) FILTER (WHERE availability_365 > 180)               AS full_time_listings,
       round(count(*) FILTER (WHERE availability_365 > 180)::numeric
             / nullif(count(*), 0), 4)                              AS full_time_rental_share,
       count(*) FILTER (WHERE license_status = 'Unlicensed'
                          AND room_type = 'Entire home/apt'
                          AND availability_365 > 90)                AS unlicensed_entire_home_over_90
FROM a
GROUP BY country, city, neighbourhood
WITH DATA;

CREATE UNIQUE INDEX vw_host_concentration_grain_uix
    ON public.vw_host_concentration (country, city, neighbourhood) NULLS NOT DISTINCT;

COMMENT ON MATERIALIZED VIEW public.vw_host_concentration IS
    'Active listings per neighbourhood split by host category and license status, full-time share and unlicensed entire homes available more than 90 days.';


-- -----------------------------------------------------------------------------
-- vw_price_calendar: monthly calendar per (country, city, neighbourhood,
-- room_type, month) from fact_calendar_365. price_sum = avg_price *
-- priced_days lets Power BI compute weighted averages across groups.
-- -----------------------------------------------------------------------------
CREATE MATERIALIZED VIEW public.vw_price_calendar AS
SELECT country,
       city,
       neighbourhood,
       room_type,
       month,
       extract(year FROM month)::integer     AS year,
       extract(month FROM month)::integer    AS month_number,
       listing_count,
       priced_days,
       available_days,
       avg_price,
       availability_rate,
       avg_price * priced_days               AS price_sum
FROM public.fact_calendar_365
WITH DATA;

CREATE UNIQUE INDEX vw_price_calendar_grain_uix
    ON public.vw_price_calendar (country, city, neighbourhood, room_type, month);

COMMENT ON MATERIALIZED VIEW public.vw_price_calendar IS
    'Monthly listing count, priced and available days, mean price, availability rate and price_sum (for weighted averages) per neighbourhood and room type.';


-- -----------------------------------------------------------------------------
-- Read-only access for Power BI (template; no role is created here).
-- Replace <powerbi_reader> with an existing role, then run:
--
-- GRANT USAGE ON SCHEMA public TO <powerbi_reader>;
-- GRANT SELECT ON public.vw_listings, public.vw_kpi_summary,
--                 public.vw_neighbourhood_density, public.vw_host_concentration,
--                 public.vw_price_calendar TO <powerbi_reader>;
-- -----------------------------------------------------------------------------
