-- =============================================================================
-- TourisStay PostGIS schema (task B2)
--
-- Runs automatically when the datapath container starts with an empty pgdata
-- volume, and is safe to run again (every object uses IF NOT EXISTS).
-- It creates structure only: no data, no views (task B6), no users.
--
-- Fixed design decisions
--   * Every key is (country, city, <source id>); there are no surrogate keys.
--   * One snapshot per city (dim_cities.snapshot_date); no history tables.
--   * The star schema holds monthly calendar aggregates, not daily rows.
--   * Daily and row-level cleaned data lives in the staging schema.
--   * Unknown is NULL: CHECK constraints reject the text 'Unknown'.
--
-- Changes after the first start go in numbered files in
-- database_geo/migrations/, because this file only runs on an empty database.
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS postgis;
CREATE SCHEMA IF NOT EXISTS staging;


-- =============================================================================
-- Star schema (public)
-- =============================================================================

CREATE TABLE IF NOT EXISTS public.dim_cities (
    country         text NOT NULL,
    city            text NOT NULL,
    snapshot_date   date NOT NULL,
    CONSTRAINT dim_cities_pk PRIMARY KEY (country, city)
);

CREATE TABLE IF NOT EXISTS public.dim_hosts (
    country             text   NOT NULL,
    city                text   NOT NULL,
    host_id             bigint NOT NULL,
    host_listings_count integer,
    host_category       text,
    CONSTRAINT dim_hosts_pk PRIMARY KEY (country, city, host_id),
    CONSTRAINT dim_hosts_city_fk FOREIGN KEY (country, city)
        REFERENCES public.dim_cities (country, city),
    CONSTRAINT dim_hosts_category_chk
        CHECK (host_category IN ('Individual', 'Commercial')),
    CONSTRAINT dim_hosts_listings_count_chk CHECK (host_listings_count >= 0)
);

CREATE TABLE IF NOT EXISTS public.dim_neighbourhoods (
    country         text NOT NULL,
    city            text NOT NULL,
    neighbourhood   text NOT NULL,
    geom            geometry(MultiPolygon, 4326),
    area_m2         numeric,
    CONSTRAINT dim_neighbourhoods_pk PRIMARY KEY (country, city, neighbourhood),
    CONSTRAINT dim_neighbourhoods_city_fk FOREIGN KEY (country, city)
        REFERENCES public.dim_cities (country, city),
    CONSTRAINT dim_neighbourhoods_geom_range_chk CHECK (
        geom IS NULL OR (ST_XMin(geom) >= -180 AND ST_XMax(geom) <= 180
                         AND ST_YMin(geom) >= -90 AND ST_YMax(geom) <= 90)),
    CONSTRAINT dim_neighbourhoods_area_chk CHECK (area_m2 >= 0)
);

CREATE TABLE IF NOT EXISTS public.dim_listings (
    country         text   NOT NULL,
    city            text   NOT NULL,
    listing_id      bigint NOT NULL,
    host_id         bigint,
    neighbourhood   text,
    name            text,
    room_type       text,
    minimum_nights  integer,
    license_status  text,
    geom            geometry(Point, 4326),
    price           numeric,
    availability_365 integer,
    CONSTRAINT dim_listings_pk PRIMARY KEY (country, city, listing_id),
    CONSTRAINT dim_listings_host_fk FOREIGN KEY (country, city, host_id)
        REFERENCES public.dim_hosts (country, city, host_id),
    CONSTRAINT dim_listings_neighbourhood_fk FOREIGN KEY (country, city, neighbourhood)
        REFERENCES public.dim_neighbourhoods (country, city, neighbourhood),
    CONSTRAINT dim_listings_license_chk
        CHECK (license_status IN ('Licensed', 'Unlicensed', 'Exempt')),
    CONSTRAINT dim_listings_geom_range_chk CHECK (
        geom IS NULL OR (ST_X(geom) BETWEEN -180 AND 180
                         AND ST_Y(geom) BETWEEN -90 AND 90)),
    CONSTRAINT dim_listings_price_chk CHECK (price >= 0),
    CONSTRAINT dim_listings_minimum_nights_chk CHECK (minimum_nights >= 0),
    CONSTRAINT dim_listings_availability_365_chk
        CHECK (availability_365 BETWEEN 0 AND 365)
);

CREATE TABLE IF NOT EXISTS public.fact_calendar_365 (
    country             text    NOT NULL,
    city                text    NOT NULL,
    neighbourhood       text    NOT NULL,
    room_type           text    NOT NULL,
    month               date    NOT NULL,
    listing_count       integer NOT NULL,
    priced_days         integer NOT NULL,
    available_days      integer NOT NULL,
    avg_price           numeric,
    median_price        numeric,
    availability_rate   numeric,
    CONSTRAINT fact_calendar_365_pk
        PRIMARY KEY (country, city, neighbourhood, room_type, month),
    CONSTRAINT fact_calendar_365_neighbourhood_fk FOREIGN KEY (country, city, neighbourhood)
        REFERENCES public.dim_neighbourhoods (country, city, neighbourhood),
    CONSTRAINT fact_calendar_365_month_chk
        CHECK (month = date_trunc('month', month)::date),
    CONSTRAINT fact_calendar_365_counts_chk
        CHECK (listing_count >= 0 AND priced_days >= 0 AND available_days >= 0),
    CONSTRAINT fact_calendar_365_price_chk CHECK (avg_price > 0 AND median_price > 0),
    CONSTRAINT fact_calendar_365_rate_chk CHECK (availability_rate BETWEEN 0 AND 1)
);

-- Model outputs per listing, written by etl/load_metrics.py from
-- modeling/run_models.py. The model columns were added to existing databases
-- by migrations/003_add_metrics_columns.sql; keep both in sync.
CREATE TABLE IF NOT EXISTS public.fact_listing_metrics (
    country                  text   NOT NULL,
    city                     text   NOT NULL,
    listing_id               bigint NOT NULL,
    est_occupancy            numeric(5,4),
    est_booked_nights_month  numeric(6,2),
    revpal                   numeric(12,2),
    price_cluster            smallint,
    compliance_flag          boolean,
    computed_at              timestamptz,
    CONSTRAINT fact_listing_metrics_pk PRIMARY KEY (country, city, listing_id),
    CONSTRAINT fact_listing_metrics_est_occupancy_chk CHECK (est_occupancy BETWEEN 0 AND 1),
    CONSTRAINT fact_listing_metrics_est_booked_nights_chk CHECK (est_booked_nights_month BETWEEN 0 AND 30),
    CONSTRAINT fact_listing_metrics_revpal_chk CHECK (revpal >= 0),
    CONSTRAINT fact_listing_metrics_price_cluster_chk CHECK (price_cluster >= 0),
    CONSTRAINT fact_listing_metrics_listing_fk FOREIGN KEY (country, city, listing_id)
        REFERENCES public.dim_listings (country, city, listing_id)
);


-- =============================================================================
-- Staging schema: cleaned data exactly as written by clean.py (task A2) and
-- clean_calendar_365.py (task A4). Same column names and order as the parquet
-- files, no keys, no foreign keys, no checks, so any cleaned row loads as it is.
-- Generated from the parquet schemas; keep in sync if the cleaning changes.
-- =============================================================================

-- data/cleaned/listings.parquet
CREATE TABLE IF NOT EXISTS staging.listings (
    id                                           bigint,
    listing_url                                  text,
    scrape_id                                    text,
    last_scraped                                 text,
    source                                       text,
    name                                         text,
    description                                  text,
    neighborhood_overview                        text,
    picture_url                                  text,
    host_id                                      bigint,
    host_url                                     text,
    host_profile_id                              text,
    host_profile_url                             text,
    host_name                                    text,
    host_since                                   text,
    hosts_time_as_user_years                     text,
    hosts_time_as_user_months                    text,
    hosts_time_as_host_years                     text,
    hosts_time_as_host_months                    text,
    host_location                                text,
    host_about                                   text,
    host_response_time                           text,
    host_response_rate                           text,
    host_acceptance_rate                         text,
    host_is_superhost                            text,
    host_thumbnail_url                           text,
    host_picture_url                             text,
    host_neighbourhood                           text,
    host_listings_count_source                   text,
    host_total_listings_count                    text,
    host_verifications                           text,
    host_has_profile_pic                         text,
    host_identity_verified                       text,
    neighbourhood                                text,
    neighbourhood_cleansed                       text,
    neighbourhood_group_cleansed                 text,
    latitude                                     double precision,
    longitude                                    double precision,
    property_type                                text,
    room_type                                    text,
    accommodates                                 text,
    bathrooms                                    text,
    bathrooms_text                               text,
    bedrooms                                     text,
    beds                                         text,
    amenities                                    text,
    price                                        double precision,
    price_quote_checkin_date                     text,
    price_quote_checkout_date                    text,
    price_quote_total_price                      text,
    price_quote_price_per_night                  text,
    price_quote_raw                              text,
    minimum_nights                               bigint,
    maximum_nights                               text,
    minimum_minimum_nights                       text,
    maximum_minimum_nights                       text,
    minimum_maximum_nights                       text,
    maximum_maximum_nights                       text,
    minimum_nights_avg_ntm                       text,
    maximum_nights_avg_ntm                       text,
    calendar_updated                             text,
    has_availability                             text,
    availability_30                              text,
    availability_60                              text,
    availability_90                              text,
    availability_365                             text,
    calendar_last_scraped                        text,
    number_of_reviews                            bigint,
    number_of_reviews_ltm                        text,
    number_of_reviews_l30d                       text,
    availability_eoy                             text,
    number_of_reviews_ly                         text,
    estimated_occupancy_l365d                    text,
    estimated_revenue_l365d                      text,
    first_review                                 text,
    last_review                                  text,
    review_scores_rating                         text,
    review_scores_accuracy                       text,
    review_scores_cleanliness                    text,
    review_scores_checkin                        text,
    review_scores_communication                  text,
    review_scores_location                       text,
    review_scores_value                          text,
    license                                      text,
    license_source                               text,
    instant_bookable                             text,
    calculated_host_listings_count               text,
    calculated_host_listings_count_entire_homes  text,
    calculated_host_listings_count_private_rooms text,
    calculated_host_listings_count_shared_rooms  text,
    reviews_per_month                            double precision,
    country                                      text,
    city                                         text,
    host_listings_count                          bigint,
    host_category                                text
);

-- data/cleaned/reviews.parquet
CREATE TABLE IF NOT EXISTS staging.reviews (
    listing_id                                   bigint,
    id                                           bigint,
    date                                         date,
    reviewer_id                                  bigint,
    reviewer_name                                text,
    comments                                     text,
    country                                      text,
    city                                         text
);

-- data/cleaned/neighbourhoods.parquet. Unconstrained geometry (any type,
-- 2D or 3D) because some source polygons have Z values (Ghent, Bordeaux);
-- dim_neighbourhoods stores them as 2D MultiPolygon.
CREATE TABLE IF NOT EXISTS staging.neighbourhoods (
    neighbourhood                                text,
    neighbourhood_group                          text,
    geometry                                     geometry,
    country                                      text,
    city                                         text
);

-- data/cleaned/calendar_365.parquet (daily rows with the A4 flag columns)
CREATE TABLE IF NOT EXISTS staging.calendar_365 (
    listing_id                                   bigint,
    date                                         date,
    available                                    boolean,
    minimum_nights                               bigint,
    maximum_nights                               bigint,
    price                                        double precision,
    adjusted_price                               double precision,
    country                                      text,
    city                                         text,
    out_of_window                                boolean,
    incomplete_calendar                          boolean,
    is_gap_filled                                boolean,
    price_missing_when_available                 boolean,
    price_invalid                                boolean,
    price_outlier                                boolean,
    price_adjustment_large                       boolean,
    unavailable_with_price                       boolean,
    min_nights_applies                           boolean
);


-- =============================================================================
-- Indexes
-- =============================================================================

-- GiST on every geometry column.
CREATE INDEX IF NOT EXISTS dim_neighbourhoods_geom_gix
    ON public.dim_neighbourhoods USING gist (geom);
CREATE INDEX IF NOT EXISTS dim_listings_geom_gix
    ON public.dim_listings USING gist (geom);
CREATE INDEX IF NOT EXISTS staging_neighbourhoods_geometry_gix
    ON staging.neighbourhoods USING gist (geometry);

-- B-tree on foreign keys that are not a primary key prefix. The other foreign
-- keys (dim_hosts, dim_neighbourhoods, fact_calendar_365, fact_listing_metrics)
-- are already covered by their primary key index.
CREATE INDEX IF NOT EXISTS dim_listings_host_fk_idx
    ON public.dim_listings (country, city, host_id);
CREATE INDEX IF NOT EXISTS dim_listings_neighbourhood_fk_idx
    ON public.dim_listings (country, city, neighbourhood);

CREATE INDEX IF NOT EXISTS staging_calendar_365_listing_date_idx
    ON staging.calendar_365 (country, city, listing_id, date);


-- =============================================================================
-- Comments
-- =============================================================================

COMMENT ON TABLE public.dim_cities IS
    'One row per city with its Inside Airbnb snapshot date; filled by task B4.';
COMMENT ON TABLE public.dim_hosts IS
    'One row per host per city with listing count and Individual/Commercial category; filled by task B4.';
COMMENT ON TABLE public.dim_neighbourhoods IS
    'Neighbourhood polygons per city (2D MultiPolygon, EPSG:4326); filled by task B4 with area_m2 from task B3.';
COMMENT ON TABLE public.dim_listings IS
    'One row per listing per city with host, neighbourhood, room type, license status, location and price; filled by task B4.';
COMMENT ON TABLE public.fact_calendar_365 IS
    'Monthly calendar aggregates per city, neighbourhood and room type (no daily rows); filled by task B5.';
COMMENT ON TABLE public.fact_listing_metrics IS
    'Per-listing model outputs: estimated occupancy, booked nights, RevPAL, per-city price cluster and compliance flag; filled by etl/load_metrics.py.';
COMMENT ON TABLE staging.listings IS
    'Cleaned listings as in data/cleaned/listings.parquet (task A2), loaded by task B4; for debugging only, not copied to the cloud database.';
COMMENT ON TABLE staging.reviews IS
    'Cleaned reviews as in data/cleaned/reviews.parquet (task A2), loaded by task B4; for debugging only, not copied to the cloud database.';
COMMENT ON TABLE staging.neighbourhoods IS
    'Cleaned neighbourhoods as in data/cleaned/neighbourhoods.parquet (task A2), loaded by task B4; for debugging only, not copied to the cloud database.';
COMMENT ON TABLE staging.calendar_365 IS
    'Daily calendar rows with flag columns as in data/cleaned/calendar_365.parquet (task A4), loaded by task B4; for debugging only, not copied to the cloud database.';

COMMENT ON COLUMN public.dim_neighbourhoods.area_m2 IS
    'Land area of the neighbourhood in square metres (task B3); NULL when no land is left or before B3 has run.';
COMMENT ON COLUMN public.dim_listings.availability_365 IS
    'Days available in the next 365 days (0-365) from the listings file; NULL if missing or invalid.';
COMMENT ON COLUMN public.fact_calendar_365.month IS
    'First day of the month.';
COMMENT ON COLUMN public.fact_calendar_365.avg_price IS
    'Average price over priced days only; NULL when the month has no priced days.';
COMMENT ON COLUMN public.fact_calendar_365.median_price IS
    'Median price over priced days only; NULL when the month has no priced days.';
COMMENT ON COLUMN public.fact_calendar_365.availability_rate IS
    'available_days divided by the number of calendar days, between 0 and 1.';
COMMENT ON COLUMN public.fact_listing_metrics.est_occupancy IS
    'Estimated occupancy, San Francisco model: reviews_per_month / 0.50 * 3 nights / 30 days, capped at 1. NULL when reviews_per_month is missing.';
COMMENT ON COLUMN public.fact_listing_metrics.est_booked_nights_month IS
    'est_occupancy * 30: estimated booked nights in a 30-day month.';
COMMENT ON COLUMN public.fact_listing_metrics.revpal IS
    'Estimated gross revenue per listing for a 30-day month: est_occupancy * 30 * price, in the city''s local currency (not converted).';
COMMENT ON COLUMN public.fact_listing_metrics.price_cluster IS
    'K-Means price tier within the city (0 = cheapest); not comparable across cities. NULL for cities with fewer than 50 priced listings.';
COMMENT ON COLUMN public.fact_listing_metrics.compliance_flag IS
    'TRUE = unlicensed entire home available more than 90 days a year; FALSE = license known and not flagged; NULL = license unknown or the answer depends on a missing value.';
COMMENT ON COLUMN public.fact_listing_metrics.computed_at IS
    'UTC time of the run_models.py run that produced the row.';
