-- 003: model columns of public.fact_listing_metrics (est_occupancy, booked
-- nights, RevPAL, price cluster, compliance flag, computed_at).
-- Filled by etl/load_metrics.py from modeling/run_models.py. Safe to run again.
-- init.sql already has these columns for fresh databases.

ALTER TABLE public.fact_listing_metrics
    ADD COLUMN IF NOT EXISTS est_occupancy            numeric(5,4),
    ADD COLUMN IF NOT EXISTS est_booked_nights_month  numeric(6,2),
    ADD COLUMN IF NOT EXISTS revpal                   numeric(12,2),
    ADD COLUMN IF NOT EXISTS price_cluster            smallint,
    ADD COLUMN IF NOT EXISTS compliance_flag          boolean,
    ADD COLUMN IF NOT EXISTS computed_at              timestamptz;

DO $$
DECLARE
    c record;
BEGIN
    FOR c IN SELECT * FROM (VALUES
        ('fact_listing_metrics_est_occupancy_chk',      'CHECK (est_occupancy BETWEEN 0 AND 1)'),
        ('fact_listing_metrics_est_booked_nights_chk',  'CHECK (est_booked_nights_month BETWEEN 0 AND 30)'),
        ('fact_listing_metrics_revpal_chk',             'CHECK (revpal >= 0)'),
        ('fact_listing_metrics_price_cluster_chk',      'CHECK (price_cluster >= 0)')
    ) AS v(name, def)
    LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_constraint
                       WHERE conname = c.name AND conrelid = 'public.fact_listing_metrics'::regclass) THEN
            EXECUTE format('ALTER TABLE public.fact_listing_metrics ADD CONSTRAINT %I %s', c.name, c.def);
        END IF;
    END LOOP;
END $$;

COMMENT ON TABLE public.fact_listing_metrics IS
    'Per-listing model outputs: estimated occupancy, booked nights, RevPAL, per-city price cluster and compliance flag; filled by etl/load_metrics.py.';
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
