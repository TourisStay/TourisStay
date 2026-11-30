-- 002: dim_listings.availability_365 (days available in the next 365, 0-365),
-- loaded by etl/load.py and used by the Power BI views (task B6).
-- Safe to run more than once.
ALTER TABLE public.dim_listings ADD COLUMN IF NOT EXISTS availability_365 integer;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'dim_listings_availability_365_chk'
                     AND conrelid = 'public.dim_listings'::regclass) THEN
        ALTER TABLE public.dim_listings ADD CONSTRAINT dim_listings_availability_365_chk
            CHECK (availability_365 BETWEEN 0 AND 365);
    END IF;
END
$$;

COMMENT ON COLUMN public.dim_listings.availability_365 IS
    'Days available in the next 365 days (0-365) from the listings file; NULL if missing or invalid.';
