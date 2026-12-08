-- 001: dim_neighbourhoods stores area in square metres (area_m2), as produced
-- by task B3 and loaded by task B4. Databases created from the first version
-- of init.sql have area_km2 instead. Safe to run more than once, and a no-op on
-- databases created from the current init.sql.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_schema = 'public' AND table_name = 'dim_neighbourhoods'
                 AND column_name = 'area_km2')
       AND NOT EXISTS (SELECT 1 FROM information_schema.columns
                       WHERE table_schema = 'public' AND table_name = 'dim_neighbourhoods'
                         AND column_name = 'area_m2') THEN
        -- The CHECK constraint follows the renamed column automatically.
        -- Existing values are km2; convert them so the unit matches the name.
        ALTER TABLE public.dim_neighbourhoods RENAME COLUMN area_km2 TO area_m2;
        UPDATE public.dim_neighbourhoods SET area_m2 = area_m2 * 1000000
        WHERE area_m2 IS NOT NULL;
    END IF;
END
$$;

COMMENT ON TABLE public.dim_neighbourhoods IS
    'Neighbourhood polygons per city (2D MultiPolygon, EPSG:4326); filled by task B4 with area_m2 from task B3.';
COMMENT ON COLUMN public.dim_neighbourhoods.area_m2 IS
    'Land area of the neighbourhood in square metres (task B3); NULL when no land is left or before B3 has run.';
