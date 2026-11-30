# Database migrations

`database_geo/init.sql` runs only when the `datapath` container starts with an
empty `pgdata` volume. Every schema change after that goes here, as a numbered
SQL file, applied in order:

```
001_rename_area_km2_to_area_m2.sql
002_add_availability_365.sql
003_add_metrics_columns.sql
004_...
```

- Make each file safe to run again, for example
  `ALTER TABLE public.fact_listing_metrics ADD COLUMN IF NOT EXISTS ...`.
- The model columns of `public.fact_listing_metrics` are added here by the
  Data Scientist; `init.sql` creates only its key.

Apply a migration to the running database:

```
docker exec -i datapath psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 < database_geo/migrations/003_add_metrics_columns.sql
```
