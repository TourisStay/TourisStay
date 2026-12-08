-- Builds <dump>.manifest.json for scripts/export_dump.sh and export_dump.ps1.
-- Read-only. Fed to psql on stdin with these variables set by the script:
--   created_at, dump_file, dump_size, sha256, image
-- Row counts cover every table in public (except PostGIS's spatial_ref_sys)
-- and every materialized view in public.
\set ON_ERROR_STOP on
\pset format unaligned
\pset tuples_only on
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
WITH rels AS (
    SELECT c.relname, CASE c.relkind WHEN 'm' THEN 'materialized_views' ELSE 'tables' END AS kind
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p', 'm') AND c.relname <> 'spatial_ref_sys'
),
counts AS (
    SELECT kind, relname,
           (xpath('/row/n/text()',
                  query_to_xml(format('SELECT count(*) AS n FROM public.%I', relname), false, true, '')
           ))[1]::text::bigint AS n
    FROM rels
),
fields(ord, k, v) AS (VALUES
    (1, 'created_at',        to_json(:'created_at'::text)),
    (2, 'dump_file',         to_json(:'dump_file'::text)),
    (3, 'dump_size_bytes',   to_json(:'dump_size'::bigint)),
    (4, 'sha256',            to_json(:'sha256'::text)),
    (5, 'format',            to_json('pg_dump custom format (-Fc --no-owner --exclude-schema=staging)'::text)),
    (6, 'postgres_version',  to_json(current_setting('server_version'))),
    (7, 'postgis_version',   to_json((SELECT extversion FROM pg_extension WHERE extname = 'postgis'))),
    (8, 'image',             to_json(:'image'::text)),
    (9, 'database',          to_json(current_database())),
    (10, 'row_counts_tables',
         (SELECT coalesce(json_object_agg(relname, n ORDER BY relname), '{}') FROM counts WHERE kind = 'tables')),
    (11, 'row_counts_materialized_views',
         (SELECT coalesce(json_object_agg(relname, n ORDER BY relname), '{}') FROM counts WHERE kind = 'materialized_views')),
    (12, 'snapshot_dates',
         (SELECT coalesce(json_object_agg(country || '/' || city, snapshot_date ORDER BY country, city), '{}')
          FROM public.dim_cities)),
    (13, 'note', to_json('The staging schema is not included. After a restore it is missing (or empty), so fact_calendar_365 cannot be rebuilt with aggregate_calendar.py from a restored database.'::text))
)
SELECT '{' || E'\n  ' || string_agg(format('%s: %s', to_json(k), v), E',\n  ' ORDER BY ord) || E'\n}'
FROM fields;
COMMIT;
