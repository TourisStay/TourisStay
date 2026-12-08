"""Refresh the Power BI materialized views (created by database_geo/views.sql).

Each view is refreshed with REFRESH MATERIALIZED VIEW CONCURRENTLY, which keeps
the view readable during the refresh. If that is not possible (for example the
view has never been populated), a plain REFRESH is used instead, and the log
says which one ran. A failing view does not stop the others; the run then
exits non-zero and lists the failures.

Environment: DATABASE_URL.
"""

from __future__ import annotations

import sys
import time

import psycopg2

from load import LoadError, connect

# Dependency order. The views read only base tables, so no view depends on
# another; keep this order if that changes.
VIEWS = [
    "public.vw_listings",
    "public.vw_kpi_summary",
    "public.vw_neighbourhood_density",
    "public.vw_host_concentration",
    "public.vw_price_calendar",
    "public.vw_listing_metrics",
    "public.vw_metrics_summary",
    "public.vw_cluster_summary",
    "public.vw_seasonality",
]


def refresh(cur, view: str) -> str:
    try:
        cur.execute(f"REFRESH MATERIALIZED VIEW CONCURRENTLY {view}")
        return "concurrent"
    except psycopg2.errors.FeatureNotSupported as e:
        # Not populated yet, or no usable unique index.
        print(f"        concurrent refresh not possible ({str(e).strip()}); "
              "using a plain refresh", flush=True)
        cur.execute(f"REFRESH MATERIALIZED VIEW {view}")
        return "plain"


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    try:
        conn = connect()
    except LoadError as e:
        print(f"ERROR {e}", file=sys.stderr)
        return 1
    conn.autocommit = True       # each REFRESH commits on its own
    failures: dict[str, str] = {}
    total = time.monotonic()
    try:
        with conn.cursor() as cur:
            for view in VIEWS:
                t0 = time.monotonic()
                try:
                    method = refresh(cur, view)
                    cur.execute(f"SELECT count(*) FROM {view}")
                    rows = cur.fetchone()[0]
                except psycopg2.Error as e:
                    failures[view] = f"{type(e).__name__}: {str(e).strip()}"
                    print(f"FAILED  {view}: {failures[view]}", flush=True)
                    continue
                print(f"refreshed {view:<34} {rows:>10,} rows  {method:<10} "
                      f"{time.monotonic() - t0:6.1f} s", flush=True)
    finally:
        conn.close()
    print(f"done in {time.monotonic() - total:.1f} s")
    if failures:
        print("ERROR failed views: " + ", ".join(failures), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
