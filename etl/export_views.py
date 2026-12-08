"""Export the Power BI materialized views to CSV for teammates.

    docker compose run --rm etl-pipeline python export_views.py [--views a,b] [--allow-stale]

Writes  <DATA_DIR>/exports/views/<view>.csv
        <DATA_DIR>/exports/views/export_manifest.json

CSV format: UTF-8 (no BOM), header row, column names as in the view, dates as
YYYY-MM-DD, numbers without thousands separators, booleans as true/false, NULL
as an empty field, fields with commas, quotes or line breaks quoted. Rows are
streamed with COPY ... TO STDOUT, so a view never has to fit in memory, and the
geojson column is written in full.

Before exporting, every view must exist and be populated, and the views must
not be stale: vw_listings and vw_listing_metrics must have as many rows as
dim_listings, and vw_price_calendar as many as fact_calendar_365. Otherwise the run stops with
"refresh needed" unless --allow-stale is passed.

Read-only: runs in a READ ONLY, REPEATABLE READ transaction, so every file and
row count comes from the same snapshot.

Environment: DATABASE_URL, DATA_DIR (default ./data).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2 import sql

from ingest import data_dir
from load import LoadError, connect

VIEWS = [
    "vw_listings",
    "vw_kpi_summary",
    "vw_neighbourhood_density",
    "vw_host_concentration",
    "vw_price_calendar",
    "vw_listing_metrics",
    "vw_metrics_summary",
    "vw_cluster_summary",
    "vw_seasonality",
]
# (view, base table it must match row for row)
STALENESS_CHECKS = [("vw_listings", "dim_listings"), ("vw_listing_metrics", "dim_listings"),
                    ("vw_price_calendar", "fact_calendar_365")]
REFRESH_HINT = "docker compose run --rm etl-pipeline python refresh_views.py"


class ExportError(Exception):
    pass


class HashingWriter:
    """File wrapper that hashes and counts the bytes COPY writes."""

    def __init__(self, f):
        self.f = f
        self.sha = hashlib.sha256()
        self.size = 0

    def write(self, data):
        if isinstance(data, str):
            data = data.encode("utf-8")
        self.f.write(data)
        self.sha.update(data)
        self.size += len(data)
        return len(data)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--views", help="comma-separated subset of: " + ",".join(VIEWS))
    p.add_argument("--allow-stale", action="store_true",
                   help="export even if the views do not match the base tables")
    a = p.parse_args()
    if a.views:
        wanted = [v.strip() for v in a.views.split(",") if v.strip()]
        unknown = [v for v in wanted if v not in VIEWS]
        if unknown:
            p.error(f"unknown view(s): {', '.join(unknown)}; choose from {', '.join(VIEWS)}")
        a.views = [v for v in VIEWS if v in wanted]       # keep the canonical order
    else:
        a.views = list(VIEWS)
    return a


def count(cur, table: str) -> int:
    cur.execute(sql.SQL("SELECT count(*) FROM public.{}").format(sql.Identifier(table)))
    return cur.fetchone()[0]


def check_views(cur, allow_stale: bool) -> list[str]:
    """Return warnings; raise ExportError if the export must stop."""
    cur.execute("SELECT matviewname, ispopulated FROM pg_matviews WHERE schemaname = 'public'")
    state = dict(cur.fetchall())
    missing = [v for v in VIEWS if v not in state]
    if missing:
        raise ExportError(f"materialized view(s) missing: {', '.join(missing)}. "
                          "Apply database_geo/views.sql first.")
    unpopulated = [v for v in VIEWS if not state[v]]
    if unpopulated:
        raise ExportError(f"refresh needed: not populated: {', '.join(unpopulated)}. "
                          f"Run: {REFRESH_HINT}")
    stale = []
    for view, table in STALENESS_CHECKS:
        nv, nt = count(cur, view), count(cur, table)
        if nv != nt:
            stale.append(f"{view} has {nv:,} rows but {table} has {nt:,}")
    if stale and not allow_stale:
        raise ExportError("refresh needed: " + "; ".join(stale) + f". Run: {REFRESH_HINT} "
                          "(or pass --allow-stale to export anyway)")
    return [f"stale (exported anyway with --allow-stale): {s}" for s in stale]


def view_columns(cur, view: str) -> list[tuple[str, str]]:
    cur.execute("""SELECT a.attname, format_type(a.atttypid, a.atttypmod)
                   FROM pg_attribute a
                   WHERE a.attrelid = %s::regclass AND a.attnum > 0 AND NOT a.attisdropped
                   ORDER BY a.attnum""", (f"public.{view}",))
    return cur.fetchall()


def select_list(columns: list[tuple[str, str]]) -> sql.Composable:
    parts = []
    for name, typ in columns:
        col = sql.Identifier(name)
        if typ == "boolean":
            # COPY writes t/f; true/false is what Power BI recognises.
            parts.append(sql.SQL("CASE WHEN {c} THEN 'true' WHEN NOT {c} THEN 'false' END AS {c}")
                         .format(c=col))
        else:
            parts.append(col)
    return sql.SQL(", ").join(parts)


def export_view(cur, view: str, out_dir) -> dict:
    columns = view_columns(cur, view)
    rows_expected = count(cur, view)
    query = sql.SQL("COPY (SELECT {cols} FROM public.{v}) TO STDOUT "
                    "WITH (FORMAT csv, HEADER true, NULL '', ENCODING 'UTF8')").format(
        cols=select_list(columns), v=sql.Identifier(view))
    final = out_dir / f"{view}.csv"
    tmp = out_dir / f".{view}.csv.part"
    t0 = time.monotonic()
    try:
        with open(tmp, "wb") as f:
            w = HashingWriter(f)
            cur.copy_expert(query.as_string(cur.connection), w, size=1 << 20)
        rows = cur.rowcount
        if rows != rows_expected:
            raise ExportError(f"{view}: COPY wrote {rows:,} rows but the view has {rows_expected:,}")
        os.replace(tmp, final)
    finally:
        if tmp.exists():
            tmp.unlink()
    return {
        "file": final.name,
        "rows": rows,
        "columns": [{"name": n, "type": t} for n, t in columns],
        "size_bytes": w.size,
        "sha256": w.sha.hexdigest(),
        "exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "seconds": round(time.monotonic() - t0, 1),
    }


def snapshot_dates(cur) -> dict[str, str]:
    cur.execute("SELECT country, city, snapshot_date FROM public.dim_cities ORDER BY country, city")
    return {f"{c}/{city}": d.isoformat() for c, city, d in cur.fetchall()}


def write_manifest(out_dir, entries: list[dict], snapshots: dict, warnings: list[str]) -> None:
    path = out_dir / "export_manifest.json"
    files = {}
    if path.exists():                       # keep entries of views not exported this run
        try:
            files = {e["file"]: e for e in json.loads(path.read_text(encoding="utf-8")).get("files", [])}
        except (ValueError, KeyError, TypeError):
            files = {}
    for e in entries:
        files[e["file"]] = {k: v for k, v in e.items() if k != "seconds"}
    manifest = {
        "written_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "csv_format": "UTF-8, header row, comma separated, NULL as empty field, dates YYYY-MM-DD, "
                      "booleans true/false, RFC 4180 quoting",
        "warnings": warnings,
        "snapshot_dates": snapshots,
        "files": [files[f"{v}.csv"] for v in VIEWS if f"{v}.csv" in files],
    }
    tmp = path.with_suffix(".json.part")
    tmp.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    args = parse_args()
    out_dir = data_dir() / "exports" / "views"
    try:
        conn = connect()
    except LoadError as e:
        print(f"ERROR {e}", file=sys.stderr)
        return 1
    try:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
        with conn.cursor() as cur:
            cur.execute("SET DateStyle = 'ISO, YMD'; SET client_encoding = 'UTF8'; "
                        "SET extra_float_digits = 1")
            warnings = check_views(cur, args.allow_stale)
            for w in warnings:
                print(f"WARNING {w}")
            out_dir.mkdir(parents=True, exist_ok=True)
            snapshots = snapshot_dates(cur)
            entries = []
            for view in args.views:
                e = export_view(cur, view, out_dir)
                entries.append(e)
                print(f"exported {view:<26} {e['rows']:>10,} rows  {e['size_bytes']:>14,} bytes  "
                      f"{e['seconds']:6.1f} s")
        conn.rollback()
        write_manifest(out_dir, entries, snapshots, warnings)
    except ExportError as e:
        print(f"ERROR {e}", file=sys.stderr)
        return 1
    except psycopg2.Error as e:
        print(f"ERROR {type(e).__name__}: {str(e).strip()}", file=sys.stderr)
        return 1
    finally:
        conn.close()
    print(f"files in {out_dir} (manifest: export_manifest.json)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
