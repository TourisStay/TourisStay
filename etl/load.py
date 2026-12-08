"""Load the cleaned data into the PostGIS star schema and staging tables.

Reads   <DATA_DIR>/cleaned/listings.parquet, reviews.parquet, calendar_365.parquet,
        neighbourhoods.parquet, neighbourhood_areas.parquet
        <DATA_DIR>/snapshot_dates.csv (optional fallback for snapshot dates)
Writes  dim_cities, dim_neighbourhoods, dim_hosts, dim_listings (upsert)
        staging.listings, staging.reviews, staging.neighbourhoods,
        staging.calendar_365 (replace the loaded cities)
        <DATA_DIR>/cleaned/load_report.json and load_report.md

Connects through DATABASE_URL. Never touches fact_calendar_365 (task B5) or
fact_listing_metrics (owned by the Data Scientist). Every table loads in its
own transaction; on any error that table is rolled back and the run stops.
"""

from __future__ import annotations

import csv
import io
import json
import math
import os
import sys
import time
from collections import Counter
from pathlib import Path

import geopandas as gpd
import pandas as pd
import psycopg2
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import shapely
from psycopg2.extras import execute_values
from sqlalchemy.engine import make_url

from ingest import data_dir

# ---------------------------------------------------------------------------
# Source -> target column mapping. A renamed column in the cleaning step needs
# only a change here. country and city are always taken as they are.
# ---------------------------------------------------------------------------
SOURCE_COLUMNS = {
    "dim_cities": {                       # from listings.parquet
        "snapshot_date": "last_scraped",
    },
    "dim_neighbourhoods": {               # from neighbourhood_areas.parquet
        "neighbourhood": "neighbourhood",
        "geom": "geom",
        "area_m2": "area_m2",
    },
    "dim_hosts": {                        # from listings.parquet
        "host_id": "host_id",
        "host_listings_count": "host_listings_count",
        "host_category": "host_category",
    },
    "dim_listings": {                     # from listings.parquet
        "listing_id": "id",
        "host_id": "host_id",
        "neighbourhood": "neighbourhood_cleansed",
        "name": "name",
        "room_type": "room_type",
        "minimum_nights": "minimum_nights",
        "license_status": "license",      # the category column produced by A2
        "price": "price",
        "availability_365": "availability_365",   # integer 0-365, else NULL
        "longitude": "longitude",         # -> geom
        "latitude": "latitude",           # -> geom
    },
}
STAGING_SOURCES = {                       # staging table -> cleaned parquet file
    "listings": "listings.parquet",
    "reviews": "reviews.parquet",
    "neighbourhoods": "neighbourhoods.parquet",
    "calendar_365": "calendar_365.parquet",
}
STAGING_GEOMETRY = {"neighbourhoods": "geometry"}   # WKB columns -> hex EWKB

REQUIRED_TABLES = ["public.dim_cities", "public.dim_hosts", "public.dim_neighbourhoods",
                   "public.dim_listings"] + [f"staging.{t}" for t in STAGING_SOURCES]
REQUIRED_COLUMNS = {"public.dim_neighbourhoods": ["area_m2"]}

UNKNOWN = "unknown"
BATCH_ROWS = 5_000
COPY_BATCH_ROWS = 200_000
CONNECT_TIMEOUT_S = 60


class LoadError(Exception):
    pass


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------

def connect():
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise LoadError("DATABASE_URL is not set")
    u = make_url(url)
    kwargs = dict(host=u.host, port=u.port or 5432, dbname=u.database, user=u.username,
                  password=u.password, connect_timeout=5)
    deadline = time.monotonic() + CONNECT_TIMEOUT_S
    while True:
        try:
            conn = psycopg2.connect(**kwargs)
            conn.autocommit = False
            return conn
        except psycopg2.OperationalError as e:
            if time.monotonic() >= deadline:
                raise LoadError(f"database at {u.host}:{u.port or 5432} did not accept "
                                f"connections within {CONNECT_TIMEOUT_S} s: "
                                f"{str(e).strip()}") from e
            time.sleep(2)


def check_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("""SELECT table_schema || '.' || table_name
                       FROM information_schema.tables
                       WHERE table_schema IN ('public', 'staging')""")
        have = {r[0] for r in cur.fetchall()}
        missing = [t for t in REQUIRED_TABLES if t not in have]
        for table, cols in REQUIRED_COLUMNS.items():
            if table in have:
                schema, name = table.split(".")
                cur.execute("""SELECT column_name FROM information_schema.columns
                               WHERE table_schema = %s AND table_name = %s""", (schema, name))
                present = {r[0] for r in cur.fetchall()}
                missing += [f"{table}.{c}" for c in cols if c not in present]
    conn.rollback()
    if missing:
        raise LoadError("the database schema is incomplete; missing: " + ", ".join(missing)
                        + ". Apply database_geo/init.sql (and any migrations in "
                          "database_geo/migrations/) first. Nothing was loaded.")


def table_columns(conn, schema: str, table: str) -> list[str]:
    with conn.cursor() as cur:
        cur.execute("""SELECT column_name FROM information_schema.columns
                       WHERE table_schema = %s AND table_name = %s
                       ORDER BY ordinal_position""", (schema, table))
        return [r[0] for r in cur.fetchall()]


def upsert(conn, table: str, columns: list[str], key: list[str], rows: list[tuple],
           template: str | None = None) -> tuple[int, int]:
    """INSERT ... ON CONFLICT (key) DO UPDATE. Returns (inserted, updated)."""
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c not in key)
    sql = (f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s "
           f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {updates} "
           f"RETURNING (xmax = 0)")
    inserted = updated = 0
    with conn.cursor() as cur:
        for i in range(0, len(rows), BATCH_ROWS):
            res = execute_values(cur, sql, rows[i:i + BATCH_ROWS], template=template,
                                 page_size=BATCH_ROWS, fetch=True)
            ins = sum(1 for (r,) in res if r)
            inserted += ins
            updated += len(res) - ins
    return inserted, updated


# ---------------------------------------------------------------------------
# Value helpers
# ---------------------------------------------------------------------------

def py(v):
    """Python value with NaN / NaT / pd.NA / empty string as None."""
    if v is None or v is pd.NA or v is pd.NaT:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, str) and v.strip() == "":
        return None
    if hasattr(v, "item"):          # numpy scalar
        return py(v.item())
    return v


def hex_ewkb(geom) -> str | None:
    if geom is None or geom.is_empty:
        return None
    return shapely.to_wkb(shapely.set_srid(geom, 4326), hex=True, include_srid=True)


def require_columns(df_cols, mapping: dict, source: str) -> None:
    missing = [s for s in mapping.values() if s not in df_cols]
    if missing:
        raise LoadError(f"{source} has no column(s) {missing}; update SOURCE_COLUMNS in "
                        "etl/load.py if the cleaning step renamed them")


def unknown_to_null(df: pd.DataFrame, cols: list[str]) -> dict[str, int]:
    """Replace the text Unknown (any case, trimmed) with NULL; return counts."""
    counts = {}
    for c in cols:
        # object (pandas 2) or the str / string dtype (pandas 3).
        if c in df and (df[c].dtype == object or pd.api.types.is_string_dtype(df[c])):
            m = df[c].astype("string").str.strip().str.lower().eq(UNKNOWN).fillna(False)
            counts[c] = int(m.sum())
            df.loc[m, c] = None
    return counts


def per_city(df: pd.DataFrame) -> dict[str, int]:
    return {f"{k[0]}/{k[1]}": int(v) for k, v in
            df.groupby(["country", "city"], sort=True).size().items()}


# ---------------------------------------------------------------------------
# Dimension loads
# ---------------------------------------------------------------------------

def load_dim_cities(conn, listings: pd.DataFrame, base: Path) -> dict:
    col = SOURCE_COLUMNS["dim_cities"]["snapshot_date"]
    parsed = pd.to_datetime(listings[col], format="%Y-%m-%d", errors="coerce")
    latest = parsed.groupby([listings["country"], listings["city"]]).max()

    fallback: dict[tuple, str] = {}
    fb_path = base / "snapshot_dates.csv"
    if fb_path.is_file():
        with open(fb_path, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                fallback[(r["country"], r["city"])] = r["snapshot_date"]

    rows, sources, missing = [], {}, []
    for (country, city), d in latest.items():
        label = f"{country}/{city}"
        if pd.notna(d):
            rows.append((country, city, d.date()))
            sources[label] = {"snapshot_date": d.date().isoformat(), "source": f"listings.{col}"}
        elif (country, city) in fallback:
            fd = pd.to_datetime(fallback[(country, city)], errors="coerce")
            if pd.isna(fd):
                missing.append(f"{label} (unparseable date in snapshot_dates.csv)")
                continue
            rows.append((country, city, fd.date()))
            sources[label] = {"snapshot_date": fd.date().isoformat(),
                              "source": "snapshot_dates.csv"}
        else:
            missing.append(label)
    if missing:
        raise LoadError("no snapshot date for: " + ", ".join(missing) + f". Add them to "
                        f"{fb_path} (columns country, city, snapshot_date).")
    ins, upd = upsert(conn, "public.dim_cities", ["country", "city", "snapshot_date"],
                      ["country", "city"], rows)
    return {"rows_read": len(rows), "inserted": ins, "updated": upd, "skipped": {},
            "per_city": {k: 1 for k in sources}, "snapshot_dates": sources}


def load_dim_neighbourhoods(conn, areas: gpd.GeoDataFrame) -> tuple[dict, set]:
    m = SOURCE_COLUMNS["dim_neighbourhoods"]
    df = areas.rename(columns={v: k for k, v in m.items()})
    null_name = df["neighbourhood"].isna() | df["neighbourhood"].astype("string").str.strip().eq("")
    skipped_rows = df.loc[null_name, ["country", "city"]]
    df = df.loc[~null_name]
    rows = [(r.country, r.city, r.neighbourhood, hex_ewkb(r.geom), py(r.area_m2))
            for r in df.itertuples(index=False)]
    ins, upd = upsert(conn, "public.dim_neighbourhoods",
                      ["country", "city", "neighbourhood", "geom", "area_m2"],
                      ["country", "city", "neighbourhood"], rows,
                      template="(%s, %s, %s, %s::geometry, %s)")
    skipped = {}
    if len(skipped_rows):
        skipped["neighbourhood name is NULL (dim_neighbourhoods requires a name)"] = {
            "count": len(skipped_rows), "cities": per_city(skipped_rows)}
    known = set(zip(df["country"], df["city"], df["neighbourhood"]))
    info = {"rows_read": len(areas), "inserted": ins, "updated": upd, "skipped": skipped,
            "per_city": per_city(df),
            "null_geometry": int(df["geom"].isna().sum()),
            "null_area_m2": int(df["area_m2"].isna().sum())}
    return info, known


def load_dim_hosts(conn, listings: pd.DataFrame) -> dict:
    m = SOURCE_COLUMNS["dim_hosts"]
    df = listings[["country", "city"] + list(m.values())].rename(
        columns={v: k for k, v in m.items()})
    no_host = df["host_id"].isna()
    df = df.loc[~no_host].copy()
    unknown = unknown_to_null(df, ["host_category"])
    n_listing_rows = len(df)
    conflicts = df.groupby(["country", "city", "host_id"]).agg(
        n_count=("host_listings_count", "nunique"), n_cat=("host_category", "nunique"))
    n_conflict = int(((conflicts["n_count"] > 1) | (conflicts["n_cat"] > 1)).sum())
    df = df.drop_duplicates(["country", "city", "host_id"], keep="first")
    rows = [(r.country, r.city, int(r.host_id), py(r.host_listings_count), py(r.host_category))
            for r in df.itertuples(index=False)]
    ins, upd = upsert(conn, "public.dim_hosts",
                      ["country", "city", "host_id", "host_listings_count", "host_category"],
                      ["country", "city", "host_id"], rows)
    skipped = {}
    if no_host.any():
        skipped["listing has no host_id"] = int(no_host.sum())
    info = {"rows_read": n_listing_rows + int(no_host.sum()), "distinct_hosts": len(rows),
            "inserted": ins, "updated": upd, "skipped": skipped, "per_city": per_city(df),
            "unknown_to_null": unknown}
    if n_conflict:
        info["hosts_with_conflicting_values"] = n_conflict
    return info


def to_availability_365(s: pd.Series) -> tuple[pd.Series, dict]:
    """Integer 0-365, else NULL. Returns the values and the NULL counts by reason."""
    text = s.astype("string").str.strip()
    empty = text.isna() | text.eq("")
    num = pd.to_numeric(text.where(~empty), errors="coerce")
    non_numeric = ~empty & (num.isna() | (num % 1 != 0))     # includes non-whole numbers
    out_of_range = ~empty & ~non_numeric & ((num < 0) | (num > 365))
    ok = ~empty & ~non_numeric & ~out_of_range
    values = pd.Series(pd.NA, index=s.index, dtype="Int64")
    values[ok] = num[ok].astype("int64")
    return values, {"empty": int(empty.sum()), "non_numeric": int(non_numeric.sum()),
                    "out_of_range": int(out_of_range.sum())}


def load_dim_listings(conn, listings: pd.DataFrame, known_nb: set) -> dict:
    m = SOURCE_COLUMNS["dim_listings"]
    df = listings[["country", "city"] + list(m.values())].rename(
        columns={v: k for k, v in m.items()})
    text_cols = ["neighbourhood", "name", "room_type", "license_status"]
    unknown = unknown_to_null(df, text_cols)

    nb_ok = pd.Series([(c, t, n) in known_nb for c, t, n in
                       zip(df["country"], df["city"], df["neighbourhood"])], index=df.index)
    bad_nb = df["neighbourhood"].notna() & ~nb_ok
    nb_examples = (df.loc[bad_nb, ["country", "city", "listing_id", "neighbourhood"]]
                   .head(10).astype({"listing_id": "int64"}).to_dict("records"))
    nb_by_city = per_city(df.loc[bad_nb])
    nb_values = (df.loc[bad_nb].groupby(["country", "city", "neighbourhood"]).size()
                 .sort_values(ascending=False).head(20))
    df.loc[bad_nb, "neighbourhood"] = None

    avail, avail_nulls = to_availability_365(df["availability_365"])
    df["availability_365"] = avail

    lon, lat = df["longitude"], df["latitude"]
    has_xy = lon.notna() & lat.notna()
    geoms = [hex_ewkb(shapely.Point(x, y)) if ok else None
             for x, y, ok in zip(lon, lat, has_xy)]
    rows = [(r.country, r.city, int(r.listing_id), py(r.host_id), py(r.neighbourhood),
             py(r.name), py(r.room_type), py(r.minimum_nights), py(r.license_status),
             g, py(r.price), py(r.availability_365))
            for r, g in zip(df.itertuples(index=False), geoms)]
    ins, upd = upsert(conn, "public.dim_listings",
                      ["country", "city", "listing_id", "host_id", "neighbourhood", "name",
                       "room_type", "minimum_nights", "license_status", "geom", "price",
                       "availability_365"],
                      ["country", "city", "listing_id"], rows,
                      template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::geometry, %s, %s)")
    return {"rows_read": len(df), "inserted": ins, "updated": upd, "skipped": {},
            "per_city": per_city(df), "unknown_to_null": unknown,
            "geom_null_missing_coordinate": int((~has_xy).sum()),
            "availability_365_set_to_null": avail_nulls,
            "neighbourhood_set_to_null": {
                "count": int(bad_nb.sum()), "per_city": nb_by_city,
                "examples": nb_examples,
                "top_unmatched_names": [{"country": k[0], "city": k[1], "neighbourhood": k[2],
                                         "listings": int(v)} for k, v in nb_values.items()]}}


# ---------------------------------------------------------------------------
# Staging loads (COPY, streamed in parquet batches)
# ---------------------------------------------------------------------------

class CsvStream(io.RawIOBase):
    """File-like object that yields CSV bytes from an iterator of byte chunks."""

    def __init__(self, chunks):
        self._chunks = iter(chunks)
        self._buf = b""

    def readable(self):
        return True

    def readinto(self, b):
        while not self._buf:
            try:
                self._buf = next(self._chunks)
            except StopIteration:
                return 0
        n = min(len(b), len(self._buf))
        b[:n] = self._buf[:n]
        self._buf = self._buf[n:]
        return n


def load_staging(conn, table: str, path: Path) -> dict:
    pf = pq.ParquetFile(path)
    src_cols = pf.schema_arrow.names
    tgt_cols = table_columns(conn, "staging", table)
    cols = [c for c in src_cols if c in tgt_cols]
    not_in_staging = [c for c in src_cols if c not in tgt_cols]
    no_source = [c for c in tgt_cols if c not in src_cols]
    geom_col = STAGING_GEOMETRY.get(table)

    # Cities in this file, from row-group statistics where possible.
    cities_t = pq.read_table(path, columns=["country", "city"]) if pf.metadata.num_rows else None
    counts = Counter()
    if cities_t is not None:
        keys = pc.binary_join_element_wise(cities_t["country"], cities_t["city"], "/")
        counts = Counter({d["values"]: d["counts"] for d in pc.value_counts(keys).to_pylist()})
        del cities_t, keys
    cities = sorted(tuple(k.split("/", 1)) for k in counts)

    with conn.cursor() as cur:
        cur.execute(f"SELECT DISTINCT country, city FROM staging.{table}")
        existing = {tuple(r) for r in cur.fetchall()}
        deleted = 0
        if existing and existing <= set(cities):
            # Same effect as deleting the loaded cities, much faster on large
            # tables, and still rolled back if the COPY below fails.
            cur.execute(f"SELECT count(*) FROM staging.{table}")
            deleted = cur.fetchone()[0]
            cur.execute(f"TRUNCATE staging.{table}")
            method = "truncate (every city in the table is being reloaded)"
        else:
            for country, city in cities:
                cur.execute(f"DELETE FROM staging.{table} WHERE country = %s AND city = %s",
                            (country, city))
                deleted += cur.rowcount
            method = "delete rows for the loaded cities"

        opts = pacsv.WriteOptions(include_header=False, quoting_style="needed")

        def chunks():
            for batch in pf.iter_batches(batch_size=COPY_BATCH_ROWS, columns=cols):
                if geom_col and geom_col in batch.schema.names:
                    i = batch.schema.get_field_index(geom_col)
                    wkb = batch.column(i).to_pylist()
                    hexes = [None if w is None else hex_ewkb(shapely.from_wkb(w)) for w in wkb]
                    batch = batch.set_column(i, geom_col, pa.array(hexes, pa.string()))
                buf = io.BytesIO()
                pacsv.write_csv(batch, buf, write_options=opts)
                yield buf.getvalue()

        sql = (f"COPY staging.{table} ({', '.join(cols)}) FROM STDIN "
               f"WITH (FORMAT csv, NULL '')")
        cur.copy_expert(sql, io.BufferedReader(CsvStream(chunks()), buffer_size=1 << 20))
        copied = cur.rowcount
    return {"rows_read": pf.metadata.num_rows, "inserted": copied, "updated": 0,
            "skipped": {}, "per_city": dict(sorted(counts.items())),
            "replace_method": method, "rows_replaced": deleted,
            "parquet_columns_not_in_staging": not_in_staging,
            "staging_columns_without_source": no_source}


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def fmt(v) -> str:
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:,.2f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)


def md_table(headers, rows) -> list[str]:
    def cell(v):
        return fmt(v).replace("|", "\\|")
    return (["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
            + ["| " + " | ".join(cell(v) for v in r) + " |" for r in rows] + [""])


def render_markdown(report: dict) -> str:
    T = report["tables"]
    L = ["# TourisStay load report", "", f"Status: **{report['status']}**", ""]
    if report.get("error"):
        L += [f"Error: {report['error']}", ""]
    L += ["## Tables", ""]
    L += md_table(["Table", "Rows read", "Inserted", "Updated", "Skipped", "Seconds"],
                  [[t, i["rows_read"], i["inserted"], i["updated"],
                    sum(v["count"] if isinstance(v, dict) else v for v in i["skipped"].values()),
                    i["seconds"]] for t, i in T.items()])
    L += ["## Rows skipped", ""]
    sk = [[t, why, v["count"] if isinstance(v, dict) else v]
          for t, i in T.items() for why, v in i["skipped"].items()]
    L += md_table(["Table", "Reason", "Rows"], sk) if sk else ["None", ""]
    L += ["## Unknown converted to NULL", ""]
    uk = [[t, c, n] for t, i in T.items() for c, n in i.get("unknown_to_null", {}).items()]
    L += md_table(["Table", "Column", "Rows"], uk) if uk else ["None", ""]
    if "public.dim_listings" in T:
        nb = T["public.dim_listings"]["neighbourhood_set_to_null"]
        L += ["## Listings whose neighbourhood was set to NULL", "",
              f"{fmt(nb['count'])} listings: their neighbourhood_cleansed has no match in "
              "dim_neighbourhoods for their city.", ""]
        if nb["count"]:
            L += md_table(["City", "Listings"], list(nb["per_city"].items()))
            L += md_table(["Country", "City", "Listing", "Neighbourhood"],
                          [[e["country"], e["city"], str(e["listing_id"]), e["neighbourhood"]]
                           for e in nb["examples"]])
        L += [f"dim_listings rows with NULL geom (missing coordinate): "
              f"{fmt(T['public.dim_listings']['geom_null_missing_coordinate'])}", ""]
        a = T["public.dim_listings"].get("availability_365_set_to_null", {})
        L += ["availability_365 set to NULL: "
              + ", ".join(f"{k.replace('_', ' ')} {fmt(v)}" for k, v in a.items()), ""]
    if "public.dim_cities" in T:
        L += ["## Snapshot date per city", ""]
        L += md_table(["City", "Snapshot date", "Source"],
                      [[c, s["snapshot_date"], s["source"]]
                       for c, s in T["public.dim_cities"]["snapshot_dates"].items()])
    st = [(t, i) for t, i in T.items() if t.startswith("staging.")]
    if st:
        L += ["## Staging columns", ""]
        L += md_table(["Table", "Replace method", "Parquet columns not in staging",
                       "Staging columns without source"],
                      [[t, i["replace_method"], ", ".join(i["parquet_columns_not_in_staging"]) or "-",
                        ", ".join(i["staging_columns_without_source"]) or "-"] for t, i in st])
    cities = sorted({c for i in T.values() for c in i["per_city"]})
    L += ["## Rows per city", ""]
    L += md_table(["City"] + list(T), [[c] + [T[t]["per_city"].get(c, 0) for t in T]
                                       for c in cities])
    return "\n".join(L)


def write_report(report: dict, base: Path) -> None:
    base.mkdir(parents=True, exist_ok=True)
    with open(base / "load_report.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False, default=str)
        f.write("\n")
    md = render_markdown(report)
    (base / "load_report.md").write_text(md + "\n", encoding="utf-8")
    print()
    print(md)


# ---------------------------------------------------------------------------

def run_step(conn, report: dict, name: str, fn, *args):
    t0 = time.monotonic()
    print(f"loading {name} ...", flush=True)
    try:
        out = fn(conn, *args)
        info = out[0] if isinstance(out, tuple) else out
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    info["seconds"] = round(time.monotonic() - t0, 1)
    report["tables"][name] = info
    print(f"loaded  {name}: read {info['rows_read']:,}, inserted {info['inserted']:,}, "
          f"updated {info['updated']:,} in {info['seconds']} s", flush=True)
    return out


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    base = data_dir()
    cleaned = base / "cleaned"
    report: dict = {"status": "failed", "tables": {}}
    conn = None
    try:
        files = {n: cleaned / n for n in ("listings.parquet", "reviews.parquet",
                                          "calendar_365.parquet", "neighbourhoods.parquet",
                                          "neighbourhood_areas.parquet")}
        missing = [str(p) for p in files.values() if not p.is_file()]
        if missing:
            raise LoadError("missing input file(s): " + ", ".join(missing))

        conn = connect()
        check_schema(conn)

        needed = {"country", "city"}
        for m in ("dim_cities", "dim_hosts", "dim_listings"):
            needed |= set(SOURCE_COLUMNS[m].values())
        lcols = pq.read_schema(files["listings.parquet"]).names
        for m in ("dim_cities", "dim_hosts", "dim_listings"):
            require_columns(lcols, SOURCE_COLUMNS[m], "listings.parquet")
        listings = pd.read_parquet(files["listings.parquet"], columns=sorted(needed))
        areas = gpd.read_parquet(files["neighbourhood_areas.parquet"])
        require_columns(areas.columns, SOURCE_COLUMNS["dim_neighbourhoods"],
                        "neighbourhood_areas.parquet")
        if areas.crs is not None and areas.crs.to_epsg() != 4326:
            raise LoadError(f"neighbourhood_areas.parquet must be EPSG:4326, found {areas.crs}")

        run_step(conn, report, "public.dim_cities", load_dim_cities, listings, base)
        _, known_nb = run_step(conn, report, "public.dim_neighbourhoods",
                               load_dim_neighbourhoods, areas)
        run_step(conn, report, "public.dim_hosts", load_dim_hosts, listings)
        run_step(conn, report, "public.dim_listings", load_dim_listings, listings, known_nb)
        del listings, areas
        for table, fname in STAGING_SOURCES.items():
            run_step(conn, report, f"staging.{table}", load_staging, table, cleaned / fname)
        report["status"] = "ok"
        return_code = 0
    except LoadError as e:
        report["error"] = str(e)
        print(f"ERROR {e}", file=sys.stderr)
        return_code = 1
    except Exception as e:  # noqa: BLE001 - report every failure, then stop
        report["error"] = f"{type(e).__name__}: {e}"
        print(f"ERROR {type(e).__name__}: {e}", file=sys.stderr)
        return_code = 1
    finally:
        if conn is not None:
            conn.close()
    write_report(report, cleaned)
    return return_code


if __name__ == "__main__":
    sys.exit(main())
