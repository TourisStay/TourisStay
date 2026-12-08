"""Load the listing metrics (modeling/run_models.py) into fact_listing_metrics.

    docker compose run --rm etl-pipeline python load_metrics.py

Reads   <DATA_DIR>/cleaned/listing_metrics.parquet
Writes  public.fact_listing_metrics only (upsert on country, city, listing_id)
        <DATA_DIR>/cleaned/load_metrics_report.json and .md

Rows whose key is not in dim_listings are skipped and reported (the table has
a foreign key to dim_listings). Each city is loaded in its own transaction, in
batches. Rows already in the table but not in the file are left as they are.
Requires database_geo/migrations/003_add_metrics_columns.sql.

Environment: DATABASE_URL, DATA_DIR (default ./data).
"""

from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timezone

import pandas as pd
import psycopg2
import pyarrow.parquet as pq

from ingest import data_dir
from load import LoadError, connect, md_table, py, table_columns, upsert

TABLE = "public.fact_listing_metrics"
KEY = ["country", "city", "listing_id"]
METRIC_COLUMNS = ["est_occupancy", "est_booked_nights_month", "revpal", "price_cluster",
                  "compliance_flag", "computed_at"]
COLUMNS = KEY + METRIC_COLUMNS
MIGRATION = "database_geo/migrations/003_add_metrics_columns.sql"
SKIPPED_EXAMPLES = 10


def check_migration(conn) -> None:
    have = set(table_columns(conn, "public", "fact_listing_metrics"))
    conn.rollback()
    if not have:
        raise LoadError(f"{TABLE} does not exist. Apply database_geo/init.sql first.")
    missing = [c for c in COLUMNS if c not in have]
    if missing:
        raise LoadError(f"{TABLE} is missing column(s): {', '.join(missing)}. Apply the migration "
                        f"{MIGRATION} first, for example:\n  docker exec -i datapath psql -U <user> "
                        f"-d <db> -v ON_ERROR_STOP=1 < {MIGRATION}\nNothing was loaded.")


def read_metrics(path) -> pd.DataFrame:
    if not path.exists():
        raise LoadError(f"{path} not found. Run modeling/run_models.py first.")
    have = pq.read_schema(path).names
    missing = [c for c in COLUMNS if c not in have]
    if missing:
        raise LoadError(f"{path} is missing column(s): {', '.join(missing)}")
    df = pq.read_table(path, columns=COLUMNS).to_pandas()
    dup = df.duplicated(KEY)
    if dup.any():
        raise LoadError(f"{path} has {int(dup.sum())} duplicate keys (country, city, listing_id)")
    return df


def to_row(r) -> tuple:
    ts = r.computed_at
    return (r.country, r.city, int(r.listing_id), py(r.est_occupancy), py(r.est_booked_nights_month),
            py(r.revpal), py(r.price_cluster), py(r.compliance_flag),
            None if pd.isna(ts) else ts.to_pydatetime())


def load_city(conn, country: str, city: str, g: pd.DataFrame) -> dict:
    with conn.cursor() as cur:
        cur.execute("SELECT listing_id FROM public.dim_listings WHERE country = %s AND city = %s",
                    (country, city))
        known = {r[0] for r in cur.fetchall()}
    in_dim = g["listing_id"].isin(known)
    skipped = g.loc[~in_dim, "listing_id"]
    rows = [to_row(r) for r in g[in_dim].itertuples(index=False)]
    inserted, updated = upsert(conn, TABLE, COLUMNS, KEY, rows)
    conn.commit()
    return {"read": int(len(g)), "inserted": inserted, "updated": updated,
            "skipped_not_in_dim_listings": int(len(skipped)),
            "skipped_examples": [int(x) for x in skipped.head(SKIPPED_EXAMPLES)]}


def render_markdown(rep: dict) -> str:
    t = rep["totals"]
    L = ["# TourisStay load_metrics report", "",
         f"Source {rep['source']}; finished {rep['finished_at']}; {rep['seconds']} s.", "",
         f"Rows read {t['read']:,}, inserted {t['inserted']:,}, updated {t['updated']:,}, "
         f"skipped (not in dim_listings) {t['skipped_not_in_dim_listings']:,}.", ""]
    rows = [[k, c["read"], c["inserted"], c["updated"], c["skipped_not_in_dim_listings"]]
            for k, c in rep["cities"].items()]
    L += md_table(["city", "read", "inserted", "updated", "skipped"], rows)
    skipped = {k: c["skipped_examples"] for k, c in rep["cities"].items() if c["skipped_examples"]}
    if skipped:
        L += ["## Skipped listing_ids (first examples)", ""]
        L += [f"- {k}: {', '.join(map(str, v))}" for k, v in skipped.items()] + [""]
    if rep["failed"]:
        L += ["## Failed cities (rolled back)", ""] + [f"- {k}: {v}" for k, v in rep["failed"].items()] + [""]
    return "\n".join(L)


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    t0 = time.monotonic()
    path = data_dir() / "cleaned" / "listing_metrics.parquet"
    try:
        conn = connect()
    except LoadError as e:
        print(f"ERROR {e}", file=sys.stderr)
        return 1
    rep = {"source": str(path), "cities": {}, "failed": {}}
    try:
        check_migration(conn)
        df = read_metrics(path)
        for (country, city), g in df.groupby(["country", "city"], sort=True):
            key = f"{country}/{city}"
            try:
                rep["cities"][key] = c = load_city(conn, country, city, g)
            except psycopg2.Error as e:
                conn.rollback()
                rep["failed"][key] = f"{type(e).__name__}: {str(e).strip()}"
                print(f"FAILED  {key}: {rep['failed'][key]}", flush=True)
                continue
            print(f"loaded {key:<30} read {c['read']:>7,}  inserted {c['inserted']:>7,}  "
                  f"updated {c['updated']:>7,}  skipped {c['skipped_not_in_dim_listings']:>5,}", flush=True)
    except LoadError as e:
        print(f"ERROR {e}", file=sys.stderr)
        return 1
    finally:
        conn.close()

    rep["totals"] = {k: sum(c[k] for c in rep["cities"].values())
                     for k in ("read", "inserted", "updated", "skipped_not_in_dim_listings")}
    rep["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rep["seconds"] = round(time.monotonic() - t0, 1)
    base = data_dir() / "cleaned" / "load_metrics_report"
    base.with_suffix(".json").write_text(json.dumps(rep, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    md = render_markdown(rep)
    base.with_suffix(".md").write_text(md, encoding="utf-8")
    print()
    print(md)
    if rep["failed"]:
        print("ERROR some cities failed and were rolled back: " + ", ".join(rep["failed"]), file=sys.stderr)
        return 1
    print("Next: refresh the views with\n  docker compose run --rm etl-pipeline python refresh_views.py")
    return 0


if __name__ == "__main__":
    sys.exit(main())
