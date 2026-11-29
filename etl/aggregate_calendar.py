"""Fill fact_calendar_365 with monthly aggregates of staging.calendar_365.

Runs the named SQL blocks in database_geo/aggregate_calendar.sql one city at a
time. Each city is one transaction: its fact_calendar_365 rows are deleted and
rebuilt. A failing city is rolled back and the others continue; the run then
exits non-zero and names the failed cities.

Environment
    DATABASE_URL         connection string (host db inside the container)
    DATA_DIR             data folder for the report (default ./data)
    PRICE_BASIS          'all' (default) or 'available'
    AGGREGATE_SQL_PATH   SQL file (default <repo>/database_geo/aggregate_calendar.sql)

Writes only public.fact_calendar_365, plus the report files
<DATA_DIR>/cleaned/calendar_monthly_report.json and .md.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from decimal import Decimal
from pathlib import Path

from load import LoadError, connect, fmt, md_table
from ingest import data_dir

PRICE_BASES = ("all", "available")
REQUIRED_TABLES = ["staging.calendar_365", "public.dim_listings", "public.fact_calendar_365"]
BLOCKS = ("city_stats", "partial_months", "delete_city", "insert_city", "city_summary")


def sql_path() -> Path:
    env = os.environ.get("AGGREGATE_SQL_PATH")
    if env:
        return Path(env)
    return Path(__file__).resolve().parent.parent / "database_geo" / "aggregate_calendar.sql"


def read_blocks(path: Path) -> dict[str, str]:
    if not path.is_file():
        raise LoadError(f"SQL file not found: {path}. Set AGGREGATE_SQL_PATH, or mount "
                        "./database_geo into the container.")
    text = path.read_text(encoding="utf-8")
    parts = re.split(r"^-- name: (\w+)\s*$", text, flags=re.M)
    blocks = {parts[i]: parts[i + 1].strip() for i in range(1, len(parts), 2)}
    missing = [b for b in BLOCKS if b not in blocks]
    if missing:
        raise LoadError(f"{path} has no block(s) named {missing}")
    return blocks


def check_ready(conn) -> list[tuple[str, str]]:
    with conn.cursor() as cur:
        cur.execute("""SELECT table_schema || '.' || table_name FROM information_schema.tables
                       WHERE table_schema IN ('public', 'staging')""")
        have = {r[0] for r in cur.fetchall()}
        missing = [t for t in REQUIRED_TABLES if t not in have]
        if missing:
            conn.rollback()
            raise LoadError("missing table(s): " + ", ".join(missing) + ". Apply "
                            "database_geo/init.sql first. Nothing was written.")
        cur.execute("SELECT EXISTS (SELECT 1 FROM staging.calendar_365)")
        if not cur.fetchone()[0]:
            conn.rollback()
            raise LoadError("staging.calendar_365 has no rows. Run etl/load.py (task B4) "
                            "first. Nothing was written.")
        # Cities with calendar rows; dim_cities lists every loaded city, and the
        # EXISTS check uses the (country, city, listing_id, date) index.
        cur.execute("""SELECT d.country, d.city FROM public.dim_cities d
                       WHERE EXISTS (SELECT 1 FROM staging.calendar_365 c
                                     WHERE c.country = d.country AND c.city = d.city)
                       ORDER BY 1, 2""")
        cities = [tuple(r) for r in cur.fetchall()]
    conn.rollback()
    if not cities:
        raise LoadError("no city in dim_cities has rows in staging.calendar_365. Run "
                        "etl/load.py (task B4) first. Nothing was written.")
    return cities


def plain(v):
    if isinstance(v, Decimal):
        return float(v)
    if hasattr(v, "isoformat"):
        return v.isoformat()
    if isinstance(v, list):
        return [plain(x) for x in v]
    return v


def fetch_one(cur, sql, params) -> dict:
    cur.execute(sql, params)
    row = cur.fetchone()
    return {d.name: plain(v) for d, v in zip(cur.description, row)}


def process_city(conn, blocks, country, city, basis) -> dict:
    params = {"country": country, "city": city, "price_basis": basis}
    t0 = time.monotonic()
    with conn.cursor() as cur:
        stats = fetch_one(cur, blocks["city_stats"], params)
        cur.execute(blocks["partial_months"], params)
        months = [{"month": plain(m), "days": d, "days_in_month": n} for m, d, n in cur.fetchall()]
        cur.execute(blocks["delete_city"], params)
        deleted = cur.rowcount
        cur.execute(blocks["insert_city"], params)
        inserted = cur.rowcount
        summary = fetch_one(cur, blocks["city_summary"], params)
    conn.commit()

    excluded = {
        "gap_filled_rows": stats["excluded_gap_rows"],
        "out_of_window_rows": stats["excluded_out_of_window_rows"],
        "listing_not_in_dim_listings": {"rows": stats["excluded_not_in_dim_listings_rows"],
                                        "listings": stats["excluded_not_in_dim_listings_listings"]},
        "no_neighbourhood_or_room_type": {"rows": stats["excluded_no_group_rows"],
                                          "listings": stats["excluded_no_group_listings"]},
    }
    excluded_total = (stats["excluded_gap_rows"] + stats["excluded_out_of_window_rows"]
                      + stats["excluded_not_in_dim_listings_rows"] + stats["excluded_no_group_rows"])
    check = (stats["daily_rows_read"] - excluded_total
             == summary["sum_available_days"] + stats["remaining_available_false"]
             + stats["remaining_available_unknown"])
    partial = [m for m in months if m["days"] < m["days_in_month"]]
    return {
        "daily_rows_read": stats["daily_rows_read"],
        "excluded": excluded,
        "excluded_total": excluded_total,
        "remaining_rows": stats["remaining_rows"],
        "remaining_available_true": stats["remaining_available_true"],
        "remaining_available_false": stats["remaining_available_false"],
        "remaining_available_unknown": stats["remaining_available_unknown"],
        "sum_available_days": summary["sum_available_days"],
        "rows_add_up": check,
        "monthly_rows_deleted": deleted,
        "monthly_rows_written": inserted,
        "months_covered": summary["months"] or [],
        "partial_months": partial,
        "price_basis": basis,
        "avg_price_min": summary["avg_price_min"],
        "avg_price_median": summary["avg_price_median"],
        "avg_price_max": summary["avg_price_max"],
        "groups_null_price": summary["groups_null_price"],
        "seconds": round(time.monotonic() - t0, 1),
    }


def render_markdown(report: dict) -> str:
    C = report["cities"]
    L = ["# TourisStay monthly calendar report", "",
         f"Status: **{report['status']}**  ", f"Price basis: **{report['price_basis']}**", ""]
    if report.get("error"):
        L += [f"Error: {report['error']}", ""]
    if report.get("failed_cities"):
        L += ["## Failed cities", ""]
        L += [f"- {c}: {e}" for c, e in report["failed_cities"].items()] + [""]
    if not C:
        return "\n".join(L)
    t = report["totals"]
    L += ["## Totals", ""]
    L += md_table(["Daily rows read", "Excluded", "Remaining", "Monthly rows written",
                   "Groups with NULL price", "Adds up"],
                  [[t["daily_rows_read"], t["excluded_total"], t["remaining_rows"],
                    t["monthly_rows_written"], t["groups_null_price"], "yes" if t["rows_add_up"] else "NO"]])
    L += ["## Rows excluded per city", "",
          "Each row is counted once, in this order: gap rows, out-of-window rows, "
          "listing not in dim_listings, listing without neighbourhood or room type.", ""]
    L += md_table(["City", "Daily rows read", "Gap rows", "Out of window",
                   "Not in dim_listings (rows / listings)",
                   "No neighbourhood or room type (rows / listings)", "Remaining", "Adds up"],
                  [[c, i["daily_rows_read"], i["excluded"]["gap_filled_rows"],
                    i["excluded"]["out_of_window_rows"],
                    f"{fmt(i['excluded']['listing_not_in_dim_listings']['rows'])} / "
                    f"{fmt(i['excluded']['listing_not_in_dim_listings']['listings'])}",
                    f"{fmt(i['excluded']['no_neighbourhood_or_room_type']['rows'])} / "
                    f"{fmt(i['excluded']['no_neighbourhood_or_room_type']['listings'])}",
                    i["remaining_rows"], "yes" if i["rows_add_up"] else "NO"] for c, i in C.items()])
    L += ["## Monthly rows per city", ""]
    L += md_table(["City", "Monthly rows", "First month", "Last month", "Months",
                   "Partial months (days)", "Avg price min", "Median", "Max",
                   "Groups with NULL price", "Seconds"],
                  [[c, i["monthly_rows_written"],
                    i["months_covered"][0] if i["months_covered"] else None,
                    i["months_covered"][-1] if i["months_covered"] else None,
                    len(i["months_covered"]),
                    ", ".join(f"{p['month'][:7]} ({p['days']}/{p['days_in_month']})"
                              for p in i["partial_months"]) or "-",
                    i["avg_price_min"], i["avg_price_median"], i["avg_price_max"],
                    i["groups_null_price"], i["seconds"]] for c, i in C.items()])
    return "\n".join(L)


def write_report(report: dict) -> None:
    base = data_dir() / "cleaned"
    base.mkdir(parents=True, exist_ok=True)
    with open(base / "calendar_monthly_report.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False, default=str)
        f.write("\n")
    md = render_markdown(report)
    (base / "calendar_monthly_report.md").write_text(md + "\n", encoding="utf-8")
    print()
    print(md)


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    basis = os.environ.get("PRICE_BASIS", "all").strip().lower() or "all"
    report: dict = {"status": "failed", "price_basis": basis, "cities": {}, "failed_cities": {}}
    conn = None
    try:
        if basis not in PRICE_BASES:
            raise LoadError(f"PRICE_BASIS must be one of {PRICE_BASES}, got {basis!r}")
        blocks = read_blocks(sql_path())
        conn = connect()
        cities = check_ready(conn)
        print(f"Aggregating {len(cities)} cities, price basis '{basis}'", flush=True)
        for country, city in cities:
            label = f"{country}/{city}"
            try:
                info = process_city(conn, blocks, country, city, basis)
            except Exception as e:  # noqa: BLE001 - roll back this city, continue
                conn.rollback()
                report["failed_cities"][label] = f"{type(e).__name__}: {str(e).strip()}"
                print(f"FAILED  {label}: {type(e).__name__}: {str(e).strip()}", flush=True)
                continue
            report["cities"][label] = info
            print(f"monthly {label:<36} {info['daily_rows_read']:>12,} daily -> "
                  f"{info['monthly_rows_written']:>6,} monthly rows in {info['seconds']} s",
                  flush=True)
        with conn.cursor() as cur:
            cur.execute("ANALYZE public.fact_calendar_365")
        conn.commit()

        C = report["cities"].values()
        report["totals"] = {k: sum(i[k] for i in C) for k in
                            ("daily_rows_read", "excluded_total", "remaining_rows",
                             "monthly_rows_written", "groups_null_price")}
        report["totals"]["rows_add_up"] = all(i["rows_add_up"] for i in C)
        report["status"] = "ok" if not report["failed_cities"] else "failed"
        code = 0 if not report["failed_cities"] else 1
        if report["failed_cities"]:
            print("ERROR failed cities: " + ", ".join(report["failed_cities"]), file=sys.stderr)
    except LoadError as e:
        # Raised before any city is processed: nothing is written, not even
        # the report.
        print(f"ERROR {e}", file=sys.stderr)
        return 1
    finally:
        if conn is not None:
            conn.close()
    write_report(report)
    return code


if __name__ == "__main__":
    sys.exit(main())
