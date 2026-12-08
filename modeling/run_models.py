"""Listing metrics for TourisStay: occupancy, RevPAL, price clusters, compliance.

Runs outside the ETL container (which has no scikit-learn), on any machine
or in Colab:

    pip install pandas numpy pyarrow scikit-learn
    python modeling/run_models.py
    python modeling/run_models.py --input /content/listings.parquet --output /content/listing_metrics.parquet

Reads   data/cleaned/listings.parquet                 (from etl/clean.py, task A2)
Writes  data/cleaned/listing_metrics.parquet          (one row per input listing)
        data/cleaned/listing_metrics_report.json/.md  (next to the output file)
Then load it with etl/load_metrics.py.

Models (fixed design decisions)
  * Occupancy, San Francisco model: reviews_per_month / REVIEW_RATE *
    AVG_STAY_NIGHTS / DAYS, capped at OCCUPANCY_CAP. Missing or negative
    reviews_per_month means unknown: occupancy, booked nights and RevPAL are
    NULL, not 0. minimum_nights is not used.
  * RevPAL = est_occupancy * DAYS * price (gross, local currency, not
    converted). NULL if either is NULL or the price is not > 0.
  * Price clusters: K-Means per city on standardized log(price), k = 3..6 by
    best silhouette score; 0 = lowest median price. Cities with fewer than
    MIN_CLUSTER_LISTINGS priced listings get NULL. Not comparable across cities.
  * Compliance: TRUE = Unlicensed + entire home + availability_365 > 90.
    FALSE = license known and not all three hold. NULL = license unknown, or
    room_type / availability_365 missing where the answer depends on it.

Environment: ENTIRE_HOME_VALUE (default "Entire home/apt").
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score
from sklearn.preprocessing import StandardScaler

# Source column names in data/cleaned/listings.parquet (role -> column).
COLUMNS = {
    "country": "country",
    "city": "city",
    "id": "id",
    "price": "price",
    "reviews_per_month": "reviews_per_month",
    "room_type": "room_type",
    "availability_365": "availability_365",
    "license": "license",          # category from clean.py: Licensed/Unlicensed/Exempt/Unknown
}

REVIEW_RATE = 0.50          # share of stays that leave a review
AVG_STAY_NIGHTS = 3         # nights per stay
DAYS = 30                   # days in a month
OCCUPANCY_CAP = 1.0

KNOWN_LICENSES = ("Licensed", "Unlicensed", "Exempt")
UNLICENSED = "Unlicensed"
FULL_TIME_DAYS = 90         # compliance: available more than this many days a year

K_RANGE = range(3, 7)
MIN_CLUSTER_LISTINGS = 50
SILHOUETTE_SAMPLE = 10_000
RANDOM_STATE = 42
N_INIT = 10

REVPAL_MAX = 9_999_999_999.99    # numeric(12,2) in fact_listing_metrics
LOW_OCCUPANCY_SHARE = 0.5        # warn when fewer listings have reviews than this
LOW_SILHOUETTE = 0.5

REPO = Path(__file__).resolve().parent.parent
DEFAULT_INPUT = REPO / "data" / "cleaned" / "listings.parquet"
DEFAULT_OUTPUT = REPO / "data" / "cleaned" / "listing_metrics.parquet"

OUTPUT_SCHEMA = pa.schema([
    ("country", pa.string()),
    ("city", pa.string()),
    ("listing_id", pa.int64()),
    ("est_occupancy", pa.float64()),
    ("est_booked_nights_month", pa.float64()),
    ("revpal", pa.float64()),
    ("price_cluster", pa.int16()),
    ("compliance_flag", pa.bool_()),
    ("computed_at", pa.timestamp("us", tz="UTC")),
])


class ModelError(Exception):
    pass


# ---------------------------------------------------------------------------
# Input
# ---------------------------------------------------------------------------

def read_listings(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise ModelError(f"input file not found: {path}")
    have = set(pq.read_schema(path).names)
    missing = [f"{role} (column '{col}')" for role, col in COLUMNS.items() if col not in have]
    if missing:
        raise ModelError(f"{path} is missing required column(s): {', '.join(missing)}. "
                         "Fix the COLUMNS dictionary at the top of run_models.py.")
    df = pq.read_table(path, columns=list(COLUMNS.values())).to_pandas()
    df = df.rename(columns={col: role for role, col in COLUMNS.items()})
    df["price"] = pd.to_numeric(df["price"], errors="coerce").astype("float64")
    rpm = pd.to_numeric(df["reviews_per_month"], errors="coerce").astype("float64")
    df["reviews_per_month"] = rpm.where(rpm >= 0)
    avail = pd.to_numeric(df["availability_365"].astype("string").str.strip(), errors="coerce")
    df["availability_365"] = avail.where((avail >= 0) & (avail <= 365)).astype("float64")
    df["room_type"] = df["room_type"].astype("string").str.strip().replace("", pd.NA)
    df["license"] = df["license"].astype("string").str.strip()
    return df


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------

def occupancy_and_revenue(df: pd.DataFrame) -> pd.DataFrame:
    occ_raw = df["reviews_per_month"] / REVIEW_RATE * AVG_STAY_NIGHTS / DAYS
    df["occupancy_capped"] = occ_raw > OCCUPANCY_CAP
    occ = occ_raw.clip(upper=OCCUPANCY_CAP)
    price = df["price"].where(df["price"] > 0)
    revpal = occ * DAYS * price
    df["revpal_too_large"] = revpal > REVPAL_MAX
    # Round to the database column scales; booked nights and RevPAL come from
    # the unrounded occupancy.
    df["est_occupancy"] = occ.round(4)
    df["est_booked_nights_month"] = (occ * DAYS).round(2)
    df["revpal"] = revpal.where(~df["revpal_too_large"]).round(2)
    return df


def compliance(df: pd.DataFrame, entire_home: str) -> pd.Series:
    rooms = sorted(df["room_type"].dropna().unique())
    if entire_home not in rooms:
        raise ModelError(f"ENTIRE_HOME_VALUE '{entire_home}' is not a room_type in the data. "
                         f"Distinct room types: {rooms}")
    known = df["license"].isin(KNOWN_LICENSES)
    unlicensed = pd.Series(df["license"].eq(UNLICENSED).fillna(False), dtype="boolean")
    entire = df["room_type"].eq(entire_home).astype("boolean")                    # NA if missing
    over = (df["availability_365"] > FULL_TIME_DAYS).astype("boolean")
    over[df["availability_365"].isna()] = pd.NA
    flag = unlicensed & entire & over        # Kleene logic: FALSE wins over NA
    flag[~known] = pd.NA
    return flag


def cluster_city(prices: pd.Series) -> tuple[pd.Series, dict]:
    """Return (cluster per listing, info) for one city's listings."""
    out = pd.Series(pd.NA, index=prices.index, dtype="Int16")
    priced = prices[prices > 0]
    info: dict = {"priced_listings": int(len(priced))}
    if len(priced) < MIN_CLUSTER_LISTINGS:
        info["skipped"] = f"fewer than {MIN_CLUSTER_LISTINGS} priced listings"
        return out, info
    X = StandardScaler().fit_transform(np.log(priced.to_numpy()).reshape(-1, 1))
    distinct = len(np.unique(X))
    sample = min(SILHOUETTE_SAMPLE, len(priced))
    scores, best = {}, None
    for k in K_RANGE:
        if distinct <= k:
            continue
        labels = KMeans(n_clusters=k, random_state=RANDOM_STATE, n_init=N_INIT).fit_predict(X)
        score = float(silhouette_score(X, labels, sample_size=sample, random_state=RANDOM_STATE))
        scores[k] = round(score, 4)
        if best is None or score > best[1]:
            best = (k, score, labels)
    if best is None:
        info["skipped"] = f"only {distinct} distinct prices"
        return out, info
    k, score, labels = best
    medians = pd.Series(priced.to_numpy()).groupby(labels).median().sort_values(kind="stable")
    rank = {old: new for new, old in enumerate(medians.index)}
    renumbered = pd.Series([rank[l] for l in labels], index=priced.index, dtype="Int16")
    out.loc[priced.index] = renumbered
    info.update(k=k, silhouette=round(score, 4), silhouette_by_k=scores,
                silhouette_sample=sample, clusters=[])
    for c in range(k):
        p = priced[renumbered == c]
        info["clusters"].append({"cluster": c, "listings": int(len(p)), "min_price": float(p.min()),
                                 "median_price": float(p.median()), "max_price": float(p.max())})
    return out, info


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def stats(s: pd.Series) -> dict:
    s = s.dropna()
    if s.empty:
        return {"min": None, "median": None, "mean": None, "max": None}
    return {"min": round(float(s.min()), 4), "median": round(float(s.median()), 4),
            "mean": round(float(s.mean()), 4), "max": round(float(s.max()), 4)}


def city_report(g: pd.DataFrame, cinfo: dict) -> dict:
    n = len(g)
    has_occ = g["est_occupancy"].notna()
    known = g["license"].isin(KNOWN_LICENSES)
    flag = g["compliance_flag"]
    r = {
        "listings": n,
        "occupancy_share": round(has_occ.mean(), 4) if n else None,
        "occupancy": stats(g["est_occupancy"]),
        "occupancy_capped": int(g["occupancy_capped"].sum()),
        "occupancy_capped_share": round(g.loc[has_occ, "occupancy_capped"].mean(), 4) if has_occ.any() else None,
        "revpal_share": round(g["revpal"].notna().mean(), 4) if n else None,
        "revpal": stats(g["revpal"]),
        "clustering": cinfo,
        "compliance": {"true": int(flag.eq(True).sum()), "false": int(flag.eq(False).sum()),
                       "null": int(flag.isna().sum())},
        "known_license_share": round(known.mean(), 4) if n else None,
        "warnings": [],
    }
    w = r["warnings"]
    if n and has_occ.mean() < LOW_OCCUPANCY_SHARE:
        w.append(f"few reviews: only {has_occ.mean():.0%} of listings have reviews_per_month")
    if not known.any():
        w.append("no license data: compliance is NULL for every listing")
    elif known.mean() < 0.5:
        w.append(f"license known for only {known.mean():.0%} of listings")
    if "skipped" in cinfo:
        w.append(f"price clusters not computed: {cinfo['skipped']}")
    elif cinfo.get("silhouette", 1) < LOW_SILHOUETTE:
        w.append(f"weak price clusters (silhouette {cinfo['silhouette']})")
    if int(g["revpal_too_large"].sum()):
        w.append(f"{int(g['revpal_too_large'].sum())} RevPAL value(s) above {REVPAL_MAX:,.2f} set to NULL")
    return r


def pct(v) -> str:
    return "-" if v is None else f"{v:.1%}"


def num(v, d=2) -> str:
    return "-" if v is None else f"{v:,.{d}f}"


def render_markdown(rep: dict) -> str:
    L = ["# TourisStay listing metrics report", "",
         f"computed_at {rep['computed_at']}; input {rep['input']}; "
         f"{rep['totals']['listings']:,} listings; entire-home value '{rep['entire_home_value']}'.", "",
         f"Occupancy = reviews_per_month / {REVIEW_RATE} * {AVG_STAY_NIGHTS} / {DAYS}, capped at "
         f"{OCCUPANCY_CAP}; RevPAL = occupancy * {DAYS} * price, in local currency (not comparable "
         "across countries). Clusters are per city and not comparable across cities.", "",
         "## Totals", "",
         f"- listings with occupancy: {rep['totals']['with_occupancy']:,} "
         f"({pct(rep['totals']['occupancy_share'])}); capped at 1.0: {rep['totals']['occupancy_capped']:,}",
         f"- compliance TRUE {rep['totals']['compliance_true']:,}, FALSE {rep['totals']['compliance_false']:,}, "
         f"NULL {rep['totals']['compliance_null']:,}",
         f"- cities clustered: {rep['totals']['cities_clustered']} of {len(rep['cities'])}", "",
         "## Occupancy and RevPAL per city", "",
         "| city | listings | with occupancy | occ min | occ median | occ mean | occ max | capped | "
         "RevPAL min | RevPAL median | RevPAL mean | RevPAL max |",
         "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for key, r in rep["cities"].items():
        o, v = r["occupancy"], r["revpal"]
        L.append(f"| {key} | {r['listings']:,} | {pct(r['occupancy_share'])} | {num(o['min'], 4)} | "
                 f"{num(o['median'], 4)} | {num(o['mean'], 4)} | {num(o['max'], 4)} | "
                 f"{r['occupancy_capped']:,} ({pct(r['occupancy_capped_share'])}) | {num(v['min'])} | "
                 f"{num(v['median'])} | {num(v['mean'])} | {num(v['max'])} |")
    L += ["", "## Price clusters per city", "",
          "| city | k | silhouette | clusters: size (price range) |", "|---|---:|---:|---|"]
    for key, r in rep["cities"].items():
        c = r["clustering"]
        if "skipped" in c:
            L.append(f"| {key} | - | - | skipped: {c['skipped']} |")
        else:
            parts = [f"{x['cluster']}: {x['listings']:,} ({num(x['min_price'])}-{num(x['max_price'])})"
                     for x in c["clusters"]]
            L.append(f"| {key} | {c['k']} | {c['silhouette']:.4f} | {'; '.join(parts)} |")
    L += ["", "## Compliance per city", "",
          "| city | TRUE | FALSE | NULL | license known |", "|---|---:|---:|---:|---:|"]
    for key, r in rep["cities"].items():
        c = r["compliance"]
        L.append(f"| {key} | {c['true']:,} | {c['false']:,} | {c['null']:,} | {pct(r['known_license_share'])} |")
    L += ["", "## Warnings", ""]
    ws = [f"- {key}: {w}" for key, r in rep["cities"].items() for w in r["warnings"]]
    L += ws or ["- none"]
    return "\n".join(L) + "\n"


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Compute listing metrics (occupancy, RevPAL, clusters, compliance).")
    p.add_argument("--input", type=Path, default=DEFAULT_INPUT, help=f"default {DEFAULT_INPUT}")
    p.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help=f"default {DEFAULT_OUTPUT}")
    return p.parse_args()


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    args = parse_args()
    entire_home = os.environ.get("ENTIRE_HOME_VALUE", "Entire home/apt")
    computed_at = datetime.now(timezone.utc).replace(microsecond=0)
    try:
        df = read_listings(args.input)
        df = occupancy_and_revenue(df)
        df["compliance_flag"] = compliance(df, entire_home)
    except ModelError as e:
        print(f"ERROR {e}", file=sys.stderr)
        return 1

    df["price_cluster"] = pd.Series(pd.NA, index=df.index, dtype="Int16")
    cities = {}
    for (country, city), g in df.groupby(["country", "city"], sort=True):
        clusters, cinfo = cluster_city(g["price"])
        df.loc[g.index, "price_cluster"] = clusters
        cities[f"{country}/{city}"] = (g.index, cinfo)

    report_cities = {key: city_report(df.loc[idx], cinfo) for key, (idx, cinfo) in cities.items()}
    out = pd.DataFrame({
        "country": df["country"], "city": df["city"], "listing_id": df["id"].astype("int64"),
        "est_occupancy": df["est_occupancy"], "est_booked_nights_month": df["est_booked_nights_month"],
        "revpal": df["revpal"], "price_cluster": df["price_cluster"],
        "compliance_flag": df["compliance_flag"],
        "computed_at": pd.Timestamp(computed_at),
    })
    args.output.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(out, schema=OUTPUT_SCHEMA, preserve_index=False)
    pq.write_table(table.replace_schema_metadata(None), args.output)

    flag = df["compliance_flag"]
    rep = {
        "computed_at": computed_at.isoformat(),
        "input": str(args.input),
        "output": str(args.output),
        "entire_home_value": entire_home,
        "constants": {"REVIEW_RATE": REVIEW_RATE, "AVG_STAY_NIGHTS": AVG_STAY_NIGHTS, "DAYS": DAYS,
                      "OCCUPANCY_CAP": OCCUPANCY_CAP, "K_RANGE": [min(K_RANGE), max(K_RANGE)],
                      "MIN_CLUSTER_LISTINGS": MIN_CLUSTER_LISTINGS, "RANDOM_STATE": RANDOM_STATE,
                      "N_INIT": N_INIT, "SILHOUETTE_SAMPLE": SILHOUETTE_SAMPLE},
        "totals": {
            "listings": int(len(df)),
            "with_occupancy": int(df["est_occupancy"].notna().sum()),
            "occupancy_share": round(float(df["est_occupancy"].notna().mean()), 4),
            "occupancy_capped": int(df["occupancy_capped"].sum()),
            "compliance_true": int(flag.eq(True).sum()),
            "compliance_false": int(flag.eq(False).sum()),
            "compliance_null": int(flag.isna().sum()),
            "cities_clustered": sum("skipped" not in c for _, c in cities.values()),
        },
        "cities": report_cities,
    }
    base = args.output.parent / "listing_metrics_report"
    base.with_suffix(".json").write_text(json.dumps(rep, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    md = render_markdown(rep)
    base.with_suffix(".md").write_text(md, encoding="utf-8")
    print(md)
    print(f"written: {args.output} ({len(out):,} rows), {base}.json, {base}.md")
    return 0


if __name__ == "__main__":
    sys.exit(main())
