"""Compute neighbourhood land areas in square metres.

Reads   <DATA_DIR>/cleaned/neighbourhoods.parquet   (GeoParquet from clean.py)
        land polygons from LAND_POLYGONS_PATH
            (default <DATA_DIR>/reference/land/land_polygons.*)
Writes  <DATA_DIR>/cleaned/neighbourhood_areas.parquet
        <DATA_DIR>/cleaned/neighbourhood_areas_report.json and .md

Per (country, city), in this order:
  1. Repair: drop Z values, shapely.make_valid, keep polygon parts,
     MultiPolygon. Features that share a (country, city, neighbourhood) key
     are merged into one MultiPolygon, so there is one row per neighbourhood.
  2. Project to the city's UTM zone (GeoDataFrame.estimate_utm_crs()).
  3. Fix overlaps: smallest neighbourhood first (tie-break: name); each one
     loses the union of those already processed, so overlapping area stays
     with the smaller neighbourhood. Gaps are left as they are.
  4. Clip to land: intersect with the land layer, reprojected to the city's
     CRS and limited to the city's bounding box.
  5. area_m2 from the final geometry in the city's CRS (square metres).
  6. Back to EPSG:4326 for the geom column.
A neighbourhood with nothing left keeps its row with geom and area_m2 NULL.

No database access and no downloads. The land layer must already exist.
"""

from __future__ import annotations

import glob
import json
import os
import sys
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyogrio
import shapely
from pyproj import CRS, Transformer
from shapely.geometry import MultiPolygon, Polygon, box

from ingest import data_dir

KEY = ["country", "city", "neighbourhood"]
OVERLAP_MIN_M2 = 1.0          # pairs overlapping less than this are rounding noise
LAND_EXTENSIONS = (".shp", ".gpkg", ".parquet", ".geojson", ".fgb")


class LandLayerError(Exception):
    pass


# ---------------------------------------------------------------------------
# Geometry helpers
# ---------------------------------------------------------------------------

def to_multipolygon(geom) -> MultiPolygon | None:
    """Polygon parts of any geometry as one MultiPolygon, or None if empty."""
    if geom is None or geom.is_empty:
        return None
    parts = [p for p in shapely.get_parts(geom)
             if isinstance(p, Polygon) and not p.is_empty]
    nested = [g for g in shapely.get_parts(geom)
              if g.geom_type in ("MultiPolygon", "GeometryCollection")]
    for g in nested:  # get_parts is one level deep
        parts += [p for p in shapely.get_parts(g) if isinstance(p, Polygon) and not p.is_empty]
    if not parts:
        return None
    return MultiPolygon(parts)


def repair(geom) -> MultiPolygon | None:
    if geom is None or geom.is_empty:
        return None
    if not geom.is_valid:
        geom = shapely.make_valid(geom)
    return to_multipolygon(geom)


# ---------------------------------------------------------------------------
# Land layer
# ---------------------------------------------------------------------------

def resolve_land_path() -> Path:
    raw = os.environ.get("LAND_POLYGONS_PATH")
    pattern = raw if raw else str(data_dir() / "reference" / "land" / "land_polygons.*")
    matches = sorted(glob.glob(pattern)) if any(c in pattern for c in "*?[") else (
        [pattern] if Path(pattern).exists() else [])
    if not matches:
        raise LandLayerError(
            f"Land polygon layer not found. Checked: {pattern}"
            + ("" if raw else " (set LAND_POLYGONS_PATH to use another location)")
            + ". Download it manually; this script does not download anything.")
    for ext in LAND_EXTENSIONS:
        for m in matches:
            if m.lower().endswith(ext):
                path = Path(m)
                break
        else:
            continue
        break
    else:
        path = Path(matches[0])
    try:
        info = pyogrio.read_info(path)
    except Exception as e:  # noqa: BLE001 - any read failure means unusable
        raise LandLayerError(f"Land polygon layer could not be read: {path} ({e})") from e
    if not info.get("crs"):
        raise LandLayerError(f"Land polygon layer has no CRS: {path}")
    return path


def read_land(path: Path, land_crs: CRS, bbox_4326: tuple, city_crs: CRS, bbox_city):
    """Land polygons in the city's CRS, limited to the city's bounding box."""
    to_land = Transformer.from_crs(4326, land_crs, always_xy=True)
    minx, miny, maxx, maxy = bbox_4326
    xs, ys = to_land.transform([minx, maxx, minx, maxx], [miny, miny, maxy, maxy])
    bbox_land = (min(xs), min(ys), max(xs), max(ys))
    land = gpd.read_file(path, bbox=bbox_land)
    if land.empty:
        return None
    if land.crs is None:
        land = land.set_crs(land_crs)
    # Clip in the layer's own CRS before reprojecting: large land polygons
    # far outside the city's UTM zone do not project cleanly.
    land = land.set_geometry(shapely.clip_by_rect(land.geometry.values, *bbox_land))
    land = land[~land.geometry.is_empty].to_crs(city_crs)
    clipped = shapely.clip_by_rect(land.geometry.values, *bbox_city.bounds)
    merged = shapely.union_all(shapely.make_valid(clipped))
    return to_multipolygon(merged)


# ---------------------------------------------------------------------------
# Per city
# ---------------------------------------------------------------------------

def process_city(gdf: gpd.GeoDataFrame, land_path: Path, land_crs: CRS) -> tuple[gpd.GeoDataFrame, dict]:
    country, city = gdf["country"].iat[0], gdf["city"].iat[0]
    info: dict = {"features_in": len(gdf)}
    problems: list[str] = []

    # 1. Repair (drop Z, make_valid, polygon parts, MultiPolygon).
    has_z = int(gdf.has_z.sum())
    geoms = shapely.force_2d(gdf.geometry.values)
    invalid = ~shapely.is_valid(geoms)
    info["repaired_geometries"] = int(invalid.sum())
    info["z_dropped"] = has_z
    gdf = gdf.set_geometry([repair(g) for g in geoms], crs=gdf.crs)

    # Merge features that share a key, so there is one row per neighbourhood.
    other_cols = [c for c in gdf.columns if c not in KEY + [gdf.geometry.name]]
    rows = []
    merged_keys = []
    for name, grp in gdf.groupby("neighbourhood", dropna=False, sort=False):
        name = None if pd.isna(name) else name
        if len(grp) > 1:
            merged_keys.append({"neighbourhood": name, "features": len(grp)})
            for c in other_cols:
                if grp[c].nunique(dropna=False) > 1:
                    problems.append(f"'{name}': features merged under one name have "
                                    f"different {c} values; the first is kept")
        geom = to_multipolygon(shapely.union_all([g for g in grp.geometry if g is not None])) \
            if grp.geometry.notna().any() else None
        rows.append({"neighbourhood": name, **{c: grp[c].iat[0] for c in other_cols},
                     "geometry": geom})
    info["neighbourhoods_in"] = len(rows)
    info["merged_duplicate_names"] = merged_keys
    if any(r["neighbourhood"] is None for r in rows):
        problems.append("a neighbourhood has no name (NULL). It is kept as it is, but "
                        "dim_neighbourhoods requires a name, so it cannot be loaded "
                        "there without a decision.")
    nb = gpd.GeoDataFrame(rows, geometry="geometry", crs="EPSG:4326")

    # 2. Project to the city's UTM zone.
    utm = nb.estimate_utm_crs()
    info["crs"] = utm.to_string()
    info["crs_name"] = utm.name
    nb = nb.to_crs(utm)
    nb["area_input_m2"] = nb.geometry.area

    # 3. Overlaps: count pairs, then subtract smallest-first.
    geoms = nb.geometry.values
    tree = shapely.STRtree(geoms)
    left, right = tree.query(geoms, predicate="intersects")
    pairs, overlap_area = 0, 0.0
    for i, j in zip(left, right):
        if i < j and geoms[i] is not None and geoms[j] is not None:
            a = shapely.intersection(geoms[i], geoms[j]).area
            if a >= OVERLAP_MIN_M2:
                pairs += 1
                overlap_area += a
    info["overlap_pairs"] = pairs
    info["overlap_pairwise_area_m2"] = round(overlap_area, 2)

    order = sorted(range(len(nb)), key=lambda k: (
        nb["area_input_m2"].iat[k], "" if nb["neighbourhood"].iat[k] is None
        else nb["neighbourhood"].iat[k]))
    fixed = [None] * len(nb)
    done = None
    for k in order:
        g = geoms[k]
        if g is None:
            continue
        out = g if done is None else repair(shapely.difference(g, done))
        fixed[k] = out
        done = g if done is None else shapely.union(done, g)
    nb["geometry"] = gpd.GeoSeries(fixed, index=nb.index, crs=utm)
    nb["area_after_overlap_m2"] = nb.geometry.area
    info["overlap_area_removed_m2"] = max(0.0, round(
        float(nb["area_input_m2"].sum() - nb["area_after_overlap_m2"].sum()), 2))
    lost = nb.loc[nb.geometry.isna() & nb["area_input_m2"].gt(0), "neighbourhood"].tolist()
    if lost:
        problems.append(f"lies entirely inside smaller neighbourhoods, so nothing is left "
                        f"after the overlap fix: {lost}")

    # 4. Clip to land, within the city's bounding box.
    bbox_city = box(*nb.total_bounds)
    bbox_4326 = tuple(gpd.GeoSeries([bbox_city], crs=utm).to_crs(4326).total_bounds)
    land = read_land(land_path, land_crs, bbox_4326, utm, bbox_city)
    if land is None:
        problems.append("no land polygons intersect this city's bounding box; every "
                        "neighbourhood is NULL")
        clipped = [None] * len(nb)
    else:
        clipped = [None if g is None else repair(shapely.intersection(g, land))
                   for g in nb.geometry.values]
    nb["geometry"] = gpd.GeoSeries(clipped, index=nb.index, crs=utm)

    # 5. Area in square metres.
    area = nb.geometry.area
    nb["area_m2"] = area.where(nb.geometry.notna() & (area > 0))
    nb.loc[nb["area_m2"].isna(), "geometry"] = None

    before = float(nb["area_after_overlap_m2"].sum())
    after = float(nb["area_m2"].sum())
    info["area_before_land_clip_m2"] = round(before, 2)
    info["area_after_land_clip_m2"] = round(after, 2)
    info["land_clip_removed_pct"] = round(100 * (before - after) / before, 4) if before else None
    a = nb["area_m2"].dropna()
    info["area_m2_min"] = round(float(a.min()), 2) if len(a) else None
    info["area_m2_median"] = round(float(a.median()), 2) if len(a) else None
    info["area_m2_max"] = round(float(a.max()), 2) if len(a) else None
    info["null_geometry"] = nb.loc[nb["area_m2"].isna(), "neighbourhood"].tolist()

    per = []
    for _, r in nb.iterrows():
        b = float(r["area_after_overlap_m2"])
        aft = 0.0 if pd.isna(r["area_m2"]) else float(r["area_m2"])
        per.append({"neighbourhood": r["neighbourhood"],
                    "area_before_clip_m2": round(b, 2), "area_after_clip_m2": round(aft, 2),
                    "removed_pct": round(100 * (b - aft) / b, 2) if b else None})
    per.sort(key=lambda d: (-(d["area_before_clip_m2"] - d["area_after_clip_m2"]),
                            d["neighbourhood"] or ""))
    info["per_neighbourhood"] = sorted(per, key=lambda d: d["neighbourhood"] or "")
    info["largest_land_clip_reductions"] = per[:10]

    # 6. Back to EPSG:4326.
    nb = nb.to_crs(4326)
    nb["country"], nb["city"] = country, city
    info["neighbourhoods_out"] = len(nb)
    info["problems"] = problems
    out = nb[KEY + other_cols + ["geometry", "area_m2"]].rename_geometry("geom")
    return out, info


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


def table(headers, rows) -> list[str]:
    def cell(v):
        return fmt(v).replace("|", "\\|")
    return (["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
            + ["| " + " | ".join(cell(v) for v in r) + " |" for r in rows] + [""])


def render_markdown(report: dict) -> str:
    cities = report["cities"]
    L = ["# TourisStay neighbourhood areas report", "",
         f"Land layer: `{report['land_layer']}`", "",
         "Areas are in square metres, computed in each city's UTM zone.", ""]
    L += ["## Problems not fixed", ""]
    probs = report["problems"] + [f"{c}: {p}" for c, i in cities.items() for p in i["problems"]]
    L += [f"- {p}" for p in probs] or ["- None"]
    L += ["", "## Per city", ""]
    L += table(["City", "CRS", "Features in", "Neighbourhoods in", "Out", "Repaired",
                "Z dropped", "Overlap pairs", "Overlap removed m²", "Area before clip m²",
                "Area after clip m²", "Removed %", "NULL geom"],
               [[c, i["crs"], i["features_in"], i["neighbourhoods_in"], i["neighbourhoods_out"],
                 i["repaired_geometries"], i["z_dropped"], i["overlap_pairs"],
                 i["overlap_area_removed_m2"], i["area_before_land_clip_m2"],
                 i["area_after_land_clip_m2"], i["land_clip_removed_pct"],
                 len(i["null_geometry"])] for c, i in cities.items()])
    L += ["## area_m2 per city", ""]
    L += table(["City", "Min", "Median", "Max"],
               [[c, i["area_m2_min"], i["area_m2_median"], i["area_m2_max"]]
                for c, i in cities.items()])
    nulls = [[c, n] for c, i in cities.items() for n in i["null_geometry"]]
    L += ["## Neighbourhoods with NULL geometry (no land left)", ""]
    L += table(["City", "Neighbourhood"], nulls) if nulls else ["None", ""]
    merged = [[c, m["neighbourhood"], m["features"]] for c, i in cities.items()
              for m in i["merged_duplicate_names"]]
    L += ["## Features merged because they share a name", ""]
    L += table(["City", "Neighbourhood", "Features"], merged) if merged else ["None", ""]
    top = sorted(((c, d) for c, i in cities.items() for d in i["largest_land_clip_reductions"]
                  if d["area_before_clip_m2"] > d["area_after_clip_m2"]),
                 key=lambda x: -(x[1]["area_before_clip_m2"] - x[1]["area_after_clip_m2"]))[:25]
    L += ["## Largest land-clip reductions", ""]
    L += table(["City", "Neighbourhood", "Before m²", "After m²", "Removed %"],
               [[c, d["neighbourhood"], d["area_before_clip_m2"], d["area_after_clip_m2"],
                 d["removed_pct"]] for c, d in top]) if top else ["None", ""]
    return "\n".join(L)


# ---------------------------------------------------------------------------

def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    try:
        land_path = resolve_land_path()
    except LandLayerError as e:
        print(f"ERROR {e}", file=sys.stderr)
        return 1
    land_crs = CRS.from_user_input(pyogrio.read_info(land_path)["crs"])

    base = data_dir() / "cleaned"
    src = base / "neighbourhoods.parquet"
    if not src.is_file():
        print(f"ERROR missing input {src}; run clean.py first", file=sys.stderr)
        return 1
    nb = gpd.read_parquet(src)
    if nb.crs is None or CRS(nb.crs).to_epsg() != 4326:
        print(f"ERROR {src} must be in EPSG:4326, found {nb.crs}", file=sys.stderr)
        return 1

    print(f"Land layer: {land_path}")
    outputs, cities = [], {}
    for (country, city), grp in nb.groupby(["country", "city"], sort=True):
        label = f"{country}/{city}"
        out, info = process_city(grp.reset_index(drop=True), land_path, land_crs)
        outputs.append(out)
        cities[label] = info
        print(f"areas {label:<36} {info['neighbourhoods_in']:>4} neighbourhoods  "
              f"{info['crs']:<11} overlap -{info['overlap_area_removed_m2']:,.0f} m2  "
              f"land clip -{info['land_clip_removed_pct'] or 0:.2f}%")

    result = gpd.GeoDataFrame(pd.concat(outputs, ignore_index=True), geometry="geom",
                              crs="EPSG:4326")
    result["_n"] = result["neighbourhood"].isna()
    result = result.sort_values(["country", "city", "_n", "neighbourhood"],
                                kind="mergesort").drop(columns="_n").reset_index(drop=True)

    problems = []
    report = {"land_layer": str(land_path), "problems": problems, "cities": cities,
              "totals": {"neighbourhoods_in": sum(i["neighbourhoods_in"] for i in cities.values()),
                         "neighbourhoods_out": len(result),
                         "null_geometry": int(result["geom"].isna().sum())}}

    tmp = base / "neighbourhood_areas.parquet.tmp"
    result.to_parquet(tmp, index=False)
    os.replace(tmp, base / "neighbourhood_areas.parquet")
    with open(base / "neighbourhood_areas_report.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
        f.write("\n")
    md = render_markdown(report)
    (base / "neighbourhood_areas_report.md").write_text(md + "\n", encoding="utf-8")
    print()
    print(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
