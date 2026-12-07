import json
import logging
import pathlib
import tomllib
import time
import functools
from typing import Dict, Any, Callable

import pandas as pd
import numpy as np
import geopandas as gpd
from shapely import wkt
from shapely.geometry import Point
from shapely.ops import nearest_points, substring
from pyproj import Geod
from fis import settings

logger = logging.getLogger(__name__)


def _build_disallowed_mask(disallowed_sections, sections_gdf):
    """Return a buffered union of disallowed section geometries, or None."""
    if not disallowed_sections or sections_gdf is None:
        return None
    from shapely.ops import unary_union

    disallowed_geoms = sections_gdf[
        sections_gdf["id"].isin(disallowed_sections)
    ].geometry.tolist()
    if not disallowed_geoms:
        return None
    return unary_union(disallowed_geoms).buffer(
        settings.BERTH_INTERNAL_SECTION_BUFFER_DEG
    )


def _parse_line_geom(geom):
    """Parse a WKT string or LineString to a LineString, or return None."""
    from shapely.geometry import LineString

    if isinstance(geom, str):
        return wkt.loads(geom)
    if isinstance(geom, LineString):
        return geom
    return None


def _collect_berth_attrs(berth, geom_before, geom_after, dist_m):
    """Build the berth result dict with scalar attributes, relation, and distance."""
    relation = "unknown"
    if geom_before and geom_after and berth.geometry:
        if geom_before.distance(berth.geometry) < geom_after.distance(berth.geometry):
            relation = "before"
        else:
            relation = "after"

    berth_attrs = {}
    for k, v in berth.to_dict().items():
        if k == "geometry":
            continue
        try:
            if isinstance(v, (list, dict, pd.Series, pd.Index, np.ndarray)):
                berth_attrs[k] = v
            elif pd.notna(v):
                berth_attrs[k] = v
        except ValueError, TypeError:
            berth_attrs[k] = v

    berth_attrs.update(
        {
            "geometry": berth.geometry.wkt
            if hasattr(berth, "geometry") and berth.geometry
            else None,
            "relation": relation,
            "dist_m": round(dist_m, 1) if dist_m is not None else None,
        }
    )
    return berth_attrs


def timer(func: Callable) -> Callable:
    """Decorator to log the execution time of a function."""

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.perf_counter()
        exc_raised = False
        try:
            result = func(*args, **kwargs)
            return result
        except Exception:
            exc_raised = True
            raise
        finally:
            end_time = time.perf_counter()
            duration = end_time - start_time
            if exc_raised:
                logger.exception(
                    "Function '%s' failed after %.4f seconds", func.__name__, duration
                )
            else:
                logger.info(
                    "Function '%s' executed in %.4f seconds", func.__name__, duration
                )

    return wrapper


def load_schema(
    config_path: pathlib.Path = pathlib.Path("config/schema.toml"),
) -> Dict[str, Any]:
    """Load schema configuration from TOML file."""
    if not config_path.exists():
        # Fallback for when running from subdirectories
        root_path = pathlib.Path(__file__).parent.parent / "config" / "schema.toml"
        if root_path.exists():
            config_path = root_path

    with open(config_path, "rb") as f:
        return tomllib.load(f)


def load_lock_bridge_mappings(
    config_path: pathlib.Path = pathlib.Path("config/lock_bridge_mappings.toml"),
) -> Dict[str, Any]:
    """Load lock/bridge manual mappings from TOML file."""
    if not config_path.exists():
        # Fallback for when running from subdirectories
        config_path = (
            pathlib.Path(__file__).parent.parent
            / "config"
            / "lock_bridge_mappings.toml"
        )

    with open(config_path, "rb") as f:
        return tomllib.load(f)


def camel_to_snake(name: str) -> str:
    """Convert CamelCase to snake_case."""
    import re

    # Skip geometry columns
    if name.lower() == "geometry":
        return "geometry"

    s1 = re.sub("(.)([A-Z][a-z]+)", r"\1_\2", name)
    return re.sub("([a-z0-0])([A-Z])", r"\1_\2", s1).lower()


def to_python(obj):
    """Recursively convert numpy/pandas types to plain Python for JSON serialization."""
    if isinstance(obj, np.ndarray):
        return [to_python(v) for v in obj.tolist()]
    if isinstance(obj, np.integer):
        return int(obj)
    if isinstance(obj, np.floating):
        return float(obj)
    if isinstance(obj, np.bool_):
        return bool(obj)
    if isinstance(obj, dict):
        return {k: to_python(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [to_python(v) for v in obj]
    return obj


def sanitize_attrs(row_obj):
    """Clean row values into pure Python JSON-serializable types, skipping geometry and nested objects."""
    from shapely.geometry.base import BaseGeometry

    attrs = {}
    for k, v in row_obj.items():
        if k == "geometry":
            continue
        if isinstance(v, (list, dict, np.ndarray)):
            continue
        if pd.isna(v):
            attrs[k] = None
        elif isinstance(v, BaseGeometry):
            attrs[k] = v.wkt
        elif hasattr(v, "isoformat"):
            attrs[k] = v.isoformat()
        else:
            attrs[k] = to_python(v)
    geom = row_obj.get("geometry")
    if geom is not None:
        attrs["geometry"] = geom.wkt if hasattr(geom, "wkt") else str(geom)
    return attrs


def stringify_id(val):
    """
    Standardize ID values as clean strings.
    Handles float-like strings ("123.0" -> "123") and numeric types.
    Returns None for NaN values.
    """
    if pd.isna(val) or val is None:
        return None

    # If it's already a string, check if it's a "float-string" like "123.0"
    if isinstance(val, str):
        if val.lower() == "nan":
            return None
        try:
            # Attempt conversion to see if it's numeric
            f_val = float(val)
            if f_val.is_integer():
                return str(int(f_val))
            return str(f_val)
        except ValueError:
            return val

    # Handle numeric types (float, int, np.integer, etc.)
    try:
        f_val = float(val)
        if not np.isfinite(f_val):
            return None
        if f_val.is_integer():
            return str(int(f_val))
        return str(val)
    except ValueError, TypeError:
        return str(val)


def normalize_attributes(
    df: pd.DataFrame, schema_section: str, schema: Dict[str, Any] = None
) -> pd.DataFrame:
    """
    Normalize DataFrame columns based on schema mappings.
    Any columns not in the explicit schema are converted from CamelCase to snake_case.

    Args:
        df: Input DataFrame or GeoDataFrame.
        schema_section: Key in [attributes] (e.g. 'locks', 'chambers').
        schema: Optional pre-loaded schema dict.

    Returns:
        DataFrame with renamed columns.
    """
    if df.empty:
        return df

    if schema is None:
        schema = load_schema()

    mappings = schema.get("attributes", {}).get(schema_section, {})

    # 1. Start with automatic snake_case renaming for ALL columns
    rename_map = {col: camel_to_snake(col) for col in df.columns}

    # 2. Apply explicit overrides from schema.toml (highest priority)
    for k, v in mappings.items():
        if k in df.columns:
            rename_map[k] = v

    # 2a. Standard global renames (FIS-specific but general)
    # These ensure consistency even if not explicitly in a schema section
    global_renames = {"Id": "id", "Geometry": "geometry"}
    for k, v in global_renames.items():
        if k in df.columns and k not in rename_map:
            rename_map[k] = v

    logger.info("Normalizing columns for %s", schema_section)
    # Avoid duplicate columns by dropping existing columns that will be overwritten by a rename
    new_df = df.copy()
    for old_col, new_col in rename_map.items():
        if old_col != new_col and new_col in new_df.columns:
            new_df = new_df.drop(columns=[new_col])
    # Perform rename
    new_df = new_df.rename(columns=rename_map)

    # 2b. Ensure all target columns from explicit mappings exist
    # Use reindex for efficiency instead of a loop
    target_cols = list(set(mappings.values()))
    missing_target_cols = [c for c in target_cols if c not in new_df.columns]
    if missing_target_cols:
        # Add missing columns as NaN efficiently
        new_df = pd.concat(
            [
                new_df,
                pd.DataFrame(np.nan, index=new_df.index, columns=missing_target_cols),
            ],
            axis=1,
        )

    # 3. Standardize common ID columns as STRINGS
    id_cols = schema.get("identifiers", {}).get("columns", [])
    for col in id_cols:
        if col in new_df.columns:
            new_df[col] = new_df[col].apply(stringify_id)

    # 3b. Apply unit conversions (e.g. cm to meters)
    # Deterministic strategy: Any non-padded column whose normalized name ends in '_cm'
    # gets converted to meters and merged into its canonical (meter-based) name,
    # overwriting existing values only where the converted value is not-null.
    # Exclude columns that were padded in step 2b to avoid overwriting canonical columns with NaN.
    padded_set = set(missing_target_cols)
    cm_cols = [c for c in new_df.columns if c.endswith("_cm") and c not in padded_set]
    for col in cm_cols:
        target_name = col[:-3]  # remove '_cm'
        logger.info("Converting %s from cm to meters -> %s", col, target_name)
        converted = new_df[col] / 100.0
        if target_name in new_df.columns:
            new_df[target_name] = converted.fillna(new_df[target_name])
        else:
            new_df[target_name] = converted
        new_df = new_df.drop(columns=[col])

    # 4. Final cast back to GeoDataFrame if input was one or has geometry to preserve methods/CRS
    if isinstance(df, gpd.GeoDataFrame) or "geometry" in new_df.columns:
        # Ensure geometry is actually geometry objects and not WKT strings
        if "geometry" in new_df.columns:
            from shapely import wkt

            first_val = new_df["geometry"].iloc[0] if not new_df.empty else None
            if isinstance(first_val, str):
                new_df["geometry"] = new_df["geometry"].apply(
                    lambda x: wkt.loads(x) if isinstance(x, str) else x
                )

        # If df had CRS, preserve it
        crs = df.crs if hasattr(df, "crs") else "EPSG:4326"
        new_df = gpd.GeoDataFrame(new_df, geometry="geometry", crs=crs)

    return new_df


def process_fairway_geometry(fw_row, lock_row, buffer_dist=0, openings_data=None):
    """
    Calculate fairway segments and distance using metric projection (EPSG:28992).
    If openings_data is provided, expand buffer_dist to encompass the farthest opening.
    """
    fairway_data = {}

    # Extract geometries safely
    from shapely import wkt

    fw_geom = fw_row.geometry if hasattr(fw_row, "geometry") else None
    if isinstance(fw_geom, str):
        fw_geom = wkt.loads(fw_geom)

    lock_geom = lock_row.geometry if hasattr(lock_row, "geometry") else None
    if isinstance(lock_geom, str):
        lock_geom = wkt.loads(lock_geom)

    if not fw_geom or not lock_geom:
        return fairway_data

    # Accurate Spatial Projection (EPSG:28992) for metric calculations
    gs_lock = gpd.GeoSeries([lock_geom], crs="EPSG:4326").to_crs("EPSG:28992")
    gs_fw = gpd.GeoSeries([fw_geom], crs="EPSG:4326").to_crs("EPSG:28992")

    lock_point_rd = gs_lock.iloc[0]
    fw_line_rd = gs_fw.iloc[0]

    if lock_point_rd.geom_type != "Point":
        lock_point_rd = lock_point_rd.centroid

    # Project lock point to line (in meters)
    projected_dist = fw_line_rd.project(lock_point_rd)
    fairway_data["lock_to_fairway_distance"] = fw_line_rd.distance(lock_point_rd)

    # Dynamic buffer expansion based on associated bridge openings
    max_offset = buffer_dist
    if openings_data:
        for op in openings_data:
            op_geom_wkt = op.get("geometry")
            if not op_geom_wkt:
                continue
            op_geom = wkt.loads(op_geom_wkt)
            gs_op = gpd.GeoSeries([op_geom], crs="EPSG:4326").to_crs("EPSG:28992")
            op_point_rd = gs_op.iloc[0]
            if op_point_rd.geom_type != "Point":
                op_point_rd = op_point_rd.centroid

            op_proj_dist = fw_line_rd.project(op_point_rd)
            dist_from_lock = abs(op_proj_dist - projected_dist)

            # Check available space on the fairway section to move the node back
            if op_proj_dist >= projected_dist:
                space_left = fw_line_rd.length - op_proj_dist
            else:
                space_left = op_proj_dist

            target_margin = 100
            actual_margin = min(target_margin, space_left)
            max_offset = max(max_offset, dist_from_lock + actual_margin)

    total_len = fw_line_rd.length
    # Split with offset (gap for the structure complex)
    dist_before = max(0, projected_dist - max_offset)
    dist_after = min(total_len, projected_dist + max_offset)

    # Convert back to WGS84 by interpolating on the original WGS84 line
    # interpolating relative distances on WGS84 line is robust
    geom_before = substring(fw_geom, 0, (dist_before / total_len) * fw_geom.length)
    geom_after = substring(
        fw_geom, (dist_after / total_len) * fw_geom.length, fw_geom.length
    )

    if geom_before:
        fairway_data["geometry_before_wkt"] = geom_before.wkt
    if geom_after:
        fairway_data["geometry_after_wkt"] = geom_after.wkt

    return fairway_data


def find_nearby_berths(
    lock_row,
    berths_gdf,
    fairway_geom_before,
    fairway_geom_after,
    max_dist_m=None,
    allowed_categories=None,
    allowed_fairways=None,
    disallowed_sections=None,
    sections_gdf=None,
):
    """
    Find berths associated with the lock's fairway and determine if they are before or after.
    Enforces a strict distance check (default from settings) and category filtering.
    """
    if max_dist_m is None:
        max_dist_m = settings.BERTH_MATCH_MAX_DIST_M

    if allowed_categories is None:
        allowed_categories = ["WAITING_AREA"]

    nearby = []
    if berths_gdf is None:
        return nearby

    candidates = berths_gdf.copy()

    # Filter by category (if present)
    if "category" in candidates.columns and allowed_categories:
        candidates = candidates[
            candidates["category"].isna()
            | candidates["category"].isin(allowed_categories)
        ]

    # Filter by allowed FairwayIDs (normalized to strings for robust matching)
    if allowed_fairways and "fairway_id" in candidates.columns:
        allowed_fairways_str = [stringify_id(f) for f in allowed_fairways]
        candidates = candidates[
            candidates["fairway_id"].apply(stringify_id).isin(allowed_fairways_str)
        ]

    if candidates.empty:
        return nearby

    lock_geom = lock_row.geometry if hasattr(lock_row, "geometry") else None
    if not lock_geom:
        return nearby
    lock_point = lock_geom if isinstance(lock_geom, Point) else lock_geom.centroid

    # 1. Spatial pre-filter using spatial index (if available)
    # Buffer in degrees (approximate) for the spatial query
    # 1000m is roughly 0.01 degrees at the equator, but more at higher latitudes
    if candidates.sindex is not None:
        # Use 80000 instead of 111000 to be more generous at higher latitudes (like NL)
        buffer_deg = max_dist_m / 80000.0
        possible_matches_index = candidates.sindex.query(
            lock_point.buffer(buffer_deg), predicate="intersects"
        )
        candidates = candidates.iloc[possible_matches_index]

    if candidates.empty:
        return nearby

    geod = Geod(ellps="WGS84")
    disallowed_mask = _build_disallowed_mask(disallowed_sections, sections_gdf)
    geom_before = _parse_line_geom(fairway_geom_before)
    geom_after = _parse_line_geom(fairway_geom_after)

    for _, berth in candidates.iterrows():
        is_nearby = False
        dist_m = None

        if not berth.geometry:
            continue

        if disallowed_mask and disallowed_mask.intersects(berth.geometry):
            continue

        berth_point = (
            berth.geometry
            if isinstance(berth.geometry, Point)
            else berth.geometry.centroid
        )

        if lock_point and berth_point:
            _, _, dist_m = geod.inv(
                lock_point.x, lock_point.y, berth_point.x, berth_point.y
            )
            if dist_m <= max_dist_m:
                is_nearby = True

        if not is_nearby:
            continue

        nearby.append(_collect_berth_attrs(berth, geom_before, geom_after, dist_m))

    return nearby


def find_chamber_doors(chamber_geom, split_point, merge_point):
    """
    Find the entrance and exit points (doors) of a chamber.
    Calculated as the nearest points on the chamber boundary to the split and merge points.
    """
    if not chamber_geom or not split_point or not merge_point:
        return None, None

    # Ensure we work with the boundary for polygons
    target_geom = (
        chamber_geom.boundary
        if chamber_geom.geom_type in ["Polygon", "MultiPolygon"]
        else chamber_geom
    )

    # Door 1: Nearest to split_point (upstream/start)
    door_start = nearest_points(target_geom, split_point)[0]

    # Door 2: Nearest to merge_point (downstream/end)
    door_end = nearest_points(target_geom, merge_point)[0]

    return door_start, door_end


class NumpyEncoder(json.JSONEncoder):
    """JSON encoder supporting NumPy scalars and arrays."""

    def default(self, obj):
        if isinstance(obj, np.ndarray):
            return obj.tolist()
        if isinstance(obj, np.integer):
            return int(obj)
        if isinstance(obj, np.floating):
            return float(obj)
        if isinstance(obj, np.bool_):
            return bool(obj)
        return super().default(obj)


def dump_json_artifact(records: Any, path: pathlib.Path) -> pathlib.Path:
    """Serialize ``records`` to ``path`` using ``NumpyEncoder``."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2, cls=NumpyEncoder)
    logger.info("Saved JSON artifact to %s", path)
    return path


def load_json_artifact(path: pathlib.Path) -> Any:
    """Load a JSON artifact from ``path``."""
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    return data


def save_gdf_outputs(
    gdf: gpd.GeoDataFrame, output_dir: pathlib.Path, name: str
) -> None:
    """Save a GeoDataFrame as both GeoJSON and GeoParquet with stringified IDs."""
    if gdf is None or gdf.empty:
        logger.warning(
            "Output DataFrame for '%s' is empty or None. Skipping export.", name
        )
        return

    schema = load_schema()
    id_cols = schema.get("identifiers", {}).get("columns", [])
    out_gdf = gdf.copy()
    for col in id_cols:
        if col in out_gdf.columns:
            out_gdf[col] = out_gdf[col].apply(stringify_id)

    output_dir.mkdir(parents=True, exist_ok=True)
    out_gdf.to_file(output_dir / f"{name}.geojson", driver="GeoJSON")
    out_gdf.to_parquet(output_dir / f"{name}.geoparquet")
    logger.info("Saved %d %s features to %s", len(out_gdf), name, output_dir)
