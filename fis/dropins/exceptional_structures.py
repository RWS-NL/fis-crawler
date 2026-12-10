"""Loader, spatial snapping, and graph feature generation for exceptional navigational structures."""

from __future__ import annotations

import logging
import pathlib
import tomllib
from typing import Any, Dict, List, Optional, Tuple

import geopandas as gpd
import pandas as pd
from shapely import STRtree, wkt
from shapely.geometry import Point, mapping

from fis import settings, utils
from fis.lock.core import _read_geo_or_parquet

logger = logging.getLogger(__name__)

_DEFAULT_EXCEPTIONAL_TYPE = "STW"
_DEFAULT_MAX_SNAP_DISTANCE_M = 500.0


def load_exceptional_structure_overrides(
    mappings_path: Optional[pathlib.Path] = None,
) -> Dict[str, Dict[str, Any]]:
    """Load ``[exceptional_navigational_structures]`` from ``config/lock_bridge_mappings.toml``."""
    if mappings_path is None:
        data = utils.load_lock_bridge_mappings()
    else:
        with open(mappings_path, "rb") as f:
            data = tomllib.load(f)
    raw = data.get("exceptional_navigational_structures", {})
    overrides = {str(k): dict(v) for k, v in raw.items()}
    return overrides


def _to_point_4326(geom: Any) -> Optional[Point]:
    """Normalize a Shapely geometry or WKT string to an EPSG:4326 Point."""
    if geom is None or (isinstance(geom, float) and pd.isna(geom)):
        return None
    parsed = wkt.loads(geom) if isinstance(geom, str) else geom
    if parsed is None or parsed.is_empty:
        return None
    pt = parsed if parsed.geom_type == "Point" else parsed.centroid
    return pt


def _build_section_spatial_index(
    sections: pd.DataFrame,
) -> Tuple[Dict[str, Any], Optional[STRtree], List[str], List[Any]]:
    """Index sections by ID and build a projected ``STRtree`` for nearest-section snapping."""
    sec_by_id: Dict[str, Any] = {}
    sec_ids: List[str] = []
    sec_geoms_4326: List[Any] = []

    if sections is None or sections.empty:
        return sec_by_id, None, sec_ids, sec_geoms_4326

    for _, row in sections.iterrows():
        sid = utils.stringify_id(row.get("id", row.get("Id")))
        if not sid:
            continue
        sec_by_id[sid] = row
        geom = row.get("geometry")
        if geom is None and row.get("geometry_wkt"):
            geom = wkt.loads(row["geometry_wkt"])
        elif isinstance(geom, str):
            geom = wkt.loads(geom)
        if geom is not None and not geom.is_empty:
            sec_ids.append(sid)
            sec_geoms_4326.append(geom)

    if not sec_geoms_4326:
        return sec_by_id, None, sec_ids, sec_geoms_4326

    geoms_rd = list(
        gpd.GeoSeries(sec_geoms_4326, crs="EPSG:4326").to_crs(settings.PROJECTED_CRS)
    )
    tree = STRtree(geoms_rd)
    return sec_by_id, tree, sec_ids, geoms_rd


def _snap_point_to_section(
    pt_4326: Point,
    sec_geom_4326: Any,
) -> Point:
    """Snap an EPSG:4326 point onto ``sec_geom_4326`` in projected coordinates."""
    if isinstance(sec_geom_4326, str):
        sec_geom_4326 = wkt.loads(sec_geom_4326)
    pt_rd = (
        gpd.GeoSeries([pt_4326], crs="EPSG:4326").to_crs(settings.PROJECTED_CRS).iloc[0]
    )
    sec_rd = (
        gpd.GeoSeries([sec_geom_4326], crs="EPSG:4326")
        .to_crs(settings.PROJECTED_CRS)
        .iloc[0]
    )
    snapped_rd = sec_rd.interpolate(sec_rd.project(pt_rd))
    snapped_4326 = (
        gpd.GeoSeries([snapped_rd], crs=settings.PROJECTED_CRS)
        .to_crs("EPSG:4326")
        .iloc[0]
    )
    return snapped_4326


def load_exceptional_structure_dropins(
    export_dir: pathlib.Path,
    sections: pd.DataFrame,
    bbox: Optional[Tuple[float, float, float, float]] = None,
    mappings_path: Optional[pathlib.Path] = None,
    max_snap_distance_m: float = _DEFAULT_MAX_SNAP_DISTANCE_M,
) -> List[Dict[str, Any]]:
    """Load exceptional structures (``STW`` by default) and snap to fairway sections.

    Uses ``FairwaySectionId`` as primary section match and falls back to nearest
    fairway section in ``settings.PROJECTED_CRS`` when missing or absent from
    ``sections``. Weirs (``STW``) are non-navigable by default unless overridden
    in ``[exceptional_navigational_structures]``.
    """
    gdf = _read_geo_or_parquet(export_dir, "exceptionalnavigationalstructure")
    if gdf is None or gdf.empty:
        return []

    overrides = load_exceptional_structure_overrides(mappings_path=mappings_path)

    if bbox is not None:
        import shapely.geometry

        bbox_poly = shapely.geometry.box(*bbox)
        geom_series = gpd.GeoSeries(gdf["geometry"], crs="EPSG:4326")
        gdf = gdf[geom_series.intersects(bbox_poly)].copy()
        if gdf.empty:
            return []

    sec_by_id, tree, sec_ids, sec_geoms_rd = _build_section_spatial_index(sections)

    structures: List[Dict[str, Any]] = []
    for _, row in gdf.iterrows():
        raw_id = row.get("Id", row.get("id"))
        if raw_id is None or (isinstance(raw_id, float) and pd.isna(raw_id)):
            continue
        esid = utils.stringify_id(raw_id)
        override = overrides.get(esid, {})

        raw_type = row.get("StructureType", row.get("structure_type"))
        stype = str(override.get("type") or raw_type or "").strip()
        if stype != _DEFAULT_EXCEPTIONAL_TYPE and esid not in overrides:
            continue

        pt_4326: Optional[Point] = None
        if "geometry" in override and isinstance(override["geometry"], (list, tuple)):
            lat, lon = override["geometry"]
            pt_4326 = Point(float(lon), float(lat))
        else:
            pt_4326 = _to_point_4326(row.get("geometry"))

        if pt_4326 is None:
            logger.warning(
                "Exceptional structure %s has no valid geometry; skipping.", esid
            )
            continue

        raw_sec_id = utils.stringify_id(
            row.get("FairwaySectionId", row.get("section_id"))
        )
        matched_sec_id: Optional[str] = None
        match_method = "unmatched"
        snap_distance_m: Optional[float] = None

        if raw_sec_id and raw_sec_id in sec_by_id:
            matched_sec_id = raw_sec_id
            match_method = "section_id"
        elif tree is not None:
            pt_rd = (
                gpd.GeoSeries([pt_4326], crs="EPSG:4326")
                .to_crs(settings.PROJECTED_CRS)
                .iloc[0]
            )
            nearest_idx = int(tree.nearest(pt_rd))
            dist_m = float(pt_rd.distance(sec_geoms_rd[nearest_idx]))
            if dist_m <= max_snap_distance_m:
                matched_sec_id = sec_ids[nearest_idx]
                match_method = "spatial_nearest"
                snap_distance_m = dist_m

        if matched_sec_id is None:
            logger.warning(
                "Exceptional structure %s (%s) could not be matched to any fairway section within %.1fm.",
                esid,
                row.get("Name", row.get("name")),
                max_snap_distance_m,
            )
            continue

        sec_row = sec_by_id[matched_sec_id]
        sec_geom = sec_row.get("geometry")
        if sec_geom is None and sec_row.get("geometry_wkt"):
            sec_geom = wkt.loads(sec_row["geometry_wkt"])
        conn_pt = _snap_point_to_section(pt_4326, sec_geom)

        navigable = bool(override.get("navigable", False))
        name = override.get("name") or row.get("Name") or row.get("name")
        if isinstance(name, float) and pd.isna(name):
            name = None

        note = row.get("Note", row.get("note"))
        if isinstance(note, float) and pd.isna(note):
            note = None

        isrs_id = row.get("IsrsId", row.get("isrs_id"))
        if isinstance(isrs_id, float) and pd.isna(isrs_id):
            isrs_id = None

        structures.append(
            {
                "id": esid,
                "name": name,
                "structure_type": stype or _DEFAULT_EXCEPTIONAL_TYPE,
                "navigable": navigable,
                "section_id": matched_sec_id,
                "FairwaySectionId": matched_sec_id,
                "geometry": pt_4326.wkt,
                "connection_geometry": conn_pt.wkt,
                "match_method": match_method,
                "snap_distance_m": snap_distance_m,
                "note": note,
                "isrs_id": isrs_id,
            }
        )

    logger.info("Loaded %d exceptional structure drop-ins.", len(structures))
    return structures


def exceptional_structure_node_properties(struct: Dict[str, Any]) -> Dict[str, Any]:
    """Build standardized node attributes for an exceptional structure node."""
    esid = utils.stringify_id(struct.get("id", struct.get("Id")))
    props = {
        "id": f"exceptional_structure_{esid}",
        "feature_type": "node",
        "node_type": "exceptional_structure",
        "node_id": f"exceptional_structure_{esid}",
        "exceptional_structure_id": esid,
        "structure_type": struct.get("structure_type", _DEFAULT_EXCEPTIONAL_TYPE),
        "name": struct.get("name"),
        "navigable": bool(struct.get("navigable", False)),
        "isrs_id": struct.get("isrs_id"),
    }
    return props


def generate_exceptional_structure_graph_features(
    structures: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Generate GeoJSON node features for exceptional structures spliced onto fairway sections."""
    features: List[Dict[str, Any]] = []
    for struct in structures:
        esid = utils.stringify_id(struct.get("id", struct.get("Id")))
        if not esid:
            raise ValueError(f"Exceptional structure missing 'id'/'Id': {struct}")
        conn_wkt = struct.get("connection_geometry") or struct.get("geometry")
        if not conn_wkt:
            logger.warning("Exceptional structure %s missing geometry; skipping.", esid)
            continue
        conn_pt = wkt.loads(conn_wkt) if isinstance(conn_wkt, str) else conn_wkt
        if conn_pt.geom_type != "Point":
            conn_pt = conn_pt.centroid

        features.append(
            {
                "type": "Feature",
                "geometry": mapping(conn_pt),
                "properties": exceptional_structure_node_properties(struct),
            }
        )
    return features


def build_exceptional_structures_gdf(
    structures: List[Dict[str, Any]],
) -> gpd.GeoDataFrame:
    """Build a GeoDataFrame of exceptional structures from loader dicts."""
    if not structures:
        empty_gdf = gpd.GeoDataFrame(
            columns=["geometry"], geometry="geometry", crs="EPSG:4326"
        )
        return empty_gdf
    rows = []
    for struct in structures:
        row = struct.copy()
        geom_wkt = row.get("geometry")
        if geom_wkt:
            row["geometry"] = (
                wkt.loads(geom_wkt) if isinstance(geom_wkt, str) else geom_wkt
            )
        rows.append(row)
    gdf = gpd.GeoDataFrame(rows, geometry="geometry", crs="EPSG:4326")
    return gdf
