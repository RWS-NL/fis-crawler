import logging
import pathlib
from typing import Any, Dict, List, Optional, Tuple

import geopandas as gpd
import pandas as pd
import pyproj
from pyproj import Geod
from shapely import wkt
from shapely.geometry import LineString, Point, mapping
from shapely.ops import transform

from fis import settings, utils
from fis.graph.enrich_fis import (
    _KM_TOLERANCE,
    _build_sections_by_route,
    _harbour_leaf_position,
    _km_range_for_row,
    _load_harbour_overrides,
)

logger = logging.getLogger(__name__)
geod = Geod(ellps="WGS84")


def _read_vinharbour_gdf(export_dir: pathlib.Path) -> gpd.GeoDataFrame:
    """Read ``vinharbour`` from ``export_dir`` as an EPSG:4326 GeoDataFrame."""
    gpq = export_dir / "vinharbour.geoparquet"
    pq = export_dir / "vinharbour.parquet"
    if gpq.exists():
        gdf = gpd.read_parquet(gpq)
        return gdf
    if pq.exists():
        df = pd.read_parquet(pq)
        if "geometry" not in df.columns and "Geometry" in df.columns:
            df = df.copy()
            df["geometry"] = gpd.GeoSeries.from_wkt(df["Geometry"])
        gdf = gpd.GeoDataFrame(df, geometry="geometry", crs="EPSG:4326")
        return gdf
    empty_gdf = gpd.GeoDataFrame(
        columns=["geometry"], geometry="geometry", crs="EPSG:4326"
    )
    return empty_gdf


def _section_lookup(sections: pd.DataFrame) -> Dict[str, Any]:
    """Index section rows by stringified section ID."""
    by_id: Dict[str, Any] = {}
    if sections is None or sections.empty:
        return by_id
    for _, row in sections.iterrows():
        sid = row.get("id", row.get("Id"))
        if sid is not None:
            by_id[utils.stringify_id(sid)] = row
    return by_id


def _line_rd_for_section(sec_row: Any, project_to_rd) -> Optional[LineString]:
    """Return the RD New LineString for a section row, or None."""
    geom = sec_row.get("geometry")
    if geom is None:
        return None
    if isinstance(geom, str):
        geom = wkt.loads(geom)
    if geom.geom_type != "LineString":
        return None
    line_rd = transform(project_to_rd, geom)
    return line_rd


def _resolve_harbour_section_id(
    h_dict: Dict[str, Any],
    raw_id_str: str,
    orig_sec_id: str,
    sec_by_id: Dict[str, Any],
    sections_by_route: Dict[str, List[Tuple[str, float, float]]],
    project_to_rd,
) -> Tuple[str, str]:
    """Resolve ``(section_id, resolution_method)`` using the #215 guarded fallback.

    Keeps ``FairwaySectionId`` as primary, and only reassigns to a section on the
    same ``RouteId`` containing ``RouteKmBegin`` when:
    1. ``route_km_begin`` lies outside the referenced section's km bounds,
    2. the harbour projects onto the start or end of the referenced section, and
    3. the km-matched section is strictly closer in RD New (``EPSG:28992``).
    """
    sec_row = sec_by_id.get(orig_sec_id)
    if sec_row is None:
        return orig_sec_id, "section_id"

    km_range = _km_range_for_row(sec_row)
    route_id = utils.stringify_id(h_dict.get("route_id", h_dict.get("RouteId")))
    route_km_raw = h_dict.get("route_km_begin", h_dict.get("RouteKmBegin"))
    if (
        km_range is None
        or not route_id
        or route_km_raw is None
        or pd.isna(route_km_raw)
    ):
        return orig_sec_id, "section_id"

    # Fast path: harbour km falls inside the referenced section's km bounds.
    route_km = float(route_km_raw)
    if km_range[0] - _KM_TOLERANCE <= route_km <= km_range[1] + _KM_TOLERANCE:
        return orig_sec_id, "section_id"

    h_geom = h_dict.get("geometry")
    if h_geom is None:
        return orig_sec_id, "section_id"
    if isinstance(h_geom, str):
        h_geom = wkt.loads(h_geom)
    if h_geom.geom_type != "Point":
        h_geom = h_geom.centroid
    h_rd = transform(project_to_rd, h_geom)

    orig_line_rd = _line_rd_for_section(sec_row, project_to_rd)
    if orig_line_rd is None:
        return orig_sec_id, "section_id"

    # Only suspect a stale FairwaySectionId when the harbour snaps to its endpoint.
    orig_dist = float(h_rd.distance(orig_line_rd))
    orig_proj = float(orig_line_rd.project(h_rd))
    at_endpoint = (
        orig_proj < settings.HARBOUR_JUNCTION_SNAP_M
        or orig_proj > orig_line_rd.length - settings.HARBOUR_JUNCTION_SNAP_M
    )
    if not at_endpoint:
        return orig_sec_id, "section_id"

    # Search same-route sections covering route_km; require strictly closer distance
    # so harbours with stale RouteKmBegin values are never pulled away.
    best: Optional[Tuple[str, float]] = None
    for cand_sid, km_min, km_max in sections_by_route.get(route_id, ()):
        if not (km_min - _KM_TOLERANCE <= route_km <= km_max + _KM_TOLERANCE):
            continue
        cand_row = sec_by_id.get(cand_sid)
        if cand_row is None:
            continue
        cand_line_rd = _line_rd_for_section(cand_row, project_to_rd)
        if cand_line_rd is None:
            continue
        cand_dist = float(h_rd.distance(cand_line_rd))
        if cand_dist < orig_dist and (best is None or cand_dist < best[1]):
            best = (cand_sid, cand_dist)

    if best is not None:
        logger.warning(
            "Harbour %s: FairwaySectionId '%s' (%.1fm) reassigned to '%s' (%.1fm) via RouteId '%s'.",
            raw_id_str,
            orig_sec_id,
            orig_dist,
            best[0],
            best[1],
            route_id,
        )
        result = (best[0], "route_km_fallback")
        return result

    result = (orig_sec_id, "section_id")
    return result


def prepare_harbour_dropins(
    harbours_gdf: gpd.GeoDataFrame,
    sections: pd.DataFrame,
) -> List[Dict[str, Any]]:
    """Convert a ``vinharbour`` GeoDataFrame into drop-in dicts with resolved sections."""
    if harbours_gdf is None or harbours_gdf.empty:
        return []

    project_to_rd = pyproj.Transformer.from_crs(
        "EPSG:4326", settings.PROJECTED_CRS, always_xy=True
    ).transform
    sec_by_id = _section_lookup(sections)
    sections_by_route = _build_sections_by_route(sections)
    overrides = _load_harbour_overrides()

    harbours_list: List[Dict[str, Any]] = []
    for _, row in harbours_gdf.iterrows():
        h_dict = row.to_dict()
        raw_id = h_dict.get("id", h_dict.get("Id"))
        if raw_id is None:
            continue
        raw_id_str = utils.stringify_id(raw_id)
        h_dict["id"] = raw_id

        orig_sec_id = utils.stringify_id(
            h_dict.get("section_id", h_dict.get("FairwaySectionId"))
        )
        override = overrides.get(raw_id_str)
        if override:
            if override.get("lon") is not None and override.get("lat") is not None:
                h_dict["geometry"] = Point(
                    float(override["lon"]), float(override["lat"])
                )
            if override.get("name"):
                h_dict["Name"] = str(override["name"])
                h_dict["name"] = str(override["name"])
            resolved_sec_id = (
                utils.stringify_id(override.get("section_id")) or orig_sec_id
            )
            method = "manual_override"
        else:
            if not orig_sec_id:
                logger.warning(
                    "Harbour %s has no FairwaySectionId; skipping.", raw_id_str
                )
                continue
            resolved_sec_id, method = _resolve_harbour_section_id(
                h_dict,
                raw_id_str,
                orig_sec_id,
                sec_by_id,
                sections_by_route,
                project_to_rd,
            )

        if not resolved_sec_id or resolved_sec_id not in sec_by_id:
            logger.warning(
                "Harbour %s references section '%s' which is not in sections; skipping.",
                raw_id_str,
                resolved_sec_id,
            )
            continue

        geom = h_dict.get("geometry")
        if geom is None:
            continue
        if isinstance(geom, str):
            geom = wkt.loads(geom)
        if geom.geom_type != "Point":
            geom = geom.centroid

        h_dict["FairwaySectionId"] = resolved_sec_id
        h_dict["section_id"] = resolved_sec_id
        h_dict["orig_section_id"] = orig_sec_id
        h_dict["resolution_method"] = method
        h_dict["geometry"] = geom.wkt
        h_dict["source_geometry_wkt"] = geom.wkt
        harbours_list.append(h_dict)

    return harbours_list


def load_harbour_dropins(
    export_dir: pathlib.Path,
    sections: pd.DataFrame,
    bbox: Optional[Tuple[float, float, float, float]] = None,
) -> List[Dict[str, Any]]:
    """Load and prepare ``vinharbour`` drop-ins from ``export_dir``."""
    harbours_gdf = _read_vinharbour_gdf(export_dir)
    if harbours_gdf.empty:
        return []
    if bbox is not None:
        import shapely.geometry

        bbox_poly = shapely.geometry.box(*bbox)
        mask = harbours_gdf.geometry.intersects(bbox_poly)
        harbours_gdf = harbours_gdf[mask].copy()
    prepared = prepare_harbour_dropins(harbours_gdf, sections)
    return prepared


def generate_harbour_graph_features(harbours: List[Dict[str, Any]]) -> List[Dict]:
    """Generate node and access-edge features for harbours.

    Harbours within ``HARBOUR_JUNCTION_SNAP_M`` of a section endpoint attach
    directly to the existing junction (``connection_node_id``); interior harbours
    attach to a ``harbour_<id>_connection`` node created during splicing. Each
    harbour leaf is placed at least ``HARBOUR_MIN_ACCESS_LENGTH_M`` from the
    fairway.
    """
    project_to_rd = pyproj.Transformer.from_crs(
        "EPSG:4326", settings.PROJECTED_CRS, always_xy=True
    ).transform
    project_to_4326 = pyproj.Transformer.from_crs(
        settings.PROJECTED_CRS, "EPSG:4326", always_xy=True
    ).transform

    features: List[Dict] = []
    for harbour in harbours:
        raw_id = harbour.get("id", harbour.get("Id"))
        if raw_id is None:
            raise ValueError(f"Harbour missing 'id'/'Id': {harbour}")
        hid_str = utils.stringify_id(raw_id)

        conn_wkt = harbour.get("connection_geometry")
        if not conn_wkt:
            logger.warning(
                "Harbour %s missing 'connection_geometry'; skipping.", hid_str
            )
            continue

        conn_pt = wkt.loads(conn_wkt)
        harbour_geom = harbour.get("geometry")
        if not harbour_geom:
            raise ValueError(f"Harbour {hid_str} missing 'geometry'.")
        source_pt = (
            wkt.loads(harbour_geom) if isinstance(harbour_geom, str) else harbour_geom
        )
        if source_pt.geom_type != "Point":
            source_pt = source_pt.centroid

        # Ensure the harbour leaf sits at least HARBOUR_MIN_ACCESS_LENGTH_M off the fairway.
        fairway_wkt = harbour.get("fairway_line_wkt")
        if fairway_wkt:
            line_rd = transform(project_to_rd, wkt.loads(fairway_wkt))
            conn_rd = transform(project_to_rd, conn_pt)
            source_rd = transform(project_to_rd, source_pt)
            leaf_rd = _harbour_leaf_position(source_rd, conn_rd, line_rd)
            harbour_pt = transform(project_to_4326, leaf_rd)
        else:
            harbour_pt = source_pt

        # Reuse the section endpoint or shared cluster junction when already set;
        # otherwise emit a new connection node on the spliced fairway.
        existing_conn = harbour.get("connection_node_id")
        if existing_conn:
            conn_id = utils.stringify_id(existing_conn)
        else:
            conn_id = f"harbour_{hid_str}_connection"
            features.append(
                {
                    "type": "Feature",
                    "geometry": mapping(conn_pt),
                    "properties": {
                        "id": conn_id,
                        "feature_type": "node",
                        "node_type": "junction",
                        "node_id": conn_id,
                    },
                }
            )

        # Support both raw FIS ("Code") and normalized canonical ("code") ISRS fields.
        isrs_id = str(
            harbour.get("isrs_id") or harbour.get("code") or harbour.get("Code") or ""
        )
        locode = str(harbour.get("locode") or harbour.get("UnLocationCode") or "")
        # Fall back to the 5-character UN/LOCODE prefix of the ISRS code when absent.
        if len(locode) < 5 and len(isrs_id) >= 5:
            locode = isrs_id[:5]

        h_name = str(
            harbour.get("name") or harbour.get("Name") or "Unnamed Harbour"
        ).strip()
        node_props: Dict[str, Any] = {
            "id": f"harbour_{hid_str}",
            "feature_type": "node",
            "node_type": "harbour",
            "node_id": f"harbour_{hid_str}",
            "name": h_name,
            "harbour_id": hid_str,
            "locode": locode,
            "isrs_id": isrs_id,
            "vin_code": str(harbour.get("vin_code") or harbour.get("VinCode") or ""),
            "city": str(harbour.get("city") or harbour.get("City") or ""),
            "section_id": str(harbour.get("section_id") or ""),
            "orig_section_id": str(harbour.get("orig_section_id") or ""),
            "resolution_method": str(harbour.get("resolution_method") or "section_id"),
            "source_geometry_wkt": str(
                harbour.get("source_geometry_wkt") or source_pt.wkt
            ),
        }
        route_id = utils.stringify_id(harbour.get("route_id", harbour.get("RouteId")))
        if route_id:
            node_props["route_id"] = route_id
        route_km = harbour.get("route_km_begin", harbour.get("RouteKmBegin"))
        if route_km is not None and not pd.isna(route_km):
            node_props["route_km_begin"] = float(route_km)

        features.append(
            {
                "type": "Feature",
                "geometry": mapping(harbour_pt),
                "properties": node_props,
            }
        )

        access_line = LineString([conn_pt, harbour_pt])
        features.append(
            {
                "type": "Feature",
                "geometry": mapping(access_line),
                "properties": {
                    "id": f"harbour_access_{hid_str}",
                    "feature_type": "fairway_segment",
                    "segment_type": "harbour_access",
                    "data_source": "vinharbour",
                    "harbour_id": hid_str,
                    "source_node": conn_id,
                    "target_node": f"harbour_{hid_str}",
                    "length_m": geod.geometry_length(access_line),
                    "name": f"Access to {h_name}",
                },
            }
        )

    return features


def build_harbours_gdf(harbours: List[Dict[str, Any]]) -> gpd.GeoDataFrame:
    """Build a GeoDataFrame of harbours from the source dicts."""
    if not harbours:
        empty_gdf = gpd.GeoDataFrame(
            columns=["geometry"], geometry="geometry", crs="EPSG:4326"
        )
        return empty_gdf
    rows = []
    for harbour in harbours:
        row = harbour.copy()
        geom_wkt = row.get("geometry")
        if geom_wkt:
            row["geometry"] = (
                wkt.loads(geom_wkt) if isinstance(geom_wkt, str) else geom_wkt
            )
        rows.append(row)
    gdf = gpd.GeoDataFrame(rows, geometry="geometry", crs="EPSG:4326")
    return gdf
