"""Bridge administrative collection (Stage 3) and spatial enrichment (Stage 4)."""

from typing import Any, Dict, List

import geopandas as gpd
import pandas as pd
from tqdm import tqdm

from fis import settings
from fis.utils import sanitize_attrs, stringify_id


def collect_bridge_complexes(data: Dict[str, Any]) -> List[Dict]:
    """Stage 3: Pure administrative collection of FIS bridges, openings, and schedules."""
    bridges_gdf = data["bridges"]
    openings_df = data["openings"]
    operatingtimes = data["operatingtimes"]

    op_times_map: Dict[Any, Dict] = {}
    if operatingtimes is not None and not operatingtimes.empty:
        for _, row in operatingtimes.iterrows():
            if pd.notna(row["id"]):
                op_times_map[row["id"]] = {
                    "normal_schedules": row["normal_schedules"],
                    "holiday_schedules": row["holiday_schedules"],
                    "exception_schedules": row["exception_schedules"],
                }

    admin_bridges: List[Dict] = []
    for _, bridge in tqdm(
        bridges_gdf.iterrows(),
        total=len(bridges_gdf),
        desc="Collecting bridges (Stage 3)",
        mininterval=2.0,
    ):
        bridge_id = bridge["id"]
        bridge_data = sanitize_attrs(bridge)
        bridge_data["id"] = bridge_id
        bridge_data["feature_type"] = "bridge"
        bridge_data["geometry"] = bridge.geometry.wkt if bridge.geometry else None

        bridge_openings: List[Dict] = []
        openings_match = openings_df[openings_df["parent_id"] == bridge_id]
        for _, op in openings_match.iterrows():
            op_data = sanitize_attrs(op)
            op_data["id"] = op["id"]
            geom_val = op.get("geometry")
            if pd.notna(geom_val):
                if hasattr(geom_val, "wkt"):
                    op_data["geometry"] = geom_val.wkt
                elif isinstance(geom_val, str):
                    op_data["geometry"] = geom_val

            if pd.notna(op["operating_times_id"]):
                op_time_id = op["operating_times_id"]
                if op_time_id in op_times_map:
                    op_data["operating_times"] = op_times_map[op_time_id]
            bridge_openings.append(op_data)

        bridge_data["openings"] = bridge_openings
        admin_bridges.append(bridge_data)

    return admin_bridges


def enrich_bridge_complexes_spatial(
    admin_bridges: List[Dict], data: Dict[str, Any]
) -> List[Dict]:
    """Stage 4 enrichment: attach intersecting sections and DISK bridge structures."""
    bridges_gdf = data["bridges"]
    sections_gdf = data["sections"]
    disk_bridges = data["disk_bridges"]

    disk_bridges_rd = disk_bridges.to_crs(settings.PROJECTED_CRS)
    sections_rd = sections_gdf.to_crs(settings.PROJECTED_CRS)
    bridges_by_id = {stringify_id(row["id"]): row for _, row in bridges_gdf.iterrows()}

    enriched: List[Dict] = []
    for admin in tqdm(
        admin_bridges,
        total=len(admin_bridges),
        desc="Enriching bridges (Stage 4)",
        mininterval=2.0,
    ):
        bridge_row = bridges_by_id.get(stringify_id(admin["id"]))
        if bridge_row is None:
            enriched.append(dict(admin))
            continue

        intersecting_sections: List[Dict] = []
        matched_section_ids = set()

        fsid = bridge_row["section_id"]
        if pd.notna(fsid):
            matches = sections_gdf[sections_gdf["id"] == fsid]
            for _, sec in matches.iterrows():
                sid = sec["id"]
                if sid not in matched_section_ids:
                    s_data = sanitize_attrs(sec)
                    s_data["id"] = sid
                    s_data["relation"] = "direct"
                    intersecting_sections.append(s_data)
                    matched_section_ids.add(sid)

        matched_disk: List[Dict] = []
        if bridge_row.geometry:
            bridge_geom_rd = (
                gpd.GeoSeries([bridge_row.geometry], crs="EPSG:4326")
                .to_crs(settings.PROJECTED_CRS)
                .iloc[0]
            )
            sec_buf = bridge_geom_rd.buffer(settings.BRIDGE_SECTION_MATCH_BUFFER_M)
            for _, sec in sections_gdf[sections_rd.intersects(sec_buf)].iterrows():
                sid = sec["id"]
                if sid not in matched_section_ids:
                    s_data = sanitize_attrs(sec)
                    s_data["id"] = sid
                    s_data["relation"] = "overlap"
                    intersecting_sections.append(s_data)
                    matched_section_ids.add(sid)

            disk_buf = bridge_geom_rd.buffer(settings.DISK_MATCH_BUFFER_BRIDGE_M)
            for _, db in disk_bridges[disk_bridges_rd.intersects(disk_buf)].iterrows():
                matched_disk.append(sanitize_attrs(db))

        enriched_bridge = {
            **admin,
            "sections": intersecting_sections,
            "disk_bridges": matched_disk,
        }
        enriched.append(enriched_bridge)

    return enriched


def group_bridge_complexes(data: Dict[str, Any]) -> List[Dict]:
    """Group FIS Bridges with their Openings, Sections, Operating Times, and DISK structures."""
    admin_bridges = collect_bridge_complexes(data)
    enriched = enrich_bridge_complexes_spatial(admin_bridges, data)
    return enriched
