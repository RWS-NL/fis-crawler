import logging
from typing import List, Dict, Set, Tuple, Optional, Any

import pandas as pd
import geopandas as gpd
from shapely import wkt
from shapely.geometry import Point, mapping
from tqdm import tqdm
from pyproj import Geod

from fis.splicer import FairwaySplicer, StructureCut
from fis import settings, utils

logger = logging.getLogger(__name__)
geod = Geod(ellps="WGS84")


def splice_graph_with_dropins(
    base_graph: Any,
    dropins_by_section: Dict[Any, List[Dict]],
    embedded_bridges: Dict[str, Dict],
    mode: str = "detailed",
) -> Any:
    """Splice drop-in structures directly into an existing enriched/merged NetworkX graph.

    Only edges whose section ID appears in ``dropins_by_section`` are spliced;
    all untouched edges, border connectors, and enriched attributes
    (``cemt_class``, ``calspeed_*``, ``dim_*``, ``route_km_*``, ``fis_id``,
    ``code``) are preserved on the resulting fairway segments.
    """
    graph = base_graph.copy()
    embedded_ids = {str(k) for k in embedded_bridges.keys()}
    projected_crs = settings.PROJECTED_CRS

    # Index graph edges by any section identifier used in FIS, enriched, or EURIS graphs.
    edge_by_sec_id: Dict[str, Tuple[Any, Any]] = {}
    for u, v, d in graph.edges(data=True):
        for key_col in ("fis_id", "id", "Id", "code", "section_id"):
            val = d.get(key_col)
            if val is not None:
                edge_by_sec_id.setdefault(utils.stringify_id(val), (u, v))

    for sid, dropins_on_sec in dropins_by_section.items():
        edge_key = edge_by_sec_id.get(utils.stringify_id(sid))
        if edge_key is None:
            continue

        u, v = edge_key
        if not graph.has_edge(u, v):
            continue
        edge_attrs = dict(graph[u][v])
        line_geom = edge_attrs.get("geometry")
        if line_geom is None and edge_attrs.get("geometry_wkt"):
            line_geom = wkt.loads(edge_attrs["geometry_wkt"])
        if line_geom is None or line_geom.geom_type != "LineString":
            continue

        # Orient (u, v) to match line_geom direction so Start/End snapping is consistent.
        u_geom = graph.nodes[u].get("geometry")
        if u_geom is None and graph.nodes[u].get("geometry_wkt"):
            u_geom = wkt.loads(graph.nodes[u]["geometry_wkt"])
        if u_geom is not None and hasattr(u_geom, "x"):
            p_u = Point(u_geom.x, u_geom.y)
            if p_u.distance(Point(line_geom.coords[0])) > p_u.distance(
                Point(line_geom.coords[-1])
            ):
                u, v = v, u

        visible_dropins = [
            d
            for d in dropins_on_sec
            if mode == "simplified" or not _is_embedded(d, embedded_ids)
        ]
        if not visible_dropins:
            continue

        line_rd = (
            gpd.GeoSeries([line_geom], crs="EPSG:4326").to_crs(projected_crs).iloc[0]
        )
        cuts = _generate_structure_cuts(
            line_rd,
            visible_dropins,
            projected_crs,
            mode=mode,
            line_geom=line_geom,
            start_junc=u,
            end_junc=v,
        )
        if not cuts:
            continue

        segments = FairwaySplicer(line_rd).splice(cuts)
        graph.remove_edge(u, v)

        for segment in segments:
            seg_4326 = (
                gpd.GeoSeries([segment.geometry], crs=projected_crs)
                .to_crs("EPSG:4326")
                .iloc[0]
            )
            source_node, is_start_junc = _determine_source_node(
                segment, u, dropins_on_sec, seg_4326
            )
            target_node, is_end_junc = _determine_target_node(
                segment, v, dropins_on_sec, seg_4326
            )
            seg_attrs = edge_attrs.copy()
            seg_attrs["geometry"] = seg_4326
            seg_attrs["geometry_wkt"] = seg_4326.wkt
            seg_attrs["length_m"] = geod.geometry_length(seg_4326)
            seg_attrs["segment_type"] = (
                "clear" if is_start_junc and is_end_junc else "approach_or_exit"
            )
            if source_node not in graph:
                graph.add_node(
                    source_node,
                    id=source_node,
                    node_id=source_node,
                    node_type="junction",
                    feature_type="node",
                    geometry=Point(seg_4326.coords[0]),
                    geometry_wkt=Point(seg_4326.coords[0]).wkt,
                )
            if target_node not in graph:
                graph.add_node(
                    target_node,
                    id=target_node,
                    node_id=target_node,
                    node_type="junction",
                    feature_type="node",
                    geometry=Point(seg_4326.coords[-1]),
                    geometry_wkt=Point(seg_4326.coords[-1]).wkt,
                )
            graph.add_edge(source_node, target_node, **seg_attrs)

    return graph


def splice_fairways(
    sections: pd.DataFrame,
    dropins_by_section: Dict[Any, List[Dict]],
    embedded_bridges: Dict[str, Dict],
    mode: str = "detailed",
) -> List[Dict]:
    """
    Iterates over all fairway sections and splices them into sub-segments
    based on the structures (drop-ins) that lie upon them.

    Approach divergence handling:
    1. Attribute consistency: Splicing logic handles both 'length' (FIS) and
       'dim_usable_length' (EURIS/Standard) attributes via field-agnostic lookups.
    2. Splicing Geometry: For structures provided as Points (common in EURIS),
       the splicer projections handle Point geometries to derive cut distances.
    3. Hierarchy: Embedded bridge logic is shared and applied to any source
       where a bridge is spatially part of a lock complex.
    """
    # Harmonize junction ID column naming between legacy (camelCase) and
    # normalized (snake_case) schemas so downstream code can rely on either.
    # This supports:
    # - EURIS/legacy sources that provide StartJunctionId/EndJunctionId
    # - Normalized inputs (e.g. via schema.toml) that use start_junction_id /
    #   end_junction_id
    if sections is not None:
        # Work on a shallow copy if we are going to add columns, to avoid
        # mutating caller-owned DataFrames unexpectedly.
        needs_alias = any(
            name not in sections.columns
            for name in (
                "StartJunctionId",
                "EndJunctionId",
                "start_junction_id",
                "end_junction_id",
            )
        )
        if needs_alias:
            sections = sections.copy()

        # Create legacy camelCase columns from normalized snake_case when needed.
        if (
            "StartJunctionId" not in sections.columns
            and "start_junction_id" in sections.columns
        ):
            sections["StartJunctionId"] = sections["start_junction_id"]
        if (
            "EndJunctionId" not in sections.columns
            and "end_junction_id" in sections.columns
        ):
            sections["EndJunctionId"] = sections["end_junction_id"]

        # And vice versa: ensure normalized columns exist when only legacy ones
        # are provided (helps any newer code that expects snake_case).
        if (
            "start_junction_id" not in sections.columns
            and "StartJunctionId" in sections.columns
        ):
            sections["start_junction_id"] = sections["StartJunctionId"]
        if (
            "end_junction_id" not in sections.columns
            and "EndJunctionId" in sections.columns
        ):
            sections["end_junction_id"] = sections["EndJunctionId"]

    all_features = []

    sections_gdf = _prepare_sections_gdf(sections)
    embedded_ids = {str(k) for k in embedded_bridges.keys()}

    for _, sec in tqdm(
        sections_gdf.iterrows(),
        total=len(sections_gdf),
        desc="Splicing fairways",
        mininterval=2.0,
    ):
        line_geom = sec.geometry
        if not line_geom or line_geom.is_empty:
            continue

        sid = utils.stringify_id(sec["id"])
        dropins_on_sec = dropins_by_section.get(sid, [])

        visible_dropins = [
            d
            for d in dropins_on_sec
            if mode == "simplified" or not _is_embedded(d, embedded_ids)
        ]

        if not visible_dropins:
            _handle_clear_section(all_features, sec)
            continue

        _slice_section_with_dropins(
            all_features, sec, visible_dropins, dropins_on_sec, mode=mode
        )
    return all_features


def _is_embedded(dropin: Dict, embedded_ids: Set[str]) -> bool:
    if dropin["type"] != "bridge":
        return False
    # If it's a bridge, we expect it to have openings
    for op in dropin["obj"]["openings"]:
        if str(op["id"]) in embedded_ids:
            return True
    return False


def _prepare_sections_gdf(sections: pd.DataFrame) -> gpd.GeoDataFrame:
    if sections is not None and "geometry" in sections.columns:
        sections = sections.copy()
        sections["geometry"] = sections["geometry"].apply(
            lambda x: wkt.loads(x) if isinstance(x, str) else x
        )
    return gpd.GeoDataFrame(sections, geometry="geometry", crs="EPSG:4326")


def _handle_clear_section(all_features, sec):
    sid = utils.stringify_id(sec["id"])
    fairway_id = utils.stringify_id(sec.get("fairway_id"))
    name = sec.get("Name", sec.get("FairwayName"))
    start_junc = sec.get("StartJunctionId")
    end_junc = sec.get("EndJunctionId")
    line_geom = sec.geometry

    source_id = utils.stringify_id(start_junc)
    target_id = utils.stringify_id(end_junc)

    all_features.append(
        {
            "type": "Feature",
            "geometry": mapping(line_geom),
            "properties": {
                "id": f"fairway_segment_section_{sid}",
                "feature_type": "fairway_segment",
                "segment_type": "clear",
                "section_id": sid,
                "fairway_id": fairway_id,
                "name": name,
                "source_node": source_id,
                "target_node": target_id,
                "length_m": geod.geometry_length(line_geom),
            },
        }
    )
    _yield_junction_nodes(all_features, line_geom, True, True, start_junc, end_junc)


def _slice_section_with_dropins(
    all_features, sec, visible_dropins, original_dropins_on_sec, mode="detailed"
):
    line_geom = sec.geometry
    projected_crs = settings.PROJECTED_CRS
    line_rd_series = gpd.GeoSeries([line_geom], crs="EPSG:4326")
    line_rd = line_rd_series.to_crs(projected_crs).iloc[0]

    splicer = FairwaySplicer(line_rd)
    cuts = _generate_structure_cuts(
        line_rd,
        visible_dropins,
        projected_crs,
        mode=mode,
        line_geom=line_geom,
        start_junc=sec.get("StartJunctionId"),
        end_junc=sec.get("EndJunctionId"),
    )
    if not cuts:
        _handle_clear_section(all_features, sec)
        return
    segments = splicer.splice(cuts)

    for i, segment in enumerate(segments):
        seg_4326 = (
            gpd.GeoSeries([segment.geometry], crs=projected_crs)
            .to_crs("EPSG:4326")
            .iloc[0]
        )
        source_node, is_start_junc = _determine_source_node(
            segment, sec.get("StartJunctionId"), original_dropins_on_sec, seg_4326
        )
        target_node, is_end_junc = _determine_target_node(
            segment, sec.get("EndJunctionId"), original_dropins_on_sec, seg_4326
        )

        all_features.append(
            {
                "type": "Feature",
                "geometry": mapping(seg_4326),
                "properties": {
                    "id": f"fairway_segment_section_{utils.stringify_id(sec['id'])}_{i}",
                    "feature_type": "fairway_segment",
                    "segment_type": "clear"
                    if is_start_junc and is_end_junc
                    else "approach_or_exit",
                    "section_id": utils.stringify_id(sec["id"]),
                    "fairway_id": utils.stringify_id(sec.get("fairway_id")),
                    "name": sec.get("Name", sec.get("FairwayName")),
                    "source_node": source_node,
                    "target_node": target_node,
                    "length_m": geod.geometry_length(seg_4326),
                },
            }
        )
        _yield_junction_nodes(
            all_features,
            seg_4326,
            is_start_junc,
            is_end_junc,
            sec.get("StartJunctionId"),
            sec.get("EndJunctionId"),
        )


def _determine_source_node(
    segment: Any, start_junc: Any, dropins: List[Dict], seg_4326: Any
) -> Tuple[Optional[str], bool]:
    is_start = True
    node = utils.stringify_id(start_junc)
    if segment.source_structure_id:
        dtype, did = segment.source_structure_id.split("_", 1)
        did = utils.stringify_id(did)
        if dtype in ("terminal", "berth", "harbour"):
            node = f"{dtype}_{did}_connection"
            _assign_geom_wkt(
                dropins,
                dtype,
                did,
                "connection_geometry",
                Point(seg_4326.coords[0]).wkt,
            )
        else:
            node = f"{dtype}_{did}_merge"
            _assign_geom_wkt(dropins, dtype, did, "geometry_after_wkt", seg_4326.wkt)
        is_start = False
    return node, is_start


def _determine_target_node(
    segment: Any, end_junc: Any, dropins: List[Dict], seg_4326: Any
) -> Tuple[Optional[str], bool]:
    is_end = True
    node = utils.stringify_id(end_junc)
    if segment.target_structure_id:
        dtype, did = segment.target_structure_id.split("_", 1)
        did = utils.stringify_id(did)
        if dtype in ("terminal", "berth", "harbour"):
            node = f"{dtype}_{did}_connection"
            _assign_geom_wkt(
                dropins,
                dtype,
                did,
                "connection_geometry",
                Point(seg_4326.coords[-1]).wkt,
            )
        else:
            node = f"{dtype}_{did}_split"
            _assign_geom_wkt(dropins, dtype, did, "geometry_before_wkt", seg_4326.wkt)
        is_end = False
    return node, is_end


def _generate_structure_cuts(
    line_rd: Any,
    dropins_on_sec: List[Dict],
    projected_crs: str,
    mode: str = "detailed",
    line_geom: Any = None,
    start_junc: Any = None,
    end_junc: Any = None,
) -> List[StructureCut]:
    cuts = []
    # Track interior harbour cut distances on this section so co-located harbours
    # share one connection node and never produce zero-length segments between cuts.
    harbour_clusters: List[Tuple[float, str]] = []
    for dropin in dropins_on_sec:
        obj = dropin["obj"]
        # Use 'topological_anchor' for precise splicing position (e.g. snapped points for EURIS)
        # Fallback to 'geometry' (which might be a Polygon centroid)
        geom_val = obj.get("topological_anchor") or obj.get("geometry")
        if not geom_val:
            raise ValueError(
                f"Drop-in {dropin['type']} {obj.get('id', obj.get('Id'))} has no geometry or topological_anchor. "
                "Cannot calculate splicing position."
            )

        geom = wkt.loads(geom_val) if isinstance(geom_val, str) else geom_val
        geom_rd = gpd.GeoSeries([geom], crs="EPSG:4326").to_crs(projected_crs).iloc[0]
        if geom_rd.geom_type != "Point":
            geom_rd = geom_rd.centroid

        dist = line_rd.project(geom_rd)
        if dropin["type"] == "harbour" and line_geom is not None:
            obj["fairway_line_wkt"] = line_geom.wkt
            # Harbours near a section endpoint attach directly to the existing junction
            # instead of splicing a zero-length segment into the fairway.
            if dist < settings.HARBOUR_JUNCTION_SNAP_M and pd.notna(start_junc):
                obj["connection_node_id"] = utils.stringify_id(start_junc)
                obj["connection_geometry"] = Point(line_geom.coords[0]).wkt
                continue
            if dist > line_rd.length - settings.HARBOUR_JUNCTION_SNAP_M and pd.notna(
                end_junc
            ):
                obj["connection_node_id"] = utils.stringify_id(end_junc)
                obj["connection_geometry"] = Point(line_geom.coords[-1]).wkt
                continue

            # Cluster co-located interior harbours onto a single shared cut/connection.
            shared = next(
                (
                    (c_dist, c_id)
                    for c_dist, c_id in harbour_clusters
                    if abs(dist - c_dist) < settings.HARBOUR_JUNCTION_SNAP_M
                ),
                None,
            )
            if shared is not None:
                shared_dist, shared_id = shared
                conn_4326 = (
                    gpd.GeoSeries([line_rd.interpolate(shared_dist)], crs=projected_crs)
                    .to_crs("EPSG:4326")
                    .iloc[0]
                )
                obj["connection_node_id"] = f"harbour_{shared_id}_connection"
                obj["connection_geometry"] = conn_4326.wkt
                continue
            hid_str = utils.stringify_id(obj.get("id", obj.get("Id")))
            harbour_clusters.append((dist, hid_str))

        if dropin["type"] == "lock":
            buffer_dist = obj.get("fairway_buffer_dist")
            if buffer_dist is None or mode == "simplified":
                max_len = 0.0
                for child in obj.get("locks", []):
                    for ch in child.get("chambers", []):
                        # Support both 'length' (FIS) and 'dim_usable_length' (Standard)
                        length_val = ch.get("dim_usable_length") or ch.get("length")
                        if length_val:
                            max_len = max(max_len, float(length_val))
                buffer_dist = (
                    settings.SIMPLIFIED_LOCK_SPLICING_BUFFER_M
                    if mode == "simplified"
                    else (max_len / 2.0) + settings.DETAILED_LOCK_SPLICING_BUFFER_M
                )
        elif dropin["type"] in ("terminal", "berth", "harbour"):
            buffer_dist = 0.0
        else:
            buffer_dist = settings.BRIDGE_SPLICING_BUFFER_M

        cuts.append(
            StructureCut(
                id=f"{dropin['type']}_{utils.stringify_id(obj.get('id', obj.get('Id')))}",
                geometry=geom_rd,
                projected_distance=dist,
                buffer_distance=buffer_dist,
            )
        )
    return cuts


def _yield_junction_nodes(all_features, line, is_start, is_end, start_junc, end_junc):
    if is_start and pd.notna(start_junc):
        node_id = utils.stringify_id(start_junc)
        all_features.append(
            {
                "type": "Feature",
                "geometry": mapping(Point(line.coords[0])),
                "properties": {
                    "id": node_id,
                    "feature_type": "node",
                    "node_type": "junction",
                    "node_id": node_id,
                },
            }
        )
    if is_end and pd.notna(end_junc):
        node_id = utils.stringify_id(end_junc)
        all_features.append(
            {
                "type": "Feature",
                "geometry": mapping(Point(line.coords[-1])),
                "properties": {
                    "id": node_id,
                    "feature_type": "node",
                    "node_type": "junction",
                    "node_id": node_id,
                },
            }
        )


def _assign_geom_wkt(dropins_list, dtype, did, key, wkt_str):
    did_str = utils.stringify_id(did)
    for dropin in dropins_list:
        if (
            dropin["type"] == dtype
            and utils.stringify_id(dropin["obj"].get("id", dropin["obj"].get("Id")))
            == did_str
        ):
            dropin["obj"][key] = wkt_str
            break
