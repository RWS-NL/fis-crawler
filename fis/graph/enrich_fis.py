"""FIS graph enrichment functions.

Adds attributes from maximumdimensions, navigability, navigationspeed,
fairwaydepth, fairwaytype, and tidalarea to FIS graph edges.
"""

import logging
import pathlib
from collections import defaultdict
from typing import Optional

import geopandas as gpd
import networkx as nx
import pandas as pd
import pyproj
from pyproj import Geod
from shapely.geometry import LineString, Point
from shapely.ops import transform

from fis import settings, utils
from fis.graph.schema import apply_schema_mapping
from fis.splicer import FairwaySplicer, StructureCut
from fis.utils import normalize_attributes, stringify_id

logger = logging.getLogger(__name__)


def load_fis_node_enrichments(export_dir: pathlib.Path) -> dict[str, gpd.GeoDataFrame]:
    """Load all FIS enrichment datasets (used for both edges and nodes).

    Args:
        export_dir: Path to fis-export directory.

    Returns:
        Dict of dataset name to GeoDataFrame.
    """
    datasets = {}
    required = ["section", "routejunction"]
    optional = [
        "maximumdimensions",
        "navigability",
        "navigationspeed",
        "fairwaydepth",
        "fairwaytype",
        "tidalarea",
        "fairwayclassification",
        "fairwaystatus",
        "mgdtrajectory",
        "fairway",
        "route",
        "vinharbour",
        "aimedlevel",
        "aimedwaterlevel",
        "officiallevel",
    ]

    # Load required datasets
    for name in required:
        path = export_dir / f"{name}.geoparquet"
        if not path.exists():
            raise FileNotFoundError(
                f"Required FIS dataset '{name}.geoparquet' not found in {export_dir}. "
                "Ensure you have run the crawl-fis step."
            )
        datasets[name] = gpd.read_parquet(path)
        logger.info("Loaded required dataset %s: %d records", name, len(datasets[name]))

    # Load optional datasets. Following the dataset file naming conventions (see
    # NAMING_CONVENTIONS.md §3.2), spatial datasets are exported as '.geoparquet'
    # and non-spatial/tabular datasets as '.parquet'. We probe for '.geoparquet'
    # first and fall back to '.parquet'. If neither representation exists on disk,
    # the optional dataset is absent from the crawl and we log a warning and skip.
    for name in optional:
        path = export_dir / f"{name}.geoparquet"
        is_geo = True
        if not path.exists():
            path = export_dir / f"{name}.parquet"
            is_geo = False
        if not path.exists():
            logger.warning("Optional FIS dataset missing: %s", name)
            continue

        if is_geo:
            df = gpd.read_parquet(path)
            if "geometry" in df.columns and "Geometry" in df.columns:
                df = df.drop(columns=["Geometry"])
            datasets[name] = df
        else:
            datasets[name] = pd.read_parquet(path)
        if name == "vinharbour":
            datasets[name] = normalize_attributes(datasets[name], "harbours")
        logger.info("Loaded optional dataset %s: %d records", name, len(datasets[name]))

    return datasets


def match_by_geometry(
    sections: gpd.GeoDataFrame,
    data: Optional[gpd.GeoDataFrame],
    columns: list[str],
    prefix: str,
) -> pd.DataFrame:
    """Match data to sections by exact geometry WKT.

    Args:
        sections: Sections GeoDataFrame with Id column.
        data: Optional Data GeoDataFrame to match.
        columns: Columns to extract from data.
        prefix: Prefix to add to column names.

    Returns:
        DataFrame indexed by section Id with prefixed columns.
    """
    if data is None:
        return pd.DataFrame(index=sections["Id"])

    if data.empty:
        raise ValueError(f"Data provided for {prefix} geometry matching is empty.")

    available = [c for c in columns if c in data.columns]
    if not available:
        return pd.DataFrame(index=sections["Id"])

    # Use geometry WKT as join key
    sections = sections.copy()
    sections["_geom_key"] = sections.geometry.apply(lambda g: g.wkt)

    data = data.copy()
    data["_geom_key"] = data.geometry.apply(lambda g: g.wkt)

    # Select and deduplicate
    data_select = data[["_geom_key"] + available].drop_duplicates("_geom_key")
    data_select = data_select.rename(columns={c: f"{prefix}{c}" for c in available})

    # Join
    result = (
        sections[["Id", "_geom_key"]]
        .merge(data_select, on="_geom_key", how="left")
        .drop(columns=["_geom_key"])
        .set_index("Id")
    )

    matched = result.notna().any(axis=1).sum()
    logger.info("Matched %d sections by geometry for %s", matched, prefix)

    return result


def match_by_route_km(
    sections: gpd.GeoDataFrame,
    data: Optional[gpd.GeoDataFrame],
    columns: list[str],
    prefix: str,
) -> pd.DataFrame:
    """Match data to sections by RouteId and overlapping km ranges.

    Uses range overlap: section [km_begin, km_end] overlaps data [km_begin, km_end]
    when they share the same RouteId.

    Args:
        sections: Sections with RouteId, RouteKmBegin, RouteKmEnd.
        data: Optional Data with same columns.
        columns: Columns to extract.
        prefix: Prefix for output columns.

    Returns:
        DataFrame indexed by section Id with prefixed columns.
    """
    if data is None:
        return pd.DataFrame(index=sections["Id"])

    if data.empty:
        raise ValueError(f"Data provided for {prefix} route/km matching is empty.")

    # Check required columns
    required = ["RouteId", "RouteKmBegin", "RouteKmEnd"]
    for col in required:
        if col not in sections.columns or col not in data.columns:
            logger.warning("Missing %s column for route/km matching", col)
            return pd.DataFrame(index=sections["Id"])

    available = [c for c in columns if c in data.columns]
    if not available:
        return pd.DataFrame(index=sections["Id"])

    # Build section index
    sections = sections.copy()
    sections = sections.dropna(subset=["RouteId", "RouteKmBegin", "RouteKmEnd"])

    data = data.copy()
    data = data.dropna(subset=["RouteId", "RouteKmBegin", "RouteKmEnd"])

    # Group data by RouteId for efficient lookup
    data_by_route = data.groupby("RouteId")

    results = []
    for _, section in sections.iterrows():
        section_id = section["Id"]
        route_id = section["RouteId"]
        s_begin = min(section["RouteKmBegin"], section["RouteKmEnd"])
        s_end = max(section["RouteKmBegin"], section["RouteKmEnd"])

        if route_id not in data_by_route.groups:
            continue

        route_data = data_by_route.get_group(route_id)

        # Find overlapping records
        for _, row in route_data.iterrows():
            d_begin = min(row["RouteKmBegin"], row["RouteKmEnd"])
            d_end = max(row["RouteKmBegin"], row["RouteKmEnd"])

            # Overlap check: ranges overlap if not (s_end < d_begin or d_end < s_begin)
            if not (s_end < d_begin or d_end < s_begin):
                result_row = {"Id": section_id}
                for col in available:
                    result_row[f"{prefix}{col}"] = row[col]
                results.append(result_row)
                break  # Take first match

    if not results:
        return pd.DataFrame(index=sections["Id"])

    result_df = pd.DataFrame(results).drop_duplicates("Id").set_index("Id")

    # Reindex to include all section IDs
    all_ids = sections["Id"].unique()
    result_df = result_df.reindex(all_ids)

    matched = result_df.notna().any(axis=1).sum()
    logger.info("Matched %d sections by route/km for %s", matched, prefix)

    return result_df


def build_fis_edge_enrichments(datasets: dict[str, gpd.GeoDataFrame]) -> pd.DataFrame:
    """Build enrichment lookup by joining all datasets to sections.

    Args:
        datasets: Dict of dataset name to GeoDataFrame.

    Returns:
        DataFrame indexed by section Id with all enrichment columns.
    """
    sections = datasets["section"]

    # Geometry-based matching
    maxdim_cols = [
        "GeneralDepth",
        "GeneralLength",
        "GeneralWidth",
        "GeneralHeight",
        "SeaFairingDepth",
        "SeaFairingLength",
        "SeaFairingWidth",
        "SeaFairingHeight",
        "PushedDepth",
        "PushedLength",
        "PushedWidth",
        "CoupledDepth",
        "CoupledLength",
        "CoupledWidth",
        "WidePushedDepth",
        "WidePushedLength",
        "WidePushedWidth",
        "WidePushedHeight",
        "Note",
    ]
    maxdim_df = match_by_route_km(
        sections, datasets.get("maximumdimensions"), maxdim_cols, "dim_"
    )

    nav_cols = ["Classification", "Code", "Description"]
    nav_df = match_by_route_km(sections, datasets.get("navigability"), nav_cols, "nav_")
    # Add cemt_class alias
    if "nav_Code" in nav_df.columns:
        nav_df["cemt_class"] = nav_df["nav_Code"]

    # Route/km-based matching
    speed_cols = [
        "Speed",
        "MaxSpeedUp",
        "MaxSpeedDown",
        "CalibratedSpeedUp",
        "CalibratedSpeedDown",
        "CalibratedSpeedConvoyUp",
        "CalibratedSpeedConvoyDown",
        "MaxSpeedConvoyUp",
        "MaxSpeedConvoyDown",
        "SpeedConvoy",
    ]
    speed_df = match_by_route_km(
        sections, datasets.get("navigationspeed"), speed_cols, "speed_"
    )

    depth_cols = ["MinimalDepthLowerLimit", "MinimalDepthUpperLimit", "ReferenceLevel"]
    depth_df = match_by_route_km(
        sections, datasets.get("fairwaydepth"), depth_cols, "depth_"
    )

    type_cols = ["CharacterTypeCode"]
    type_df = match_by_route_km(
        sections, datasets.get("fairwaytype"), type_cols, "type_"
    )

    # Tidal area - just mark as boolean
    tidal_df = match_by_route_km(
        sections, datasets.get("tidalarea"), ["Name"], "tidal_"
    )
    if "tidal_Name" in tidal_df.columns:
        tidal_df["is_tidal"] = tidal_df["tidal_Name"].notna()
        tidal_df = tidal_df.drop(columns=["tidal_Name"])

    # Fairway classification (HTA/HVW)
    fwc_cols = ["TypeDescription", "Type"]
    fwc_df = match_by_route_km(
        sections, datasets.get("fairwayclassification"), fwc_cols, "fwc_"
    )

    # Fairway status
    status_cols = ["TrajectCode", "StatusCode", "StatusDescription", "Note"]
    status_df = match_by_route_km(
        sections, datasets.get("fairwaystatus"), status_cols, "status_"
    )

    # MGD Trajectory
    mgd_cols = ["FromTo"]
    mgd_df = match_by_route_km(
        sections, datasets.get("mgdtrajectory"), mgd_cols, "mgd_"
    )

    # Fairway number (join by FairwayId)
    fairway = datasets.get("fairway")
    if (
        fairway is not None
        and not fairway.empty
        and {"Id", "FairwayNumber"}.issubset(fairway.columns)
        and "FairwayId" in sections.columns
    ):
        fairway_df = (
            sections[["Id", "FairwayId"]]
            .merge(
                fairway[["Id", "FairwayNumber"]].rename(columns={"Id": "FairwayId"}),
                on="FairwayId",
                how="left",
            )
            .set_index("Id")[["FairwayNumber"]]
        )
    else:
        fairway_df = pd.DataFrame(index=sections["Id"], columns=["FairwayNumber"])

    # Route code and WaterName (join by RouteId)
    route = datasets.get("route")
    if (
        route is not None
        and not route.empty
        and {"Id", "Code", "WaterName"}.issubset(route.columns)
        and "RouteId" in sections.columns
    ):
        route_df = (
            sections[["Id", "RouteId"]]
            .merge(
                route[["Id", "Code", "WaterName"]].rename(columns={"Id": "RouteId"}),
                on="RouteId",
                how="left",
            )
            .set_index("Id")[["Code", "WaterName"]]
        )
    else:
        route_df = pd.DataFrame(index=sections["Id"], columns=["Code", "WaterName"])

    # Aimed Level (streefpeil)
    aimedlevel = datasets.get("aimedlevel")
    officiallevel = datasets.get("officiallevel")
    if aimedlevel is not None and not aimedlevel.empty:
        if officiallevel is not None and not officiallevel.empty:
            ol_rename = officiallevel[["Id", "Name"]].rename(
                columns={"Id": "OfficialLevelId", "Name": "OfficialLevelName"}
            )
            aimedlevel = aimedlevel.copy()
            aimedlevel["OfficialLevelId"] = aimedlevel["OfficialLevelId"].apply(
                utils.stringify_id
            )
            ol_rename["OfficialLevelId"] = ol_rename["OfficialLevelId"].apply(
                utils.stringify_id
            )
            aimedlevel = aimedlevel.merge(ol_rename, on="OfficialLevelId", how="left")
            datasets["aimedlevel"] = aimedlevel

    aimed_cols = ["Value", "OfficialLevelName"]
    aimed_df = match_by_route_km(
        sections, datasets.get("aimedlevel"), aimed_cols, "aimed_"
    )

    # Aimed Water Level deviations and average level
    aimedwater_cols = [
        "MaximumNegativeDeviation",
        "MaximumPositiveDeviation",
        "AverageLevel",
    ]
    aimedwater_df = match_by_route_km(
        sections, datasets.get("aimedwaterlevel"), aimedwater_cols, "aimedwater_"
    )

    # Combine all enrichment
    enrichment = pd.concat(
        [
            maxdim_df,
            nav_df,
            speed_df,
            depth_df,
            type_df,
            tidal_df,
            fwc_df,
            status_df,
            mgd_df,
            fairway_df,
            route_df,
            aimed_df,
            aimedwater_df,
        ],
        axis=1,
    )

    # Map enrichment columns to canonical names early
    schema = utils.load_schema()
    mappings = schema.get("attributes", {}).get("edges", {})

    # Create mapping for enrichment columns (which have prefixes)
    # This ensures dim_GeneralWidth -> dim_width, speed_Speed -> maxspeed, etc.
    rename_map = {}
    for col in enrichment.columns:
        if col in mappings:
            rename_map[col] = mappings[col]

    if rename_map:
        # If multiple source columns map to same canonical name, we might lose data
        # but the schema expects unique canonical names.
        enrichment = enrichment.rename(columns=rename_map)

    # Summary stats
    for prefix, desc in [
        ("dim_", "dimensions"),
        ("cemt_", "CEMT"),
        ("maxspeed", "speed"),
        ("depth_", "depth"),
        ("fairway_type", "type"),
        ("is_tidal", "tidal"),
        ("fwc_", "fairway_classification"),
        ("status_", "status"),
        ("mgd_", "MGD"),
        ("fairway_number", "fairway_number"),
        ("route_code", "route_code"),
        ("water_name", "water_name"),
        ("aimed", "aimed levels"),
    ]:
        cols = [c for c in enrichment.columns if c.startswith(prefix)]
        if cols:
            count = enrichment[cols].notna().any(axis=1).sum()
            logger.info("Total sections with %s: %d", desc, count)

    return enrichment


def enrich_fis_graph(
    graph: nx.Graph,
    sections: gpd.GeoDataFrame,
    edge_enrichments: pd.DataFrame,
    node_enrichments: Optional[dict[str, gpd.GeoDataFrame]] = None,
) -> nx.Graph:
    """Add enrichment attributes to FIS graph edges and nodes.

    Args:
        graph: FIS networkx graph (nodes are junction IDs).
        sections: Sections GeoDataFrame with junction ID columns.
        edge_enrichments: DataFrame indexed by section Id with enrichment attrs.
        node_enrichments: Optional dict of all FIS datasets for node enrichment.

    Returns:
        Graph with enriched attributes.
    """
    # Build edge → section mapping supporting both string and integer IDs
    section_lookup = (
        sections[["Id", "StartJunctionId", "EndJunctionId"]]
        .dropna(subset=["StartJunctionId", "EndJunctionId"])
        .assign(
            start=lambda df: df["StartJunctionId"].astype(int).astype(str),
            end=lambda df: df["EndJunctionId"].astype(int).astype(str),
        )
    )

    edge_to_section = {}
    for row in section_lookup.itertuples():
        s_str, e_str, sid = row.start, row.end, row.Id
        edge_to_section[(s_str, e_str)] = sid
        edge_to_section[(e_str, s_str)] = sid
        if s_str.isdigit() and e_str.isdigit():
            edge_to_section[(int(s_str), int(e_str))] = sid
            edge_to_section[(int(e_str), int(s_str))] = sid

    logger.info(
        "Built edge-to-section mapping with %d entries", len(edge_to_section) // 2
    )

    # Apply edge enrichment
    enriched_edges_count = 0
    for u, v, data in graph.edges(data=True):
        section_id = edge_to_section.get((u, v))
        if section_id is None or section_id not in edge_enrichments.index:
            continue

        attrs = edge_enrichments.loc[section_id].dropna().to_dict()
        data.update(attrs)
        if attrs:
            enriched_edges_count += 1

    logger.info("Enriched %d / %d edges", enriched_edges_count, graph.number_of_edges())

    # 2. Enrich Nodes (Locode / ISRS)
    if node_enrichments is None:
        return graph

    # We use routejunction to map sectionjunctions to locodes
    route_junc = node_enrichments.get("routejunction")
    if route_junc is None:
        logger.warning(
            "Node enrichment requested but 'routejunction' dataset is missing; skipping."
        )
        return graph

    enriched_nodes_count = 0

    logger.info(
        "Enriching nodes using routejunction dataset, records: %d",
        len(route_junc),
    )
    # Map section_junction_id -> first locode found supporting str and int IDs
    node_locode_map = {}
    for row in route_junc.dropna(subset=["SectionJunctionId", "Code"]).itertuples():
        sid = row.SectionJunctionId
        code = row.Code
        node_locode_map.setdefault(str(sid), code)
        if str(sid).isdigit():
            node_locode_map.setdefault(int(sid), code)

    for node_id in graph.nodes():
        locode = node_locode_map.get(node_id) or node_locode_map.get(str(node_id))
        if not locode:
            continue

        graph.nodes[node_id]["locode"] = locode
        enriched_nodes_count += 1

    logger.info(
        "Enriched %d / %d nodes with locode",
        enriched_nodes_count,
        graph.number_of_nodes(),
    )

    # 3. Integrate Harbours as Nodes & Edges
    graph = integrate_harbours(graph, node_enrichments, sections=sections)

    # 4. Standardize and harmonize attributes according to canonical schema
    schema = utils.load_schema()
    graph = apply_schema_mapping(graph, schema)

    return graph


def _harbour_leaf_position(
    harbour_rd: Point, conn_rd: Point, line_rd: LineString
) -> Point:
    """Position (RD) of a harbour node at least HARBOUR_MIN_ACCESS_LENGTH_M from its connection.

    A harbour is a leaf beside the fairway, not a point on it. A harbour closer than the
    minimum is moved perpendicular to the fairway at the connection node, to the side of
    the source point (left of the drawing direction when the source lies on the axis).
    Moving towards the source point instead could move it along the axis, onto the
    fairway, e.g. when it snapped to a junction from just inside the section.
    """
    min_len = settings.HARBOUR_MIN_ACCESS_LENGTH_M
    dx, dy = harbour_rd.x - conn_rd.x, harbour_rd.y - conn_rd.y
    if (dx**2 + dy**2) ** 0.5 >= min_len:
        return harbour_rd
    t = line_rd.project(conn_rd)
    a = line_rd.interpolate(max(0.0, t - 1.0))
    b = line_rd.interpolate(min(line_rd.length, t + 1.0))
    px, py = -(b.y - a.y), b.x - a.x
    norm = (px**2 + py**2) ** 0.5
    side = -1.0 if px * dx + py * dy < 0 else 1.0
    return Point(
        conn_rd.x + side * px / norm * min_len,
        conn_rd.y + side * py / norm * min_len,
    )


def _splice_harbour_cuts(
    graph: nx.Graph,
    u,
    v,
    line_rd: LineString,
    cuts: list[StructureCut],
    edge_attrs: dict,
    project_to_4326,
    geod: Geod,
) -> None:
    """Replace edge (u, v) by the segments between its harbour connection cuts."""
    if not cuts:
        return

    segments = FairwaySplicer(line_rd).splice(cuts)
    if len(segments) != len(cuts) + 1:
        raise ValueError(
            f"Splicing harbours into edge ({u}, {v}) gave {len(segments)} "
            f"segments for {len(cuts)} cuts; the fairway would be disconnected."
        )

    graph.remove_edge(u, v)

    for seg in segments:
        seg_geom_4326 = transform(project_to_4326, seg.geometry)
        su = u if seg.source_structure_id is None else seg.source_structure_id
        sv = v if seg.target_structure_id is None else seg.target_structure_id
        attrs = edge_attrs.copy()
        attrs["geometry"] = seg_geom_4326
        attrs["length_m"] = geod.geometry_length(seg_geom_4326)
        graph.add_edge(su, sv, **attrs)


_KM_TOLERANCE = 1e-6


def _load_harbour_overrides() -> dict[str, dict]:
    """Return manual harbour overrides keyed by harbour_id from schema.toml."""
    overrides = utils.load_schema().get("harbours", {}).get("overrides", [])
    overrides_by_id = {
        stringify_id(entry["harbour_id"]): entry
        for entry in overrides
        if entry.get("harbour_id") is not None
    }
    return overrides_by_id


def _km_range_for_row(row) -> tuple[float, float] | None:
    """Return sorted (km_min, km_max) for a section row, or None if unavailable."""
    b = row.get("route_km_begin", row.get("RouteKmBegin"))
    e = row.get("route_km_end", row.get("RouteKmEnd"))
    if b is None or e is None or pd.isna(b) or pd.isna(e):
        return None
    # Normalize reversed sections (where RouteKmBegin > RouteKmEnd) into (lo, hi).
    fb, fe = float(b), float(e)
    km_range = (min(fb, fe), max(fb, fe))
    return km_range


def _resolve_edge_key(
    sec_id: str,
    edge_by_sec_id: dict[str, tuple],
    sec_by_id: dict,
    graph: nx.Graph,
) -> tuple | None:
    """Resolve a section ID to its sorted (u, v) edge key in graph."""
    edge_key = edge_by_sec_id.get(sec_id)
    if edge_key is not None or not sec_by_id:
        return edge_key

    sec = sec_by_id.get(sec_id)
    if sec is None:
        return None
    sj = sec.get("start_junction_id", sec.get("StartJunctionId"))
    ej = sec.get("end_junction_id", sec.get("EndJunctionId"))
    if sj is None or ej is None:
        return None

    cand_u = _find_graph_node(graph, sj)
    cand_v = _find_graph_node(graph, ej)
    if cand_u is not None and cand_v is not None and graph.has_edge(cand_u, cand_v):
        return tuple(sorted([cand_u, cand_v]))
    return None


def _find_graph_node(graph: nx.Graph, raw_node_id) -> object | None:
    """Find a node in graph matching raw_node_id as raw, string, or int."""
    for cand in (
        raw_node_id,
        stringify_id(raw_node_id),
        int(raw_node_id) if str(raw_node_id).isdigit() else None,
    ):
        if cand is not None and graph.has_node(cand):
            return cand
    return None


def _build_sections_by_route(
    sections: Optional[gpd.GeoDataFrame],
) -> dict[str, list[tuple[str, float, float]]]:
    """Group (section_id, km_min, km_max) tuples by normalized route_id."""
    by_route: dict[str, list[tuple[str, float, float]]] = defaultdict(list)
    if sections is None:
        return by_route
    for _, r in sections.iterrows():
        sid = r.get("id", r.get("Id"))
        rid = stringify_id(r.get("route_id", r.get("RouteId")))
        km_range = _km_range_for_row(r)
        if sid is None or not rid or km_range is None:
            continue
        by_route[rid].append((stringify_id(sid), km_range[0], km_range[1]))
    return by_route


def _edge_distance_and_endpoint(
    edge_key: tuple,
    h_rd: Point,
    graph: nx.Graph,
    project_to_rd,
) -> tuple[float, bool] | None:
    """Return ``(distance_m, projects_onto_endpoint)`` in RD New for a graph edge.

    ``projects_onto_endpoint`` is True when the harbour projects within
    ``HARBOUR_JUNCTION_SNAP_M`` of either end of the edge, which is the signature
    of a harbour sitting beyond the end of a stale ``FairwaySectionId``.
    """
    line_4326 = graph[edge_key[0]][edge_key[1]].get("geometry")
    if line_4326 is None or line_4326.geom_type != "LineString":
        return None
    line_rd = transform(project_to_rd, line_4326)
    dist = float(h_rd.distance(line_rd))
    proj = float(line_rd.project(h_rd))
    at_endpoint = (
        proj < settings.HARBOUR_JUNCTION_SNAP_M
        or proj > line_rd.length - settings.HARBOUR_JUNCTION_SNAP_M
    )
    return dist, at_endpoint


def _find_closer_km_section(
    route_id: str,
    route_km: float,
    orig_dist: float,
    h_rd: Point,
    sections_by_route: dict[str, list[tuple[str, float, float]]],
    edge_by_sec_id: dict[str, tuple],
    sec_by_id: dict,
    graph: nx.Graph,
    project_to_rd,
) -> tuple[str, tuple, float] | None:
    """Return ``(section_id, edge_key, dist_m)`` for the closest km-matching section.

    Searches all sections on ``route_id`` whose normalized ``[km_min, km_max]``
    range contains ``route_km`` (within ``_KM_TOLERANCE``) and that exist in
    ``graph``. Only returns a candidate if it is strictly closer in RD New than
    ``orig_dist`` so stale ``RouteKmBegin`` values never pull a harbour away from
    an already-adjacent ``FairwaySectionId``.
    """
    best: tuple[str, tuple, float] | None = None
    for cand_sid, km_min, km_max in sections_by_route.get(route_id, ()):
        # Skip sections on the same route whose km interval does not cover the harbour.
        if not (km_min - _KM_TOLERANCE <= route_km <= km_max + _KM_TOLERANCE):
            continue
        # Ensure the candidate section actually corresponds to an edge in the graph.
        cand_key = _resolve_edge_key(cand_sid, edge_by_sec_id, sec_by_id, graph)
        if cand_key is None:
            continue
        metrics = _edge_distance_and_endpoint(cand_key, h_rd, graph, project_to_rd)
        if metrics is None:
            continue
        cand_dist = metrics[0]
        # Only accept candidates strictly closer than the original FairwaySectionId.
        if cand_dist < orig_dist and (best is None or cand_dist < best[2]):
            best = (cand_sid, cand_key, cand_dist)
    return best


def _resolve_harbour_entry(
    h,
    raw_id_str: str,
    overrides: dict[str, dict],
    edge_by_sec_id: dict[str, tuple],
    sec_by_id: dict,
    sections_by_route: dict[str, list[tuple[str, float, float]]],
    graph: nx.Graph,
    project_to_rd,
) -> tuple[tuple | None, dict, dict | None]:
    """Resolve target graph edge, updated harbour dict, and optional FIS discrepancy."""
    h_dict = dict(h)
    orig_sec_id = stringify_id(h_dict.get("section_id", h_dict.get("FairwaySectionId")))
    override = overrides.get(raw_id_str)

    if override:
        if override.get("lon") is not None and override.get("lat") is not None:
            h_dict["geometry"] = Point(float(override["lon"]), float(override["lat"]))
        if override.get("name"):
            h_dict["name"] = str(override["name"])
        target_sec_id = stringify_id(override.get("section_id")) or orig_sec_id
        edge_key = (
            _resolve_edge_key(target_sec_id, edge_by_sec_id, sec_by_id, graph)
            if target_sec_id
            else None
        )
        h_dict["_resolved_section_id"] = target_sec_id
        h_dict["_orig_section_id"] = orig_sec_id
        h_dict["_resolution_method"] = "manual_override"
        discrepancy = {
            "harbour_id": raw_id_str,
            "name": str(h_dict.get("name") or "").strip(),
            "issue_type": "manual_override",
            "orig_section_id": orig_sec_id,
            "resolved_section_id": target_sec_id,
            "reason": str(override.get("reason") or ""),
        }
        return edge_key, h_dict, discrepancy

    if not orig_sec_id:
        logger.warning("Harbour %s has no section_id; skipping.", raw_id_str)
        return None, h_dict, None

    edge_key = _resolve_edge_key(orig_sec_id, edge_by_sec_id, sec_by_id, graph)
    if edge_key is None:
        logger.warning(
            "Harbour %s references section_id '%s' which was not found in the graph; skipping.",
            raw_id_str,
            orig_sec_id,
        )
        return None, h_dict, None

    h_dict["_resolved_section_id"] = orig_sec_id
    h_dict["_orig_section_id"] = orig_sec_id
    h_dict["_resolution_method"] = "section_id"

    discrepancy = _check_and_retarget_stale_section(
        h_dict,
        raw_id_str,
        orig_sec_id,
        edge_key,
        sections_by_route,
        edge_by_sec_id,
        sec_by_id,
        graph,
        project_to_rd,
    )
    if discrepancy is not None and "_retargeted_edge_key" in discrepancy:
        edge_key = discrepancy.pop("_retargeted_edge_key")
    return edge_key, h_dict, discrepancy


def _check_and_retarget_stale_section(
    h_dict: dict,
    raw_id_str: str,
    orig_sec_id: str,
    edge_key: tuple,
    sections_by_route: dict[str, list[tuple[str, float, float]]],
    edge_by_sec_id: dict[str, tuple],
    sec_by_id: dict,
    graph: nx.Graph,
    project_to_rd,
) -> dict | None:
    """Check if harbour km is outside FairwaySectionId and retarget if km section is closer.

    Only retargets when all three hold:
    1. ``route_km_begin`` lies outside the referenced section's km range.
    2. The harbour projects onto the start or end of the referenced section.
    3. A section on the same ``route_id`` containing ``route_km_begin`` is
       strictly closer in RD New than the referenced section.

    Always returns a discrepancy record whenever ``route_km_begin`` is outside
    the referenced section's km range (even when keeping ``FairwaySectionId``).
    """
    sec = sec_by_id.get(orig_sec_id)
    km_range = _km_range_for_row(sec) if sec is not None else None
    route_id = stringify_id(h_dict.get("route_id", h_dict.get("RouteId")))
    route_km_raw = h_dict.get("route_km_begin", h_dict.get("RouteKmBegin"))
    if (
        km_range is None
        or not route_id
        or route_km_raw is None
        or pd.isna(route_km_raw)
    ):
        return None

    route_km = float(route_km_raw)
    if km_range[0] - _KM_TOLERANCE <= route_km <= km_range[1] + _KM_TOLERANCE:
        return None

    h_geom = h_dict.get("geometry")
    if h_geom is None:
        return None
    if h_geom.geom_type != "Point":
        h_geom = h_geom.centroid
    h_rd = transform(project_to_rd, h_geom)
    orig_metrics = _edge_distance_and_endpoint(edge_key, h_rd, graph, project_to_rd)
    if orig_metrics is None:
        return None
    orig_dist, at_endpoint = orig_metrics

    h_name = str(h_dict.get("name") or "Unnamed Harbour").strip()
    if at_endpoint:
        better = _find_closer_km_section(
            route_id,
            route_km,
            orig_dist,
            h_rd,
            sections_by_route,
            edge_by_sec_id,
            sec_by_id,
            graph,
            project_to_rd,
        )
        if better is not None:
            new_sid, new_key, new_dist = better
            logger.warning(
                "Harbour %s (%s): FairwaySectionId '%s' (%.1fm, km %.3f outside [%.3f, %.3f]) "
                "reassigned to '%s' (%.1fm) via RouteId '%s'.",
                raw_id_str,
                h_name,
                orig_sec_id,
                orig_dist,
                route_km,
                km_range[0],
                km_range[1],
                new_sid,
                new_dist,
                route_id,
            )
            h_dict["_resolved_section_id"] = new_sid
            h_dict["_resolution_method"] = "route_km_fallback"
            discrepancy = {
                "_retargeted_edge_key": new_key,
                "harbour_id": raw_id_str,
                "name": h_name,
                "issue_type": "route_km_fallback",
                "orig_section_id": orig_sec_id,
                "resolved_section_id": new_sid,
                "orig_dist_m": round(orig_dist, 1),
                "resolved_dist_m": round(new_dist, 1),
                "reason": (
                    f"km {route_km:.3f} outside [{km_range[0]:.3f}, {km_range[1]:.3f}] "
                    f"on route {route_id}"
                ),
            }
            return discrepancy

    discrepancy = {
        "harbour_id": raw_id_str,
        "name": h_name,
        "issue_type": "km_out_of_range",
        "orig_section_id": orig_sec_id,
        "resolved_section_id": orig_sec_id,
        "orig_dist_m": round(orig_dist, 1),
        "resolved_dist_m": round(orig_dist, 1),
        "reason": (
            f"km {route_km:.3f} outside [{km_range[0]:.3f}, {km_range[1]:.3f}] "
            f"on route {route_id}; kept FairwaySectionId"
        ),
    }
    return discrepancy


def integrate_harbours(
    graph: nx.Graph,
    datasets: dict,
    sections: Optional[gpd.GeoDataFrame] = None,
) -> nx.Graph:
    """Integrates harbours from vinharbour as spliced nodes and access edges in the graph.

    Uses manual overrides (config/schema.toml), FairwaySectionId / section_id, and
    RouteId + RouteKmBegin fallback when FairwaySectionId is stale, then FairwaySplicer
    to project harbours onto the corresponding fairway section in RD New (EPSG:28992).
    """
    harbours = datasets.get("vinharbour")
    if harbours is None or harbours.empty:
        logger.warning(
            "vinharbour dataset not found or empty; skipping harbour integration."
        )
        return graph

    if "section_id" not in harbours.columns:
        if "geometry" in harbours.columns and "Geometry" in harbours.columns:
            harbours = harbours.drop(columns=["Geometry"])
        harbours = normalize_attributes(harbours, "harbours")

    if sections is None:
        sections = datasets.get("section")

    project_to_rd = pyproj.Transformer.from_crs(
        "EPSG:4326", settings.PROJECTED_CRS, always_xy=True
    ).transform
    project_to_4326 = pyproj.Transformer.from_crs(
        settings.PROJECTED_CRS, "EPSG:4326", always_xy=True
    ).transform
    geod = Geod(ellps="WGS84")

    # Map section_id -> edge in graph
    edge_by_sec_id: dict[str, tuple] = {}
    for u, v, d in graph.edges(data=True):
        sid = d.get("id", d.get("Id"))
        if sid is not None:
            edge_by_sec_id[stringify_id(sid)] = tuple(sorted([u, v]))

    sec_by_id = {}
    if sections is not None:
        for _, r in sections.iterrows():
            sid = r.get("id", r.get("Id"))
            if sid is not None:
                sec_by_id[stringify_id(sid)] = r

    sections_by_route = _build_sections_by_route(sections)
    overrides = _load_harbour_overrides()
    discrepancies: list[dict] = []

    # Group harbours by graph edge
    harbours_by_edge = defaultdict(list)
    for _, h in harbours.iterrows():
        raw_id = h.get("id", h.get("Id"))
        if raw_id is None:
            continue
        raw_id_str = stringify_id(raw_id)
        edge_key, h_dict, discrepancy = _resolve_harbour_entry(
            h,
            raw_id_str,
            overrides,
            edge_by_sec_id,
            sec_by_id,
            sections_by_route,
            graph,
            project_to_rd,
        )
        if discrepancy is not None:
            discrepancies.append(discrepancy)
        if edge_key is None:
            continue

        harbours_by_edge[edge_key].append(h_dict)

    graph.graph["harbour_discrepancies"] = discrepancies

    harbour_nodes_added = 0
    harbour_edges_added = 0

    for (u, v), h_list in harbours_by_edge.items():
        edge_attrs = dict(graph[u][v])
        line_4326 = edge_attrs.get("geometry")
        if line_4326 is None or line_4326.geom_type != "LineString":
            continue

        # Orient line_4326 from u to v
        u_geom = graph.nodes[u].get("geometry")
        if u_geom and hasattr(u_geom, "x"):
            p_u = Point(u_geom.x, u_geom.y)
            if p_u.distance(Point(line_4326.coords[0])) > p_u.distance(
                Point(line_4326.coords[-1])
            ):
                u, v = v, u

        line_rd = transform(project_to_rd, line_4326)

        h_projs = []
        for h in h_list:
            h_geom = h.get("geometry")
            if not h_geom:
                continue
            if h_geom.geom_type != "Point":
                h_geom = h_geom.centroid
            h_rd = transform(project_to_rd, h_geom)
            p_dist = max(0.0, min(line_rd.length, line_rd.project(h_rd)))
            h_projs.append((h, h_geom, p_dist))

        if not h_projs:
            continue

        # Cluster harbours close together along the fairway line
        h_projs.sort(key=lambda x: x[2])
        clusters = []
        for h, h_geom, p_dist in h_projs:
            if (
                clusters
                and abs(p_dist - clusters[-1]["dist"])
                < settings.HARBOUR_JUNCTION_SNAP_M
            ):
                clusters[-1]["harbours"].append((h, h_geom))
                continue
            h_id_str = stringify_id(h.get("id", h.get("Id")))
            clusters.append(
                {
                    "dist": p_dist,
                    "harbours": [(h, h_geom)],
                    "conn_id": f"harbour_{h_id_str}_connection",
                }
            )

        # A cluster at the start or end of the section attaches to the existing
        # junction; only clusters inside the section splice it.
        for cl in clusters:
            if cl["dist"] < settings.HARBOUR_JUNCTION_SNAP_M:
                cl["conn_id"] = u
            elif cl["dist"] > line_rd.length - settings.HARBOUR_JUNCTION_SNAP_M:
                cl["conn_id"] = v

        cuts = [
            StructureCut(
                id=cl["conn_id"],
                geometry=line_rd.interpolate(cl["dist"]),
                projected_distance=cl["dist"],
                buffer_distance=0.0,
            )
            for cl in clusters
            if cl["conn_id"] not in (u, v)
        ]

        _splice_harbour_cuts(
            graph, u, v, line_rd, cuts, edge_attrs, project_to_4326, geod
        )

        for cl in clusters:
            conn_id = cl["conn_id"]
            if conn_id in (u, v):
                conn_pt_4326 = graph.nodes[conn_id]["geometry"]
                conn_pt_rd = transform(project_to_rd, conn_pt_4326)
            else:
                conn_pt_rd = line_rd.interpolate(cl["dist"])
                conn_pt_4326 = transform(project_to_4326, conn_pt_rd)
                graph.add_node(
                    conn_id,
                    node_id=conn_id,
                    node_type="junction",
                    feature_type="node",
                    geometry=conn_pt_4326,
                )

            for h, h_source_geom in cl["harbours"]:
                h_geom = _harbour_leaf_position(
                    transform(project_to_rd, h_source_geom), conn_pt_rd, line_rd
                )
                h_geom = transform(project_to_4326, h_geom)
                raw_id = stringify_id(h.get("id"))
                hid = f"harbour_{raw_id}"
                h_name = str(h.get("name") or "Unnamed Harbour").strip()
                locode = str(
                    h.get("locode")
                    or h.get("un_location_code")
                    or h.get("UnLocationCode")
                    or ""
                )
                isrs_id = str(h.get("isrs_id") or h.get("code") or h.get("Code") or "")
                vin_code = str(h.get("vin_code") or h.get("VinCode") or "")
                city = str(h.get("city") or h.get("City") or "")

                if len(locode) < 5 and len(isrs_id) >= 5:
                    locode = isrs_id[:5]

                node_kwargs = {
                    "node_id": hid,
                    "node_type": "harbour",
                    "name": h_name,
                    "locode": locode,
                    "isrs_id": isrs_id,
                    "vin_code": vin_code,
                    "city": city,
                    "geometry": h_geom,
                    "source_geometry_wkt": h_source_geom.wkt,
                    "section_id": h.get("_resolved_section_id", ""),
                    "orig_section_id": h.get("_orig_section_id", ""),
                    "resolution_method": h.get("_resolution_method", "section_id"),
                }
                route_id = stringify_id(h.get("route_id", h.get("RouteId")))
                if route_id:
                    node_kwargs["route_id"] = route_id
                route_km = h.get("route_km_begin", h.get("RouteKmBegin"))
                if route_km is not None and not pd.isna(route_km):
                    node_kwargs["route_km_begin"] = float(route_km)

                graph.add_node(hid, **node_kwargs)
                harbour_nodes_added += 1

                access_line = LineString([h_geom, conn_pt_4326])
                graph.add_edge(
                    hid,
                    conn_id,
                    geometry=access_line,
                    length_m=geod.geometry_length(access_line),
                    segment_type="harbour_access",
                    data_source="vinharbour",
                    name=f"Access to {h_name}",
                )
                harbour_edges_added += 1

    logger.info(
        "Integrated %d harbour nodes and %d harbour access edges into the graph.",
        harbour_nodes_added,
        harbour_edges_added,
    )
    return graph
