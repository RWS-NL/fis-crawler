import logging
import pathlib
import pickle
from typing import List, Dict, Tuple

import pandas as pd
import geopandas as gpd

from fis.lock.core import load_data as lock_load_data, group_complexes as group_locks
from fis.bridge.core import group_bridge_complexes as group_bridges
from fis import utils
from fis.dropins.terminals import build_terminals_gdf
from fis.dropins.berths import build_berths_gdf
from fis.dropins.harbours import build_harbours_gdf
from fis.dropins.exceptional_structures import build_exceptional_structures_gdf

logger = logging.getLogger(__name__)


def load_dropins_with_spatial_matching(
    export_dir: pathlib.Path, disk_dir: pathlib.Path, bbox=None
) -> Tuple[List[Dict], List[Dict], List[Dict], List[Dict], pd.DataFrame, pd.DataFrame]:
    """
    Loads structure and network data for FIS/DISK, using spatial matching
    (within buffers) to link physical structures to fairway sections.

    This loading strategy is required for FIS as it does not provide explicit
    section-to-structure foreign keys in its raw exports.

    Mapping Strategy:
    1. Units: Dimensions are in meters.
    2. Grouping: Locks and bridges are grouped via specialized spatial core modules.
    3. Fairway Linking: Spatial intersection between DISK geometries and FIS records.
    """
    data = lock_load_data(export_dir, disk_dir)

    def read_geo_or_parquet(stem):
        gpq = export_dir / f"{stem}.geoparquet"
        pq = export_dir / f"{stem}.parquet"
        if not gpq.exists() and not pq.exists():
            raise FileNotFoundError(
                f"Missing essential data: neither {gpq} nor {pq} exist."
            )
        if gpq.exists():
            df = gpd.read_parquet(gpq)
        else:
            df = pd.read_parquet(pq)

        # Normalize geometry column: handle uppercase "Geometry" WKT and ensure GeoDataFrame.
        if "geometry" not in df.columns and "Geometry" in df.columns:
            geom_series = df["Geometry"]
            # If the geometry is stored as WKT strings, parse to geometries.
            if geom_series.dtype == "object":
                try:
                    # from_wkt handles a lot of the boilerplate
                    geom = gpd.GeoSeries.from_wkt(geom_series)
                except Exception:
                    # If parsing fails, fall back to the original series.
                    geom = geom_series
            else:
                geom = geom_series
            df = df.copy()
            df["geometry"] = geom

        # Ensure we return a GeoDataFrame when a geometry column is present.
        if "geometry" in df.columns and not isinstance(df, gpd.GeoDataFrame):
            df = gpd.GeoDataFrame(df, geometry="geometry", crs="EPSG:4326")

        return df

    data["terminals"] = read_geo_or_parquet("terminal")
    data["berths"] = read_geo_or_parquet("berth")

    if bbox:
        import shapely.geometry

        bbox_poly = shapely.geometry.box(*bbox)

        def filter_df(df, name):
            if df.empty or "geometry" not in df.columns:
                return df
            if df["geometry"].dtype == "object":
                is_str = df["geometry"].apply(lambda x: isinstance(x, str))
                if is_str.any():
                    df = df.copy()
                    df.loc[is_str, "geometry"] = gpd.GeoSeries.from_wkt(
                        df.loc[is_str, "geometry"]
                    )
            mask = gpd.GeoSeries(df["geometry"], crs="EPSG:4326").intersects(bbox_poly)
            return df[mask].copy()

        data["locks"] = filter_df(data["locks"], "locks")
        data["bridges"] = filter_df(data["bridges"], "bridges")
        data["sections"] = filter_df(data["sections"], "sections")
        data["terminals"] = filter_df(data["terminals"], "terminals")
        data["berths"] = filter_df(data["berths"], "berths")

    logger.info("Grouping Locks...")
    lock_complexes = group_locks(data)

    logger.info("Grouping Bridges...")
    bridge_complexes = group_bridges(data)

    logger.info("Preparing Terminals...")
    terminals_list = df_to_wkt_records(data["terminals"])

    logger.info("Preparing Berths...")
    berths_list = df_to_wkt_records(data["berths"])

    return (
        lock_complexes,
        bridge_complexes,
        terminals_list,
        berths_list,
        data["sections"],
        data["openings"],
    )


def df_to_wkt_records(df: pd.DataFrame) -> List[Dict]:
    """Convert a DataFrame/GeoDataFrame to list of dicts with lowercase ``id`` and WKT geometry."""
    records: List[Dict] = []
    for _, row in df.iterrows():
        rec = row.to_dict()
        if "Id" in rec:
            rec["id"] = rec.pop("Id")
        if "geometry" in rec and hasattr(rec["geometry"], "wkt"):
            rec["geometry"] = rec["geometry"].wkt
        records.append(rec)
    return records


def export_graph(
    all_features: List[Dict],
    lock_complexes: List[Dict],
    bridge_complexes: List[Dict],
    terminals: List[Dict],
    berths: List[Dict],
    output_dir: pathlib.Path,
    harbours: List[Dict] = None,
    exceptional_structures: List[Dict] = None,
):
    """Exports the generated graph features to GeoJSON/GeoParquet."""
    import networkx as nx

    logger.info("Exporting drop-ins network graph and components...")
    nodes_rows, edges_rows = _separate_features(all_features)

    if not nodes_rows or not edges_rows:
        raise ValueError("Cannot export graph: Nodes or Edges list is empty.")

    nodes_gdf = gpd.GeoDataFrame(nodes_rows, geometry="geometry", crs="EPSG:4326")
    edges_gdf = gpd.GeoDataFrame(edges_rows, geometry="geometry", crs="EPSG:4326")
    nodes_gdf, edges_gdf = _split_parallel_edges(nodes_gdf, edges_gdf)

    output_dir.mkdir(parents=True, exist_ok=True)

    G = nx.Graph()
    _populate_graph(G, nodes_gdf, edges_gdf)

    with open(output_dir / "graph.pickle", "wb") as f:
        pickle.dump(G, f)

    logger.info(
        "Generated graph with %d nodes and %d edges",
        G.number_of_nodes(),
        G.number_of_edges(),
    )
    _export_dataframes(
        lock_complexes,
        bridge_complexes,
        terminals,
        berths,
        nodes_gdf,
        edges_gdf,
        output_dir,
        harbours=harbours or [],
        exceptional_structures=exceptional_structures or [],
    )


def export_spliced_graph(
    graph,
    lock_complexes: List[Dict],
    bridge_complexes: List[Dict],
    terminals: List[Dict],
    berths: List[Dict],
    output_dir: pathlib.Path,
    harbours: List[Dict] = None,
    exceptional_structures: List[Dict] = None,
):
    """Export an existing NetworkX graph spliced with drop-ins to pickle and GeoParquet/GeoJSON."""
    from shapely import wkt
    from shapely.geometry import LineString, Point

    output_dir.mkdir(parents=True, exist_ok=True)
    with open(output_dir / "graph.pickle", "wb") as f:
        pickle.dump(graph, f)

    node_rows = []
    for nid, attrs in graph.nodes(data=True):
        geom = attrs.get("geometry")
        if geom is None and attrs.get("geometry_wkt"):
            geom = wkt.loads(attrs["geometry_wkt"])
        if geom is None:
            geom = Point(0, 0)
        row = {
            k: v
            for k, v in attrs.items()
            if k not in ("geometry", "geometry_wkt") and not isinstance(v, (dict, list))
        }
        row["id"] = nid
        row["geometry"] = geom
        node_rows.append(row)

    edge_rows = []
    for u, v, attrs in graph.edges(data=True):
        geom = attrs.get("geometry")
        if geom is None and attrs.get("geometry_wkt"):
            geom = wkt.loads(attrs["geometry_wkt"])
        if geom is None:
            geom = LineString()
        row = {
            k: val
            for k, val in attrs.items()
            if k not in ("geometry", "geometry_wkt")
            and not isinstance(val, (dict, list))
        }
        row["source_node"] = u
        row["target_node"] = v
        row["geometry"] = geom
        edge_rows.append(row)

    nodes_gdf = gpd.GeoDataFrame(node_rows, geometry="geometry", crs="EPSG:4326")
    edges_gdf = gpd.GeoDataFrame(edge_rows, geometry="geometry", crs="EPSG:4326")

    # Coerce mixed-type object columns (e.g. bool + float/NaN like vplnpoint) to string
    # so pyarrow GeoParquet serialization never fails on heterogeneous scalar types.
    for gdf in (nodes_gdf, edges_gdf):
        for col in gdf.columns:
            if col == "geometry" or gdf[col].dtype != "object":
                continue
            types = {type(v) for v in gdf[col].dropna()}
            if len(types) > 1:
                gdf[col] = gdf[col].apply(lambda v: None if pd.isna(v) else str(v))

    _export_dataframes(
        lock_complexes,
        bridge_complexes,
        terminals,
        berths,
        nodes_gdf,
        edges_gdf,
        output_dir,
        harbours=harbours or [],
        exceptional_structures=exceptional_structures or [],
    )


def _split_parallel_edges(
    nodes_gdf: gpd.GeoDataFrame, edges_gdf: gpd.GeoDataFrame
) -> Tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]:
    """Split parallel edges in a simple graph by inserting a midpoint junction node.

    When two distinct fairway segments share the same unordered ``(source_node,
    target_node)`` pair, inserting an intermediate node on the second segment
    preserves both routes and their attributes in ``nx.Graph`` and keeps
    ``edges.geoparquet`` consistent with ``graph.pickle``.
    """
    from pyproj import Geod
    from shapely.geometry import LineString, Point
    from shapely.ops import substring

    geod = Geod(ellps="WGS84")
    seen_pairs: set[Tuple[str, str]] = set()
    new_nodes: List[Dict] = []
    new_edges: List[Dict] = []

    for idx, row in edges_gdf.iterrows():
        u = row.get("source_node")
        v = row.get("target_node")
        if pd.isna(u) or pd.isna(v):
            new_edges.append(row.to_dict())
            continue
        pair = tuple(sorted((str(u), str(v))))
        if pair not in seen_pairs or str(u) == str(v):
            seen_pairs.add(pair)
            new_edges.append(row.to_dict())
            continue

        # Parallel edge detected: split at midpoint so nx.Graph keeps both paths.
        geom = row.geometry
        if isinstance(geom, LineString) and geom.length > 0:
            mid_pt = geom.interpolate(0.5, normalized=True)
            geom_1 = substring(geom, 0.0, 0.5, normalized=True)
            geom_2 = substring(geom, 0.5, 1.0, normalized=True)
        else:
            mid_pt = geom.centroid if geom is not None else Point(0, 0)
            geom_1 = geom
            geom_2 = geom

        eid = utils.stringify_id(row.get("id")) or str(idx)
        mid_id = f"split_{eid}_{idx}"
        new_nodes.append(
            {
                "id": mid_id,
                "feature_type": "node",
                "node_type": "junction",
                "node_id": mid_id,
                "geometry": mid_pt,
            }
        )
        base = row.to_dict()
        edge_1 = {
            **base,
            "id": f"{eid}_a",
            "target_node": mid_id,
            "geometry": geom_1,
            "length_m": geod.geometry_length(geom_1) if geom_1 is not None else 0.0,
        }
        edge_2 = {
            **base,
            "id": f"{eid}_b",
            "source_node": mid_id,
            "geometry": geom_2,
            "length_m": geod.geometry_length(geom_2) if geom_2 is not None else 0.0,
        }
        new_edges.extend([edge_1, edge_2])

    if not new_nodes:
        result = (nodes_gdf, edges_gdf)
        return result

    updated_nodes = gpd.GeoDataFrame(
        pd.concat(
            [nodes_gdf, gpd.GeoDataFrame(new_nodes, crs="EPSG:4326")], ignore_index=True
        ),
        geometry="geometry",
        crs="EPSG:4326",
    )
    updated_edges = gpd.GeoDataFrame(new_edges, geometry="geometry", crs="EPSG:4326")
    result = (updated_nodes, updated_edges)
    return result


def _split_parallel_edges(
    nodes_gdf: gpd.GeoDataFrame, edges_gdf: gpd.GeoDataFrame
) -> Tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]:
    """Split parallel edges in a simple graph by inserting a midpoint junction node.

    When two distinct fairway segments share the same unordered ``(source_node,
    target_node)`` pair, inserting an intermediate node on the second segment
    preserves both routes and their attributes in ``nx.Graph`` and keeps
    ``edges.geoparquet`` consistent with ``graph.pickle``.
    """
    from pyproj import Geod
    from shapely.geometry import LineString, Point
    from shapely.ops import substring

    geod = Geod(ellps="WGS84")
    seen_pairs: set[Tuple[str, str]] = set()
    new_nodes: List[Dict] = []
    new_edges: List[Dict] = []

    for idx, row in edges_gdf.iterrows():
        u = row.get("source_node")
        v = row.get("target_node")
        if pd.isna(u) or pd.isna(v):
            new_edges.append(row.to_dict())
            continue
        pair = tuple(sorted((str(u), str(v))))
        if pair not in seen_pairs or str(u) == str(v):
            seen_pairs.add(pair)
            new_edges.append(row.to_dict())
            continue

        # Parallel edge detected: split at midpoint so nx.Graph keeps both paths.
        geom = row.geometry
        if isinstance(geom, LineString) and geom.length > 0:
            mid_pt = geom.interpolate(0.5, normalized=True)
            geom_1 = substring(geom, 0.0, 0.5, normalized=True)
            geom_2 = substring(geom, 0.5, 1.0, normalized=True)
        else:
            mid_pt = geom.centroid if geom is not None else Point(0, 0)
            geom_1 = geom
            geom_2 = geom

        eid = utils.stringify_id(row.get("id")) or str(idx)
        mid_id = f"split_{eid}_{idx}"
        new_nodes.append(
            {
                "id": mid_id,
                "feature_type": "node",
                "node_type": "junction",
                "node_id": mid_id,
                "geometry": mid_pt,
            }
        )
        base = row.to_dict()
        edge_1 = {
            **base,
            "id": f"{eid}_a",
            "target_node": mid_id,
            "geometry": geom_1,
            "length_m": geod.geometry_length(geom_1) if geom_1 is not None else 0.0,
        }
        edge_2 = {
            **base,
            "id": f"{eid}_b",
            "source_node": mid_id,
            "geometry": geom_2,
            "length_m": geod.geometry_length(geom_2) if geom_2 is not None else 0.0,
        }
        new_edges.extend([edge_1, edge_2])

    if not new_nodes:
        result = (nodes_gdf, edges_gdf)
        return result

    updated_nodes = gpd.GeoDataFrame(
        pd.concat(
            [nodes_gdf, gpd.GeoDataFrame(new_nodes, crs="EPSG:4326")], ignore_index=True
        ),
        geometry="geometry",
        crs="EPSG:4326",
    )
    updated_edges = gpd.GeoDataFrame(new_edges, geometry="geometry", crs="EPSG:4326")
    result = (updated_nodes, updated_edges)
    return result


def _separate_features(all_features: List[Dict]) -> Tuple[List[Dict], List[Dict]]:
    from shapely.geometry import shape

    nodes_rows, edges_rows = [], []
    seen_nodes = set()
    for f in all_features:
        props = f["properties"]
        geom = shape(f["geometry"]) if f["geometry"] else None
        if not geom:
            continue
        ftype = props.get("feature_type")
        if ftype == "node":
            if props["id"] not in seen_nodes:
                seen_nodes.add(props["id"])
                nodes_rows.append(props | {"geometry": geom})
        elif ftype == "fairway_segment":
            edges_rows.append(props | {"geometry": geom})
    return nodes_rows, edges_rows


def _populate_graph(G, nodes_gdf: gpd.GeoDataFrame, edges_gdf: gpd.GeoDataFrame):
    for _, row in nodes_gdf.iterrows():
        node_attr = {k: v for k, v in row.items() if k != "geometry"}
        node_attr["geometry_wkt"] = row.geometry.wkt
        G.add_node(row["id"], **node_attr)
    for _, row in edges_gdf.iterrows():
        if pd.isna(row.get("source_node")) or pd.isna(row.get("target_node")):
            continue
        edge_attr = {
            k: v
            for k, v in row.items()
            if k not in ["source_node", "target_node", "geometry"]
        }
        edge_attr["geometry_wkt"] = row.geometry.wkt
        G.add_edge(row["source_node"], row["target_node"], **edge_attr)


def _export_dataframes(
    lock_complexes,
    bridge_complexes,
    terminals,
    berths,
    nodes_gdf,
    edges_gdf,
    output_dir,
    harbours=None,
    exceptional_structures=None,
):
    from fis.lock.graph import (
        build_locks_gdf,
        build_chambers_gdf,
        build_subchambers_gdf,
        build_berths_gdf as build_lock_berths_gdf,
    )
    from fis.bridge.graph import build_bridges_gdf, build_openings_gdf

    gdfs = {
        "nodes": nodes_gdf,
        "edges": edges_gdf,
        "locks": build_locks_gdf(lock_complexes),
        "chambers": build_chambers_gdf(lock_complexes),
        "subchambers": build_subchambers_gdf(lock_complexes),
        "lock_berths": build_lock_berths_gdf(lock_complexes),
        "bridges": build_bridges_gdf(bridge_complexes),
        "openings": build_openings_gdf(bridge_complexes),
        "terminals": build_terminals_gdf(terminals),
        "berths": build_berths_gdf(berths),
        "harbours": build_harbours_gdf(harbours or []),
        "exceptional_structures": build_exceptional_structures_gdf(
            exceptional_structures or []
        ),
    }

    schema = utils.load_schema()
    id_cols = schema.get("identifiers", {}).get("columns", [])

    for name, gdf in gdfs.items():
        if gdf is not None and not gdf.empty:
            gdf = gdf.copy()
            for col in id_cols:
                if col in gdf.columns:
                    gdf[col] = gdf[col].apply(utils.stringify_id)

            gdf.to_parquet(output_dir / f"{name}.geoparquet")
            gdf.to_file(output_dir / f"{name}.geojson", driver="GeoJSON")
            logger.info("Exported %s with %d rows", name, len(gdf))
