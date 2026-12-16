"""Validate IVS route assignment against observed telpunt waypoint sequences.

Routes each trip between its first and last observed telpunt using the same
edge weights and soft-constraint penalties as ``fis.ivs.assign``, then checks
whether all observed intermediate waypoints are visited in order.
"""

from __future__ import annotations

import gc
import logging
import pathlib
import pickle
import time
from collections import Counter, defaultdict

import geopandas as gpd
from geopandas.io.arrow import _geopandas_to_arrow
import jinja2
import markdown
import networkx as nx
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from shapely.geometry import LineString, Point
from tqdm import tqdm

from fis.ivs.assign import (
    build_edge_structures_lookup,
    calc_sea_penalties,
    get_edge_constraints,
    get_edge_key,
    get_edge_weight_soft,
    get_ship_dimensions,
    is_valid,
    load_shiptypes,
)
from fis.settings import PROJECTED_CRS

logger = logging.getLogger(__name__)

SNAP_MAX_M = 250.0
SNAP_TIE_M = 50.0
OBJECT_TELPUNT_TYPES = frozenset({"BRUG", "SLUIS"})
BLOK_TELPUNT_TYPE = "BLOK"
MATCH_RATE_TARGET_PCT = 95.0
TOP_N_REPORT = 20
PARQUET_CHUNK_SIZE = 50_000
DEFAULT_MAX_GAP_HOURS = 48.0
DEFAULT_MAX_GAP_DIST_KM = 50.0
# Parallel lock edges belonging to the same multi-lock complex (> snap_max_m apart)
LOCK_COMPLEX_EDGE_GROUPS: tuple[frozenset[str], ...] = (
    # Terneuzen: Westsluis (12904), Nieuwe Sluis (59275567), Oostsluis (8823)
    frozenset({"12904", "59275567", "8823"}),
)

HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="nl">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>__TITLE__</title>
  <style>
    :root {
      --primary: #003366;
      --secondary: #007bc7;
      --accent: #e6f1f8;
      --text: #24292f;
      --bg: #f8fafc;
      --card-bg: #ffffff;
      --border: #d0d7de;
      --table-stripe: #f6f8fa;
    }
    * { box-sizing: border-box; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      color: var(--text);
      background-color: var(--bg);
      line-height: 1.6;
      margin: 0;
      padding: 30px 15px;
    }
    .container {
      max-width: 1250px;
      margin: 0 auto;
      background: var(--card-bg);
      padding: 40px 50px;
      border-radius: 8px;
      box-shadow: 0 4px 12px rgba(0, 0, 0, 0.06);
      border: 1px solid var(--border);
    }
    h1, h2, h3 {
      color: var(--primary);
      margin-top: 1.5em;
      margin-bottom: 0.6em;
      font-weight: 600;
      line-height: 1.25;
    }
    h1 {
      font-size: 2.0rem;
      border-bottom: 2px solid var(--secondary);
      padding-bottom: 0.3em;
      margin-top: 0;
    }
    h2 {
      font-size: 1.4rem;
      border-bottom: 1px solid var(--border);
      padding-bottom: 0.3em;
    }
    code {
      font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
      font-size: 85%;
      background-color: #eff1f3;
      padding: 0.2em 0.4em;
      border-radius: 4px;
    }
    table {
      width: 100%;
      border-collapse: collapse;
      margin: 1.2em 0;
      font-size: 0.90rem;
      display: block;
      overflow-x: auto;
    }
    th, td {
      padding: 8px 12px;
      border: 1px solid var(--border);
      text-align: left;
    }
    th {
      background-color: var(--primary);
      color: #ffffff;
      font-weight: 600;
      white-space: nowrap;
    }
    tr:nth-child(even) { background-color: var(--table-stripe); }
    tr:hover { background-color: #eef5fb; }
    blockquote {
      margin: 1.2em 0;
      padding: 12px 18px;
      color: #444;
      background-color: var(--accent);
      border-left: 5px solid var(--secondary);
      border-radius: 4px;
    }
  </style>
</head>
<body>
  <div class="container">
    __CONTENT__
  </div>
</body>
</html>
"""


def load_telpunten(telpunten_path: pathlib.Path) -> gpd.GeoDataFrame:
    """Load telpunten CSV into a projected GeoDataFrame (EPSG:28992)."""
    tp = pd.read_csv(
        telpunten_path,
        sep=";",
        encoding="utf-8-sig",
        dtype=str,
    )
    tp = tp.rename(columns={"OBJECT ID": "telpunt"})
    tp["telpunt"] = tp["telpunt"].str.strip()
    tp["type"] = tp["type"].str.strip().str.upper()
    tp = tp.dropna(subset=["telpunt", "Latitude", "Longitude"])
    tp = tp.drop_duplicates(["telpunt", "Latitude", "Longitude"])
    gdf = gpd.GeoDataFrame(
        tp,
        geometry=gpd.points_from_xy(
            tp["Longitude"].astype(float),
            tp["Latitude"].astype(float),
        ),
        crs="EPSG:4326",
    ).to_crs(PROJECTED_CRS)
    return gdf


def load_reizen(reizen_path: pathlib.Path) -> pd.DataFrame:
    """Load IVS reizenbestand CSV with string IDs and lowercase column names."""
    df = pd.read_csv(
        reizen_path,
        sep=";",
        encoding="utf-8-sig",
        dtype=str,
    )
    df.columns = [c.strip().lower() for c in df.columns]
    df = df.dropna(subset=["pseudo_reisid"])
    df["pseudo_reisid"] = df["pseudo_reisid"].str.strip()
    df = df[df["pseudo_reisid"] != ""]
    df = df.drop_duplicates("pseudo_reisid")
    result = df.set_index("pseudo_reisid")
    return result


def load_and_clean_volgorde(
    volgorde_path: pathlib.Path,
    telpunt_types: dict[str, str],
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Load volgorde CSV preserving file order and resolving timestamp ties.

    When multiple telpunten share an exact timestamp within a trip, object
    telpunten (BRUG, SLUIS) take precedence and BLOK telpunten at that same
    timestamp are dropped. Immediately consecutive duplicate telpunten within
    a trip are also collapsed.
    """
    raw = pd.read_csv(
        volgorde_path,
        sep=";",
        encoding="utf-8-sig",
        dtype=str,
    )
    raw.columns = [c.strip() for c in raw.columns]
    n_total_rows = len(raw)

    reis_col = "Pseudo_ReisID"
    time_col = "v05_06_Begindt_evenement"
    code_col = "IOL_TRAJECT_CD"

    valid_id = raw[reis_col].notna() & (raw[reis_col].str.strip() != "")
    n_blank_id = int((~valid_id).sum())
    df = raw.loc[valid_id, [reis_col, time_col, code_col]].copy()
    df[reis_col] = df[reis_col].str.strip()
    df[code_col] = df[code_col].str.strip()
    df = df.rename(
        columns={
            reis_col: "pseudo_reisid",
            time_col: "timestamp",
            code_col: "telpunt",
        }
    )

    df["telpunt_type"] = df["telpunt"].map(telpunt_types).fillna("")
    is_object = df["telpunt_type"].isin(OBJECT_TELPUNT_TYPES)
    has_object_at_ts = is_object.groupby(
        [df["pseudo_reisid"], df["timestamp"]], sort=False
    ).transform("any")
    drop_blok_tie = has_object_at_ts & (df["telpunt_type"] == BLOK_TELPUNT_TYPE)
    n_blok_ties_dropped = int(drop_blok_tie.sum())
    df = df.loc[~drop_blok_tie].copy()

    # Collapse immediately consecutive identical telpunten within the same trip
    same_trip = df["pseudo_reisid"] == df["pseudo_reisid"].shift(1)
    same_tp = df["telpunt"] == df["telpunt"].shift(1)
    is_consec_dup = same_trip & same_tp
    n_consec_dups_dropped = int(is_consec_dup.sum())
    df = df.loc[~is_consec_dup].copy()

    # Parse timestamps to epoch seconds for fast time-gap checks
    ts_parsed = pd.to_datetime(df["timestamp"], format="%d%b%Y:%H:%M:%S")
    df["ts_sec"] = (ts_parsed.astype("int64") // 10**9).astype("int64")

    stats = {
        "total_volgorde_rows": n_total_rows,
        "blank_id_rows": n_blank_id,
        "blok_ties_dropped": n_blok_ties_dropped,
        "consecutive_dups_dropped": n_consec_dups_dropped,
    }
    return df, stats


def extract_routable_edges(G: nx.Graph) -> gpd.GeoDataFrame:
    """Extract non-harbour keyed edges from the graph as projected GeoDataFrame."""
    rows = []
    for u, v, d in G.edges(data=True):
        if (
            d.get("data_source") == "vinharbour"
            or d.get("segment_type") == "harbour_access"
        ):
            continue
        key = get_edge_key(d, u, v)
        geom = d.get("geometry")
        if key is not None and geom is not None:
            rows.append(
                {
                    "edge_key": key,
                    "u": u,
                    "v": v,
                    "geometry": geom,
                }
            )
    gdf = gpd.GeoDataFrame(rows, geometry="geometry", crs="EPSG:4326").to_crs(
        PROJECTED_CRS
    )
    return gdf


def snap_telpunten_to_graph(
    tp_gdf: gpd.GeoDataFrame,
    G: nx.Graph,
    edges_gdf: gpd.GeoDataFrame,
    snap_max_m: float = SNAP_MAX_M,
    snap_tie_m: float = SNAP_TIE_M,
    lock_edge_keys: set[str] | None = None,
) -> tuple[pd.DataFrame, dict[tuple[str, str], float]]:
    """Snap telpunten to nearest graph edges and endpoints.

    For ``SLUIS`` telpunten, any nearby edge within ``snap_max_m`` that carries
    lock chambers (``lock_edge_keys``) is also included in ``cand_keys`` so
    parallel chambers of the same lock complex (e.g. Oranjesluizen + Prins
    Willem-Alexandersluis) match at the complex level.

    Returns:
        snapped: DataFrame indexed by ``telpunt`` with ``primary_key``,
            ``primary_u``, ``primary_v``, ``snap_node``, ``snap_dist_m``,
            ``cand_keys`` (frozenset of candidate edge keys).
        edge_projections: Mapping ``(edge_key, telpunt) -> frac`` where
            ``frac`` in ``[0, 1]`` is the normalized projection along the edge
            geometry from ``u`` to ``v``.
    """
    node_pts_proj: dict[object, Point] = {}
    node_rows = [
        {"node_id": n, "geometry": d["geometry"]}
        for n, d in G.nodes(data=True)
        if d.get("geometry") is not None
    ]
    if node_rows:
        nodes_proj = gpd.GeoDataFrame(
            node_rows, geometry="geometry", crs="EPSG:4326"
        ).to_crs(PROJECTED_CRS)
        node_pts_proj = dict(zip(nodes_proj["node_id"], nodes_proj.geometry))

    edges_indexed = edges_gdf[["edge_key", "u", "v", "geometry"]].assign(
        edge_geom=edges_gdf.geometry
    )
    tp_cols = (
        ["telpunt", "type", "geometry"]
        if "type" in tp_gdf.columns
        else ["telpunt", "geometry"]
    )
    near = gpd.sjoin(
        tp_gdf[tp_cols],
        edges_indexed,
        how="inner",
        predicate="dwithin",
        distance=snap_max_m,
    )
    if near.empty:
        empty_df = pd.DataFrame(
            columns=[
                "primary_key",
                "primary_u",
                "primary_v",
                "snap_node",
                "snap_dist_m",
                "cand_keys",
            ]
        )
        empty_df.index.name = "telpunt"
        return empty_df, {}

    near = near.reset_index(drop=True)
    near["dist_m"] = near.geometry.distance(
        gpd.GeoSeries(near["edge_geom"], crs=PROJECTED_CRS)
    )

    rows = []
    edge_projections: dict[tuple[str, str], float] = {}
    for code, grp in near.groupby("telpunt"):
        dmin = float(grp["dist_m"].min())
        best_row = grp.loc[grp["dist_m"].idxmin()]
        is_cand = grp["dist_m"] <= dmin + snap_tie_m
        if lock_edge_keys and best_row.get("type") == "SLUIS":
            is_cand = is_cand | grp["edge_key"].isin(lock_edge_keys)
        cand = grp.loc[is_cand]
        cand_set = set(cand["edge_key"])
        if best_row.get("type") == "SLUIS":
            for complex_group in LOCK_COMPLEX_EDGE_GROUPS:
                if cand_set & complex_group:
                    cand_set |= complex_group

        u_node = best_row["u"]
        v_node = best_row["v"]
        tp_pt = best_row["geometry"]
        u_pt = node_pts_proj.get(u_node)
        v_pt = node_pts_proj.get(v_node)
        if u_pt is not None and v_pt is not None:
            snap_node = (
                u_node if tp_pt.distance(u_pt) <= tp_pt.distance(v_pt) else v_node
            )
        else:
            snap_node = u_node

        for _, crow in cand.iterrows():
            eg = crow["edge_geom"]
            ek = crow["edge_key"]
            frac = float(eg.project(crow["geometry"], normalized=True))
            # Orient fraction so 0.0 is near u and 1.0 is near v
            cu_pt = node_pts_proj.get(crow["u"])
            cv_pt = node_pts_proj.get(crow["v"])
            if cu_pt is not None and cv_pt is not None and len(eg.coords) >= 2:
                start_pt = Point(eg.coords[0])
                if start_pt.distance(cv_pt) < start_pt.distance(cu_pt):
                    frac = 1.0 - frac
            edge_projections[(ek, code)] = frac

        rows.append(
            {
                "telpunt": code,
                "primary_key": best_row["edge_key"],
                "primary_u": u_node,
                "primary_v": v_node,
                "snap_node": snap_node,
                "snap_dist_m": dmin,
                "cand_keys": frozenset(cand_set),
            }
        )

    snapped = pd.DataFrame(rows).set_index("telpunt")
    return snapped, edge_projections


def _oriented_edge_coords(
    u: object, v: object, d: dict, G: nx.Graph
) -> list[tuple[float, float]]:
    """Return edge coordinates oriented from node u to node v."""
    geom = d.get("geometry")
    u_geom = G.nodes[u].get("geometry")
    v_geom = G.nodes[v].get("geometry")
    if geom is None or not hasattr(geom, "coords"):
        if u_geom is not None and v_geom is not None:
            return [(u_geom.x, u_geom.y), (v_geom.x, v_geom.y)]
        return []

    coords = list(geom.coords)
    if len(coords) < 2:
        return coords
    if u_geom is not None and v_geom is not None:
        start_pt = Point(coords[0])
        if start_pt.distance(v_geom) < start_pt.distance(u_geom):
            coords = list(reversed(coords))
    return coords


def _precompute_oriented_edge_coords(
    G: nx.Graph,
) -> dict[tuple[object, object], np.ndarray]:
    """Precompute oriented coordinate arrays (N, 2) for every directed edge in G."""
    cache: dict[tuple[object, object], np.ndarray] = {}
    for u, v, d in G.edges(data=True):
        coords = _oriented_edge_coords(u, v, d, G)
        arr = np.asarray(coords, dtype=np.float64) if coords else np.empty((0, 2))
        cache[(u, v)] = arr
        cache[(v, u)] = arr[::-1].copy()
    return cache


def _concat_coord_arrays(arrays: list[np.ndarray]) -> np.ndarray:
    """Concatenate coordinate arrays while skipping duplicate junction vertices."""
    parts: list[np.ndarray] = []
    last_pt: np.ndarray | None = None
    for arr in arrays:
        if len(arr) == 0:
            continue
        if last_pt is not None and np.array_equal(last_pt, arr[0]):
            if len(arr) > 1:
                parts.append(arr[1:])
                last_pt = arr[-1]
        else:
            parts.append(arr)
            last_pt = arr[-1]
    if not parts:
        return np.empty((0, 2), dtype=np.float64)
    result = np.concatenate(parts, axis=0)
    return result


def build_path_geometry(
    node_path: list[object],
    G: nx.Graph,
    edge_coords_cache: dict[tuple[object, object], np.ndarray] | None = None,
) -> LineString | Point | None:
    """Build an oriented LineString geometry for a node path on G."""
    if not node_path:
        return None
    if len(node_path) == 1:
        geom = G.nodes[node_path[0]].get("geometry")
        return geom

    arrays: list[np.ndarray] = []
    for u, v in zip(node_path[:-1], node_path[1:]):
        if edge_coords_cache is not None:
            arr = edge_coords_cache.get((u, v))
            if arr is not None and len(arr) > 0:
                arrays.append(arr)
        else:
            coords = _oriented_edge_coords(u, v, G[u][v], G)
            if coords:
                arrays.append(np.asarray(coords, dtype=np.float64))

    merged = _concat_coord_arrays(arrays)
    if len(merged) >= 2:
        result = LineString(merged)
        return result
    if len(merged) == 1:
        result = Point(merged[0])
        return result
    return None


def _build_edge_key_to_telpunten(
    snapped: pd.DataFrame,
) -> dict[str, list[str]]:
    """Invert snapped cand_keys into edge_key -> list of telpunten."""
    mapping: dict[str, list[str]] = defaultdict(list)
    for tp_code, cand_keys in snapped["cand_keys"].items():
        for ek in cand_keys:
            mapping[ek].append(tp_code)
    result = dict(mapping)
    return result


def extract_modelled_waypoints(
    node_path: list[object],
    G: nx.Graph,
    edge_key_to_tp: dict[str, list[str]],
    edge_projections: dict[tuple[str, str], float],
    edge_orientation_u: dict[str, object],
) -> tuple[list[str], list[str]]:
    """Extract ordered edge keys and ordered telpunten along a modelled path."""
    edge_keys: list[str] = []
    waypoints: list[str] = []
    for u, v in zip(node_path[:-1], node_path[1:]):
        d = G[u][v]
        ek = get_edge_key(d, u, v)
        if ek is None:
            continue
        edge_keys.append(ek)
        tps = edge_key_to_tp.get(ek)
        if not tps:
            continue
        if len(tps) == 1:
            ordered = tps
        else:
            ref_u = edge_orientation_u.get(ek)
            forward = ref_u == u
            ordered = sorted(
                tps,
                key=lambda code: (
                    edge_projections.get((ek, code), 0.5)
                    if forward
                    else 1.0 - edge_projections.get((ek, code), 0.5)
                ),
            )
        for code in ordered:
            if not waypoints or waypoints[-1] != code:
                waypoints.append(code)

    return edge_keys, waypoints


def match_waypoints(
    intermediate_obs: list[str],
    route_edge_keys: list[str],
    cand_keys_map: dict[str, frozenset[str]],
    first_wp: str | None = None,
    last_wp: str | None = None,
) -> tuple[int, int, list[str], str | None, list[str]]:
    """Match observed intermediate waypoints against the modelled route edges.

    Primary correctness is set-based: a waypoint counts as hit if any of its
    candidate edges is traversed by the modelled route (including the start and
    end waypoint edges, so co-edge waypoints near the endpoints are not falsely
    missed when Dijkstra starts/ends at one endpoint node). This also avoids
    false mismatches from local BLOK/BRUG registration swaps along the same
    fairway section. Strict in-order hits are also counted for diagnostics.

    Extra waypoints on the modelled route are ignored (not an error).
    Unsnapped intermediate waypoints are returned separately and do not count
    as missed network waypoints.

    Returns:
        (n_hit, n_hit_in_order, missed_waypoints, first_missed_waypoint, unmapped_waypoints)
    """
    route_edge_set = set(route_edge_keys)
    if first_wp and first_wp in cand_keys_map:
        route_edge_set |= cand_keys_map[first_wp]
    if last_wp and last_wp in cand_keys_map:
        route_edge_set |= cand_keys_map[last_wp]
    unmapped: list[str] = []
    missed: list[str] = []
    n_hit = 0
    n_hit_in_order = 0
    pos = 0
    last_matched_idx = -1

    for tp_code in intermediate_obs:
        cands = cand_keys_map.get(tp_code)
        if not cands:
            unmapped.append(tp_code)
            continue

        if cands & route_edge_set:
            n_hit += 1
        else:
            missed.append(tp_code)

        # Also track strict chronological order hits for diagnostics
        search_start = max(0, last_matched_idx) if last_matched_idx >= 0 else pos
        found_idx = -1
        for idx in range(search_start, len(route_edge_keys)):
            if route_edge_keys[idx] in cands:
                found_idx = idx
                break
        if found_idx >= 0:
            n_hit_in_order += 1
            last_matched_idx = found_idx
            pos = found_idx

    first_missed = missed[0] if missed else None
    return n_hit, n_hit_in_order, missed, first_missed, unmapped


def match_waypoints_in_order(
    intermediate_obs: list[str],
    route_edge_keys: list[str],
    cand_keys_map: dict[str, frozenset[str]],
) -> tuple[int, list[str], str | None, list[str]]:
    """Backward-compatible wrapper returning set-based missed waypoints."""
    n_hit, _, missed, first_missed, unmapped = match_waypoints(
        intermediate_obs, route_edge_keys, cand_keys_map
    )
    return n_hit, missed, first_missed, unmapped


def _precompute_sk_edge_data(
    G: nx.Graph,
    sk_codes: list[str],
    dtv_db: dict,
    lookup: dict,
) -> tuple[
    dict[str, dict[tuple[object, object], float]],
    dict[str, dict[str, dict[str, float]]],
]:
    """Precompute Dijkstra weights and penalty breakdowns per unique SK_CODE."""
    weights_by_sk: dict[str, dict[tuple[object, object], float]] = {}
    penalties_by_sk: dict[str, dict[str, dict[str, float]]] = {}
    edge_list = list(G.edges(data=True))

    for sk in sk_codes:
        dims = get_ship_dimensions(sk, 0.0, 0.0, dtv_db)
        w_map: dict[tuple[object, object], float] = {}
        p_map: dict[str, dict[str, float]] = {}
        for u, v, d in edge_list:
            ek = get_edge_key(d, u, v)
            struct = lookup.get(ek, {"chambers": [], "openings": []})
            w = get_edge_weight_soft(d, struct, dims)
            w_map[(u, v)] = w
            w_map[(v, u)] = w
            if ek is not None:
                total_pen, _, by_source = get_edge_constraints(d, struct, dims)
                if total_pen > 0.0:
                    p_map[ek] = by_source
        weights_by_sk[sk] = w_map
        penalties_by_sk[sk] = p_map

    return weights_by_sk, penalties_by_sk


def _compute_modelled_routes(
    G: nx.Graph,
    route_requests: set[tuple[object, object, str]],
    weights_by_sk: dict[str, dict[tuple[object, object], float]],
    penalties_by_sk: dict[str, dict[str, dict[str, float]]],
    edge_key_to_tp: dict[str, list[str]],
    edge_projections: dict[tuple[str, str], float],
    edge_orientation_u: dict[str, object],
    edge_coords_cache: dict[tuple[object, object], list[tuple[float, float]]],
) -> dict[tuple[object, object, str], dict | None]:
    """Run deduplicated single-source Dijkstra per (sk_code, start_node)."""
    by_sk_start: dict[tuple[str, object], set[object]] = defaultdict(set)
    for start_node, end_node, sk in route_requests:
        by_sk_start[(sk, start_node)].add(end_node)

    results: dict[tuple[object, object, str], dict | None] = {}
    for (sk, start_node), targets in tqdm(
        by_sk_start.items(),
        total=len(by_sk_start),
        desc="Routing (SK, start)",
        unit="src",
    ):
        w_map = weights_by_sk[sk]
        p_map = penalties_by_sk[sk]

        def _weight(u, v, _d, _wm=w_map):
            return _wm[(u, v)]

        _, paths = nx.single_source_dijkstra(G, start_node, weight=_weight)
        for end_node in targets:
            node_path = paths.get(end_node)
            if node_path is None:
                results[(start_node, end_node, sk)] = None
                continue

            edge_keys, mod_wps = extract_modelled_waypoints(
                node_path, G, edge_key_to_tp, edge_projections, edge_orientation_u
            )
            dist_m = sum(
                float(G[u][v].get("length_m", 0.0))
                for u, v in zip(node_path[:-1], node_path[1:])
            )
            pen_totals = {
                "total": 0.0,
                "lock": 0.0,
                "bridge": 0.0,
                "fairway": 0.0,
                "sea": 0.0,
                "cemt": 0.0,
                "weir": 0.0,
            }
            pen_edges: dict[str, float] = {}
            for ek in edge_keys:
                by_src = p_map.get(ek)
                if by_src:
                    for src_k in pen_totals:
                        pen_totals[src_k] += by_src.get(src_k, 0.0)
                    pen_edges[ek] = by_src["total"]

            geom = build_path_geometry(node_path, G, edge_coords_cache)
            results[(start_node, end_node, sk)] = {
                "node_path": node_path,
                "edge_keys": edge_keys,
                "modelled_waypoints": mod_wps,
                "distance_m": dist_m,
                "penalties": pen_totals,
                "penalized_edges": pen_edges,
                "geometry": geom,
            }

    return results


def _compute_observed_legs(
    G: nx.Graph,
    leg_pairs: set[tuple[object, object]],
    edge_coords_cache: dict[tuple[object, object], np.ndarray],
    sea_edges: set[tuple[object, object]],
) -> dict[
    tuple[object, object],
    tuple[float, list[str], np.ndarray, bool] | None,
]:
    """Compute length-weighted shortest paths, edge keys, coords, and sea flag."""
    by_start: dict[object, set[object]] = defaultdict(set)
    for u, v in leg_pairs:
        by_start[u].add(v)

    leg_cache: dict[
        tuple[object, object],
        tuple[float, list[str], np.ndarray, bool] | None,
    ] = {}
    for start_node, targets in tqdm(
        by_start.items(),
        total=len(by_start),
        desc="Observed legs",
        unit="src",
    ):
        dists, paths = nx.single_source_dijkstra(G, start_node, weight="length_m")
        for end_node in targets:
            if end_node in paths:
                leg_nodes = paths[end_node]
                leg_eks: list[str] = []
                leg_arrays: list[np.ndarray] = []
                uses_sea = False
                for a, b in zip(leg_nodes[:-1], leg_nodes[1:]):
                    if (a, b) in sea_edges:
                        uses_sea = True
                    ek = get_edge_key(G[a][b], a, b)
                    if ek is not None:
                        leg_eks.append(ek)
                    ec = edge_coords_cache.get((a, b))
                    if ec is not None and len(ec) > 0:
                        leg_arrays.append(ec)
                leg_cache[(start_node, end_node)] = (
                    float(dists[end_node]),
                    leg_eks,
                    _concat_coord_arrays(leg_arrays),
                    uses_sea,
                )
            else:
                leg_cache[(start_node, end_node)] = None

    return leg_cache


def _reconstruct_observed_route(
    snapped_nodes: tuple[object, ...],
    leg_cache: dict[
        tuple[object, object],
        tuple[float, list[str], np.ndarray, bool] | None,
    ],
    G: nx.Graph,
) -> tuple[float | None, list[str], LineString | Point | None]:
    """Reconstruct observed distance, edge keys and geometry across consecutive nodes."""
    if not snapped_nodes:
        return None, [], None
    if len(snapped_nodes) == 1:
        pt = G.nodes[snapped_nodes[0]].get("geometry")
        return 0.0, [], pt

    total_dist = 0.0
    edge_keys: list[str] = []
    arrays: list[np.ndarray] = []
    all_connected = True

    for u, v in zip(snapped_nodes[:-1], snapped_nodes[1:]):
        if u == v:
            continue
        leg = leg_cache.get((u, v))
        if leg is None:
            all_connected = False
            continue
        leg_dist, leg_eks, leg_coords, _ = leg
        total_dist += leg_dist
        edge_keys.extend(leg_eks)
        if len(leg_coords) > 0:
            arrays.append(leg_coords)

    merged = _concat_coord_arrays(arrays)
    geom: LineString | Point | None = None
    if len(merged) >= 2:
        geom = LineString(merged)
    elif len(merged) == 1:
        geom = Point(merged[0])
    elif snapped_nodes:
        geom = G.nodes[snapped_nodes[0]].get("geometry")

    obs_dist = total_dist if all_connected else None
    return obs_dist, edge_keys, geom


def _fallback_trip_geometry(
    obs_waypoints: list[str],
    tp_coords_4326: dict[str, Point],
) -> LineString | Point | None:
    """Create a fallback LineString (or Point) from observed telpunt coordinates."""
    pts = [tp_coords_4326[w] for w in obs_waypoints if w in tp_coords_4326]
    if not pts:
        return None
    if len(pts) == 1:
        return pts[0]
    first_pt = pts[0]
    last_pt = pts[-1]
    if first_pt.equals(last_pt):
        return first_pt
    result = LineString([(first_pt.x, first_pt.y), (last_pt.x, last_pt.y)])
    return result


def render_validation_report(
    summary: dict,
    output_dir: pathlib.Path,
) -> tuple[pathlib.Path, pathlib.Path]:
    """Render Markdown and HTML validation reports from the Jinja2 template."""
    template_dir = pathlib.Path(__file__).resolve().parent / "templates"
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(str(template_dir)),
        autoescape=False,
    )
    template = env.get_template("validation_report.md.j2")
    md_text = template.render(**summary)

    md_path = output_dir / "report.md"
    md_path.write_text(md_text, encoding="utf-8")

    html_body = markdown.markdown(
        md_text,
        extensions=["tables", "fenced_code", "nl2br"],
    )
    html_text = HTML_TEMPLATE.replace(
        "__TITLE__", "IVS Route Validation Report"
    ).replace("__CONTENT__", html_body)
    html_path = output_dir / "report.html"
    html_path.write_text(html_text, encoding="utf-8")
    return md_path, html_path


def _split_out_of_domain_trip(
    obs_wps: list[str],
    obs_ts: list[str],
    obs_ts_sec: list[int],
    snap_node_map: dict[str, object],
    obs_leg_cache: dict[
        tuple[object, object], tuple[float, list[str], np.ndarray, bool] | None
    ],
    tp_coords_proj: dict[str, Point],
    max_gap_hours: float,
    max_gap_dist_km: float,
) -> tuple[list[tuple[list[str], list[str]]], int, int]:
    """Split a trip's waypoint sequence when the vessel went out of domain.

    A split is inserted between consecutive waypoints ``(tp_a, tp_b)`` if:
    1. The shortest network leg between ``tp_a`` and ``tp_b`` traverses a sea
       edge (``uses_sea`` is True), OR
    2. The time gap exceeds ``max_gap_hours`` AND the distance between
       ``tp_a`` and ``tp_b`` exceeds ``max_gap_dist_km`` (distinguishing
       out-of-domain excursions from normal port stays / weekend pauses).

    Returns:
        (segments, n_sea_splits, n_gap_dist_splits)
    """
    if len(obs_wps) <= 1:
        return [(obs_wps, obs_ts)], 0, 0

    max_gap_sec = max_gap_hours * 3600.0
    max_gap_dist_m = max_gap_dist_km * 1000.0
    segments: list[tuple[list[str], list[str]]] = []
    start_idx = 0
    n_sea_splits = 0
    n_gap_dist_splits = 0

    for idx in range(len(obs_wps) - 1):
        tp_a = obs_wps[idx]
        tp_b = obs_wps[idx + 1]
        node_a = snap_node_map.get(tp_a)
        node_b = snap_node_map.get(tp_b)

        leg = (
            obs_leg_cache.get((node_a, node_b))
            if node_a is not None and node_b is not None and node_a != node_b
            else None
        )
        uses_sea = leg[3] if leg is not None else False

        split_here = False
        if uses_sea:
            split_here = True
            n_sea_splits += 1
        elif (obs_ts_sec[idx + 1] - obs_ts_sec[idx]) > max_gap_sec:
            if leg is not None:
                dist_m = leg[0]
            elif tp_a in tp_coords_proj and tp_b in tp_coords_proj:
                dist_m = float(tp_coords_proj[tp_a].distance(tp_coords_proj[tp_b]))
            else:
                dist_m = 0.0
            if dist_m > max_gap_dist_m:
                split_here = True
                n_gap_dist_splits += 1

        if split_here:
            segments.append((obs_wps[start_idx : idx + 1], obs_ts[start_idx : idx + 1]))
            start_idx = idx + 1

    segments.append((obs_wps[start_idx:], obs_ts[start_idx:]))
    return segments, n_sea_splits, n_gap_dist_splits


def validate_ivs_routes(
    reizen_path: pathlib.Path,
    volgorde_path: pathlib.Path,
    telpunten_path: pathlib.Path,
    graph_path: pathlib.Path,
    output_dir: pathlib.Path,
    reference_dir: pathlib.Path = pathlib.Path("reference"),
    snap_max_m: float = SNAP_MAX_M,
    snap_tie_m: float = SNAP_TIE_M,
    max_gap_hours: float = DEFAULT_MAX_GAP_HOURS,
    max_gap_dist_km: float = DEFAULT_MAX_GAP_DIST_KM,
    structures_lookup: dict | None = None,
    dtv_db: dict | None = None,
) -> dict:
    """Validate IVS route assignment against observed telpunt waypoint sequences.

    Routes each eligible trip from its first observed telpunt to its last
    observed telpunt using ``fis.ivs.assign`` weights/penalties, compares the
    modelled route against observed intermediate waypoints, and writes
    GeoParquet trip layers, a summary GeoPackage, plus Markdown and HTML reports.
    """
    output_dir.mkdir(parents=True, exist_ok=True)

    logger.info("Loading graph from %s...", graph_path)
    with open(graph_path, "rb") as f:
        G: nx.Graph = pickle.load(f)

    if dtv_db is None:
        dtv_db = load_shiptypes(reference_dir)
    if structures_lookup is None:
        structures_lookup = build_edge_structures_lookup()

    logger.info("Loading telpunten from %s...", telpunten_path)
    tp_gdf = load_telpunten(telpunten_path)
    tp_first = tp_gdf.drop_duplicates("telpunt").set_index("telpunt")
    telpunt_types = tp_first["type"].to_dict()
    tp_coords_proj = tp_first.geometry.to_dict()
    tp_4326 = tp_first.to_crs("EPSG:4326")
    tp_coords_4326 = tp_4326.geometry.to_dict()

    logger.info("Snapping telpunten to graph edges...")
    edges_gdf = extract_routable_edges(G)
    lock_edge_keys = {ek for ek, st in structures_lookup.items() if st.get("chambers")}
    snapped, edge_projections = snap_telpunten_to_graph(
        tp_gdf,
        G,
        edges_gdf,
        snap_max_m=snap_max_m,
        snap_tie_m=snap_tie_m,
        lock_edge_keys=lock_edge_keys,
    )
    edge_key_to_tp = _build_edge_key_to_telpunten(snapped)
    edge_orientation_u = dict(zip(edges_gdf["edge_key"], edges_gdf["u"]))
    cand_keys_map = snapped["cand_keys"].to_dict()
    snap_node_map = snapped["snap_node"].to_dict()

    t_load = time.perf_counter()
    logger.info("Loading reizen from %s...", reizen_path)
    reizen = load_reizen(reizen_path)
    reizen_cols = list(reizen.columns)

    logger.info("Loading and cleaning volgorde from %s...", volgorde_path)
    volgorde, volgorde_stats = load_and_clean_volgorde(volgorde_path, telpunt_types)

    # Group passages per trip preserving chronological file order
    grouped = volgorde.groupby("pseudo_reisid", sort=False)
    trip_waypoints: dict[str, list[str]] = grouped["telpunt"].apply(list).to_dict()
    trip_timestamps: dict[str, list[str]] = grouped["timestamp"].apply(list).to_dict()
    trip_ts_sec: dict[str, list[int]] = grouped["ts_sec"].apply(list).to_dict()
    del volgorde, grouped
    gc.collect()
    logger.info(
        "Loaded %d trips and grouped volgorde in %.1fs.",
        len(reizen),
        time.perf_counter() - t_load,
    )

    # Precompute oriented edge geometries, sea edges, and observed legs before splitting
    t_route = time.perf_counter()
    logger.info("Precomputing oriented edge geometries and sea edges...")
    edge_coords_cache = _precompute_oriented_edge_coords(G)
    sea_edges: set[tuple[object, object]] = set()
    for u, v, d in G.edges(data=True):
        if calc_sea_penalties(d):
            sea_edges.add((u, v))
            sea_edges.add((v, u))

    reizen_dict = reizen.to_dict("index")
    del reizen
    gc.collect()

    obs_leg_pairs: set[tuple[object, object]] = set()
    for rid in reizen_dict:
        obs_wps = trip_waypoints.get(rid, [])
        snapped_nodes = [snap_node_map[w] for w in obs_wps if w in snap_node_map]
        for a, b in zip(snapped_nodes[:-1], snapped_nodes[1:]):
            if a != b:
                obs_leg_pairs.add((a, b))

    logger.info(
        "Computing %d unique observed leg shortest paths...", len(obs_leg_pairs)
    )
    obs_leg_cache = _compute_observed_legs(
        G, obs_leg_pairs, edge_coords_cache, sea_edges
    )

    # Split trips on out-of-domain jumps (sea edges or long time-gap + large distance)
    route_requests: set[tuple[object, object, str]] = set()
    sk_codes_needed: set[str] = set()
    trip_meta: list[dict] = []
    n_trips_split = 0
    n_sea_splits_total = 0
    n_gap_dist_splits_total = 0

    for rid, row in reizen_dict.items():
        raw_wps = trip_waypoints.get(rid, [])
        raw_ts = trip_timestamps.get(rid, [])
        raw_sec = trip_ts_sec.get(rid, [])
        sk_raw = row.get("sk_code")
        sk_code = sk_raw.strip() if is_valid(sk_raw) and str(sk_raw).strip() else None

        if raw_wps:
            segments, n_sea, n_gap = _split_out_of_domain_trip(
                raw_wps,
                raw_ts,
                raw_sec,
                snap_node_map,
                obs_leg_cache,
                tp_coords_proj,
                max_gap_hours=max_gap_hours,
                max_gap_dist_km=max_gap_dist_km,
            )
            if len(segments) > 1:
                n_trips_split += 1
                n_sea_splits_total += n_sea
                n_gap_dist_splits_total += n_gap
        else:
            segments = [([], [])]

        is_split = len(segments) > 1
        for seg_idx, (obs_wps, obs_ts) in enumerate(segments, start=1):
            sub_rid = f"{rid}_{seg_idx}" if is_split else rid
            snapped_nodes = tuple(
                snap_node_map[w] for w in obs_wps if w in snap_node_map
            )
            first_wp = obs_wps[0] if obs_wps else None
            last_wp = obs_wps[-1] if obs_wps else None
            start_node = snap_node_map.get(first_wp) if first_wp else None
            end_node = snap_node_map.get(last_wp) if last_wp else None

            pre_status: str | None = None
            if len(obs_wps) < 3:
                pre_status = "too_few_waypoints"
            elif first_wp == last_wp or (
                start_node is not None and start_node == end_node
            ):
                pre_status = "round_trip"
            elif sk_code is None:
                pre_status = "no_sk_code"
            elif start_node is None or end_node is None:
                pre_status = "unsnapped_endpoint"
            else:
                sk_codes_needed.add(sk_code)
                route_requests.add((start_node, end_node, sk_code))

            trip_meta.append(
                {
                    "pseudo_reisid": sub_rid,
                    "parent_reisid": rid,
                    "row": row,
                    "obs_wps": obs_wps,
                    "first_ts": obs_ts[0] if obs_ts else None,
                    "last_ts": obs_ts[-1] if obs_ts else None,
                    "n_passages": len(obs_wps),
                    "snapped_nodes": snapped_nodes,
                    "sk_code": sk_code,
                    "first_wp": first_wp,
                    "last_wp": last_wp,
                    "start_node": start_node,
                    "end_node": end_node,
                    "pre_status": pre_status,
                }
            )
    del reizen_dict, trip_waypoints, trip_timestamps, trip_ts_sec
    gc.collect()

    volgorde_stats["trips_split"] = n_trips_split
    volgorde_stats["sea_splits"] = n_sea_splits_total
    volgorde_stats["gap_dist_splits"] = n_gap_dist_splits_total
    volgorde_stats["max_gap_hours"] = max_gap_hours
    volgorde_stats["max_gap_dist_km"] = max_gap_dist_km
    logger.info(
        "Split %d trips on out-of-domain jumps (%d sea, %d gap+dist) -> %d total sub-trips.",
        n_trips_split,
        n_sea_splits_total,
        n_gap_dist_splits_total,
        len(trip_meta),
    )

    logger.info(
        "Precomputing edge weights for %d SK codes and %d unique routes...",
        len(sk_codes_needed),
        len(route_requests),
    )
    weights_by_sk, penalties_by_sk = _precompute_sk_edge_data(
        G, sorted(sk_codes_needed), dtv_db, structures_lookup
    )
    route_cache = _compute_modelled_routes(
        G,
        route_requests,
        weights_by_sk,
        penalties_by_sk,
        edge_key_to_tp,
        edge_projections,
        edge_orientation_u,
        edge_coords_cache,
    )
    del weights_by_sk, penalties_by_sk, edge_coords_cache
    logger.info("Routing finished in %.1fs.", time.perf_counter() - t_route)

    # Stream trip and observed_routes layers to GeoParquet in chunks (fast in QGIS, bounded RAM)
    trips_parquet_path = output_dir / "trips.geoparquet"
    obs_parquet_path = output_dir / "observed_routes.geoparquet"
    gpkg_path = output_dir / "ivs_validation.gpkg"
    for p in (trips_parquet_path, obs_parquet_path, gpkg_path):
        if p.exists():
            p.unlink()

    edge_length_by_key: dict[str, float] = {}
    for u, v, d in G.edges(data=True):
        ek = get_edge_key(d, u, v)
        if ek is not None:
            edge_length_by_key[ek] = max(
                edge_length_by_key.get(ek, 0.0), float(d.get("length_m", 0.0))
            )

    t_eval = time.perf_counter()
    logger.info(
        "Evaluating %d trips and streaming to %s / %s...",
        len(trip_meta),
        trips_parquet_path.name,
        obs_parquet_path.name,
    )

    trip_chunk: list[dict] = []
    obs_chunk: list[dict] = []
    summary_records: list[dict] = []
    trips_writer: pq.ParquetWriter | None = None
    obs_writer: pq.ParquetWriter | None = None

    trip_str_cols = (
        ["pseudo_reisid", "parent_reisid"]
        + reizen_cols
        + [
            "first_timestamp",
            "last_timestamp",
            "first_waypoint",
            "last_waypoint",
            "observed_waypoints",
            "modelled_waypoints",
            "missed_waypoints",
            "first_missed_waypoint",
            "penalties_detail",
            "status",
        ]
    )
    trip_int_cols = [
        "n_passages",
        "n_waypoints_total",
        "n_waypoints_hit",
        "n_waypoints_hit_in_order",
        "n_waypoints_missed",
        "n_waypoints_unmapped",
    ]
    trip_float_cols = [
        "waypoint_hit_rate",
        "penalty_total",
        "penalty_lock",
        "penalty_bridge",
        "penalty_fairway",
        "penalty_sea",
        "penalty_cemt",
        "penalty_weir",
        "observed_distance_m",
        "modelled_distance_m",
        "distance_diff_m",
        "shared_distance_m",
        "km_overlap_ratio",
    ]
    obs_str_cols = [
        "pseudo_reisid",
        "sk_code",
        "status",
        "first_waypoint",
        "last_waypoint",
        "observed_waypoints",
    ]
    obs_float_cols = ["observed_distance_m"]

    tp_obs_cnt: Counter = Counter()
    tp_hit_cnt: Counter = Counter()
    tp_missed_cnt: Counter = Counter()
    tp_first_missed_cnt: Counter = Counter()

    edge_obs_cnt: Counter = Counter()
    edge_mod_cnt: Counter = Counter()
    edge_pen_cnt: Counter = Counter()
    edge_pen_sum: defaultdict[str, float] = defaultdict(float)

    obs_route_cache: dict[
        tuple[object, ...], tuple[float | None, list[str], LineString | Point | None]
    ] = {}

    def _cast_chunk(
        gdf: gpd.GeoDataFrame,
        str_cols: list[str],
        int_cols: list[str],
        float_cols: list[str],
    ) -> gpd.GeoDataFrame:
        for col in str_cols:
            gdf[col] = gdf[col].astype("string")
        for col in int_cols:
            gdf[col] = gdf[col].astype("int64")
        for col in float_cols:
            gdf[col] = pd.to_numeric(gdf[col], errors="coerce").astype("float64")
        return gdf

    def _flush_chunks() -> None:
        nonlocal trips_writer, obs_writer
        if not trip_chunk:
            return
        trips_gdf_chunk = _cast_chunk(
            gpd.GeoDataFrame(trip_chunk, geometry="geometry", crs="EPSG:4326"),
            trip_str_cols,
            trip_int_cols,
            trip_float_cols,
        )
        trips_table = _geopandas_to_arrow(trips_gdf_chunk, write_covering_bbox=True)
        if trips_writer is None:
            trips_writer = pq.ParquetWriter(
                trips_parquet_path, trips_table.schema, compression="snappy"
            )
        trips_writer.write_table(trips_table)
        trip_chunk.clear()

        obs_gdf_chunk = _cast_chunk(
            gpd.GeoDataFrame(obs_chunk, geometry="geometry", crs="EPSG:4326"),
            obs_str_cols,
            [],
            obs_float_cols,
        )
        obs_table = _geopandas_to_arrow(obs_gdf_chunk, write_covering_bbox=True)
        if obs_writer is None:
            obs_writer = pq.ParquetWriter(
                obs_parquet_path, obs_table.schema, compression="snappy"
            )
        obs_writer.write_table(obs_table)
        obs_chunk.clear()

    for item in tqdm(
        trip_meta, total=len(trip_meta), desc="Evaluating trips", unit="trip"
    ):
        rid = item["pseudo_reisid"]
        row = item["row"]
        obs_wps = item["obs_wps"]
        snapped_nodes = item["snapped_nodes"]
        sk_code = item["sk_code"]
        first_wp = item["first_wp"]
        last_wp = item["last_wp"]
        start_node = item["start_node"]
        end_node = item["end_node"]
        status = item["pre_status"]

        cached_obs = obs_route_cache.get(snapped_nodes)
        if cached_obs is None:
            cached_obs = _reconstruct_observed_route(snapped_nodes, obs_leg_cache, G)
            obs_route_cache[snapped_nodes] = cached_obs
        obs_dist_m, obs_edge_keys, obs_geom = cached_obs
        fallback_geom = _fallback_trip_geometry(obs_wps, tp_coords_4326)
        if obs_geom is None:
            obs_geom = fallback_geom

        mod_wps: list[str] = []
        mod_dist_m: float | None = None
        mod_geom: LineString | Point | None = None
        pen_totals = {
            "total": 0.0,
            "lock": 0.0,
            "bridge": 0.0,
            "fairway": 0.0,
            "sea": 0.0,
            "cemt": 0.0,
            "weir": 0.0,
        }
        pen_detail = ""
        n_wp_total = 0
        n_wp_hit = 0
        n_wp_hit_in_order = 0
        n_wp_missed = 0
        n_wp_unmapped = 0
        missed_wps: list[str] = []
        first_missed_wp: str | None = None
        shared_dist_m: float | None = None
        km_overlap_ratio: float | None = None

        if status is None:
            route_info = route_cache.get((start_node, end_node, sk_code))
            if route_info is None:
                status = "no_path"
            else:
                mod_wps = route_info["modelled_waypoints"]
                mod_dist_m = route_info["distance_m"]
                mod_geom = route_info["geometry"]
                pen_totals = route_info["penalties"]
                pen_edges = route_info["penalized_edges"]
                if pen_edges:
                    pen_detail = ";".join(
                        f"{ek}:{val:.1f}" for ek, val in sorted(pen_edges.items())
                    )

                obs_ek_set = set(obs_edge_keys)
                mod_ek_set = set(route_info["edge_keys"])
                shared_dist_m = sum(
                    edge_length_by_key.get(ek, 0.0) for ek in (obs_ek_set & mod_ek_set)
                )
                union_dist_m = sum(
                    edge_length_by_key.get(ek, 0.0) for ek in (obs_ek_set | mod_ek_set)
                )
                if union_dist_m > 0.0:
                    km_overlap_ratio = shared_dist_m / union_dist_m
                elif obs_dist_m == 0.0 and mod_dist_m == 0.0:
                    km_overlap_ratio = 1.0

                intermediate_obs = obs_wps[1:-1]
                (
                    n_wp_hit,
                    n_wp_hit_in_order,
                    missed_wps,
                    first_missed_wp,
                    unmapped_wps,
                ) = match_waypoints(
                    intermediate_obs,
                    route_info["edge_keys"],
                    cand_keys_map,
                    first_wp=first_wp,
                    last_wp=last_wp,
                )
                n_wp_unmapped = len(unmapped_wps)
                n_wp_missed = len(missed_wps)
                n_wp_total = n_wp_hit + n_wp_missed

                if n_wp_total == 0:
                    status = "too_few_waypoints"
                elif n_wp_missed == 0:
                    status = "match"
                else:
                    status = "mismatch"

                # Aggregate telpunt and edge statistics for evaluated trips
                if status in ("match", "mismatch"):
                    for w in intermediate_obs:
                        if w in cand_keys_map:
                            tp_obs_cnt[w] += 1
                    missed_set = set(missed_wps)
                    for w in intermediate_obs:
                        if w in cand_keys_map and w not in missed_set:
                            tp_hit_cnt[w] += 1
                    for w in missed_wps:
                        tp_missed_cnt[w] += 1
                    if first_missed_wp is not None:
                        tp_first_missed_cnt[first_missed_wp] += 1

                    for ek in set(obs_edge_keys):
                        edge_obs_cnt[ek] += 1
                    for ek in set(route_info["edge_keys"]):
                        edge_mod_cnt[ek] += 1
                    for ek, pval in pen_edges.items():
                        edge_pen_cnt[ek] += 1
                        edge_pen_sum[ek] += pval

        if mod_geom is None:
            mod_geom = fallback_geom

        dist_diff_m = (
            mod_dist_m - obs_dist_m
            if mod_dist_m is not None and obs_dist_m is not None
            else None
        )
        hit_rate = n_wp_hit / n_wp_total if n_wp_total > 0 else None

        rec: dict = {"pseudo_reisid": rid, "parent_reisid": item["parent_reisid"]}
        for col in reizen_cols:
            rec[col] = row[col]
        rec.update(
            {
                "first_timestamp": item["first_ts"],
                "last_timestamp": item["last_ts"],
                "n_passages": int(item["n_passages"]),
                "first_waypoint": first_wp,
                "last_waypoint": last_wp,
                "observed_waypoints": ",".join(obs_wps),
                "modelled_waypoints": ",".join(mod_wps),
                "n_waypoints_total": n_wp_total,
                "n_waypoints_hit": n_wp_hit,
                "n_waypoints_hit_in_order": n_wp_hit_in_order,
                "n_waypoints_missed": n_wp_missed,
                "n_waypoints_unmapped": n_wp_unmapped,
                "waypoint_hit_rate": hit_rate,
                "missed_waypoints": ",".join(missed_wps),
                "first_missed_waypoint": first_missed_wp,
                "penalty_total": pen_totals["total"],
                "penalty_lock": pen_totals["lock"],
                "penalty_bridge": pen_totals["bridge"],
                "penalty_fairway": pen_totals["fairway"],
                "penalty_sea": pen_totals["sea"],
                "penalty_cemt": pen_totals["cemt"],
                "penalty_weir": pen_totals["weir"],
                "penalties_detail": pen_detail,
                "observed_distance_m": obs_dist_m,
                "modelled_distance_m": mod_dist_m,
                "distance_diff_m": dist_diff_m,
                "shared_distance_m": shared_dist_m,
                "km_overlap_ratio": km_overlap_ratio,
                "status": status,
                "geometry": mod_geom,
            }
        )
        trip_chunk.append(rec)

        obs_chunk.append(
            {
                "pseudo_reisid": rid,
                "sk_code": sk_code,
                "status": status,
                "first_waypoint": first_wp,
                "last_waypoint": last_wp,
                "observed_waypoints": ",".join(obs_wps),
                "observed_distance_m": obs_dist_m,
                "geometry": obs_geom,
            }
        )

        summary_records.append(
            {
                "pseudo_reisid": rid,
                "status": status,
                "segment": row.get("segment"),
                "sk_code": sk_code,
                "first_waypoint": first_wp,
                "last_waypoint": last_wp,
                "first_missed_waypoint": first_missed_wp,
                "waypoint_hit_rate": hit_rate,
                "observed_distance_m": obs_dist_m,
                "modelled_distance_m": mod_dist_m,
                "distance_diff_m": dist_diff_m,
                "shared_distance_m": shared_dist_m,
                "km_overlap_ratio": km_overlap_ratio,
                "penalty_total": pen_totals["total"],
                "penalty_lock": pen_totals["lock"],
                "penalty_bridge": pen_totals["bridge"],
                "penalty_fairway": pen_totals["fairway"],
                "penalty_sea": pen_totals["sea"],
                "penalty_cemt": pen_totals["cemt"],
                "penalty_weir": pen_totals["weir"],
            }
        )

        if len(trip_chunk) >= PARQUET_CHUNK_SIZE:
            _flush_chunks()

    _flush_chunks()
    if trips_writer is not None:
        trips_writer.close()
    if obs_writer is not None:
        obs_writer.close()
    del trip_meta, route_cache, obs_leg_cache, obs_route_cache
    gc.collect()
    logger.info(
        "Evaluated and wrote GeoParquet layers in %.1fs.",
        time.perf_counter() - t_eval,
    )

    trips_summary_df = pd.DataFrame(summary_records)

    # Build telpunten summary layer
    tp_layer = tp_4326[["naam", "type", "vaarweg", "hectometer", "geometry"]].copy()
    tp_layer = tp_layer.join(snapped[["primary_key", "snap_dist_m"]], how="left")
    tp_layer["snapped"] = tp_layer["primary_key"].notna()
    tp_layer["observed_trips"] = (
        pd.Series(tp_obs_cnt).reindex(tp_layer.index).fillna(0).astype(int)
    )
    tp_layer["modelled_hits"] = (
        pd.Series(tp_hit_cnt).reindex(tp_layer.index).fillna(0).astype(int)
    )
    tp_layer["missed_count"] = (
        pd.Series(tp_missed_cnt).reindex(tp_layer.index).fillna(0).astype(int)
    )
    tp_layer["first_missed_count"] = (
        pd.Series(tp_first_missed_cnt).reindex(tp_layer.index).fillna(0).astype(int)
    )
    tp_layer["miss_rate"] = np.where(
        tp_layer["observed_trips"] > 0,
        tp_layer["missed_count"] / tp_layer["observed_trips"],
        np.nan,
    )
    tp_layer = gpd.GeoDataFrame(
        tp_layer.reset_index(), geometry="geometry", crs="EPSG:4326"
    )

    # Build edges summary layer
    edge_rows = []
    for u, v, d in G.edges(data=True):
        ek = get_edge_key(d, u, v)
        geom = d.get("geometry")
        if ek is None or geom is None:
            continue
        obs_c = int(edge_obs_cnt.get(ek, 0))
        mod_c = int(edge_mod_cnt.get(ek, 0))
        pen_c = int(edge_pen_cnt.get(ek, 0))
        pen_s = float(edge_pen_sum.get(ek, 0.0))
        edge_rows.append(
            {
                "edge_key": ek,
                "name": d.get("name"),
                "cemt_class": d.get("cemt_class"),
                "length_m": float(d.get("length_m", 0.0)),
                "observed_trips": obs_c,
                "modelled_trips": mod_c,
                "diff_trips": mod_c - obs_c,
                "penalized_trips": pen_c,
                "total_penalty": pen_s,
                "geometry": geom,
            }
        )
    edges_layer = gpd.GeoDataFrame(edge_rows, geometry="geometry", crs="EPSG:4326")

    logger.info("Writing telpunten and edges layers to %s...", gpkg_path)
    tp_layer.to_file(gpkg_path, layer="telpunten", driver="GPKG", mode="w")
    edges_layer.to_file(gpkg_path, layer="edges", driver="GPKG", mode="w")

    # Build report summary
    summary = _build_report_summary(
        trips_gdf=trips_summary_df,
        tp_layer=tp_layer,
        volgorde_stats=volgorde_stats,
        reizen_path=reizen_path,
        volgorde_path=volgorde_path,
        telpunten_path=telpunten_path,
        graph_path=graph_path,
        gpkg_path=gpkg_path,
        trips_parquet_path=trips_parquet_path,
        obs_parquet_path=obs_parquet_path,
    )
    md_path, html_path = render_validation_report(summary, output_dir)
    summary["report_md"] = str(md_path)
    summary["report_html"] = str(html_path)
    summary["gpkg_path"] = str(gpkg_path)
    summary["trips_geoparquet"] = str(trips_parquet_path)
    summary["observed_routes_geoparquet"] = str(obs_parquet_path)

    logger.info(
        "Validation complete: route match rate = %.2f%% (%d / %d evaluated trips).",
        summary["match_rate_pct"],
        summary["n_match"],
        summary["n_evaluated"],
    )
    return summary


def _build_report_summary(
    trips_gdf: pd.DataFrame,
    tp_layer: gpd.GeoDataFrame,
    volgorde_stats: dict[str, int],
    reizen_path: pathlib.Path,
    volgorde_path: pathlib.Path,
    telpunten_path: pathlib.Path,
    graph_path: pathlib.Path,
    gpkg_path: pathlib.Path,
    trips_parquet_path: pathlib.Path,
    obs_parquet_path: pathlib.Path,
) -> dict:
    """Compute aggregate metrics and tables for the validation report."""
    status_counts = trips_gdf["status"].value_counts().to_dict()
    n_total = len(trips_gdf)
    n_match = int(status_counts.get("match", 0))
    n_mismatch = int(status_counts.get("mismatch", 0))
    n_evaluated = n_match + n_mismatch
    match_rate_pct = (100.0 * n_match / n_evaluated) if n_evaluated > 0 else 0.0

    evaluated = trips_gdf[trips_gdf["status"].isin(["match", "mismatch"])]
    mean_hit_rate_pct = (
        float(evaluated["waypoint_hit_rate"].mean() * 100.0)
        if not evaluated.empty
        else 0.0
    )
    mean_km_overlap_pct = (
        float(evaluated["km_overlap_ratio"].dropna().mean() * 100.0)
        if not evaluated.empty and evaluated["km_overlap_ratio"].notna().any()
        else 0.0
    )
    obs_km_eval = evaluated["observed_distance_m"].fillna(0.0)
    total_obs_km = float(obs_km_eval.sum())
    matched_obs_km = float(obs_km_eval[evaluated["status"] == "match"].sum())
    km_match_rate_pct = (
        100.0 * matched_obs_km / total_obs_km if total_obs_km > 0.0 else 0.0
    )

    # Breakdown by segment
    segment_rows = []
    if "segment" in evaluated.columns and not evaluated.empty:
        for seg, grp in evaluated.groupby(evaluated["segment"].fillna("(leeg)")):
            seg_m = int((grp["status"] == "match").sum())
            seg_tot = len(grp)
            seg_km_ov = (
                float(grp["km_overlap_ratio"].dropna().mean() * 100.0)
                if grp["km_overlap_ratio"].notna().any()
                else 0.0
            )
            segment_rows.append(
                {
                    "segment": seg,
                    "evaluated": seg_tot,
                    "match": seg_m,
                    "mismatch": seg_tot - seg_m,
                    "match_rate_pct": 100.0 * seg_m / seg_tot,
                    "mean_km_overlap_pct": seg_km_ov,
                }
            )
        segment_rows.sort(key=lambda r: r["evaluated"], reverse=True)

    # Breakdown by sk_code (top N)
    sk_rows = []
    if "sk_code" in evaluated.columns and not evaluated.empty:
        for sk, grp in evaluated.groupby(evaluated["sk_code"].fillna("(leeg)")):
            sk_m = int((grp["status"] == "match").sum())
            sk_tot = len(grp)
            sk_rows.append(
                {
                    "sk_code": sk,
                    "evaluated": sk_tot,
                    "match": sk_m,
                    "mismatch": sk_tot - sk_m,
                    "match_rate_pct": 100.0 * sk_m / sk_tot,
                }
            )
        sk_rows.sort(key=lambda r: r["evaluated"], reverse=True)
        sk_rows = sk_rows[:TOP_N_REPORT]

    # Distance and penalty summary on evaluated trips
    dist_valid = evaluated.dropna(subset=["observed_distance_m", "modelled_distance_m"])
    distance_summary = {
        "n_with_both": len(dist_valid),
        "median_obs_km": float(dist_valid["observed_distance_m"].median() / 1000.0)
        if not dist_valid.empty
        else 0.0,
        "median_mod_km": float(dist_valid["modelled_distance_m"].median() / 1000.0)
        if not dist_valid.empty
        else 0.0,
        "median_diff_km": float(dist_valid["distance_diff_m"].median() / 1000.0)
        if not dist_valid.empty
        else 0.0,
        "mean_abs_diff_km": float(dist_valid["distance_diff_m"].abs().mean() / 1000.0)
        if not dist_valid.empty
        else 0.0,
    }

    penalty_summary = {
        "n_penalized_trips": int((evaluated["penalty_total"] > 0).sum())
        if not evaluated.empty
        else 0,
        "n_penalized_match": int(
            ((evaluated["status"] == "match") & (evaluated["penalty_total"] > 0)).sum()
        )
        if not evaluated.empty
        else 0,
        "n_penalized_mismatch": int(
            (
                (evaluated["status"] == "mismatch") & (evaluated["penalty_total"] > 0)
            ).sum()
        )
        if not evaluated.empty
        else 0,
        "by_source": {
            src: int((evaluated[f"penalty_{src}"] > 0).sum())
            if not evaluated.empty
            else 0
            for src in ["lock", "bridge", "fairway", "sea", "cemt", "weir"]
        },
    }

    # Top missed telpunten
    missed_tp = tp_layer[tp_layer["missed_count"] > 0].sort_values(
        "missed_count", ascending=False
    )
    top_missed_telpunten = [
        {
            "telpunt": r["telpunt"],
            "naam": r["naam"] or "",
            "type": r["type"] or "",
            "observed_trips": int(r["observed_trips"]),
            "missed_count": int(r["missed_count"]),
            "first_missed_count": int(r["first_missed_count"]),
            "miss_rate_pct": float(r["miss_rate"] * 100.0)
            if pd.notna(r["miss_rate"])
            else 0.0,
        }
        for _, r in missed_tp.head(TOP_N_REPORT).iterrows()
    ]

    # Top mismatch clusters
    mismatches = evaluated[evaluated["status"] == "mismatch"]
    top_mismatch_clusters = []
    if not mismatches.empty:
        grouped_mm = (
            mismatches.groupby(
                ["first_waypoint", "last_waypoint", "first_missed_waypoint"],
                dropna=False,
            )
            .agg(
                trips=("pseudo_reisid", "size"),
                top_sk=(
                    "sk_code",
                    lambda s: s.mode().iat[0] if s.notna().any() else "",
                ),
                median_diff_km=(
                    "distance_diff_m",
                    lambda s: float(s.median() / 1000.0) if s.notna().any() else 0.0,
                ),
            )
            .reset_index()
            .sort_values("trips", ascending=False)
            .head(TOP_N_REPORT)
        )
        top_mismatch_clusters = grouped_mm.to_dict("records")

    summary = {
        "reizen_file": reizen_path.name,
        "volgorde_file": volgorde_path.name,
        "telpunten_file": telpunten_path.name,
        "graph_file": str(graph_path),
        "gpkg_file": gpkg_path.name,
        "trips_geoparquet_file": trips_parquet_path.name,
        "obs_geoparquet_file": obs_parquet_path.name,
        "target_pct": MATCH_RATE_TARGET_PCT,
        "n_total": n_total,
        "n_evaluated": n_evaluated,
        "n_match": n_match,
        "n_mismatch": n_mismatch,
        "match_rate_pct": match_rate_pct,
        "km_match_rate_pct": km_match_rate_pct,
        "mean_km_overlap_pct": mean_km_overlap_pct,
        "mean_hit_rate_pct": mean_hit_rate_pct,
        "status_counts": status_counts,
        "volgorde_stats": volgorde_stats,
        "n_telpunten_total": len(tp_layer),
        "n_telpunten_snapped": int(tp_layer["snapped"].sum()),
        "segment_rows": segment_rows,
        "sk_rows": sk_rows,
        "distance_summary": distance_summary,
        "penalty_summary": penalty_summary,
        "top_missed_telpunten": top_missed_telpunten,
        "top_mismatch_clusters": top_mismatch_clusters,
    }
    return summary
