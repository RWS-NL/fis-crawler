"""Graph-aware lock complex domain boundary discovery (Epic #164, Phase 2 / #166)."""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import lru_cache
import logging
import pathlib
import tomllib
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import networkx as nx
import numpy as np
import pyproj
import shapely
from shapely import STRtree, wkt
from shapely.geometry import LineString, Point

from fis import settings, utils

logger = logging.getLogger(__name__)


@dataclass
class LockComplexDomain:
    """Bounded subgraph of a base graph enclosing a lock complex."""

    lock_complex_id: str
    entry_node: Any
    exit_node: Any
    internal_nodes: Set[Any]
    internal_edges: Set[Tuple[Any, Any]]
    seed_edges: Set[Tuple[Any, Any]]
    source: str  # "override" | "single_edge" | "traversal"
    split_nodes: Set[Any] = field(default_factory=set)
    merge_nodes: Set[Any] = field(default_factory=set)
    boundary_nodes: Set[Any] = field(default_factory=set)


@lru_cache(maxsize=4)
def _get_rd_transformer(target_crs: str) -> pyproj.Transformer:
    """Return a cached WGS84 -> target_crs transformer."""
    transformer = pyproj.Transformer.from_crs("EPSG:4326", target_crs, always_xy=True)
    return transformer


def _project_geom_to_rd(geom: Any) -> Any:
    """Project an EPSG:4326 Shapely geometry to ``settings.PROJECTED_CRS``."""
    transformer = _get_rd_transformer(settings.PROJECTED_CRS)

    def _transform_coords(coords: np.ndarray) -> np.ndarray:
        xs, ys = transformer.transform(coords[:, 0], coords[:, 1])
        projected_coords = np.column_stack([xs, ys])
        return projected_coords

    projected = shapely.transform(geom, _transform_coords)
    return projected


def load_lock_complex_overrides(
    mappings_path: Optional[pathlib.Path] = None,
) -> Dict[str, Dict[str, Any]]:
    """Load ``[lock_complex_overrides]`` from ``config/lock_bridge_mappings.toml``.

    Reuses ``fis.utils.load_lock_bridge_mappings`` by default; fails fast with
    ``FileNotFoundError`` when an explicit ``mappings_path`` does not exist.
    """
    if mappings_path is None:
        data = utils.load_lock_bridge_mappings()
    else:
        with open(mappings_path, "rb") as f:
            data = tomllib.load(f)
    raw = data.get("lock_complex_overrides", {})
    overrides = {str(k): dict(v) for k, v in raw.items()}
    return overrides


def _to_point(geom: Any) -> Optional[Point]:
    """Convert a Shapely geometry or WKT string to a Point (centroid if non-Point)."""
    if geom is None:
        return None
    if isinstance(geom, str):
        geom = wkt.loads(geom)
    if geom.is_empty:
        return None
    pt = geom if geom.geom_type == "Point" else geom.centroid
    return pt


def _extract_seed_points(lock_complex: Dict[str, Any]) -> List[Point]:
    """Extract chamber/lock representative points from a lock_complex dict."""
    points: List[Point] = []
    for lock in lock_complex.get("locks", []):
        for chamber in lock.get("chambers", []):
            pt = _to_point(chamber.get("geometry"))
            if pt is not None:
                points.append(pt)
        if not lock.get("chambers"):
            pt = _to_point(lock.get("geometry"))
            if pt is not None:
                points.append(pt)

    if not points:
        for opening in lock_complex.get("openings", []):
            pt = _to_point(opening.get("geometry"))
            if pt is not None:
                points.append(pt)

    if not points:
        for raw in lock_complex.get("seed_points", []):
            pt = _to_point(raw)
            if pt is not None:
                points.append(pt)

    if not points:
        pt = _to_point(lock_complex.get("geometry"))
        if pt is not None:
            points.append(pt)

    return points


def _edge_line_rd(graph: nx.Graph, u: Any, v: Any) -> Optional[LineString]:
    """Return the RD New LineString for edge ``(u, v)``, falling back to node coords."""
    data = graph[u][v]
    geom = data.get("geometry") or data.get("geometry_wkt")
    if isinstance(geom, str):
        geom = wkt.loads(geom)
    if geom is not None and geom.geom_type == "LineString" and geom.length > 0:
        line_rd = _project_geom_to_rd(geom)
        return line_rd

    pu = _to_point(graph.nodes[u].get("geometry") or graph.nodes[u].get("geometry_wkt"))
    pv = _to_point(graph.nodes[v].get("geometry") or graph.nodes[v].get("geometry_wkt"))
    if pu is None or pv is None:
        return None
    line_rd = _project_geom_to_rd(LineString([pu, pv]))
    return line_rd


def _edge_length_m(graph: nx.Graph, u: Any, v: Any) -> float:
    """Return length in meters for edge ``(u, v)``."""
    val = graph[u][v].get("length_m")
    if val is not None:
        return float(val)
    line_rd = _edge_line_rd(graph, u, v)
    length = float(line_rd.length) if line_rd is not None else 0.0
    return length


_EDGE_INDEX_CACHE: Dict[
    Tuple[int, int, int], Tuple[List[Tuple[Any, Any]], List[LineString], STRtree]
] = {}


def _get_edge_spatial_index(
    graph: nx.Graph,
) -> Tuple[List[Tuple[Any, Any]], List[LineString], STRtree]:
    """Build or return a cached RD New STRtree index for ``graph`` edges."""
    root = getattr(graph, "_graph", graph)
    cache_key = (id(root), root.number_of_nodes(), root.number_of_edges())
    cached = _EDGE_INDEX_CACHE.get(cache_key)
    if cached is not None:
        return cached

    edge_keys: List[Tuple[Any, Any]] = []
    edge_geoms: List[LineString] = []
    for u, v in graph.edges():
        line_rd = _edge_line_rd(graph, u, v)
        if line_rd is not None:
            edge_keys.append(tuple(sorted((u, v), key=str)))
            edge_geoms.append(line_rd)

    tree = STRtree(edge_geoms)
    entry = (edge_keys, edge_geoms, tree)
    if len(_EDGE_INDEX_CACHE) > 8:
        _EDGE_INDEX_CACHE.clear()
    _EDGE_INDEX_CACHE[cache_key] = entry
    return entry


def _snap_points_to_seed_edges(
    graph: nx.Graph,
    points: Iterable[Point],
    max_snap_dist_m: float = 500.0,
) -> List[Tuple[Any, Any]]:
    """Snap EPSG:4326 chamber/lock points to their nearest edge in ``graph``."""
    edge_keys, edge_geoms, tree = _get_edge_spatial_index(graph)
    if not edge_keys:
        return []

    seeds: List[Tuple[Any, Any]] = []
    seen: Set[Tuple[Any, Any]] = set()
    for pt in points:
        pt_rd = _project_geom_to_rd(pt)
        candidate_idxs = tree.query(pt_rd.buffer(max_snap_dist_m))
        best_edge: Optional[Tuple[Any, Any]] = None
        best_dist = float("inf")
        for idx in candidate_idxs:
            dist = float(pt_rd.distance(edge_geoms[idx]))
            if dist < best_dist:
                best_dist = dist
                best_edge = edge_keys[idx]
        if (
            best_edge is not None
            and best_dist <= max_snap_dist_m
            and best_edge not in seen
        ):
            seen.add(best_edge)
            seeds.append(best_edge)
    return seeds


def _max_lock_half_span_m(lock_complex: Dict[str, Any]) -> float:
    """Return half the longest chamber length plus the detailed splicing buffer (m)."""
    max_len = 0.0
    for lock in lock_complex.get("locks", []):
        for ch in lock.get("chambers", []):
            val = ch.get("dim_usable_length") or ch.get("length")
            if val is not None:
                max_len = max(max_len, float(val))
    if max_len <= 0.0:
        if not lock_complex.get("locks") and lock_complex.get("openings") is not None:
            return float(settings.BRIDGE_SPLICING_BUFFER_M)
        return 0.0
    span = (max_len / 2.0) + settings.DETAILED_LOCK_SPLICING_BUFFER_M
    return span


def _advance_beyond_footprint(
    graph: nx.Graph,
    start_node: Any,
    opposite_node: Any,
    min_dist_m: float,
    max_steps: int = 4,
    blocked_nodes: Optional[Set[Any]] = None,
) -> Tuple[Any, Set[Tuple[Any, Any]]]:
    """Walk outward from ``start_node`` past degree-2 nodes and lock footprint."""
    curr = start_node
    prev = opposite_node
    blocked = set(blocked_nodes) if blocked_nodes else set()
    traversed_edges: Set[Tuple[Any, Any]] = set()
    dist_m = 0.0

    for _ in range(max_steps):
        if graph.degree(curr) != 2 or dist_m >= min_dist_m:
            break
        candidates = [
            nb for nb in graph.neighbors(curr) if nb != prev and nb not in blocked
        ]
        if not candidates:
            break
        nxt = min(candidates, key=lambda nb: _edge_length_m(graph, curr, nb))
        edge_len = _edge_length_m(graph, curr, nxt)
        traversed_edges.add(tuple(sorted((curr, nxt), key=str)))
        dist_m += edge_len
        prev, curr = curr, nxt

    result = (curr, traversed_edges)
    return result


def _node_xy_rd(graph: nx.Graph, node: Any) -> Optional[Tuple[float, float]]:
    """Return ``(x, y)`` in RD New for a graph node."""
    pt = _to_point(
        graph.nodes[node].get("geometry") or graph.nodes[node].get("geometry_wkt")
    )
    if pt is None:
        return None
    pt_rd = _project_geom_to_rd(pt)
    coords = (float(pt_rd.x), float(pt_rd.y))
    return coords


def _orient_seed_edges(
    graph: nx.Graph,
    seed_edges: List[Tuple[Any, Any]],
) -> Tuple[List[Any], List[Any]]:
    """Split each seed edge's endpoints into ``(entry_ends, exit_ends)`` along the primary axis."""
    u0, v0 = seed_edges[0]
    p0 = _node_xy_rd(graph, u0)
    p1 = _node_xy_rd(graph, v0)
    if p0 is None or p1 is None:
        entry_ends = [u for u, _ in seed_edges]
        exit_ends = [v for _, v in seed_edges]
        result = (entry_ends, exit_ends)
        return result

    ax, ay = p1[0] - p0[0], p1[1] - p0[1]
    entry_ends = []
    exit_ends = []
    for u, v in seed_edges:
        pu = _node_xy_rd(graph, u)
        pv = _node_xy_rd(graph, v)
        if pu is None or pv is None:
            entry_ends.append(u)
            exit_ends.append(v)
            continue
        dot = (pv[0] - pu[0]) * ax + (pv[1] - pu[1]) * ay
        if dot >= 0:
            entry_ends.append(u)
            exit_ends.append(v)
        else:
            entry_ends.append(v)
            exit_ends.append(u)

    result = (entry_ends, exit_ends)
    return result


def merge_complexes_by_disk_id(
    complexes: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Group per-lock dicts from ``group_complexes()`` by ``disk_complex_id``.

    Parallel locks that belong to the same physical complex (e.g. the 4 locks
    at IJmuiden with ``disk_complex_id=1210``, or commercial + yacht locks at
    Volkerak/Krammer) are combined into a single complex dict while preserving
    each member's ``start_junction_id``, ``end_junction_id``, and ``locks``.
    """
    grouped: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for comp in complexes:
        disk_id = comp.get("disk_complex_id")
        if disk_id is not None and str(disk_id).strip() not in ("", "None", "nan"):
            key = ("disk", utils.stringify_id(disk_id))
        else:
            key = ("lock", utils.stringify_id(comp.get("id", comp.get("Id"))))
        grouped.setdefault(key, []).append(comp)

    merged: List[Dict[str, Any]] = []
    for members in grouped.values():
        if len(members) == 1:
            merged.append(members[0])
            continue
        base = dict(members[0])
        base["locks"] = [lk for m in members for lk in m.get("locks", [])]
        base["member_complexes"] = members
        merged.append(base)
    return merged


def _junction_node_id(raw_id: Any) -> Optional[str]:
    """Normalize a FIS junction ID to the ``FIS_<id>`` graph node key."""
    if raw_id is None:
        return None
    s = utils.stringify_id(raw_id)
    if not s or s in ("None", "nan"):
        return None
    node_id = s if s.startswith("FIS_") else f"FIS_{s}"
    return node_id


def _index_edges_by_fis_id(graph: nx.Graph) -> Dict[str, List[Tuple[Any, Any]]]:
    """Build a lookup mapping section ``fis_id`` string -> graph edge tuples."""
    edges_by_fis_id: Dict[str, List[Tuple[Any, Any]]] = {}
    for a, b, edata in graph.edges(data=True):
        fid = edata.get("fis_id")
        if fid is not None:
            edge = tuple(sorted((a, b), key=str))
            edges_by_fis_id.setdefault(utils.stringify_id(fid), []).append(edge)
    return edges_by_fis_id


def _arm_from_member_sections(
    graph: nx.Graph,
    item: Dict[str, Any],
    edges_by_fis_id: Dict[str, List[Tuple[Any, Any]]],
) -> Optional[Tuple[Tuple[Any, Any], List[Tuple[Any, Any]]]]:
    """Resolve ``(arm_endpoints, matched_edges)`` from ``item['sections']``."""
    matched_edges: List[Tuple[Any, Any]] = []
    for sec in item.get("sections", []):
        sid = sec.get("id")
        if sid is not None:
            matched_edges.extend(edges_by_fis_id.get(utils.stringify_id(sid), []))
    if not matched_edges:
        return None
    sec_sub = graph.edge_subgraph(matched_edges)
    end_nodes = [n for n in sec_sub.nodes() if sec_sub.degree(n) == 1]
    if len(end_nodes) != 2:
        return None
    found = ((end_nodes[0], end_nodes[1]), matched_edges)
    return found


def _seed_arms_from_existing_junctions(
    graph: nx.Graph,
    lock_complex: Dict[str, Any],
) -> Tuple[List[Tuple[Any, Any]], Set[Tuple[Any, Any]]]:
    """Extract ``(start_junction, end_junction)`` arms and internal edges from ``group_complexes()``."""
    sources = lock_complex.get("member_complexes") or [lock_complex]
    arms: List[Tuple[Any, Any]] = []
    arm_edges: Set[Tuple[Any, Any]] = set()
    seen_arms: Set[Tuple[Any, Any]] = set()
    edges_by_fis_id = _index_edges_by_fis_id(graph)

    for item in sources:
        sec_match = _arm_from_member_sections(graph, item, edges_by_fis_id)
        if sec_match is not None:
            pair, matched_edges = sec_match
            if pair not in seen_arms and (pair[1], pair[0]) not in seen_arms:
                seen_arms.add(pair)
                arms.append(pair)
            arm_edges.update(matched_edges)
            continue

        u = _junction_node_id(item.get("start_junction_id"))
        v = _junction_node_id(item.get("end_junction_id"))
        if not u or not v or u == v or u not in graph or v not in graph:
            continue
        pair = (u, v)
        if pair not in seen_arms and (v, u) not in seen_arms:
            seen_arms.add(pair)
            arms.append(pair)
        if graph.has_edge(u, v):
            arm_edges.add(tuple(sorted((u, v), key=str)))
            continue
        if not nx.has_path(graph, u, v):
            continue
        path = nx.shortest_path(graph, u, v)
        for a, b in zip(path[:-1], path[1:]):
            arm_edges.add(tuple(sorted((a, b), key=str)))

    result = (arms, arm_edges)
    return result


def _filter_pareto_and_outer_candidates(
    graph: nx.Graph,
    pool: List[Any],
    dist_maps: List[Dict[Any, int]],
    seed_side_nodes: Set[Any],
    max_hops: int,
) -> List[Any]:
    """Keep Pareto-minimal junction candidates that are not trapped behind another candidate."""
    pareto_pool = [
        c
        for c in pool
        if not any(
            other != c
            and all(m[other] <= m[c] for m in dist_maps)
            and any(m[other] < m[c] for m in dist_maps)
            for other in pool
        )
    ]
    if pareto_pool:
        pool = pareto_pool

    if len(pool) <= 1:
        return pool

    pool_set = set(pool)
    reach_counts: Dict[Any, int] = {}
    for cand in pool:
        blocked_for_cand = ((pool_set - {cand}) | seed_side_nodes) - {cand}
        sub_outer = graph.subgraph(
            [n for n in graph.nodes() if n not in blocked_for_cand]
        )
        reach_counts[cand] = len(
            nx.single_source_shortest_path_length(sub_outer, cand, cutoff=max_hops + 2)
        )
    max_reach = max(reach_counts.values())
    if max_reach > 1:
        outer_pool = [c for c in pool if reach_counts[c] == max_reach]
        if outer_pool:
            pool = outer_pool
    return pool


def _find_common_boundary_node(
    graph: nx.Graph,
    side_ends: List[Any],
    opposite_ends: Set[Any],
    max_hops: int,
    forbidden: Optional[Set[Any]] = None,
) -> Optional[Any]:
    """Find the nearest enclosing junction reachable from all ``side_ends``."""
    unique_ends = set(side_ends)
    if len(unique_ends) == 1:
        only_node = next(iter(unique_ends))
        if not forbidden or only_node not in forbidden:
            return only_node

    dist_maps: List[Dict[Any, int]] = []
    for start in unique_ends:
        blocked = opposite_ends - {start}
        sub = graph.subgraph([n for n in graph.nodes() if n not in blocked])
        lengths = nx.single_source_shortest_path_length(sub, start, cutoff=max_hops)
        dist_maps.append(lengths)

    common = set.intersection(*(set(m.keys()) for m in dist_maps))
    if forbidden:
        common -= forbidden
    if not common:
        return None

    junctions = [n for n in common if graph.degree(n) >= 3]
    pool = junctions if junctions else list(common)
    pool = _filter_pareto_and_outer_candidates(
        graph, pool, dist_maps, unique_ends | opposite_ends, max_hops
    )

    best_node = min(
        pool,
        key=lambda n: (
            sum(m[n] for m in dist_maps),
            max(m[n] for m in dist_maps),
            str(n),
        ),
    )
    return best_node


def _expand_side_boundary_nodes(
    graph: nx.Graph,
    primary: Any,
    side_ends: List[Any],
    opposite_ends: Set[Any],
    max_hops: int,
) -> Set[Any]:
    """Find additional boundary junctions on the same side (e.g. Volkeraksluizen)."""
    side_nodes: Set[Any] = {primary}
    unique_ends = set(side_ends)
    if len(unique_ends) <= 1:
        return side_nodes

    seed_side_nodes = unique_ends | opposite_ends
    primary_blocked = seed_side_nodes - {primary}
    primary_reach = len(
        nx.single_source_shortest_path_length(
            graph.subgraph([n for n in graph.nodes() if n not in primary_blocked]),
            primary,
            cutoff=max_hops + 2,
        )
    )

    for start in unique_ends:
        blocked = opposite_ends - {start}
        sub = graph.subgraph([n for n in graph.nodes() if n not in blocked])
        if not nx.has_path(sub, start, primary):
            continue
        path = nx.shortest_path(sub, start, primary)
        for node in path[1:-1]:
            if graph.degree(node) < 3 or node in seed_side_nodes:
                continue
            blocked_cand = (seed_side_nodes | {primary}) - {node}
            sub_cand = graph.subgraph(
                [n for n in graph.nodes() if n not in blocked_cand]
            )
            cand_reach = len(
                nx.single_source_shortest_path_length(
                    sub_cand, node, cutoff=max_hops + 2
                )
            )
            if cand_reach >= max(4, primary_reach // 2):
                side_nodes.add(node)

    return side_nodes


def _path_cutoff_for_seeds(
    graph: nx.Graph,
    entry_node: Any,
    exit_node: Any,
    seed_edges: Set[Tuple[Any, Any]],
) -> int:
    """Compute a tight simple-path cutoff bounded by the longest seed-arm path."""
    d_entry = nx.single_source_shortest_path_length(graph, entry_node)
    d_exit = nx.single_source_shortest_path_length(graph, exit_node)
    sp_len = d_entry.get(exit_node, 0)
    max_seed_len = sp_len
    for u, v in seed_edges:
        if u in d_entry and v in d_exit and v in d_entry and u in d_exit:
            via_uv = min(d_entry[u] + 1 + d_exit[v], d_entry[v] + 1 + d_exit[u])
            max_seed_len = max(max_seed_len, via_uv)
    cutoff = max(sp_len + 1, max_seed_len + 1)
    return cutoff


def _collect_domain_subgraph(
    graph: nx.Graph,
    entry_node: Any,
    exit_node: Any,
    seed_edges: Set[Tuple[Any, Any]],
) -> Tuple[Set[Any], Set[Tuple[Any, Any]]]:
    """Collect nodes and edges forming the bounded domain between entry and exit."""
    internal_nodes: Set[Any] = {entry_node, exit_node}
    internal_edges: Set[Tuple[Any, Any]] = set(seed_edges)
    for u, v in seed_edges:
        internal_nodes.add(u)
        internal_nodes.add(v)

    if entry_node in graph and exit_node in graph and entry_node != exit_node:
        if nx.has_path(graph, entry_node, exit_node):
            cutoff = _path_cutoff_for_seeds(graph, entry_node, exit_node, seed_edges)
            for path in nx.all_simple_paths(
                graph, entry_node, exit_node, cutoff=cutoff
            ):
                internal_nodes.update(path)
                for a, b in zip(path[:-1], path[1:]):
                    internal_edges.add(tuple(sorted((a, b), key=str)))

    result = (internal_nodes, internal_edges)
    return result


def _find_complex_override(
    lock_complex: Dict[str, Any],
    overrides: Dict[str, Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    """Look up an override by complex ID, ``disk_complex_id``, or member lock ID."""
    candidate_ids: List[str] = []
    for raw in (
        lock_complex.get("id", lock_complex.get("Id")),
        lock_complex.get("disk_complex_id"),
    ):
        if raw is not None:
            candidate_ids.append(utils.stringify_id(raw))
    for member in lock_complex.get("member_complexes", []):
        mid = member.get("id", member.get("Id"))
        if mid is not None:
            candidate_ids.append(utils.stringify_id(mid))
    for lk in lock_complex.get("locks", []):
        lid = lk.get("id", lk.get("Id"))
        if lid is not None:
            candidate_ids.append(utils.stringify_id(lid))

    for cid in candidate_ids:
        if cid in overrides:
            found = overrides[cid]
            return found
    return None


def _build_override_domain(
    graph: nx.Graph,
    complex_id: str,
    override: Dict[str, Any],
    seed_set: Set[Tuple[Any, Any]],
) -> Optional[LockComplexDomain]:
    """Construct a ``LockComplexDomain`` from a manual override entry if valid in ``graph``."""
    entry = override.get("entry_node")
    exit_n = override.get("exit_node")
    if entry not in graph or exit_n not in graph:
        return None

    raw_splits = override.get("split_nodes") or [entry]
    raw_merges = override.get("merge_nodes") or [exit_n]
    split_nodes = {n for n in raw_splits if n in graph} or {entry}
    merge_nodes = {n for n in raw_merges if n in graph} or {exit_n}

    nodes: Set[Any] = set()
    edges: Set[Tuple[Any, Any]] = set()
    for sn in split_nodes:
        for mn in merge_nodes:
            sub_n, sub_e = _collect_domain_subgraph(graph, sn, mn, seed_set)
            nodes |= sub_n
            edges |= sub_e

    domain = LockComplexDomain(
        lock_complex_id=complex_id,
        entry_node=entry,
        exit_node=exit_n,
        internal_nodes=nodes,
        internal_edges=edges,
        seed_edges=seed_set,
        source="override",
        split_nodes=split_nodes,
        merge_nodes=merge_nodes,
        boundary_nodes=split_nodes | merge_nodes,
    )
    return domain


def _build_single_arm_domain(
    graph: nx.Graph,
    complex_id: str,
    lock_complex: Dict[str, Any],
    u: Any,
    v: Any,
    seed_set: Set[Tuple[Any, Any]],
) -> LockComplexDomain:
    """Build domain for a single-branch lock, advancing past degree-2 nodes and lock footprint."""
    half_span = _max_lock_half_span_m(lock_complex)
    if graph.has_edge(u, v):
        arm_len = _edge_length_m(graph, u, v)
    else:
        arm_len = sum(_edge_length_m(graph, a, b) for a, b in seed_set)
    remaining_m = max(0.0, half_span - (arm_len / 2.0))
    seed_nodes = {n for e in seed_set for n in e}
    entry_node, extra_u = _advance_beyond_footprint(
        graph, u, v, remaining_m, blocked_nodes=seed_nodes - {u}
    )
    exit_node, extra_v = _advance_beyond_footprint(
        graph, v, u, remaining_m, blocked_nodes=seed_nodes - {v}
    )
    all_edges = set(seed_set) | extra_u | extra_v
    all_nodes = {n for e in all_edges for n in e}
    domain = LockComplexDomain(
        lock_complex_id=complex_id,
        entry_node=entry_node,
        exit_node=exit_node,
        internal_nodes=all_nodes,
        internal_edges=all_edges,
        seed_edges=seed_set,
        source="single_edge",
        split_nodes={entry_node},
        merge_nodes={exit_node},
        boundary_nodes={entry_node, exit_node},
    )
    return domain


def extract_lock_complex_domain(
    graph: nx.Graph,
    lock_complex: Dict[str, Any],
    overrides: Optional[Dict[str, Dict[str, Any]]] = None,
    max_hops: int = 6,
    max_snap_dist_m: float = 500.0,
) -> LockComplexDomain:
    """Discover the boundary nodes and enclosed subgraph for a lock complex.

    Accepts both undirected ``nx.Graph`` and directed ``nx.DiGraph`` inputs.
    Checks ``[lock_complex_overrides]`` first when ``overrides`` is not empty;
    otherwise reuses ``sections`` / ``start_junction_id`` / ``end_junction_id``
    from ``group_complexes()`` (falling back to RD New geometry snapping) and
    traverses outward to the enclosing boundary junctions.
    """
    ugraph = graph.to_undirected(as_view=True) if graph.is_directed() else graph
    complex_id = utils.stringify_id(lock_complex.get("id", lock_complex.get("Id")))
    if overrides is None:
        overrides = load_lock_complex_overrides()

    arm_list, arm_edge_set = _seed_arms_from_existing_junctions(ugraph, lock_complex)
    if not arm_list:
        seed_points = _extract_seed_points(lock_complex)
        arm_list = _snap_points_to_seed_edges(
            ugraph, seed_points, max_snap_dist_m=max_snap_dist_m
        )
        arm_edge_set = set(arm_list)
    seed_set = arm_edge_set

    override = _find_complex_override(lock_complex, overrides)
    if override is not None:
        override_domain = _build_override_domain(ugraph, complex_id, override, seed_set)
        if override_domain is not None:
            return override_domain

    if not arm_list:
        raise ValueError(
            f"Lock complex {complex_id} could not snap any chamber/lock geometry to graph."
        )

    if len(arm_list) == 1:
        u, v = arm_list[0]
        single_domain = _build_single_arm_domain(
            ugraph, complex_id, lock_complex, u, v, seed_set
        )
        return single_domain

    entry_ends, exit_ends = _orient_seed_edges(ugraph, arm_list)
    entry_node = _find_common_boundary_node(
        ugraph, entry_ends, set(exit_ends), max_hops=max_hops
    )
    exit_node = _find_common_boundary_node(
        ugraph,
        exit_ends,
        set(entry_ends),
        max_hops=max_hops,
        forbidden={entry_node} if entry_node is not None else None,
    )
    if entry_node is None or exit_node is None:
        raise ValueError(
            f"Lock complex {complex_id}: failed to find enclosing entry/exit nodes "
            f"within {max_hops} hops (entry={entry_node}, exit={exit_node})."
        )

    split_nodes = _expand_side_boundary_nodes(
        ugraph, entry_node, entry_ends, set(exit_ends), max_hops=max_hops
    )
    merge_nodes = _expand_side_boundary_nodes(
        ugraph, exit_node, exit_ends, set(entry_ends), max_hops=max_hops
    )
    nodes: Set[Any] = set()
    edges: Set[Tuple[Any, Any]] = set()
    for sn in split_nodes:
        for mn in merge_nodes:
            extra_n, extra_e = _collect_domain_subgraph(ugraph, sn, mn, seed_set)
            nodes |= extra_n
            edges |= extra_e

    domain = LockComplexDomain(
        lock_complex_id=complex_id,
        entry_node=entry_node,
        exit_node=exit_node,
        internal_nodes=nodes,
        internal_edges=edges,
        seed_edges=seed_set,
        source="traversal",
        split_nodes=split_nodes,
        merge_nodes=merge_nodes,
        boundary_nodes=split_nodes | merge_nodes,
    )
    return domain


def extract_bridge_complex_domain(
    graph: nx.Graph,
    bridge_complex: Dict[str, Any],
    overrides: Optional[Dict[str, Dict[str, Any]]] = None,
    max_hops: int = 6,
    max_snap_dist_m: float = 500.0,
) -> LockComplexDomain:
    """Discover the boundary nodes and enclosed subgraph for a standalone bridge complex."""
    domain = extract_lock_complex_domain(
        graph,
        bridge_complex,
        overrides=overrides,
        max_hops=max_hops,
        max_snap_dist_m=max_snap_dist_m,
    )
    return domain
