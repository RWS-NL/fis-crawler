"""Graph-aware lock complex domain boundary discovery (Epic #164, Phase 2 / #166)."""

from __future__ import annotations

import logging
import pathlib
import tomllib
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import networkx as nx
import pyproj
from shapely import wkt
from shapely.geometry import LineString, Point
from shapely.ops import transform

from fis import settings, utils

logger = logging.getLogger(__name__)

_DEFAULT_MAPPINGS_PATH = pathlib.Path("config/lock_bridge_mappings.toml")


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


def load_lock_complex_overrides(
    mappings_path: Optional[pathlib.Path] = None,
) -> Dict[str, Dict[str, str]]:
    """Load ``[lock_complex_overrides]`` from ``config/lock_bridge_mappings.toml``."""
    path = mappings_path or _DEFAULT_MAPPINGS_PATH
    if not path.exists():
        return {}
    with open(path, "rb") as f:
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
        for key in ("seed_points",):
            for raw in lock_complex.get(key, []):
                pt = _to_point(raw)
                if pt is not None:
                    points.append(pt)

    if not points:
        pt = _to_point(lock_complex.get("geometry"))
        if pt is not None:
            points.append(pt)

    return points


def _edge_line_rd(
    graph: nx.Graph, u: Any, v: Any, project_to_rd
) -> Optional[LineString]:
    """Return the RD New LineString for edge ``(u, v)``, falling back to node coords."""
    data = graph[u][v]
    geom = data.get("geometry")
    if geom is None and data.get("geometry_wkt"):
        geom = wkt.loads(data["geometry_wkt"])
    if isinstance(geom, str):
        geom = wkt.loads(geom)
    if geom is not None and geom.geom_type == "LineString" and geom.length > 0:
        line_rd = transform(project_to_rd, geom)
        return line_rd

    pu = _to_point(graph.nodes[u].get("geometry") or graph.nodes[u].get("geometry_wkt"))
    pv = _to_point(graph.nodes[v].get("geometry") or graph.nodes[v].get("geometry_wkt"))
    if pu is None or pv is None:
        return None
    line_rd = transform(project_to_rd, LineString([pu, pv]))
    return line_rd


def _snap_points_to_seed_edges(
    graph: nx.Graph,
    points: Iterable[Point],
    project_to_rd,
    max_snap_dist_m: float = 500.0,
) -> List[Tuple[Any, Any]]:
    """Snap EPSG:4326 chamber/lock points to their nearest edge in ``graph``."""
    edge_lines: List[Tuple[Tuple[Any, Any], LineString]] = []
    for u, v in graph.edges():
        line_rd = _edge_line_rd(graph, u, v, project_to_rd)
        if line_rd is not None:
            edge_lines.append((tuple(sorted((u, v), key=str)), line_rd))

    seeds: List[Tuple[Any, Any]] = []
    seen: Set[Tuple[Any, Any]] = set()
    for pt in points:
        pt_rd = transform(project_to_rd, pt)
        best_edge: Optional[Tuple[Any, Any]] = None
        best_dist = float("inf")
        for edge_key, line_rd in edge_lines:
            dist = float(pt_rd.distance(line_rd))
            if dist < best_dist:
                best_dist = dist
                best_edge = edge_key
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
        return 0.0
    span = (max_len / 2.0) + settings.DETAILED_LOCK_SPLICING_BUFFER_M
    return span


def _advance_beyond_footprint(
    graph: nx.Graph,
    start_node: Any,
    opposite_node: Any,
    min_dist_m: float,
    project_to_rd,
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
        # Stop as soon as we reach a true junction/dead-end OR are already beyond min_dist_m.
        if graph.degree(curr) != 2 or dist_m >= min_dist_m:
            break
        candidates = [
            nb for nb in graph.neighbors(curr) if nb != prev and nb not in blocked
        ]
        if not candidates:
            break
        if len(candidates) == 1:
            nxt = candidates[0]
        else:
            nxt = min(
                candidates,
                key=lambda nb: (
                    graph[curr][nb].get("length_m")
                    or (
                        _edge_line_rd(graph, curr, nb, project_to_rd).length
                        if _edge_line_rd(graph, curr, nb, project_to_rd) is not None
                        else float("inf")
                    )
                ),
            )
        edge_len = graph[curr][nxt].get("length_m")
        if edge_len is None:
            line_rd = _edge_line_rd(graph, curr, nxt, project_to_rd)
            edge_len = float(line_rd.length) if line_rd is not None else 0.0
        traversed_edges.add(tuple(sorted((curr, nxt), key=str)))
        dist_m += float(edge_len)
        prev, curr = curr, nxt

    result = (curr, traversed_edges)
    return result


def _node_xy_rd(
    graph: nx.Graph, node: Any, project_to_rd
) -> Optional[Tuple[float, float]]:
    """Return ``(x, y)`` in RD New for a graph node."""
    pt = _to_point(
        graph.nodes[node].get("geometry") or graph.nodes[node].get("geometry_wkt")
    )
    if pt is None:
        return None
    pt_rd = transform(project_to_rd, pt)
    coords = (float(pt_rd.x), float(pt_rd.y))
    return coords


def _orient_seed_edges(
    graph: nx.Graph,
    seed_edges: List[Tuple[Any, Any]],
    project_to_rd,
) -> Tuple[List[Any], List[Any]]:
    """Split each seed edge's endpoints into ``(entry_ends, exit_ends)`` along the primary axis."""
    u0, v0 = seed_edges[0]
    p0 = _node_xy_rd(graph, u0, project_to_rd)
    p1 = _node_xy_rd(graph, v0, project_to_rd)
    if p0 is None or p1 is None:
        entry_ends = [u for u, _ in seed_edges]
        exit_ends = [v for _, v in seed_edges]
        result = (entry_ends, exit_ends)
        return result

    ax, ay = p1[0] - p0[0], p1[1] - p0[1]
    entry_ends = []
    exit_ends = []
    for u, v in seed_edges:
        pu = _node_xy_rd(graph, u, project_to_rd)
        pv = _node_xy_rd(graph, v, project_to_rd)
        if pu is None or pv is None:
            entry_ends.append(u)
            exit_ends.append(v)
            continue
        # Align each edge's (u -> v) vector with the primary axis (ax, ay).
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


def _seed_arms_from_existing_junctions(
    graph: nx.Graph,
    lock_complex: Dict[str, Any],
) -> Tuple[List[Tuple[Any, Any]], Set[Tuple[Any, Any]]]:
    """Extract ``(start_junction, end_junction)`` arms and internal edges from ``group_complexes()``."""
    sources = lock_complex.get("member_complexes") or [lock_complex]
    arms: List[Tuple[Any, Any]] = []
    arm_edges: Set[Tuple[Any, Any]] = set()
    seen_arms: Set[Tuple[Any, Any]] = set()

    # Build a lookup from section fis_id -> graph edges once when sections are present.
    edges_by_fis_id: Dict[str, List[Tuple[Any, Any]]] = {}
    for a, b, edata in graph.edges(data=True):
        fid = edata.get("fis_id")
        if fid is not None:
            edges_by_fis_id.setdefault(utils.stringify_id(fid), []).append(
                tuple(sorted((a, b), key=str))
            )

    for item in sources:
        sec_ids = [
            utils.stringify_id(s.get("id"))
            for s in item.get("sections", [])
            if s.get("id") is not None
        ]
        matched_sec_edges: List[Tuple[Any, Any]] = []
        for sid in sec_ids:
            matched_sec_edges.extend(edges_by_fis_id.get(sid, []))

        if matched_sec_edges:
            sec_sub = graph.edge_subgraph(matched_sec_edges)
            end_nodes = [n for n in sec_sub.nodes() if sec_sub.degree(n) == 1]
            if len(end_nodes) == 2:
                pair = (end_nodes[0], end_nodes[1])
                if pair not in seen_arms and (pair[1], pair[0]) not in seen_arms:
                    seen_arms.add(pair)
                    arms.append(pair)
                arm_edges.update(matched_sec_edges)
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
        try:
            path = nx.shortest_path(graph, u, v)
        except nx.NetworkXNoPath:
            continue
        for a, b in zip(path[:-1], path[1:]):
            arm_edges.add(tuple(sorted((a, b), key=str)))

    return arms, arm_edges


def _find_common_boundary_node(
    graph: nx.Graph,
    side_ends: List[Any],
    opposite_ends: Set[Any],
    max_hops: int,
    forbidden: Optional[Set[Any]] = None,
) -> Optional[Any]:
    """Find the nearest enclosing junction reachable from all ``side_ends``."""
    # If all seed edges already share one endpoint on this side, that is the boundary.
    unique_ends = set(side_ends)
    if len(unique_ends) == 1:
        only_node = next(iter(unique_ends))
        if not forbidden or only_node not in forbidden:
            return only_node

    # BFS outward from each side_end, avoiding crossing through opposite_ends so
    # traversal stays on its own side of the lock complex.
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

    # Prefer degree >= 3 junction nodes where parallel branches reunite; fall back
    # to any common reachable node if no degree >= 3 node exists within max_hops.
    junctions = [n for n in common if graph.degree(n) >= 3]
    pool = junctions if junctions else list(common)

    # 1. Keep only Pareto-minimal candidates: drop any candidate `c_far` that is
    # strictly further (or equal) from every arm than another candidate `c_near`.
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

    # 2. Among Pareto-minimal candidates, filter out internal junctions trapped
    # behind another candidate (e.g. IJmuiden internal FIS_8863075 behind FIS_8864991).
    if len(pool) > 1:
        pool_set = set(pool)
        seed_side_nodes = unique_ends | opposite_ends
        reach_counts: Dict[Any, int] = {}
        for cand in pool:
            blocked_for_cand = ((pool_set - {cand}) | seed_side_nodes) - {cand}
            sub_outer = graph.subgraph(
                [n for n in graph.nodes() if n not in blocked_for_cand]
            )
            reach_counts[cand] = len(
                nx.single_source_shortest_path_length(
                    sub_outer, cand, cutoff=max_hops + 2
                )
            )
        max_reach = max(reach_counts.values())
        if max_reach > 1:
            outer_pool = [c for c in pool if reach_counts[c] == max_reach]
            if outer_pool:
                pool = outer_pool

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
        try:
            path = nx.shortest_path(sub, start, primary)
        except nx.NetworkXNoPath:
            continue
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
            # Only treat `node` as an additional boundary if it reaches outward
            # into the network independently of `primary` (not trapped inside).
            if cand_reach >= max(4, primary_reach // 2):
                side_nodes.add(node)

    return side_nodes


def _collect_domain_subgraph(
    graph: nx.Graph,
    entry_node: Any,
    exit_node: Any,
    seed_edges: Set[Tuple[Any, Any]],
    max_hops: int,
) -> Tuple[Set[Any], Set[Tuple[Any, Any]]]:
    """Collect nodes and edges forming the bounded domain between entry and exit."""
    internal_nodes: Set[Any] = {entry_node, exit_node}
    internal_edges: Set[Tuple[Any, Any]] = set(seed_edges)
    for u, v in seed_edges:
        internal_nodes.add(u)
        internal_nodes.add(v)

    if entry_node in graph and exit_node in graph and entry_node != exit_node:
        try:
            sp_len = nx.shortest_path_length(graph, entry_node, exit_node)
        except nx.NetworkXNoPath:
            sp_len = 0
        cutoff = max(sp_len + 2, max_hops + 1)
        for path in nx.all_simple_paths(graph, entry_node, exit_node, cutoff=cutoff):
            internal_nodes.update(path)
            for a, b in zip(path[:-1], path[1:]):
                internal_edges.add(tuple(sorted((a, b), key=str)))

    result = (internal_nodes, internal_edges)
    return result


def extract_lock_complex_domain(
    graph: nx.Graph,
    lock_complex: Dict[str, Any],
    overrides: Optional[Dict[str, Dict[str, str]]] = None,
    max_hops: int = 6,
    max_snap_dist_m: float = 500.0,
) -> LockComplexDomain:
    """Discover the entry/exit boundary nodes and enclosed subgraph for a lock complex.

    Checks ``[lock_complex_overrides]`` first when ``overrides`` is not explicitly
    empty. Otherwise snaps chamber geometries onto ``graph`` edges in RD New and
    traverses outward to find the nearest enclosing boundary junctions on each side
    of the complex.
    """
    complex_id = utils.stringify_id(lock_complex.get("id", lock_complex.get("Id")))
    if overrides is None:
        overrides = load_lock_complex_overrides()

    project_to_rd = pyproj.Transformer.from_crs(
        "EPSG:4326", settings.PROJECTED_CRS, always_xy=True
    ).transform

    arm_list, arm_edge_set = _seed_arms_from_existing_junctions(graph, lock_complex)
    if not arm_list:
        seed_points = _extract_seed_points(lock_complex)
        arm_list = _snap_points_to_seed_edges(
            graph, seed_points, project_to_rd, max_snap_dist_m=max_snap_dist_m
        )
        arm_edge_set = set(arm_list)
    seed_set = arm_edge_set

    override = overrides.get(complex_id)
    if override:
        entry = override.get("entry_node")
        exit_n = override.get("exit_node")
        if entry in graph and exit_n in graph:
            nodes, edges = _collect_domain_subgraph(
                graph, entry, exit_n, seed_set, max_hops=max_hops
            )
            domain = LockComplexDomain(
                lock_complex_id=complex_id,
                entry_node=entry,
                exit_node=exit_n,
                internal_nodes=nodes,
                internal_edges=edges,
                seed_edges=seed_set,
                source="override",
                split_nodes={entry},
                merge_nodes={exit_n},
                boundary_nodes={entry, exit_n},
            )
            return domain

    if not arm_list:
        raise ValueError(
            f"Lock complex {complex_id} could not snap any chamber/lock geometry to graph."
        )

    if len(arm_list) == 1:
        u, v = arm_list[0]
        # Advance both ends past degree-2 nodes and beyond the lock's half-length + buffer
        # so internal nodes inside the lock footprint never become boundary nodes.
        half_span = _max_lock_half_span_m(lock_complex)
        if graph.has_edge(u, v):
            seed_line = _edge_line_rd(graph, u, v, project_to_rd)
            arm_len = float(seed_line.length) if seed_line is not None else 0.0
        else:
            arm_len = sum(
                float(_edge_line_rd(graph, a, b, project_to_rd).length)
                for a, b in seed_set
                if _edge_line_rd(graph, a, b, project_to_rd) is not None
            )
        seed_half_len = arm_len / 2.0
        remaining_m = max(0.0, half_span - seed_half_len)
        seed_nodes = {n for e in seed_set for n in e}
        entry_node, extra_u = _advance_beyond_footprint(
            graph, u, v, remaining_m, project_to_rd, blocked_nodes=seed_nodes - {u}
        )
        exit_node, extra_v = _advance_beyond_footprint(
            graph, v, u, remaining_m, project_to_rd, blocked_nodes=seed_nodes - {v}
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

    entry_ends, exit_ends = _orient_seed_edges(graph, arm_list, project_to_rd)
    entry_node = _find_common_boundary_node(
        graph, entry_ends, set(exit_ends), max_hops=max_hops
    )
    exit_node = _find_common_boundary_node(
        graph,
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
        graph, entry_node, entry_ends, set(exit_ends), max_hops=max_hops
    )
    merge_nodes = _expand_side_boundary_nodes(
        graph, exit_node, exit_ends, set(entry_ends), max_hops=max_hops
    )
    nodes, edges = _collect_domain_subgraph(
        graph, entry_node, exit_node, seed_set, max_hops=max_hops
    )
    for sn in split_nodes:
        for mn in merge_nodes:
            if sn == entry_node and mn == exit_node:
                continue
            extra_n, extra_e = _collect_domain_subgraph(
                graph, sn, mn, seed_set, max_hops=max_hops
            )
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
