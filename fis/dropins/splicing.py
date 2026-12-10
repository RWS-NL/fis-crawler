import logging
from typing import List, Dict, Set, Tuple, Optional, Any

import pandas as pd
import geopandas as gpd
from shapely import wkt
from shapely.geometry import LineString, Point, mapping
from shapely.ops import substring
from tqdm import tqdm
from pyproj import Geod, Transformer

from fis.splicer import FairwaySplicer, StructureCut
from fis import settings, utils

logger = logging.getLogger(__name__)
geod = Geod(ellps="WGS84")
_TO_RD = Transformer.from_crs("EPSG:4326", settings.PROJECTED_CRS, always_xy=True)
_TO_WGS84 = Transformer.from_crs(settings.PROJECTED_CRS, "EPSG:4326", always_xy=True)


def _node_point_4326(graph: Any, node: Any) -> Optional[Point]:
    """Return an EPSG:4326 Point for ``node`` in ``graph``, or None."""
    if node not in graph:
        return None
    attrs = graph.nodes[node]
    geom = attrs.get("geometry")
    if geom is None and attrs.get("geometry_wkt"):
        geom = wkt.loads(attrs["geometry_wkt"])
    if geom is None:
        return None
    pt = geom if geom.geom_type == "Point" else geom.centroid
    return pt


def _canonical_edge(u: Any, v: Any) -> Tuple[Any, Any]:
    """Return a canonical undirected edge key."""
    edge = (u, v) if str(u) <= str(v) else (v, u)
    return edge


def _group_overlapping_domains(
    items: List[Tuple[str, Dict[str, Any]]],
) -> List[List[Tuple[str, Dict[str, Any]]]]:
    """Group domain-bearing complexes into connected components when their domains overlap."""
    n = len(items)
    parent = list(range(n))

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    pair_owner: Dict[Tuple[Any, Any], int] = {}
    edge_owner: Dict[Tuple[Any, Any], int] = {}
    node_owners: Dict[Any, List[int]] = {}
    interiors_per_item: List[Set[Any]] = []

    for idx, (_, obj) in enumerate(items):
        dom = obj["domain"]
        en, ex = dom.get("entry_node"), dom.get("exit_node")
        if en is not None and ex is not None:
            pair_key = _canonical_edge(en, ex)
            if pair_key in pair_owner:
                union(pair_owner[pair_key], idx)
            else:
                pair_owner[pair_key] = idx

        for e in dom.get("internal_edges", []):
            ekey = _canonical_edge(e[0], e[1])
            if ekey in edge_owner:
                union(edge_owner[ekey], idx)
            else:
                edge_owner[ekey] = idx

        internal_nodes = set(dom.get("internal_nodes", []))
        boundary_nodes = set(dom.get("boundary_nodes", []))
        interiors_per_item.append(internal_nodes - boundary_nodes)
        for node in internal_nodes:
            node_owners.setdefault(node, []).append(idx)

    for idx, interior_nodes in enumerate(interiors_per_item):
        for node in interior_nodes:
            for other_idx in node_owners.get(node, ()):
                if other_idx != idx:
                    union(idx, other_idx)

    groups_by_root: Dict[int, List[Tuple[str, Dict[str, Any]]]] = {}
    for idx, item in enumerate(items):
        groups_by_root.setdefault(find(idx), []).append(item)
    groups = list(groups_by_root.values())
    return groups


def _resolve_group_boundaries(
    base_graph: Any,
    group: List[Tuple[str, Dict[str, Any]]],
    internal_edges: Set[Tuple[Any, Any]],
    boundary_nodes: Set[Any],
) -> Tuple[Any, Any]:
    """Determine outer ``(entry_node, exit_node)`` for a group using ``base_graph``."""
    primary_dom = group[0][1]["domain"]
    entry_node = primary_dom.get("entry_node")
    exit_node = primary_dom.get("exit_node")

    distinct_pairs = {
        (obj["domain"].get("entry_node"), obj["domain"].get("exit_node"))
        for _, obj in group
    }
    if len(distinct_pairs) <= 1:
        result = (entry_node, exit_node)
        return result

    def _has_external_edge(node: Any) -> bool:
        if node not in base_graph:
            return False
        for nb in base_graph.neighbors(node):
            if _canonical_edge(node, nb) not in internal_edges:
                return True
        return False

    external_boundary = [n for n in boundary_nodes if _has_external_edge(n)]
    all_splits = [n for _, obj in group for n in obj["domain"].get("split_nodes", [])]
    all_merges = [n for _, obj in group for n in obj["domain"].get("merge_nodes", [])]

    if entry_node not in external_boundary and external_boundary:
        split_cands = [n for n in all_splits if n in external_boundary]
        if split_cands:
            entry_node = split_cands[0]

    if (exit_node not in external_boundary or exit_node == entry_node) and len(
        external_boundary
    ) > 1:
        merge_cands = [
            n for n in all_merges if n in external_boundary and n != entry_node
        ]
        if merge_cands:
            exit_node = merge_cands[0]
        else:
            remaining = [n for n in external_boundary if n != entry_node]
            if remaining:
                exit_node = remaining[0]

    result = (entry_node, exit_node)
    return result


def _project_line(line: LineString, transformer: Transformer) -> LineString:
    """Reproject a LineString using a pyproj Transformer."""
    xs, ys = zip(*line.coords)
    tx, ty = transformer.transform(xs, ys)
    projected = LineString(zip(tx, ty))
    return projected


def _project_point(pt: Point, transformer: Transformer) -> Point:
    """Reproject a Point using a pyproj Transformer."""
    tx, ty = transformer.transform(pt.x, pt.y)
    projected = Point(tx, ty)
    return projected


def _extract_linear_chain(
    internal_edges: Set[Tuple[Any, Any]],
    entry_node: Any,
    exit_node: Any,
) -> Optional[List[Tuple[Any, Any]]]:
    """Return an ordered edge chain from ``entry_node`` to ``exit_node`` if ``internal_edges`` is a simple path."""
    if not internal_edges or entry_node == exit_node:
        return None
    adj: Dict[Any, List[Any]] = {}
    for u, v in internal_edges:
        adj.setdefault(u, []).append(v)
        adj.setdefault(v, []).append(u)
    if entry_node not in adj or exit_node not in adj:
        return None
    if len(adj[entry_node]) != 1 or len(adj[exit_node]) != 1:
        return None
    for node, neighbors in adj.items():
        if node not in (entry_node, exit_node) and len(neighbors) != 2:
            return None

    chain: List[Tuple[Any, Any]] = []
    prev = None
    curr = entry_node
    visited = {entry_node}
    while curr != exit_node:
        next_candidates = [nb for nb in adj[curr] if nb != prev]
        if len(next_candidates) != 1:
            return None
        nxt = next_candidates[0]
        if nxt in visited:
            return None
        chain.append((curr, nxt))
        visited.add(nxt)
        prev, curr = curr, nxt

    if len(chain) != len(internal_edges):
        return None
    return chain


def _collect_item_geometries_4326(kind: str, obj: Dict[str, Any]) -> List[Any]:
    """Collect chamber/opening geometries (or fallback complex geometry) in EPSG:4326."""
    geoms: List[Any] = []
    if kind == "lock":
        for lk in obj.get("locks", []):
            for ch in lk.get("chambers", []):
                g = ch.get("geometry")
                if isinstance(g, str):
                    g = wkt.loads(g)
                if g is not None and not g.is_empty:
                    geoms.append(g)
    elif kind == "bridge":
        for op in obj.get("openings", []):
            g = op.get("geometry")
            if isinstance(g, str):
                g = wkt.loads(g)
            if g is not None and not g.is_empty:
                geoms.append(g)

    if not geoms:
        g = obj.get("geometry")
        if isinstance(g, str):
            g = wkt.loads(g)
        if g is not None and not g.is_empty:
            geoms.append(g)
    return geoms


def _compute_cut_span_rd(
    kind: str,
    obj: Dict[str, Any],
    line_rd: LineString,
) -> Tuple[float, float]:
    """Project a structure's footprint onto ``line_rd`` and return ``(d_start, d_end)`` in meters."""
    geoms = _collect_item_geometries_4326(kind, obj)
    projs: List[float] = []
    has_polygon_or_line = False
    for g in geoms:
        if g.geom_type == "Point":
            projs.append(line_rd.project(_project_point(g, _TO_RD)))
        elif g.geom_type == "Polygon":
            has_polygon_or_line = True
            for x, y in g.exterior.coords:
                projs.append(line_rd.project(_project_point(Point(x, y), _TO_RD)))
        elif g.geom_type == "LineString":
            has_polygon_or_line = True
            for x, y in g.coords:
                projs.append(line_rd.project(_project_point(Point(x, y), _TO_RD)))
        else:
            projs.append(line_rd.project(_project_point(g.centroid, _TO_RD)))

    total_len = line_rd.length
    if not projs:
        mid = total_len / 2.0
        half = min(25.0, mid)
        span = (max(0.0, mid - half), min(total_len, mid + half))
        return span

    d_min = min(projs)
    d_max = max(projs)
    if kind == "lock":
        pad = 50.0 if has_polygon_or_line else 100.0
    else:
        pad = 15.0 if has_polygon_or_line else 20.0

    d_start = max(0.0, d_min - pad)
    d_end = min(total_len, d_max + pad)
    if d_end - d_start < 1.0:
        mid = (d_start + d_end) / 2.0
        d_start = max(0.0, mid - 5.0)
        d_end = min(total_len, mid + 5.0)
    span = (d_start, d_end)
    return span


def _splice_linear_domain_group(
    graph: Any,
    group: List[Tuple[str, Dict[str, Any]]],
    chain: List[Tuple[Any, Any]],
) -> bool:
    """Slice only the structure-bearing edges of a linear chain, preserving original fairway geometry."""
    oriented_edges: List[Tuple[Any, Any, LineString, LineString, Dict[str, Any]]] = []
    for u, v in chain:
        if not graph.has_edge(u, v):
            return False
        attrs = dict(graph[u][v])
        geom = attrs.get("geometry")
        if geom is None and attrs.get("geometry_wkt"):
            geom = wkt.loads(attrs["geometry_wkt"])
        if geom is None or geom.geom_type != "LineString":
            return False
        u_pt = _node_point_4326(graph, u)
        if u_pt is not None:
            if u_pt.distance(Point(geom.coords[0])) > u_pt.distance(
                Point(geom.coords[-1])
            ):
                geom = LineString(list(geom.coords)[::-1])
        line_rd = _project_line(geom, _TO_RD)
        if line_rd.length <= 0.0:
            return False
        oriented_edges.append((u, v, geom, line_rd, attrs))

    # Assign each complex in the group to the closest edge in the chain.
    items_by_edge_idx: Dict[int, List[Tuple[str, Dict[str, Any]]]] = {}
    for kind, obj in group:
        geoms = _collect_item_geometries_4326(kind, obj)
        if not geoms:
            return False
        rep_pts_rd = [_project_point(g.centroid, _TO_RD) for g in geoms]
        best_idx = min(
            range(len(oriented_edges)),
            key=lambda idx: min(
                oriented_edges[idx][3].distance(pt) for pt in rep_pts_rd
            ),
        )
        items_by_edge_idx.setdefault(best_idx, []).append((kind, obj))

    min_seg_m = 5.0
    for idx, edge_items in items_by_edge_idx.items():
        u, v, _geom_4326, line_rd, edge_attrs = oriented_edges[idx]
        total_len = line_rd.length

        cuts = []
        for kind, obj in edge_items:
            cid = utils.stringify_id(obj.get("id"))
            struct_id = f"{kind}_{cid}"
            d_start, d_end = _compute_cut_span_rd(kind, obj, line_rd)
            cuts.append((d_start, d_end, struct_id, kind, obj))
        cuts.sort(key=lambda item: item[0])

        graph.remove_edge(u, v)
        if graph.is_directed() and graph.has_edge(v, u):
            graph.remove_edge(v, u)

        def _add_fairway_subsegment(
            src_node: Any, dst_node: Any, d0: float, d1: float
        ) -> None:
            sub_rd = substring(line_rd, d0, d1)
            if sub_rd.is_empty or sub_rd.geom_type != "LineString":
                p0 = _project_point(line_rd.interpolate(d0), _TO_WGS84)
                p1 = _project_point(line_rd.interpolate(d1), _TO_WGS84)
                sub_4326 = LineString([p0, p1])
            else:
                sub_4326 = _project_line(sub_rd, _TO_WGS84)
            seg_attrs = edge_attrs.copy()
            seg_attrs["geometry"] = sub_4326
            seg_attrs["geometry_wkt"] = sub_4326.wkt
            seg_attrs["length_m"] = geod.geometry_length(sub_4326)
            seg_attrs["segment_type"] = "approach_or_exit"
            graph.add_edge(src_node, dst_node, **seg_attrs)

        prev_node = u
        prev_d = 0.0
        n_cuts = len(cuts)
        for cut_idx, (raw_start, raw_end, struct_id, kind, obj) in enumerate(cuts):
            d_start = max(prev_d, min(total_len, raw_start))
            d_end = max(d_start, min(total_len, raw_end))

            if d_start - prev_d > min_seg_m:
                split_node = f"{struct_id}_split"
                split_pt = _project_point(line_rd.interpolate(d_start), _TO_WGS84)
                graph.add_node(
                    split_node,
                    id=split_node,
                    node_id=split_node,
                    node_type=f"{kind}_split",
                    feature_type="node",
                    geometry=split_pt,
                    geometry_wkt=split_pt.wkt,
                )
                _add_fairway_subsegment(prev_node, split_node, prev_d, d_start)
            else:
                split_node = prev_node
                split_pt = _node_point_4326(graph, split_node)
                if split_pt is None:
                    split_pt = _project_point(line_rd.interpolate(prev_d), _TO_WGS84)

            is_last = cut_idx == n_cuts - 1
            if not is_last or (total_len - d_end > min_seg_m):
                merge_node = f"{struct_id}_merge"
                merge_pt = _project_point(line_rd.interpolate(d_end), _TO_WGS84)
                graph.add_node(
                    merge_node,
                    id=merge_node,
                    node_id=merge_node,
                    node_type=f"{kind}_merge",
                    feature_type="node",
                    geometry=merge_pt,
                    geometry_wkt=merge_pt.wkt,
                )
            else:
                merge_node = v
                merge_pt = _node_point_4326(graph, merge_node)
                if merge_pt is None:
                    merge_pt = _project_point(line_rd.interpolate(total_len), _TO_WGS84)

            obj["spliced_domain"] = {
                "entry_node": split_node,
                "exit_node": merge_node,
                "entry_point": split_pt.wkt,
                "exit_point": merge_pt.wkt,
            }
            prev_node = merge_node
            prev_d = d_end

        if prev_node != v:
            _add_fairway_subsegment(prev_node, v, prev_d, total_len)

    return True


def splice_graph_domains(
    base_graph: Any,
    lock_complexes: List[Dict[str, Any]],
    bridge_complexes: List[Dict[str, Any]],
    embedded_bridges: Dict[str, Dict],
) -> Any:
    """Splice lock and standalone bridge complexes at their Stage 4 domain boundaries.

    Overlapping domains (locks and/or standalone bridges sharing boundary nodes or
    internal edges) are merged into a single domain group. All ``internal_edges``
    within each group are removed from ``base_graph``, orphaned interior nodes are
    pruned, and each member complex receives ``spliced_domain`` with the resolved
    ``entry_node``, ``exit_node``, ``entry_point``, and ``exit_point``.
    """
    graph = base_graph.copy()
    embedded_ids = {utils.stringify_id(k) for k in embedded_bridges.keys()}

    domain_items: List[Tuple[str, Dict[str, Any]]] = []
    for lock in lock_complexes:
        if lock.get("domain"):
            domain_items.append(("lock", lock))
        else:
            logger.warning(
                "Lock complex %s has no Stage 4 domain; skipping domain splicing.",
                lock.get("id"),
            )

    for bridge in bridge_complexes:
        openings = bridge.get("openings", [])
        if openings:
            is_standalone = any(
                utils.stringify_id(op.get("id")) not in embedded_ids for op in openings
            )
        else:
            bid = utils.stringify_id(bridge.get("id"))
            is_standalone = f"virtual_{bid}" not in embedded_ids

        if not is_standalone:
            continue
        if bridge.get("domain"):
            domain_items.append(("bridge", bridge))
        else:
            logger.warning(
                "Standalone bridge %s has no Stage 4 domain; skipping domain splicing.",
                bridge.get("id"),
            )

    if not domain_items:
        return graph

    groups = _group_overlapping_domains(domain_items)
    protected_nodes: Set[Any] = set()
    candidate_orphans: Set[Any] = set()

    for group in groups:
        internal_edges: Set[Tuple[Any, Any]] = set()
        internal_nodes: Set[Any] = set()
        boundary_nodes: Set[Any] = set()
        for _, obj in group:
            dom = obj["domain"]
            internal_edges.update(
                _canonical_edge(e[0], e[1]) for e in dom.get("internal_edges", [])
            )
            internal_nodes.update(dom.get("internal_nodes", []))
            boundary_nodes.update(dom.get("boundary_nodes", []))

        entry_node, exit_node = _resolve_group_boundaries(
            base_graph, group, internal_edges, boundary_nodes
        )

        entry_pt = _node_point_4326(graph, entry_node)
        exit_pt = _node_point_4326(graph, exit_node)
        if entry_pt is None or exit_pt is None:
            logger.warning(
                "Domain group (%s) missing boundary node geometry in base_graph (entry=%s, exit=%s).",
                ", ".join(utils.stringify_id(o.get("id")) for _, o in group),
                entry_node,
                exit_node,
            )
            continue

        linear_chain = _extract_linear_chain(internal_edges, entry_node, exit_node)
        if linear_chain is not None and _splice_linear_domain_group(
            graph, group, linear_chain
        ):
            for u_c, v_c in linear_chain:
                protected_nodes.add(u_c)
                protected_nodes.add(v_c)
            continue

        for u, v in internal_edges:
            if graph.has_edge(u, v):
                graph.remove_edge(u, v)
            if graph.is_directed() and graph.has_edge(v, u):
                graph.remove_edge(v, u)

        protected_nodes.add(entry_node)
        protected_nodes.add(exit_node)
        candidate_orphans.update(internal_nodes)

        # Keep extra boundary and internal nodes (e.g. multi-arm locks like Volkeraksluizen,
        # side-branch junctions, or harbour connection nodes) connected to the closer primary
        # boundary node whenever they have external edges in base_graph.
        all_splits = {
            n for _, obj in group for n in obj["domain"].get("split_nodes", [])
        }
        all_merges = {
            n for _, obj in group for n in obj["domain"].get("merge_nodes", [])
        }
        edge_endpoints = {n for u, v in internal_edges for n in (u, v)}
        candidate_extra_nodes = (boundary_nodes | internal_nodes | edge_endpoints) - {
            entry_node,
            exit_node,
        }
        for extra_node in sorted(candidate_extra_nodes, key=str):
            if extra_node not in base_graph:
                continue
            has_ext = any(
                _canonical_edge(extra_node, nb) not in internal_edges
                for nb in base_graph.neighbors(extra_node)
            )
            if not has_ext:
                continue
            extra_pt = _node_point_4326(graph, extra_node)
            if extra_pt is None:
                continue
            if extra_node in all_merges and extra_node not in all_splits:
                target_anchor = exit_node
            elif extra_node in all_splits and extra_node not in all_merges:
                target_anchor = entry_node
            else:
                dist_entry = extra_pt.distance(entry_pt)
                dist_exit = extra_pt.distance(exit_pt)
                target_anchor = entry_node if dist_entry <= dist_exit else exit_node
            anchor_pt = entry_pt if target_anchor == entry_node else exit_pt
            if not graph.has_edge(extra_node, target_anchor):
                line = LineString([extra_pt, anchor_pt])
                graph.add_edge(
                    extra_node,
                    target_anchor,
                    id=f"domain_connector_{extra_node}_{target_anchor}",
                    feature_type="fairway_segment",
                    segment_type="approach_or_exit",
                    geometry=line,
                    geometry_wkt=line.wkt,
                    length_m=geod.geometry_length(line),
                )
            protected_nodes.add(extra_node)

        spliced_info = {
            "entry_node": entry_node,
            "exit_node": exit_node,
            "entry_point": entry_pt.wkt,
            "exit_point": exit_pt.wkt,
        }
        for _, obj in group:
            obj["spliced_domain"] = dict(spliced_info)

    for node in candidate_orphans - protected_nodes:
        if node in graph and graph.degree(node) == 0:
            graph.remove_node(node)

    return graph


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
        if not segments:
            continue
        graph.remove_edge(u, v)

        exceptional_by_node_id = {
            f"exceptional_structure_{utils.stringify_id(d['obj'].get('id', d['obj'].get('Id')))}": d[
                "obj"
            ]
            for d in dropins_on_sec
            if d.get("type") == "exceptional"
        }

        def _exceptional_navigable_for_pair(node_a: Any, node_b: Any) -> Optional[bool]:
            flags = [
                bool(exceptional_by_node_id[n].get("navigable", False))
                for n in (node_a, node_b)
                if n in exceptional_by_node_id
            ]
            if not flags:
                return None
            return all(flags)

        def _ensure_node(nid: Any, pt: Point) -> None:
            if nid in graph:
                return
            if nid in exceptional_by_node_id:
                from fis.dropins.exceptional_structures import (
                    exceptional_structure_node_properties,
                )

                props = exceptional_structure_node_properties(
                    exceptional_by_node_id[nid]
                )
                graph.add_node(nid, **props, geometry=pt, geometry_wkt=pt.wkt)
                return
            graph.add_node(
                nid,
                id=nid,
                node_id=nid,
                node_type="junction",
                feature_type="node",
                geometry=pt,
                geometry_wkt=pt.wkt,
            )

        def _connect_gap(node_a: Any, node_b: Any) -> None:
            if node_a == node_b or graph.has_edge(node_a, node_b):
                return
            pt_a = _node_point_4326(graph, node_a)
            pt_b = _node_point_4326(graph, node_b)
            if pt_a is None or pt_b is None:
                return
            gap_line = LineString([pt_a, pt_b])
            gap_attrs = edge_attrs.copy()
            gap_attrs["geometry"] = gap_line
            gap_attrs["geometry_wkt"] = gap_line.wkt
            gap_attrs["length_m"] = geod.geometry_length(gap_line)
            gap_attrs["segment_type"] = "approach_or_exit"
            exc_nav = _exceptional_navigable_for_pair(node_a, node_b)
            if exc_nav is not None:
                gap_attrs["navigable"] = exc_nav
            graph.add_edge(node_a, node_b, **gap_attrs)

        prev_target_node = u
        for segment in segments:
            seg_4326 = _project_line(segment.geometry, _TO_WGS84)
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
            exc_nav = _exceptional_navigable_for_pair(source_node, target_node)
            if exc_nav is not None:
                seg_attrs["navigable"] = exc_nav
            _ensure_node(source_node, Point(seg_4326.coords[0]))
            _ensure_node(target_node, Point(seg_4326.coords[-1]))
            _connect_gap(prev_target_node, source_node)
            graph.add_edge(source_node, target_node, **seg_attrs)
            prev_target_node = target_node

        _connect_gap(prev_target_node, v)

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

    exceptional_by_node_id = {
        f"exceptional_structure_{utils.stringify_id(d['obj'].get('id', d['obj'].get('Id')))}": d[
            "obj"
        ]
        for d in original_dropins_on_sec
        if d.get("type") == "exceptional"
    }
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

        seg_props = {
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
        }
        exc_flags = [
            bool(exceptional_by_node_id[n].get("navigable", False))
            for n in (source_node, target_node)
            if n in exceptional_by_node_id
        ]
        if exc_flags:
            seg_props["navigable"] = all(exc_flags)

        all_features.append(
            {
                "type": "Feature",
                "geometry": mapping(seg_4326),
                "properties": seg_props,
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
        elif dtype == "exceptional":
            node = f"exceptional_structure_{did}"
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
        elif dtype == "exceptional":
            node = f"exceptional_structure_{did}"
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
        elif dropin["type"] in ("terminal", "berth", "harbour", "exceptional"):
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
