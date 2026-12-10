import logging
import pathlib
from typing import List, Dict, Any

import pandas as pd

from fis.dropins.io import export_graph, export_spliced_graph
from fis.dropins.embedded import identify_embedded_structures, inject_embedded_bridges
from fis.dropins.splicing import (
    splice_fairways,
    splice_graph_domains,
    splice_graph_with_dropins,
)
from fis.dropins.graph import generate_simplified_passages
from fis.dropins.terminals import generate_terminal_graph_features
from fis.dropins.berths import generate_berth_graph_features
from fis.dropins.harbours import generate_harbour_graph_features
from fis.dropins.exceptional_structures import (
    generate_exceptional_structure_graph_features,
)
from fis.lock.graph import build_graph_features as lock_graph_features
from fis.bridge.graph import (
    _build_opening_features,
    build_graph_features as bridge_graph_features,
)
from fis import utils

logger = logging.getLogger(__name__)


@utils.timer
def build_integrated_dropins_graph(
    lock_complexes: List[Dict],
    bridge_complexes: List[Dict],
    terminals: List[Dict],
    berths: List[Dict],
    sections: pd.DataFrame,
    _openings: pd.DataFrame,
    output_dir: pathlib.Path,
    mode="detailed",
    include_berths=False,
    harbours: List[Dict] = None,
    include_harbours=True,
    base_graph: Any = None,
    exceptional_structures: List[Dict] = None,
    include_exceptional_structures=True,
):
    """
    Main orchestrator to build the completely integrated Drop-ins graph.
    When ``base_graph`` is provided, splices drop-ins directly into that
    enriched/merged graph instead of rebuilding fairway segments from raw sections.
    """
    active_harbours = harbours if (include_harbours and harbours) else []
    # Callers may pass pre-loaded structures even when --no-exceptional-structures is set;
    # gate on include_exceptional_structures so both CLI flags and direct API calls respect it.
    active_exceptional_structures = (
        exceptional_structures
        if (include_exceptional_structures and exceptional_structures)
        else []
    )
    if base_graph is not None and active_harbours:
        existing_harbour_ids = {
            utils.stringify_id(d.get("harbour_id") or str(n).split("harbour_")[-1])
            for n, d in base_graph.nodes(data=True)
            if d.get("node_type") == "harbour"
        }
        if existing_harbour_ids:
            active_harbours = [
                h
                for h in active_harbours
                if utils.stringify_id(h.get("id")) not in existing_harbour_ids
            ]
    embedded_bridges = identify_embedded_structures(lock_complexes, bridge_complexes)
    embedded_ids = {utils.stringify_id(k) for k in embedded_bridges.keys()}
    standalone_bridges = []
    for b in bridge_complexes:
        openings = b.get("openings", [])
        if openings:
            non_embedded = [
                op
                for op in openings
                if utils.stringify_id(op.get("id")) not in embedded_ids
            ]
            if not non_embedded:
                continue
            if len(non_embedded) < len(openings):
                b = {**b, "openings": non_embedded}
            standalone_bridges.append(b)
        elif f"virtual_{utils.stringify_id(b.get('id'))}" not in embedded_ids:
            standalone_bridges.append(b)

    if base_graph is not None:
        domain_graph = splice_graph_domains(
            base_graph, lock_complexes, standalone_bridges, embedded_bridges
        )
        point_dropins_by_section = _map_dropins_to_sections(
            [],
            [],
            terminals,
            berths if include_berths else [],
            active_harbours,
            active_exceptional_structures,
        )
        spliced_graph = splice_graph_with_dropins(
            domain_graph, point_dropins_by_section, embedded_bridges, mode=mode
        )
        all_features: List[Dict] = []
        active_locks = [lk for lk in lock_complexes if lk.get("spliced_domain")]
        active_bridges = [br for br in standalone_bridges if br.get("spliced_domain")]
    else:
        spliced_graph = None
        dropins_by_section = _map_dropins_to_sections(
            lock_complexes,
            bridge_complexes,
            terminals,
            berths if include_berths else [],
            active_harbours,
            active_exceptional_structures,
        )
        all_features = splice_fairways(
            sections, dropins_by_section, embedded_bridges, mode=mode
        )
        active_locks = lock_complexes
        active_bridges = standalone_bridges if mode == "detailed" else bridge_complexes

    # Determine which complexes to detail and which to simplify based on mode.
    # Locks with no chambers cannot produce chamber routes in detailed mode, so
    # represent them as simplified passages to preserve graph connectivity.
    if mode == "detailed":
        detailed_locks = [
            lk
            for lk in active_locks
            if any(lock.get("chambers") for lock in lk.get("locks", []))
        ]
        simplified_locks = [
            lk
            for lk in active_locks
            if not any(lock.get("chambers") for lock in lk.get("locks", []))
        ]
    else:
        detailed_locks = []
        simplified_locks = active_locks

    detailed_bridges = active_bridges if mode == "detailed" else []
    simplified_bridges = [] if mode == "detailed" else active_bridges

    logger.info("Generating internal domain graph features for detailed locks...")
    all_features.extend(lock_graph_features(detailed_locks))

    logger.info("Generating internal domain graph features for detailed bridges...")
    all_features.extend(bridge_graph_features(detailed_bridges))

    if mode == "detailed" and embedded_bridges:
        emitted_opening_ids = {
            utils.stringify_id(f["properties"].get("opening_id"))
            for f in all_features
            if f["properties"].get("node_type") == "opening_start"
        }
        for bridge in bridge_complexes:
            bid = utils.stringify_id(bridge.get("id"))
            for opening in bridge.get("openings", []):
                oid = utils.stringify_id(opening.get("id"))
                if (
                    oid in embedded_bridges
                    and oid not in emitted_opening_ids
                    and opening.get("geometry")
                ):
                    all_features.extend(
                        _build_opening_features(
                            opening, bid, oid, None, None, None, None, None
                        )
                    )
                    emitted_opening_ids.add(oid)

    logger.info("Generating terminal nodes and access edges...")
    all_features.extend(generate_terminal_graph_features(terminals))

    if include_berths:
        logger.info("Generating berth nodes and access edges...")
        all_features.extend(generate_berth_graph_features(berths))

    if active_harbours:
        logger.info("Generating harbour nodes and access edges...")
        all_features.extend(generate_harbour_graph_features(active_harbours))

    if active_exceptional_structures:
        logger.info("Generating exceptional structure nodes...")
        all_features.extend(
            generate_exceptional_structure_graph_features(active_exceptional_structures)
        )

    logger.info(
        "Generating simplified passage edges for standalone/simplified structures..."
    )
    lock_passages = generate_simplified_passages(simplified_locks, "lock")
    all_features.extend(lock_passages)

    # In nx.Graph, an undirected (u, v) pair can hold only one edge. When a standalone
    # bridge shares the exact same (entry_node, exit_node) domain pair as a simplified
    # lock passage, merge its height constraint onto the lock passage instead of
    # overwriting the lock_passage edge.
    lock_passage_by_pair = {
        tuple(
            sorted(
                (
                    str(f["properties"].get("source_node")),
                    str(f["properties"].get("target_node")),
                )
            )
        ): f
        for f in lock_passages
        if f["properties"].get("feature_type") == "fairway_segment"
    }
    bridge_passages = generate_simplified_passages(simplified_bridges, "bridge")
    for feat in bridge_passages:
        props = feat["properties"]
        if props.get("feature_type") == "fairway_segment":
            pair_key = tuple(
                sorted((str(props.get("source_node")), str(props.get("target_node"))))
            )
            existing = lock_passage_by_pair.get(pair_key)
            if existing is not None:
                if (
                    props.get("dim_height") is not None
                    and existing["properties"].get("dim_height") is None
                ):
                    existing["properties"]["dim_height"] = props["dim_height"]
                continue
        all_features.append(feat)

    if mode == "detailed":
        all_features = inject_embedded_bridges(
            all_features, lock_complexes, bridge_complexes, embedded_bridges
        )

    if spliced_graph is not None:
        _merge_features_into_graph(spliced_graph, all_features)
        export_spliced_graph(
            spliced_graph,
            lock_complexes,
            bridge_complexes,
            terminals,
            berths if include_berths else [],
            output_dir,
            harbours=active_harbours,
            exceptional_structures=active_exceptional_structures,
        )
    else:
        export_graph(
            all_features,
            lock_complexes,
            bridge_complexes,
            terminals,
            berths if include_berths else [],
            output_dir,
            harbours=active_harbours,
            exceptional_structures=active_exceptional_structures,
        )
    logger.info("Done! Exported integrated dropins graph to %s", output_dir)


def _merge_features_into_graph(graph: Any, features: List[Dict]) -> None:
    """Insert generated drop-in GeoJSON node/edge features into an existing NetworkX graph."""
    from shapely.geometry import shape

    for feat in features:
        props = feat["properties"]
        geom = shape(feat["geometry"]) if feat.get("geometry") else None
        if geom is None:
            continue
        ftype = props.get("feature_type")
        if ftype == "node":
            nid = props["id"]
            if nid not in graph:
                node_attrs = {k: v for k, v in props.items()}
                node_attrs["geometry"] = geom
                node_attrs["geometry_wkt"] = geom.wkt
                graph.add_node(nid, **node_attrs)
        elif ftype == "fairway_segment":
            u = props.get("source_node")
            v = props.get("target_node")
            if u is None or v is None:
                continue
            edge_attrs = {
                k: val
                for k, val in props.items()
                if k not in ("source_node", "target_node")
            }
            edge_attrs["geometry"] = geom
            edge_attrs["geometry_wkt"] = geom.wkt
            graph.add_edge(u, v, **edge_attrs)


def _map_dropins_to_sections(
    lock_complexes: List[Dict],
    bridge_complexes: List[Dict],
    terminals: List[Dict],
    berths: List[Dict] = None,
    harbours: List[Dict] = None,
    exceptional_structures: List[Dict] = None,
) -> Dict[Any, List[Dict]]:
    """
    Creates a reverse mapping of fairway section ID to all drop-ins (locks/bridges/terminals/berths/harbours)
    that are spatially associated with that section.
    """
    dropins_by_section = {}
    for lock in lock_complexes:
        for sec in lock.get("sections", []):
            sid = utils.stringify_id(sec["id"])
            dropins_by_section.setdefault(sid, []).append({"type": "lock", "obj": lock})
    for bridge in bridge_complexes:
        for sec in bridge.get("sections", []):
            sid = utils.stringify_id(sec["id"])
            dropins_by_section.setdefault(sid, []).append(
                {"type": "bridge", "obj": bridge}
            )
    for term in terminals:
        sid = utils.stringify_id(term.get("FairwaySectionId"))
        if not sid:
            raise ValueError(
                f"Terminal {term.get('id', term.get('Id'))} has no FairwaySectionId and cannot be spliced."
            )
        dropins_by_section.setdefault(sid, []).append({"type": "terminal", "obj": term})
    if berths:
        for berth in berths:
            sid = utils.stringify_id(berth.get("FairwaySectionId"))
            if not sid:
                raise ValueError(
                    f"Berth {berth.get('id', berth.get('Id'))} has no FairwaySectionId and cannot be spliced."
                )
            dropins_by_section.setdefault(sid, []).append(
                {"type": "berth", "obj": berth}
            )
    if harbours:
        for harbour in harbours:
            sid = utils.stringify_id(
                harbour.get("section_id", harbour.get("FairwaySectionId"))
            )
            if not sid:
                raise ValueError(
                    f"Harbour {harbour.get('id', harbour.get('Id'))} has no FairwaySectionId and cannot be spliced."
                )
            dropins_by_section.setdefault(sid, []).append(
                {"type": "harbour", "obj": harbour}
            )
    for struct in exceptional_structures or []:
        sid = utils.stringify_id(
            struct.get("section_id", struct.get("FairwaySectionId"))
        )
        if not sid:
            raise ValueError(
                f"Exceptional structure {struct.get('id', struct.get('Id'))} has no FairwaySectionId and cannot be spliced."
            )
        dropins_by_section.setdefault(sid, []).append(
            {"type": "exceptional", "obj": struct}
        )

    return dropins_by_section
