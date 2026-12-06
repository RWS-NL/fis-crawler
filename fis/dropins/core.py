import logging
import pathlib
from typing import List, Dict, Any

import pandas as pd

from fis.dropins.io import export_graph, export_spliced_graph
from fis.dropins.embedded import identify_embedded_structures, inject_embedded_bridges
from fis.dropins.splicing import splice_fairways, splice_graph_with_dropins
from fis.dropins.graph import generate_simplified_passages
from fis.dropins.terminals import generate_terminal_graph_features
from fis.dropins.berths import generate_berth_graph_features
from fis.dropins.harbours import generate_harbour_graph_features
from fis.lock.graph import build_graph_features as lock_graph_features
from fis.bridge.graph import build_graph_features as bridge_graph_features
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
):
    """
    Main orchestrator to build the completely integrated Drop-ins graph.
    When ``base_graph`` is provided, splices drop-ins directly into that
    enriched/merged graph instead of rebuilding fairway segments from raw sections.
    """
    active_harbours = harbours if (include_harbours and harbours) else []
    embedded_bridges = identify_embedded_structures(lock_complexes, bridge_complexes)
    dropins_by_section = _map_dropins_to_sections(
        lock_complexes,
        bridge_complexes,
        terminals,
        berths if include_berths else [],
        active_harbours,
    )
    if base_graph is not None:
        spliced_graph = splice_graph_with_dropins(
            base_graph, dropins_by_section, embedded_bridges, mode=mode
        )
        all_features: List[Dict] = []
    else:
        spliced_graph = None
        all_features = splice_fairways(
            sections, dropins_by_section, embedded_bridges, mode=mode
        )

    # Determine which complexes to detail and which to simplify based on mode
    detailed_locks = lock_complexes if mode == "detailed" else []
    simplified_locks = [] if mode == "detailed" else lock_complexes

    detailed_bridges = []
    simplified_bridges = []
    for b in bridge_complexes:
        # A bridge is detailed if mode is 'detailed' (regardless of embedding)
        if mode == "detailed":
            detailed_bridges.append(b)
        else:
            simplified_bridges.append(b)

    logger.info("Generating internal domain graph features for detailed locks...")
    all_features.extend(lock_graph_features(detailed_locks))

    logger.info("Generating internal domain graph features for detailed bridges...")
    all_features.extend(bridge_graph_features(detailed_bridges))

    logger.info("Generating terminal nodes and access edges...")
    all_features.extend(generate_terminal_graph_features(terminals))

    if include_berths:
        logger.info("Generating berth nodes and access edges...")
        all_features.extend(generate_berth_graph_features(berths))

    if active_harbours:
        logger.info("Generating harbour nodes and access edges...")
        all_features.extend(generate_harbour_graph_features(active_harbours))

    logger.info(
        "Generating simplified passage edges for standalone/simplified structures..."
    )
    all_features.extend(generate_simplified_passages(simplified_locks, "lock"))
    all_features.extend(generate_simplified_passages(simplified_bridges, "bridge"))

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

    return dropins_by_section
