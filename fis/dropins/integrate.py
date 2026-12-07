"""Complex integration orchestrator: spatial enrichment, boundary detection, and bridge injection."""

from __future__ import annotations

import json
import logging
import pathlib
from typing import Any, Dict, List, Optional

import geopandas as gpd

from fis import utils
from fis.bridge.core import enrich_bridge_complexes_spatial
from fis.dropins.embedded import identify_embedded_structures, inject_embedded_bridges
from fis.graph.domain import (
    LockComplexDomain,
    extract_lock_complex_domain,
    load_lock_complex_overrides,
    merge_complexes_by_disk_id,
)
from fis.lock.core import enrich_lock_complexes_spatial
from fis.lock.graph import (
    CRS,
    _geom_from_feature,
    build_berths_gdf,
    build_chambers_gdf,
    build_graph_features,
    build_locks_gdf,
    build_subchambers_gdf,
)

logger = logging.getLogger(__name__)


def _serialize_domain(domain: LockComplexDomain) -> Dict[str, Any]:
    """Convert ``LockComplexDomain`` into a JSON-serializable dictionary."""
    payload = {
        "lock_complex_id": domain.lock_complex_id,
        "entry_node": domain.entry_node,
        "exit_node": domain.exit_node,
        "split_nodes": sorted(domain.split_nodes, key=str),
        "merge_nodes": sorted(domain.merge_nodes, key=str),
        "boundary_nodes": sorted(domain.boundary_nodes, key=str),
        "internal_nodes": sorted(domain.internal_nodes, key=str),
        "internal_edges": [list(e) for e in sorted(domain.internal_edges, key=str)],
        "seed_edges": [list(e) for e in sorted(domain.seed_edges, key=str)],
        "source": domain.source,
    }
    return payload


def _detect_complex_boundaries(
    enriched_locks: List[Dict[str, Any]],
    base_graph: Any,
    overrides: Optional[Dict[str, Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    """Boundary detection: group locks by ``disk_complex_id`` and resolve graph domains."""
    merged = merge_complexes_by_disk_id(enriched_locks)
    if base_graph is None:
        return merged

    if overrides is None:
        overrides = load_lock_complex_overrides()

    logger.info("Running boundary detection for %d lock complexes...", len(merged))
    domains_by_lock_id: Dict[str, Dict[str, Any]] = {}
    for comp in merged:
        try:
            domain = extract_lock_complex_domain(
                base_graph, comp, overrides=overrides, max_hops=12
            )
        except ValueError as exc:
            logger.warning(
                "Boundary detection skipped for complex %s: %s",
                comp.get("id"),
                exc,
            )
            continue
        domain_dict = _serialize_domain(domain)
        comp["domain"] = domain_dict
        for member in comp.get("member_complexes", [comp]):
            mid = utils.stringify_id(member.get("id"))
            if mid:
                domains_by_lock_id[mid] = domain_dict

    for lk in enriched_locks:
        lid = utils.stringify_id(lk.get("id"))
        if lid in domains_by_lock_id:
            lk["domain"] = domains_by_lock_id[lid]

    logger.info(
        "Boundary detection resolved domains for %d/%d lock complexes.",
        sum(1 for c in merged if "domain" in c),
        len(merged),
    )
    return merged


def _resolve_embedded_with_overrides(
    enriched_locks: List[Dict[str, Any]],
    enriched_bridges: List[Dict[str, Any]],
) -> Dict[str, Dict[str, Any]]:
    """Combine explicit ``[bridge_chamber_mappings]`` with spatial/semantic matching."""
    mappings = utils.load_lock_bridge_mappings()
    explicit = mappings.get("bridge_chamber_mappings", {})
    chambers_gdf = build_chambers_gdf(enriched_locks)
    chambers_by_id: Dict[str, Any] = {}
    if not chambers_gdf.empty:
        for _, row in chambers_gdf.iterrows():
            chambers_by_id[utils.stringify_id(row.get("id"))] = row

    valid_opening_ids = {
        utils.stringify_id(op.get("id"))
        for br in enriched_bridges
        for op in br.get("openings", [])
        if op.get("id") is not None
    }

    embedded: Dict[str, Dict[str, Any]] = {}
    claimed_chambers = set()
    for op_id, ch_id in explicit.items():
        op_str = utils.stringify_id(op_id)
        ch_str = utils.stringify_id(ch_id)
        if op_str in valid_opening_ids and ch_str in chambers_by_id:
            embedded[op_str] = {"ch_id": ch_str, "ch_row": chambers_by_id[ch_str]}
            claimed_chambers.add(ch_str)

    auto_embedded = identify_embedded_structures(enriched_locks, enriched_bridges)
    for op_str, match in auto_embedded.items():
        ch_str = utils.stringify_id(match.get("ch_id"))
        if op_str not in embedded and ch_str not in claimed_chambers:
            embedded[op_str] = match

    return embedded


def _features_to_gdf(
    features: List[Dict[str, Any]], feature_type: str, default_cols: List[str]
) -> gpd.GeoDataFrame:
    """Convert GeoJSON-like feature dicts of ``feature_type`` into a GeoDataFrame."""
    rows = [
        f["properties"] | {"geometry": _geom_from_feature(f)}
        for f in features
        if f["properties"].get("feature_type") == feature_type
    ]
    if not rows:
        empty = gpd.GeoDataFrame(columns=default_cols, crs=CRS)
        return empty
    gdf = gpd.GeoDataFrame(rows, geometry="geometry", crs=CRS)
    return gdf


def integrate_complexes(
    admin_locks: List[Dict[str, Any]],
    admin_bridges: List[Dict[str, Any]],
    data: Dict[str, Any],
    base_graph: Any = None,
    output_dir: Optional[pathlib.Path] = None,
) -> Dict[str, Any]:
    """Integrate lock & bridge JSONs: spatial enrichment, boundary detection, and bridge injection."""
    enriched_locks = enrich_lock_complexes_spatial(
        admin_locks, data, network_graph=base_graph
    )
    enriched_bridges = enrich_bridge_complexes_spatial(admin_bridges, data)
    merged_complexes = _detect_complex_boundaries(enriched_locks, base_graph)

    embedded_bridges = _resolve_embedded_with_overrides(
        enriched_locks, enriched_bridges
    )
    features = build_graph_features(enriched_locks)
    features = inject_embedded_bridges(
        features, enriched_locks, enriched_bridges, embedded_bridges
    )

    embedded_serializable = {
        op_id: utils.stringify_id(info["ch_id"])
        for op_id, info in embedded_bridges.items()
    }
    merged_summary = [
        {
            "id": utils.stringify_id(comp.get("id")),
            "name": comp.get("name"),
            "disk_complex_id": comp.get("disk_complex_id"),
            "member_lock_ids": [
                utils.stringify_id(m.get("id"))
                for m in comp.get("member_complexes", [comp])
            ],
            "domain": comp.get("domain"),
        }
        for comp in merged_complexes
    ]
    payload = {
        "locks": enriched_locks,
        "merged_complexes": merged_summary,
        "bridges": enriched_bridges,
        "embedded_bridges": embedded_serializable,
    }

    if output_dir is not None:
        output_dir.mkdir(parents=True, exist_ok=True)
        output_json = output_dir / "integrated_complexes.json"
        with open(output_json, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, cls=utils.NumpyEncoder)
        logger.info("Saved integrated complexes to %s", output_json)
        utils.save_gdf_outputs(build_locks_gdf(enriched_locks), output_dir, "lock")
        utils.save_gdf_outputs(
            build_chambers_gdf(enriched_locks), output_dir, "chamber"
        )
        utils.save_gdf_outputs(
            build_subchambers_gdf(enriched_locks), output_dir, "subchamber"
        )
        utils.save_gdf_outputs(build_berths_gdf(enriched_locks), output_dir, "berths")
        utils.save_gdf_outputs(
            _features_to_gdf(
                features, "node", ["id", "node_type", "lock_id", "geometry"]
            ),
            output_dir,
            "nodes",
        )
        utils.save_gdf_outputs(
            _features_to_gdf(
                features,
                "fairway_segment",
                ["id", "segment_type", "lock_id", "geometry"],
            ),
            output_dir,
            "edges",
        )

    result = {**payload, "features": features}
    return result
