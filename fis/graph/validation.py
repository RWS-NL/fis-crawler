"""Validation logic for the merged FIS/EURIS graph."""

import logging
import pathlib
from typing import Dict, Any, Optional
import networkx as nx
from .schema import load_schema
from datetime import datetime
import jinja2

from fis import settings

logger = logging.getLogger(__name__)


def _check_compliance_for_elements(data_iter, canonical_attrs, schema):
    non_compliant = {}
    missing_counts = {k: 0 for k in canonical_attrs}
    attribute_docs = {
        k: "Mapped from " + str([old for old, new in schema.items() if new == k])
        for k in canonical_attrs
        if k in schema.values()
    }
    for k in canonical_attrs:
        if k not in attribute_docs:
            attribute_docs[k] = "Standard/Base Attribute"

    for d in data_iter:
        for k in d.keys():
            if k not in canonical_attrs and k not in schema:
                if any(x.isupper() for x in k) and k != "geometry":
                    non_compliant[k] = non_compliant.get(k, 0) + 1
        for k in canonical_attrs:
            if k not in d or d[k] is None or d[k] == "":
                missing_counts[k] += 1

    return {
        "non_compliant": non_compliant,
        "missing_counts": missing_counts,
        "attribute_docs": attribute_docs,
    }


class GraphValidator:
    """Validator for FIS-EURIS merged graph."""

    def __init__(self, graph: nx.Graph, schema_path: Optional[pathlib.Path] = None):
        """Initialize validator.

        Args:
            graph: The merged networkx graph.
            schema_path: Path to schema.toml configuration.
        """
        self.graph = graph
        self.schema = load_schema(schema_path) if schema_path else {}
        self.results = {
            "statistics": {},
            "border_integrity": {},
            "schema_compliance": {},
            "critical_connections": {},
            "dropins": {},
            "edge_geometry": {},
            "harbours": {},
            "edge_keys": {},
            "structure_lookup": {},
            "data_quality": {},
        }

    def check_edge_geometry(self) -> Dict[str, Any]:
        """Check edge geometry consistency (length_m vs actual length, non-zero length)."""
        logger.info("Checking edge geometry consistency...")
        from pyproj import Geod
        from shapely import wkt
        from shapely.geometry import LineString

        geod = Geod(ellps="WGS84")

        zero_length_edges = []
        mismatched_length_edges = []
        total_mismatch_error = 0.0
        max_mismatch_error = 0.0

        for u, v, d in self.graph.edges(data=True):
            geom = d.get("geometry")
            if not geom:
                continue

            if isinstance(geom, str):
                line = wkt.loads(geom)
            else:
                # Assuming it's already a shapely object or mapping
                from shapely.geometry import shape

                line = shape(geom)

            if not isinstance(line, LineString):
                continue

            actual_len = geod.geometry_length(line)
            length_m = d.get("length_m")

            if actual_len < 0.001:  # 1mm threshold for "zero"
                zero_length_edges.append(
                    {
                        "id": d.get("id", f"{u}->{v}"),
                        "u": u,
                        "v": v,
                        "actual_len": actual_len,
                    }
                )

            if length_m is not None:
                diff = abs(actual_len - length_m)
                if diff > 1.0:  # 1 meter threshold for mismatch
                    mismatched_length_edges.append(
                        {
                            "id": d.get("id", f"{u}->{v}"),
                            "u": u,
                            "v": v,
                            "length_m": length_m,
                            "actual_len": actual_len,
                            "diff": diff,
                        }
                    )
                total_mismatch_error += diff
                if diff > max_mismatch_error:
                    max_mismatch_error = diff

        edge_geometry = {
            "zero_length_count": len(zero_length_edges),
            "zero_length_examples": zero_length_edges[:10],
            "mismatched_length_count": len(mismatched_length_edges),
            "mismatched_length_examples": sorted(
                mismatched_length_edges, key=lambda x: x["diff"], reverse=True
            )[:10],
            "max_mismatch_meters": max_mismatch_error,
            "avg_mismatch_meters": total_mismatch_error / self.graph.number_of_edges()
            if self.graph.number_of_edges() > 0
            else 0.0,
            "status": "PASS"
            if not zero_length_edges
            and len(mismatched_length_edges) < (self.graph.number_of_edges() * 0.05)
            else "WARNING",
        }
        self.results["edge_geometry"] = edge_geometry
        return edge_geometry

    def check_statistics(self) -> Dict[str, Any]:
        """Calculate graph statistics."""
        logger.info("Running statistical checks...")

        # Node counts per source
        node_sources = {}
        for _, d in self.graph.nodes(data=True):
            src = d.get("data_source", "unknown")
            node_sources[src] = node_sources.get(src, 0) + 1

        # Edge counts per source
        edge_sources = {}
        fairway_ids = set()
        for _, _, d in self.graph.edges(data=True):
            src = d.get("data_source", "unknown")
            edge_sources[src] = edge_sources.get(src, 0) + 1
            if "fairway_id" in d and d["fairway_id"]:
                fairway_ids.add(d["fairway_id"])

        components = list(nx.connected_components(self.graph))
        components.sort(key=len, reverse=True)
        component_stats = []
        for i, comp in enumerate(components):
            if i < 10 or len(comp) > 1:
                component_stats.append(
                    {
                        "subgraph_id": i,
                        "nodes": len(comp),
                        "edges": self.graph.subgraph(comp).number_of_edges(),
                    }
                )

        # Drop-in specific counts
        dropin_node_types = {}
        for _, d in self.graph.nodes(data=True):
            f_type = d.get("feature_type")
            if f_type:
                dropin_node_types[f_type] = dropin_node_types.get(f_type, 0) + 1

        dropin_edge_types = {}
        for _, _, d in self.graph.edges(data=True):
            f_type = d.get("feature_type")
            if f_type:
                dropin_edge_types[f_type] = dropin_edge_types.get(f_type, 0) + 1

        stats = {
            "total_nodes": self.graph.number_of_nodes(),
            "total_edges": self.graph.number_of_edges(),
            "nodes_by_source": node_sources,
            "edges_by_source": edge_sources,
            "connected_components": len(components),
            "largest_component_size": len(components[0]) if components else 0,
            "subgraphs": component_stats,
            "unique_fairway_sections": len(fairway_ids),
            "dropin_node_types": dropin_node_types,
            "dropin_edge_types": dropin_edge_types,
            "dropin_keys": sorted(
                list(set(dropin_node_types.keys()) | set(dropin_edge_types.keys()))
            ),
        }
        self.results["statistics"] = stats
        return stats

    def check_border_integrity(self) -> Dict[str, Any]:
        """Check integrity of border connections."""
        logger.info("Checking border integrity...")

        border_edges = []
        for u, v, d in self.graph.edges(data=True):
            if d.get("data_source") == "BORDER":
                border_edges.append((u, v, d))

        # Check gaps
        max_gap = 0.0
        min_gap = float("inf") if border_edges else 0.0
        gaps = []

        for *_, d in border_edges:
            dist = d.get("distance_gap", 0.0)
            gaps.append(dist)
            if dist > max_gap:
                max_gap = dist
            if dist < min_gap:
                min_gap = dist

        integrity = {
            "total_connections": len(border_edges),
            "expected_connections": 14,  # Known baseline
            "status": "PASS" if len(border_edges) >= 14 else "WARNING",
            "max_gap_meters": max_gap,
            "avg_gap_meters": sum(gaps) / len(gaps) if gaps else 0.0,
            "connections": [
                {"u": u, "v": v, "gap": d.get("distance_gap")}
                for u, v, d in border_edges
            ],
        }
        self.results["border_integrity"] = integrity
        return integrity

    def check_schema_compliance(self) -> Dict[str, Any]:
        """Check if attributes comply with schema and track completeness."""
        logger.info("Checking schema compliance...")

        attr_schema = self.schema.get("attributes", {})
        node_schema = attr_schema.get("nodes", {})
        edge_schema = attr_schema.get("edges", {})

        canonical_node_attrs = set(node_schema.values()) | {
            "data_source",
            "geometry",
            "node_id",
            "countrycode",
        }
        canonical_edge_attrs = set(edge_schema.values()) | {
            "data_source",
            "geometry",
            "id",
            "bridgehead",
            "distance_gap",
            "connection_type",
        }

        node_data = (d for _, d in self.graph.nodes(data=True))
        edge_data = (d for _, _, d in self.graph.edges(data=True))

        node_result = _check_compliance_for_elements(
            node_data, canonical_node_attrs, node_schema
        )
        edge_result = _check_compliance_for_elements(
            edge_data, canonical_edge_attrs, edge_schema
        )

        compliance = {
            "nodes": {
                "non_standard_attributes_detected": list(
                    node_result["non_compliant"].keys()
                ),
                "attribute_counts": node_result["non_compliant"],
                "missing_counts": node_result["missing_counts"],
                "expected_attributes": list(canonical_node_attrs),
                "attribute_docs": node_result["attribute_docs"],
            },
            "edges": {
                "non_standard_attributes_detected": list(
                    edge_result["non_compliant"].keys()
                ),
                "attribute_counts": edge_result["non_compliant"],
                "missing_counts": edge_result["missing_counts"],
                "expected_attributes": list(canonical_edge_attrs),
                "attribute_docs": edge_result["attribute_docs"],
            },
        }
        self.results["schema_compliance"] = compliance
        return compliance

    def check_critical_connections(self) -> Dict[str, Any]:
        """Check specific critical connections known to be problematic."""
        logger.info("Checking critical connections...")

        checks = []
        lobith_found = False
        for u, v, d in self.graph.edges(data=True):
            if d.get("data_source") == "BORDER":
                if "22638200" in u or "22638200" in v:
                    lobith_found = True
                    checks.append(
                        {
                            "name": "Lobith Connection",
                            "status": "PASS",
                            "details": f"{u} <-> {v}",
                        }
                    )
                    break

        if not lobith_found:
            checks.append(
                {
                    "name": "Lobith Connection",
                    "status": "WARNING",
                    "details": "FIS_22638200 not found in border connections",
                }
            )

        self.results["critical_connections"] = {"checks": checks}
        return {"checks": checks}

    def check_dropins(self) -> Dict[str, Any]:
        """Check the presence and health of drop-in features (locks, bridges)."""
        logger.info("Checking drop-in schematization health...")

        found_locks = any(
            d.get("feature_type") == "lock" or d.get("structure_type") == "lock"
            for _, d in self.graph.nodes(data=True)
        ) or any(
            d.get("structure_type") == "lock" for _, _, d in self.graph.edges(data=True)
        )
        found_bridges = any(
            d.get("feature_type") == "bridge" or d.get("structure_type") == "bridge"
            for _, d in self.graph.nodes(data=True)
        ) or any(
            d.get("structure_type") == "bridge"
            for _, _, d in self.graph.edges(data=True)
        )
        found_openings = any(
            d.get("feature_type") == "bridge_opening"
            or d.get("node_type") in ("opening_start", "opening_end")
            for _, d in self.graph.nodes(data=True)
        )
        found_chambers = any(
            d.get("feature_type") == "chamber"
            or d.get("node_type") in ("chamber_start", "chamber_end")
            for _, d in self.graph.nodes(data=True)
        )

        # Count splicing artifacts (legacy is_splice flag or Stage 5 spliced segment types)
        stage5_segment_types = {
            "chamber_route",
            "chamber_approach",
            "chamber_exit",
            "lock_passage",
            "bridge_passage",
            "bridge_approach",
            "bridge_exit",
            "approach_or_exit",
        }
        splices = sum(
            1
            for _, _, d in self.graph.edges(data=True)
            if d.get("is_splice") or d.get("segment_type") in stage5_segment_types
        )

        dropins_health = {
            "locks_present": found_locks,
            "bridges_present": found_bridges,
            "openings_present": found_openings,
            "chambers_present": found_chambers,
            "total_splices": splices,
            "status": "PASS"
            if (found_locks or found_bridges) and splices > 0
            else "WARNING",
        }
        self.results["dropins"] = dropins_health
        return dropins_health

    def check_harbours(self) -> Dict[str, Any]:
        """Check that harbours hang beside the fairway as leaves and keep it connected.

        - Each harbour node is a leaf with a single harbour_access edge (beside the
          fairway, not a through node in it).
        - That access edge is at least HARBOUR_MIN_ACCESS_LENGTH_M long (the harbour
          node does not sit on the fairway).
        - Each harbour_*_connection node spliced into a fairway has exactly two fairway
          neighbours, so splicing did not cut the fairway (issue #210).
        - Each harbour lies in the largest connected component.
        """
        logger.info("Checking harbour topology...")

        min_len = settings.HARBOUR_MIN_ACCESS_LENGTH_M
        # The minimum is laid out in RD New, but length_m is geodesic; the RD scale
        # factor (0.9999079 at the origin) makes geodesic lengths up to ~0.02% shorter.
        min_geodesic_len = min_len * 0.999
        largest = max(nx.connected_components(self.graph), key=len, default=set())

        harbours = [
            n for n, d in self.graph.nodes(data=True) if d.get("node_type") == "harbour"
        ]
        not_leaf = []
        short_access = []
        unreachable = []
        km_out_of_range = []
        resolution_methods: Dict[str, int] = {}
        attachment_nodes = set()
        for h in harbours:
            h_data = self.graph.nodes[h]
            method = h_data.get("resolution_method", "section_id")
            resolution_methods[method] = resolution_methods.get(method, 0) + 1
            neighbours = list(self.graph.neighbors(h))
            access = [
                m
                for m in neighbours
                if self.graph[h][m].get("segment_type") == "harbour_access"
            ]
            if len(neighbours) != 1 or len(access) != 1:
                not_leaf.append({"node": h, "degree": len(neighbours)})
            for m in access:
                attachment_nodes.add(m)
                length = self.graph[h][m].get("length_m") or 0.0
                if length < min_geodesic_len:
                    short_access.append({"node": h, "attached_to": m, "length": length})
                if self._harbour_km_outside_fairway(h_data, m):
                    km_out_of_range.append(
                        {
                            "node": h,
                            "name": h_data.get("name", ""),
                            "route_km_begin": h_data.get("route_km_begin"),
                            "section_id": h_data.get("section_id", ""),
                        }
                    )
            if h not in largest:
                unreachable.append({"node": h})

        dangling = []
        for n in attachment_nodes:
            if not str(n).endswith("_connection"):
                continue
            fairway = [
                m
                for m in self.graph.neighbors(n)
                if self.graph[n][m].get("segment_type") != "harbour_access"
            ]
            if len(fairway) != 2:
                dangling.append({"node": n, "fairway_neighbours": fairway})

        discrepancies = list(self.graph.graph.get("harbour_discrepancies", []))
        failed = not_leaf or short_access or dangling or unreachable
        harbour_health = {
            "total_harbours": len(harbours),
            "attachment_nodes": len(attachment_nodes),
            "min_access_length_m": min_len,
            "not_leaf": not_leaf,
            "short_access": short_access,
            "dangling_connections": dangling,
            "unreachable": unreachable,
            "km_out_of_range": km_out_of_range,
            "resolution_methods": resolution_methods,
            "discrepancies": discrepancies,
            "status": "FAIL" if failed else "PASS",
        }
        self.results["harbours"] = harbour_health
        return harbour_health

    def _harbour_km_outside_fairway(self, h_data: Dict[str, Any], conn_node) -> bool:
        """Return True if harbour route_km_begin lies outside all attached fairway edges.

        Filters incident edges at ``conn_node`` to the harbour's ``route_id``
        when available so unrelated routes meeting at the same junction cannot
        mask an out-of-range km.
        """
        rkm = h_data.get("route_km_begin")
        if rkm is None:
            return False
        harbour_route_id = h_data.get("route_id")
        fairway_ranges = []
        for nb in self.graph.neighbors(conn_node):
            ed = self.graph[conn_node][nb]
            if ed.get("segment_type") == "harbour_access":
                continue
            edge_route_id = ed.get("route_id", ed.get("RouteId"))
            if (
                harbour_route_id
                and edge_route_id is not None
                and str(edge_route_id) != str(harbour_route_id)
            ):
                continue
            kb = ed.get("route_km_begin", ed.get("RouteKmBegin"))
            ke = ed.get("route_km_end", ed.get("RouteKmEnd"))
            if kb is not None and ke is not None:
                # Section km values can run in reverse route direction (begin > end),
                # so normalize to an ordered (min, max) interval before checking bounds.
                fairway_ranges.append(
                    (min(float(kb), float(ke)), max(float(kb), float(ke)))
                )
        if not fairway_ranges:
            return False
        in_any_range = any(
            lo - 1e-6 <= float(rkm) <= hi + 1e-6 for lo, hi in fairway_ranges
        )
        is_outside = not in_any_range
        return is_outside

    def check_edge_keys(self) -> Dict[str, Any]:
        """Check that every non-harbour edge has an edge key (fis_id or code)."""
        logger.info("Checking non-harbour edge keys...")
        from fis.ivs.assign import is_valid

        total_non_harbour = 0
        missing_keys = []
        for u, v, d in self.graph.edges(data=True):
            if (
                d.get("segment_type") == "harbour_access"
                or d.get("data_source") == "vinharbour"
            ):
                continue
            total_non_harbour += 1
            if not (is_valid(d.get("fis_id")) or is_valid(d.get("code"))):
                missing_keys.append(
                    {
                        "u": u,
                        "v": v,
                        "data_source": d.get("data_source", "unknown"),
                        "length_m": d.get("length_m"),
                    }
                )

        edge_keys_health = {
            "total_non_harbour_edges": total_non_harbour,
            "missing_key_count": len(missing_keys),
            "missing_key_examples": missing_keys[:20],
            "status": "FAIL" if missing_keys else "PASS",
        }
        self.results["edge_keys"] = edge_keys_health
        return edge_keys_health

    def check_structure_lookup(self) -> Dict[str, Any]:
        """Check that dropin structure lookup keys resolve to graph edges (excluding EURIS-NL)."""
        logger.info("Checking structure lookup resolution against graph edges...")
        required_paths = [
            pathlib.Path("output/dropins-fis-detailed/chambers.geoparquet"),
            pathlib.Path("output/dropins-fis-detailed/openings.geoparquet"),
            pathlib.Path("output/dropins-euris-detailed/edges.geoparquet"),
            pathlib.Path("output/dropins-euris-detailed/chambers.geoparquet"),
            pathlib.Path("output/dropins-euris-detailed/openings.geoparquet"),
        ]
        if not all(p.exists() for p in required_paths):
            res = {
                "status": "SKIPPED",
                "reason": "Detailed dropin parquet files not found",
            }
            self.results["structure_lookup"] = res
            return res

        from fis.ivs.assign import build_edge_structures_lookup, is_valid

        lookup = build_edge_structures_lookup()
        graph_keys = set()
        for _, _, d in self.graph.edges(data=True):
            val = d.get("fis_id") or d.get("code")
            if is_valid(val):
                graph_keys.add(str(val))

        fis_missing = []
        euris_nl_excluded = 0
        euris_foreign_missing = []

        for key in sorted(lookup.keys()):
            if key in graph_keys:
                continue
            if key.isdigit():
                fis_missing.append(key)
            elif key.startswith("NL"):
                euris_nl_excluded += 1
            else:
                euris_foreign_missing.append(key)

        res = {
            "total_lookup_keys": len(lookup),
            "fis_missing_count": len(fis_missing),
            "fis_missing_examples": fis_missing[:20],
            "euris_nl_excluded_count": euris_nl_excluded,
            "euris_foreign_missing_count": len(euris_foreign_missing),
            "euris_foreign_missing_examples": euris_foreign_missing[:20],
            "status": "FAIL" if fis_missing else "PASS",
        }
        self.results["structure_lookup"] = res
        return res

    def check_data_quality(
        self, euris_export_dir: Optional[pathlib.Path] = None
    ) -> Dict[str, Any]:
        """Check graph and optional EURIS export data quality issues (issue #240)."""
        logger.info("Checking graph and export data quality...")
        graph_issues = _inspect_graph_data_quality(self.graph)

        export_dir = (
            euris_export_dir
            if euris_export_dir is not None
            else pathlib.Path("output/euris-export")
        )
        if export_dir.exists():
            export_issues = _inspect_euris_export_quality(export_dir)
        else:
            export_issues = {
                "status": "SKIPPED",
                "reason": f"EURIS export directory not found: {export_dir}",
            }

        has_warnings = bool(
            graph_issues["missing_geometry_count"]
            or graph_issues["missing_cemt_count"]
            or graph_issues["disconnected_geometry_count"]
            or graph_issues["unrealistic_lock_count"]
            or (
                export_issues.get("status") != "SKIPPED"
                and (
                    export_issues["unrealistic_lock_count"]
                    or export_issues["berths_without_geometry_count"]
                    or export_issues["distant_sectionref_count"]
                )
            )
        )
        res = {
            "status": "WARNING" if has_warnings else "PASS",
            "graph": graph_issues,
            "euris_export": export_issues,
        }
        self.results["data_quality"] = res
        return res

    def generate_markdown_report(self) -> str:
        """Generate a Markdown report from results using Jinja2 template."""
        stats = self.results["statistics"]
        border = self.results["border_integrity"]
        schema = self.results["schema_compliance"]
        critical = self.results["critical_connections"]
        dropins = self.results.get("dropins", {})
        edge_geometry = self.results.get("edge_geometry", {})
        harbours = self.results.get("harbours", {})
        edge_keys = self.results.get("edge_keys", {})
        structure_lookup = self.results.get("structure_lookup", {})
        data_quality = self.results.get("data_quality", {})

        # Calculate sources for table
        sources = set(
            list(stats["nodes_by_source"].keys())
            + list(stats["edges_by_source"].keys())
        )

        template_dir = pathlib.Path(__file__).parent / "templates"
        env = jinja2.Environment(
            loader=jinja2.FileSystemLoader(template_dir),
            trim_blocks=True,
            lstrip_blocks=True,
        )
        template = env.get_template("validation_report.md.j2")

        return template.render(
            timestamp=datetime.now().isoformat(),
            stats=stats,
            border=border,
            schema=schema,
            critical=critical,
            dropins=dropins,
            edge_geometry=edge_geometry,
            harbours=harbours,
            edge_keys=edge_keys,
            structure_lookup=structure_lookup,
            data_quality=data_quality,
            sources=list(sources),
        )


def _is_missing_value(val: Any) -> bool:
    """Return True when a scalar attribute is None, NaN, or empty string."""
    if val is None:
        return True
    if isinstance(val, float) and val != val:
        return True
    text = str(val).strip().lower()
    is_empty = text in ("", "nan", "none", "<na>")
    return is_empty


def _node_lon_lat(attrs: Dict[str, Any]) -> tuple[float, float] | None:
    """Extract (lon, lat) from node Point geometry or x/y attributes."""
    geom = attrs.get("geometry") or attrs.get("Geometry")
    if geom is not None and not getattr(geom, "is_empty", False):
        if hasattr(geom, "x") and hasattr(geom, "y"):
            coords = (float(geom.x), float(geom.y))
            return coords
    if "x" in attrs and "y" in attrs:
        coords = (float(attrs["x"]), float(attrs["y"]))
        return coords
    return None


def _inspect_graph_data_quality(graph: nx.Graph) -> Dict[str, Any]:
    """Inspect graph edges for missing geometry, missing CEMT, endpoint gaps, and lock outliers."""
    from pyproj import Geod
    from shapely import wkt
    from shapely.geometry import LineString, shape

    geod = Geod(ellps="WGS84")
    missing_geometry: list[dict[str, Any]] = []
    missing_cemt_by_source: dict[str, int] = {}
    missing_cemt_examples: list[dict[str, Any]] = []
    disconnected_geometry: list[dict[str, Any]] = []
    unrealistic_locks: list[dict[str, Any]] = []

    skip_cemt_segments = {"border_connection", "harbour_access"}

    for u, v, d in graph.edges(data=True):
        edge_id = d.get("id") or d.get("code") or d.get("fis_id") or f"{u}->{v}"
        source = str(d.get("data_source") or "unknown")
        seg_type = str(d.get("segment_type") or "")

        geom = d.get("geometry")
        line = None
        if geom is None:
            missing_geometry.append(
                {"id": edge_id, "u": u, "v": v, "data_source": source}
            )
        else:
            line = wkt.loads(geom) if isinstance(geom, str) else shape(geom)
            if line.is_empty or not isinstance(line, LineString):
                missing_geometry.append(
                    {"id": edge_id, "u": u, "v": v, "data_source": source}
                )
                line = None

        if seg_type not in skip_cemt_segments:
            has_cemt = not _is_missing_value(
                d.get("cemt_class")
            ) or not _is_missing_value(d.get("cemt"))
            if not has_cemt:
                missing_cemt_by_source[source] = (
                    missing_cemt_by_source.get(source, 0) + 1
                )
                if len(missing_cemt_examples) < 20:
                    missing_cemt_examples.append(
                        {"id": edge_id, "u": u, "v": v, "data_source": source}
                    )

        if line is not None and len(line.coords) >= 2:
            u_pt = _node_lon_lat(graph.nodes[u])
            v_pt = _node_lon_lat(graph.nodes[v])
            if u_pt is not None and v_pt is not None:
                p0 = line.coords[0][:2]
                p1 = line.coords[-1][:2]
                _, _, d_0u = geod.inv(p0[0], p0[1], u_pt[0], u_pt[1])
                _, _, d_1v = geod.inv(p1[0], p1[1], v_pt[0], v_pt[1])
                _, _, d_0v = geod.inv(p0[0], p0[1], v_pt[0], v_pt[1])
                _, _, d_1u = geod.inv(p1[0], p1[1], u_pt[0], u_pt[1])
                gap_m = min(max(d_0u, d_1v), max(d_0v, d_1u))
                if gap_m > 10.0:
                    disconnected_geometry.append(
                        {
                            "id": edge_id,
                            "u": u,
                            "v": v,
                            "data_source": source,
                            "gap_m": gap_m,
                        }
                    )

        is_lock = d.get("structure_type") == "lock" or "chamber" in seg_type
        if is_lock:
            dim_len = d.get("dim_length") or d.get("length_m")
            if not _is_missing_value(dim_len) and float(dim_len) > 1000.0:
                unrealistic_locks.append(
                    {
                        "id": edge_id,
                        "name": d.get("name", ""),
                        "length_m": float(dim_len),
                        "data_source": source,
                    }
                )

    disconnected_geometry.sort(key=lambda x: x["gap_m"], reverse=True)
    result = {
        "missing_geometry_count": len(missing_geometry),
        "missing_geometry_examples": missing_geometry[:20],
        "missing_cemt_count": sum(missing_cemt_by_source.values()),
        "missing_cemt_by_source": missing_cemt_by_source,
        "missing_cemt_examples": missing_cemt_examples,
        "disconnected_geometry_count": len(disconnected_geometry),
        "disconnected_geometry_examples": disconnected_geometry[:20],
        "unrealistic_lock_count": len(unrealistic_locks),
        "unrealistic_lock_examples": unrealistic_locks[:20],
    }
    return result


def _load_euris_dataset(export_dir: pathlib.Path, prefix: str):
    """Load latest per-country EURIS GeoJSON files for a dataset prefix."""
    import geopandas as gpd
    import pandas as pd
    from .euris import _latest_paths_by_country

    paths = _latest_paths_by_country(
        list(export_dir.glob(f"{prefix}_*.geojson")), prefix=prefix
    )
    if not paths:
        return gpd.GeoDataFrame()
    gdfs = [gpd.read_file(p) for p in paths]
    combined = gpd.GeoDataFrame(pd.concat(gdfs, ignore_index=True))
    return combined


def _inspect_euris_export_quality(export_dir: pathlib.Path) -> Dict[str, Any]:
    """Inspect raw EURIS GeoJSON exports for Orchamps-style lock outliers, null berths, and distant sectionrefs."""
    import pandas as pd

    chambers = _load_euris_dataset(export_dir, "LockChamber")
    unrealistic_locks: list[dict[str, Any]] = []
    if not chambers.empty:
        len_cols = [c for c in ("mlengthcm", "avl_length") if c in chambers.columns]
        for idx, row in chambers.iterrows():
            for col in len_cols:
                val = pd.to_numeric(row.get(col), errors="coerce")
                if pd.notna(val) and (val == 999999 or val / 100.0 > 1000.0):
                    unrealistic_locks.append(
                        {
                            "objectcode": row.get("objectcode", ""),
                            "objectname": row.get("objectname", ""),
                            "field": col,
                            "length_m": float(val / 100.0),
                        }
                    )
                    break

    berths = _load_euris_dataset(export_dir, "Berth")
    berths_no_geom_count = 0
    if not berths.empty:
        invalid_mask = berths.geometry.isna() | berths.geometry.is_empty
        berths_no_geom_count = int(invalid_mask.sum())

    sections = _load_euris_dataset(export_dir, "FairwaySection")
    terminals = _load_euris_dataset(export_dir, "Terminal")
    distant_refs: list[dict[str, Any]] = []
    if not sections.empty and "code" in sections.columns:
        sections_proj = sections.dropna(subset=["code"]).to_crs("EPSG:3035")
        sections_proj = sections_proj[~sections_proj.geometry.isna()].drop_duplicates(
            "code"
        )
        section_geom_map = sections_proj.set_index("code").geometry.to_dict()

        for kind, gdf in [("Terminal", terminals), ("Berth", berths)]:
            if gdf.empty or "sectionref" not in gdf.columns:
                continue
            valid = gdf[~gdf.geometry.isna() & ~gdf.geometry.is_empty].dropna(
                subset=["sectionref"]
            )
            if valid.empty:
                continue
            valid_proj = valid.to_crs("EPSG:3035")
            for _, row in valid_proj.iterrows():
                ref = row["sectionref"]
                sec_geom = section_geom_map.get(ref)
                if sec_geom is None:
                    continue
                dist_m = float(row.geometry.distance(sec_geom))
                if dist_m > 1000.0:
                    distant_refs.append(
                        {
                            "kind": kind,
                            "name": row.get("objectname")
                            or row.get("objectcode")
                            or "",
                            "sectionref": ref,
                            "distance_m": dist_m,
                        }
                    )

    distant_refs.sort(key=lambda x: x["distance_m"], reverse=True)
    result = {
        "status": "OK",
        "unrealistic_lock_count": len(unrealistic_locks),
        "unrealistic_lock_examples": unrealistic_locks[:20],
        "berths_without_geometry_count": berths_no_geom_count,
        "berths_total_count": int(len(berths)) if not berths.empty else 0,
        "distant_sectionref_count": len(distant_refs),
        "distant_sectionref_examples": distant_refs[:20],
    }
    return result
