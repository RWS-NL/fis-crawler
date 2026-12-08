"""Tests for Stage 4 bridge domain detection and Stage 5 domain-based splicing (#168)."""

import geopandas as gpd
import networkx as nx
import pandas as pd
from shapely.geometry import LineString, Point

from fis.dropins.core import build_integrated_dropins_graph
from fis.dropins.integrate import integrate_complexes


def _parallel_network_graph() -> nx.Graph:
    """Build a 2-arm parallel network between ENTRY and EXIT with outer approaches."""
    G = nx.Graph()
    coords = {
        "PRE": (5.00, 52.00),
        "ENTRY": (5.01, 52.00),
        "A1": (5.015, 52.002),
        "A2": (5.015, 51.998),
        "EXIT": (5.02, 52.00),
        "POST": (5.03, 52.00),
    }
    for nid, (x, y) in coords.items():
        G.add_node(
            nid,
            id=nid,
            node_id=nid,
            node_type="junction",
            feature_type="node",
            geometry=Point(x, y),
            geometry_wkt=Point(x, y).wkt,
        )

    edges = [
        ("PRE", "ENTRY", "sec_pre"),
        ("ENTRY", "A1", "sec_arm1_in"),
        ("A1", "EXIT", "sec_arm1_out"),
        ("ENTRY", "A2", "sec_arm2_in"),
        ("A2", "EXIT", "sec_arm2_out"),
        ("EXIT", "POST", "sec_post"),
    ]
    for u, v, sid in edges:
        geom = LineString([coords[u], coords[v]])
        G.add_edge(
            u,
            v,
            id=sid,
            fis_id=sid,
            cemt_class="Va",
            geometry=geom,
            geometry_wkt=geom.wkt,
        )
    return G


def test_bridge_domain_detection_and_detailed_splicing(tmp_path):
    G = _parallel_network_graph()
    sections = gpd.GeoDataFrame(
        [
            {
                "id": d["fis_id"],
                "name": d["fis_id"],
                "fairway_id": "1",
                "start_junction_id": u,
                "end_junction_id": v,
                "dim_structural_length": 500.0,
                "geometry": d["geometry"],
            }
            for u, v, d in G.edges(data=True)
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    data = {
        "fairways": gpd.GeoDataFrame(
            columns=["id", "name", "geometry"], crs="EPSG:4326"
        ),
        "sections": sections,
        "bridges": gpd.GeoDataFrame(
            [
                {
                    "id": 900,
                    "name": "Parallel Bridge",
                    "section_id": None,
                    "geometry": Point(5.015, 52.00),
                }
            ],
            geometry="geometry",
            crs="EPSG:4326",
        ),
        "disk_bridges": gpd.GeoDataFrame(columns=["id", "geometry"], crs="EPSG:4326"),
        "locks": gpd.GeoDataFrame(columns=["id", "geometry"], crs="EPSG:4326"),
        "chambers": gpd.GeoDataFrame(
            columns=["id", "parent_id", "geometry"], crs="EPSG:4326"
        ),
        "subchambers": gpd.GeoDataFrame(
            columns=["id", "parent_id", "geometry"], crs="EPSG:4326"
        ),
        "berths": gpd.GeoDataFrame(columns=["id", "name", "geometry"], crs="EPSG:4326"),
        "disk_locks": gpd.GeoDataFrame(columns=["id", "geometry"], crs="EPSG:4326"),
        "disk_chambers": gpd.GeoDataFrame(columns=["id", "geometry"], crs="EPSG:4326"),
        "disk_berths": gpd.GeoDataFrame(columns=["id", "geometry"], crs="EPSG:4326"),
    }
    admin_bridges = [
        {
            "id": "900",
            "name": "Parallel Bridge",
            "geometry": Point(5.015, 52.00).wkt,
            "openings": [
                {
                    "id": "9001",
                    "name": "Opening North",
                    "dim_gate_width": 14.0,
                    "dim_height": 6.5,
                    "geometry": Point(5.015, 52.002).wkt,
                },
                {
                    "id": "9002",
                    "name": "Opening South",
                    "dim_gate_width": 12.0,
                    "dim_height": 6.0,
                    "geometry": Point(5.015, 51.998).wkt,
                },
            ],
        }
    ]

    integrated = integrate_complexes([], admin_bridges, data, base_graph=G)
    bridge = integrated["bridges"][0]
    assert "domain" in bridge
    assert {bridge["domain"]["entry_node"], bridge["domain"]["exit_node"]} == {
        "ENTRY",
        "EXIT",
    }

    out_dir = tmp_path / "detailed"
    build_integrated_dropins_graph(
        [],
        integrated["bridges"],
        [],
        [],
        sections,
        pd.DataFrame(),
        out_dir,
        mode="detailed",
        include_harbours=False,
        base_graph=G,
    )

    edges_gdf = gpd.read_parquet(out_dir / "edges.geoparquet")
    nodes_gdf = gpd.read_parquet(out_dir / "nodes.geoparquet")

    # No synthetic bridge split/merge nodes
    assert "bridge_900_split" not in set(nodes_gdf["id"])
    assert "bridge_900_merge" not in set(nodes_gdf["id"])
    # Orphaned interior nodes A1, A2 removed
    assert "A1" not in set(nodes_gdf["id"])
    assert "A2" not in set(nodes_gdf["id"])
    # Both openings connect directly to ENTRY and EXIT
    passages = edges_gdf[edges_gdf["segment_type"] == "bridge_passage"]
    assert len(passages) == 2
    # Outer edges preserved with enriched attribute
    pre_edges = edges_gdf[edges_gdf["fis_id"] == "sec_pre"]
    assert len(pre_edges) == 1
    assert pre_edges.iloc[0]["cemt_class"] == "Va"


def test_overlapping_lock_and_bridge_domains_and_simplified_mode(tmp_path):
    G = _parallel_network_graph()
    sections = gpd.GeoDataFrame(
        [
            {
                "id": d["fis_id"],
                "name": d["fis_id"],
                "fairway_id": "1",
                "start_junction_id": u,
                "end_junction_id": v,
                "dim_structural_length": 500.0,
                "geometry": d["geometry"],
            }
            for u, v, d in G.edges(data=True)
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )

    shared_domain = {
        "lock_complex_id": "100",
        "entry_node": "ENTRY",
        "exit_node": "EXIT",
        "split_nodes": ["ENTRY"],
        "merge_nodes": ["EXIT"],
        "boundary_nodes": ["ENTRY", "EXIT"],
        "internal_nodes": ["ENTRY", "A1", "A2", "EXIT"],
        "internal_edges": [
            ["A1", "ENTRY"],
            ["A1", "EXIT"],
            ["A2", "ENTRY"],
            ["A2", "EXIT"],
        ],
        "seed_edges": [["A1", "ENTRY"]],
        "source": "traversal",
    }
    lock_complexes = [
        {
            "id": "100",
            "name": "Lock 100",
            "geometry": Point(5.015, 52.002).wkt,
            "domain": dict(shared_domain),
            "locks": [
                {
                    "id": "1001",
                    "chambers": [
                        {
                            "id": "10011",
                            "dim_usable_length": 140.0,
                            "dim_gate_width": 16.0,
                            "geometry": Point(5.015, 52.002).buffer(0.0004).wkt,
                        }
                    ],
                }
            ],
            "sections": [],
        },
        {
            "id": "101",
            "name": "Lock 101",
            "geometry": Point(5.015, 51.998).wkt,
            "domain": dict(shared_domain),
            "locks": [
                {
                    "id": "1011",
                    "chambers": [
                        {
                            "id": "10111",
                            "dim_usable_length": 200.0,
                            "dim_gate_width": 24.0,
                            "geometry": Point(5.015, 51.998).buffer(0.0004).wkt,
                        }
                    ],
                }
            ],
            "sections": [],
        },
    ]
    bridge_complexes = [
        {
            "id": "200",
            "name": "Standalone Bridge in Same Domain",
            "geometry": Point(5.015, 52.00).wkt,
            "domain": {
                **shared_domain,
                "lock_complex_id": "200",
            },
            "openings": [
                {
                    "id": "2001",
                    "dim_gate_width": 12.0,
                    "dim_height": 7.0,
                    "geometry": Point(5.012, 52.00).wkt,
                }
            ],
            "sections": [],
        }
    ]

    out_dir = tmp_path / "simplified"
    build_integrated_dropins_graph(
        lock_complexes,
        bridge_complexes,
        [],
        [],
        sections,
        pd.DataFrame(),
        out_dir,
        mode="simplified",
        include_harbours=False,
        base_graph=G,
    )

    edges_gdf = gpd.read_parquet(out_dir / "edges.geoparquet")
    # Internal arms removed; aggregated simplified edge connects ENTRY and EXIT directly
    lock_passages = edges_gdf[edges_gdf["segment_type"] == "lock_passage"]
    assert len(lock_passages) == 1
    assert {
        lock_passages.iloc[0]["source_node"],
        lock_passages.iloc[0]["target_node"],
    } == {
        "ENTRY",
        "EXIT",
    }
    assert lock_passages.iloc[0]["dim_usable_length"] == 200.0
    assert lock_passages.iloc[0]["dim_gate_width"] == 24.0
