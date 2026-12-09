import pathlib
import pickle

import geopandas as gpd
import networkx as nx
import pandas as pd
import pytest

from fis.dropins.core import build_integrated_dropins_graph
from fis.dropins.io import load_dropins_with_spatial_matching

_FULL_SIMPLIFIED_CANDIDATES = (
    pathlib.Path("output/dropins-schematization-simplified/graph.pickle"),
    pathlib.Path("output/dropins-fis-simplified-stage5/graph.pickle"),
)

SIMPLIFIED_14_CASES = [
    ("volkeraksluizen", "FIS_8860743", "FIS_8866727"),
    ("krammersluizen", "FIS_8864545", "FIS_8866248"),
    ("oranjesluizen", "FIS_8864384", "FIS_59275858"),
    ("ijmuiden_sluizen", "FIS_8864991", "FIS_8861863"),
    ("terneuzen_sluizen", "FIS_8867489", "FIS_8863105"),
    ("lorentzsluizen", "FIS_8864239", "FIS_8860933"),
    ("sluis_weurt", "FIS_8864666", "FIS_8865102"),
    ("sluis_eefde", "FIS_8860918", "FIS_30986757"),
    ("sluis_born", "FIS_8868208", "FIS_8867148"),
    ("sluis_maasbracht", "FIS_8861292", "FIS_8862583"),
    ("sluis_heel", "FIS_8864929", "FIS_8865890"),
    ("sluis_grave", "FIS_8861448", "FIS_8865198"),
    ("kreekraksluizen", "FIS_8861380", "FIS_8867425"),
    ("sluis_linne", "FIS_8864929", "FIS_8861324"),
]


def _find_full_simplified_pickle() -> pathlib.Path | None:
    for path in _FULL_SIMPLIFIED_CANDIDATES:
        if path.exists():
            return path
    return None


@pytest.fixture
def simplified_graph(tmp_path):
    """
    Generate a simplified undirected graph from the test data subset.
    """
    export_dir = pathlib.Path("tests/data/fis-export")
    disk_dir = pathlib.Path("tests/data/disk-export")
    output_dir = tmp_path / "simplified"
    output_dir.mkdir()

    if not export_dir.exists():
        pytest.skip("Test data subset not found")

    (
        lock_complexes,
        bridge_complexes,
        terminals,
        berths,
        sections,
        openings,
    ) = load_dropins_with_spatial_matching(export_dir, disk_dir)

    build_integrated_dropins_graph(
        lock_complexes,
        bridge_complexes,
        terminals,
        berths,
        sections,
        openings,
        output_dir=output_dir,
        mode="simplified",
    )

    edges = gpd.read_parquet(output_dir / "edges.geoparquet")
    with open(output_dir / "graph.pickle", "rb") as f:
        G = pickle.load(f)
    assert not G.is_directed(), "Expected undirected graph in simplified mode"
    return G, edges


@pytest.fixture(scope="module")
def stage5_simplified_graph() -> nx.Graph:
    """Load the full Stage 5 simplified undirected graph if generated."""
    pickle_path = _find_full_simplified_pickle()
    if pickle_path is None:
        pytest.skip(
            "Requires full Stage 5 simplified graph in output/dropins-schematization-simplified/graph.pickle"
        )
    with open(pickle_path, "rb") as f:
        G = pickle.load(f)
    assert not G.is_directed(), "Expected undirected graph in Stage 5 simplified mode"
    return G


@pytest.fixture(scope="module")
def stage5_simplified_largest_component(stage5_simplified_graph: nx.Graph) -> set:
    """Return the largest connected component of the Stage 5 simplified graph."""
    largest = max(nx.connected_components(stage5_simplified_graph), key=len)
    return largest


def test_simplified_bridge_attributes(simplified_graph):
    """
    Verify that standalone bridges are simplified and have aggregated attributes.
    """
    _, edges = simplified_graph

    bridge_passages = edges[edges["segment_type"] == "bridge_passage"]
    assert len(bridge_passages) > 0, "No bridge passages found in simplified graph"

    for _, edge in bridge_passages.iterrows():
        assert edge.structure_type == "bridge"
        assert pd.notna(edge.structure_id)
        assert "dim_width" in edge or "dim_height" in edge
        assert pd.notna(edge.constituent_ids)


def test_simplified_lock_topology(simplified_graph):
    """
    Verify that locks are collapsed to single passage edges in simplified mode.
    """
    G, edges = simplified_graph

    lock_passages = edges[edges["segment_type"] == "lock_passage"]
    assert len(lock_passages) > 0, "No lock passages found in simplified graph"

    for _, edge in lock_passages.iterrows():
        assert edge.structure_type == "lock"
        assert pd.notna(edge.structure_id)

    for node in G.nodes:
        if not isinstance(node, str):
            continue
        assert not node.startswith("chamber_"), (
            f"Micro-node {node} should not exist in simplified mode"
        )
        assert not node.startswith("opening_"), (
            f"Micro-node {node} should not exist in simplified mode"
        )


def test_simplified_connectivity(simplified_graph):
    """
    Ensure the network remains connected through simplified passages.
    """
    G, edges = simplified_graph

    lock_passages = edges[edges["segment_type"] == "lock_passage"]
    sample_lock = lock_passages.iloc[0]

    assert nx.has_path(G, sample_lock.source_node, sample_lock.target_node)
    path = nx.shortest_path(G, sample_lock.source_node, sample_lock.target_node)
    assert len(path) == 2


def test_stage5_simplified_no_micro_nodes(stage5_simplified_graph: nx.Graph):
    """Verify the full Stage 5 simplified graph contains no chamber or opening micro-nodes."""
    for node in stage5_simplified_graph.nodes:
        if not isinstance(node, str):
            continue
        assert not node.startswith("chamber_"), (
            f"Micro-node {node} should not exist in Stage 5 simplified mode"
        )
        assert not node.startswith("opening_"), (
            f"Micro-node {node} should not exist in Stage 5 simplified mode"
        )


@pytest.mark.parametrize(
    "name,entry_node,exit_node",
    SIMPLIFIED_14_CASES,
    ids=[c[0] for c in SIMPLIFIED_14_CASES],
)
def test_14_complexes_simplified_undirected_routes(
    stage5_simplified_graph: nx.Graph,
    stage5_simplified_largest_component: set,
    name: str,
    entry_node: str,
    exit_node: str,
):
    """Verify all 14 reference complexes collapse to direct undirected edges in the main network."""
    G = stage5_simplified_graph

    assert entry_node in G, f"{name}: entry_node {entry_node} missing"
    assert exit_node in G, f"{name}: exit_node {exit_node} missing"
    assert entry_node in stage5_simplified_largest_component, (
        f"{name}: entry_node {entry_node} is outside the largest connected component"
    )
    assert exit_node in stage5_simplified_largest_component, (
        f"{name}: exit_node {exit_node} is outside the largest connected component"
    )
    assert nx.has_path(G, entry_node, exit_node), (
        f"{name}: no undirected path between {entry_node} and {exit_node}"
    )

    path = nx.shortest_path(G, entry_node, exit_node)
    lock_edges = [
        G[u][v]
        for u, v in zip(path[:-1], path[1:])
        if G[u][v].get("structure_type") == "lock"
    ]
    assert lock_edges, (
        f"{name}: expected at least one simplified lock edge on path {path}"
    )
    assert all(e.get("segment_type") == "lock_passage" for e in lock_edges), (
        f"{name}: expected simplified lock_passage edges, got {[e.get('segment_type') for e in lock_edges]}"
    )
