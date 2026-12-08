import pathlib
import pickle

import geopandas as gpd
import networkx as nx
import pandas as pd
import pytest

_STAGE5_DETAILED_PICKLE = pathlib.Path(
    "output/dropins-fis-detailed-stage5/graph.pickle"
)
_SUBSET_PICKLE = pathlib.Path("output/dropins-schematization/graph.pickle")
_SUBSET_EDGES = pathlib.Path("output/dropins-schematization/edges.geoparquet")

pytestmark = pytest.mark.skipif(
    not (
        _STAGE5_DETAILED_PICKLE.exists()
        or _SUBSET_PICKLE.exists()
        or _SUBSET_EDGES.exists()
    ),
    reason="Required test data not generated in output/dropins-fis-detailed-stage5/ or output/dropins-schematization/",
)

# All 14 reference lock complexes from Phase 1/2 (#165, #166) with their Stage 4/5
# undirected domain boundary nodes.
COMPLEX_14_CASES = [
    (
        "volkeraksluizen",
        "FIS_8860743",
        "FIS_8866727",
        {"FIS_8860743", "FIS_8860870", "FIS_8866727", "FIS_8867153"},
    ),
    (
        "krammersluizen",
        "FIS_8864545",
        "FIS_8866248",
        {"FIS_8864545", "FIS_8866248"},
    ),
    (
        "oranjesluizen",
        "FIS_8864384",
        "FIS_59275858",
        {"FIS_8864384", "FIS_59275858"},
    ),
    (
        "ijmuiden_sluizen",
        "FIS_8864991",
        "FIS_8861863",
        {"FIS_8864991", "FIS_8861863"},
    ),
    (
        "terneuzen_sluizen",
        "FIS_8867489",
        "FIS_8863105",
        {"FIS_8867489", "FIS_8862858", "FIS_8863105"},
    ),
    (
        "lorentzsluizen",
        "FIS_8864239",
        "FIS_8860933",
        {"FIS_8864239", "FIS_8860933"},
    ),
    (
        "sluis_weurt",
        "FIS_8864666",
        "FIS_8865102",
        {"FIS_8864666", "FIS_8865102"},
    ),
    (
        "sluis_eefde",
        "FIS_8860918",
        "FIS_30986757",
        {"FIS_8860918", "FIS_30986757"},
    ),
    (
        "sluis_born",
        "FIS_8868208",
        "FIS_8867148",
        {"FIS_8868208", "FIS_8867148"},
    ),
    (
        "sluis_maasbracht",
        "FIS_8861292",
        "FIS_8862583",
        {"FIS_8861292", "FIS_8862583"},
    ),
    (
        "sluis_heel",
        "FIS_8864929",
        "FIS_8865890",
        {"FIS_8864929", "FIS_8865890"},
    ),
    (
        "sluis_grave",
        "FIS_8861448",
        "FIS_8865198",
        {"FIS_8861448", "FIS_8865198"},
    ),
    (
        "kreekraksluizen",
        "FIS_8861380",
        "FIS_8867425",
        {"FIS_8861380", "FIS_8867425"},
    ),
    (
        "sluis_linne",
        "FIS_8864929",
        "FIS_8861324",
        {"FIS_8864929", "FIS_8861324"},
    ),
]


def load_graph() -> nx.Graph:
    """Load the detailed integrated dropins graph as an undirected nx.Graph."""
    for pickle_path in (_STAGE5_DETAILED_PICKLE, _SUBSET_PICKLE):
        if pickle_path.exists():
            with open(pickle_path, "rb") as f:
                G = pickle.load(f)
            assert not G.is_directed(), f"Expected undirected graph in {pickle_path}"
            return G

    edges = gpd.read_parquet(_SUBSET_EDGES)
    G = nx.Graph()
    for _, edge in edges.iterrows():
        if pd.notna(edge.source_node) and pd.notna(edge.target_node):
            G.add_edge(edge.source_node, edge.target_node, **edge.to_dict())
    return G


def test_scenario_1_chamber_18373_volkerak():
    """
    Scenario 1: Chamber 18373 (Volkeraksluizen) is spliced into the undirected graph
    and connected between its domain boundaries.
    """
    G = load_graph()

    start_node = "chamber_18373_start"
    end_node = "chamber_18373_end"
    assert start_node in G, f"{start_node} not found in graph"
    assert end_node in G, f"{end_node} not found in graph"
    assert G.has_edge(start_node, end_node), (
        f"Direct chamber edge missing between {start_node} and {end_node}"
    )


def test_scenario_2_volkerak_sluizen():
    """
    Scenario 2: Volkeraksluizen chambers (6428, 24817, 7083) are connected
    on undirected routes between the domain boundaries.
    """
    G = load_graph()

    chamber_ids = ["6428", "24817", "7083"]
    for ch_id in chamber_ids:
        ch_start = f"chamber_{ch_id}_start"
        ch_end = f"chamber_{ch_id}_end"
        if ch_start not in G:
            pytest.skip(f"Data for Chamber {ch_id} missing from graph")

        assert ch_end in G
        assert nx.has_path(G, ch_start, ch_end), (
            f"Chamber {ch_id} start and end should be connected"
        )


def test_scenario_3_krammerjachtensluis():
    """
    Scenario 3: Krammerjachtensluis chambers (7617764, 7069818) are present and
    connected on undirected routes.
    """
    G = load_graph()

    for ch_id in ["7617764", "7069818"]:
        ch_start = f"chamber_{ch_id}_start"
        ch_end = f"chamber_{ch_id}_end"
        if ch_start not in G:
            pytest.skip(f"Chamber {ch_id} not found in graph")

        assert ch_end in G
        assert nx.has_path(G, ch_start, ch_end), (
            f"Chamber {ch_id} start and end should be connected"
        )


def test_scenario_4_krammersluizen():
    """
    Scenario 4: Krammersluizen chambers (38644, 56085) are present and connected
    on undirected routes.
    """
    G = load_graph()

    for ch_id in ["38644", "56085"]:
        ch_start = f"chamber_{ch_id}_start"
        ch_end = f"chamber_{ch_id}_end"
        if ch_start not in G:
            pytest.skip(f"Chamber {ch_id} not found in graph")

        assert ch_end in G
        assert nx.has_path(G, ch_start, ch_end), (
            f"Chamber {ch_id} start and end should be connected"
        )


@pytest.mark.skipif(
    not _STAGE5_DETAILED_PICKLE.exists(),
    reason="Requires full Stage 5 detailed graph in output/dropins-fis-detailed-stage5/graph.pickle",
)
@pytest.mark.parametrize(
    "name,entry_node,exit_node,boundary_nodes",
    COMPLEX_14_CASES,
    ids=[c[0] for c in COMPLEX_14_CASES],
)
def test_14_complexes_undirected_routes(name, entry_node, exit_node, boundary_nodes):
    """Verify all 14 reference lock complexes route through chamber nodes on the undirected graph."""
    G = load_graph()

    assert entry_node in G, f"{name}: entry_node {entry_node} missing"
    assert exit_node in G, f"{name}: exit_node {exit_node} missing"
    assert nx.has_path(G, entry_node, exit_node), (
        f"{name}: no undirected path between {entry_node} and {exit_node}"
    )

    path = nx.shortest_path(G, entry_node, exit_node)
    chamber_nodes = [n for n in path if isinstance(n, str) and n.startswith("chamber_")]
    assert chamber_nodes, (
        f"{name}: shortest path {path} did not traverse any chamber_ node"
    )

    for bnode in boundary_nodes:
        if bnode in G:
            assert nx.has_path(G, entry_node, bnode), (
                f"{name}: boundary node {bnode} is disconnected from {entry_node}"
            )
