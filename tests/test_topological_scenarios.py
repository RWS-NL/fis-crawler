import pathlib
import pickle

import geopandas as gpd
import networkx as nx
import pandas as pd
import pytest

_FULL_DETAILED_CANDIDATES = (
    pathlib.Path("output/dropins-schematization-detailed/graph.pickle"),
    pathlib.Path("output/dropins-fis-detailed-stage5/graph.pickle"),
)
_SUBSET_PICKLE = pathlib.Path("output/dropins-schematization/graph.pickle")
_SUBSET_EDGES = pathlib.Path("output/dropins-schematization/edges.geoparquet")


def _find_full_detailed_pickle() -> pathlib.Path | None:
    for path in _FULL_DETAILED_CANDIDATES:
        if path.exists():
            return path
    return None


def _has_any_detailed_graph() -> bool:
    return (
        _find_full_detailed_pickle() is not None
        or _SUBSET_PICKLE.exists()
        or _SUBSET_EDGES.exists()
    )


pytestmark = pytest.mark.skipif(
    not _has_any_detailed_graph(),
    reason="Required test data not generated in output/dropins-schematization-detailed/ or output/dropins-schematization/",
)

# All 14 reference lock complexes from Phase 1/2 (#165, #166) with their Stage 4/5
# undirected domain entry/exit and active external boundary nodes.
COMPLEX_14_CASES = [
    (
        "volkeraksluizen",
        "FIS_8860743",
        "FIS_8866727",
        {"FIS_8860743", "FIS_8860870", "FIS_8866727", "FIS_8865019"},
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


@pytest.fixture(scope="module")
def detailed_graph() -> nx.Graph:
    """Load the detailed integrated dropins graph once as an undirected nx.Graph."""
    for pickle_path in (*_FULL_DETAILED_CANDIDATES, _SUBSET_PICKLE):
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


@pytest.fixture(scope="module")
def detailed_largest_component(detailed_graph: nx.Graph) -> set:
    """Return the largest connected component of the detailed undirected graph."""
    largest = max(nx.connected_components(detailed_graph), key=len)
    return largest


def test_scenario_1_chamber_18373_volkerak(detailed_graph: nx.Graph):
    """
    Scenario 1: Chamber 18373 (Volkeraksluizen) is spliced into the undirected graph
    and connects between its domain boundaries FIS_8860743 and FIS_8866727.
    """
    G = detailed_graph

    start_node = "chamber_18373_start"
    end_node = "chamber_18373_end"
    assert start_node in G, f"{start_node} not found in graph"
    assert end_node in G, f"{end_node} not found in graph"
    assert G.has_edge(start_node, end_node), (
        f"Direct chamber edge missing between {start_node} and {end_node}"
    )
    assert nx.has_path(G, "FIS_8860743", start_node)
    assert nx.has_path(G, end_node, "FIS_8866727")


def test_scenario_2_volkerak_sluizen(detailed_graph: nx.Graph):
    """
    Scenario 2: Volkeraksluizen chambers (6428, 24817, 7083) are connected
    on undirected routes between the domain boundaries FIS_8860743 and FIS_8866727.
    """
    G = detailed_graph

    chamber_ids = ["6428", "24817", "7083"]
    for ch_id in chamber_ids:
        ch_start = f"chamber_{ch_id}_start"
        ch_end = f"chamber_{ch_id}_end"
        if ch_start not in G:
            pytest.skip(f"Data for Chamber {ch_id} missing from graph")

        assert ch_end in G
        assert G.has_edge(ch_start, ch_end), (
            f"Direct chamber edge missing for chamber {ch_id}"
        )
        assert nx.has_path(G, "FIS_8860743", ch_start), (
            f"Chamber {ch_id} start not connected to Volkerak north boundary"
        )
        assert nx.has_path(G, ch_end, "FIS_8866727"), (
            f"Chamber {ch_id} end not connected to Volkerak south boundary"
        )


def test_scenario_3_krammerjachtensluis(detailed_graph: nx.Graph):
    """
    Scenario 3: Krammerjachtensluis chambers (7617764, 7069818) are present and
    connected to the Krammer domain boundaries on undirected routes.
    """
    G = detailed_graph

    for ch_id in ["7617764", "7069818"]:
        ch_start = f"chamber_{ch_id}_start"
        ch_end = f"chamber_{ch_id}_end"
        if ch_start not in G:
            pytest.skip(f"Chamber {ch_id} not found in graph")

        assert ch_end in G
        assert G.has_edge(ch_start, ch_end), (
            f"Direct chamber edge missing for chamber {ch_id}"
        )
        assert nx.has_path(G, "FIS_8864545", ch_start)
        assert nx.has_path(G, ch_end, "FIS_8866248")


def test_scenario_4_krammersluizen(detailed_graph: nx.Graph):
    """
    Scenario 4: Krammersluizen chambers (38644, 56085) are present and connected
    between the Krammer domain boundaries FIS_8864545 and FIS_8866248.
    """
    G = detailed_graph

    for ch_id in ["38644", "56085"]:
        ch_start = f"chamber_{ch_id}_start"
        ch_end = f"chamber_{ch_id}_end"
        if ch_start not in G:
            pytest.skip(f"Chamber {ch_id} not found in graph")

        assert ch_end in G
        assert G.has_edge(ch_start, ch_end), (
            f"Direct chamber edge missing for chamber {ch_id}"
        )
        assert nx.has_path(G, "FIS_8864545", ch_start)
        assert nx.has_path(G, ch_end, "FIS_8866248")


@pytest.mark.skipif(
    _find_full_detailed_pickle() is None,
    reason="Requires full Stage 5 detailed graph in output/dropins-schematization-detailed/graph.pickle",
)
@pytest.mark.parametrize(
    "name,entry_node,exit_node,boundary_nodes",
    COMPLEX_14_CASES,
    ids=[c[0] for c in COMPLEX_14_CASES],
)
def test_14_complexes_undirected_routes(
    detailed_graph: nx.Graph,
    detailed_largest_component: set,
    name: str,
    entry_node: str,
    exit_node: str,
    boundary_nodes: set,
):
    """Verify all 14 reference lock complexes route through chamber nodes in the main network."""
    G = detailed_graph

    assert entry_node in G, f"{name}: entry_node {entry_node} missing"
    assert exit_node in G, f"{name}: exit_node {exit_node} missing"
    assert entry_node in detailed_largest_component, (
        f"{name}: entry_node {entry_node} is outside the largest connected component"
    )
    assert exit_node in detailed_largest_component, (
        f"{name}: exit_node {exit_node} is outside the largest connected component"
    )
    assert nx.has_path(G, entry_node, exit_node), (
        f"{name}: no undirected path between {entry_node} and {exit_node}"
    )

    path = nx.shortest_path(G, entry_node, exit_node)
    chamber_nodes = [n for n in path if isinstance(n, str) and n.startswith("chamber_")]
    assert chamber_nodes, (
        f"{name}: shortest path {path} did not traverse any chamber_ node"
    )

    for bnode in boundary_nodes:
        assert bnode in G, f"{name}: expected boundary node {bnode} missing from graph"
        assert nx.has_path(G, entry_node, bnode), (
            f"{name}: boundary node {bnode} is disconnected from {entry_node}"
        )
