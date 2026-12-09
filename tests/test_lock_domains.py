import pathlib
import pickle

import networkx as nx
import pytest
from shapely.geometry import LineString, Point

from fis.graph.domain import (
    extract_lock_complex_domain,
    load_lock_complex_overrides,
    merge_complexes_by_disk_id,
)


def _parallel_lock_graph():
    """Build a synthetic graph with a main lock arm and a parallel jachtsluis arm."""
    G = nx.Graph()
    coords = {
        "N_OUT": (5.00, 52.00),
        "ENTRY": (5.01, 52.00),
        "M_1": (5.02, 52.005),
        "J_1": (5.02, 51.995),
        "EXIT": (5.03, 52.00),
        "S_OUT": (5.04, 52.00),
    }
    for nid, (x, y) in coords.items():
        G.add_node(nid, geometry=Point(x, y))

    edges = [
        ("N_OUT", "ENTRY"),
        ("ENTRY", "M_1"),
        ("M_1", "EXIT"),
        ("ENTRY", "J_1"),
        ("J_1", "EXIT"),
        ("EXIT", "S_OUT"),
    ]
    for u, v in edges:
        G.add_edge(u, v, geometry=LineString([coords[u], coords[v]]))
    return G


def test_single_edge_lock_domain():
    G = nx.Graph()
    G.add_node("A", geometry=Point(5.0, 52.0))
    G.add_node("B", geometry=Point(5.02, 52.0))
    G.add_edge("A", "B", geometry=LineString([Point(5.0, 52.0), Point(5.02, 52.0)]))

    lock_complex = {
        "id": "100",
        "locks": [{"chambers": [{"geometry": Point(5.01, 52.0)}]}],
    }
    dom = extract_lock_complex_domain(G, lock_complex, overrides={})
    assert dom.source == "single_edge"
    assert {dom.entry_node, dom.exit_node} == {"A", "B"}
    assert dom.internal_edges == {("A", "B")}


def test_single_edge_lock_advances_past_internal_degree2_and_footprint():
    G = nx.Graph()
    # A --(500m)-- M1 --(100m, chamber)-- M2 --(500m)-- B
    coords = {
        "A": (5.000, 52.000),
        "M1": (5.007, 52.000),
        "M2": (5.0085, 52.000),
        "B": (5.0155, 52.000),
    }
    for nid, (x, y) in coords.items():
        G.add_node(nid, geometry=Point(x, y))
    G.add_edge(
        "A", "M1", geometry=LineString([coords["A"], coords["M1"]]), length_m=500.0
    )
    G.add_edge(
        "M1", "M2", geometry=LineString([coords["M1"], coords["M2"]]), length_m=100.0
    )
    G.add_edge(
        "M2", "B", geometry=LineString([coords["M2"], coords["B"]]), length_m=500.0
    )

    lock_complex = {
        "id": "101",
        "locks": [{"chambers": [{"geometry": Point(5.0077, 52.000), "length": 200.0}]}],
    }
    dom = extract_lock_complex_domain(G, lock_complex, overrides={})
    assert {dom.entry_node, dom.exit_node} == {"A", "B"}
    assert len(dom.internal_edges) == 3


def test_parallel_branches_lock_domain_traversal():
    G = _parallel_lock_graph()
    lock_complex = {
        "id": "200",
        "locks": [
            {
                "chambers": [
                    {"geometry": Point(5.015, 52.0025)},  # Main arm
                    {"geometry": Point(5.015, 51.9975)},  # Jachtsluis arm
                ]
            }
        ],
    }
    dom = extract_lock_complex_domain(G, lock_complex, overrides={})
    assert dom.source == "traversal"
    assert {dom.entry_node, dom.exit_node} == {"ENTRY", "EXIT"}
    # Both parallel arms must be enclosed inside internal_edges.
    assert ("ENTRY", "M_1") in dom.internal_edges or (
        "M_1",
        "ENTRY",
    ) in dom.internal_edges
    assert ("ENTRY", "J_1") in dom.internal_edges or (
        "J_1",
        "ENTRY",
    ) in dom.internal_edges
    assert len(dom.seed_edges) == 2


def test_multi_boundary_nodes_on_parallel_complex():
    G = nx.Graph()
    coords = {
        "W_OUT1": (5.00, 52.01),
        "W_OUT2": (5.00, 51.99),
        "W1": (5.01, 52.01),
        "W2": (5.01, 51.99),
        "W_IN1": (5.014, 52.01),
        "W_IN2": (5.014, 51.99),
        "M1": (5.02, 52.01),
        "M2": (5.02, 51.99),
        "E1": (5.03, 52.01),
        "E2": (5.03, 51.99),
        "E_OUT1": (5.04, 52.01),
        "E_OUT2": (5.04, 51.99),
        "W_FAR1": (4.98, 52.01),
        "W_FAR2": (4.98, 51.99),
        "W_FAR3": (4.96, 52.01),
        "W_FAR4": (4.96, 51.99),
        "E_FAR1": (5.06, 52.01),
        "E_FAR2": (5.06, 51.99),
        "E_FAR3": (5.08, 52.01),
        "E_FAR4": (5.08, 51.99),
    }
    for nid, (x, y) in coords.items():
        G.add_node(nid, geometry=Point(x, y))
    edges = [
        ("W_FAR3", "W_FAR1"),
        ("W_FAR1", "W_OUT1"),
        ("W_OUT1", "W1"),
        ("W_FAR4", "W_FAR2"),
        ("W_FAR2", "W_OUT2"),
        ("W_OUT2", "W2"),
        ("W1", "W2"),
        ("W1", "W_IN1"),
        ("W_IN1", "M1"),
        ("M1", "E1"),
        ("W2", "W_IN2"),
        ("W_IN2", "M2"),
        ("M2", "E2"),
        ("E1", "E2"),
        ("E1", "E_OUT1"),
        ("E_OUT1", "E_FAR1"),
        ("E_FAR1", "E_FAR3"),
        ("E2", "E_OUT2"),
        ("E_OUT2", "E_FAR2"),
        ("E_FAR2", "E_FAR4"),
    ]
    for a, b in edges:
        G.add_edge(a, b, geometry=LineString([coords[a], coords[b]]))

    lock_complex = {
        "id": "4003",
        "locks": [
            {"chambers": [{"geometry": Point(5.017, 52.01)}]},
            {"chambers": [{"geometry": Point(5.017, 51.99)}]},
        ],
    }
    dom = extract_lock_complex_domain(G, lock_complex, overrides={})
    assert dom.source == "traversal"
    assert dom.boundary_nodes == {"W1", "W2", "E1", "E2"}
    assert dom.split_nodes | dom.merge_nodes == {"W1", "W2", "E1", "E2"}


def test_lock_domain_uses_override_when_present():
    G = _parallel_lock_graph()
    lock_complex = {
        "id": "42863",
        "locks": [{"chambers": [{"geometry": Point(5.015, 52.0025)}]}],
    }
    overrides = {"42863": {"entry_node": "N_OUT", "exit_node": "S_OUT"}}
    dom = extract_lock_complex_domain(G, lock_complex, overrides=overrides)
    assert dom.source == "override"
    assert dom.entry_node == "N_OUT"
    assert dom.exit_node == "S_OUT"


def test_override_lookup_via_member_id_and_multi_boundary():
    G = _parallel_lock_graph()
    lock_complex = {
        "id": "99999",
        "disk_complex_id": "4003",
        "member_complexes": [{"id": "42863"}, {"id": "52078"}],
        "locks": [{"chambers": [{"geometry": Point(5.015, 52.0025)}]}],
    }
    overrides = {
        "52078": {
            "entry_node": "ENTRY",
            "exit_node": "EXIT",
            "split_nodes": ["N_OUT", "ENTRY"],
            "merge_nodes": ["EXIT", "S_OUT"],
        }
    }
    dom = extract_lock_complex_domain(G, lock_complex, overrides=overrides)
    assert dom.source == "override"
    assert dom.split_nodes == {"N_OUT", "ENTRY"}
    assert dom.merge_nodes == {"EXIT", "S_OUT"}
    assert dom.boundary_nodes == {"N_OUT", "ENTRY", "EXIT", "S_OUT"}


def test_load_lock_complex_overrides_fails_fast_on_missing_path(tmp_path):
    missing = tmp_path / "does_not_exist.toml"
    with pytest.raises(FileNotFoundError):
        load_lock_complex_overrides(missing)


def test_directed_graph_domain_traversal():
    ugraph = _parallel_lock_graph()
    DG = nx.DiGraph()
    for nid, ndata in ugraph.nodes(data=True):
        DG.add_node(nid, **ndata)
    # Mix edge directions (e.g. J_1 arm inverted relative to M_1 arm).
    directed_edges = [
        ("N_OUT", "ENTRY"),
        ("ENTRY", "M_1"),
        ("M_1", "EXIT"),
        ("J_1", "ENTRY"),
        ("EXIT", "J_1"),
        ("S_OUT", "EXIT"),
    ]
    for u, v in directed_edges:
        DG.add_edge(u, v, **ugraph[u][v])

    lock_complex = {
        "id": "201",
        "locks": [
            {
                "chambers": [
                    {"geometry": Point(5.015, 52.0025)},
                    {"geometry": Point(5.015, 51.9975)},
                ]
            }
        ],
    }
    dom = extract_lock_complex_domain(DG, lock_complex, overrides={})
    assert dom.source == "traversal"
    assert dom.boundary_nodes == {"ENTRY", "EXIT"}
    assert len(dom.seed_edges) == 2


_HAS_REAL_EXPORTS = (
    pathlib.Path("output/fis-export/lock.geoparquet").exists()
    and pathlib.Path("output/disk-export").exists()
)


@pytest.mark.skipif(
    not _HAS_REAL_EXPORTS,
    reason="Requires full output/fis-export and output/disk-export datasets",
)
def test_14_lock_complex_fixtures_domains():
    from fis.lock.core import group_complexes, load_data

    data = load_data(
        pathlib.Path("output/fis-export"), pathlib.Path("output/disk-export")
    )
    complexes = merge_complexes_by_disk_id(group_complexes(data))
    overrides = load_lock_complex_overrides()

    fixtures = [
        (
            "volkeraksluizen",
            "FIS_8860743",
            "FIS_8866727",
            {"FIS_8860743", "FIS_8860870", "FIS_8866727", "FIS_8867153"},
        ),
        (
            "krammersluizen",
            "FIS_8864545",
            "FIS_8866367",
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
        ("sluis_weurt", "FIS_8864666", "FIS_8865102", {"FIS_8864666", "FIS_8865102"}),
        ("sluis_eefde", "FIS_8860918", "FIS_30986757", {"FIS_8860918", "FIS_30986757"}),
        ("sluis_born", "FIS_8868208", "FIS_8867148", {"FIS_8868208", "FIS_8867148"}),
        (
            "sluis_maasbracht",
            "FIS_8861292",
            "FIS_8862583",
            {"FIS_8861292", "FIS_8862583"},
        ),
        ("sluis_heel", "FIS_8864929", "FIS_8865890", {"FIS_8864929", "FIS_8865890"}),
        ("sluis_grave", "FIS_8861448", "FIS_8865198", {"FIS_8861448", "FIS_8865198"}),
        (
            "kreekraksluizen",
            "FIS_8868181",
            "FIS_8867425",
            {"FIS_8861380", "FIS_8867425"},
        ),
        ("sluis_linne", "FIS_8864929", "FIS_8861324", {"FIS_8864929", "FIS_8861324"}),
    ]

    for fname, exp_u, exp_v, exp_boundaries in fixtures:
        with open(f"tests/data/fixtures/{fname}_fixture.pickle", "rb") as f:
            G = pickle.load(f)
        pu, pv = G.nodes[exp_u]["geometry"], G.nodes[exp_v]["geometry"]
        mid = Point((pu.x + pv.x) / 2, (pu.y + pv.y) / 2)

        name_token = fname.replace("sluis_", "").replace("_sluizen", "")

        def _dist(c):
            geom = c.get("geometry")
            if geom is None:
                return (1, 999.0)
            from shapely import wkt as _wkt

            pt = _wkt.loads(geom) if isinstance(geom, str) else geom
            cname = str(c.get("name", "")).lower()
            name_rank = 0 if name_token in cname else 1
            rank = (name_rank, pt.centroid.distance(mid))
            return rank

        best_c = min(complexes, key=_dist)

        for active_overrides in ({}, overrides):
            dom = extract_lock_complex_domain(
                G, best_c, overrides=active_overrides, max_hops=12
            )
            assert dom.entry_node in G
            assert dom.exit_node in G
            assert dom.entry_node != dom.exit_node
            expected = (
                {"FIS_8862498", "FIS_8868426"}
                if (fname == "volkeraksluizen" and active_overrides)
                else exp_boundaries
            )
            assert dom.boundary_nodes == expected, (
                f"{fname} (overrides={bool(active_overrides)}): "
                f"got {dom.boundary_nodes}, expected {expected}"
            )
            assert dom.split_nodes.issubset(G.nodes)
            assert dom.merge_nodes.issubset(G.nodes)
            assert len(dom.internal_edges) >= 1
            assert dom.seed_edges.issubset(dom.internal_edges)
