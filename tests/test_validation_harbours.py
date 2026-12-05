import networkx as nx

from fis import settings
from fis.graph.validation import GraphValidator


def _fairway_with_harbour(access_length):
    G = nx.Graph()
    G.add_edge("a", "harbour_1_connection", segment_type="clear")
    G.add_edge("harbour_1_connection", "b", segment_type="clear")
    G.add_node("harbour_1", node_type="harbour")
    G.add_edge(
        "harbour_1",
        "harbour_1_connection",
        segment_type="harbour_access",
        length_m=access_length,
    )
    return G


def test_harbour_leaf_beside_fairway_passes():
    G = _fairway_with_harbour(settings.HARBOUR_MIN_ACCESS_LENGTH_M)
    result = GraphValidator(G).check_harbours()
    assert result["status"] == "PASS"
    assert result["total_harbours"] == 1


def test_harbour_on_fairway_fails():
    G = _fairway_with_harbour(0.3)
    result = GraphValidator(G).check_harbours()
    assert result["status"] == "FAIL"
    assert [h["node"] for h in result["short_access"]] == ["harbour_1"]


def test_harbour_in_fairway_fails():
    # Harbour as a through node: fairway traffic would pass through it
    G = _fairway_with_harbour(settings.HARBOUR_MIN_ACCESS_LENGTH_M)
    G.add_edge("harbour_1", "c", segment_type="clear")
    result = GraphValidator(G).check_harbours()
    assert result["status"] == "FAIL"
    assert [h["node"] for h in result["not_leaf"]] == ["harbour_1"]


def test_connection_that_cuts_fairway_fails():
    # Issue #210: leading segment a -> connection was dropped by the splicer
    G = _fairway_with_harbour(settings.HARBOUR_MIN_ACCESS_LENGTH_M)
    G.remove_edge("a", "harbour_1_connection")
    nx.add_path(G, ["a", "x", "y", "z"], segment_type="clear")
    result = GraphValidator(G).check_harbours()
    assert result["status"] == "FAIL"
    assert [c["node"] for c in result["dangling_connections"]] == [
        "harbour_1_connection"
    ]
    assert [h["node"] for h in result["unreachable"]] == ["harbour_1"]


def test_harbour_km_out_of_range_reported_without_failing():
    G = _fairway_with_harbour(settings.HARBOUR_MIN_ACCESS_LENGTH_M)
    G.edges["a", "harbour_1_connection"]["route_km_begin"] = 0.0
    G.edges["a", "harbour_1_connection"]["route_km_end"] = 1.0
    G.edges["harbour_1_connection", "b"]["route_km_begin"] = 1.0
    G.edges["harbour_1_connection", "b"]["route_km_end"] = 2.0
    G.nodes["harbour_1"]["route_km_begin"] = 5.0
    G.nodes["harbour_1"]["section_id"] = "1"
    G.nodes["harbour_1"]["resolution_method"] = "section_id"

    result = GraphValidator(G).check_harbours()
    assert result["status"] == "PASS"
    assert len(result["km_out_of_range"]) == 1
    assert result["km_out_of_range"][0]["node"] == "harbour_1"
    assert result["resolution_methods"] == {"section_id": 1}


def test_harbour_km_check_filters_by_route_id():
    G = _fairway_with_harbour(settings.HARBOUR_MIN_ACCESS_LENGTH_M)
    # Route A edges at junction do not cover km 5.0
    G.edges["a", "harbour_1_connection"]["route_id"] = "route_A"
    G.edges["a", "harbour_1_connection"]["route_km_begin"] = 0.0
    G.edges["a", "harbour_1_connection"]["route_km_end"] = 1.0
    G.edges["harbour_1_connection", "b"]["route_id"] = "route_A"
    G.edges["harbour_1_connection", "b"]["route_km_begin"] = 1.0
    G.edges["harbour_1_connection", "b"]["route_km_end"] = 2.0
    # Unrelated Route B edge at same junction covers km 5.0, but must be ignored
    G.add_edge(
        "harbour_1_connection",
        "c",
        segment_type="clear",
        route_id="route_B",
        route_km_begin=4.0,
        route_km_end=6.0,
    )
    G.nodes["harbour_1"]["route_id"] = "route_A"
    G.nodes["harbour_1"]["route_km_begin"] = 5.0

    result = GraphValidator(G).check_harbours()
    assert len(result["km_out_of_range"]) == 1
    assert result["km_out_of_range"][0]["node"] == "harbour_1"
