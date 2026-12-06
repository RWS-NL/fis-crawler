import pickle

import geopandas as gpd
import pandas as pd
import pyproj
from shapely.geometry import LineString, Point
from shapely.ops import transform

from fis import settings
from fis.dropins.core import build_integrated_dropins_graph
from fis.dropins.harbours import prepare_harbour_dropins
from fis.graph.validation import GraphValidator


def _two_section_df():
    p1, p2, p3 = Point(5.0, 52.0), Point(5.02, 52.0), Point(5.04, 52.0)
    return gpd.GeoDataFrame(
        [
            {
                "id": "1",
                "Id": 1,
                "StartJunctionId": 100,
                "EndJunctionId": 200,
                "RouteId": 500,
                "RouteKmBegin": 0.0,
                "RouteKmEnd": 1.38,
                "geometry": LineString([p1, p2]),
            },
            {
                "id": "2",
                "Id": 2,
                "StartJunctionId": 200,
                "EndJunctionId": 300,
                "RouteId": 500,
                "RouteKmBegin": 1.38,
                "RouteKmEnd": 2.76,
                "geometry": LineString([p2, p3]),
            },
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )


def test_prepare_harbour_dropins_resolves_stale_section():
    sections = _two_section_df()
    harbours_gdf = gpd.GeoDataFrame(
        [
            {
                "Id": 99,
                "Name": "Route Harbour",
                "FairwaySectionId": 2,
                "RouteId": 500,
                "RouteKmBegin": 0.7,
                "Code": "NLTEST0001",
                "UnLocationCode": "NLTE1",
                "geometry": Point(5.01, 52.001),
            }
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )

    prepared = prepare_harbour_dropins(harbours_gdf, sections)
    assert len(prepared) == 1
    assert prepared[0]["section_id"] == "1"
    assert prepared[0]["orig_section_id"] == "2"
    assert prepared[0]["resolution_method"] == "route_km_fallback"


def test_dropins_graph_integrates_interior_and_endpoint_harbours(tmp_path):
    sections = _two_section_df()
    # Harbour 10 lies directly on the axis of section 1; Harbour 20 snaps to junction 100.
    harbours_gdf = gpd.GeoDataFrame(
        [
            {
                "Id": 10,
                "Name": "Axis Harbour",
                "FairwaySectionId": 1,
                "RouteId": 500,
                "RouteKmBegin": 0.69,
                "Code": "NLHAR0001",
                "geometry": Point(5.01, 52.0),
            },
            {
                "Id": 20,
                "Name": "Endpoint Harbour",
                "FairwaySectionId": 1,
                "RouteId": 500,
                "RouteKmBegin": 0.01,
                "Code": "NLHAR0002",
                "UnLocationCode": "NLHA2",
                "geometry": Point(5.000005, 52.00015),
            },
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    harbours = prepare_harbour_dropins(harbours_gdf, sections)

    out_dir = tmp_path / "dropins"
    build_integrated_dropins_graph(
        lock_complexes=[],
        bridge_complexes=[],
        terminals=[],
        berths=[],
        sections=sections,
        _openings=pd.DataFrame(),
        output_dir=out_dir,
        mode="detailed",
        include_berths=False,
        harbours=harbours,
        include_harbours=True,
    )

    assert (out_dir / "harbours.geoparquet").exists()
    assert (out_dir / "harbours.geojson").exists()

    with open(out_dir / "graph.pickle", "rb") as f:
        G = pickle.load(f)

    assert G.has_node("harbour_10")
    assert G.has_node("harbour_10_connection")
    assert G.has_node("harbour_20")
    # Endpoint harbour attaches directly to junction 100 without a new connection node.
    assert not G.has_node("harbour_20_connection")
    assert G.has_edge("100", "harbour_20")
    assert G.nodes["harbour_10"]["locode"] == "NLHAR"
    assert G.nodes["harbour_20"]["locode"] == "NLHA2"

    # Axis harbour is moved at least HARBOUR_MIN_ACCESS_LENGTH_M off the fairway.
    to_rd = pyproj.Transformer.from_crs(
        "EPSG:4326", settings.PROJECTED_CRS, always_xy=True
    ).transform
    line_rd = transform(to_rd, LineString([Point(5.0, 52.0), Point(5.02, 52.0)]))
    from shapely import wkt

    h10_pt = wkt.loads(G.nodes["harbour_10"]["geometry_wkt"])
    assert (
        line_rd.distance(transform(to_rd, h10_pt))
        > settings.HARBOUR_MIN_ACCESS_LENGTH_M - 0.5
    )

    import networkx as nx

    assert not isinstance(G, nx.MultiGraph)
    assert nx.is_connected(G)
    health = GraphValidator(G).check_harbours()
    assert health["status"] == "PASS"
    assert health["total_harbours"] == 2


def test_dropins_clusters_colocated_harbours_and_reads_canonical_code(tmp_path):
    sections = _two_section_df()
    # Two harbours share the exact same interior projection on section 1, and use
    # normalized lowercase 'code' without an explicit UnLocationCode.
    harbours_gdf = gpd.GeoDataFrame(
        [
            {
                "id": 31,
                "name": "North Basin",
                "FairwaySectionId": 1,
                "route_id": 500,
                "route_km_begin": 0.69,
                "code": "NLDOR0001",
                "geometry": Point(5.01, 52.001),
            },
            {
                "id": 32,
                "name": "South Basin",
                "FairwaySectionId": 1,
                "route_id": 500,
                "route_km_begin": 0.69,
                "code": "NLDOR0002",
                "geometry": Point(5.01, 51.999),
            },
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    harbours = prepare_harbour_dropins(harbours_gdf, sections)

    out_dir = tmp_path / "dropins_clustered"
    build_integrated_dropins_graph(
        lock_complexes=[],
        bridge_complexes=[],
        terminals=[],
        berths=[],
        sections=sections,
        _openings=pd.DataFrame(),
        output_dir=out_dir,
        mode="detailed",
        include_berths=False,
        harbours=harbours,
        include_harbours=True,
    )

    with open(out_dir / "graph.pickle", "rb") as f:
        G = pickle.load(f)

    import networkx as nx

    assert not isinstance(G, nx.MultiGraph)
    assert nx.is_connected(G)
    assert G.has_edge("harbour_31", "harbour_31_connection")
    assert G.has_edge("harbour_32", "harbour_31_connection")
    assert not G.has_node("harbour_32_connection")
    assert G.nodes["harbour_31"]["isrs_id"] == "NLDOR0001"
    assert G.nodes["harbour_31"]["locode"] == "NLDOR"
    assert G.nodes["harbour_32"]["locode"] == "NLDOR"

    health = GraphValidator(G).check_harbours()
    assert health["status"] == "PASS"
    assert health["total_harbours"] == 2


def test_dropins_simple_graph_preserves_parallel_sections(tmp_path):
    p1, p2 = Point(5.0, 52.0), Point(5.02, 52.0)
    # Two distinct parallel sections share the exact same StartJunctionId/EndJunctionId.
    sections = gpd.GeoDataFrame(
        [
            {
                "id": "10",
                "Id": 10,
                "StartJunctionId": 100,
                "EndJunctionId": 200,
                "geometry": LineString([p1, Point(5.01, 52.002), p2]),
            },
            {
                "id": "11",
                "Id": 11,
                "StartJunctionId": 100,
                "EndJunctionId": 200,
                "geometry": LineString([p1, Point(5.01, 51.998), p2]),
            },
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )

    out_dir = tmp_path / "dropins_parallel"
    build_integrated_dropins_graph(
        lock_complexes=[],
        bridge_complexes=[],
        terminals=[],
        berths=[],
        sections=sections,
        _openings=pd.DataFrame(),
        output_dir=out_dir,
        mode="detailed",
        include_berths=False,
        harbours=[],
        include_harbours=False,
    )

    with open(out_dir / "graph.pickle", "rb") as f:
        G = pickle.load(f)

    import networkx as nx

    assert not isinstance(G, nx.MultiGraph)
    # Section 10 stays direct (100, 200); section 11 is split via an intermediate node.
    assert G.has_edge("100", "200")
    assert G.edges["100", "200"]["section_id"] == "10"
    assert G.number_of_edges() == 3
    edges_gdf = gpd.read_parquet(out_dir / "edges.geoparquet")
    assert len(edges_gdf) == 3
    assert set(edges_gdf["section_id"]) == {"10", "11"}


def test_dropins_splices_onto_base_graph_preserving_enriched_attrs(tmp_path):
    import networkx as nx

    p1, p2, p3 = Point(5.0, 52.0), Point(5.02, 52.0), Point(5.04, 52.0)
    base = nx.Graph()
    base.add_node("FIS_100", geometry=p1, data_source="FIS")
    base.add_node("FIS_200", geometry=p2, data_source="FIS")
    base.add_node("EURIS_DE_1", geometry=p3, data_source="EURIS")
    base.add_edge(
        "FIS_100",
        "FIS_200",
        fis_id="1",
        cemt_class="IV",
        calspeed_up=12.0,
        data_source="FIS",
        geometry=LineString([p1, p2]),
    )
    base.add_edge(
        "FIS_200",
        "EURIS_DE_1",
        code="virtual_EURIS_DE_1_FIS_200",
        data_source="BORDER",
        geometry=LineString([p2, p3]),
    )

    sections = _two_section_df()
    harbours_gdf = gpd.GeoDataFrame(
        [
            {
                "Id": 10,
                "Name": "Base Graph Harbour",
                "FairwaySectionId": 1,
                "RouteId": 500,
                "RouteKmBegin": 0.69,
                "Code": "NLRTM0001",
                "geometry": Point(5.01, 52.001),
            }
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    harbours = prepare_harbour_dropins(harbours_gdf, sections)

    out_dir = tmp_path / "dropins_base"
    build_integrated_dropins_graph(
        lock_complexes=[],
        bridge_complexes=[],
        terminals=[],
        berths=[],
        sections=sections,
        _openings=pd.DataFrame(),
        output_dir=out_dir,
        mode="detailed",
        include_berths=False,
        harbours=harbours,
        include_harbours=True,
        base_graph=base,
    )

    with open(out_dir / "graph.pickle", "rb") as f:
        G = pickle.load(f)

    assert nx.is_connected(G)
    assert G.has_edge("FIS_200", "EURIS_DE_1")
    assert G.edges["FIS_200", "EURIS_DE_1"]["data_source"] == "BORDER"
    assert not G.has_edge("FIS_100", "FIS_200")
    assert G.has_edge("FIS_100", "harbour_10_connection")
    assert G.has_edge("harbour_10_connection", "FIS_200")
    assert G.edges["FIS_100", "harbour_10_connection"]["cemt_class"] == "IV"
    assert G.edges["harbour_10_connection", "FIS_200"]["calspeed_up"] == 12.0
    assert G.has_edge("harbour_10", "harbour_10_connection")
