"""Tests for administrative collection and graph/spatial complex integration."""

import json
import pathlib
import pickle

from click.testing import CliRunner
import geopandas as gpd
import networkx as nx
import pandas as pd
import pytest
from shapely.geometry import LineString, Point

from fis import utils
from fis.bridge.core import collect_bridge_complexes
from fis.cli import cli
from fis.dropins.integrate import integrate_complexes
from fis.lock import orientation
from fis.lock.core import collect_lock_complexes, load_data


def _minimal_admin_data():
    locks = gpd.GeoDataFrame(
        [
            {
                "id": 49032,
                "name": "Sluis Weurt",
                "isrs_id": 1,
                "operating_times_id": None,
                "fairway_id": None,
                "section_id": None,
                "related_building_complex_name": "Sluis Weurt",
                "geometry": Point(5.82, 51.85),
            }
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    chambers = gpd.GeoDataFrame(
        [
            {
                "id": 47538,
                "parent_id": 49032,
                "name": "Oostkolk",
                "operating_times_id": None,
                "dim_usable_length": 260.0,
                "dim_structural_length": 260.0,
                "dim_gate_width": 16.0,
                "dim_structural_width": 16.0,
                "geometry": Point(5.82, 51.85).buffer(0.0005),
            }
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    subchambers = gpd.GeoDataFrame(
        columns=["id", "parent_id", "geometry"], crs="EPSG:4326"
    )
    isrs = pd.DataFrame([{"id": 1, "code": "NLNIJ001190970800118"}])
    ris_df = pd.DataFrame(
        [
            {
                "isrs_code": "NLNIJ001190970800118",
                "name": "Sluis Weurt",
                "function": "Lock",
            }
        ]
    )
    operatingtimes = pd.DataFrame(
        columns=["id", "normal_schedules", "holiday_schedules", "exception_schedules"]
    )
    bridges = gpd.GeoDataFrame(
        [
            {
                "id": 500,
                "name": "Brug Weurt",
                "related_building_complex_name": "Sluis Weurt",
                "section_id": None,
                "fairway_id": None,
                "geometry": Point(5.82, 51.85),
            }
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    openings = gpd.GeoDataFrame(
        [
            {
                "id": 5835,
                "parent_id": 500,
                "name": "Opening Oost",
                "operating_times_id": None,
                "geometry": Point(5.82, 51.85),
            }
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    return {
        "locks": locks,
        "chambers": chambers,
        "subchambers": subchambers,
        "isrs": isrs,
        "ris_df": ris_df,
        "operatingtimes": operatingtimes,
        "bridges": bridges,
        "openings": openings,
    }


def test_administrative_collection_without_spatial_or_graph(tmp_path):
    data = _minimal_admin_data()
    admin_locks = collect_lock_complexes(data)
    admin_bridges = collect_bridge_complexes(data)

    assert len(admin_locks) == 1
    assert admin_locks[0]["id"] == "49032"
    assert admin_locks[0]["isrs_code"] == "NLNIJ001190970800118"
    assert "sections" not in admin_locks[0]
    assert "boven_beneden" not in admin_locks[0]
    assert admin_locks[0]["locks"][0]["chambers"][0]["id"] == "47538"

    assert len(admin_bridges) == 1
    assert admin_bridges[0]["openings"][0]["id"] == 5835
    assert "sections" not in admin_bridges[0]

    lock_json = tmp_path / "lock_complexes.json"
    bridge_json = tmp_path / "bridge_complexes.json"
    with open(lock_json, "w", encoding="utf-8") as f:
        json.dump(admin_locks, f, indent=2, cls=utils.NumpyEncoder)
    with open(bridge_json, "w", encoding="utf-8") as f:
        json.dump(admin_bridges, f, indent=2, cls=utils.NumpyEncoder)
    with open(lock_json, "r", encoding="utf-8") as f:
        reloaded_locks = json.load(f)
    with open(bridge_json, "r", encoding="utf-8") as f:
        reloaded_bridges = json.load(f)
    assert reloaded_locks[0]["id"] == "49032"
    assert len(reloaded_bridges[0]["openings"]) == 1


def test_complex_integration_uses_domain_and_bridge_chamber_mappings(tmp_path):
    data = _minimal_admin_data()
    data["fairways"] = gpd.GeoDataFrame(
        columns=["id", "name", "geometry"], geometry="geometry", crs="EPSG:4326"
    )
    data["sections"] = gpd.GeoDataFrame(
        columns=[
            "id",
            "name",
            "fairway_id",
            "start_junction_id",
            "end_junction_id",
            "dim_structural_length",
            "geometry",
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    data["berths"] = gpd.GeoDataFrame(
        columns=["id", "name", "geometry"], geometry="geometry", crs="EPSG:4326"
    )
    data["disk_locks"] = gpd.GeoDataFrame(
        columns=["id", "complexid", "complex_naam", "geometry"],
        geometry="geometry",
        crs="EPSG:4326",
    )
    data["disk_bridges"] = gpd.GeoDataFrame(
        columns=["id", "geometry"], geometry="geometry", crs="EPSG:4326"
    )

    G = nx.Graph()
    G.add_node("FIS_8864666", geometry=Point(5.819, 51.855))
    G.add_node("FIS_8865102", geometry=Point(5.821, 51.845))
    G.add_edge(
        "FIS_8864666",
        "FIS_8865102",
        geometry=LineString([(5.819, 51.855), (5.821, 51.845)]),
    )

    admin_locks = collect_lock_complexes(data)
    admin_bridges = collect_bridge_complexes(data)
    result = integrate_complexes(
        admin_locks,
        admin_bridges,
        data,
        base_graph=G,
        output_dir=tmp_path / "integrated",
    )

    assert result["embedded_bridges"].get("5835") == "47538"
    assert result["locks"][0]["domain"]["source"] == "override"
    assert set(result["locks"][0]["domain"]["boundary_nodes"]) == {
        "FIS_8864666",
        "FIS_8865102",
    }
    assert (tmp_path / "integrated" / "integrated_complexes.json").exists()


def test_resolve_boven_beneden_supports_fis_prefixed_graph():
    G = nx.Graph()
    G.add_edge("FIS_100", "FIS_101", streefpeil_nap=10.0)
    G.add_edge("FIS_200", "FIS_201", streefpeil_nap=3.0)
    res = orientation.resolve_boven_beneden(
        {"start_junction_id": "100", "end_junction_id": "200"},
        G,
    )
    assert res["split_side"] == "boven"
    assert res["merge_side"] == "beneden"
    assert res["split_streefpeil_nap"] == 10.0
    assert res["merge_streefpeil_nap"] == 3.0


_HAS_TEST_SUBSET = (
    pathlib.Path("tests/data/fis-export").exists()
    and pathlib.Path("tests/data/disk-export").exists()
)


@pytest.mark.skipif(not _HAS_TEST_SUBSET, reason="Requires tests/data subset exports")
def test_cli_collection_and_integration_pipeline_on_test_subset(tmp_path):
    export_dir = pathlib.Path("tests/data/fis-export")
    disk_dir = pathlib.Path("tests/data/disk-export")

    lock_dir = tmp_path / "lock-schematization"
    bridge_dir = tmp_path / "bridge-schematization"
    integ_dir = tmp_path / "lock-integration"
    dropins_dir = tmp_path / "dropins-schematization"

    # Build a tiny base graph covering the test subset
    data = load_data(export_dir, disk_dir)
    G = nx.Graph()
    for _, sec in data["sections"].iterrows():
        sj = sec.get("start_junction_id")
        ej = sec.get("end_junction_id")
        if pd.notna(sj) and pd.notna(ej) and sec.geometry is not None:
            u = f"FIS_{utils.stringify_id(sj)}"
            v = f"FIS_{utils.stringify_id(ej)}"
            coords = list(sec.geometry.coords)
            G.add_node(u, geometry=Point(coords[0]))
            G.add_node(v, geometry=Point(coords[-1]))
            G.add_edge(
                u, v, fis_id=utils.stringify_id(sec["id"]), geometry=sec.geometry
            )
    graph_path = tmp_path / "base_graph.pickle"
    with open(graph_path, "wb") as f:
        pickle.dump(G, f)

    runner = CliRunner()
    res1 = runner.invoke(
        cli,
        [
            "lock",
            "schematize",
            "--export-dir",
            str(export_dir),
            "--output-dir",
            str(lock_dir),
        ],
    )
    assert res1.exit_code == 0, res1.output
    assert (lock_dir / "lock_complexes.json").exists()

    res2 = runner.invoke(
        cli,
        [
            "bridge",
            "schematize",
            "--export-dir",
            str(export_dir),
            "--output-dir",
            str(bridge_dir),
        ],
    )
    assert res2.exit_code == 0, res2.output
    assert (bridge_dir / "bridge_complexes.json").exists()

    res3 = runner.invoke(
        cli,
        [
            "dropins",
            "integrate",
            "--lock-json",
            str(lock_dir / "lock_complexes.json"),
            "--bridge-json",
            str(bridge_dir / "bridge_complexes.json"),
            "--export-dir",
            str(export_dir),
            "--disk-dir",
            str(disk_dir),
            "--base-graph",
            str(graph_path),
            "--output-dir",
            str(integ_dir),
        ],
    )
    assert res3.exit_code == 0, res3.output
    assert (integ_dir / "integrated_complexes.json").exists()

    res4 = runner.invoke(
        cli,
        [
            "dropins",
            "schematize",
            "--export-dir",
            str(export_dir),
            "--integrated-json",
            str(integ_dir / "integrated_complexes.json"),
            "--base-graph",
            str(graph_path),
            "--output-dir",
            str(dropins_dir),
            "--no-harbours",
        ],
    )
    assert res4.exit_code == 0, res4.output
    assert (dropins_dir / "nodes.geoparquet").exists()
    assert (dropins_dir / "edges.geoparquet").exists()
