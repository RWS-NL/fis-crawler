"""Tests for GraphValidator.check_data_quality (issue #240)."""

import pathlib

import geopandas as gpd
import networkx as nx
from shapely.geometry import LineString, Point

from fis.graph.validation import GraphValidator


def _base_graph() -> nx.Graph:
    g = nx.Graph()
    g.add_node("A", data_source="EURIS", geometry=Point(4.0, 52.0))
    g.add_node("B", data_source="EURIS", geometry=Point(4.01, 52.0))
    g.add_edge(
        "A",
        "B",
        id="E1",
        data_source="EURIS",
        cemt_class="VIb",
        geometry=LineString([(4.0, 52.0), (4.01, 52.0)]),
        length_m=686.0,
    )
    return g


def test_check_data_quality_pass_when_clean(tmp_path: pathlib.Path) -> None:
    g = _base_graph()
    validator = GraphValidator(g)
    res = validator.check_data_quality(euris_export_dir=tmp_path / "missing")
    assert res["status"] == "PASS"
    assert res["euris_export"]["status"] == "SKIPPED"
    assert res["graph"]["missing_geometry_count"] == 0
    assert res["graph"]["missing_cemt_count"] == 0
    assert res["graph"]["disconnected_geometry_count"] == 0
    assert res["graph"]["unrealistic_lock_count"] == 0


def test_check_data_quality_flags_graph_issues(tmp_path: pathlib.Path) -> None:
    g = _base_graph()
    g.add_node("C", data_source="FIS", geometry=Point(4.02, 52.0))
    g.add_node("D", data_source="FIS", geometry=Point(4.03, 52.0))
    # Missing geometry + missing cemt_class
    g.add_edge("B", "C", id="4248", data_source="FIS", geometry=None)
    # Disconnected geometry (>10 m) + unrealistic lock (>1000 m)
    g.add_edge(
        "C",
        "D",
        id="LOCK_10KM",
        data_source="EURIS",
        structure_type="lock",
        cemt_class="Va",
        dim_length=10000.0,
        geometry=LineString([(4.5, 52.0), (4.51, 52.0)]),
    )

    validator = GraphValidator(g)
    res = validator.check_data_quality(euris_export_dir=tmp_path / "missing")
    assert res["status"] == "WARNING"
    assert res["graph"]["missing_geometry_count"] == 1
    assert res["graph"]["missing_cemt_count"] == 1
    assert res["graph"]["disconnected_geometry_count"] == 1
    assert res["graph"]["unrealistic_lock_count"] == 1


def test_check_data_quality_flags_euris_export_issues(tmp_path: pathlib.Path) -> None:
    export_dir = tmp_path / "euris-export"
    export_dir.mkdir()

    chambers = gpd.GeoDataFrame(
        [
            {
                "objectcode": "FR_LOCK_63",
                "objectname": "Ecluse de garde n.63 N d'Orchamps",
                "mlengthcm": 3870,
                "avl_length": 999999,
                "geometry": Point(5.5, 47.1),
            }
        ],
        crs="EPSG:4326",
    )
    chambers.to_file(export_dir / "LockChamber_FR_20260101.geojson")

    sections = gpd.GeoDataFrame(
        [
            {
                "code": "DE0001",
                "geometry": LineString([(6.0, 51.0), (6.01, 51.0)]),
            }
        ],
        crs="EPSG:4326",
    )
    sections.to_file(export_dir / "FairwaySection_DE_20260101.geojson")

    berths = gpd.GeoDataFrame(
        [
            {"objectname": "NoGeomBerth", "sectionref": "DE0001", "geometry": None},
            {
                "objectname": "FarBerth",
                "sectionref": "DE0001",
                "geometry": Point(6.5, 51.0),
            },
        ],
        crs="EPSG:4326",
    )
    berths.to_file(export_dir / "Berth_DE_20260101.geojson")

    g = _base_graph()
    validator = GraphValidator(g)
    res = validator.check_data_quality(euris_export_dir=export_dir)
    assert res["status"] == "WARNING"
    assert res["euris_export"]["unrealistic_lock_count"] == 1
    assert res["euris_export"]["berths_without_geometry_count"] == 1
    assert res["euris_export"]["distant_sectionref_count"] == 1

    # Verify full report rendering succeeds with Section 10
    validator.check_statistics()
    validator.check_border_integrity()
    validator.check_schema_compliance()
    validator.check_critical_connections()
    validator.check_edge_geometry()
    validator.check_harbours()
    report = validator.generate_markdown_report()
    assert "## 10. Source Data Quality (EURIS & FIS)" in report
    assert "Ecluse de garde n.63 N d'Orchamps" in report
