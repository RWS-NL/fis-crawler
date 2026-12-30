"""Tests for exceptional navigational structures (weirs / STW) integration (#171)."""

import pathlib
import pickle

import geopandas as gpd
import networkx as nx
import pandas as pd
from shapely.geometry import LineString, Point

from fis import utils
from fis.dropins.core import build_integrated_dropins_graph
from fis.dropins.exceptional_structures import load_exceptional_structure_dropins


def _write_test_export(export_dir: pathlib.Path, rows: list[dict]) -> pd.DataFrame:
    export_dir.mkdir(parents=True, exist_ok=True)
    gdf = gpd.GeoDataFrame(rows, geometry="geometry", crs="EPSG:4326")
    gdf.to_parquet(export_dir / "exceptionalnavigationalstructure.geoparquet")

    sections = gpd.GeoDataFrame(
        [
            {
                "id": "22638175",
                "Id": 22638175,
                "Name": "Vaarwegvak van 0 tot 0 - H",
                "StartJunctionId": 8868401,
                "EndJunctionId": 22638262,
                "fairway_id": "22638286",
                "geometry": LineString(
                    [
                        (5.741, 51.763),
                        (5.73579871342707, 51.7687924650035),
                        (5.7355, 51.7690),
                    ]
                ),
            }
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    return sections


def test_load_exceptional_structures_filters_stw_and_snaps_nearest(
    tmp_path: pathlib.Path,
) -> None:
    sections = _write_test_export(
        tmp_path,
        [
            {
                "Id": 46058,
                "Name": "Stuw Grave",
                "StructureType": "STW",
                "FairwaySectionId": 22638175,
                "IsrsId": 9066212,
                "Note": "De stuw is geen doorgang tbv de scheepvaart!",
                "geometry": Point(5.73579871342707, 51.7687924650035),
            },
            {
                # Missing FairwaySectionId -> should snap spatially to 22638175
                "Id": 99999,
                "Name": "Test Weir Spatial",
                "StructureType": "STW",
                "FairwaySectionId": None,
                "IsrsId": None,
                "Note": None,
                "geometry": Point(5.7360, 51.7686),
            },
            {
                # Retaining lock (KSS) -> loaded and navigable by default
                "Id": 38127,
                "Name": "Hartelkering",
                "StructureType": "KSS",
                "FairwaySectionId": 22638175,
                "IsrsId": 9074317,
                "Note": None,
                "geometry": Point(5.7359, 51.7687),
            },
            {
                # Non-STW/KSS structure (storm surge barrier) -> ignored
                "Id": 14716,
                "Name": "Maeslantkering",
                "StructureType": "SVK",
                "FairwaySectionId": 7070534,
                "IsrsId": None,
                "Note": None,
                "geometry": Point(4.164, 51.955),
            },
        ],
    )

    structures = load_exceptional_structure_dropins(tmp_path, sections)
    assert [s["id"] for s in structures] == ["46058", "99999", "38127"]

    grave = structures[0]
    assert grave["name"] == "Stuw Grave"
    assert grave["structure_type"] == "STW"
    assert grave["navigable"] is False
    assert grave["section_id"] == "22638175"
    assert grave["match_method"] == "section_id"

    spatial = structures[1]
    assert spatial["section_id"] == "22638175"
    assert spatial["match_method"] == "spatial_nearest"
    assert spatial["snap_distance_m"] is not None
    assert spatial["navigable"] is False

    hartel = structures[2]
    assert hartel["name"] == "Hartelkering"
    assert hartel["structure_type"] == "KSS"
    assert hartel["navigable"] is True
    assert hartel["section_id"] == "22638175"


def test_load_exceptional_structures_respects_toml_navigable_override(
    tmp_path: pathlib.Path,
    monkeypatch,
) -> None:
    sections = _write_test_export(
        tmp_path,
        [
            {
                "Id": 20192387,
                "Name": "Versmalling Muidertrekvaart",
                "StructureType": "STW",
                "FairwaySectionId": 22638175,
                "IsrsId": None,
                "Note": None,
                "geometry": Point(5.736, 51.7685),
            }
        ],
    )
    monkeypatch.setattr(
        utils,
        "load_lock_bridge_mappings",
        lambda: {
            "exceptional_navigational_structures": {"20192387": {"navigable": True}}
        },
    )

    structures = load_exceptional_structure_dropins(tmp_path, sections)
    assert len(structures) == 1
    assert structures[0]["navigable"] is True


def test_stuw_grave_spliced_into_base_graph_blocks_weir_routing(
    tmp_path: pathlib.Path,
) -> None:
    sections = _write_test_export(
        tmp_path,
        [
            {
                "Id": 46058,
                "Name": "Stuw Grave",
                "StructureType": "STW",
                "FairwaySectionId": 22638175,
                "IsrsId": 9066212,
                "Note": "De stuw is geen doorgang tbv de scheepvaart!",
                "geometry": Point(5.73579871342707, 51.7687924650035),
            }
        ],
    )
    structures = load_exceptional_structure_dropins(tmp_path, sections)

    # Build a minimal Grave network:
    # - Weir branch: FIS_8868401 --(22638175)-- FIS_22638262
    # - Navigable lock bypass: FIS_8868401 -- FIS_sluis_grave -- FIS_22638262
    base_graph = nx.Graph()
    base_graph.add_node("FIS_8868401", geometry=Point(5.741, 51.763))
    base_graph.add_node("FIS_22638262", geometry=Point(5.7355, 51.7690))
    base_graph.add_node("FIS_sluis_grave", geometry=Point(5.739, 51.769))

    weir_line = sections.iloc[0].geometry
    base_graph.add_edge(
        "FIS_8868401",
        "FIS_22638262",
        fis_id=22638175,
        geometry=weir_line,
        geometry_wkt=weir_line.wkt,
        length_m=708.4,
    )
    lock_line_1 = LineString([(5.741, 51.763), (5.739, 51.769)])
    lock_line_2 = LineString([(5.739, 51.769), (5.7355, 51.7690)])
    base_graph.add_edge(
        "FIS_8868401",
        "FIS_sluis_grave",
        fis_id=15281,
        geometry=lock_line_1,
        geometry_wkt=lock_line_1.wkt,
        length_m=680.0,
    )
    base_graph.add_edge(
        "FIS_sluis_grave",
        "FIS_22638262",
        fis_id=15282,
        geometry=lock_line_2,
        geometry_wkt=lock_line_2.wkt,
        length_m=240.0,
    )

    out_dir = tmp_path / "out_base"
    build_integrated_dropins_graph(
        lock_complexes=[],
        bridge_complexes=[],
        terminals=[],
        berths=[],
        sections=sections,
        _openings=pd.DataFrame(),
        output_dir=out_dir,
        include_harbours=False,
        base_graph=base_graph,
        exceptional_structures=structures,
        include_exceptional_structures=True,
    )

    with open(out_dir / "graph.pickle", "rb") as f:
        result = pickle.load(f)

    nid = "exceptional_structure_46058"
    assert nid in result.nodes
    assert result.nodes[nid]["node_type"] == "exceptional_structure"
    assert result.nodes[nid]["structure_type"] == "STW"
    assert result.nodes[nid]["navigable"] is False
    assert result.nodes[nid]["name"] == "Stuw Grave"

    assert not result.has_edge("FIS_8868401", "FIS_22638262")
    assert result.has_edge("FIS_8868401", nid)
    assert result.has_edge(nid, "FIS_22638262")
    assert result["FIS_8868401"][nid]["navigable"] is False
    assert result[nid]["FIS_22638262"]["navigable"] is False

    # Navigable routing must avoid exceptional_structure_46058 and route via FIS_sluis_grave.
    nav_graph = result.edge_subgraph(
        [
            (u, v)
            for u, v, d in result.edges(data=True)
            if d.get("navigable", True) is not False
        ]
    )
    path = nx.shortest_path(nav_graph, "FIS_8868401", "FIS_22638262")
    assert path == ["FIS_8868401", "FIS_sluis_grave", "FIS_22638262"]
    assert (out_dir / "exceptional_structures.geoparquet").exists()


def test_stuw_grave_spliced_without_base_graph(tmp_path: pathlib.Path) -> None:
    sections = _write_test_export(
        tmp_path,
        [
            {
                "Id": 46058,
                "Name": "Stuw Grave",
                "StructureType": "STW",
                "FairwaySectionId": 22638175,
                "IsrsId": 9066212,
                "Note": "De stuw is geen doorgang tbv de scheepvaart!",
                "geometry": Point(5.73579871342707, 51.7687924650035),
            }
        ],
    )
    structures = load_exceptional_structure_dropins(tmp_path, sections)

    out_dir = tmp_path / "out_raw"
    build_integrated_dropins_graph(
        lock_complexes=[],
        bridge_complexes=[],
        terminals=[],
        berths=[],
        sections=sections,
        _openings=pd.DataFrame(),
        output_dir=out_dir,
        include_harbours=False,
        base_graph=None,
        exceptional_structures=structures,
        include_exceptional_structures=True,
    )

    with open(out_dir / "graph.pickle", "rb") as f:
        result = pickle.load(f)

    nid = "exceptional_structure_46058"
    assert nid in result.nodes
    assert result.nodes[nid]["node_type"] == "exceptional_structure"
    assert bool(result.nodes[nid]["navigable"]) is False
    assert result.has_edge("8868401", nid)
    assert result.has_edge(nid, "22638262")
    assert bool(result["8868401"][nid]["navigable"]) is False
    assert bool(result[nid]["22638262"]["navigable"]) is False
    assert (out_dir / "exceptional_structures.geoparquet").exists()
