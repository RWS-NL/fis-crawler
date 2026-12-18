"""Tests for IVS route validation using purely synthetic generated data."""

from __future__ import annotations

import pathlib
import pickle

import geopandas as gpd
import networkx as nx
import pandas as pd
import pytest
from click.testing import CliRunner
from shapely.geometry import LineString, Point

from fis.ivs import validate as validate_mod
from fis.ivs.cli import cli as ivs_cli
from fis.ivs.validate import (
    _split_out_of_domain_trip,
    load_and_clean_volgorde,
    match_waypoints,
    validate_ivs_routes,
)


def _build_synthetic_network(tmp_path: pathlib.Path) -> tuple[pathlib.Path, dict, dict]:
    """Build a small synthetic diamond waterway network in EPSG:4326.

    Topology (all coordinates near central Netherlands, ~1 km per 0.015 deg lon):
        N0 --(E01, 5km)--> N1 --(E12, 5km)--> N2 --(E23, 5km)--> N3   (main route, 15 km)
                            \\                                   ^
                             --(E14, 8km)--> N4 --(E43, 8km)----/     (detour branch, 16 km)
    """
    G = nx.Graph()
    coords = {
        "N0": (5.00, 52.00),
        "N1": (5.07, 52.00),
        "N2": (5.14, 52.00),
        "N3": (5.21, 52.00),
        "N4": (5.14, 52.04),
    }
    for nid, (lon, lat) in coords.items():
        G.add_node(nid, geometry=Point(lon, lat), data_source="FIS")

    edges = [
        ("N0", "N1", "E01", "MainWest", 5000.0, "Va"),
        ("N1", "N2", "E12", "MainMid", 5000.0, "Va"),
        ("N2", "N3", "E23", "MainEast", 5000.0, "Va"),
        ("N1", "N4", "E14", "DetourWest", 8000.0, "Va"),
        ("N4", "N3", "E43", "DetourEast", 8000.0, "Va"),
    ]
    for u, v, fid, name, length_m, cemt in edges:
        G.add_edge(
            u,
            v,
            fis_id=fid,
            name=name,
            length_m=length_m,
            cemt_class=cemt,
            maxspeed=10.0,
            geometry=LineString([coords[u], coords[v]]),
        )

    graph_path = tmp_path / "synthetic_graph.pickle"
    with open(graph_path, "wb") as f:
        pickle.dump(G, f)

    dtv_db = {
        "M8": {"Beam [m]": 11.4, "Length [m]": 110.0, "CEMT-class": "Va"},
        "M2": {"Beam [m]": 6.6, "Length [m]": 55.0, "CEMT-class": "II"},
    }
    structures_lookup = {
        "E12": {
            "chambers": [],
            "openings": [{"bridge_id": "B1", "dim_structural_width": 9.0}],
        }
    }
    return graph_path, dtv_db, structures_lookup


def _write_synthetic_csvs(
    tmp_path: pathlib.Path,
) -> tuple[pathlib.Path, pathlib.Path, pathlib.Path]:
    """Write synthetic telpunten, reizen and volgorde CSV files."""
    telpunten_path = tmp_path / "Telpunten_synthetic.csv"
    telpunten_df = pd.DataFrame(
        [
            # Placed right along the synthetic edges
            {
                "Id": "1",
                "type": "BLOK",
                "vaarweg": "101",
                "hectometer": "10",
                "isrsCode": "",
                "naam": "START",
                "Latitude": "52.0000",
                "Longitude": "5.0020",
                "OBJECT ID": "TP0",
            },
            {
                "Id": "2",
                "type": "BLOK",
                "vaarweg": "101",
                "hectometer": "50",
                "isrsCode": "",
                "naam": "MID_BLOK",
                "Latitude": "52.0000",
                "Longitude": "5.0700",
                "OBJECT ID": "TP1_BLOK",
            },
            {
                "Id": "3",
                "type": "BRUG",
                "vaarweg": "101",
                "hectometer": "51",
                "isrsCode": "",
                "naam": "MID_BRUG",
                "Latitude": "52.0000",
                "Longitude": "5.0750",
                "OBJECT ID": "TP1_BRUG",
            },
            {
                "Id": "4",
                "type": "SLUIS",
                "vaarweg": "101",
                "hectometer": "100",
                "isrsCode": "",
                "naam": "MID_SLUIS",
                "Latitude": "52.0000",
                "Longitude": "5.1100",
                "OBJECT ID": "TP2",
            },
            {
                "Id": "5",
                "type": "BLOK",
                "vaarweg": "101",
                "hectometer": "150",
                "isrsCode": "",
                "naam": "END",
                "Latitude": "52.0000",
                "Longitude": "5.2080",
                "OBJECT ID": "TP3",
            },
            {
                "Id": "6",
                "type": "BLOK",
                "vaarweg": "102",
                "hectometer": "20",
                "isrsCode": "",
                "naam": "DETOUR_PT",
                "Latitude": "52.0400",
                "Longitude": "5.1400",
                "OBJECT ID": "TP_ALT",
            },
            {
                "Id": "7",
                "type": "BLOK",
                "vaarweg": "999",
                "hectometer": "1",
                "isrsCode": "",
                "naam": "FAR_AWAY",
                "Latitude": "53.5000",
                "Longitude": "6.5000",
                "OBJECT ID": "TP_FAR",
            },
        ]
    )
    telpunten_df.to_csv(telpunten_path, sep=";", index=False, encoding="utf-8-sig")

    reizen_path = tmp_path / "IVS_Reizenbestand_synthetic.csv"
    reizen_df = pd.DataFrame(
        [
            # 1. Small ship (M2) fits 9m bridge on E12 -> takes main route -> MATCH
            #    Also tests timestamp tie (TP1_BLOK vs TP1_BRUG) and skipped extra waypoint
            {
                "Jaar": "2026",
                "Begindtijd_evenement": "01Jan2026:08:00:00",
                "Pseudo_ReisID": "TRIP_MATCH_M2",
                "SK_CODE": "M2",
                "v28_Beladingscode": "7",
                "Segment": "Droge bulkvaart",
                "v40_1_Herkomst_land": "NL",
                "v40_2_Herkomst_plaats": "RTM",
                "v41_1_Bestemming_Land": "NL",
                "v41_2_Bestemming_Plaats": "AMS",
                "Lading": "500",
                "Aantal_Schepen": "1",
                "Laadvermogen": "700",
            },
            # 2. Small ship (M2) observed via detour TP_ALT, but modelled takes shorter main route -> MISMATCH
            {
                "Jaar": "2026",
                "Begindtijd_evenement": "01Jan2026:09:00:00",
                "Pseudo_ReisID": "TRIP_MISMATCH_M2",
                "SK_CODE": "M2",
                "v28_Beladingscode": "7",
                "Segment": "Containervaart",
                "v40_1_Herkomst_land": "NL",
                "v40_2_Herkomst_plaats": "RTM",
                "v41_1_Bestemming_Land": "NL",
                "v41_2_Bestemming_Plaats": "AMS",
                "Lading": "400",
                "Aantal_Schepen": "1",
                "Laadvermogen": "700",
            },
            # 3. Large ship (M8, beam 11.4m > 9m bridge on E12) -> modelled takes detour via TP_ALT -> MATCH!
            {
                "Jaar": "2026",
                "Begindtijd_evenement": "01Jan2026:10:00:00",
                "Pseudo_ReisID": "TRIP_DETOUR_MATCH_M8",
                "SK_CODE": "M8",
                "v28_Beladingscode": "7",
                "Segment": "Tankvaart",
                "v40_1_Herkomst_land": "NL",
                "v40_2_Herkomst_plaats": "RTM",
                "v41_1_Bestemming_Land": "NL",
                "v41_2_Bestemming_Plaats": "AMS",
                "Lading": "1500",
                "Aantal_Schepen": "1",
                "Laadvermogen": "3000",
            },
            # 4. No SK_CODE -> excluded from skill score, kept in output
            {
                "Jaar": "2026",
                "Begindtijd_evenement": "01Jan2026:11:00:00",
                "Pseudo_ReisID": "TRIP_NO_SK",
                "SK_CODE": "",
                "v28_Beladingscode": "1",
                "Segment": "Passagiersvaart",
                "v40_1_Herkomst_land": "NL",
                "v40_2_Herkomst_plaats": "RTM",
                "v41_1_Bestemming_Land": "NL",
                "v41_2_Bestemming_Plaats": "AMS",
                "Lading": "",
                "Aantal_Schepen": "1",
                "Laadvermogen": "200",
            },
            # 5. Too few waypoints (< 3) -> excluded from skill score, kept in output
            {
                "Jaar": "2026",
                "Begindtijd_evenement": "01Jan2026:12:00:00",
                "Pseudo_ReisID": "TRIP_SHORT",
                "SK_CODE": "M2",
                "v28_Beladingscode": "7",
                "Segment": "Droge bulkvaart",
                "v40_1_Herkomst_land": "NL",
                "v40_2_Herkomst_plaats": "RTM",
                "v41_1_Bestemming_Land": "NL",
                "v41_2_Bestemming_Plaats": "AMS",
                "Lading": "300",
                "Aantal_Schepen": "1",
                "Laadvermogen": "700",
            },
            # 6. Round trip (first == last) -> excluded from skill score
            {
                "Jaar": "2026",
                "Begindtijd_evenement": "01Jan2026:13:00:00",
                "Pseudo_ReisID": "TRIP_ROUND",
                "SK_CODE": "M2",
                "v28_Beladingscode": "7",
                "Segment": "Droge bulkvaart",
                "v40_1_Herkomst_land": "NL",
                "v40_2_Herkomst_plaats": "RTM",
                "v41_1_Bestemming_Land": "NL",
                "v41_2_Bestemming_Plaats": "RTM",
                "Lading": "300",
                "Aantal_Schepen": "1",
                "Laadvermogen": "700",
            },
            # 7. Unsnapped endpoint -> excluded from skill score
            {
                "Jaar": "2026",
                "Begindtijd_evenement": "01Jan2026:14:00:00",
                "Pseudo_ReisID": "TRIP_UNSNAPPED",
                "SK_CODE": "M2",
                "v28_Beladingscode": "7",
                "Segment": "Droge bulkvaart",
                "v40_1_Herkomst_land": "NL",
                "v40_2_Herkomst_plaats": "RTM",
                "v41_1_Bestemming_Land": "NL",
                "v41_2_Bestemming_Plaats": "AMS",
                "Lading": "300",
                "Aantal_Schepen": "1",
                "Laadvermogen": "700",
            },
        ]
    )
    reizen_df.to_csv(reizen_path, sep=";", index=False, encoding="utf-8-sig")

    volgorde_path = tmp_path / "IVS_Reizenbestand_synthetic_volgorde.csv"
    volgorde_rows = [
        # Blank Pseudo_ReisID row (must be ignored and counted)
        {
            "Pseudo_ReisID": "",
            "v05_06_Begindt_evenement": "01Jan2026:07:55:00",
            "IOL_TRAJECT_CD": "TP0",
        },
        # TRIP_MATCH_M2: has timestamp tie (TP1_BLOK + TP1_BRUG at 08:30) and omits TP2 (missing registration -> OK!)
        {
            "Pseudo_ReisID": "TRIP_MATCH_M2",
            "v05_06_Begindt_evenement": "01Jan2026:08:00:00",
            "IOL_TRAJECT_CD": "TP0",
        },
        {
            "Pseudo_ReisID": "TRIP_MATCH_M2",
            "v05_06_Begindt_evenement": "01Jan2026:08:30:00",
            "IOL_TRAJECT_CD": "TP1_BLOK",
        },
        {
            "Pseudo_ReisID": "TRIP_MATCH_M2",
            "v05_06_Begindt_evenement": "01Jan2026:08:30:00",
            "IOL_TRAJECT_CD": "TP1_BRUG",
        },
        {
            "Pseudo_ReisID": "TRIP_MATCH_M2",
            "v05_06_Begindt_evenement": "01Jan2026:09:30:00",
            "IOL_TRAJECT_CD": "TP3",
        },
        # TRIP_MISMATCH_M2: observed goes via TP_ALT, modelled goes via main route -> misses TP_ALT
        {
            "Pseudo_ReisID": "TRIP_MISMATCH_M2",
            "v05_06_Begindt_evenement": "01Jan2026:09:00:00",
            "IOL_TRAJECT_CD": "TP0",
        },
        {
            "Pseudo_ReisID": "TRIP_MISMATCH_M2",
            "v05_06_Begindt_evenement": "01Jan2026:09:45:00",
            "IOL_TRAJECT_CD": "TP_ALT",
        },
        {
            "Pseudo_ReisID": "TRIP_MISMATCH_M2",
            "v05_06_Begindt_evenement": "01Jan2026:10:30:00",
            "IOL_TRAJECT_CD": "TP3",
        },
        # TRIP_DETOUR_MATCH_M8: large ship avoids narrow bridge on E12 and uses detour TP_ALT -> MATCH
        {
            "Pseudo_ReisID": "TRIP_DETOUR_MATCH_M8",
            "v05_06_Begindt_evenement": "01Jan2026:10:00:00",
            "IOL_TRAJECT_CD": "TP0",
        },
        {
            "Pseudo_ReisID": "TRIP_DETOUR_MATCH_M8",
            "v05_06_Begindt_evenement": "01Jan2026:10:45:00",
            "IOL_TRAJECT_CD": "TP_ALT",
        },
        {
            "Pseudo_ReisID": "TRIP_DETOUR_MATCH_M8",
            "v05_06_Begindt_evenement": "01Jan2026:11:30:00",
            "IOL_TRAJECT_CD": "TP3",
        },
        # TRIP_NO_SK
        {
            "Pseudo_ReisID": "TRIP_NO_SK",
            "v05_06_Begindt_evenement": "01Jan2026:11:00:00",
            "IOL_TRAJECT_CD": "TP0",
        },
        {
            "Pseudo_ReisID": "TRIP_NO_SK",
            "v05_06_Begindt_evenement": "01Jan2026:11:30:00",
            "IOL_TRAJECT_CD": "TP2",
        },
        {
            "Pseudo_ReisID": "TRIP_NO_SK",
            "v05_06_Begindt_evenement": "01Jan2026:12:00:00",
            "IOL_TRAJECT_CD": "TP3",
        },
        # TRIP_SHORT (< 3 waypoints)
        {
            "Pseudo_ReisID": "TRIP_SHORT",
            "v05_06_Begindt_evenement": "01Jan2026:12:00:00",
            "IOL_TRAJECT_CD": "TP0",
        },
        {
            "Pseudo_ReisID": "TRIP_SHORT",
            "v05_06_Begindt_evenement": "01Jan2026:12:30:00",
            "IOL_TRAJECT_CD": "TP3",
        },
        # TRIP_ROUND (TP0 -> TP2 -> TP0)
        {
            "Pseudo_ReisID": "TRIP_ROUND",
            "v05_06_Begindt_evenement": "01Jan2026:13:00:00",
            "IOL_TRAJECT_CD": "TP0",
        },
        {
            "Pseudo_ReisID": "TRIP_ROUND",
            "v05_06_Begindt_evenement": "01Jan2026:13:30:00",
            "IOL_TRAJECT_CD": "TP2",
        },
        {
            "Pseudo_ReisID": "TRIP_ROUND",
            "v05_06_Begindt_evenement": "01Jan2026:14:00:00",
            "IOL_TRAJECT_CD": "TP0",
        },
        # TRIP_UNSNAPPED (starts at TP_FAR > 250m from graph)
        {
            "Pseudo_ReisID": "TRIP_UNSNAPPED",
            "v05_06_Begindt_evenement": "01Jan2026:14:00:00",
            "IOL_TRAJECT_CD": "TP_FAR",
        },
        {
            "Pseudo_ReisID": "TRIP_UNSNAPPED",
            "v05_06_Begindt_evenement": "01Jan2026:14:30:00",
            "IOL_TRAJECT_CD": "TP2",
        },
        {
            "Pseudo_ReisID": "TRIP_UNSNAPPED",
            "v05_06_Begindt_evenement": "01Jan2026:15:00:00",
            "IOL_TRAJECT_CD": "TP3",
        },
    ]
    pd.DataFrame(volgorde_rows).to_csv(
        volgorde_path, sep=";", index=False, encoding="utf-8-sig"
    )
    return telpunten_path, reizen_path, volgorde_path


def test_timestamp_tie_prefers_object_over_blok(tmp_path: pathlib.Path) -> None:
    """BRUG/SLUIS takes precedence over BLOK at identical timestamps."""
    volgorde_path = tmp_path / "volgorde.csv"
    pd.DataFrame(
        [
            {
                "Pseudo_ReisID": "R1",
                "v05_06_Begindt_evenement": "31Jan2026:23:55:00",
                "IOL_TRAJECT_CD": "A",
            },
            {
                "Pseudo_ReisID": "R1",
                "v05_06_Begindt_evenement": "01Feb2026:00:10:00",
                "IOL_TRAJECT_CD": "B_BLOK",
            },
            {
                "Pseudo_ReisID": "R1",
                "v05_06_Begindt_evenement": "01Feb2026:00:10:00",
                "IOL_TRAJECT_CD": "B_BRUG",
            },
            {
                "Pseudo_ReisID": "R1",
                "v05_06_Begindt_evenement": "01Feb2026:00:30:00",
                "IOL_TRAJECT_CD": "C_SLUIS",
            },
            {
                "Pseudo_ReisID": "R1",
                "v05_06_Begindt_evenement": "01Feb2026:00:30:00",
                "IOL_TRAJECT_CD": "C_BLOK",
            },
        ]
    ).to_csv(volgorde_path, sep=";", index=False, encoding="utf-8-sig")

    types = {
        "A": "BLOK",
        "B_BLOK": "BLOK",
        "B_BRUG": "BRUG",
        "C_SLUIS": "SLUIS",
        "C_BLOK": "BLOK",
    }
    cleaned, stats = load_and_clean_volgorde(volgorde_path, types)

    assert list(cleaned["telpunt"]) == ["A", "B_BRUG", "C_SLUIS"]
    assert stats["blok_ties_dropped"] == 2


def test_match_waypoints_set_based_and_in_order_counts() -> None:
    """Extra modelled waypoints and local BLOK/BRUG swaps count as set hits."""
    cand_map = {
        "W1": frozenset({"E1"}),
        "W2": frozenset({"E2"}),
        "W3": frozenset({"E3"}),
    }

    # Extra edge E_EXTRA between E1 and E3 -> full match (set and in-order)
    hit, hit_ord, missed, first_missed, unmapped = match_waypoints(
        ["W1", "W3"], ["E1", "E_EXTRA", "E2", "E3"], cand_map
    )
    assert hit == 2
    assert hit_ord == 2
    assert missed == []
    assert first_missed is None
    assert unmapped == []

    # Local swap (e.g. BLOK registered before BRUG): set-based still matches, in-order is 1
    hit2, hit_ord2, missed2, first_missed2, _ = match_waypoints(
        ["W1", "W3"], ["E3", "E1"], cand_map
    )
    assert hit2 == 2
    assert hit_ord2 == 1
    assert missed2 == []
    assert first_missed2 is None

    # Genuine detour skipping W2 -> missed = ["W2"]
    hit3, _, missed3, first_missed3, _ = match_waypoints(
        ["W1", "W2", "W3"], ["E1", "E_DETOUR", "E3"], cand_map
    )
    assert hit3 == 2
    assert missed3 == ["W2"]
    assert first_missed3 == "W2"

    # Co-edge waypoint sharing edge with first_wp (e.g. Z06KT & Z06B1 on E_START)
    co_map = {
        "Z06KT": frozenset({"E_START"}),
        "Z06B1": frozenset({"E_START"}),
        "Z05OH": frozenset({"E_NEXT"}),
    }
    hit4, _, missed4, _, _ = match_waypoints(
        ["Z06B1"],
        ["E_NEXT"],
        co_map,
        first_wp="Z06KT",
        last_wp="Z05OH",
    )
    assert hit4 == 1
    assert missed4 == []


def test_split_out_of_domain_trip_sea_and_gap_distance() -> None:
    """Split on sea leg or long gap + large distance, but NOT on normal weekend pause."""
    snap_node = {"A": "N0", "B": "N1", "C": "N2", "D": "N3", "E": "N4"}
    obs_leg_cache = {
        # Normal inland leg (10 km)
        ("N0", "N1"): (10_000.0, ["E01"], None, False),
        # Weekend pause at nearby telpunt (8 km, 72h later) -> must NOT split
        ("N1", "N2"): (8_000.0, ["E12"], None, False),
        # Sea jump -> MUST split even if short time
        ("N2", "N3"): (40_000.0, ["E_SEA"], None, True),
        # Long gap (60h) + large distance (80 km) -> MUST split
        ("N3", "N4"): (80_000.0, ["E34"], None, False),
    }
    wps = ["A", "B", "C", "D", "E"]
    ts_str = ["t0", "t1", "t2", "t3", "t4"]
    ts_sec = [
        0,
        3600,  # +1h (normal)
        3600 + 72 * 3600,  # +72h, 8 km (weekend pause -> keep together)
        3600 + 76 * 3600,  # +4h, sea edge -> split!
        3600 + 136 * 3600,  # +60h, 80 km -> split!
    ]
    segs, n_sea, n_gap = _split_out_of_domain_trip(
        wps,
        ts_str,
        ts_sec,
        snap_node,
        obs_leg_cache,
        {},
        max_gap_hours=48.0,
        max_gap_dist_km=50.0,
    )
    assert [s[0] for s in segs] == [["A", "B", "C"], ["D"], ["E"]]
    assert n_sea == 1
    assert n_gap == 1


def test_validate_ivs_routes_end_to_end_synthetic(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End-to-end validation produces GeoParquet trip layers, summary GPKG, and reports."""
    # Force multi-chunk streaming to verify consistent Arrow schema across chunks
    monkeypatch.setattr(validate_mod, "PARQUET_CHUNK_SIZE", 2)

    graph_path, dtv_db, structures_lookup = _build_synthetic_network(tmp_path)
    telpunten_path, reizen_path, volgorde_path = _write_synthetic_csvs(tmp_path)
    out_dir = tmp_path / "out"

    summary = validate_ivs_routes(
        reizen_path=reizen_path,
        volgorde_path=volgorde_path,
        telpunten_path=telpunten_path,
        graph_path=graph_path,
        output_dir=out_dir,
        structures_lookup=structures_lookup,
        dtv_db=dtv_db,
    )

    # 3 evaluated trips: TRIP_MATCH_M2 (match), TRIP_DETOUR_MATCH_M8 (match), TRIP_MISMATCH_M2 (mismatch)
    assert summary["n_total"] == 7
    assert summary["n_evaluated"] == 3
    assert summary["n_match"] == 2
    assert summary["n_mismatch"] == 1
    assert summary["match_rate_pct"] == pytest.approx(200.0 / 3.0)
    assert summary["volgorde_stats"]["blank_id_rows"] == 1
    assert summary["volgorde_stats"]["blok_ties_dropped"] == 1

    # Verify GeoParquet trip layers and summary GeoPackage layers
    trips_pq_path = pathlib.Path(summary["trips_geoparquet"])
    obs_pq_path = pathlib.Path(summary["observed_routes_geoparquet"])
    gpkg_path = pathlib.Path(summary["gpkg_path"])
    assert trips_pq_path.exists()
    assert obs_pq_path.exists()
    assert gpkg_path.exists()

    trips_gdf = gpd.read_parquet(trips_pq_path).set_index("pseudo_reisid")
    obs_gdf = gpd.read_parquet(obs_pq_path)
    tp_gdf = gpd.read_file(gpkg_path, layer="telpunten").set_index("telpunt")
    edges_gdf = gpd.read_file(gpkg_path, layer="edges")

    assert len(trips_gdf) == 7
    assert len(obs_gdf) == 7
    assert len(tp_gdf) == 7
    assert len(edges_gdf) == 5

    # All layers have valid geometries where expected
    assert trips_gdf.geometry.notna().all()
    assert obs_gdf.geometry.notna().all()
    assert tp_gdf.geometry.notna().all()
    assert edges_gdf.geometry.notna().all()

    # Check individual trip statuses and attributes
    assert trips_gdf.loc["TRIP_MATCH_M2", "status"] == "match"
    assert trips_gdf.loc["TRIP_MATCH_M2", "observed_waypoints"] == "TP0,TP1_BRUG,TP3"
    assert "TP2" in trips_gdf.loc["TRIP_MATCH_M2", "modelled_waypoints"]
    assert trips_gdf.loc["TRIP_MATCH_M2", "segment"] == "Droge bulkvaart"
    assert trips_gdf.loc["TRIP_MATCH_M2", "modelled_distance_m"] == pytest.approx(
        15000.0
    )
    assert trips_gdf.loc["TRIP_MATCH_M2", "shared_distance_m"] == pytest.approx(15000.0)
    assert trips_gdf.loc["TRIP_MATCH_M2", "km_overlap_ratio"] == pytest.approx(1.0)

    assert trips_gdf.loc["TRIP_MISMATCH_M2", "status"] == "mismatch"
    assert trips_gdf.loc["TRIP_MISMATCH_M2", "first_missed_waypoint"] == "TP_ALT"
    assert trips_gdf.loc["TRIP_MISMATCH_M2", "observed_distance_m"] == pytest.approx(
        21000.0
    )
    assert trips_gdf.loc["TRIP_MISMATCH_M2", "modelled_distance_m"] == pytest.approx(
        15000.0
    )
    assert trips_gdf.loc["TRIP_MISMATCH_M2", "shared_distance_m"] == pytest.approx(
        5000.0
    )
    assert trips_gdf.loc["TRIP_MISMATCH_M2", "km_overlap_ratio"] == pytest.approx(
        5000.0 / 31000.0
    )
    assert 0.0 < summary["mean_km_overlap_pct"] < 100.0
    assert 0.0 < summary["km_match_rate_pct"] < 100.0

    assert trips_gdf.loc["TRIP_DETOUR_MATCH_M8", "status"] == "match"
    assert trips_gdf.loc[
        "TRIP_DETOUR_MATCH_M8", "modelled_distance_m"
    ] == pytest.approx(21000.0)
    assert trips_gdf.loc["TRIP_DETOUR_MATCH_M8", "penalty_total"] == pytest.approx(0.0)

    assert trips_gdf.loc["TRIP_NO_SK", "status"] == "no_sk_code"
    assert trips_gdf.loc["TRIP_SHORT", "status"] == "too_few_waypoints"
    assert trips_gdf.loc["TRIP_ROUND", "status"] == "round_trip"
    assert trips_gdf.loc["TRIP_UNSNAPPED", "status"] == "unsnapped_endpoint"

    # Telpunt stats
    assert tp_gdf.loc["TP_ALT", "missed_count"] == 1
    assert tp_gdf.loc["TP_ALT", "first_missed_count"] == 1
    assert not tp_gdf.loc["TP_FAR", "snapped"]

    # Reports exist and contain key sections
    md_path = pathlib.Path(summary["report_md"])
    html_path = pathlib.Path(summary["report_html"])
    assert md_path.exists()
    assert html_path.exists()
    md_text = md_path.read_text(encoding="utf-8")
    html_text = html_path.read_text(encoding="utf-8")
    assert "66.67%" in md_text
    assert "TP_ALT" in md_text
    assert "<table" in html_text


def test_snap_telpunten_lock_complex_includes_parallel_chamber() -> None:
    """A SLUIS telpunt snaps to all lock-chamber edges within snap_max_m."""
    G = nx.Graph()
    # Two parallel lock edges ~180 m apart (~0.0016 deg lat)
    G.add_node("A1", geometry=Point(5.00, 52.0000))
    G.add_node("A2", geometry=Point(5.01, 52.0000))
    G.add_node("B1", geometry=Point(5.00, 52.0016))
    G.add_node("B2", geometry=Point(5.01, 52.0016))
    G.add_node("C1", geometry=Point(5.00, 52.0010))
    G.add_node("C2", geometry=Point(5.01, 52.0010))
    G.add_edge(
        "A1",
        "A2",
        fis_id="LOCK_OLD",
        geometry=LineString([(5.00, 52.0000), (5.01, 52.0000)]),
    )
    G.add_edge(
        "B1",
        "B2",
        fis_id="LOCK_NEW",
        geometry=LineString([(5.00, 52.0016), (5.01, 52.0016)]),
    )
    G.add_edge(
        "C1",
        "C2",
        fis_id="NON_LOCK",
        geometry=LineString([(5.00, 52.0010), (5.01, 52.0010)]),
    )

    edges_gdf = validate_mod.extract_routable_edges(G)
    tp_gdf = gpd.GeoDataFrame(
        [{"telpunt": "M36SO", "type": "SLUIS", "geometry": Point(5.005, 52.0000)}],
        geometry="geometry",
        crs="EPSG:4326",
    ).to_crs(validate_mod.PROJECTED_CRS)

    snapped, _ = validate_mod.snap_telpunten_to_graph(
        tp_gdf,
        G,
        edges_gdf,
        snap_max_m=250.0,
        snap_tie_m=50.0,
        lock_edge_keys={"LOCK_OLD", "LOCK_NEW"},
    )
    assert snapped.loc["M36SO", "cand_keys"] == frozenset({"LOCK_OLD", "LOCK_NEW"})

    # Terneuzen multi-lock complex (>250m apart): snapping to one includes all three
    G_tz = nx.Graph()
    G_tz.add_node("W1", geometry=Point(3.81, 51.32))
    G_tz.add_node("W2", geometry=Point(3.82, 51.32))
    G_tz.add_edge(
        "W1", "W2", fis_id="12904", geometry=LineString([(3.81, 51.32), (3.82, 51.32)])
    )
    tz_edges = validate_mod.extract_routable_edges(G_tz)
    tz_tp = gpd.GeoDataFrame(
        [{"telpunt": "Z07TN", "type": "SLUIS", "geometry": Point(3.815, 51.32)}],
        geometry="geometry",
        crs="EPSG:4326",
    ).to_crs(validate_mod.PROJECTED_CRS)
    tz_snapped, _ = validate_mod.snap_telpunten_to_graph(
        tz_tp, G_tz, tz_edges, lock_edge_keys={"12904"}
    )
    assert tz_snapped.loc["Z07TN", "cand_keys"] == frozenset(
        {"12904", "59275567", "8823"}
    )


def test_weir_blocked_and_kss_navigable_in_assign() -> None:
    """Non-navigable STW weirs are penalized while navigable KSS retaining locks pass freely."""
    from fis.ivs.assign import PENALTY_WEIR, get_edge_constraints

    d_edge = {"length_m": 1000.0, "cemt_class": "VI_A"}
    ship_dims = {"beam": 11.4, "length": 110.0, "cemt": "VA"}

    stw_struct = {
        "chambers": [],
        "openings": [],
        "exceptional_structures": [
            {
                "id": "40575",
                "name": "Stuw Sambeek",
                "structure_type": "STW",
                "navigable": False,
            }
        ],
    }
    total_stw, _, by_src_stw = get_edge_constraints(d_edge, stw_struct, ship_dims)
    assert total_stw == pytest.approx(PENALTY_WEIR)
    assert by_src_stw["weir"] == pytest.approx(PENALTY_WEIR)

    kss_struct = {
        "chambers": [],
        "openings": [],
        "exceptional_structures": [
            {
                "id": "38127",
                "name": "Hartelkering",
                "structure_type": "KSS",
                "navigable": True,
            }
        ],
    }
    total_kss, _, by_src_kss = get_edge_constraints(d_edge, kss_struct, ship_dims)
    assert total_kss == pytest.approx(0.0)
    assert by_src_kss["weir"] == pytest.approx(0.0)


def test_cli_validate_help() -> None:
    """The `fis ivs validate` CLI command is registered and exposes expected options."""
    runner = CliRunner()
    result = runner.invoke(ivs_cli, ["validate", "--help"])
    assert result.exit_code == 0
    assert "--reizen" in result.output
    assert "--volgorde" in result.output
    assert "--telpunten" in result.output
    assert "--graph" in result.output
