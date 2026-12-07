"""Bridge administrative collection CLI commands (Stage 3)."""

import logging
import pathlib
from typing import Dict, List

import click
import geopandas as gpd

from fis import utils
from fis.bridge.core import collect_bridge_complexes
from fis.lock.core import load_data

logger = logging.getLogger(__name__)

CRS = "EPSG:4326"


@click.group(name="bridge")
def cli():
    """Bridge graph commands."""
    pass


def build_bridge_features(complexes: List[Dict]) -> List[Dict]:
    """Convert bridge complexes into GeoJSON features."""
    features = []
    for c in complexes:
        # 1. Main Bridge Node/Polygon
        # Ensure it has an ID
        bid = c.get("id")
        if not bid:
            continue

        features.append(
            {
                "type": "Feature",
                "geometry": c.get("geometry"),
                "properties": {
                    "id": bid,
                    "feature_type": "bridge",
                    "name": c.get("name"),
                    "related_building_complex_name": c.get(
                        "related_building_complex_name"
                    ),
                },
            }
        )

        # 2. Openings
        for op in c.get("openings", []):
            op_id = op.get("id")
            if op_id:
                features.append(
                    {
                        "type": "Feature",
                        "geometry": op.get("geometry"),
                        "properties": op
                        | {
                            "feature_type": "bridge_opening",
                            "bridge_id": bid,
                        },
                    }
                )

    return features


def _geom_from_feature(f):
    from shapely import wkt

    geom = f.get("geometry")
    if isinstance(geom, str):
        return wkt.loads(geom)
    elif isinstance(geom, dict):
        from shapely.geometry import shape

        return shape(geom)
    return geom


def build_bridges_gdf(complexes) -> gpd.GeoDataFrame:
    features = build_bridge_features(complexes)
    rows = [
        f["properties"] | {"geometry": _geom_from_feature(f)}
        for f in features
        if f["properties"].get("feature_type") == "bridge"
    ]
    if not rows:
        return gpd.GeoDataFrame(columns=["id", "name", "geometry"], crs=CRS)
    return gpd.GeoDataFrame(rows, geometry="geometry", crs=CRS)


def build_openings_gdf(complexes) -> gpd.GeoDataFrame:
    features = build_bridge_features(complexes)
    rows = [
        f["properties"] | {"geometry": _geom_from_feature(f)}
        for f in features
        if f["properties"].get("feature_type") == "bridge_opening"
    ]
    if not rows:
        return gpd.GeoDataFrame(
            columns=["id", "bridge_id", "dim_width", "dim_height", "geometry"], crs=CRS
        )
    return gpd.GeoDataFrame(rows, geometry="geometry", crs=CRS)


@cli.command()
@click.option(
    "--export-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/fis-export",
    help="Directory containing FIS parquet exports.",
)
@click.option(
    "--disk-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/disk-export",
    help="Directory containing DISK parquet exports.",
)
@click.option(
    "--output-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/bridge-schematization",
    help="Output directory.",
)
def schematize(
    export_dir: pathlib.Path,
    disk_dir: pathlib.Path,
    output_dir: pathlib.Path,
) -> None:
    """Stage 3: Collect administrative bridge complexes and write bridge_complexes.json."""
    data = load_data(export_dir, disk_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    result = collect_bridge_complexes(data)
    utils.dump_json_artifact(result, output_dir / "bridge_complexes.json")

    utils.save_gdf_outputs(build_bridges_gdf(result), output_dir, "bridge")
    utils.save_gdf_outputs(build_openings_gdf(result), output_dir, "opening")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    cli()
