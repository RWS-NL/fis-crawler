"""Lock administrative collection CLI commands (Stage 3)."""

import logging
import pathlib

import click

from fis import utils
from fis.lock.core import collect_lock_complexes, load_data
from fis.lock.graph import (
    build_chambers_gdf,
    build_locks_gdf,
    build_subchambers_gdf,
)

logger = logging.getLogger(__name__)


@click.group()
def cli():
    """Lock schematization commands."""
    pass


@cli.command()
@click.option(
    "--export-dir",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/fis-export",
    help="Directory containing input parquet files.",
)
@click.option(
    "--disk-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/disk-export",
    help="Directory containing exported DISK parquet files.",
)
@click.option(
    "--output-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/lock-schematization",
    help="Output directory.",
)
def schematize(
    export_dir: pathlib.Path,
    disk_dir: pathlib.Path,
    output_dir: pathlib.Path,
) -> None:
    """Stage 3: Collect administrative lock complexes and write lock_complexes.json."""
    data = load_data(export_dir, disk_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    result = collect_lock_complexes(data)
    utils.dump_json_artifact(result, output_dir / "lock_complexes.json")

    if not result:
        return

    utils.save_gdf_outputs(build_locks_gdf(result), output_dir, "lock")
    utils.save_gdf_outputs(build_chambers_gdf(result), output_dir, "chamber")
    utils.save_gdf_outputs(build_subchambers_gdf(result), output_dir, "subchamber")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    cli()
