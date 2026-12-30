import pathlib
import click
from .process import process_ivs_data
from .assign import assign_traffic
from .validate import (
    DEFAULT_MAX_GAP_DIST_KM,
    DEFAULT_MAX_GAP_HOURS,
    SNAP_MAX_M,
    SNAP_TIE_M,
    validate_ivs_routes,
)


@click.group()
def cli():
    """IVS Shipping Data tools."""
    pass


@cli.command()
@click.option(
    "--downloads-dir",
    type=click.Path(
        exists=True, file_okay=False, dir_okay=True, path_type=pathlib.Path
    ),
    default="output/ivs-downloads",
    help="Path to directory containing weekmonitor ZIP files.",
)
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False, dir_okay=True, path_type=pathlib.Path),
    default="output/ivs-partitioned",
    help="Path to output directory for partitioned Parquet files.",
)
def process(downloads_dir: pathlib.Path, output_dir: pathlib.Path) -> None:
    """Process downloaded IVS weekmonitor ZIP files into partitioned Parquet files."""
    click.echo("Starting IVS data processing...")
    click.echo(f"Downloads directory: {downloads_dir}")
    click.echo(f"Output directory:    {output_dir}")
    process_ivs_data(downloads_dir, output_dir)
    click.echo("IVS data processing finished successfully.")


@cli.command()
@click.option(
    "--graph-path",
    type=click.Path(
        exists=True, file_okay=True, dir_okay=False, path_type=pathlib.Path
    ),
    default="output/dropins-fis-detailed/graph.pickle",
    help="Path to the detailed dropins graph pickle file.",
)
@click.option(
    "--base-graph",
    type=click.Path(
        exists=True, file_okay=True, dir_okay=False, path_type=pathlib.Path
    ),
    default="output/merged-graph/graph.pickle",
    help="Path to the base merged graph pickle file.",
)
@click.option(
    "--ivs-dir",
    type=click.Path(
        exists=False, file_okay=False, dir_okay=True, path_type=pathlib.Path
    ),
    default="output/ivs-partitioned",
    help="Path to partitioned IVS parquet files.",
)
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False, dir_okay=True, path_type=pathlib.Path),
    default="output/ivs-assignment",
    help="Path to output directory for traffic assignment datasets.",
)
@click.option(
    "--year",
    type=int,
    default=None,
    help="Year of the IVS voyages to route.",
)
@click.option(
    "--month",
    type=int,
    default=None,
    help="Month of the IVS voyages to route.",
)
def assign(
    graph_path: pathlib.Path,
    base_graph: pathlib.Path,
    ivs_dir: pathlib.Path,
    output_dir: pathlib.Path,
    year: int | None,
    month: int | None,
) -> None:
    """Assign IVS voyages to the detailed waterway network with optimal routing."""
    # Resolve correct default for ivs_dir if fbaart scratch is used
    if (
        not ivs_dir.exists()
        and pathlib.Path("/scratch-shared/fbaart/data/ivs/partitioned").exists()
    ):
        ivs_dir = pathlib.Path("/scratch-shared/fbaart/data/ivs/partitioned")

    click.echo("Starting IVS traffic assignment routing...")
    click.echo(f"Detailed Graph: {graph_path}")
    click.echo(f"Base Graph:     {base_graph}")
    click.echo(f"IVS Directory:  {ivs_dir}")
    click.echo(f"Output Dir:     {output_dir}")
    if year is not None and month is not None:
        click.echo(f"Period:         {year}-{month:02d}")
    else:
        click.echo("Period:         All files in directory")

    assign_traffic(graph_path, base_graph, ivs_dir, output_dir, year, month)
    click.echo("IVS traffic assignment finished successfully.")


@cli.command()
@click.option(
    "--reizen",
    "reizen_path",
    type=click.Path(
        exists=True, file_okay=True, dir_okay=False, path_type=pathlib.Path
    ),
    required=True,
    help="Path to IVS reizenbestand CSV (e.g. reference/volgorde/IVS_Reizenbestand_2026.csv).",
)
@click.option(
    "--volgorde",
    "volgorde_path",
    type=click.Path(
        exists=True, file_okay=True, dir_okay=False, path_type=pathlib.Path
    ),
    required=True,
    help="Path to IVS volgorde CSV (e.g. reference/volgorde/IVS_Reizenbestand_2026_volgorde.csv).",
)
@click.option(
    "--telpunten",
    "telpunten_path",
    type=click.Path(
        exists=True, file_okay=True, dir_okay=False, path_type=pathlib.Path
    ),
    required=True,
    help="Path to telpunten CSV (e.g. reference/volgorde/Telpunten_20260717.csv).",
)
@click.option(
    "--graph",
    "graph_path",
    type=click.Path(
        exists=True, file_okay=True, dir_okay=False, path_type=pathlib.Path
    ),
    default="output/fis-enriched/graph.pickle",
    show_default=True,
    help="Path to the routable graph pickle (default: fis-enriched).",
)
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False, dir_okay=True, path_type=pathlib.Path),
    default="output/ivs-validation",
    show_default=True,
    help="Output directory for GeoPackage and Markdown/HTML reports.",
)
@click.option(
    "--reference-dir",
    type=click.Path(
        exists=True, file_okay=False, dir_okay=True, path_type=pathlib.Path
    ),
    default="reference",
    show_default=True,
    help="Directory containing ship type reference data.",
)
@click.option(
    "--snap-max-m",
    type=float,
    default=SNAP_MAX_M,
    show_default=True,
    help="Maximum snap distance (m) from a telpunt to a graph edge.",
)
@click.option(
    "--snap-tie-m",
    type=float,
    default=SNAP_TIE_M,
    show_default=True,
    help="Tie tolerance (m) above nearest edge distance for candidate edges.",
)
@click.option(
    "--max-gap-hours",
    type=float,
    default=DEFAULT_MAX_GAP_HOURS,
    show_default=True,
    help="Split trip on gaps exceeding this duration when distance also exceeds --max-gap-dist-km.",
)
@click.option(
    "--max-gap-dist-km",
    type=float,
    default=DEFAULT_MAX_GAP_DIST_KM,
    show_default=True,
    help="Minimum distance (km) across a time gap to trigger an out-of-domain trip split.",
)
def validate(
    reizen_path: pathlib.Path,
    volgorde_path: pathlib.Path,
    telpunten_path: pathlib.Path,
    graph_path: pathlib.Path,
    output_dir: pathlib.Path,
    reference_dir: pathlib.Path,
    snap_max_m: float,
    snap_tie_m: float,
    max_gap_hours: float,
    max_gap_dist_km: float,
) -> None:
    """Validate IVS route assignment between first and last observed telpunt."""
    click.echo("Starting IVS route validation...")
    click.echo(f"Reizen:    {reizen_path}")
    click.echo(f"Volgorde:  {volgorde_path}")
    click.echo(f"Telpunten: {telpunten_path}")
    click.echo(f"Graph:     {graph_path}")
    click.echo(f"Output:    {output_dir}")

    summary = validate_ivs_routes(
        reizen_path=reizen_path,
        volgorde_path=volgorde_path,
        telpunten_path=telpunten_path,
        graph_path=graph_path,
        output_dir=output_dir,
        reference_dir=reference_dir,
        snap_max_m=snap_max_m,
        snap_tie_m=snap_tie_m,
        max_gap_hours=max_gap_hours,
        max_gap_dist_km=max_gap_dist_km,
    )
    click.echo(
        f"Route match rate: {summary['match_rate_pct']:.2f}% "
        f"({summary['n_match']:,} / {summary['n_evaluated']:,} evaluated trips; "
        f"target {summary['target_pct']:.0f}%)"
    )
    click.echo(
        f"Km-based metrics: mean overlap = {summary['mean_km_overlap_pct']:.2f}%, "
        f"km-weighted match = {summary['km_match_rate_pct']:.2f}%"
    )
    click.echo(f"Trips GeoParquet:    {summary['trips_geoparquet']}")
    click.echo(f"Observed GeoParquet: {summary['observed_routes_geoparquet']}")
    click.echo(f"Summary GeoPackage:  {summary['gpkg_path']}")
    click.echo(f"Report MD:           {summary['report_md']}")
    click.echo(f"Report HTML:         {summary['report_html']}")
