import json
import click
import pathlib
import logging

from fis import utils
from fis.dropins.core import build_integrated_dropins_graph
from fis.dropins.integrate import integrate_complexes

logger = logging.getLogger(__name__)


@click.group(name="dropins")
def dropins_cli():
    """Tools for integrated drop-ins in FIS."""
    pass


@dropins_cli.command()
@click.option(
    "--lock-json",
    type=click.Path(exists=True, dir_okay=False, path_type=pathlib.Path),
    default="output/lock-schematization/lock_complexes.json",
    help="Administrative lock_complexes.json from lock collection.",
)
@click.option(
    "--bridge-json",
    type=click.Path(exists=True, dir_okay=False, path_type=pathlib.Path),
    default="output/bridge-schematization/bridge_complexes.json",
    help="Administrative bridge_complexes.json from bridge collection.",
)
@click.option(
    "--export-dir",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/fis-export",
)
@click.option(
    "--disk-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/disk-export",
)
@click.option(
    "--base-graph",
    type=click.Path(exists=True, dir_okay=False, path_type=pathlib.Path),
    default=None,
    help="Base network graph pickle used for domain traversal and orientation.",
)
@click.option(
    "--output-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/lock-integration",
)
def integrate(
    lock_json: pathlib.Path,
    bridge_json: pathlib.Path,
    export_dir: pathlib.Path,
    disk_dir: pathlib.Path,
    base_graph: pathlib.Path,
    output_dir: pathlib.Path,
) -> None:
    """Run spatial enrichment, boundary detection, and bridge-to-lock integration."""
    import pickle
    from fis.lock.core import load_data

    with open(lock_json, "r", encoding="utf-8") as f:
        admin_locks = json.load(f)
    with open(bridge_json, "r", encoding="utf-8") as f:
        admin_bridges = json.load(f)
    data = load_data(export_dir, disk_dir)

    loaded_base_graph = None
    if base_graph is not None:
        with open(base_graph, "rb") as f:
            loaded_base_graph = pickle.load(f)

    integrate_complexes(
        admin_locks,
        admin_bridges,
        data,
        base_graph=loaded_base_graph,
        output_dir=output_dir,
    )


@dropins_cli.command()
@click.option(
    "--export-dir",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/fis-export",
)
@click.option(
    "--disk-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/disk-export",
)
@click.option(
    "--output-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/dropins-schematization",
)
@click.option(
    "--bbox",
    type=str,
    help="Bounding box to filter by coordinates in 'minx,miny,maxx,maxy' (EPSG:4326). Useful for fast iteration.",
    default=None,
)
@click.option(
    "--mode",
    type=click.Choice(["detailed", "simplified"]),
    default="detailed",
    help="Level of detail for the schematization. 'detailed' (default) preserves all structure-associated subgraphs; 'simplified' represents all bridges and locks as single edges.",
)
@click.option(
    "--include-berths/--no-berths",
    default=False,
    help="Include berths as nodes and access edges in the graph. Caution: This adds many extra edges.",
)
@click.option(
    "--include-harbours/--no-harbours",
    default=True,
    help="Include harbours (vinharbour, with UN/LOCODEs) as leaf nodes and access edges (default: enabled for source='fis').",
)
@click.option(
    "--include-exceptional-structures/--no-exceptional-structures",
    default=True,
    help="Include exceptional navigational structures (STW weirs) as non-navigable barrier nodes by default (default: enabled for source='fis').",
)
@click.option(
    "--source",
    type=click.Choice(["fis", "euris"]),
    default="fis",
    help="Data source to use for schematization. 'fis' (default) uses Dutch FIS/DISK data; 'euris' uses European data.",
)
@click.option(
    "--base-graph",
    type=click.Path(exists=True, dir_okay=False, path_type=pathlib.Path),
    default=None,
    help="Optional enriched/merged graph.pickle to splice drop-ins into, preserving enriched attributes and border links.",
)
@click.option(
    "--integrated-json",
    type=click.Path(exists=True, dir_okay=False, path_type=pathlib.Path),
    default=None,
    help="Optional integrated_complexes.json to reuse pre-integrated locks and bridges.",
)
def schematize(
    export_dir,
    disk_dir,
    output_dir,
    bbox,
    mode,
    include_berths,
    include_harbours,
    include_exceptional_structures,
    source,
    base_graph,
    integrated_json,
):
    """Integrate locks and bridges into fairways globally."""
    bbox_tuple = None
    if bbox:
        try:
            bbox_tuple = tuple(map(float, bbox.split(",")))
            if len(bbox_tuple) != 4:
                raise ValueError
        except Exception:
            raise click.BadParameter("BBox must be 'minx,miny,maxx,maxy'")

    from fis.dropins.euris_io import load_dropins_with_explicit_linking

    harbours = []
    exceptional_structures = []
    if source == "euris":
        (
            lock_complexes,
            bridge_complexes,
            terminals,
            berths,
            sections,
            openings,
        ) = load_dropins_with_explicit_linking(export_dir, bbox=bbox_tuple)
    else:
        from fis.dropins.io import df_to_wkt_records
        from fis.lock.core import _read_geo_or_parquet

        if integrated_json is None:
            default_integ = pathlib.Path(
                "output/lock-integration/integrated_complexes.json"
            )
            if not default_integ.exists():
                raise click.BadParameter(
                    f"Integrated complexes JSON not found at '{default_integ}'. Run 'fis dropins integrate' first or pass --integrated-json.",
                    param_hint="--integrated-json",
                )
            integrated_json = default_integ

        if base_graph is None:
            default_graph = pathlib.Path("output/merged-graph/graph.pickle")
            if not default_graph.exists():
                raise click.BadParameter(
                    f"Base graph not found at '{default_graph}'. Run 'fis graph merge' first or pass --base-graph.",
                    param_hint="--base-graph",
                )
            base_graph = default_graph

        with open(integrated_json, "r", encoding="utf-8") as f:
            integrated = json.load(f)
        lock_complexes = integrated.get("locks", [])
        bridge_complexes = integrated.get("bridges", [])
        schema = utils.load_schema()
        sections = utils.normalize_attributes(
            _read_geo_or_parquet(export_dir, "section"), "sections", schema
        )
        openings = utils.normalize_attributes(
            _read_geo_or_parquet(export_dir, "opening"), "openings", schema
        )
        terminals = df_to_wkt_records(_read_geo_or_parquet(export_dir, "terminal"))
        berths = df_to_wkt_records(_read_geo_or_parquet(export_dir, "berth"))
        if include_harbours:
            from fis.dropins.harbours import load_harbour_dropins

            harbours = load_harbour_dropins(export_dir, sections, bbox=bbox_tuple)
        if include_exceptional_structures:
            from fis.dropins.exceptional_structures import (
                load_exceptional_structure_dropins,
            )

            exceptional_structures = load_exceptional_structure_dropins(
                export_dir, sections, bbox=bbox_tuple
            )

    loaded_base_graph = None
    if base_graph is not None:
        import pickle

        with open(base_graph, "rb") as f:
            loaded_base_graph = pickle.load(f)

    build_integrated_dropins_graph(
        lock_complexes,
        bridge_complexes,
        terminals,
        berths,
        sections,
        openings,
        output_dir,
        mode=mode,
        include_berths=include_berths,
        harbours=harbours,
        include_harbours=include_harbours,
        base_graph=loaded_base_graph,
        exceptional_structures=exceptional_structures,
        include_exceptional_structures=include_exceptional_structures,
    )
