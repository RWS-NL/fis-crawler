"""Command-line interface for FIS graph building."""

import logging
import pathlib

import click

from .build import build_graph
from .io import export_graph, load_fis_data

import json
import pickle
import networkx as nx
import geopandas as gpd
from shapely import wkt
from click.testing import CliRunner
from .integrate import find_geometric_border_connections, merge_graphs
from .validation import GraphValidator
from .schema import load_schema, apply_schema_mapping
from fis.utils import stringify_id
from .enrich import (
    load_fis_node_enrichments,
    build_fis_edge_enrichments,
    enrich_fis_graph,
    load_euris_sailing_speed,
    enrich_euris_with_speed,
)
from .euris import (
    concat_nodes,
    concat_sections,
    build_euris_graph,
    export_euris_graph,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@click.group()
def cli():
    """FIS Fairway Network Graph tools."""
    pass


@cli.command()
@click.option(
    "--export-dir",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/fis-export",
    help="Path to FIS export directory.",
)
@click.option(
    "--output-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/fis-graph",
    help="Output directory for FIS graph.",
)
def fis(export_dir: pathlib.Path, output_dir: pathlib.Path) -> None:
    """Build basic FIS graph (nodes/edges only)."""
    logger.info("Building FIS graph")
    sections, junctions = load_fis_data(export_dir)
    graph, filtered_sections, filtered_junctions = build_graph(sections, junctions)
    export_graph(graph, filtered_sections, filtered_junctions, output_dir)
    logger.info("FIS graph exported to %s", output_dir)


@cli.command()
@click.option(
    "--euris-export",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/euris-export",
    help="Path to EURIS export directory with Node_*.geojson and FairwaySection_*.geojson files.",
)
@click.option(
    "--output-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/euris-graph",
    help="Output directory for EURIS graph.",
)
def euris(euris_export: pathlib.Path, output_dir: pathlib.Path) -> None:
    """Build EURIS graph from crawled GeoJSON files."""

    logger.info("Building EURIS graph from %s", euris_export)

    node_gdf = concat_nodes(euris_export)
    section_gdf = concat_sections(euris_export)
    graph = build_euris_graph(node_gdf, section_gdf)
    export_euris_graph(graph, output_dir)

    logger.info("EURIS graph exported to %s", output_dir)


@cli.command()
@click.option(
    "--fis-graph",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/fis-graph",
)
@click.option(
    "--fis-export",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/fis-export",
)
@click.option(
    "--output-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/fis-enriched",
)
def enrich_fis(
    fis_graph: pathlib.Path, fis_export: pathlib.Path, output_dir: pathlib.Path
) -> None:
    """Enrich FIS graph with edge dimensions and node ISRS codes."""

    logger.info("Enriching FIS graph")

    # Load base graph
    with open(fis_graph / "graph.pickle", "rb") as f:
        graph = pickle.load(f)
    logger.info(
        "Loaded graph with %d nodes, %d edges",
        graph.number_of_nodes(),
        graph.number_of_edges(),
    )

    # Load enrichment data and apply
    datasets = load_fis_node_enrichments(fis_export)
    enrichment = build_fis_edge_enrichments(datasets)
    graph = enrich_fis_graph(
        graph,
        datasets["section"],
        edge_enrichments=enrichment,
        node_enrichments=datasets,
    )

    # Export
    output_dir = pathlib.Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    with open(output_dir / "graph.pickle", "wb") as f:
        pickle.dump(graph, f)

    # Export edges with enrichment as GeoJSON
    edge_data = []
    for u, v, attrs in graph.edges(data=True):
        row = {"source": u, "target": v, **attrs}
        if "geometry" in row and hasattr(row["geometry"], "wkt"):
            pass  # Keep geometry
        elif "geometry_wkt" in row:
            row["geometry"] = wkt.loads(row.pop("geometry_wkt"))
        edge_data.append(row)

    if not edge_data:
        raise ValueError("No edges found in graph to export.")
    edges_gdf = gpd.GeoDataFrame(edge_data, crs="EPSG:4326")
    edges_gdf["source"] = edges_gdf["source"].astype(str)
    edges_gdf["target"] = edges_gdf["target"].astype(str)
    edges_gdf.to_file(output_dir / "edges.geojson", driver="GeoJSON")
    edges_gdf.to_parquet(
        output_dir / "edges.geoparquet",
        schema_version="1.1.0",
        geometry_encoding="geoarrow",
    )
    logger.info("Exported %d enriched edges", len(edges_gdf))

    # Export nodes with enrichment as GeoJSON/GeoParquet
    node_data = []
    for node, attrs in graph.nodes(data=True):
        row = {"id": node, **attrs}
        if "geometry" in row and hasattr(row["geometry"], "wkt"):
            pass  # Keep geometry
        elif "geometry_wkt" in row:
            row["geometry"] = wkt.loads(row.pop("geometry_wkt"))
        node_data.append(row)

    if not node_data:
        raise ValueError("No nodes found in graph to export.")
    nodes_gdf = gpd.GeoDataFrame(node_data, crs="EPSG:4326")
    nodes_gdf["id"] = nodes_gdf["id"].astype(str)
    nodes_gdf.to_file(output_dir / "nodes.geojson", driver="GeoJSON")
    nodes_gdf.to_parquet(
        output_dir / "nodes.geoparquet",
        schema_version="1.1.0",
        geometry_encoding="geoarrow",
    )
    logger.info("Exported %d enriched nodes", len(nodes_gdf))

    # Summary with enrichment stats
    enriched_edges = sum(1 for _, _, d in graph.edges(data=True) if "cemt_class" in d)
    summary = {
        "num_nodes": graph.number_of_nodes(),
        "num_edges": graph.number_of_edges(),
        "num_connected_components": nx.number_connected_components(graph),
        "edges_with_cemt": enriched_edges,
    }
    with open(output_dir / "summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    logger.info("FIS enriched graph exported to %s", output_dir)


@cli.command()
@click.option(
    "--euris-dir",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/euris-graph",
)
@click.option(
    "--euris-export",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/euris-export",
)
@click.option(
    "--output-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/euris-enriched",
)
def enrich_euris(
    euris_dir: pathlib.Path, euris_export: pathlib.Path, output_dir: pathlib.Path
) -> None:
    """Enrich EURIS graph with SailingSpeed attributes."""

    logger.info("Enriching EURIS graph with sailing speed")

    # Load graph
    with open(euris_dir / "graph.pickle", "rb") as f:
        graph = pickle.load(f)

    # Load and apply sailing speed
    sailing_speed = load_euris_sailing_speed(euris_export)
    graph = enrich_euris_with_speed(graph, sailing_speed)

    # Export enriched graph
    output_dir = pathlib.Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    with open(output_dir / "graph.pickle", "wb") as f:
        pickle.dump(graph, f)

    summary = {
        "num_nodes": graph.number_of_nodes(),
        "num_edges": graph.number_of_edges(),
        "num_connected_components": nx.number_connected_components(graph),
        "enrichment": ["sailing_speed"],
    }
    with open(output_dir / "summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    logger.info("EURIS enriched graph at %s", output_dir)

    # Export nodes as geoparquet and geojson
    node_data = []
    for node_id, attrs in graph.nodes(data=True):
        row = {"node_id": node_id}
        for k, v in attrs.items():
            if isinstance(v, (list, dict)):
                continue
            if hasattr(v, "wkt"):  # Geometry object
                if k == "geometry":
                    row["geometry"] = v
            elif k == "geometry_wkt":
                row["geometry"] = wkt.loads(v)
            else:
                row[k] = v
        node_data.append(row)

    if node_data:
        nodes_gdf = gpd.GeoDataFrame(node_data, crs="EPSG:4326")
        nodes_gdf.to_parquet(output_dir / "nodes.geoparquet")
        nodes_gdf.to_file(output_dir / "nodes.geojson", driver="GeoJSON")
        logger.info("Exported %d EURIS nodes", len(nodes_gdf))

    # Export edges as geoparquet and geojson
    edge_data = []
    for u, v, attrs in graph.edges(data=True):
        row = {"source": u, "target": v, **attrs}
        if "geometry_wkt" in row:
            row["geometry"] = wkt.loads(row.pop("geometry_wkt"))
        elif "geometry" in row and isinstance(row["geometry"], str):
            row["geometry"] = wkt.loads(row["geometry"])

        edge_data.append(row)

    if edge_data:
        edges_gdf = gpd.GeoDataFrame(edge_data, crs="EPSG:4326")
        edges_gdf.to_parquet(output_dir / "edges.geoparquet")
        edges_gdf.to_file(output_dir / "edges.geojson", driver="GeoJSON")
        logger.info("Exported %d EURIS edges", len(edges_gdf))


@cli.command()
@click.option(
    "--fis-enriched",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/fis-enriched",
)
@click.option(
    "--euris-enriched",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/euris-enriched",
)
@click.option(
    "--output-dir",
    type=click.Path(path_type=pathlib.Path),
    default="output/merged-graph",
)
def merge(
    fis_enriched: pathlib.Path,
    euris_enriched: pathlib.Path,
    output_dir: pathlib.Path,
) -> None:
    """Merge FIS and EURIS graphs via border nodes."""

    logger.info("Merging FIS and EURIS graphs")

    with open(fis_enriched / "graph.pickle", "rb") as f:
        fis = pickle.load(f)
    with open(euris_enriched / "graph.pickle", "rb") as f:
        euris = pickle.load(f)

    connections = find_geometric_border_connections(fis, euris)
    merged = merge_graphs(fis, euris, connections)

    # Apply schema harmonization (rename attributes to canonical EURIS schema)

    schema = load_schema(pathlib.Path("config/schema.toml"))
    merged = apply_schema_mapping(merged, schema)
    schema_version = schema.get("meta", {}).get("version", "unknown")
    logger.info("Applied schema mapping version %s", schema_version)

    output_dir = pathlib.Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    with open(output_dir / "graph.pickle", "wb") as f:
        pickle.dump(merged, f)

    # Export nodes as geoparquet and geojson
    node_data = []
    skip_cols = {
        "euris_nodes",
        "geometry_wkt",
        "Geometry",
    }  # Skip non-serializable and duplicated cols
    schema = load_schema(pathlib.Path("config/schema.toml"))
    id_cols = schema.get("identifiers", {}).get("columns", [])

    for node_id, attrs in merged.nodes(data=True):
        row = {"node_id": node_id}

        # 1. Extract geometry and enforce it is a shapely object
        geom = attrs.get("geometry")
        if isinstance(geom, str):
            raise ValueError(
                f"Node {node_id} has WKT string geometry. Expected Shapely object."
            )

        row["geometry"] = geom

        # 2. Extract remaining attributes
        for k, v in attrs.items():
            if k in skip_cols or k == "geometry" or isinstance(v, (list, dict)):
                continue
            row[k] = v

        # Standardize IDs
        for col in id_cols:
            if col in row:
                row[col] = stringify_id(row[col])

        # Type cleanup for known columns
        if "vplnpoint" in row and row["vplnpoint"] is not None:
            row["vplnpoint"] = str(row["vplnpoint"]).split(".")[0]
            if row["vplnpoint"].lower() in ["true", "yes"]:
                row["vplnpoint"] = "1"
            elif row["vplnpoint"].lower() in ["false", "no"]:
                row["vplnpoint"] = "0"

        node_data.append(row)

    if not node_data:
        raise ValueError("No nodes found in merged graph to export.")
    # Explicitly specify geometry column
    nodes_gdf = gpd.GeoDataFrame(node_data, geometry="geometry", crs="EPSG:4326")
    nodes_gdf.to_parquet(output_dir / "nodes.geoparquet")
    nodes_gdf.to_file(output_dir / "nodes.geojson", driver="GeoJSON")
    logger.info("Exported %d harmonized nodes", len(nodes_gdf))

    # Export edges as geoparquet and geojson
    edge_data = []
    for u, v, attrs in merged.edges(data=True):
        row = {"source": u, "target": v}

        # 1. Extract geometry and enforce it is a shapely object
        geom = attrs.get("geometry")
        if isinstance(geom, str):
            raise ValueError(
                f"Edge ({u}, {v}) has WKT string geometry. Expected Shapely object."
            )

        row["geometry"] = geom

        # 2. Extract remaining attributes
        for k, v in attrs.items():
            if k in skip_cols or k == "geometry" or isinstance(v, (list, dict)):
                continue
            row[k] = v

        # Standardize IDs
        for col in id_cols:
            if col in row:
                row[col] = stringify_id(row[col])

        edge_data.append(row)

    if not edge_data:
        raise ValueError("No edges found in merged graph to export.")
    edges_gdf = gpd.GeoDataFrame(edge_data, geometry="geometry", crs="EPSG:4326")
    edges_gdf.to_parquet(output_dir / "edges.geoparquet")
    edges_gdf.to_file(output_dir / "edges.geojson", driver="GeoJSON")
    logger.info("Exported %d harmonized edges", len(edges_gdf))

    summary = {
        "num_nodes": merged.number_of_nodes(),
        "num_edges": merged.number_of_edges(),
        "num_connected_components": nx.number_connected_components(merged),
        "border_connections": len(connections),
        "schema_version": schema_version,
    }
    with open(output_dir / "summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    # Export border connections for inspection
    # Convert list of dicts to GeoDataFrame
    # Keys: foreign_node, foreign_cc, bridgehead_node, fis_node, distance

    border_rows = []
    for c in connections:
        # Get geometry from bridgehead node
        bh_node = euris.nodes[c["bridgehead_node"]]
        geom = None
        if "geometry" in bh_node:
            geom = bh_node["geometry"]

        border_rows.append(
            {
                "fis_junction_id": c["fis_node"],
                "euris_node_id": c["foreign_node"],
                "bridgehead": c["bridgehead_node"],
                "distance": c["distance"],
                "geometry": geom,
            }
        )

    if border_rows:
        border_gdf = gpd.GeoDataFrame(border_rows, crs="EPSG:4326")
        border_gdf.to_file(output_dir / "border_connections.geojson", driver="GeoJSON")
        logger.info("Exported %d geometric border connections", len(border_gdf))

    logger.info("Merged graph exported to %s", output_dir)


@cli.command()
@click.option(
    "--graph",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="output/merged-graph/graph.pickle",
    help="Path to graph pickle file to validate.",
)
@click.option(
    "--schema",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default="config/schema.toml",
    help="Path to schema configuration.",
)
@click.option(
    "--output-file",
    type=click.Path(path_type=pathlib.Path),
    default="output/validation_report.md",
    help="Output path for the Markdown report.",
)
def validate(
    graph: pathlib.Path, schema: pathlib.Path, output_file: pathlib.Path
) -> None:
    """Validate the graph and generate a report."""

    logger.info("Loading graph from %s", graph)
    with open(graph, "rb") as f:
        g = pickle.load(f)

    validator = GraphValidator(g, schema)

    # Run checks
    validator.check_statistics()
    validator.check_border_integrity()
    validator.check_schema_compliance()
    validator.check_critical_connections()
    validator.check_dropins()
    validator.check_edge_geometry()
    validator.check_harbours()
    validator.check_edge_keys()
    validator.check_structure_lookup()
    validator.check_data_quality()

    # Generate report
    report = validator.generate_markdown_report()

    output_file.parent.mkdir(parents=True, exist_ok=True)
    with open(output_file, "w", encoding="utf-8") as f:
        f.write(report)

    logger.info("Validation report written to %s", output_file)


@cli.command()
def all() -> None:
    """Run full pipeline: fis -> euris -> enrich -> merge."""
    runner = CliRunner()

    for cmd in [fis, euris, enrich_fis, enrich_euris, merge, validate]:
        logger.info("Running: %s", cmd.name)
        result = runner.invoke(cmd)
        if result.exit_code != 0:
            logger.error("Failed: %s", result.output)
            raise click.ClickException(f"Command {cmd.name} failed")


if __name__ == "__main__":
    cli()
