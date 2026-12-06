# Integrated Drop-ins

This module handles the global integration of locks, bridges, terminals, and berths into the fairway network. It uses a `FairwaySplicer` to modify the base fairway segments and inject detailed (or simplified) subgraphs.

## Features

- **Global Splicing**: Handles overlapping structures and ensures topological consistency.
- **Embedded Structures**: Automatically identifies bridges that are part of a lock complex.
- **Variable Detail**: Supports `detailed` (chamber-level locks and bridge openings) and `simplified` (single-edge) schematization.
- **Optional Integration**: Berths and terminals can be optionally included.

## Usage

```bash
uv run python -m fis.cli dropins schematize
```

### Options

| Option | Default | Description |
|--------|---------|-------------|
| `--source` | `fis` | Data source: `fis` (Dutch DISK) or `euris` (European) |
| `--mode` | `detailed` | `detailed` or `simplified` |
| `--include-berths` | `False` | Whether to include berths in the graph |
| `--include-harbours` | `True` | Whether to include harbours (`vinharbour`, with UN/LOCODEs) in the graph |
| `--base-graph` | `None` | Optional enriched/merged `graph.pickle` to splice drop-ins onto |
| `--bbox` | `None` | Filter by bounding box `minx,miny,maxx,maxy` |

## Base Graph Mode (`--base-graph`)

The **base graph** is the enriched fairway network (`fis-enriched/graph.pickle` or `merged-graph/graph.pickle`) containing fairway attributes (`cemt_class`, `calspeed_*`, `dim_*`, `route_km_*`, `locode`) and `BORDER` links between FIS and EURIS, **before** local structures (lock chambers, bridge openings, berths, terminals, harbours) are spliced into it.

- **Without `--base-graph`:** `dropins schematize` builds a standalone graph from raw `section` geometries (without fairway enrichments or cross-border links).
- **With `--base-graph`:** `dropins schematize` uses the enriched/merged graph as its base, splices only the sections that carry drop-ins, copies all enriched attributes onto the resulting `approach_or_exit` segments, and leaves all other edges and `BORDER` connections untouched. This lets you build the base graph once and derive either `simplified` (macroscopic assignment) or `detailed` (chamber-level simulation) networks on top of it.

![Base Graph vs. Drop-in Spliced Graph (Oranjesluizen, Amsterdam)](../../docs/images/base_graph_vs_spliced.png)

## Output Files

Located in `output/dropins-schematization/` (or user-defined):
- `nodes.geoparquet` / `.geojson`: All network nodes (junctions, split/merge, doors, harbours).
- `edges.geoparquet` / `.geojson`: All network edges (fairway segments, passages, access).
- `terminals.geoparquet` / `.geojson`: Integrated terminals.
- `berths.geoparquet` / `.geojson`: Integrated berths.
- `harbours.geoparquet` / `.geojson`: Integrated harbours.

## Module Structure

```
fis/dropins/
├── core.py      # Main orchestrator
├── graph.py     # Shared graph feature generation logic
├── embedded.py  # Embedded structure detection
├── splicing.py  # Fairway splicing and geometry logic
├── terminals.py # Terminal-specific features
├── berths.py    # Berth-specific features
├── harbours.py  # Harbour-specific features & #215 section resolution
└── io.py        # Data loading and export
```
