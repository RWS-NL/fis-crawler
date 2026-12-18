# IVS Dataset (Inland Shipping Monitor) Documentation

This document describes the processed IVS (Informatie Verwerkend Systeem) dataset for Dutch inland waterway shipping, generated from the raw weekly/daily weekmonitor ZIP archives published by Rijkswaterstaat.

---

## 1. Overview
The **IVS weekmonitor** dataset contains records of commercial voyages and ship movements on Dutch inland waterways. The raw source archives are cumulative weekly files that overlap heavily. 

The processing pipeline:
1. Reads all raw weekmonitor archives.
2. Standardizes and casts column types.
3. Resolves overlaps and filters out duplicate records.
4. Partitions the final dataset cleanly by **year and month**.

---

## 2. Partitioning Layout
To save memory and optimize query performance, the processed dataset is stored using standard Hive-style directory partitioning:

```text
/data/ivs/partitioned/
  ├── year=2024/
  │   ├── month=01/
  │   │   └── part.0.parquet
  │   ├── month=02/
  │   │   └── part.0.parquet
  │   └── ...
  └── year=2025/
```

---

## 3. Data Schema
All column names are standardized to lowercase. The schema of the written Parquet files is defined as follows:

| Column Name | Type | Description |
| :--- | :--- | :--- |
| `jaarmaand` | `int64` | Numeric representation of year and month (e.g., `2404` for April 2024) |
| `jaar` | `int64` | Year of the voyage event |
| `maand` | `int64` | Month of the voyage event |
| `weeknr` | `int64` | Week number of the voyage event |
| `v05_06_begindt_evenement_iso` | `datetime64[us, UTC]` | Standardized timestamp of the trip start event (UTC) |
| `v05_06_begindt_evenement` | `string` | Raw date/time description string from Rijkswaterstaat |
| `unlo_herkomst` | `string` | Origin UN/LOCODE (5-character port identifier) |
| `unlo_bestemming` | `string` | Destination UN/LOCODE (5-character port identifier) |
| `v15_1_scheepstype_rws` | `string` | Rijkswaterstaat vessel type code |
| `sk_code` | `string` | Scheepsklasse (Vessel class code, e.g. `M8`, `M12`) |
| `v18_laadvermogen` | `float64` | Carrying capacity of the vessel in tonnes |
| `v28_beladingscode` | `float64` | Loading code indicating cargo status |
| `v38_vervoerd_gewicht` | `float64` | Transported weight in kilograms (kg) |
| `v30_4_containers_teu_s` | `float64` | Number of containers carried in TEU |
| `nstr_nw` | `string` | NSTR commodity classification code |
| `nst2007_nw` | `string` | NST 2007 commodity classification code |

---

## 4. Deduplication Logic
Raw weekmonitors are cumulative. Processing them without deduplication results in massive row inflation (~3.4x duplicates). 
Duplicates are removed by validating unique combinations of the primary trip keys:
* `v05_06_begindt_evenement` (Start event timestamp)
* `unlo_herkomst` (Origin port)
* `unlo_bestemming` (Destination port)
* `v15_1_scheepstype_rws` (Vessel type)
* `sk_code` (Vessel class)
* `v18_laadvermogen` (Vessel capacity)
* `v38_vervoerd_gewicht` (Cargo weight)

---

## 5. Validation and Verification (2024)
The processed 2024 dataset was verified against official macro-level statistics published by **Statistics Netherlands (CBS StatLine)**:

* **Processed IVS Dataset (Deduplicated):** **363.8 million tonnes** of total cargo weight across **388,708** unique trips.
* **CBS StatLine (2024):** **332.4 million tonnes** of cargo weight, yielding **42.3 billion tonne-kilometres**.
* **Analysis:** The minor ~9.5% difference is expected and matches the inclusion of all international transit and entry/exit voyages in the raw Rijkswaterstaat logs before specific territorial or commercial filter rules are applied by CBS.

---

## 6. Traffic Assignment (Routing)
The `fis ivs assign` command routes the partitioned IVS voyages onto the detailed waterway network, producing traffic-intensity and routed-path datasets. It takes **two graphs** as input — a detailed dropins graph (routing geometry) and a base merged graph.

> **Design Note — Network Validation, Not Optimal Traffic Assignment:**
> The intention of the assignment code in `fis.ivs.assign` is **not** to create an optimal macroscopic route-assignment algorithm (e.g., equilibrium or capacity-restrained assignment), but an algorithm that can be used to **validate the waterway network**. For that reason, edge weights are built from detailed, composable cost and soft-constraint penalty functions (`get_edge_weight_soft` combining `calc_travel_time`, `calc_lock_delay`, and `get_edge_constraints` across `lock`, `bridge`, `fairway`, `sea`, `cemt`, and `weir` penalty sources). Using soft penalties instead of hard exclusions allows routes to still complete while exposing exactly which network attributes, structure dimensions, or classifications caused a penalty or detour.

Example invocation (route the 2025 voyages):

```bash
uv run python -m fis.cli ivs assign \
  --ivs-dir output/ivs-partitioned/year=2025 \
  --output-dir output/ivs-assignment/year=2025
```

Omitting `--graph-path` and `--base-graph` (as above) uses the two default graphs.

### Options and defaults

| Option | Default | Meaning |
| :--- | :--- | :--- |
| `--graph-path` | `output/dropins-fis-detailed/graph.pickle` | Detailed dropins graph (routing geometry) |
| `--base-graph` | `output/merged-graph/graph.pickle` | Base merged graph |
| `--ivs-dir` | `output/ivs-partitioned` (falls back to `/scratch-shared/fbaart/data/ivs/partitioned` if absent) | Partitioned IVS parquet input |
| `--output-dir` | `output/ivs-assignment` | Output directory for traffic assignment datasets |
| `--year` | _(unset)_ → all years | Optional year filter for voyages to route |
| `--month` | _(unset)_ → all months | Optional month filter for voyages to route |

### UN/LOCODE Fairway Geocoding

The routing algorithm matches UN/LOCODE origin and destination ports to network graph nodes. In dense port regions, naive spatial nearest-neighbour matching or generic harbour node prioritization can select shallow recreational basins, historic city canals, or dead-end berths behind restrictive structures (e.g., Rotterdam's historic Spinhuis behind low bridges, Amsterdam's Singelgracht with 4.2 m air draft, or Lelystad's 63 m recreational lock).

To guarantee robust routing for commercial inland navigation, major European and Dutch ports are pinned directly to designated high-capacity fairway junction nodes (`KEY_PORT_FAIRWAY_NODES` in [`fis.ivs.assign`](file:///workspaces/fis/fis/ivs/assign.py)):

| UN/LOCODE | Port Name | Node ID | Fairway Junction | CEMT Class | Coordinates (lon, lat) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `NLRTM` | Rotterdam | `FIS_8863496` | Nieuwe Maas / Waalhaven / Eemhaven junction | VI_c | 4.3689, 51.8992 |
| `NLAMS` | Amsterdam | `FIS_8864384` | Buiten-IJ / Amsterdam-Rijnkanaal entrance | VI_b | 4.9523, 52.3819 |
| `BEANR` | Antwerpen | `FIS_35228495` | Westerschelde / Rede Antwerpen fairway | VI_c | 4.3966, 51.2357 |
| `DEDUI` | Duisburg | `EURIS_DE_J1140` | Rhein / Ruhr junction (Hafenmund) | VI_b | 6.7208, 51.4516 |
| `NLLEY` | Lelystad | `FIS_8865470` | Markermeer / IJsselmeer approach | VI_a | 5.4283, 52.5128 |
| `BEGNE` | Gent | `FIS_35228492` | Kanaal Gent-Terneuzen commercial corridor | VI_b | 3.7402, 51.1067 |
| `NLTNZ` | Terneuzen | `FIS_8867489` | Kanaal Gent-Terneuzen / Westerschelde approach | VI_b | 3.8247, 51.3189 |
| `NLDOR` | Dordrecht | `FIS_8867986` | Beneden-Merwede / Oude Maas junction | VI_c | 4.6762, 51.8209 |

For all other locations, geocoding follows a three-tier hierarchy:
1. **Direct Fairway Pinning:** Check `KEY_PORT_FAIRWAY_NODES`.
2. **Network Attribute Matching:** Match exact UN/LOCODE or 5-character prefix against nodes tagged with `locode`, prioritizing `harbour` and `terminal` node types.
3. **Spatial Reference Fallback:** Query a spatial KDTree against official Zenodo UN/LOCODE geocoded coordinates to locate the nearest waterway node.

---

## 7. Route Validation with `volgorde` (Waypoints)

The `fis ivs validate` command (`fis.ivs.validate`) validates the waterway network against observed IVS *volgorde* (telpunt waypoint) passages. Rather than optimizing a traffic-assignment model, it routes each observed trip from its first observed telpunt (`telpunt 0`) to its last observed telpunt (`telpunt n`) using the **exact same** composable cost and soft-constraint functions as `fis ivs assign` (`get_edge_weight_soft` and `get_edge_constraints`), then checks whether the modelled path visits all observed intermediate waypoints in order.

### Running Validation

Validation requires three semicolon-delimited IVS CSV exports (`--reizen`, `--volgorde`, `--telpunten`) and a routable network graph (default: `output/fis-enriched/graph.pickle`):

```bash
uv run python -m fis.cli ivs validate \
  --reizen reference/volgorde/IVS_Reizenbestand_2026.csv \
  --volgorde reference/volgorde/IVS_Reizenbestand_2026_volgorde.csv \
  --telpunten reference/volgorde/Telpunten_20260717.csv \
  --graph output/fis-enriched/graph.pickle \
  --output-dir output/ivs-validation
```

#### CLI Options and Defaults

| Option | Default | Meaning |
| :--- | :--- | :--- |
| `--reizen` | _(required)_ | IVS reizenbestand CSV (trip metadata & `SK_CODE` vessel class) |
| `--volgorde` | _(required)_ | IVS volgorde CSV (ordered telpunt passage sequence per `Pseudo_ReisID`) |
| `--telpunten` | _(required)_ | Telpunten reference CSV (coordinates and type: `BRUG`, `SLUIS`, `BLOK`) |
| `--graph` | `output/fis-enriched/graph.pickle` | Routable network graph pickle |
| `--output-dir` | `output/ivs-validation` | Output directory for reports, GeoParquet, and GeoPackage |
| `--reference-dir` | `reference` | Directory containing `DTV_shiptypes_database.json` |
| `--snap-max-m` | `250.0` | Maximum snap distance (m) from a telpunt to a graph edge |
| `--snap-tie-m` | `50.0` | Tie tolerance (m) above nearest edge distance for candidate edges |
| `--max-gap-hours` | `48.0` | Split trip on gaps exceeding this duration when distance also exceeds `--max-gap-dist-km` |
| `--max-gap-dist-km` | `50.0` | Minimum distance (km) across a time gap to trigger an out-of-domain trip split |

### Data Cleaning and Trip Splitting

Before routing, `load_and_clean_volgorde` and the trip-preparation pipeline apply deterministic cleaning steps (all counts are reported in Section 1 of the validation report):
1. **Blank IDs:** Rows missing `Pseudo_ReisID` are dropped.
2. **Timestamp ties (`BLOK` vs `BRUG`/`SLUIS`):** When a `BLOK` telpunt shares the exact same timestamp as a `BRUG` or `SLUIS` telpunt in the same trip, the `BLOK` row is dropped.
3. **Consecutive duplicates:** Adjacent duplicate telpunten in a trip's sequence are collapsed.
4. **Out-of-domain splits:** Trips that leave the inland network (e.g., sea crossings or combined time+distance gaps exceeding `--max-gap-hours` and `--max-gap-dist-km`) are split into separate sub-trips so inland routing is only evaluated on contiguous inland legs.

### Output Files

All outputs are written to `--output-dir`:

| File | Format | Contents |
| :--- | :--- | :--- |
| `validation_report.md` | Markdown | Full validation summary (tables for metrics, statuses, penalties, segments, `SK_CODE`, missed telpunten, mismatch clusters) |
| `validation_report.html` | HTML | Styled standalone report rendered from `validation_report.md` |
| `trips.geoparquet` | GeoParquet | Per-trip modelled routes with status, observed vs. modelled distances, `km_overlap_ratio`, `waypoint_hit_rate`, and penalty breakdown |
| `observed_routes.geoparquet` | GeoParquet | Observed waypoint-to-waypoint geometry for each trip |
| `ivs_validation.gpkg` | GeoPackage | Summary GIS layers: `telpunten` (snapping & miss statistics per counting point) and `edges` (observed vs. modelled traffic & mismatch counts per edge) |

### Interpreting the Validation Results

#### Headline Metrics (Evaluated Trips)
* **Route match-percentage (`match_rate_pct`):** Percentage of evaluated trips where all observed intermediate telpunten are visited in order (target: **95%**).
* **Km-overlap (`mean_km_overlap_pct`):** Mean Jaccard overlap (by edge length) between the modelled route and the observed route across evaluated trips. Useful when a binary match/mismatch misses that 90% of a long route was identical.
* **Km-weighted match (`km_match_rate_pct`):** Share of total observed kilometres belonging to `match` trips.
* **Mean waypoint hit rate (`mean_hit_rate_pct`):** Average fraction of intermediate telpunten visited in order per evaluated trip.

#### Trip Status Categories

Only `match` and `mismatch` trips are included in the match-rate denominator (`evaluated` trips):

| Status | Included in Match Rate? | Meaning |
| :--- | :--- | :--- |
| `match` | Yes | Modelled route visits all observed intermediate telpunten in order |
| `mismatch` | Yes | Modelled route deviates and misses one or more intermediate telpunten |
| `no_sk_code` | No | Vessel has no `SK_CODE` (non-freight / unclassified vessel) |
| `too_few_waypoints` | No | Fewer than 3 telpunten remain after cleaning (no intermediate waypoint to test) |
| `round_trip` | No | First and last telpunt resolve to the same location/edge |
| `unsnapped_endpoint` | No | First or last telpunt could not be snapped within `--snap-max-m` |
| `no_path` | No | No connected path exists in the graph between first and last telpunt |

#### Diagnosing Network Issues
The report and GIS layers are structured to pinpoint *why* mismatches occur:
* **Penalties by source (`lock`, `bridge`, `fairway`, `sea`, `weir`, `cemt`):** Shows how many `match` and `mismatch` trips incurred soft penalties. High penalty counts on `match` or `mismatch` trips often indicate overly strict or missing structure attributes (e.g., lock chamber dimensions, bridge clearances, or CEMT class).
* **Breakdown by segment and `SK_CODE`:** Highlights which corridors or vessel classes have low match rates.
* **Top missed telpunten & mismatch clusters:** Lists the most frequently missed counting points and recurring `(first_waypoint, last_waypoint, first_missed_waypoint)` pairs with their median distance difference (`modelled - observed` km). Inspecting these in QGIS with `ivs_validation.gpkg` (`telpunten` + `edges` layers) and `trips.geoparquet` reveals whether a mismatch is caused by a disconnected edge, an incorrect lock/bridge penalty, or a missing link.

