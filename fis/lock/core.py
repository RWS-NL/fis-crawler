import pathlib
from typing import List, Dict, Any
import logging
import pandas as pd
import geopandas as gpd
from shapely import wkt
from tqdm import tqdm

from shapely.geometry import Point, LineString
from shapely.ops import unary_union
from fis.utils import to_python, sanitize_attrs, stringify_id
from fis import settings, utils
from fis.ris_index import load_ris_index
from fis.graph import levels as graph_levels
from fis.lock import orientation

logger = logging.getLogger(__name__)


def _collect_complex_geoms(lock, lock_chambers):
    """Collect lock + chamber geometries for spatial matching."""
    geoms = [lock.geometry] if hasattr(lock, "geometry") and lock.geometry else []
    if not lock_chambers.empty and "geometry" in lock_chambers.columns:
        for _, c_row in lock_chambers.iterrows():
            if pd.notna(c_row["geometry"]):
                geoms.append(
                    wkt.loads(c_row["geometry"])
                    if isinstance(c_row["geometry"], str)
                    else c_row["geometry"]
                )
    return geoms


def load_data(export_dir: pathlib.Path, disk_dir: pathlib.Path):
    """Load necessary parquet files and normalize attributes."""

    def read_geo_or_parquet(dir_path, stem):
        gpq = dir_path / f"{stem}.geoparquet"
        pq = dir_path / f"{stem}.parquet"

        if not gpq.exists() and not pq.exists():
            raise FileNotFoundError(
                f"Missing essential data: neither {gpq} nor {pq} exist."
            )

        if gpq.exists():
            gdf = gpd.read_parquet(gpq)
            # Standardize on lowercase 'geometry'
            if "Geometry" in gdf.columns and "geometry" not in gdf.columns:
                gdf = gdf.rename(columns={"Geometry": "geometry"}).set_geometry(
                    "geometry"
                )
            elif "Geometry" in gdf.columns and "geometry" in gdf.columns:
                # If both exist, drop the uppercase one and ensure lowercase is active
                gdf = gdf.drop(columns=["Geometry"]).set_geometry("geometry")
            return gdf

        df = pd.read_parquet(pq)
        # Standardize geometry column
        if "Geometry" in df.columns:
            geoms = df["Geometry"].apply(
                lambda x: wkt.loads(x) if isinstance(x, str) else x
            )
            df = df.drop(columns=["Geometry"])
            # If 'geometry' also exists (e.g. as string), overwrite it with parsed geoms
            if "geometry" in df.columns:
                df = df.drop(columns=["geometry"])
            return gpd.GeoDataFrame(df, geometry=geoms, crs="EPSG:4326")
        elif "geometry" in df.columns:
            # Standardize existing 'geometry' column (if it's WKT)
            if df["geometry"].dtype == "object":
                df["geometry"] = df["geometry"].apply(
                    lambda x: wkt.loads(x) if isinstance(x, str) else x
                )
            return gpd.GeoDataFrame(df, geometry="geometry", crs="EPSG:4326")
        return df

    locks = read_geo_or_parquet(export_dir, "lock")
    chambers = read_geo_or_parquet(export_dir, "chamber")
    subchambers = read_geo_or_parquet(export_dir, "subchamber")
    isrs = read_geo_or_parquet(export_dir, "isrs")
    fairways = read_geo_or_parquet(export_dir, "fairway")
    berths = read_geo_or_parquet(export_dir, "berth")
    sections = read_geo_or_parquet(export_dir, "section")

    # Streefpeil (target level, m NAP) per fairway segment — used for boven/beneden
    # determination (fis.lock.orientation). Kept raw (CamelCase columns), not run through
    # normalize_attributes, since it has no schema.toml entry of its own and the
    # matching code (fis.lock.orientation) expects the original FIS field names.
    aimedlevel_path = export_dir / "aimedlevel.geoparquet"
    aimedlevel = gpd.read_parquet(aimedlevel_path) if aimedlevel_path.exists() else None
    if (
        aimedlevel is not None
        and "Geometry" in aimedlevel.columns
        and "geometry" not in aimedlevel.columns
    ):
        aimedlevel = aimedlevel.rename(columns={"Geometry": "geometry"}).set_geometry(
            "geometry"
        )

    # Load and normalize structures
    schema = utils.load_schema()
    locks = utils.normalize_attributes(locks, "locks", schema)
    chambers = utils.normalize_attributes(chambers, "chambers", schema)
    subchambers = utils.normalize_attributes(subchambers, "subchambers", schema)
    berths = utils.normalize_attributes(berths, "berths", schema)
    isrs = utils.normalize_attributes(isrs, "isrs", schema)
    sections = utils.normalize_attributes(sections, "sections", schema)
    fairways = utils.normalize_attributes(fairways, "fairways", schema)

    disk_locks = read_geo_or_parquet(disk_dir, "schutsluis")

    # Filter out ignored/historical DISK locks based on configuration mappings
    mappings = utils.load_lock_bridge_mappings()
    ignored_locks = mappings.get("ignored_disk_locks", {})
    if not disk_locks.empty and ignored_locks:
        ignored_ids = [str(k) for k in ignored_locks.keys()]
        initial_count = len(disk_locks)
        disk_locks = disk_locks[~disk_locks["id"].astype(str).isin(ignored_ids)]
        logger.info(
            "Filtered out %d historical/deactivated DISK locks from configuration",
            initial_count - len(disk_locks),
        )

    brug_vast = read_geo_or_parquet(disk_dir, "brug_vast")
    brug_beweegbaar = read_geo_or_parquet(disk_dir, "brug_beweegbaar")

    # Combine bridges
    bridges_list = [brug_vast, brug_beweegbaar]
    disk_bridges = pd.concat(bridges_list, ignore_index=True)
    if isinstance(bridges_list[0], gpd.GeoDataFrame):
        disk_bridges = gpd.GeoDataFrame(
            disk_bridges, geometry="geometry", crs=bridges_list[0].crs
        )

    operatingtimes = read_geo_or_parquet(export_dir, "operatingtimes")
    bridges = read_geo_or_parquet(export_dir, "bridge")
    openings = read_geo_or_parquet(export_dir, "opening")

    # Normalize bridges/openings/operatingtimes
    operatingtimes = utils.normalize_attributes(
        operatingtimes, "operatingtimes", schema
    )
    bridges = utils.normalize_attributes(bridges, "bridges", schema)
    openings = utils.normalize_attributes(openings, "openings", schema)

    # Load RIS Index
    ris_path = export_dir / "RisIndexNL.xlsx"
    ris_df = load_ris_index(ris_path)

    return {
        "locks": locks,
        "chambers": chambers,
        "subchambers": subchambers,
        "isrs": isrs,
        "fairways": fairways,
        "berths": berths,
        "sections": sections,
        "aimedlevel": aimedlevel,
        "disk_locks": disk_locks,
        "disk_bridges": disk_bridges,
        "operatingtimes": operatingtimes,
        "bridges": bridges,
        "openings": openings,
        "ris_df": ris_df,
    }


def match_disk_objects(lock, lock_chambers, disk_locks_rd, disk_bridges_rd):
    """Spatially match DISK locks and bridges to a given FIS lock complex."""
    matched_disk_locks = []
    matched_disk_bridges = []

    complex_geoms_rd = []

    lock_geom_rd = None
    if hasattr(lock, "geometry") and lock.geometry:
        lock_geom_rd = (
            gpd.GeoSeries([lock.geometry], crs="EPSG:4326")
            .to_crs(settings.PROJECTED_CRS)
            .iloc[0]
        )
        complex_geoms_rd.append(lock_geom_rd)

    chamber_geoms_rd = []
    if not lock_chambers.empty and "geometry" in lock_chambers.columns:
        for _, c_row in lock_chambers.iterrows():
            if pd.notna(c_row["geometry"]):
                c_geom = (
                    wkt.loads(c_row["geometry"])
                    if isinstance(c_row["geometry"], str)
                    else c_row["geometry"]
                )
                c_geom_rd = (
                    gpd.GeoSeries([c_geom], crs="EPSG:4326")
                    .to_crs(settings.PROJECTED_CRS)
                    .iloc[0]
                )
                chamber_geoms_rd.append(c_geom_rd)
                complex_geoms_rd.append(c_geom_rd)

    if complex_geoms_rd:
        # For bridges, we use the complex buffered bounds
        complex_union_rd = unary_union(complex_geoms_rd)
        complex_buffered_rd = complex_union_rd.buffer(settings.DISK_MATCH_BUFFER_LOCK_M)

        # Match DISK Bridges
        bridge_mask = disk_bridges_rd.intersects(complex_buffered_rd)
        for _, b in disk_bridges_rd[bridge_mask].iterrows():
            matched_disk_bridges.append(sanitize_attrs(b))

        # Match DISK Locks
        # 1. Try strict chamber intersection first
        chamber_union_rd = unary_union(chamber_geoms_rd) if chamber_geoms_rd else None
        if chamber_union_rd:
            lock_mask_strict = disk_locks_rd.intersects(chamber_union_rd)
            for _, lock_row in disk_locks_rd[lock_mask_strict].iterrows():
                matched_disk_locks.append(sanitize_attrs(lock_row))

        # 2. If NO locks matched via chambers, fallback to settings buffer
        if not matched_disk_locks and lock_geom_rd:
            lock_buffer_rd = lock_geom_rd.buffer(settings.DISK_MATCH_BUFFER_LOCK_M)
            lock_mask_loose = disk_locks_rd.intersects(lock_buffer_rd)
            for _, lock_row in disk_locks_rd[lock_mask_loose].iterrows():
                matched_disk_locks.append(sanitize_attrs(lock_row))

    if not matched_disk_locks:
        logger.debug(
            "No matching DISK objects (schutsluis) found for Lock %s (%s). Using FIS data as complex representative.",
            lock["id"],
            lock["name"],
        )

    return matched_disk_locks, matched_disk_bridges


def find_fairway_junctions(sections_gdf, fairway_id):
    """
    Identify start and end junctions for a given fairway based on sections.
    """
    start_junction = None
    end_junction = None

    fw_sections = sections_gdf[sections_gdf["fairway_id"] == fairway_id]
    if fw_sections.empty:
        return start_junction, end_junction

    fw_sections = fw_sections.sort_values("route_km_begin")

    if pd.notna(fw_sections.iloc[0]["start_junction_id"]):
        start_junction = stringify_id(fw_sections.iloc[0]["start_junction_id"])

    if pd.notna(fw_sections.iloc[-1]["end_junction_id"]):
        end_junction = stringify_id(fw_sections.iloc[-1]["end_junction_id"])

    return start_junction, end_junction


def _resolve_isrs_code(lock, isrs):
    if pd.notna(lock["isrs_id"]):
        isrs_row = isrs[isrs["id"] == lock["isrs_id"]]
        if isrs_row.empty:
            raise ValueError(f"ISRS {lock['isrs_id']} not found.")
        return isrs_row.iloc[0]["code"]
    return None


def _resolve_ris_info(lock_isrs_code, ris_df):
    ris_info = {}
    if lock_isrs_code and lock_isrs_code in ris_df.index:
        match = ris_df.loc[[lock_isrs_code]]
        ris_info = {
            "ris_name": match.iloc[0]["name"],
            "ris_function": match.iloc[0]["function"],
        }
    return ris_info


def _resolve_fairway_data(
    lock, lock_chambers, fairways, sections_gdf, openings_data=None
):
    fairway_data = {}
    chamber_routes = {}
    if pd.notna(lock["fairway_id"]):
        fw_row = fairways[fairways["id"] == lock["fairway_id"]]
        if fw_row.empty:
            logger.warning(
                "Fairway %s not found for Lock %s (%s). Skipping fairway-specific enrichment.",
                lock["fairway_id"],
                lock["id"],
                lock["name"],
            )
            return fairway_data, chamber_routes

        fw_obj = fw_row.iloc[0]
        fairway_data = {
            "fairway_name": fw_obj["name"],
            "fairway_id": stringify_id(fw_obj["id"]),
        }
        max_length = 0
        if not lock_chambers.empty:
            # Prioritize usable length for calculation buffer, fallback to structural
            possible_len_cols = ["dim_usable_length", "dim_structural_length"]
            actual_len_col = next(
                (c for c in possible_len_cols if c in lock_chambers.columns), None
            )
            if actual_len_col:
                max_length = lock_chambers[actual_len_col].max()
        if pd.isna(max_length):
            max_length = 0

        buffer_dist = (max_length / 2) + 50
        geom_data = utils.process_fairway_geometry(
            fw_obj, lock, buffer_dist=buffer_dist, openings_data=openings_data
        )
        fairway_data.update(geom_data)

        s_junc, e_junc = find_fairway_junctions(
            sections_gdf, stringify_id(fw_obj["id"])
        )
        fairway_data["start_junction_id"] = s_junc
        fairway_data["end_junction_id"] = e_junc

    if "geometry_before_wkt" in fairway_data and "geometry_after_wkt" in fairway_data:
        bwkt = fairway_data["geometry_before_wkt"]
        awkt = fairway_data["geometry_after_wkt"]
        if bwkt and awkt:
            g_before = wkt.loads(bwkt)
            g_after = wkt.loads(awkt)
            split_point = Point(g_before.coords[-1])
            merge_point = Point(g_after.coords[0])
            chamber_routes["split_point"] = split_point
            chamber_routes["merge_point"] = merge_point

    return fairway_data, chamber_routes


def _resolve_openings_optimized(
    lock, lock_chambers, bridges_by_complex, openings_by_parent, op_times_map
):
    """Optimized version of _resolve_openings using pre-grouped maps."""
    openings_data = []

    # Find relevant Parent Ids
    parent_ids = {stringify_id(lock["id"])}
    if not lock_chambers.empty and "id" in lock_chambers.columns:
        for cid in lock_chambers["id"].dropna():
            parent_ids.add(stringify_id(cid))

    lock_complex_name = lock.get("related_building_complex_name")
    if pd.notna(lock_complex_name):
        matching_bridges = bridges_by_complex.get(lock_complex_name, pd.DataFrame())
        if not matching_bridges.empty:
            for bid in matching_bridges["id"].dropna():
                parent_ids.add(stringify_id(bid))

    # Use pre-grouped openings_by_parent for O(1) per-parent lookup
    matched_rows = []
    for pid in parent_ids:
        if pid in openings_by_parent:
            matched_rows.append(openings_by_parent[pid])

    if not matched_rows:
        return openings_data

    matched_openings = pd.concat(matched_rows)
    for _, opening_row in matched_openings.iterrows():
        op_attrs = sanitize_attrs(opening_row)
        op_id = stringify_id(opening_row["id"])

        # Attach operating times to the opening
        operating_times = None
        if pd.notna(opening_row["operating_times_id"]):
            ot_id = stringify_id(opening_row["operating_times_id"])
            operating_times = op_times_map.get(ot_id)

        op_attrs.update(
            {
                "id": op_id,
                "name": opening_row["name"],
                "operating_times": operating_times,
            }
        )
        openings_data.append(op_attrs)

    return openings_data


def _build_chamber_objects_optimized(
    lock_chambers, chamber_routes, subchambers_by_parent, op_times_map
):
    """Optimized chamber builder."""
    chambers_list = []
    if lock_chambers.empty:
        return chambers_list

    for _, chamber in lock_chambers.iterrows():
        route_wkt = None
        if "split_point" in chamber_routes and "merge_point" in chamber_routes:
            if "geometry" in chamber and pd.notna(chamber["geometry"]):
                ch_geom = (
                    wkt.loads(chamber["geometry"])
                    if isinstance(chamber["geometry"], str)
                    else chamber["geometry"]
                )
                centroid = ch_geom.centroid
                route = LineString(
                    [
                        chamber_routes["split_point"],
                        centroid,
                        chamber_routes["merge_point"],
                    ]
                )
                route_wkt = route.wkt

        chamber_attrs = sanitize_attrs(chamber)

        chamber_id = stringify_id(chamber["id"])
        chamber_op_times = None
        if pd.notna(chamber["operating_times_id"]):
            op_id = stringify_id(chamber["operating_times_id"])
            chamber_op_times = op_times_map.get(op_id)

        # Determine functional dimensions for generic navigation (length/width)
        # Prioritize usable bounds, fallback to structural
        usable_len = chamber.get("dim_usable_length")
        if pd.isna(usable_len):
            usable_len = chamber.get("dim_structural_length")

        gate_width = chamber.get("dim_gate_width")
        if pd.isna(gate_width):
            gate_width = chamber.get("dim_structural_width")

        c_obj = {
            **chamber_attrs,
            "id": chamber_id,
            "name": chamber["name"],
            # Primary navigation dimensions
            "length": float(usable_len) if pd.notna(usable_len) else None,
            "width": float(gate_width) if pd.notna(gate_width) else None,
            # Explicitly preserved measurements
            "structural_length": float(chamber.get("dim_structural_length"))
            if pd.notna(chamber.get("dim_structural_length"))
            else None,
            "structural_width": float(chamber.get("dim_structural_width"))
            if pd.notna(chamber.get("dim_structural_width"))
            else None,
            "gate_width": float(chamber.get("dim_gate_width"))
            if pd.notna(chamber.get("dim_gate_width"))
            else None,
            "route_geometry": route_wkt,
            "operating_times": chamber_op_times,
        }

        if chamber_id in subchambers_by_parent:
            chamber_subchambers = subchambers_by_parent[chamber_id]
            c_obj["subchambers"] = []
            for _, sc in chamber_subchambers.iterrows():
                sc_obj = sanitize_attrs(sc)
                c_obj["subchambers"].append(sc_obj)
        else:
            c_obj["subchambers"] = []

        chambers_list.append(c_obj)
    return chambers_list


def _find_connected_sections_optimized(
    lock, lock_chambers, sections_gdf, sections_rd, fairway_data, network_graph
):
    """Optimized connected sections finder using spatial index."""
    sections_data = []
    internal_sections = set()
    connected_fairways = set()
    matched_section_ids = set()

    if fairway_data.get("fairway_id"):
        connected_fairways.add(fairway_data["fairway_id"])

    # 1. Attribute-based matching
    fsid = lock["section_id"]
    if pd.notna(fsid):
        matches = sections_gdf[sections_gdf["id"] == fsid]

        for _, s_row in matches.iterrows():
            sid = stringify_id(s_row["id"])
            if sid not in matched_section_ids:
                fid = stringify_id(s_row.get("fairway_id"))
                internal_sections.add(sid)
                if fid:
                    connected_fairways.add(fid)
                sections_data.append(
                    {
                        "id": sid,
                        "name": s_row["name"],
                        "fairway_id": fid,
                        "length": float(s_row["dim_structural_length"])
                        if pd.notna(s_row.get("dim_structural_length"))
                        else None,
                        "geometry": s_row.geometry.wkt
                        if hasattr(s_row, "geometry") and s_row.geometry
                        else None,
                        "relation": "direct",
                    }
                )
                matched_section_ids.add(sid)

    # 2. Graph neighbors
    if network_graph:
        for j_id in [
            fairway_data.get("start_junction_id"),
            fairway_data.get("end_junction_id"),
        ]:
            if j_id and network_graph.has_node(j_id):
                for nbr in network_graph.neighbors(j_id):
                    edge_data = network_graph.get_edge_data(j_id, nbr)
                    if edge_data:
                        # Support both CamelCase (original FIS) and snake_case (schema-mapped)
                        fid_val = edge_data.get(
                            "fairway_id", edge_data.get("FairwayId")
                        )
                        if fid_val is not None:
                            connected_fairways.add(stringify_id(fid_val))

    # 3. Spatial matching using pre-built spatial index
    complex_geoms = _collect_complex_geoms(lock, lock_chambers)

    if complex_geoms:
        complex_union = unary_union([g for g in complex_geoms if g])
        if complex_union:
            buffered_union = complex_union.buffer(
                settings.LOCK_SECTION_MATCH_BUFFER_DEG
            )
            # Use spatial index query for performance
            possible_matches_index = sections_gdf.sindex.query(
                buffered_union, predicate="intersects"
            )
            intersecting = sections_gdf.iloc[possible_matches_index]

            for _, s_row in intersecting.iterrows():
                sid = stringify_id(s_row["id"])
                if sid in matched_section_ids:
                    continue

                fid = stringify_id(s_row.get("fairway_id"))

                internal_sections.add(sid)
                if fid:
                    connected_fairways.add(fid)

                sections_data.append(
                    {
                        "id": sid,
                        "name": s_row["name"],
                        "fairway_id": fid,
                        "length": float(s_row["dim_structural_length"])
                        if pd.notna(s_row.get("dim_structural_length"))
                        else None,
                        "geometry": s_row.geometry.wkt
                        if hasattr(s_row, "geometry") and s_row.geometry
                        else None,
                        "relation": "overlap",
                    }
                )
                matched_section_ids.add(sid)
    return sections_data, internal_sections, connected_fairways


def _group_by_parent_id(df: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    """Pre-group a DataFrame by stringified ``parent_id`` for O(1) lookup."""
    p_map: Dict[str, pd.DataFrame] = {}
    if df is not None and not df.empty and "parent_id" in df.columns:
        for pid, group in df.groupby("parent_id"):
            p_map[stringify_id(pid)] = group
    return p_map


def _build_operating_times_map(operatingtimes: pd.DataFrame) -> Dict[str, Dict]:
    """Index operating-times schedules by stringified ID."""
    op_times_map: Dict[str, Dict] = {}
    if operatingtimes is not None and not operatingtimes.empty:
        for _, row in operatingtimes.iterrows():
            if pd.notna(row["id"]):
                op_id = stringify_id(row["id"])
                op_times_map[op_id] = {
                    "normal_schedules": to_python(row["normal_schedules"]) or [],
                    "holiday_schedules": to_python(row["holiday_schedules"]) or [],
                    "exception_schedules": to_python(row["exception_schedules"]) or [],
                }
    return op_times_map


def collect_lock_complexes(data: Dict[str, Any]) -> List[Dict]:
    """Stage 3: Pure administrative collection of locks, chambers, openings, and RIS/ISRS metadata.

    Performs no graph traversal and no spatial matching against sections, fairways,
    berths, or DISK geometries. Output is directly JSON-serializable.
    """
    locks_gdf = data["locks"]
    chambers = data["chambers"]
    subchambers = data["subchambers"]
    isrs = data["isrs"]
    ris_df = data["ris_df"]
    operatingtimes = data["operatingtimes"]
    bridges = data["bridges"]
    openings = data["openings"]

    if "isrs_code" in ris_df.columns:
        ris_df = ris_df.drop_duplicates(subset=["isrs_code"]).set_index("isrs_code")

    chambers_by_parent = _group_by_parent_id(chambers)
    subchambers_by_parent = _group_by_parent_id(subchambers)
    openings_by_parent = _group_by_parent_id(openings)
    op_times_map = _build_operating_times_map(operatingtimes)

    bridges_by_complex: Dict[Any, pd.DataFrame] = {}
    if "related_building_complex_name" in bridges.columns:
        for name, group in bridges.groupby("related_building_complex_name"):
            bridges_by_complex[name] = group

    admin_complexes: List[Dict] = []
    for _, lock in tqdm(
        locks_gdf.iterrows(),
        total=len(locks_gdf),
        desc="Collecting locks (Stage 3)",
        mininterval=2.0,
    ):
        lock_id = stringify_id(lock["id"])
        lock_chambers = chambers_by_parent.get(
            lock_id, pd.DataFrame(columns=chambers.columns)
        )
        lock_isrs_code = _resolve_isrs_code(lock, isrs)
        ris_info = _resolve_ris_info(lock_isrs_code, ris_df)
        openings_data = _resolve_openings_optimized(
            lock, lock_chambers, bridges_by_complex, openings_by_parent, op_times_map
        )

        lock_attrs = sanitize_attrs(lock)
        lock_op_times = None
        if pd.notna(lock.get("operating_times_id")):
            lock_op_times = op_times_map.get(stringify_id(lock["operating_times_id"]))

        chamber_objs = _build_chamber_objects_optimized(
            lock_chambers, {}, subchambers_by_parent, op_times_map
        )
        complex_obj = {
            **lock_attrs,
            "id": lock_id,
            "name": lock["name"],
            "isrs_code": lock_isrs_code,
            **ris_info,
            "operating_times": lock_op_times,
            "openings": openings_data,
            "locks": [
                {
                    "id": lock_id,
                    "name": lock["name"],
                    **lock_attrs,
                    "operating_times": lock_op_times,
                    "chambers": chamber_objs,
                }
            ],
        }
        admin_complexes.append(complex_obj)

    return admin_complexes


def _attach_chamber_routes(
    chambers_list: List[Dict], chamber_routes: Dict[str, Any]
) -> None:
    """Populate ``route_geometry`` WKT on chamber dicts using split/merge points."""
    if "split_point" not in chamber_routes or "merge_point" not in chamber_routes:
        return
    split_pt = chamber_routes["split_point"]
    merge_pt = chamber_routes["merge_point"]
    for ch in chambers_list:
        raw_geom = ch.get("geometry")
        if not raw_geom:
            continue
        ch_geom = wkt.loads(raw_geom) if isinstance(raw_geom, str) else raw_geom
        route = LineString([split_pt, ch_geom.centroid, merge_pt])
        ch["route_geometry"] = route.wkt


def enrich_lock_complexes_spatial(
    admin_complexes: List[Dict],
    data: Dict[str, Any],
    network_graph=None,
) -> List[Dict]:
    """Stage 4 enrichment: attach fairway, section, berth, DISK, and orientation data."""
    locks_gdf = data["locks"]
    chambers = data["chambers"]
    fairways = data["fairways"]
    berths_gdf = data["berths"]
    sections_gdf = data["sections"]
    disk_locks = data["disk_locks"]
    disk_bridges = data["disk_bridges"]
    aimedlevel = data.get("aimedlevel")

    if network_graph is not None and aimedlevel is not None:
        graph_levels.enrich_edges_with_streefpeil(
            network_graph, sections_gdf, aimedlevel
        )

    mappings = utils.load_lock_bridge_mappings()
    ignored_locks = mappings.get("ignored_disk_locks", {})
    if not disk_locks.empty and ignored_locks:
        ignored_ids = [str(k) for k in ignored_locks.keys()]
        initial_count = len(disk_locks)
        disk_locks = disk_locks[~disk_locks["id"].astype(str).isin(ignored_ids)]
        logger.info(
            "Filtered out %d historical/deactivated DISK locks in enrich_lock_complexes_spatial",
            initial_count - len(disk_locks),
        )

    all_lock_junctions = set()
    for _, lock_row in locks_gdf.iterrows():
        if pd.isna(lock_row.get("fairway_id")):
            continue
        s_junc, e_junc = find_fairway_junctions(
            sections_gdf, stringify_id(lock_row["fairway_id"])
        )
        for j in (s_junc, e_junc):
            if j is not None:
                all_lock_junctions.add(int(j))

    locks_by_id = {stringify_id(row["id"]): row for _, row in locks_gdf.iterrows()}
    chambers_by_parent = _group_by_parent_id(chambers)
    disk_locks_rd = disk_locks.to_crs(settings.PROJECTED_CRS)
    disk_bridges_rd = disk_bridges.to_crs(settings.PROJECTED_CRS)
    sections_rd = sections_gdf.to_crs(settings.PROJECTED_CRS)

    enriched: List[Dict] = []
    for admin in tqdm(
        admin_complexes,
        total=len(admin_complexes),
        desc="Enriching locks (Stage 4)",
        mininterval=2.0,
    ):
        lock_id = stringify_id(admin["id"])
        lock_row = locks_by_id.get(lock_id)
        if lock_row is None:
            enriched.append(dict(admin))
            continue

        lock_chambers = chambers_by_parent.get(
            lock_id, pd.DataFrame(columns=chambers.columns)
        )
        openings_data = admin.get("openings", [])
        fairway_data, chamber_routes = _resolve_fairway_data(
            lock_row, lock_chambers, fairways, sections_gdf, openings_data=openings_data
        )
        boven_beneden = orientation.resolve_boven_beneden(
            fairway_data,
            network_graph,
            route_id=lock_row.get("route_id"),
            other_lock_junctions=all_lock_junctions,
            lock_name=lock_row.get("name"),
        )
        sections_data, internal_sections, connected_fairways = (
            _find_connected_sections_optimized(
                lock_row,
                lock_chambers,
                sections_gdf,
                sections_rd,
                fairway_data,
                network_graph,
            )
        )
        berths_data = utils.find_nearby_berths(
            lock_row,
            berths_gdf,
            fairway_data.get("geometry_before_wkt"),
            fairway_data.get("geometry_after_wkt"),
            allowed_fairways=list(connected_fairways),
            disallowed_sections=list(internal_sections),
            sections_gdf=sections_gdf,
        )
        matched_disk_locks, matched_disk_bridges = match_disk_objects(
            lock_row, lock_chambers, disk_locks_rd, disk_bridges_rd
        )

        disk_complex_id = None
        disk_complex_name = None
        for dl in matched_disk_locks:
            if dl.get("complexid"):
                disk_complex_id = dl.get("complexid")
                disk_complex_name = dl.get("complex_naam")
                break

        locks_copy = [dict(lk) for lk in admin.get("locks", [])]
        for lk in locks_copy:
            chs = [dict(ch) for ch in lk.get("chambers", [])]
            _attach_chamber_routes(chs, chamber_routes)
            lk["chambers"] = chs

        complex_obj = {
            **admin,
            **fairway_data,
            "boven_beneden": boven_beneden,
            "berths": berths_data,
            "sections": sections_data,
            "disk_locks": matched_disk_locks,
            "disk_bridges": matched_disk_bridges,
            "disk_complex_id": disk_complex_id,
            "disk_complex_name": disk_complex_name,
            "locks": locks_copy,
        }
        enriched.append(complex_obj)

    return enriched


def group_complexes(data: Dict[str, Any], network_graph=None) -> List[Dict]:
    """Group locks into complexes and enrich with ISRS, RIS, Fairway, Berth, Section, and DISK data."""
    admin_complexes = collect_lock_complexes(data)
    enriched = enrich_lock_complexes_spatial(
        admin_complexes, data, network_graph=network_graph
    )
    return enriched
