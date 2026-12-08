import logging
from typing import List, Dict
import pandas as pd
from shapely import wkt
from shapely.geometry import Point, mapping, LineString
from pyproj import Geod

from fis import utils

logger = logging.getLogger(__name__)
geod = Geod(ellps="WGS84")


def generate_simplified_passages(
    complexes: List[Dict], structure_type: str
) -> List[Dict]:
    """
    Generates simplified node and edge features for a list of structures.
    Used in 'simplified' mode or for standalone structures.
    """
    features = []
    passages_by_pair: Dict[tuple, Dict] = {}
    for comp in complexes:
        cid = utils.stringify_id(comp["id"])
        spliced = comp.get("spliced_domain")
        if spliced:
            pt_split = wkt.loads(spliced["entry_point"])
            pt_merge = wkt.loads(spliced["exit_point"])
            split_id = spliced["entry_node"]
            merge_id = spliced["exit_node"]
        else:
            bwkt = comp.get("geometry_before_wkt")
            awkt = comp.get("geometry_after_wkt")

            if not bwkt or not awkt:
                logger.debug(
                    f"Skipping simplified passage for {structure_type} {cid}: missing split/merge wkt"
                )
                continue

            geom_before = wkt.loads(bwkt)
            geom_after = wkt.loads(awkt)

            pt_split = Point(geom_before.coords[-1])
            pt_merge = Point(geom_after.coords[0])
            split_id = f"{structure_type}_{cid}_split"
            merge_id = f"{structure_type}_{cid}_merge"

        line_passage = LineString([pt_split, pt_merge])

        # Common properties for nodes and edges
        base_props = {
            "structure_type": structure_type,
            "structure_id": cid,
            "name": comp.get("name", comp.get("name")),
        }

        if not spliced:
            # 1. Create split node
            features.append(
                {
                    "type": "Feature",
                    "geometry": mapping(pt_split),
                    "properties": base_props
                    | {
                        "id": split_id,
                        "feature_type": "node",
                        "node_type": f"{structure_type}_split",
                    },
                }
            )

            # 2. Create merge node
            features.append(
                {
                    "type": "Feature",
                    "geometry": mapping(pt_merge),
                    "properties": base_props
                    | {
                        "id": merge_id,
                        "feature_type": "node",
                        "node_type": f"{structure_type}_merge",
                    },
                }
            )

        # Aggregate constraints
        agg_constraints = {}
        constituent_ids = []

        if structure_type == "bridge":
            widths, heights = [], []
            for op in comp.get("openings", []):
                constituent_ids.append(str(op["id"]))
                # Opening dimensions are now dim_structural_width and dim_gate_width
                # Bridge passage constraints typically look at the bottleneck (min width/height)
                w, h = op.get("dim_gate_width"), op.get("dim_height")
                if pd.notna(w):
                    widths.append(float(w))
                if pd.notna(h):
                    heights.append(float(h))

            if widths:
                agg_constraints["dim_gate_width"] = min(widths)
            if heights:
                agg_constraints["dim_height"] = min(heights)

        elif structure_type == "lock":
            widths, lengths = [], []
            for child in comp.get("locks", []):
                for ch in child.get("chambers", []):
                    constituent_ids.append(str(ch["id"]))
                    w, ch_len = ch.get("dim_gate_width"), ch.get("dim_usable_length")
                    if pd.notna(w):
                        widths.append(float(w))
                    if pd.notna(ch_len):
                        lengths.append(float(ch_len))

            if widths:
                # For simplified passages, we represent the capacity of the complex
                agg_constraints["dim_gate_width"] = max(widths)
            if lengths:
                agg_constraints["dim_usable_length"] = max(lengths)

        # 3. Create passage edge
        sections = comp.get("sections", [])
        best_sec_id = None
        if sections:
            best_sec = next(
                (s for s in sections if s.get("relation") == "overlap"), sections[0]
            )
            best_sec_id = best_sec.get("id")

        edge_props = base_props | {
            "id": f"{structure_type}_passage_{cid}",
            "feature_type": "fairway_segment",
            "segment_type": f"{structure_type}_passage",
            "section_id": best_sec_id,
            "source_node": split_id,
            "target_node": merge_id,
            "length_m": geod.geometry_length(line_passage),
            "constituent_ids": ",".join(constituent_ids),
        }
        edge_props.update(agg_constraints)

        edge_feat = {
            "type": "Feature",
            "geometry": mapping(line_passage),
            "properties": edge_props,
        }
        if spliced:
            pair_key = tuple(sorted((str(split_id), str(merge_id))))
            existing = passages_by_pair.get(pair_key)
            if existing is None:
                passages_by_pair[pair_key] = edge_feat
                features.append(edge_feat)
            else:
                ex_props = existing["properties"]
                ex_ids = [
                    x for x in ex_props.get("constituent_ids", "").split(",") if x
                ]
                ex_ids.extend(constituent_ids)
                ex_props["constituent_ids"] = ",".join(dict.fromkeys(ex_ids))
                for attr in ("dim_gate_width", "dim_usable_length", "dim_height"):
                    val_new = agg_constraints.get(attr)
                    val_old = ex_props.get(attr)
                    if val_new is not None:
                        if val_old is None:
                            ex_props[attr] = val_new
                        elif structure_type == "lock":
                            ex_props[attr] = max(val_old, val_new)
                        else:
                            ex_props[attr] = min(val_old, val_new)
        else:
            features.append(edge_feat)

    return features
