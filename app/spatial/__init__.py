"""Spatial operations for impact assessments.

This package provides spatial operations including:
- Overlay operations (buffer, difference with precision control)
- Common operations (clip, spatial join with precision, geometry validation)
- General utilities (CRS handling, precision models)

Commonly used exports:
- buffer_with_dissolve: Buffer with optional dissolve
- spatial_join_intersect: Spatial intersection with precision control (replaces PairwiseIntersect)
- spatial_difference_with_precision: Difference (erase) with precision control
- clip_gdf: Clip GeoDataFrame to extent
- make_valid_geometries: Repair invalid geometries
- ensure_crs: CRS validation and transformation
- apply_precision: Apply precision model to geometries
"""

# Common operations
from app.spatial.operations import (
    clip_gdf,
    make_valid_geometries,
    spatial_join_intersect,
)

# Overlay operations
from app.spatial.overlay import (
    buffer_with_dissolve,
    spatial_difference_with_precision,
)

# General utilities
from app.spatial.utils import apply_precision, ensure_crs

__all__ = [
    "buffer_with_dissolve",
    "spatial_difference_with_precision",
    "clip_gdf",
    "spatial_join_intersect",
    "make_valid_geometries",
    "ensure_crs",
    "apply_precision",
]
