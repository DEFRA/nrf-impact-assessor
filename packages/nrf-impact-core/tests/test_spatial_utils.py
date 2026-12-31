"""Unit tests for spatial utilities."""

import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import Point, Polygon


def test_ensure_crs_no_transformation_when_already_correct():
    """Test that no transformation occurs when GDF is already in target CRS."""
    from nrf_impact_core.spatial.utils import ensure_crs

    # Arrange: Create GeoDataFrame in BNG (EPSG:27700)
    gdf = gpd.GeoDataFrame(
        {"id": [1, 2]},
        geometry=[Point(529000, 179000), Point(530000, 180000)],
        crs="EPSG:27700",
    )

    # Act
    result = ensure_crs(gdf, target_crs="EPSG:27700")

    # Assert: Should return the original object (no copy/transform)
    assert result.crs == "EPSG:27700"
    assert result is gdf


def test_ensure_crs_transformation_when_different():
    """Test that transformation occurs when CRS differs."""
    from nrf_impact_core.spatial.utils import ensure_crs

    # Arrange: Create GeoDataFrame in WGS84 (EPSG:4326)
    gdf = gpd.GeoDataFrame({"id": [1]}, geometry=[Point(-1.5, 53.8)], crs="EPSG:4326")

    # Act
    result = ensure_crs(gdf, target_crs="EPSG:27700")

    # Assert: Should be transformed copy with coordinates in BNG metres
    assert result.crs == "EPSG:27700"
    assert result is not gdf
    assert result.geometry.iloc[0].x > 400000  # BNG easting in metres
    assert result.geometry.iloc[0].y > 400000  # BNG northing in metres


def test_ensure_crs_raises_error_when_no_crs():
    """Test that error is raised when input has no CRS."""
    from nrf_impact_core.spatial.utils import ensure_crs

    # Arrange: Create GeoDataFrame without CRS
    gdf = gpd.GeoDataFrame({"id": [1]}, geometry=[Point(0, 0)], crs=None)

    # Act & Assert: Should raise ValueError
    with pytest.raises(ValueError, match="no CRS defined"):
        ensure_crs(gdf)


def test_ensure_crs_custom_target():
    """Test that custom target CRS works."""
    from nrf_impact_core.spatial.utils import ensure_crs

    # Arrange: Create GeoDataFrame in BNG
    gdf = gpd.GeoDataFrame(
        {"id": [1]}, geometry=[Point(529000, 179000)], crs="EPSG:27700"
    )

    # Act
    result = ensure_crs(gdf, target_crs="EPSG:4326")

    # Assert: Should transform to WGS84 with lon/lat in UK range
    assert result.crs == "EPSG:4326"
    assert -2 < result.geometry.iloc[0].x < 0  # Longitude
    assert 50 < result.geometry.iloc[0].y < 55  # Latitude


def test_ensure_crs_rejects_unsupported_crs():
    """Test that an unsupported but valid CRS (e.g. Web Mercator) is rejected."""
    from nrf_impact_core.spatial.utils import UnsupportedCRSError, ensure_crs

    gdf = gpd.GeoDataFrame({"id": [1]}, geometry=[Point(0, 0)], crs="EPSG:3857")

    with pytest.raises(
        UnsupportedCRSError, match="Unsupported coordinate reference system"
    ):
        ensure_crs(gdf)


def test_partition_by_bounds_no_duplicate_rows_on_chunk_boundary():
    """Test chunk partitioning does not duplicate features on boundaries."""
    from nrf_impact_core.spatial.overlay import _partition_by_bounds

    # Build 100 features
    input_geoms = [
        Polygon([(i, 0), (i + 1, 0), (i + 1, 1), (i, 1)]) for i in range(100)
    ]
    input_gdf = gpd.GeoDataFrame(
        {"RLB_ID": list(range(100))},
        geometry=input_geoms,
        crs="EPSG:27700",
    )

    chunks = _partition_by_bounds(input_gdf, n_chunks=2)
    assert len(chunks) == 2

    # Every original row should appear exactly once across chunks
    combined_ids = pd.concat([chunk["RLB_ID"] for chunk in chunks], ignore_index=True)
    assert len(combined_ids) == len(input_gdf)
    assert combined_ids.nunique() == len(input_gdf)


def test_partition_by_bounds_assigns_centroid_on_the_split_to_one_chunk():
    """A centroid landing exactly on a chunk boundary belongs to one chunk only.

    If both strips included their shared edge, such a feature would be
    processed twice and the parallel overlay would emit a duplicate row.
    """
    from nrf_impact_core.spatial.overlay import _partition_by_bounds

    # Unit squares centred on x = 0, 1, 2 give total bounds -0.5..2.5.
    # With two chunks the split falls at x = 1.0, exactly on a centroid.
    input_gdf = gpd.GeoDataFrame(
        {"RLB_ID": [1, 2, 3]},
        geometry=[
            Polygon([(x - 0.5, 0), (x + 0.5, 0), (x + 0.5, 1), (x - 0.5, 1)])
            for x in (0, 1, 2)
        ],
        crs="EPSG:27700",
    )

    chunks = _partition_by_bounds(input_gdf, n_chunks=2)

    combined_ids = pd.concat([chunk["RLB_ID"] for chunk in chunks], ignore_index=True)
    assert sorted(combined_ids) == [1, 2, 3]
