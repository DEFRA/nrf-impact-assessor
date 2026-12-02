"""Coordinate reference systems the assessments accept.

Kept free of geopandas and pyproj so lightweight callers, such as the SQS
poll loop, can import it.
"""

SUPPORTED_CRS = {
    27700: "British National Grid",
    4326: "WGS 84",
}
