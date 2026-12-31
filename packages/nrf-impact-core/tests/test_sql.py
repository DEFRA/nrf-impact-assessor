"""SQL identifier guards."""

import pytest

from nrf_impact_core.sql import assert_safe_identifier, assert_safe_qualified


@pytest.mark.parametrize("value", ["nn_catchments", "_x", "Table1"])
def test_safe_identifier_accepts(value):
    assert_safe_identifier(value, "table")


@pytest.mark.parametrize(
    "value", ["", "1table", "a-b", "a.b", "x; DROP TABLE users; --", "a b"]
)
def test_safe_identifier_rejects(value):
    with pytest.raises(ValueError, match="Unsafe SQL identifier"):
        assert_safe_identifier(value, "table")


def test_safe_qualified_accepts_schema_and_table():
    assert_safe_qualified("public.nn_catchments", "qualified")


@pytest.mark.parametrize("value", ["nn_catchments", "a.b.c", "public.x;--", ".x"])
def test_safe_qualified_rejects(value):
    with pytest.raises(ValueError, match="Unsafe qualified table name"):
        assert_safe_qualified(value, "qualified")
