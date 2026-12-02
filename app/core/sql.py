"""Guards for SQL identifiers that are interpolated into text() queries."""

import re

_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SAFE_QUALIFIED_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$")


def assert_safe_identifier(value: str, label: str) -> None:
    """Raise ValueError if value is not a safe SQL identifier.

    Prevents SQL injection via caller-supplied field names interpolated
    into text() queries. Allows only alphanumeric characters and underscores,
    starting with a letter or underscore.
    """
    if not _SAFE_IDENTIFIER_RE.fullmatch(value):
        msg = f"Unsafe SQL identifier for {label!r}: {value!r}. Only letters, digits, and underscores are permitted."
        raise ValueError(msg)


def assert_safe_qualified(value: str, label: str) -> None:
    """Raise ValueError if value is not a safe schema.table qualified name."""
    if not _SAFE_QUALIFIED_RE.fullmatch(value):
        msg = f"Unsafe qualified table name for {label!r}: {value!r}. Expected format: schema.table with only safe identifier characters."
        raise ValueError(msg)
