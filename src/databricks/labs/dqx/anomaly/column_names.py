"""Allocate transient anomaly columns without replacing source fields."""

import re
import uuid

from pyspark.sql.types import StructField, StructType


def names_resolve_same(left: str, right: str, *, case_sensitive: bool = False) -> bool:
    """Compare literal identifiers without expanding Unicode letters into multiple characters."""
    if case_sensitive:
        return left == right
    return re.fullmatch(re.escape(left), right, flags=re.IGNORECASE) is not None


def resolve_column_field(schema: StructType, name: str) -> StructField | None:
    """Find *name* in *schema* the way Spark resolves a column by default.

    An exact match wins; otherwise a single case-insensitive match is used, so a frame with *EVENT_TS*
    serves a model trained on *event_ts* exactly as *F.col* would. Returns *None* when the column is
    absent or the name is ambiguous, leaving the caller to raise an error that names it.
    """
    for field in schema.fields:
        if field.name == name:
            return field
    matches = [field for field in schema.fields if names_resolve_same(name, field.name)]
    return matches[0] if len(matches) == 1 else None


def reserve_temporary_column(preferred: str, occupied_names: set[str]) -> str:
    """Reserve a name against case-insensitive input and generated names.

    The supplied set is updated so successive allocations cannot collide. On a
    conflict, use DQX's existing UUID-suffix convention for temporary columns.
    Names are transient and never persisted.
    """
    candidate = preferred
    while any(names_resolve_same(candidate, name) for name in occupied_names):
        candidate = f"{preferred}_{uuid.uuid4().hex}"
    occupied_names.add(candidate)
    return candidate
