"""Tag identifiers shared by the Studio tag filters and the Results tag breakdowns.

A tag id is ``<source>:<key>``. *source* says where the tag lives: on a rule
(free-text Studio tags, frozen with each run), or on a Unity Catalog catalog,
schema, table or column. A check's column tags are the Unity Catalog tags of
the columns it checks. The source keeps tags with the same key apart.
"""

from dataclasses import dataclass, field

RULE_TAG_SOURCE = "rule"
COLUMN_TAG_SOURCE = "column"
UC_OBJECT_TAG_SOURCES: tuple[str, ...] = ("catalog", "schema", "table")
UC_TAG_SOURCES: tuple[str, ...] = (*UC_OBJECT_TAG_SOURCES, COLUMN_TAG_SOURCE)
TAG_SOURCES: tuple[str, ...] = (*UC_TAG_SOURCES, RULE_TAG_SOURCE)


def tag_id(source: str, key: str) -> str:
    """Return the tag id of *key* on *source*."""
    return f"{source}:{key}"


def split_tag_id(value: str) -> tuple[str, str] | None:
    """Split a tag id into (source, key), or None when it has no known source or no key."""
    source, sep, key = value.partition(":")
    if not sep or not key or source not in TAG_SOURCES:
        return None
    return source, key


@dataclass(frozen=True)
class CurrentTableTags:
    """The current Unity Catalog tags of one table and its columns.

    *object_tags* maps the ``catalog:``, ``schema:`` and ``table:`` tag ids of
    the table to their values; *column_tags* maps each tagged column to its
    ``column:`` tag ids and values. A key-only tag has the value ``""``.
    """

    object_tags: dict[str, str] = field(default_factory=dict)
    column_tags: dict[str, dict[str, str]] = field(default_factory=dict)
