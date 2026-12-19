import asyncio
import hashlib
import json
import logging
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import CatalogInfo, SchemaInfo, TableInfo

from ..cache import app_cache
from ..tag_ids import CurrentTableTags

if TYPE_CHECKING:
    from ..sql_executor import SqlExecutor

logger = logging.getLogger(__name__)

_CATALOG_TTL = 300  # 5 min  — catalog list changes rarely
_SCHEMA_TTL = 300  # 5 min
_TABLE_TTL = 180  # 3 min  — tables added more frequently
_COLUMN_TTL = 600  # 10 min — schema changes rarely
_TAGS_TTL = 300  # 5 min — tags change infrequently


@dataclass
class TableColumn:
    name: str
    type_name: str
    comment: str | None
    nullable: bool
    position: int


@dataclass
class TableTags:
    table_fqn: str
    table_tags: list[str]
    column_tags: dict[str, list[str]]


@dataclass
class GovernedTag:
    """A governed Unity Catalog tag key (or ``key=value``) with its description."""

    tag: str
    description: str | None


def read_column_tags(sql: "SqlExecutor", table_fqn: str) -> dict[str, list[str]]:
    """Return a ``column_name -> ["key" | "key=value", ...]`` map for a table.

    Sources tags from ``<catalog>.information_schema.column_tags`` — the reliable
    source for column governed tags. The ``WorkspaceClient.tables.get`` SDK field
    is unreliable for column tags (it returns ``tags=None`` for columns that do
    carry a governed tag), so tag matching must not depend on it.

    Best-effort: validates *table_fqn*, backtick-quotes the catalog, escapes the
    schema/table string literals, and gates the assembled query with
    :func:`is_sql_query_safe` before execution. Any failure (validation, unsafe
    query, or a SQL error) yields an empty map so a tag-read failure never aborts
    the caller. Never raises.
    """
    from databricks.labs.dqx.utils import is_sql_query_safe

    from ..sql_utils import escape_sql_string, quote_ident, validate_fqn

    tags: dict[str, list[str]] = {}
    try:
        validate_fqn(table_fqn)
        catalog, schema, table = table_fqn.split(".")
        query = (
            "SELECT column_name, tag_name, tag_value "
            f"FROM {quote_ident(catalog)}.information_schema.column_tags "
            f"WHERE schema_name = '{escape_sql_string(schema)}' "
            f"AND table_name = '{escape_sql_string(table)}'"
        )
        if not is_sql_query_safe(query):
            logger.warning(f"Skipping unsafe column-tag query for {table_fqn}")
            return {}
        rows = sql.query(query)
    except Exception:
        logger.warning(f"Failed to read column tags for {table_fqn}")
        return {}

    for row in rows:
        column_name = row[0] if len(row) > 0 else None
        tag_name = row[1] if len(row) > 1 else None
        tag_value = row[2] if len(row) > 2 else None
        if not column_name or not tag_name:
            continue
        tag_str = f"{tag_name}={tag_value}" if isinstance(tag_value, str) and tag_value else tag_name
        tags.setdefault(column_name, []).append(tag_str)
    return tags


_VISIBLE_TABLE = "visible_table"
"""Row marker in :func:`read_object_tags` for a table listed in ``information_schema.tables``."""


def read_object_tags(sql: "SqlExecutor", table_fqns: list[str]) -> dict[str, CurrentTableTags]:
    """Return ``table_fqn -> CurrentTableTags``: the catalog, schema, table and column tags of each table.

    Tag ids are ``catalog:<key>``, ``schema:<key>``, ``table:<key>`` and
    ``column:<key>`` (see :mod:`..tag_ids`); a key-only tag has the value ``""``.
    Reads ``<catalog>.information_schema.{catalog,schema,table,column}_tags``
    and ``information_schema.tables`` with one query per catalog, so it only
    sees objects the executor's identity can see. Only tables listed in
    ``information_schema.tables`` get an entry: a catalog or schema tag is never
    copied onto a table the identity cannot see, and a table in a catalog it
    cannot read is left out entirely.

    Best-effort per catalog: invalid FQNs and cross-table SQL-check keys are skipped, and a catalog whose query
    is unsafe or fails contributes no tables, so a tag-read failure never aborts
    the caller. Never raises. Every visible table gets an entry, empty when it
    has no tags.
    """
    from databricks.labs.dqx.utils import is_sql_query_safe

    from ..sql_utils import escape_sql_string, quote_ident, sql_string_in_list, validate_fqn
    from ..tag_ids import COLUMN_TAG_SOURCE, UC_TAG_SOURCES, tag_id

    tables_by_catalog: dict[str, set[tuple[str, str]]] = {}
    for fqn in table_fqns:
        try:
            validate_fqn(fqn)
        except ValueError:
            continue
        parts = fqn.split(".")
        if len(parts) != 3:
            continue  # validate_fqn also accepts cross-table SQL-check keys, which have no table
        catalog, schema, table = parts
        tables_by_catalog.setdefault(catalog, set()).add((schema, table))

    object_tags: dict[str, dict[str, str]] = {}
    column_tags: dict[str, dict[str, dict[str, str]]] = {}
    for catalog, tables in sorted(tables_by_catalog.items()):
        info = f"{quote_ident(catalog)}.information_schema"
        schemas = sql_string_in_list(sorted({schema for schema, _ in tables}))
        names = sql_string_in_list(sorted({table for _, table in tables}))
        query = (
            f"SELECT '{_VISIBLE_TABLE}', table_schema, table_name, CAST(NULL AS STRING), "
            "CAST(NULL AS STRING), CAST(NULL AS STRING) "
            f"FROM {info}.tables WHERE table_schema IN ({schemas}) AND table_name IN ({names}) "
            "UNION ALL SELECT 'catalog', CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), "
            "tag_name, tag_value "
            f"FROM {info}.catalog_tags WHERE catalog_name = '{escape_sql_string(catalog)}' "
            "UNION ALL SELECT 'schema', schema_name, CAST(NULL AS STRING), CAST(NULL AS STRING), tag_name, tag_value "
            f"FROM {info}.schema_tags WHERE schema_name IN ({schemas}) "
            "UNION ALL SELECT 'table', schema_name, table_name, CAST(NULL AS STRING), tag_name, tag_value "
            f"FROM {info}.table_tags WHERE schema_name IN ({schemas}) AND table_name IN ({names}) "
            "UNION ALL SELECT 'column', schema_name, table_name, column_name, tag_name, tag_value "
            f"FROM {info}.column_tags WHERE schema_name IN ({schemas}) AND table_name IN ({names})"
        )
        try:
            if not is_sql_query_safe(query):
                logger.warning("Skipping an unsafe Unity Catalog tag query")
                continue
            rows = [(list(row) + [None] * 6)[:6] for row in sql.query(query)]
        except Exception:
            logger.warning("Failed to read Unity Catalog tags for one catalog", exc_info=True)
            continue
        visible = {(row[1], row[2]) for row in rows if row[0] == _VISIBLE_TABLE} & tables
        for schema, table in visible:
            object_tags[f"{catalog}.{schema}.{table}"] = {}
            column_tags[f"{catalog}.{schema}.{table}"] = {}
        for level, schema, table, column, key, value in rows:
            if not isinstance(level, str) or level not in UC_TAG_SOURCES or not isinstance(key, str) or not key:
                continue
            tag_value = value if isinstance(value, str) else ""
            if level == COLUMN_TAG_SOURCE:
                if (schema, table) in visible and isinstance(column, str) and column:
                    column_tags[f"{catalog}.{schema}.{table}"].setdefault(column, {})[tag_id(level, key)] = tag_value
                continue
            matching = [
                (s, t) for s, t in visible if level == "catalog" or (s == schema and (level == "schema" or t == table))
            ]
            for s, t in matching:
                object_tags[f"{catalog}.{s}.{t}"][tag_id(level, key)] = tag_value
    return {fqn: CurrentTableTags(object_tags=tags, column_tags=column_tags[fqn]) for fqn, tags in object_tags.items()}


class DiscoveryService:
    """OBO-scoped Unity Catalog browsing with per-user response caching."""

    def __init__(self, ws: WorkspaceClient, user_id: str, sql: "SqlExecutor | None" = None) -> None:
        self._ws = ws
        self.user_id = user_id  # exposed for the {_user} cache key expansion
        self._sql = sql

    # ── synchronous ────────────────────────────────────────────

    def list_catalogs(self) -> list[CatalogInfo]:
        return list(self._ws.catalogs.list())

    def list_schemas(self, catalog: str) -> list[SchemaInfo]:
        return list(self._ws.schemas.list(catalog_name=catalog))

    def list_tables(self, catalog: str, schema: str) -> list[TableInfo]:
        return list(self._ws.tables.list(catalog_name=catalog, schema_name=schema))

    def get_table_owner(self, table_fqn: str) -> str | None:
        """Return the Unity Catalog owner of *table_fqn*, or ``None``.

        Runs on-behalf-of the calling user, so it only succeeds when the user
        can read the table's metadata. The owner is UC's raw principal display
        value — it may be a user, a group, or a service principal; callers
        store it verbatim and must not assume it is a person. Any failure
        (missing table, permission denied, transient error) is swallowed and
        reported as ``None`` so callers can fall back gracefully.
        """
        try:
            table_info = self._ws.tables.get(full_name=table_fqn)
        except Exception as e:
            logger.warning("Failed to resolve UC owner for %s: %s", table_fqn, e)
            return None
        owner = (table_info.owner or "").strip()
        return owner or None

    def get_table_columns(self, catalog: str, schema: str, table: str) -> list[TableColumn]:
        full_name = f"{catalog}.{schema}.{table}"
        table_info = self._ws.tables.get(full_name=full_name)
        if not table_info.columns:
            return []
        return [
            TableColumn(
                name=col.name or "",
                type_name=col.type_name.value if col.type_name else "",
                comment=col.comment,
                nullable=bool(col.nullable),
                position=col.position or 0,
            )
            for col in table_info.columns
        ]

    def get_table_schema_ddl(self, table_fqn: str) -> str:
        """Return the Spark DDL string for a UC table, ordered by column position.

        Used by the schema-validation rule builder to snapshot the current
        shape of a table so the user has something concrete to start from.
        We prefer ``type_text`` because it preserves parameterised and
        nested types (``DECIMAL(10,2)``, ``ARRAY<STRING>``, ``STRUCT<...>``)
        — the SDK ``type_name`` enum loses precision on those.
        """
        table_info = self._ws.tables.get(full_name=table_fqn)
        columns = table_info.columns or []
        ordered = sorted(columns, key=lambda c: c.position or 0)
        parts: list[str] = []
        for col in ordered:
            name = (col.name or "").strip()
            if not name:
                continue
            type_text = (getattr(col, "type_text", None) or "").strip()
            if not type_text and col.type_name:
                # Fallback for older SDKs that don't surface ``type_text``.
                type_text = col.type_name.value
            if not type_text:
                continue
            parts.append(f"{_quote_ddl_identifier(name)} {type_text}")
        return ", ".join(parts)

    def get_table_tags(self, catalog: str, schema: str, table: str) -> TableTags:
        """Get tags for a table and its columns from Unity Catalog."""
        full_name = f"{catalog}.{schema}.{table}"
        table_tags: list[str] = []
        column_tags: dict[str, list[str]] = {}

        try:
            # Get table info which includes column metadata
            table_info = self._ws.tables.get(full_name=full_name)

            # Extract table-level tags if available (SDK versions may lack the attribute)
            tbl_tags = getattr(table_info, "tags", None)
            if tbl_tags:
                for tag in tbl_tags:
                    if tag.key:
                        tag_str = f"{tag.key}={tag.value}" if tag.value else tag.key
                        table_tags.append(tag_str)

            # Extract column-level tags. The reliable source is
            # ``information_schema.column_tags`` via SQL; the ``tables.get``
            # column ``tags`` field is unreliable (returns ``None`` for columns
            # that do carry governed tags). Fall back to the SDK scan only when
            # no SQL executor is injected.
            if self._sql is not None:
                column_tags = read_column_tags(self._sql, full_name)
            elif table_info.columns:
                for col in table_info.columns:
                    col_name = col.name or ""
                    col_tags_attr = getattr(col, "tags", None)
                    if col_tags_attr:
                        col_tags = []
                        for tag in col_tags_attr:
                            if tag.key:
                                tag_str = f"{tag.key}={tag.value}" if tag.value else tag.key
                                col_tags.append(tag_str)
                        if col_tags:
                            column_tags[col_name] = col_tags

        except Exception as e:
            logger.warning(f"Failed to get tags for {full_name}: {e}")

        return TableTags(
            table_fqn=full_name,
            table_tags=table_tags,
            column_tags=column_tags,
        )

    def list_governed_tags(self) -> list[GovernedTag]:
        """Distinct governed tag keys/values visible to the caller (OBO), sorted.

        Sources governed tags via ``SHOW GOVERNED TAGS`` over the SQL warehouse
        (the ``sql`` scope the app already holds) — the SDK ``tag_policies`` API
        needs a ``tags`` OAuth scope the app's OBO token does not carry. The
        statement returns one row per governed tag with columns
        ``[Tag Key, Id, Description, Values, Create Time, Update Time]`` where
        *Values* is a JSON-array string of the tag's allowed values.

        For each row it emits the bare ``tag_key`` plus, for every allowed
        value, a ``"tag_key=value"`` entry — both carrying the tag's
        description. Empty/whitespace keys are skipped; *Values* is parsed
        defensively (a parse failure or non-list simply yields no value
        entries). Results are deduplicated by ``tag`` (first description wins)
        and sorted by ``tag``. Best-effort: returns ``[]`` on any failure so the
        route can keep responding with HTTP 200. Never raises.
        """
        if self._sql is None:
            logger.warning("governed tag discovery skipped: no SQL executor available")
            return []

        from databricks.labs.dqx.utils import is_sql_query_safe

        query = "SHOW GOVERNED TAGS"
        try:
            if not is_sql_query_safe(query):
                logger.warning("governed tag discovery skipped: SHOW GOVERNED TAGS rejected as unsafe")
                return []
            rows = self._sql.query(query)
        except Exception as e:
            logger.warning(f"governed tag discovery failed: {e}")
            return []

        by_tag: dict[str, GovernedTag] = {}

        def _add(tag: str, description: str | None) -> None:
            if tag not in by_tag:
                by_tag[tag] = GovernedTag(tag=tag, description=description)

        for row in rows:
            tag_key = (row[0] or "").strip() if len(row) > 0 and row[0] else ""
            if not tag_key:
                continue
            raw_description = row[2] if len(row) > 2 else None
            description = raw_description if isinstance(raw_description, str) and raw_description.strip() else None
            _add(tag_key, description)

            values_json = row[3] if len(row) > 3 else None
            if not isinstance(values_json, str):
                continue
            try:
                values = json.loads(values_json)
            except (ValueError, TypeError):
                continue
            if not isinstance(values, list):
                continue
            for value in values:
                if not isinstance(value, str) or not value.strip():
                    continue
                _add(f"{tag_key}={value}", description)

        return [by_tag[tag] for tag in sorted(by_tag)]

    def list_object_tags(self, table_fqns: tuple[str, ...]) -> dict[str, CurrentTableTags]:
        """Catalog, schema, table and column tags of *table_fqns* the caller can see (see :func:`read_object_tags`)."""
        if self._sql is None:
            logger.warning("Unity Catalog tag read skipped: no SQL executor available")
            return {}
        return read_object_tags(self._sql, list(table_fqns))

    # ── async wrappers (cached per user) ───────────────────────

    @app_cache.cached("discovery:{_user}:catalogs", ttl=_CATALOG_TTL)
    async def list_catalogs_async(self) -> list[CatalogInfo]:
        return await asyncio.to_thread(self.list_catalogs)

    @app_cache.cached("discovery:{_user}:schemas:{catalog}", ttl=_SCHEMA_TTL)
    async def list_schemas_async(self, catalog: str) -> list[SchemaInfo]:
        return await asyncio.to_thread(self.list_schemas, catalog)

    @app_cache.cached("discovery:{_user}:tables:{catalog}:{schema}", ttl=_TABLE_TTL)
    async def list_tables_async(self, catalog: str, schema: str) -> list[TableInfo]:
        return await asyncio.to_thread(self.list_tables, catalog, schema)

    @app_cache.cached("discovery:{_user}:columns:{catalog}:{schema}:{table}", ttl=_COLUMN_TTL)
    async def get_table_columns_async(self, catalog: str, schema: str, table: str) -> list[TableColumn]:
        return await asyncio.to_thread(self.get_table_columns, catalog, schema, table)

    @app_cache.cached("discovery:{_user}:tags:{catalog}:{schema}:{table}", ttl=_TAGS_TTL)
    async def get_table_tags_async(self, catalog: str, schema: str, table: str) -> TableTags:
        return await asyncio.to_thread(self.get_table_tags, catalog, schema, table)

    @app_cache.cached("discovery:{_user}:schema_ddl:{table_fqn}", ttl=_COLUMN_TTL)
    async def get_table_schema_ddl_async(self, table_fqn: str) -> str:
        return await asyncio.to_thread(self.get_table_schema_ddl, table_fqn)

    async def list_object_tags_async(self, table_fqns: tuple[str, ...]) -> dict[str, CurrentTableTags]:
        """Cached :meth:`list_object_tags`, keyed by a digest of *table_fqns* so the key stays short."""
        digest = hashlib.sha256("\n".join(table_fqns).encode("utf-8")).hexdigest()
        return await self._cached_object_tags(digest, table_fqns)

    @app_cache.cached("discovery:{_user}:object_tags:{fqns_digest}", ttl=_TAGS_TTL)
    async def _cached_object_tags(self, fqns_digest: str, table_fqns: tuple[str, ...]) -> dict[str, CurrentTableTags]:
        del fqns_digest  # only names the cache entry
        return await asyncio.to_thread(self.list_object_tags, table_fqns)

    @app_cache.cached("discovery:{_user}:governed_tags", ttl=_TAGS_TTL)
    async def list_governed_tags_async(self) -> list[GovernedTag]:
        return await asyncio.to_thread(self.list_governed_tags)


# Identifiers with characters outside ``[A-Za-z0-9_]`` must be back-tick
# quoted in DDL, otherwise ``has_valid_schema`` will fail to parse the
# expected schema. Embedded back-ticks are doubled per Spark's grammar.
_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _quote_ddl_identifier(name: str) -> str:
    if _SAFE_IDENTIFIER.match(name):
        return name
    return "`" + name.replace("`", "``") + "`"
