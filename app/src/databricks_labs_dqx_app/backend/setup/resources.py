"""Normalize installation-bound resources without deployment-origin logic."""

from collections.abc import Mapping
from dataclasses import dataclass

from pydantic import SecretStr

from databricks.labs.dqx.errors import InvalidParameterError
from databricks_labs_dqx_app.backend.config import AppConfig
from databricks_labs_dqx_app.backend.setup.audience import StudioAudience
from databricks_labs_dqx_app.backend.setup.errors import LakebaseDatabaseMismatchError
from databricks_labs_dqx_app.backend.setup.storage import StudioStorage
from databricks_labs_dqx_app.backend.sql_utils import validate_identifier
from databricks_labs_dqx_app.backend.volume import (
    VolumeLocation as VolumeLocation,
    parse_volume_path as parse_volume_path,
)


@dataclass(frozen=True)
class LakebaseConnection:
    """Normalized endpoint-based or platform-bound Lakebase connection."""

    endpoint: str | None
    host: str | None
    port: int
    database: str
    username: str | None
    password: SecretStr | None
    schema: str


@dataclass(frozen=True)
class BootstrapResources:
    """Bindings available before Studio storage is configured."""

    lakebase: LakebaseConnection
    warehouse_id: str
    job_id: str | None


@dataclass(frozen=True)
class ActiveResources:
    """Installation resources that passed setup readiness checks."""

    volume: VolumeLocation
    lakebase: LakebaseConnection
    warehouse_id: str
    job_id: str | None
    tmp_schema: str
    genie_schema: str
    demo_schema: str
    audience: StudioAudience


def build_active_resources(
    bootstrap: BootstrapResources, storage: StudioStorage, audience: StudioAudience
) -> ActiveResources:
    """Combine bootstrap bindings with resolved storage and audience.

    Args:
        bootstrap: Lakebase, warehouse and job bindings.
        storage: Resolved Studio storage layout.
        audience: Resolved Studio audience.

    Returns:
        Resources ready for activation.
    """
    return ActiveResources(
        volume=storage.volume_location,
        lakebase=bootstrap.lakebase,
        warehouse_id=bootstrap.warehouse_id,
        job_id=bootstrap.job_id,
        tmp_schema=storage.tmp_schema,
        genie_schema=storage.genie_schema,
        demo_schema=storage.demo_schema,
        audience=audience,
    )


def resolve_lakebase_connection(
    config: AppConfig,
    environ: Mapping[str, str],
) -> LakebaseConnection | None:
    """Normalize configured endpoint or platform Postgres binding values.

    Endpoint configuration takes precedence when supplied. No deployment mode
    or source metadata participates in resolution.

    Args:
        config: Application configuration.
        environ: Runtime environment values.

    Returns:
        A normalized connection, or *None* when no connection input exists.

    Raises:
        InvalidParameterError: If a supplied connection value is malformed.
        LakebaseDatabaseMismatchError: If the app's Lakebase binding (*PGDATABASE*) names a
            different database than the configured endpoint database.
    """
    schema = _validated_identifier(config.lakebase_schema_name, "Lakebase schema")
    endpoint = config.lakebase_endpoint.strip()
    if endpoint:
        _reject_control_characters(endpoint, "Lakebase endpoint")
        database = _required_value(config.lakebase_database_name, "Lakebase database")
        # The app's Lakebase binding sets PGDATABASE to the bound database's Postgres
        # name (as the Marketplace install, which connects with it, relies on).
        bound_database = environ.get("PGDATABASE", "").strip()
        if bound_database and bound_database != database:
            raise LakebaseDatabaseMismatchError()
        return LakebaseConnection(
            endpoint=endpoint,
            host=None,
            port=5432,
            database=database,
            username=None,
            password=None,
            schema=schema,
        )

    host = environ.get("PGHOST", "").strip()
    if not host:
        return None
    _reject_control_characters(host, "Lakebase host")
    port = _parse_port(environ.get("PGPORT", "5432"))
    database = _required_value(
        environ.get("PGDATABASE") or config.lakebase_database_name,
        "Lakebase database",
    )
    username = environ.get("PGUSER", "").strip() or None
    if username is not None:
        _reject_control_characters(username, "Lakebase username")
    raw_password = environ.get("PGPASSWORD")
    return LakebaseConnection(
        endpoint=None,
        host=host,
        port=port,
        database=database,
        username=username,
        password=SecretStr(raw_password) if raw_password else None,
        schema=schema,
    )


def _parse_port(raw_port: str) -> int:
    try:
        port = int(raw_port)
    except (TypeError, ValueError):
        raise InvalidParameterError("Lakebase port must be an integer between 1 and 65535.") from None
    if not 1 <= port <= 65535:
        raise InvalidParameterError("Lakebase port must be an integer between 1 and 65535.")
    return port


def _required_value(value: str, label: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise InvalidParameterError(f"{label} is required.")
    _reject_control_characters(cleaned, label)
    return cleaned


def _validated_identifier(value: str, label: str) -> str:
    cleaned = value.strip()
    try:
        return validate_identifier(cleaned)
    except ValueError:
        raise InvalidParameterError(f"{label} contains an invalid identifier.") from None


def _reject_control_characters(value: str, label: str) -> None:
    if any(ord(character) < 32 or ord(character) == 127 for character in value):
        raise InvalidParameterError(f"{label} contains invalid control characters.")
