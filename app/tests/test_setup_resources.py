"""Tests for deployment-agnostic setup resource normalization."""

from pydantic import SecretStr
import pytest

from databricks.labs.dqx.errors import InvalidParameterError
from databricks_labs_dqx_app.backend.config import AppConfig
from databricks_labs_dqx_app.backend.runtime import Runtime
from databricks_labs_dqx_app.backend.setup.audience import resolve_audience
from databricks_labs_dqx_app.backend.setup.errors import LakebaseDatabaseMismatchError
from databricks_labs_dqx_app.backend.setup.resources import (
    ActiveResources,
    BootstrapResources,
    LakebaseConnection,
    VolumeLocation,
    parse_volume_path,
    build_active_resources,
    resolve_lakebase_connection,
)
from databricks_labs_dqx_app.backend.setup.storage import derive_storage


@pytest.mark.parametrize(
    "path",
    [
        "",
        "/Volumes/a/b",
        "/Volumes/a/b/c/d",
        "/Volumes/a/../c",
        "Volumes/a/b/c",
        "/Volumes/a/b/c/",
        "/Volumes/a/b/bad\nvolume",
    ],
)
def test_parse_volume_path_rejects_invalid_shapes(path: str) -> None:
    with pytest.raises(InvalidParameterError):
        parse_volume_path(path)


def test_parse_volume_path_derives_catalog_and_schema() -> None:
    assert parse_volume_path("/Volumes/main/dqx_studio/wheels") == VolumeLocation(
        catalog="main",
        schema="dqx_studio",
        volume="wheels",
        path="/Volumes/main/dqx_studio/wheels",
    )


def test_endpoint_lakebase_values_are_normalized() -> None:
    config = AppConfig(
        _env_file=None,
        lakebase_endpoint=" projects/p/branches/b/endpoints/e ",
        lakebase_database_name="databricks_postgres",
        lakebase_schema_name="dqx_studio",
    )

    assert resolve_lakebase_connection(config, {}) == LakebaseConnection(
        endpoint="projects/p/branches/b/endpoints/e",
        host=None,
        port=5432,
        database="databricks_postgres",
        username=None,
        password=None,
        schema="dqx_studio",
    )


def test_endpoint_lakebase_accepts_a_binding_to_the_same_database() -> None:
    config = AppConfig(
        _env_file=None,
        lakebase_endpoint="projects/p/branches/b/endpoints/e",
        lakebase_database_name="databricks_postgres",
    )

    result = resolve_lakebase_connection(config, {"PGDATABASE": "databricks_postgres"})

    assert result is not None
    assert result.database == "databricks_postgres"


def test_endpoint_lakebase_rejects_a_binding_to_a_different_database() -> None:
    """The binding grants CONNECT/CREATE on its database, so the app can't use another one."""
    config = AppConfig(
        _env_file=None,
        lakebase_endpoint="projects/p/branches/b/endpoints/e",
        lakebase_database_name="custom_db",
    )

    with pytest.raises(LakebaseDatabaseMismatchError, match="lakebase_database_id"):
        resolve_lakebase_connection(config, {"PGDATABASE": "databricks_postgres"})


def test_platform_lakebase_values_are_normalized() -> None:
    config = AppConfig(_env_file=None, lakebase_endpoint="", lakebase_schema_name="dqx_studio")

    result = resolve_lakebase_connection(
        config,
        {
            "PGHOST": "db.example",
            "PGPORT": "5433",
            "PGDATABASE": "dqx",
            "PGUSER": "app",
            "PGPASSWORD": "secret",
        },
    )

    assert result == LakebaseConnection(
        endpoint=None,
        host="db.example",
        port=5433,
        database="dqx",
        username="app",
        password=SecretStr("secret"),
        schema="dqx_studio",
    )


def test_empty_platform_database_uses_configured_fallback() -> None:
    """An empty platform binding must not discard the configured database name."""
    config = AppConfig(
        _env_file=None,
        lakebase_endpoint="",
        lakebase_database_name="databricks_postgres",
    )

    result = resolve_lakebase_connection(config, {"PGHOST": "db.example", "PGDATABASE": ""})

    assert result is not None
    assert result.database == "databricks_postgres"


def test_missing_lakebase_input_is_unresolved() -> None:
    config = AppConfig(_env_file=None, lakebase_endpoint="")

    assert resolve_lakebase_connection(config, {}) is None


def test_invalid_platform_port_is_rejected() -> None:
    config = AppConfig(_env_file=None, lakebase_endpoint="")

    with pytest.raises(InvalidParameterError):
        resolve_lakebase_connection(config, {"PGHOST": "db.example", "PGPORT": "not-a-port"})


def test_runtime_exposes_only_activated_resources() -> None:
    runtime = Runtime()
    with pytest.raises(RuntimeError, match="resources are not ready"):
        runtime.require_resources()

    resources = ActiveResources(
        volume=VolumeLocation("main", "dqx", "wheels", "/Volumes/main/dqx/wheels"),
        lakebase=LakebaseConnection(
            endpoint="projects/p/branches/b/endpoints/e",
            host=None,
            port=5432,
            database="databricks_postgres",
            username=None,
            password=None,
            schema="dqx_studio",
        ),
        warehouse_id="warehouse-id",
        job_id=None,
        tmp_schema="dqx_studio_tmp",
        genie_schema="genie",
        demo_schema="dqx_studio_demo",
        audience=resolve_audience(["data-team"], "admins", allow_broad=False),
    )

    runtime.activate(resources)

    assert runtime.require_resources() is resources


def _lakebase() -> LakebaseConnection:
    return LakebaseConnection(
        endpoint="projects/p/branches/b/endpoints/e",
        host=None,
        port=5432,
        database="databricks_postgres",
        username=None,
        password=None,
        schema="dqx_studio",
    )


def test_active_resources_combine_bootstrap_storage_and_audience() -> None:
    bootstrap = BootstrapResources(lakebase=_lakebase(), warehouse_id="wh", job_id=None)
    storage = derive_storage("main", "studio")
    audience = resolve_audience(["data-team"], "admins", allow_broad=False)

    resources = build_active_resources(bootstrap, storage, audience)

    assert resources.volume.path == "/Volumes/main/studio/wheels"
    assert resources.demo_schema == "studio_demo"
    assert resources.audience.uc_principals == ("data-team",)
