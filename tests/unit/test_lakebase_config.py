"""Unit tests for LakebaseConnectionConfig and LakebaseChecksStorageConfig."""

import pytest
from databricks.labs.dqx.config import LakebaseChecksStorageConfig
from databricks.labs.dqx.errors import InvalidParameterError, InvalidConfigError


def test_create_valid_lakebase_check_storage_config():
    """Test creating LakebaseConnectionConfig with valid parameters."""
    config = LakebaseChecksStorageConfig(
        instance_name="testhost",
        location="testdb.testschema.testtable",
        client_id="00000000-0000-0000-0000-000000000000",
        port="5432",
    )

    assert config.instance_name == "testhost"
    assert config.database_name == "testdb"
    assert config.client_id == "00000000-0000-0000-0000-000000000000"
    assert config.port == "5432"


def test_create_lakebase_check_storage_config_default_port():
    """Test creating LakebaseConnectionConfig with default port."""
    config = LakebaseChecksStorageConfig(
        instance_name="testhost",
        location="testdb.testschema.testtable",
        client_id="00000000-0000-0000-0000-000000000000",
    )

    assert config.instance_name == "testhost"
    assert config.database_name == "testdb"
    assert config.client_id == "00000000-0000-0000-0000-000000000000"
    assert config.port == "5432"  # Default port


@pytest.mark.parametrize(
    "instance_name,location,client_id,port,expected_error",
    [
        # Empty/None instance_name
        ("", "testdb.testschema.testtable", "client_id", "5432", "Either 'instance_name' or 'endpoint' must be set."),
        (None, "testdb.testschema.testtable", "client_id", "5432", "Either 'instance_name' or 'endpoint' must be set."),
        # Empty/None database
        ("instance", "", "client_id", "5432", "Location must not be empty or None."),
        ("instance", None, "client_id", "5432", "Location must not be empty or None."),
    ],
)
def test_create_invalid_lakebase_check_storage_config(instance_name, location, client_id, port, expected_error):
    """Test LakebaseChecksStorageConfig validation with invalid parameters."""
    with pytest.raises(InvalidParameterError, match=expected_error):
        LakebaseChecksStorageConfig(instance_name=instance_name, location=location, client_id=client_id, port=port)


def test_valid_lakebase_checks_storage_config():
    """Test creating LakebaseChecksStorageConfig with valid parameters."""
    config = LakebaseChecksStorageConfig(
        instance_name="testinstance",
        location="testdb.testschema.testtable",
        client_id="00000000-0000-0000-0000-000000000000",
        port="5432",
        run_config_name="test_run",
        mode="append",
    )

    assert config.instance_name == "testinstance"
    assert config.location == "testdb.testschema.testtable"
    assert config.client_id == "00000000-0000-0000-0000-000000000000"
    assert config.port == "5432"
    assert config.run_config_name == "test_run"
    assert config.mode == "append"
    assert config.database_name == "testdb"
    assert config.schema_name == "testschema"
    assert config.table_name == "testtable"


def test_valid_lakebase_checks_storage_config_defaults():
    """Test creating LakebaseChecksStorageConfig with default values."""
    config = LakebaseChecksStorageConfig(
        instance_name="testinstance",
        location="testdb.testschema.testtable",
        client_id="00000000-0000-0000-0000-000000000000",
    )

    assert config.run_config_name == "default"
    assert config.mode == "append"
    assert config.port == "5432"  # Default port


@pytest.mark.parametrize(
    "location,expected_error",
    [
        # Empty/None location
        ("", "Location must not be empty or None."),
        (None, "Location must not be empty or None."),
    ],
)
def test_invalid_location_empty(location, expected_error):
    """Test LakebaseChecksStorageConfig with empty/None location."""
    with pytest.raises(InvalidParameterError, match=expected_error):
        LakebaseChecksStorageConfig(
            instance_name="testinstance", location=location, client_id="00000000-0000-0000-0000-000000000000"
        )


@pytest.mark.parametrize(
    "location,expected_error",
    [
        # Invalid location format (not 3 parts)
        ("db", "Invalid Lakebase table name 'db'. Must be in the format 'database.schema.table'."),
        ("db.schema", "Invalid Lakebase table name 'db.schema'. Must be in the format 'database.schema.table'."),
        (
            "db.schema.table.extra",
            "Invalid Lakebase table name 'db.schema.table.extra'. Must be in the format 'database.schema.table'.",
        ),
    ],
)
def test_invalid_location_format(location, expected_error):
    """Test LakebaseChecksStorageConfig with invalid location format."""
    with pytest.raises(InvalidConfigError, match=expected_error):
        LakebaseChecksStorageConfig(
            instance_name="testinstance", location=location, client_id="00000000-0000-0000-0000-000000000000"
        )


@pytest.mark.parametrize(
    "instance_name,expected_error",
    [
        ("", "Either 'instance_name' or 'endpoint' must be set."),
        (None, "Either 'instance_name' or 'endpoint' must be set."),
    ],
)
def test_invalid_instance_name(instance_name, expected_error):
    """Test LakebaseChecksStorageConfig with invalid instance name."""
    with pytest.raises(InvalidParameterError, match=expected_error):
        LakebaseChecksStorageConfig(
            instance_name=instance_name,
            location="testdb.testschema.testtable",
            client_id="00000000-0000-0000-0000-000000000000",
        )


@pytest.mark.parametrize(
    "mode,expected_error",
    [
        # Invalid modes
        ("invalid", "Invalid mode 'invalid'. Must be 'append' or 'overwrite'."),
        ("INSERT", "Invalid mode 'INSERT'. Must be 'append' or 'overwrite'."),
        ("update", "Invalid mode 'update'. Must be 'append' or 'overwrite'."),
        ("delete", "Invalid mode 'delete'. Must be 'append' or 'overwrite'."),
        ("", "Invalid mode ''. Must be 'append' or 'overwrite'."),
    ],
)
def test_invalid_mode(mode, expected_error):
    """Test LakebaseChecksStorageConfig with invalid mode."""
    with pytest.raises(InvalidConfigError, match=expected_error):
        LakebaseChecksStorageConfig(
            instance_name="testinstance",
            location="testdb.testschema.testtable",
            client_id="00000000-0000-0000-0000-000000000000",
            mode=mode,
        )


def test_valid_modes():
    """Test LakebaseChecksStorageConfig with valid modes."""
    # Test 'append' mode
    config_append = LakebaseChecksStorageConfig(
        instance_name="testinstance",
        location="testdb.testschema.testtable",
        client_id="00000000-0000-0000-0000-000000000000",
        mode="append",
    )
    assert config_append.mode == "append"

    # Test 'overwrite' mode
    config_overwrite = LakebaseChecksStorageConfig(
        instance_name="testinstance",
        location="testdb.testschema.testtable",
        client_id="00000000-0000-0000-0000-000000000000",
        mode="overwrite",
    )
    assert config_overwrite.mode == "overwrite"


def test_location_properties():
    """Test database_name, schema_name, and table_name properties."""
    config = LakebaseChecksStorageConfig(
        instance_name="testinstance",
        location="testdb.testschema.testtable",
        client_id="00000000-0000-0000-0000-000000000000",
    )

    assert config.database_name == "testdb"
    assert config.schema_name == "testschema"
    assert config.table_name == "testtable"


def test_complex_location_with_special_characters():
    """Test location parsing with special characters in names."""
    config = LakebaseChecksStorageConfig(
        instance_name="testinstance",
        location="test_db.test_schema.test_table",
        client_id="00000000-0000-0000-0000-000000000000",
    )

    assert config.database_name == "test_db"
    assert config.schema_name == "test_schema"
    assert config.table_name == "test_table"


def test_eager_validation_on_init():
    """Test that validation happens eagerly during __post_init__."""
    # This should fail immediately during construction, not later
    with pytest.raises(InvalidParameterError, match="Either 'instance_name' or 'endpoint' must be set."):
        LakebaseChecksStorageConfig(
            instance_name="", location="testdb.testschema.testtable", client_id="00000000-0000-0000-0000-000000000000"
        )


def test_multiple_validation_errors_precedence():
    """Test that the first validation error is raised when multiple issues exist."""
    # Empty location should be caught first, before instance name validation
    with pytest.raises(InvalidParameterError, match="Location must not be empty or None"):
        LakebaseChecksStorageConfig(instance_name="", location="", client_id="00000000-0000-0000-0000-000000000000")


def test_lakebase_config_missing_instance_name():
    with pytest.raises(InvalidParameterError, match="Either 'instance_name' or 'endpoint' must be set."):
        LakebaseChecksStorageConfig(
            location="db.schema.table", instance_name=None, client_id="00000000-0000-0000-0000-000000000000"
        )


def test_lakebase_config_invalid_location_format():
    with pytest.raises(InvalidConfigError, match="Invalid Lakebase table name.*Must be in the format"):
        LakebaseChecksStorageConfig(
            location="invalid_table", instance_name="instance", client_id="00000000-0000-0000-0000-000000000000"
        )


def test_lakebase_config_invalid_mode():
    with pytest.raises(InvalidConfigError, match="Invalid mode.*Must be 'append' or 'overwrite'"):
        LakebaseChecksStorageConfig(
            location="db.schema.table",
            instance_name="instance",
            client_id="00000000-0000-0000-0000-000000000000",
            mode="invalid",
        )


def test_lakebase_config_properties():
    config = LakebaseChecksStorageConfig(
        location="my_db.my_schema.my_table", instance_name="instance", client_id="00000000-0000-0000-0000-000000000000"
    )
    assert config.database_name == "my_db"
    assert config.schema_name == "my_schema"
    assert config.table_name == "my_table"


def test_lakebase_config_properties_cached():
    config = LakebaseChecksStorageConfig(
        location="db1.sch1.tbl1", instance_name="instance", client_id="00000000-0000-0000-0000-000000000000"
    )
    # Access properties multiple times to ensure caching works
    assert config.database_name == "db1"
    assert config.database_name == "db1"
    assert config.schema_name == "sch1"
    assert config.schema_name == "sch1"
    assert config.table_name == "tbl1"
    assert config.table_name == "tbl1"


def test_lakebase_config_valid_modes():
    config_append = LakebaseChecksStorageConfig(
        location="db.schema.table",
        instance_name="instance",
        client_id="00000000-0000-0000-0000-000000000000",
        mode="append",
    )
    assert config_append.mode == "append"

    config_overwrite = LakebaseChecksStorageConfig(
        location="db.schema.table",
        instance_name="instance",
        client_id="00000000-0000-0000-0000-000000000000",
        mode="overwrite",
    )
    assert config_overwrite.mode == "overwrite"


def test_replace_returns_new_validated_instance_and_preserves_other_fields():
    """`replace()` returns a new config of the same type with overrides applied, other fields
    preserved, and the original (frozen) instance untouched."""
    config = LakebaseChecksStorageConfig(
        location="db.schema.table",
        instance_name="instance",
        client_id="00000000-0000-0000-0000-000000000000",
        mode="append",
    )

    replaced = config.replace(mode="overwrite")

    assert replaced is not config
    assert isinstance(replaced, LakebaseChecksStorageConfig)
    assert replaced.mode == "overwrite"  # overridden
    assert replaced.location == "db.schema.table"  # preserved
    assert replaced.instance_name == "instance"  # preserved
    assert config.mode == "append"  # original untouched


def test_replace_reruns_validation():
    """`replace()` rebuilds through the constructor, so validators re-run against the new fields.

    Unlike `model_copy(update=...)`, which shallow-copies and skips validation, an invalid override
    must be rejected at the point of the change rather than silently producing an invalid config."""
    config = LakebaseChecksStorageConfig(
        location="db.schema.table",
        instance_name="instance",
        client_id="00000000-0000-0000-0000-000000000000",
    )

    with pytest.raises(InvalidConfigError, match="Invalid mode 'BOGUS'. Must be 'append' or 'overwrite'."):
        config.replace(mode="BOGUS")


_ENDPOINT = "projects/dqx-studio-db/branches/production/endpoints/primary"


def test_lakebase_config_accepts_autoscaling_endpoint():
    """A Lakebase Autoscaling endpoint can be used instead of a database instance name."""
    config = LakebaseChecksStorageConfig(location="databricks_postgres.dqx_studio.dq_rules_core", endpoint=_ENDPOINT)

    assert config.endpoint == _ENDPOINT
    assert config.instance_name is None
    assert config.database_name == "databricks_postgres"


def test_lakebase_config_rejects_both_instance_name_and_endpoint():
    with pytest.raises(InvalidParameterError, match="Specify either 'instance_name' or 'endpoint', not both."):
        LakebaseChecksStorageConfig(location="db.schema.table", instance_name="instance", endpoint=_ENDPOINT)


def test_lakebase_config_requires_instance_name_or_endpoint():
    with pytest.raises(InvalidParameterError, match="Either 'instance_name' or 'endpoint' must be set."):
        LakebaseChecksStorageConfig(location="db.schema.table")


@pytest.mark.parametrize(
    "endpoint",
    [
        "primary",
        "projects/dqx-studio-db",
        "projects/dqx-studio-db/branches/production",
        "projects/dqx-studio-db/branches/production/endpoints/",
        "projects/dqx-studio-db/branches/production/endpoints/primary/extra",
        # Each id is a resource id: nothing that changes the REST path or query, and no whitespace or control
        # characters that could forge log lines.
        "projects/../branches/production/endpoints/primary",
        "projects/dqx-studio-db/branches/production?x=1/endpoints/primary",
        "projects/dqx-studio-db/branches/production/endpoints/primary#frag",
        "projects/dqx studio/branches/production/endpoints/primary",
        "projects/dqx-studio-db/branches/production/endpoints/primary\nFAKE LOG LINE",
        "projects/dqx.studio/branches/production/endpoints/primary",
    ],
)
def test_lakebase_config_rejects_invalid_endpoint(endpoint):
    with pytest.raises(InvalidParameterError, match="Invalid Lakebase endpoint") as error:
        LakebaseChecksStorageConfig(location="db.schema.table", endpoint=endpoint)
    assert "\n" not in str(error.value)


@pytest.mark.parametrize(
    "endpoint",
    [
        "projects/dqx-studio-db/branches/production/endpoints/primary",
        "projects/p1/branches/br-cool-42/endpoints/ep-misty-9_a",
        "projects/My_Project/branches/Main/endpoints/EP1",
    ],
)
def test_lakebase_config_accepts_endpoint_resource_names(endpoint):
    assert LakebaseChecksStorageConfig(location="db.schema.table", endpoint=endpoint).endpoint == endpoint
