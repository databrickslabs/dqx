import logging
import json
from abc import ABC, abstractmethod
from decimal import Decimal
from typing import Any, TextIO
from collections.abc import Callable

import yaml

from databricks.labs.dqx.checks_resolver import resolve_check_function
from databricks.labs.dqx.checks_validator import ChecksValidator, CheckSpec
from databricks.labs.dqx.rule import (
    DQRule,
    DQRowRule,
    DQDatasetRule,
    DQForEachColRule,
    CHECK_FUNC_REGISTRY,
    normalize_bound_args,
)
from databricks.labs.dqx.errors import InvalidCheckError

logger = logging.getLogger(__name__)


def project_to_check_schema(check: dict) -> dict:
    """Return a copy of *check* containing only the logical check-metadata keys.

    Storage backends persist columns alongside the check that are not part of the check metadata
    accepted by *apply_checks_by_metadata* (e.g. *run_config_name*, *created_at*, *rule_fingerprint*,
    *rule_set_fingerprint*). Loading a check therefore yields those extra keys. This helper drops
    them so a loaded check round-trips cleanly.

    Both load paths funnel their assembled check dict through this single projection so they agree
    on the loaded shape: the Lakebase path (*LakebaseChecksStorageHandler._load_checks_from_lakebase*)
    and the Delta path (*DataFrameConverter.from_dataframe*). The allowed keys are derived from
    *CheckSpec.model_fields*, so a new logical field added to the schema is retained by both paths
    automatically — provided the backing store also carries it (adding a *CheckSpec* field still
    requires a matching Delta table column and Lakebase column for the value to survive a round-trip).

    Args:
        check: A check dict that may carry storage-only keys.

    Returns:
        A new dict with only the keys defined by *CheckSpec*.
    """
    allowed_keys = set(CheckSpec.model_fields)
    return {key: value for key, value in check.items() if key in allowed_keys}


class ChecksNormalizer:
    """
    Handles normalization and denormalization of check dictionaries.
    E.g. responsible for converting Decimal values to/from serializable format.
    """

    @staticmethod
    def normalize(checks: list[dict]) -> list[dict]:
        """
        Recursively normalize checks dictionary to make it JSON/YAML serializable.

        Args:
            checks: List of check dictionaries that may contain non-serializable values.

        Returns:
            List of normalized check dictionaries.
        """

        def normalize_value(val: Any) -> Any:
            """Recursively normalize a value."""
            if isinstance(val, dict):
                return {k: normalize_value(v) for k, v in val.items()}
            # normalize_bound_args handles None, primitives, lists, tuples, Decimal, etc.
            return normalize_bound_args(val)

        return [normalize_value(check) for check in checks]

    @staticmethod
    def denormalize_value(val: Any) -> Any:
        """Recursively convert special markers (e.g. Decimal) back to original objects."""
        if isinstance(val, dict):
            # Check if this is a Decimal marker
            if "__decimal__" in val and len(val) == 1:
                return Decimal(val["__decimal__"])
            # Otherwise, recursively process the dict
            return {k: ChecksNormalizer.denormalize_value(v) for k, v in val.items()}
        if isinstance(val, (list, tuple)):
            return type(val)(ChecksNormalizer.denormalize_value(v) for v in val)
        return val

    @staticmethod
    def denormalize(checks: list[dict]) -> list[dict]:
        """
        Recursively convert special markers back to objects after deserialization.
        Converts special markers (e.g., __decimal__ format) back to Decimal objects.

        Args:
            checks: List of check dictionaries that may contain special markers.

        Returns:
            List of check dictionaries with special markers converted to objects.
        """
        return [ChecksNormalizer.denormalize_value(check) for check in checks]


class FileFormatSerializer(ABC):
    """
    Abstract base class for file format serializers.
    """

    @abstractmethod
    def serialize(self, data: list[dict]) -> str:
        """Serialize data to string format."""

    @abstractmethod
    def deserialize(self, file_like: TextIO) -> list[dict]:
        """Deserialize data from file-like object."""


class JsonSerializer(FileFormatSerializer):
    """JSON format serializer implementation."""

    def serialize(self, data: list[dict]) -> str:
        """Serialize data to JSON string."""
        return json.dumps(data)

    def deserialize(self, file_like: TextIO) -> list[dict]:
        """Deserialize data from JSON file."""
        return json.load(file_like) or []


class YamlSerializer(FileFormatSerializer):
    """YAML format serializer implementation."""

    def serialize(self, data: list[dict]) -> str:
        """Serialize data to YAML string."""
        return yaml.safe_dump(data)

    def deserialize(self, file_like: TextIO) -> list[dict]:
        """Deserialize data from YAML file."""
        return yaml.safe_load(file_like) or []


class SerializerFactory:
    """
    Factory for creating appropriate serializers based on file extension.
    """

    _serializers: dict[str, type[FileFormatSerializer]] = {
        ".json": JsonSerializer,
        ".yaml": YamlSerializer,
        ".yml": YamlSerializer,
    }

    @classmethod
    def get_supported_extensions(cls) -> tuple[str, ...]:
        """
        Get tuple of supported file extensions.

        Returns:
            Tuple of supported file extensions (e.g., (".json", ".yaml", ".yml")).
        """
        return tuple(cls._serializers.keys())

    @classmethod
    def create_serializer(cls, extension: str | None = None) -> FileFormatSerializer:
        """
        Create a serializer based on file extension.

        Args:
            extension: File extension (e.g., ".json", ".yaml", ".yml").
                       If None or empty, defaults to YAML.

        Returns:
            Appropriate serializer instance. Defaults to YAML if extension not recognized or not provided.
        """
        if not extension:
            return YamlSerializer()
        ext = extension.lower()
        serializer_class = cls._serializers.get(ext, YamlSerializer)
        return serializer_class()

    @classmethod
    def register_format(cls, extension: str, serializer_class: type[FileFormatSerializer]) -> None:
        """
        Register a new file format serializer.

        Args:
            extension: File extension
            serializer_class: Serializer class implementing FileFormatSerializer interface.
        """
        cls._serializers[extension.lower()] = serializer_class


class ChecksSerializer:
    """
    Handles serialization of DQRule objects to dictionaries and file formats.
    """

    @staticmethod
    def serialize(checks: list[DQRule]) -> list[dict]:
        """
        Converts a list of quality checks defined as *DQRule* objects to a list of quality checks
        defined as Python dictionaries.

        Args:
            checks: List of DQRule instances to convert.

        Returns:
            List of dictionaries representing the DQRule instances.

        Raises:
            InvalidCheckError: If any item in the list is not a DQRule instance.
        """
        dq_rules = []
        for check in checks:
            if not isinstance(check, DQRule):
                raise InvalidCheckError(f"Expected DQRule instance, got {type(check).__name__}")
            dq_rules.append(check.to_dict())
        return dq_rules

    @staticmethod
    def serialize_to_bytes(checks: list[dict], extension: str) -> bytes:
        """
        Serializes a list of checks to bytes in json or yaml (default) format.

        Args:
            checks: List of checks to serialize.
            extension: File extension (e.g., ".json", ".yaml", ".yml").
        Returns:
            Serialized checks as bytes.
        """
        serializer = SerializerFactory.create_serializer(extension)
        normalized_checks = ChecksNormalizer.normalize(checks)
        serialized_str = serializer.serialize(normalized_checks)
        return serialized_str.encode("utf-8")


class ChecksDeserializer:
    """
    Handles deserialization of dictionaries to DQRule objects and from file formats.
    """

    def __init__(self, custom_checks: dict[str, Callable] | None = None):
        """
        Initialize the deserializer.

        Args:
            custom_checks: Dictionary with custom check functions.
        """
        self.custom_checks = custom_checks

    def deserialize(self, checks: list[dict]) -> list[DQRule]:
        """
        Converts a list of quality checks defined as Python dictionaries to a list of *DQRule* objects.

        Args:
            checks: list of dictionaries describing checks. Each check is a dictionary
                consisting of following fields:
                - *check* - Column expression to evaluate. This expression should return string value if it's evaluated to true
                    or *null* if it's evaluated to *false*
                - *name* - name that will be given to a resulting column. Autogenerated if not provided
                - *criticality* (optional) - possible values are *error* (data going only into "bad" dataframe),
                and *warn* (data is going into both dataframes)
                - *filter* (optional) - Expression for filtering data quality checks
                - *user_metadata* (optional) - User-defined key-value pairs added to metadata generated by the check.
                - *severity_warn_if* / *severity_error_if* (optional) - Violation rate conditions (e.g. *">= 5"*)
                that grade the check as *warn* / *error* in the per-check summary metrics.

        Returns:
            list of data quality check rules

        Raises:
            InvalidCheckError: If any dictionary is invalid or unsupported.
        """
        status, specs = ChecksValidator.validate_and_parse(checks, self.custom_checks)
        if status.has_errors:
            raise InvalidCheckError(str(status))

        dq_rule_checks: list[DQRule] = []
        for spec in specs:
            # No errors means every check parsed, so specs holds a CheckSpec for each entry.
            assert spec is not None  # validated above; narrows the type for the reads below
            logger.debug(f"Processing check definition: {spec}")

            func_name = spec.check.function
            func = resolve_check_function(func_name, self.custom_checks, fail_on_missing=True)
            assert func  # should already be validated

            func_args: dict[str, Any] = spec.check.arguments
            for_each_column = spec.check.for_each_column
            column = func_args.get("column")  # should be defined for single-column checks only
            columns = func_args.get("columns")  # should be defined for multi-column checks only
            assert not (column and columns)  # should already be validated
            name = spec.name or ""
            criticality = spec.criticality
            filter_str = spec.filter
            user_metadata = spec.user_metadata
            message_expr = spec.message_expr

            # Exclude `column` and `columns` from check_func_kwargs
            # as these are always included in the check function call
            check_func_kwargs = {k: v for k, v in func_args.items() if k not in {"column", "columns"}}

            # treat non-registered function as row-level checks
            if for_each_column:
                dq_rule_checks += DQForEachColRule(
                    columns=for_each_column,
                    name=name,
                    check_func=func,
                    criticality=criticality,
                    filter=filter_str,
                    check_func_kwargs=check_func_kwargs,
                    user_metadata=user_metadata,
                    message_expr=message_expr,
                    severity_warn_if=spec.severity_warn_if,
                    severity_error_if=spec.severity_error_if,
                ).get_rules()
            else:
                rule_type = CHECK_FUNC_REGISTRY.get(func_name)
                if rule_type == "dataset":
                    dq_rule_checks.append(
                        DQDatasetRule(
                            column=column,
                            columns=columns,
                            check_func=func,
                            check_func_kwargs=check_func_kwargs,
                            name=name,
                            criticality=criticality,
                            filter=filter_str,
                            user_metadata=user_metadata,
                            message_expr=message_expr,
                            severity_warn_if=spec.severity_warn_if,
                            severity_error_if=spec.severity_error_if,
                        )
                    )
                else:  # default to row-level rule
                    dq_rule_checks.append(
                        DQRowRule(
                            column=column,
                            columns=columns,
                            check_func=func,
                            check_func_kwargs=check_func_kwargs,
                            name=name,
                            criticality=criticality,
                            filter=filter_str,
                            user_metadata=user_metadata,
                            message_expr=message_expr,
                            severity_warn_if=spec.severity_warn_if,
                            severity_error_if=spec.severity_error_if,
                        )
                    )

        return dq_rule_checks

    @staticmethod
    def deserialize_from_file(extension: str, file_like: TextIO) -> list[dict]:
        """
        Deserialize checks from a file-like object based on file extension.
        Automatically denormalizes special markers back to objects.

        Args:
            extension: File extension (e.g., ".json", ".yaml", ".yml").
            file_like: File-like object to read from.

        Returns:
            List of check dictionaries with special markers converted to objects.
        """
        serializer = SerializerFactory.create_serializer(extension)
        checks = serializer.deserialize(file_like)
        return ChecksNormalizer.denormalize(checks)


def serialize_checks(checks: list[DQRule]) -> list[dict]:
    """
    Converts a list of quality checks defined as *DQRule* objects to a list of quality checks
    defined as Python dictionaries.

    This is a convenience user-friendly function that wraps ChecksSerializer.serialize.

    Args:
        checks: List of DQRule instances to convert.

    Returns:
        List of dictionaries representing the DQRule instances.

    Raises:
        InvalidCheckError: If any item in the list is not a DQRule instance.
    """
    return ChecksSerializer.serialize(checks)


def deserialize_checks(checks: list[dict], custom_checks: dict[str, Callable] | None = None) -> list[DQRule]:
    """
    Converts a list of quality checks defined as Python dictionaries to a list of DQRule objects.

    This is a convenience user-friendly function that wraps ChecksDeserializer.deserialize.

    Args:
        checks: list of dictionaries describing checks. Each check is a dictionary
            consisting of following fields:
            - *check* - Column expression to evaluate. This expression should return string value if it's evaluated to true
                or *null* if it's evaluated to *false*
            - *name* - name that will be given to a resulting column. Autogenerated if not provided
            - *criticality* (optional) - possible values are *error* (data going only into "bad" dataframe),
            and *warn* (data is going into both dataframes)
            - *filter* (optional) - Expression for filtering data quality checks
            - *user_metadata* (optional) - User-defined key-value pairs added to metadata generated by the check.
            - *severity_warn_if* / *severity_error_if* (optional) - Violation rate conditions (e.g. *">= 5"*)
            that grade the check as *warn* / *error* in the per-check summary metrics.
        custom_checks: Dictionary with custom check functions.

    Returns:
        list of data quality check rules

    Raises:
        InvalidCheckError: If any dictionary is invalid or unsupported.
    """
    deserializer = ChecksDeserializer(custom_checks)
    return deserializer.deserialize(checks)
