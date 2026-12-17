"""Map the ODCS *severity* of a quality entry to a DQX rule *criticality*."""

from collections.abc import Mapping
from types import MappingProxyType

from databricks.labs.dqx.errors import ODCSContractError, ParameterError
from databricks.labs.dqx.utils import sanitize_for_logging

_CRITICALITIES: frozenset[str] = frozenset({"error", "warn"})

DEFAULT_SEVERITY_TO_CRITICALITY: Mapping[str, str] = MappingProxyType(
    {
        "error": "error",
        "critical": "error",
        "warn": "warn",
        "warning": "warn",
        "info": "warn",
    }
)
"""Default mapping from ODCS *severity* (matched case-insensitively) to DQX *criticality*."""


class SeverityCriticalityResolver:
    """Decides the criticality of a rule generated from an ODCS quality entry.

    Precedence: the DQX-specific *implementation.criticality* of the entry, then its ODCS *severity*
    mapped through *severity_to_criticality*, then *default_criticality*.

    Args:
        default_criticality: Criticality used when the entry sets neither *implementation.criticality*
            nor *severity*, or when the mapping is turned off.
        severity_to_criticality: Mapping from ODCS *severity* to *error* or *warn*. Keys are matched
            case-insensitively. *None* uses *DEFAULT_SEVERITY_TO_CRITICALITY*; an empty mapping turns the
            mapping off, so *severity* is only recorded in *user_metadata*.

    Raises:
        ParameterError: If a mapping key is empty, a value is not *error* or *warn*, or two keys differ
            only in case and map to different criticalities.
    """

    def __init__(self, default_criticality: str, severity_to_criticality: Mapping[str, str] | None = None):
        self._default_criticality = default_criticality
        mapping = DEFAULT_SEVERITY_TO_CRITICALITY if severity_to_criticality is None else severity_to_criticality
        self._mapping = self._normalize(mapping)

    @property
    def default_criticality(self) -> str:
        return self._default_criticality

    def resolve(self, severity: str | None, rule_name: str, implementation_criticality: str | None = None) -> str:
        """Return the criticality for one generated rule.

        Args:
            severity: The ODCS *severity* of the quality entry, if any.
            rule_name: The rule name, used in the error message.
            implementation_criticality: The *implementation.criticality* of an explicit entry, if any.

        Raises:
            ODCSContractError: If the mapping is on and *severity* is set but not in the mapping.
        """
        if implementation_criticality is not None:
            return implementation_criticality
        if not self._mapping or severity is None or not severity.strip():
            return self._default_criticality
        criticality = self._mapping.get(severity.strip().lower())
        if criticality is None:
            allowed = ", ".join(sorted(self._mapping))
            raise ODCSContractError(
                f"Rule '{sanitize_for_logging(rule_name)}' has severity '{sanitize_for_logging(severity)}', "
                f"which is not in severity_to_criticality. Allowed values: {allowed}. Add it to "
                f"severity_to_criticality, or set implementation.criticality on the quality entry."
            )
        return criticality

    @staticmethod
    def _normalize(mapping: Mapping[str, str]) -> dict[str, str]:
        normalized: dict[str, str] = {}
        for key, value in mapping.items():
            if not isinstance(key, str) or not key.strip():
                raise ParameterError(f"severity_to_criticality keys must be non-empty strings, got {key!r}")
            if not isinstance(value, str) or value not in _CRITICALITIES:
                raise ParameterError(
                    f"severity_to_criticality value for '{key}' must be 'error' or 'warn', got {value!r}"
                )
            normalized_key = key.strip().lower()
            if normalized.get(normalized_key, value) != value:
                raise ParameterError(
                    f"severity_to_criticality maps '{normalized_key}' to both 'error' and 'warn' (keys are case-insensitive)"
                )
            normalized[normalized_key] = value
        return normalized
