"""Severity thresholds that grade a check's violation rate in the summary metrics."""

import re
from dataclasses import dataclass

from databricks.labs.dqx.errors import InvalidParameterError

__all__ = ["SEVERITY_THRESHOLD_PATTERN", "SeverityThreshold", "parse_severity_thresholds"]

# An operator followed by a non-negative number, e.g. ">= 5" or "<12.5". Only ASCII digits are accepted, so the
# number can be written into a Spark SQL expression as-is. The pattern has no nested quantifiers (no ReDoS risk).
SEVERITY_THRESHOLD_PATTERN = r"^\s*(>=|<=|>|<)\s*([0-9]+(?:\.[0-9]+)?)\s*$"
_SEVERITY_THRESHOLD_RE = re.compile(SEVERITY_THRESHOLD_PATTERN)
_MAX_RATE = 100.0


@dataclass(frozen=True)
class SeverityThreshold:
    """A condition on a check's violation rate, parsed from a string such as *">= 5"*.

    The violation rate is the percentage (0 to 100) of the checked rows that the check reported as an error or a
    warning.

    Args:
        operator: Comparison operator: *>=*, *>*, *<=* or *<*.
        number: The threshold percentage as written, made of ASCII digits and at most one decimal point.
    """

    operator: str
    number: str

    @classmethod
    def parse(cls, value: object, field_name: str) -> "SeverityThreshold":
        """Parses a severity threshold.

        Args:
            value: The threshold, a string made of an operator (*>=*, *>*, *<=* or *<*) and a percentage
                between 0 and 100, e.g. *">= 5"*. Whitespace around the parts is allowed.
            field_name: Name of the rule field holding the threshold, used in error messages.

        Returns:
            The parsed threshold.

        Raises:
            InvalidParameterError: If *value* is not a string, does not match the format, or the percentage is
                greater than 100.
        """
        if not isinstance(value, str):
            raise InvalidParameterError(
                f"'{field_name}' must be a string such as '>= 5', got a value of type '{type(value).__name__}'."
            )
        match = _SEVERITY_THRESHOLD_RE.match(value)
        if match is None:
            raise InvalidParameterError(
                f"Invalid '{field_name}' value: '{value}'. Expected an operator (>=, >, <=, <) followed by "
                "a violation rate percentage between 0 and 100, e.g. '>= 5'."
            )
        operator, number = match.group(1), match.group(2)
        if float(number) > _MAX_RATE:
            raise InvalidParameterError(
                f"Invalid '{field_name}' value: '{value}'. The violation rate percentage must be between 0 and 100."
            )
        return cls(operator=operator, number=number)

    def to_sql_condition(self, rate_expr: str) -> str:
        """Builds the Spark SQL condition comparing a violation rate with this threshold.

        Args:
            rate_expr: Spark SQL expression producing the violation rate as a percentage.

        Returns:
            A Spark SQL boolean expression.
        """
        return f"{rate_expr} {self.operator} {self.number}"


def parse_severity_thresholds(severity_error_if: object, severity_warn_if: object) -> dict[str, SeverityThreshold]:
    """Parses the severity thresholds of a rule.

    Args:
        severity_error_if: The *severity_error_if* value of the rule, or None when not set.
        severity_warn_if: The *severity_warn_if* value of the rule, or None when not set.

    Returns:
        The thresholds that are set, keyed by the severity they grade (*error*, *warn*), in evaluation order
        (the error threshold first).

    Raises:
        InvalidParameterError: If a threshold that is set is not valid.
    """
    thresholds: dict[str, SeverityThreshold] = {}
    if severity_error_if is not None:
        thresholds["error"] = SeverityThreshold.parse(severity_error_if, "severity_error_if")
    if severity_warn_if is not None:
        thresholds["warn"] = SeverityThreshold.parse(severity_warn_if, "severity_warn_if")
    return thresholds
