"""Scoring configuration and constants for row anomaly detection."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

from databricks.labs.dqx.config import LLMModelConfig
from databricks.labs.dqx.reporting_columns import DefaultColumnNames

SEVERITY_QUANTILE_KEYS: list[tuple[float, str]] = [
    (0.0, "p00"),
    (1.0, "p01"),
    (5.0, "p05"),
    (10.0, "p10"),
    (25.0, "p25"),
    (50.0, "p50"),
    (75.0, "p75"),
    (90.0, "p90"),
    (95.0, "p95"),
    (99.0, "p99"),
    (100.0, "p100"),
]

#: The two percentiles the severity tail is anchored to. Both are keys in SEVERITY_QUANTILE_KEYS above, so
#: the tail stores nothing new and applies to models trained by any earlier release. Severity is exact at
#: both, which is what keeps the default threshold of 95 a fixed point.
TAIL_ANCHOR_PERCENTILE = 95.0
TAIL_RATE_PERCENTILE = 99.0


@dataclass(frozen=True)
class SeverityKnots:
    """Score bounds per percentile for the global calibration and for each calibrated group.

    Every curve shares *percentiles*, so a curve is just its list of score bounds in that order.
    """

    percentiles: list[float]
    fallback: list[float]
    groups: dict[str, list[float]]


def group_severity_knots(
    group_points: Mapping[str, Sequence[tuple[float, float]]],
    fallback_points: Sequence[tuple[float, float]],
) -> SeverityKnots:
    """Resolve each group's severity curve on the global percentiles, filling gaps from the global curve.

    This is the single definition of which curve calibrates a grouped row. Spark severity reads these
    bounds from a broadcast lookup, and the attribution gate evaluates them in numpy. Both must agree,
    because the gate decides which rows get contributions at all. A percentile the global curve lacks is
    ignored, and one a group lacks takes the global bound.

    Args:
        group_points: Per group key, that group's (percentile, score) calibration points.
        fallback_points: The global (percentile, score) calibration points.

    Returns:
        The shared percentiles, the global bounds, and the resolved bounds per group.
    """
    percentiles = [float(p) for p, _ in sorted(fallback_points, key=lambda point: point[0])]
    fallback_by_percentile = {float(p): float(q) for p, q in fallback_points}
    fallback = [fallback_by_percentile[p] for p in percentiles]
    groups = {}
    for key, points in group_points.items():
        by_percentile = {float(p): q for p, q in points}
        groups[key] = [
            fallback_by_percentile[p] if by_percentile.get(p) is None else float(by_percentile[p]) for p in percentiles
        ]
    return SeverityKnots(percentiles=percentiles, fallback=fallback, groups=groups)


_DEFAULT_DRIFT_THRESHOLD_VALUE = 3.0


@dataclass
class ScoringOutputColumns:
    """Internal output column names produced by anomaly scoring."""

    score: str = "anomaly_score"
    score_std: str = "anomaly_score_std"
    contributions: str = "anomaly_contributions"
    # How each column's share in *contributions* splits across the bases that column was compared on.
    # Null where the split cannot be measured soundly; see explainability.RowContributions.
    basis_contributions: str = "anomaly_basis_contributions"
    severity: str = "severity_percentile"
    info: str = DefaultColumnNames.INFO.value
    ai_explanation: str = "ai_explanation"
    # Intermediate (segment, pattern) group-key column used only while building AI explanations.
    # UUID-suffixed in production (see check_funcs.has_no_row_anomalies) so it can never collide
    # with a user column; dropped before the scored DataFrame is returned.
    pattern: str = "anomaly_pattern"

    def result_aliases(self, enable_contributions: bool, *, include_std: bool = False) -> dict[str, str]:
        """Map scorer result fields to this check's isolated output names."""
        aliases = {"anomaly_score": self.score}
        if include_std:
            aliases["anomaly_score_std"] = self.score_std
        if enable_contributions:
            aliases["anomaly_contributions"] = self.contributions
            aliases["anomaly_basis_contributions"] = self.basis_contributions
        return aliases


@dataclass
class ScoringConfig:
    """Configuration for anomaly scoring."""

    columns: list[str]
    model_name: str
    registry_table: str
    threshold: float
    merge_columns: list[str]
    row_filter: str | None = None
    drift_threshold: float | None = None
    enable_contributions: bool = True
    enable_confidence_std: bool = False
    driver_only: bool = False
    enable_ai_explanation: bool = True
    llm_model_config: LLMModelConfig | None = None
    redact_columns: list[str] = field(default_factory=list)
    # Upper bound on eligible explanation groups when *enable_ai_explanation* is True,
    # ranked by ``group_size * group_avg_severity``. Spark execution and retries determine
    # the actual serving request count; this is not a request-count guarantee.
    max_groups: int = 500
    # Whether a row whose group was absent from training counts as a violation. Such a row gets a
    # null score and severity because neither encoder can represent an unseen category honestly,
    # so `severity >= threshold` is null and the verdict has to be chosen rather than computed.
    #
    # Deliberately not exposed on has_no_row_anomalies. "Is this group value one I recognise?" is a
    # set-membership question, and DQX already has foreign_key / is_in_list for exactly that — a
    # flag here would duplicate a better-suited check while pushing the anomaly check past the
    # argument count the project holds itself to. Kept as an internal seam so the behaviour is
    # testable and reachable programmatically; False keeps "could not judge" distinct from
    # "is anomalous", and is_new_baseline reports the fact either way.
    flag_unseen_baseline_as_violation: bool = False
    output_columns: ScoringOutputColumns = field(default_factory=ScoringOutputColumns)

    @property
    def drift_threshold_value(self) -> float:
        """Effective drift threshold used by drift computation; falls back to 3.0 when disabled."""
        return self.drift_threshold if self.drift_threshold is not None else _DEFAULT_DRIFT_THRESHOLD_VALUE

    @property
    def score_col(self) -> str:
        return self.output_columns.score

    @property
    def score_std_col(self) -> str:
        return self.output_columns.score_std

    @property
    def contributions_col(self) -> str:
        return self.output_columns.contributions

    @property
    def severity_col(self) -> str:
        return self.output_columns.severity

    @property
    def info_col(self) -> str:
        return self.output_columns.info

    @property
    def ai_explanation_col(self) -> str:
        return self.output_columns.ai_explanation

    @property
    def pattern_col(self) -> str:
        return self.output_columns.pattern
