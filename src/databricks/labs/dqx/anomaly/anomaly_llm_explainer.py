"""LLM-based group explanation for row anomaly detection.

The algorithm is group-based: anomalous rows are grouped by a deterministic
pattern key — the sorted top-2 contributing features — and each retained group
with visible attribution supplies one serving input. Every row in a group shares the same
narrative/business_impact/action; group_size and group_avg_severity signal that
the explanation describes a pattern, not a row.

The LLM call runs entirely inside Spark via the SQL ``ai_query`` function against a
Databricks Model Serving endpoint — no driver collect of LLM output, scales with the
cluster, and needs no extra Python dependency.
"""

import json
import logging
import re
import warnings
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING

import pyspark.sql.functions as F
from pyspark.errors import PySparkException
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.types import ArrayType, DoubleType, LongType, MapType, StringType, StructField, StructType

from databricks.labs.dqx.ai_endpoint import (
    endpoint_unavailable_reason,
    is_endpoint_request_failure,
    is_response_format_rejection,
)
from databricks.labs.dqx.anomaly.anomaly_info_schema import ai_explanation_struct_schema
from databricks.labs.dqx.anomaly.feature_naming import (
    AttributionKeys,
    basis_label_mapping,
    engineered_from,
    human_label,
)
from databricks.labs.dqx.anomaly.scoring_config import ScoringOutputColumns
from databricks.labs.dqx.anomaly.scoring_utils import displayed_severity_expr
from databricks.labs.dqx.anomaly.transformers import BASELINE_RELATIVE_SUFFIX, SparkFeatureMetadata
from databricks.labs.dqx.check_funcs import join_results_on_null_safe_columns
from databricks.labs.dqx.config import LLMModelConfig
from databricks.labs.dqx.errors import InvalidParameterError
from databricks.labs.dqx.utils import escape_sql_string_literal, quote_column_name

# Single source of truth for the per-group prompt. The instructions, input-field semantics, and
# output-field rules below are rendered into one text prompt by *_render_ai_query_prompt_header*
# and sent to the Databricks serving endpoint via SQL ``ai_query``. Update the prompt by editing
# these tables — the rendered header and the structured-output schema both derive from them.
_PROMPT_INSTRUCTIONS = (
    "You are a data quality analyst. Given aggregate metadata for a GROUP of anomalous rows "
    "sharing the same contribution pattern, explain in plain business language why the model "
    "flagged this group. Your explanation will be shown for every row in the group — describe the "
    "pattern, not a specific row. You are describing what the model measured, not diagnosing a "
    "root cause: the inputs cannot establish one.\n"
    "feature_contributions are normalized shares of the model's attribution evidence, not observations. "
    "A share says how the model apportioned its disclosed evidence among metrics; the displayed feature list "
    "can omit lower-ranked metrics, so its entries need not total 100. It does not "
    "measure a deviation's size, distance from a baseline, probability of bad data, correctness, or causal "
    "effect. Similar shares mean only similar shares of model evidence, never similarly sized departures. "
    "Describe them as model-attribution shares or as metrics involved in the flag; do not call a share a "
    "departure, an error magnitude, or proof that a value is wrong.\n"
    "Attribution carries NO DIRECTION OR DEVIATION MAGNITUDE. It does not contain raw metric values "
    "or a signed change, so never say a value was high, low, above, below, elevated, inflated, dropped, "
    "spiked, or missing. Do not infer an actual departure from an attribution share; leave both its "
    "direction and size unstated. Drift summaries are unsigned aggregate distances; they do not establish "
    "the direction or raw size of a row-level change.\n"
    "baseline_grouping and temporal_baseline tell you which comparisons were AVAILABLE to the model. A "
    "metric may be compared against the table, against its own group and against its expected level at "
    "that time all at once, and each feature_contributions share is the total across those. Treat these "
    "fields as context that widens what the number is consistent with: when either is set, a metric can be "
    "entirely ordinary for the table while the model assigns attribution to a narrower comparison, so do not "
    "call it unusual outright.\n"
    "basis_contributions says WHICH modeled comparison received attribution, when it is present. Use it: "
    "it refines 'units contributed' to 'the model assigned most of units' evidence to its time-based "
    "comparison'. Its shares are within each metric; this displayed shortlist may omit lower-ranked "
    "comparisons, so the listed shares need not total 100 per metric. They do not compete with "
    "feature_contributions shares. This is still model attribution, not proof that the underlying value "
    "departed from that comparison. When it says 'not measured', the evidence for which comparison received "
    "attribution genuinely does not exist, so name the comparisons that were in use and do not assign the "
    "model evidence to one of them.\n"
    "Be direct and concrete: name the metrics, their shares and the group size without hedging "
    "phrases like 'The data shows', 'It appears that', or 'might indicate'. Being direct means "
    "stating plainly what the inputs contain — it does not license asserting a direction, a cause, "
    "a deviation size, incorrectness, or an observed business effect. Treat the explanation as DQ triage: "
    "separate what the model flagged from what an analyst must verify. Do not restate the input field names "
    "back to the user, and do "
    "not invent feature names, values, or baseline groups that are not present in the input."
)
# What a contribution means, per detector family. Keyed by the ``ModelIdentity.algorithm`` prefix that is
# persisted in the registry, so a model trained by any version resolves as long as that string is stable.
# The fallback is the value-based reading, which is what every algorithm before the correlation-aware one
# meant and is the safer default: it claims less about relationships than the other way round would.
_ATTRIBUTION_SEMANTICS: tuple[tuple[str, str], ...] = (
    (
        "Mahalanobis",
        "a joint model-score attribution conditioned on the other metrics. A high contribution means the "
        "model assigned a larger share of its score evidence to this metric in that joint context; it does "
        "not measure this metric's residual or departure size. The input cannot determine whether an "
        "individual value moved, metrics stopped tracking each other, or several unrelated values changed. "
        "Name the metrics the model attributed evidence to; do not assert a relationship broke or that any "
        "metric was abnormal.",
    ),
    (
        "IsolationForest",
        "a value-oriented model-score attribution for each metric. A high contribution means the model "
        "assigned a larger share of score evidence to that metric; it does not measure how far its value is "
        "from training values or prove it is unusual, incorrect, or abnormal. Where a metric is compared "
        "several ways at once -- against the whole table, against its own group, against its expected level "
        "at that time -- the share covers all of those together, so on its own it says the metric was "
        "involved and not which comparison received attribution. basis_contributions answers that for this "
        "detector, and you should use it.",
    ),
)
_DEFAULT_ATTRIBUTION_SEMANTICS = _ATTRIBUTION_SEMANTICS[-1][1]


def attribution_semantics(algorithm: str | None) -> str:
    """What a high contribution means for *algorithm*, as a sentence for the prompt.

    Falls back to the value-based reading when the algorithm is unknown or absent, which is both the
    historical behaviour and the more conservative claim.
    """
    for prefix, meaning in _ATTRIBUTION_SEMANTICS:
        if algorithm and algorithm.startswith(prefix):
            return meaning
    return _DEFAULT_ATTRIBUTION_SEMANTICS


_PROMPT_INPUT_FIELDS: tuple[tuple[str, str], ...] = (
    (
        "attribution_basis",
        "What the feature_contributions below are measuring, which differs by detector and decides how "
        "you may describe the pattern. Follow this field rather than assuming a reading: it identifies "
        "whether the model attributed score evidence jointly with other metrics or in a value-oriented way. "
        "Neither basis measures a value's departure or proves it is incorrect.",
    ),
    (
        "evidence_disclosure",
        "Whether any contributing evidence was withheld. Read this BEFORE feature_contributions, because "
        "it decides what the shares below mean and what you may say about them.",
    ),
    (
        "feature_contributions",
        "Mean share across the group of the evidence the model acted on, per column the caller named, "
        "e.g. 'amount (82%), quantity (11%), discount (5%)'. One entry per column however many ways that "
        "column was compared, so a share says the column was involved and not which comparison objected. "
        "These are aggregated relative importances — not raw data values, and not percentages of the score. "
        "They are normalised across the disclosed evidence before this top-ranked list is shortened, so the "
        "listed entries need not total 100. When evidence_disclosure says any was withheld they are shares "
        "of what is disclosed and not of the whole decision. See "
        "basis_contributions for which comparison drove each column.",
    ),
    (
        "basis_contributions",
        "Which modeled comparison received attribution for each column, e.g. 'units (8%), units vs its group baseline (21%), "
        "units vs its expected level at that time (71%)'. Shares are within each column; this displayed "
        "shortlist may omit lower-ranked comparisons, so the listed shares need not total 100 per "
        "column. They refine a feature_contributions entry rather than competing with it. A bare column "
        "name means the column's own value against the whole table. 'not measured' means the split could "
        "not be computed for this detector, which is not the same as no comparison having received attribution — say "
        "nothing about which one in that case. These shares do not prove an actual departure. Columns compared only one way are absent, because there is "
        "nothing to distinguish.",
    ),
    ("group_size", "Number of rows in this group, e.g. '312 rows'."),
    ("severity_range", "Severity percentile range across the group, e.g. 'mean 97.4, min 95.1, max 99.8'."),
    (
        "confidence",
        "How closely the ensemble's members agreed on the score: 'high' / 'mixed' / 'low', or 'n/a' "
        "when one model did the scoring. Members differ only by random seed on the same training "
        "data, so this measures the stability of the score, NOT how reliable the flag is or whether "
        "the data has since changed. Do not present it to the reader as confidence in the finding.",
    ),
    (
        "baseline_grouping",
        "The columns whose values define each row's baseline group, e.g. 'region' or "
        "'region, product', or 'none' when the model is not grouped. This means a group comparison was available; "
        "it does not establish that this comparison drove the anomaly. Name it as context, and attribute "
        "model attribution to it only when basis_contributions supplies that evidence.",
    ),
    (
        "temporal_baseline",
        "The time column the model was allowed to judge metrics along, e.g. 'event_ts', or 'none'. When "
        "set, a metric MAY have been compared against the level expected of it at that point in time as "
        "well as against its overall range -- but not every metric is: where no expectation could be "
        "fitted for one, that comparison contributes nothing for it. So this widens what a contribution "
        "is consistent with rather than explaining it: a metric can sit well inside the range the data "
        "has always covered while the model attributes evidence to a time-based comparison. Do not call a "
        "metric unusual, high or low overall on the strength of this field, and do not state that it "
        "departed from its expected level -- say the comparison was available.",
    ),
    ("threshold", "The severity percentile threshold configured by the user ([0, 100))."),
    (
        "drift_summary",
        "Baseline drift signal from the scoring run, e.g. 'drift detected: amount=4.12; "
        "quantity=3.55' or 'none'. If drift is present, explicitly frame the narrative vs "
        "baseline.",
    ),
)
_PROMPT_OUTPUT_FIELDS: tuple[tuple[str, str], ...] = (
    (
        "narrative",
        "Max 2 sentences, max 40 words total. Describe the GROUP pattern, not a single row. "
        "Reference the top contributing features and the group size as model-attribution shares, never as "
        "deviation magnitudes. If drift_summary != 'none', frame at least one feature vs baseline.",
    ),
    (
        "business_impact",
        "One sentence, max 25 words. State a conditional downstream-review hypothesis, not observed impact: "
        "start with 'If', condition it on source values being incorrect and used downstream, and tie it to "
        "available domain evidence. When no domain evidence is provided, use generic downstream review and "
        "do not invent a system or use. Do not claim harm occurred or will occur.",
    ),
    (
        "action",
        "One sentence, max 20 words. What a data analyst should investigate for this group.",
    ),
)
# Two few-shot exemplars (one without drift, one with) pin the desired style and JSON shape for
# smaller serving models. Kept short so the prompt stays well within token budgets.
#
# Every clause in both responses is checkable against that exemplar's own inputs, because a few-shot
# example is an instruction: a smaller model copies its *shape*, and a response that asserts more than
# its input supports teaches the model to do the same. The previous pair said "sits far above the norm"
# and "Inflated amount fields overstate revenue" from inputs carrying no sign at all -- a row at (8, 0.5)
# and its mirror at (-8, -0.5) score identically (65.387) with identical contribution maps, so half of
# those explanations were backwards, stated confidently, in business language.
#
# The pair also differs in every field that changes how a contribution may be described, and differs
# deliberately: *attribution_basis*, which decides whether the score attribution is joint or value-oriented,
# and *temporal_baseline*, which tells the model that a time-based comparison was available. A field the header tells the model to follow
# has to appear in the demonstrations, and in both states, or the model learns to treat whichever state
# it saw as the default and stops reading the field. The *attribution_basis* values here are abbreviated
# forms of what *attribution_semantics* emits, since the exemplars pin shape rather than restate the
# header.
_PROMPT_EXAMPLES = (
    "Example (relationship basis, no drift):\n"
    "attribution_basis: a joint model-score attribution conditioned on the other metrics\n"
    "evidence_disclosure: no contributing evidence is withheld; the list below still shows only the "
    "highest-ranked metrics.\n"
    "feature_contributions: amount (61%), quantity (22%)\n"
    # The relationship basis cannot split a column across its comparisons, so this exemplar is also the
    # worked example of the "not measured" case: it names the comparisons that were in use and assigns the
    # departure to none of them.
    "basis_contributions: not measured\n"
    "group_size: 312 rows\n"
    "severity_range: mean 97.4, min 95.1, max 99.8\n"
    "confidence: high\n"
    "baseline_grouping: region\n"
    "temporal_baseline: none\n"
    "threshold: 95.0\n"
    "drift_summary: none\n"
    'Response: {"narrative":"Across 312 rows, amount has the largest displayed model-attribution share '
    '(61%), followed by quantity (22%); a region comparison was available.","business_impact":"If source '
    'amount values are incorrect and used downstream, review calculations that use amount.",'
    '"action":"Reconcile amount against source records for the affected regions."}\n\n'
    "Example (value basis, judged against time, with drift):\n"
    "attribution_basis: a value-oriented model-score attribution for each metric\n"
    "evidence_disclosure: MOST of the contributing evidence cannot be disclosed and is absent from the "
    "shares below, so what remains is a minority of what the model used.\n"
    "feature_contributions: latency_ms (74%), retries (12%)\n"
    # The basis split is available here and the response uses it. Note it does not conflict with the
    # limited disclosure above: withholding drops whole columns, so a column that *is* shown has its split
    # shown in full. The limit is on which metrics appear, not on how a shown metric's share divides.
    # `retries` is absent from the split on purpose: a column compared only one way has no basis to
    # distinguish, so it is omitted rather than listed at 100%.
    "basis_contributions: latency_ms (9%), latency_ms vs its expected level at that time (91%)\n"
    "group_size: 88 rows\n"
    "severity_range: mean 98.9, min 97.0, max 99.9\n"
    "confidence: mixed\n"
    "baseline_grouping: none\n"
    "temporal_baseline: event_ts\n"
    "threshold: 95.0\n"
    "drift_summary: drift detected: latency_ms=4.12\n"
    # This exemplar declares that most of the contributing evidence is withheld, so its response has to
    # demonstrate the limited-band rule rather than contradict it. The earlier wording called the rows
    # "dominated by latency_ms" and sent the reader straight there -- the precise redirect the limited
    # instruction forbids, and a worked example outweighs an instruction. It still names both shares; what
    # it drops is the claim that they settle the matter. It also does not restate the disclosure limit: the
    # deterministic clause is appended to every withheld narrative, and an exemplar that stated it too would
    # model saying it twice.
    'Response: {"narrative":"Of the displayed model evidence across 88 rows, latency_ms has 74% and retries '
    "12%. The model assigns 91% of latency_ms's evidence to its time-based comparison; baseline drift is also "
    'reported.","business_impact":"If source latency or retry values are incorrect and used downstream, review '
    'calculations that use those fields.","action":"Check source records and time-based expectations, including evidence this explanation cannot display."}'
)

if TYPE_CHECKING:
    from databricks.labs.dqx.anomaly.scoring_config import ScoringConfig

logger = logging.getLogger(__name__)

_TOP_N = 5
# Entries shown for the basis split. Larger than _TOP_N because this map holds several entries per column
# -- one per comparison -- so a cap of five could truncate the second column's split mid-way and leave the
# model reading a partial decomposition as a whole one.
_BASIS_MAX_ENTRIES = 12
# Default working-column name for the pattern group key. Production scoring overrides
# this with a UUID-suffixed name via *ScoringConfig.pattern_col* (threaded through
# *ExplanationContext.pattern_col*) so it can never collide with a user column; the constant is
# only the fallback for direct *ExplanationContext* construction.
_DEFAULT_PATTERN_COL = "__dqx_pattern"
_PATTERN_SCHEMA = StructType(
    [StructField("features", ArrayType(StringType()), False), StructField("evidence", StringType(), False)]
)
_LLM_FIELD_MAX_LEN = 500
# Confidence-label thresholds on the per-group mean ensemble std. Single source of truth for the
# ai_query confidence expression (see *_build_ai_query_prompt_column*).
_CONFIDENCE_HIGH_BELOW = 0.05
_CONFIDENCE_MIXED_BELOW = 0.15


def _sql_string_literal(value: str) -> str:
    """Escape a string for safe interpolation inside a single-quoted Spark SQL literal.

    Spark's parser honours backslash escapes inside string literals by default
    (*spark.sql.parser.escapedStringLiterals* is false), so both replacements are required:

      * the backslash must be doubled, or the parser consumes it;
      * the single quote must be escaped as ``\\'``, **not** doubled as ``''``. ANSI doubling is
        not honoured in this mode — Spark drops the pair outright, so a *redact_columns* entry
        named ``cust'id`` would be embedded as ``custid``, silently fail to match the real column,
        and leak that column's (potentially PII) values to the LLM.

    Used for *redact_columns* values — already validated as non-empty strings — before they are
    embedded in the pattern-key SQL built by *pattern_spark_expr*. Uses *escape_sql_string_literal*.
    """
    return value.replace("\\", "\\\\").replace("'", "\\'")


def _build_ai_query_response_format() -> str:
    """Build the ai_query ``responseFormat`` JSON schema from *_PROMPT_OUTPUT_FIELDS*.

    Single source of truth: adding or removing an output field updates both the prompt rules and
    the structured-output schema, so they cannot drift. NB: Databricks ai_query rejects
    ``maxLength`` on string types (BAD_REQUEST); length-capping is enforced post-parse via
    *_sanitize* in *_call_llm_for_groups_ai_query*.
    """
    fields = [name for name, _ in _PROMPT_OUTPUT_FIELDS]
    return json.dumps(
        {
            "type": "json_schema",
            "json_schema": {
                "name": "explanation",
                "strict": True,
                "schema": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": fields,
                    "properties": {name: {"type": "string"} for name in fields},
                },
            },
        },
        separators=(",", ":"),
    )


_AI_QUERY_RESPONSE_FORMAT = _build_ai_query_response_format()


@dataclass(frozen=True)
class ExplanationContext:
    """Decoupled inputs for the LLM group explainer.

    Any anomaly check that produces a severity column + contributions map can build one of
    these and call ``add_explanation_column`` directly — no ScoringConfig required.
    """

    severity_col: str
    contributions_col: str
    score_std_col: str
    ai_explanation_col: str
    threshold: float
    model_name: str
    # Which comparison drove each column, when the detector supports the split. Optional and defaulted
    # rather than required, because a caller that builds this context directly may be scoring a model whose
    # frame has no such column; absent means the prompt says "not measured" and the model is told to draw
    # no conclusion about which comparison objected.
    basis_contributions_col: str = ScoringOutputColumns().basis_contributions
    llm_model_config: LLMModelConfig | None = None
    # Cap on retained explanation groups. Groups without visible attribution receive deterministic
    # explanations within the same cap; others supply one serving input each. Platform retries
    # are controlled by the serving system rather than this group limit.
    max_groups: int = 500
    redact_columns: tuple[str, ...] = ()
    # Internal working-column name for the (baseline group, pattern) group key. Defaults to a fixed
    # name for direct construction; production scoring passes a UUID-suffixed name so it can
    # never collide with a user-supplied column.
    pattern_col: str = _DEFAULT_PATTERN_COL
    # The model's feature metadata, threaded through so redaction can drop every feature derived
    # from a redacted column (not just the column itself) and so contribution keys can be rendered
    # as human labels. Optional: a caller that builds the context directly without it falls back to
    # best-effort redaction of the baseline-relative feature only, and to raw engineered keys.
    feature_metadata: SparkFeatureMetadata | None = None
    # The trained model's algorithm, from ``ModelIdentity.algorithm``. Decides how the prompt tells the
    # model to read a contribution -- as an extreme value or as a broken relationship between metrics.
    # Optional, and absent means the value-based reading, which is what every algorithm before the
    # correlation-aware one meant.
    algorithm: str | None = None

    @classmethod
    def from_scoring_config(
        cls,
        config: "ScoringConfig",
        feature_metadata: SparkFeatureMetadata | None = None,
        algorithm: str | None = None,
    ) -> "ExplanationContext":
        return cls(
            severity_col=config.severity_col,
            contributions_col=config.contributions_col,
            basis_contributions_col=config.output_columns.basis_contributions,
            score_std_col=config.score_std_col,
            ai_explanation_col=config.ai_explanation_col,
            threshold=config.threshold,
            model_name=config.model_name,
            llm_model_config=config.llm_model_config,
            max_groups=config.max_groups,
            redact_columns=tuple(config.redact_columns or ()),
            pattern_col=config.pattern_col,
            feature_metadata=feature_metadata,
            algorithm=algorithm,
        )


def redaction_set(redact_columns: tuple[str, ...], metadata: SparkFeatureMetadata | None = None) -> frozenset[str]:
    """Columns to redact, plus every engineered feature derived from them.

    Redaction matches contribution keys exactly, and both detectors now key by source column, which
    *compute_row_attributions* enforces rather than leaves to chance. The set still covers the
    engineered names as well, deliberately: a redaction that silently under-covers is a privacy failure, so
    it costs nothing to keep both vocabularies while attribution shape is a runtime property. So
    redacting ``amount`` must also stop ``amount_rel_baseline`` -- a signed log-ratio of the same
    column -- and redacting ``country`` must stop ``country_US``, ``country_DE``, ``country_freq`` and
    ``country_is_null``. A caller naming a column sensitive means every feature derived from it is
    sensitive too.

    With *metadata*, the derived features are enumerated exactly via *engineered_from*, which closes
    the one-hot and frequency gap that the source column alone could not. Without it (a caller who
    built the context directly and did not thread metadata through), only the baseline-relative
    feature is reconstructable from the column name, so that alone is covered -- best effort.
    """
    expanded = set(redact_columns)
    if metadata is not None:
        attribution_keys = AttributionKeys.from_metadata(metadata)
        basis_labels = basis_label_mapping(attribution_keys.blocks, attribution_keys.labels)
        for column in redact_columns:
            derived = engineered_from(column, metadata)
            expanded.update(derived)
            # Third vocabulary: the reader-facing labels. *basis_contributions* is keyed by label rather
            # than by engineered name ("units vs its expected level at that time"), so a set holding only
            # the names would match nothing there and a redacted column's evidence would reach the prompt
            # through that map. Covered here rather than at the filter, so every consumer of this set is
            # covered at once however it keys its own map.
            expanded.update(label for (source, _), label in basis_labels.items() if source == column)
    else:
        expanded.update(f"{column}{BASELINE_RELATIVE_SUFFIX}" for column in redact_columns)
    return frozenset(expanded)


def pattern_spark_expr(contributions_col: str, redact_set: frozenset[str]) -> Column:
    """Collision-free internal identity for the top two visible contributing features.

    The JSON identity separates the feature array from evidence availability. Null, empty,
    and zero maps are unavailable; fully redacted positive maps are withheld. Names are
    ranked by contribution and then lexically, so map insertion order cannot break ties.
    """
    col = quote_column_name(contributions_col)
    positive = f"filter(map_entries({col}), e -> e.value is not null and e.value > 0)"
    entries = positive
    if redact_set:
        redact_arr = "array(" + ", ".join(f"'{escape_sql_string_literal(r)}'" for r in sorted(redact_set)) + ")"
        entries = f"filter({positive}, e -> not array_contains({redact_arr}, e.key))"
    names = (
        f"array_sort(transform(slice(array_sort({entries}, "
        f"(a, b) -> case when b.value > a.value then 1 when b.value < a.value then -1 "
        f"when a.key < b.key then -1 when a.key > b.key then 1 else 0 end), 1, 2), e -> e.key))"
    )
    state = (
        f"case when size({entries}) > 0 then 'visible' when size({positive}) > 0 then 'withheld' else 'unavailable' end"
    )
    return F.expr(f"to_json(named_struct('features', coalesce({names}, array()), 'evidence', {state}))")


def _baseline_grouping_str(metadata: SparkFeatureMetadata | None, redact_set: frozenset[str] = frozenset()) -> str:
    """The baseline grouping columns as a prompt string, e.g. 'region, product' or 'none'.

    A per-run constant: the anomalies in this run are all judged against a group baseline defined by
    these columns (or against a global baseline when the model is not grouped). Explicitly redacted
    names stay withheld even though they describe structure rather than row values. Preserve the fact
    that a grouped comparison was used instead of misleadingly reporting it as absent.
    """
    if metadata is None or not metadata.baseline_by:
        return "none"
    return ", ".join("withheld" if column in redact_set else column for column in metadata.baseline_by)


# Coarse disclosure states. Deliberately three, and deliberately unlabelled by any number: a reader who
# knows the boundaries must not be able to read a proportion back out of the state. "Most" versus "some"
# is the distinction that changes what a narrative may claim, and finer bands would buy nothing while
# leaking more about a column the caller asked to keep out of the prompt.
DISCLOSURE_COMPLETE = "complete"
DISCLOSURE_PARTIAL = "partial"
DISCLOSURE_LIMITED = "limited"

# Above this share of the evidence being withheld, what remains cannot carry the explanation on its own.
_LIMITED_DISCLOSURE_SHARE = 0.5

DISCLOSURE_PROMPT_TEXT: dict[str, str] = {
    DISCLOSURE_COMPLETE: "no contributing evidence is withheld; the feature list still shows only the "
    "highest-ranked metrics.",
    DISCLOSURE_PARTIAL: "SOME contributing evidence cannot be disclosed and is absent from the shares below, "
    "which therefore cover only what is disclosed; lower-ranked disclosed metrics may also be omitted. Do not present a share as a portion of the whole decision, "
    "and do not describe the metrics you can see as the reason the row was flagged.",
    DISCLOSURE_LIMITED: "MOST of the contributing evidence cannot be disclosed and is absent from the shares "
    "below, so what remains is a minority of what the model used; lower-ranked disclosed metrics may also be omitted. Name what you can see, say plainly that "
    "the explanation is limited by evidence that cannot be shown, and do not direct the reader to "
    "investigate a metric on the strength of a share this small. Never guess what the withheld evidence was.",
}

# Appended verbatim to the narrative, after sanitisation, whenever evidence was withheld. Deterministic
# because the advisory that raised this is explicit that a prompt instruction is not a control: the
# qualification has to survive a model that ignores it.
DISCLOSURE_NARRATIVE_CLAUSE: dict[str, str] = {
    DISCLOSURE_PARTIAL: " Some contributing evidence could not be disclosed, so these shares cover only "
    "what is shown here.",
    DISCLOSURE_LIMITED: " Most of the contributing evidence could not be disclosed, so this explanation "
    "covers a minority of what the model used.",
}

# Phrasings that claim the listed metrics are the whole of what the model measured. Appending a
# "some evidence was withheld" clause to one of these produces a narrative that contradicts itself, so the
# claim is replaced rather than qualified. Deliberately narrow: these are the shapes actually observed, and a
# broad pattern would swallow legitimate prose. It cannot catch a narrative that merely *implies*
# completeness -- what limits that is the model no longer being shown a bare "100%".
TOTALISING_CLAIM_PATTERN = (
    r"(?i)(all of what the model measured"
    r"|accounts? for all|accounted for all|account for all"  # every conjugation seen; "accounts"/"account"
    r"|the whole (decision|picture)"
    r"|100% of"
    r"|fully explains?)"
)

# Used when a totalising claim has to be replaced. Built from the group's own facts, so it is useful rather
# than merely safe -- the advisory is explicit that a fallback must not be a bare refusal, and equally must
# not be a raw unreviewed model response.
# Replaces a narrative that claimed completeness. Deliberately flat: it states the group size and the
# disclosed shares and nothing else -- no direction, no cause, no adjective the inputs cannot support. It
# asserts no limit of its own either, because the clause appended straight after it says that once, with
# the band's precision.
DISCLOSURE_FALLBACK_TEMPLATE = "Across %s rows, the shares that can be shown are %s."


def _disclosure_state_expr(withheld_evidence: Column, total_evidence: Column) -> Column:
    """Bucket how much of a group's evidence was withheld into a coarse state.

    Redaction keeps a column out of the prompt, which it does correctly -- no name has ever leaked. What it
    also did was remove that column's share from the map the narrative is built from, after which the
    remaining shares were renormalised to sum to 100 with nothing saying so. A column holding 7% of a
    group's evidence was consequently described as accounting for "all of what the model measured (100%)".

    A state rather than the share itself, because the share would disclose by proportion roughly what the
    name discloses by identity. Three states are enough to change what a narrative may claim and coarse
    enough that the boundaries cannot be inverted into a measurement.

    Args:
        withheld_evidence: Summed absolute contribution of the redacted keys in the group.
        total_evidence: Summed absolute contribution of every key in the group.

    Returns:
        One of *DISCLOSURE_COMPLETE*, *DISCLOSURE_PARTIAL* or *DISCLOSURE_LIMITED*. A group with no
        measurable evidence at all counts as complete: there is nothing withheld to qualify.
    """
    return (
        F.when((total_evidence.isNull()) | (total_evidence <= F.lit(0.0)), F.lit(DISCLOSURE_COMPLETE))
        .when(withheld_evidence <= F.lit(0.0), F.lit(DISCLOSURE_COMPLETE))
        .when(withheld_evidence / total_evidence > F.lit(_LIMITED_DISCLOSURE_SHARE), F.lit(DISCLOSURE_LIMITED))
        .otherwise(F.lit(DISCLOSURE_PARTIAL))
    )


def _disclosure_prompt_expr(state: Column) -> Column:
    """The sentence the model reads for a group's disclosure state."""
    expr = F.lit(DISCLOSURE_PROMPT_TEXT[DISCLOSURE_COMPLETE])
    for name in (DISCLOSURE_PARTIAL, DISCLOSURE_LIMITED):
        expr = F.when(state == F.lit(name), F.lit(DISCLOSURE_PROMPT_TEXT[name])).otherwise(expr)
    return expr


def _disclosure_clause_expr(state: Column) -> Column:
    """The qualification appended to a narrative, or an empty string when nothing was withheld.

    Appended after sanitisation so it cannot be dropped, reworded or truncated away by the model. The
    prompt asks for the same qualification in the model's own words; this is what makes it a guarantee
    rather than a request, which is what the advisory that raised this defect requires.
    """
    expr = F.lit("")
    for name, clause in DISCLOSURE_NARRATIVE_CLAUSE.items():
        expr = F.when(state == F.lit(name), F.lit(clause)).otherwise(expr)
    return expr


def _temporal_baseline_str(metadata: SparkFeatureMetadata | None, redact_set: frozenset[str] = frozenset()) -> str:
    """The time column each metric is judged along, e.g. 'event_ts', or 'none'.

    The sibling of *_baseline_grouping_str*, and it exists for the same reason: how a row was judged
    is a per-run fact the model cannot infer from the contributions. Grouping has always been told to the
    model; temporal conditioning never was. It used to leak through by accident, because contributions were
    keyed by engineered feature and one of those keys rendered as "X vs its expected level at that time".
    Attribution is now keyed by source column -- so one column reports once however many ways it was
    compared -- and that accidental channel closed with it.

    This matters for more than completeness. When a metric is judged against its own history, its value can
    sit comfortably inside the range the table has ever held and still be wrong for *when* it arrived. A
    model told only that the metric mattered will reach for "unusually high", which is the one thing the
    evidence does not say. An explicitly redacted time-column name is withheld without concealing the
    fact that the model used a temporal comparison.
    """
    if metadata is None or not metadata.baseline_over_time:
        return "none"
    return "withheld" if metadata.baseline_over_time in redact_set else metadata.baseline_over_time


def _human_labels(metadata: SparkFeatureMetadata | None) -> dict[str, str]:
    """Engineered-name -> human-label map for the model's features, omitting identity labels.

    Used to render contribution keys for a reader (``amount_rel_baseline`` ->
    ``amount vs its group baseline``). Only entries whose label differs from the raw name are
    included, so the SQL lookup stays small; anything not in the map falls back to its raw name.
    Empty when no metadata was threaded through, in which case raw engineered names are shown.

    A map keyed by *source column* needs no entries at all: every key is already a column the reader
    named, and identity labels are excluded here, so each falls through to itself. That is the intended
    outcome rather than a gap -- there is nothing to translate.
    """
    if metadata is None:
        return {}
    labels: dict[str, str] = {}
    for name in metadata.engineered_feature_names:
        label = human_label(name, metadata)
        if label != name:
            labels[name] = label
    return labels


def _build_empty_explanation_column() -> Column:
    return F.lit(None).cast(ai_explanation_struct_schema)


def _render_ai_query_prompt_header() -> str:
    """Plain-text prompt assembled from the shared *_PROMPT_* tables.

    The instructions, input-field semantics, output-field rules, and few-shot exemplars are all
    rendered from one place so the prompt has a single source of truth.
    """
    lines = [_PROMPT_INSTRUCTIONS, "", "Inputs:"]
    for name, desc in _PROMPT_INPUT_FIELDS:
        lines.append(f"- {name}: {desc}")
    lines.append("")
    lines.append("Respond with ONLY a JSON object. Field rules:")
    for name, desc in _PROMPT_OUTPUT_FIELDS:
        lines.append(f"- {name}: {desc}")
    lines.append("")
    lines.append(_PROMPT_EXAMPLES)
    lines.append("")
    return "\n".join(lines)


AI_QUERY_PROMPT_HEADER = _render_ai_query_prompt_header()

# Databricks Model Serving endpoint name rules: 1–63 chars, must start with a letter, then any
# of [letter, digit, hyphen, underscore]. This is the *platform's own* naming constraint — any
# value Databricks would accept as an endpoint name passes; any value Databricks would reject
# as an endpoint also fails here. The character class doubles as an anti-injection filter for
# *_call_llm_for_groups_ai_query*, which f-string-interpolates this name into a SQL string.
_AI_QUERY_ENDPOINT_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,62}$")


def _resolve_ai_query_endpoint(model_name: str) -> str:
    """Map *LLMModelConfig.model_name* onto a Databricks Model Serving endpoint name.

    The default value carries a ``databricks/`` provider prefix for litellm compatibility; the
    SQL ``ai_query`` function takes the bare endpoint name. A non-Databricks prefix means the user
    pointed at another provider, which the ai_query path does not support.

    The returned name is also character-validated against *_AI_QUERY_ENDPOINT_RE*: the value is
    interpolated into a SQL string built by *_call_llm_for_groups_ai_query*, so any character
    outside Databricks's own endpoint-name rules is treated as a SQL-injection attempt and
    rejected.
    """
    if not model_name:
        raise InvalidParameterError("model_name is required for AI explanations.")
    if "/" in model_name:
        provider, _, endpoint = model_name.partition("/")
        if provider != "databricks":
            raise InvalidParameterError(
                f"AI explanations require a Databricks serving endpoint, got provider {provider!r} "
                f"in model_name={model_name!r}. Use a Databricks Model Serving endpoint name."
            )
    else:
        endpoint = model_name
    if not _AI_QUERY_ENDPOINT_RE.match(endpoint):
        raise InvalidParameterError(
            f"ai_query endpoint name {endpoint!r} is not a valid Databricks Model Serving name. "
            f"Names must start with a letter and contain only letters, digits, '-', or '_' "
            f"(max 63 chars)."
        )
    return endpoint


def _format_contributions_sql(top_n: int, labels: dict[str, str] | None = None) -> Column:
    """Spark expression producing 'feat_a (82%), feat_b (11%)' from a ``mean_contributions`` map.

    Stays inside Spark so per-group prompts can be assembled without a driver-side loop. Null/empty maps
    yield 'unknown'; entries are sorted by value descending and percentages are normalised against their sum.

    It is **not** a mirror of *format_contributions_map*, and the difference is the point: that function
    prints the stored 0-100 values as they are, so a map missing entries renders shares that sum to less
    than 100 and understates. This one renormalises across what it is given, so a map missing entries
    renders shares that still total 100 and therefore overstates. The two agree only on a complete map.
    Renormalising is deliberate here -- publishing the true shares of a redacted map would disclose the
    withheld proportion exactly -- and it is why the caller appends a scope qualifier when anything was
    withheld, rather than leaving the numbers to speak for themselves.

    Null *and zero* entries are dropped, matching *format_contributions_map*: a feature that earned no
    share contributed nothing, and listing it as 'quantity (0%)' hands the model a driver to explain that
    the attribution says nothing about. Values are non-negative shares, so ordering by value and by
    |value| agree; the abs() is kept only to keep the two implementations' comparators identical.

    *labels* maps an engineered feature name to its human label; when supplied, each key is
    rendered as its label ('amount_rel_baseline' -> 'amount vs its group baseline'), falling back
    to the raw key for anything unmapped. The map keys and values are user-derived (column names),
    so both are escaped before interpolation. Rendering happens here, after redaction has already
    dropped sensitive keys upstream in *_aggregate_groups_spark*, so labelling never re-exposes a
    redacted feature.
    """
    entries = "filter(map_entries(`mean_contributions`), e -> e.value is not null and e.value > 0)"
    sorted_entries = (
        f"array_sort({entries}, (a, b) -> "
        f"case when abs(b.value) > abs(a.value) then 1 "
        f"when abs(b.value) < abs(a.value) then -1 "
        f"when a.key < b.key then -1 when a.key > b.key then 1 else 0 end)"
    )
    top = f"slice({sorted_entries}, 1, {int(top_n)})"
    abs_sum = f"aggregate({sorted_entries}, 0.0D, (acc, e) -> acc + abs(e.value))"
    if labels:
        pairs = ", ".join(
            f"'{escape_sql_string_literal(k)}', '{escape_sql_string_literal(v)}'" for k, v in labels.items()
        )
        key_expr = f"coalesce(element_at(map({pairs}), e.key), e.key)"
    else:
        key_expr = "e.key"
    formatted = (
        f"transform({top}, e -> concat({key_expr}, ' (', "
        f"cast(round((abs(e.value) / case when {abs_sum} = 0 then 1 else {abs_sum} end) * 100) as int), '%)'))"
    )
    sql = (
        f"case when `mean_contributions` is null or size({entries}) = 0 then 'unknown' "
        f"else concat_ws(', ', {formatted}) end"
    )
    return F.expr(sql)


def _format_basis_contributions_sql(max_entries: int) -> Column:
    """Spark expression rendering ``mean_basis_contributions`` as 'label (71%), label (21%)'.

    Prints the stored values **as they are**, unlike *_format_contributions_sql*. Those shares are
    normalised within each column and several columns share this one map, so renormalising across the map
    would turn "71% of what made units depart" into a share of something with no meaning.

    Keys are already reader-facing labels, disambiguated by *basis_label_mapping* at scoring time, so
    there is no label lookup here and nothing user-derived is interpolated into the SQL.

    A null or empty map renders 'not measured', which the prompt instructions define as "the split could
    not be computed", distinct from "no comparison contributed".
    """
    entries = "filter(map_entries(`mean_basis_contributions`), e -> e.value is not null and e.value > 0)"
    sorted_entries = (
        f"array_sort({entries}, (a, b) -> "
        f"case when b.value > a.value then 1 when b.value < a.value then -1 "
        f"when a.key < b.key then -1 when a.key > b.key then 1 else 0 end)"
    )
    top = f"slice({sorted_entries}, 1, {int(max_entries)})"
    formatted = f"transform({top}, e -> concat(e.key, ' (', cast(round(e.value) as int), '%)'))"
    sql = (
        f"case when `mean_basis_contributions` is null or size({entries}) = 0 then 'not measured' "
        f"else concat_ws(', ', {formatted}) end"
    )
    return F.expr(sql)


def _build_ai_query_prompt_column(
    ctx: ExplanationContext,
    is_ensemble: bool,
    drift_summary: str,
) -> Column:
    """Assemble the per-row prompt string sent to ``ai_query``.

    Per-group fields come from columns added by *_aggregate_groups_spark*; per-run fields are
    constants for the whole call. The shared header (*AI_QUERY_PROMPT_HEADER*) holds the
    instructions and field semantics.
    """
    redact_set = redaction_set(ctx.redact_columns, ctx.feature_metadata)
    baseline_grouping = _baseline_grouping_str(ctx.feature_metadata, redact_set)
    temporal_baseline = _temporal_baseline_str(ctx.feature_metadata, redact_set)
    confidence_expr = (
        F.when((F.col("mean_std").isNull()) | F.lit(not is_ensemble), F.lit("n/a"))
        .when(F.col("mean_std") < F.lit(_CONFIDENCE_HIGH_BELOW), F.lit("high"))
        .when(F.col("mean_std") < F.lit(_CONFIDENCE_MIXED_BELOW), F.lit("mixed"))
        .otherwise(F.lit("low"))
    )
    severity_range_expr = F.format_string(
        "mean %.1f, min %.1f, max %.1f",
        F.col("group_avg_severity"),
        F.col("severity_min"),
        F.col("severity_max"),
    )
    group_size_expr = F.concat(F.col("group_size").cast(StringType()), F.lit(" rows"))
    return F.concat(
        F.lit(AI_QUERY_PROMPT_HEADER),
        F.lit("attribution_basis: "),
        F.lit(attribution_semantics(ctx.algorithm)),
        F.lit("\n"),
        F.lit("evidence_disclosure: "),
        _disclosure_prompt_expr(F.col("__disclosure")),
        F.lit("\n"),
        F.lit("feature_contributions: "),
        F.col("feature_contributions"),
        F.lit("\n"),
        F.lit("basis_contributions: "),
        _format_basis_contributions_sql(_BASIS_MAX_ENTRIES),
        F.lit("\n"),
        F.lit("group_size: "),
        group_size_expr,
        F.lit("\n"),
        F.lit("severity_range: "),
        severity_range_expr,
        F.lit("\n"),
        F.lit("confidence: "),
        confidence_expr,
        F.lit("\n"),
        F.lit("baseline_grouping: "),
        F.lit(baseline_grouping),
        F.lit("\n"),
        F.lit("temporal_baseline: "),
        F.lit(temporal_baseline),
        F.lit("\n"),
        F.lit("threshold: "),
        F.lit(str(ctx.threshold)),
        F.lit("\n"),
        F.lit("drift_summary: "),
        F.lit(drift_summary or "none"),
    )


def _aggregate_groups_spark(
    anomalous: DataFrame,
    pattern_col: str,
    contributions_col: str,
    basis_contributions_col: str,
    severity_col: str,
    score_std_col: str,
    redact_set: frozenset[str],
    max_groups: int,
) -> tuple[DataFrame, int, int, int, bool]:
    """Aggregate anomalous rows into per-pattern group metadata, kept inside Spark.

    Returns the per-pattern aggregate as a DataFrame so the LLM call can run on executors via
    ``ai_query``, with no driver collect of LLM payloads. ``max_groups`` limits eligible groups
    (top-N by ``group_size * group_avg_severity``); rows beyond the cap fall through with null
    explanations via the left-join in *_attach_explanation_struct*. Spark execution and retries
    determine the actual serving request count.
    """
    primary = anomalous.groupBy(pattern_col).agg(
        F.count(F.lit(1)).alias("group_size"),
        F.avg(severity_col).alias("group_avg_severity"),
        F.min(severity_col).alias("severity_min"),
        F.max(severity_col).alias("severity_max"),
        F.avg(score_std_col).alias("mean_std"),
    )
    per_pattern_contrib = _mean_column_contributions(anomalous, pattern_col, contributions_col, redact_set)
    # The basis split, averaged the same way and redacted against the same set. It needs no disclosure
    # accounting of its own: its shares are within a column and are never renormalised when rendered, so
    # dropping a redacted column's entries removes them without restating what is left.
    per_pattern_basis = _mean_basis_contributions(anomalous, pattern_col, basis_contributions_col, redact_set)

    # Single-action total/kept accounting: window aggregates over ``primary`` carry run-level
    # totals onto each ranked row, so collecting the small (<= ``max_groups``) ranked
    # projection gives us totals + kept counts without a second action on ``primary`` and
    # without forcing materialisation of the join with ``per_pattern_contrib`` (which stays
    # lazy and is consumed by ``ai_query`` on executors). We deliberately do not ``.cache()``
    # ``anomalous``: PERSIST TABLE is unsupported on Databricks serverless and a library should
    # not make storage decisions for the caller.
    # Spark Connect emits the single-partition window warning at construction time, so the
    # suppression must wrap both the DataFrame build and the action.
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message=".*No Partition Defined for Window operation.*")
        whole = Window.partitionBy()
        rank_window = Window.orderBy(F.desc("__rank_score"), F.asc(pattern_col))
        ranked_with_totals = (
            primary.withColumn("__rank_score", F.col("group_size") * F.col("group_avg_severity"))
            .withColumn("__total_groups", F.count(F.lit(1)).over(whole))
            .withColumn("__total_rows", F.sum("group_size").over(whole))
            .withColumn("__rn", F.row_number().over(rank_window))
            .filter(F.col("__rn") <= max_groups)
            .drop("__rn", "__rank_score")
        )
        ranked_local = ranked_with_totals.select(pattern_col, "group_size", "__total_groups", "__total_rows").collect()

    if ranked_local:
        total_groups = int(ranked_local[0]["__total_groups"] or 0)
        total_rows = int(ranked_local[0]["__total_rows"] or 0)
    else:
        total_groups = 0
        total_rows = 0
    kept_rows_count = sum(int(r["group_size"] or 0) for r in ranked_local)
    dropped_groups_count = max(0, total_groups - len(ranked_local))
    dropped_rows_count = max(0, total_rows - kept_rows_count)

    # Rebuild the kept projection by filtering ``primary`` to the already-selected top-N pattern
    # keys, rather than carrying the ranking window into the returned (lazy) DataFrame. ``ai_query``
    # consumes this downstream — outside the warning-suppression block above — and callers re-action
    # the scored DataFrame repeatedly, so a window left in this lineage re-emits the single-partition
    # warning on every action. The kept keys are already known from ``ranked_local``, so an ``isin``
    # filter is equivalent to the windowed top-N selection and keeps the returned lineage window-free.
    kept_pattern_values = [r[pattern_col] for r in ranked_local]
    kept = (
        primary.filter(F.col(pattern_col).isin(kept_pattern_values))
        .join(per_pattern_contrib, on=pattern_col, how="left")
        .join(per_pattern_basis, on=pattern_col, how="left")
    )
    has_visible = any(json.loads(key)["evidence"] == "visible" for key in kept_pattern_values)
    return kept, dropped_groups_count, dropped_rows_count, total_groups, has_visible


def _mean_column_contributions(
    anomalous: DataFrame,
    pattern_col: str,
    contributions_col: str,
    redact_set: frozenset[str],
) -> DataFrame:
    """Per-pattern mean of the column shares, plus the disclosure state redaction leaves behind.

    Withheld keys are aggregated alongside the disclosed ones rather than filtered away first, because how
    much was withheld is itself needed downstream. Filtering first is what made the explanation misleading:
    the shares were renormalised over whatever survived, with nothing recording that anything had gone.
    Measured on one group, a visible column holding 7% of the evidence was rendered as 100%.
    """
    exploded = anomalous.select(F.col(pattern_col), F.explode(F.col(contributions_col)).alias("__k", "__v"))
    per_key_mean = exploded.groupBy(pattern_col, "__k").agg(F.avg("__v").alias("__mean"))
    withheld = F.col("__k").isin(list(redact_set)) if redact_set else F.lit(False)
    return (
        per_key_mean.groupBy(pattern_col)
        .agg(
            # collect_list drops nulls, so the `when` keeps only disclosed keys out of the emitted map. The
            # redacted names never reach it, which is the property redaction exists for and is unchanged.
            F.map_from_entries(F.collect_list(F.when(~withheld, F.struct(F.col("__k"), F.col("__mean"))))).alias(
                "mean_contributions"
            ),
            F.sum(F.when(withheld, F.abs(F.col("__mean"))).otherwise(F.lit(0.0))).alias("__withheld_evidence"),
            F.sum(F.abs(F.col("__mean"))).alias("__total_evidence"),
        )
        .withColumn("__disclosure", _disclosure_state_expr(F.col("__withheld_evidence"), F.col("__total_evidence")))
    )


def _mean_basis_contributions(
    anomalous: DataFrame,
    pattern_col: str,
    basis_contributions_col: str,
    redact_set: frozenset[str],
) -> DataFrame:
    """Per-pattern mean of the basis split, keyed by label, with redacted labels dropped.

    Averaged across the group like the column map, because one explanation is shared by every row in the
    group and a single row's split would not describe it.

    The shares are **not** renormalised after redaction, which is the opposite choice to the column map and
    is right for the same reason that one renormalises. There, renormalising hides the withheld proportion;
    here, each column's entries already total 100 among themselves, so renormalising after dropping some
    would silently promote a surviving comparison to explain a departure it did not.

    A frame without the column yields an empty per-pattern map, so the prompt reports "not measured" rather
    than failing: a caller can build an ExplanationContext for a model scored before this existed.
    """
    if basis_contributions_col not in anomalous.columns:
        empty = F.lit(None).cast(MapType(StringType(), DoubleType()))
        return anomalous.select(F.col(pattern_col)).distinct().withColumn("mean_basis_contributions", empty)

    exploded = anomalous.select(F.col(pattern_col), F.explode(F.col(basis_contributions_col)).alias("__bk", "__bv"))
    per_key_mean = exploded.groupBy(pattern_col, "__bk").agg(F.avg("__bv").alias("__bmean"))
    withheld = F.col("__bk").isin(list(redact_set)) if redact_set else F.lit(False)
    return per_key_mean.groupBy(pattern_col).agg(
        F.map_from_entries(F.collect_list(F.when(~withheld, F.struct(F.col("__bk"), F.col("__bmean"))))).alias(
            "mean_basis_contributions"
        )
    )


def ai_query_model_parameters(llm_cfg: LLMModelConfig) -> str:
    """Render the *modelParameters* struct for ``ai_query``; *temperature* is included only when set."""
    params = f"'max_tokens', {int(llm_cfg.max_tokens)}"
    if llm_cfg.temperature is not None:
        params += f", 'temperature', {float(llm_cfg.temperature)}"
    return f"named_struct({params})"


def ai_query_request_arguments(llm_cfg: LLMModelConfig, *, structured_output: bool) -> str:
    """Render the ``ai_query`` arguments that follow the prompt, as the explainer sends them.

    Args:
        llm_cfg: Model configuration supplying *max_tokens* and the optional *temperature*.
        structured_output: Whether to add the explanation JSON schema as *responseFormat*. Pass False for a
            model that doesn't support structured output; the prompt's JSON instructions then shape the answer.

    Returns:
        The *modelParameters* argument, followed by *responseFormat* when *structured_output* is set.
    """
    arguments = f"modelParameters => {ai_query_model_parameters(llm_cfg)}"
    if structured_output:
        arguments += f", responseFormat => '{escape_sql_string_literal(_AI_QUERY_RESPONSE_FORMAT)}'"
    return arguments


# A model asked for JSON through the prompt alone (no responseFormat) may wrap the object in a markdown fence or a
# sentence. The outermost {...} is what from_json should read; a plain JSON answer is returned unchanged.
_JSON_OBJECT_PATTERN = r"(?s)\{.*\}"


def _json_object_text(text: Column) -> Column:
    """The outermost ``{...}`` of *text*, so a fenced or prose-wrapped JSON answer still parses.

    A null stays null. Text with no braces becomes an empty string, which ``from_json`` reads as null, as it
    reads any answer that is not valid JSON.
    """
    return F.regexp_extract(text, _JSON_OBJECT_PATTERN, 0)


def _call_llm_for_groups_ai_query(
    kept_groups_sdf: DataFrame,
    ctx: ExplanationContext,
    is_ensemble: bool,
    drift_summary: str,
    structured_output: bool = True,
) -> DataFrame:
    """Submit each retained visible-attribution group to ``ai_query`` and return rows shaped for
    *_attach_explanation_struct* (pattern key + narrative/business_impact/action + group stats).

    Budget caps (max_tokens, and temperature when set) come from *LLMModelConfig* via *modelParameters*.
    Sanitisation of the response (control-char strip + length cap) is applied as Spark
    expressions so a misbehaving model can't forge log entries or write multi-KB output.
    """
    llm_cfg = ctx.llm_model_config or LLMModelConfig()
    endpoint = _resolve_ai_query_endpoint(llm_cfg.model_name)
    pattern_col = ctx.pattern_col
    # feature_contributions is rendered with human labels (empty map -> raw keys); it feeds both the
    # prompt and the struct's top_drivers, so a reader sees the same human phrasing the LLM did.
    enriched = kept_groups_sdf.withColumn(
        "feature_contributions",
        # Labelled at the point of rendering, not left to the prompt field alone. This string is what the
        # model reads *and* what the struct publishes as top_drivers, so the qualification travels with the
        # numbers instead of depending on a separate field being honoured.
        F.concat(
            _format_contributions_sql(_TOP_N, _human_labels(ctx.feature_metadata)),
            F.when(
                F.col("__disclosure") != F.lit(DISCLOSURE_COMPLETE),
                F.lit(" — shares of disclosed evidence only"),
            ).otherwise(F.lit("")),
        ),
    ).withColumn(
        "__prompt",
        _build_ai_query_prompt_column(ctx, is_ensemble, drift_summary),
    )

    # ai_query is parameterised through the SQL string. *endpoint* is matched against the strict
    # serving-endpoint pattern in *_resolve_ai_query_endpoint*; max_tokens/temperature come from
    # validated config fields, and temperature is left out when unset, because some models (e.g. Claude
    # Sonnet 5.5) reject it. responseFormat is built from *_PROMPT_OUTPUT_FIELDS* (no user input) and is
    # left out for a model the endpoint probe found doesn't support structured output. failOnError => false:
    # per-row failures (after the platform's internal retries) yield NULL instead of aborting the whole job,
    # so one bad completion doesn't kill an otherwise-successful scoring run. The platform's retry count is
    # not exposed, so *max_retries* on *LLMModelConfig* has no effect on this path.
    raw = enriched.withColumn(
        "__raw_response",
        F.expr(
            f"ai_query('{endpoint}', __prompt, "
            f"{ai_query_request_arguments(llm_cfg, structured_output=structured_output)}, "
            f"failOnError => false)"
        ),
    )

    # ``ai_query`` is endpoint-agnostic at the SQL level, but its *output column type* depends
    # on the endpoint. Two shapes seen in practice:
    #   - STRING: the raw JSON text (e.g. ``databricks-llama-4-maverick``).
    #   - STRUCT<result: STRING, errorMessage: STRING>: the failOnError envelope used by some
    #     endpoints (e.g. ``databricks-gemma-3-12b``); ``result`` holds the JSON text and
    #     ``errorMessage`` is set on per-row failures.
    # Detect the shape from the actual schema rather than hard-coding either, so the same code
    # works against any serving endpoint without per-endpoint configuration.
    raw_field = raw.schema["__raw_response"]
    if isinstance(raw_field.dataType, StructType):
        json_text_expr: Column = F.col("__raw_response.result")
    else:
        json_text_expr = F.col("__raw_response")

    response_schema = StructType([StructField(name, StringType(), True) for name, _ in _PROMPT_OUTPUT_FIELDS])
    parsed = raw.withColumn("__parsed", F.from_json(_json_object_text(json_text_expr), response_schema))

    def _sanitize(col_name: str) -> Column:
        # Strip C0/DEL control chars (CWE-117) and length-cap each LLM output field. Treat the
        # response as untrusted (OWASP LLM06): a jailbroken model can return control chars or
        # multi-KB strings. When the field overruns the cap, trim back to a word boundary
        # (drop the trailing partial word) instead of cutting mid-word.
        cleaned = f"regexp_replace(__parsed.{col_name}, '[\\\\x00-\\\\x1f\\\\x7f]', ' ')"
        capped = f"substring({cleaned}, 1, {_LLM_FIELD_MAX_LEN})"
        return F.expr(
            f"case when length({cleaned}) > {_LLM_FIELD_MAX_LEN} "
            f"then regexp_replace({capped}, '\\\\s\\\\S*$', '') else {cleaned} end"
        )

    # The disclosure clause is appended *after* sanitisation, so the length cap applies to the model's own
    # words and the qualification cannot be truncated off the end of a long narrative. A narrative the model
    # failed to produce stays null: qualifying nothing would publish a clause with no explanation attached.
    disclosure_clause = _disclosure_clause_expr(F.col("__disclosure"))
    withheld = F.col("__disclosure") != F.lit(DISCLOSURE_COMPLETE)
    # A model that asserts completeness cannot be corrected by appending a caveat -- the result contradicts
    # itself, and a reader believes the first half. Replaced with the group's own facts instead. The clause is
    # then appended either way, so the qualification is present whichever branch produced the text.
    model_narrative = _sanitize("narrative")
    safe_narrative = F.when(
        withheld & model_narrative.rlike(TOTALISING_CLAIM_PATTERN),
        F.format_string(
            DISCLOSURE_FALLBACK_TEMPLATE,
            F.col("group_size").cast(StringType()),
            # The source column, not the top_drivers alias: that alias is created in this same select.
            F.col("feature_contributions"),
        ),
    ).otherwise(model_narrative)
    return parsed.select(
        F.col(pattern_col),
        F.when(model_narrative.isNotNull(), F.concat(safe_narrative, disclosure_clause))
        .otherwise(F.lit(None).cast(StringType()))
        .alias("narrative"),
        _sanitize("business_impact").alias("business_impact"),
        _sanitize("action").alias("action"),
        # Human-labelled drivers carried through for the struct's top_drivers. Built by us from the
        # contributions map, not the LLM, so it needs no sanitisation.
        F.col("feature_contributions").alias("top_drivers"),
        F.col("group_size").cast(LongType()).alias("group_size"),
        # Floored here, at the boundary where it becomes visible, and deliberately not in
        # _aggregate_groups_spark: the unfloored mean also drives __rank_score there, so flooring it
        # upstream would change which groups survive max_groups -- a behaviour change for a presentation
        # fix, which is the same trap avoided by never flooring the value the flag reads. Published beside
        # the floored severity_percentile in one struct, so the two must be on the same grid.
        displayed_severity_expr(F.col("group_avg_severity"), ctx.threshold)
        .cast(DoubleType())
        .alias("group_avg_severity"),
        # Carried through so the struct can publish it as evidence_scope: a consumer should be able to
        # filter or escalate on limited-evidence explanations without parsing the narrative for a phrase.
        F.col("__disclosure"),
    )


def _explanations_without_visible_attribution(groups: DataFrame, ctx: ExplanationContext) -> DataFrame:
    """State the evidence limit without asking a model to invent an explanation."""
    disclosure = F.coalesce(F.col("__disclosure"), F.lit(DISCLOSURE_COMPLETE))
    withheld = disclosure != F.lit(DISCLOSURE_COMPLETE)
    narrative = F.concat(
        F.format_string("Across %s rows, the anomaly score crossed the configured threshold. ", F.col("group_size")),
        F.when(withheld, F.lit("No contributing metrics can be shown.")).otherwise(
            F.lit("Feature attribution is unavailable.")
        ),
        _disclosure_clause_expr(disclosure),
    )
    return groups.select(
        F.col(ctx.pattern_col),
        narrative.alias("narrative"),
        F.lit(None).cast(StringType()).alias("business_impact"),
        F.lit("Review these rows against source records before drawing conclusions.").alias("action"),
        F.lit("unknown").alias("top_drivers"),
        F.col("group_size").cast(LongType()).alias("group_size"),
        displayed_severity_expr(F.col("group_avg_severity"), ctx.threshold)
        .cast(DoubleType())
        .alias("group_avg_severity"),
        disclosure.alias("__disclosure"),
    )


def _attach_explanation_struct(
    df_with_pattern: DataFrame,
    result_sdf: DataFrame,
    ctx: ExplanationContext,
) -> DataFrame:
    """Join one uniquely named explanation struct back onto the scored DataFrame.

    Raw response fields must never enter the input schema: ordinary input columns may have the same
    names. Rows below threshold, failed responses and dropped groups get a null struct.
    """
    pattern_col = ctx.pattern_col
    explanations = result_sdf.select(
        F.col(pattern_col),
        F.when(
            F.col("narrative").isNotNull(),
            F.struct(
                F.col("narrative").alias("narrative"),
                F.col("business_impact").alias("business_impact"),
                F.when(
                    F.size(F.from_json(F.col(pattern_col), _PATTERN_SCHEMA)["features"]) > 0,
                    F.concat_ws("+", F.from_json(F.col(pattern_col), _PATTERN_SCHEMA)["features"]),
                )
                .otherwise(F.lit("unknown"))
                .alias("top_features"),
                F.col("top_drivers").alias("top_drivers"),
                F.col("action").alias("action"),
                F.col("group_size").alias("group_size"),
                F.col("group_avg_severity").alias("group_avg_severity"),
                # Last, matching ai_explanation_struct_schema: add_info_column casts positionally.
                F.col("__disclosure").alias("evidence_scope"),
            ),
        )
        .otherwise(_build_empty_explanation_column())
        .alias(ctx.ai_explanation_col),
    )
    joined = join_results_on_null_safe_columns(df_with_pattern, explanations, [pattern_col], [ctx.ai_explanation_col])
    return joined.withColumn(
        ctx.ai_explanation_col,
        F.when(F.col(ctx.severity_col) >= F.lit(ctx.threshold), F.col(ctx.ai_explanation_col)).otherwise(
            _build_empty_explanation_column()
        ),
    ).drop(pattern_col)


def _log_dropped_groups(dropped_groups_count: int, dropped_rows_count: int, max_groups: int) -> None:
    if dropped_groups_count:
        logger.warning(
            f"ai_explanation: {dropped_groups_count} groups covering {dropped_rows_count} rows "
            f"exceeded max_groups={max_groups}; their ai_explanation will be null."
        )


# The probe asks for a single token and never sends a temperature, whatever the caller configured.
_PROBE_MODEL_CONFIG = LLMModelConfig(max_tokens=1)


class EndpointSupport(Enum):
    """What the endpoint probe found: unreachable, or reachable with or without structured output."""

    UNREACHABLE = "unreachable"
    STRUCTURED_OUTPUT = "structured_output"
    PROMPT_ONLY = "prompt_only"


def _probe_endpoint(spark: object, endpoint: str) -> EndpointSupport:
    """One-shot probe: can this workspace reach the ``ai_query`` serving endpoint, and does the model support
    structured output?

    AI explanations are on by default, but ``ai_query`` runs lazily — a missing or un-entitled
    endpoint (no Foundation Model APIs, wrong region, etc.) would otherwise fail the whole scoring
    run at action time. Probe once with a 1-token call that carries the explanation schema. A model that
    rejects the schema (e.g. Claude Sonnet 5.5, which has no structured output) is reachable: its explanations
    are requested without the schema, and the prompt's JSON instructions and examples shape the answer. Any
    other failure is retried once without the schema and classified as before; a retry that succeeds leaves the
    model treated as prompt-only, because nothing showed it supports the schema. Availability failures and any
    other failure of the endpoint's own HTTP response (a 500, a malformed response) degrade to null
    explanations, so an optional explanation can never fail the scoring run. Failures of the query itself,
    or of DQX, still propagate: those are regressions, and hiding them as skipped explanations would mask them.
    """
    for structured_output in (True, False):
        try:
            spark.sql(  # type: ignore[attr-defined]
                f"SELECT ai_query('{endpoint}', 'ping', "
                f"{ai_query_request_arguments(_PROBE_MODEL_CONFIG, structured_output=structured_output)})"
            ).collect()
            # Success without the schema, after a failure with it, shows only that the endpoint answers, not that the
            # model supports the schema (the failure may have been transient, or a rejection worded differently).
            # Prompt-only is the mode every model accepts.
            return EndpointSupport.STRUCTURED_OUTPUT if structured_output else EndpointSupport.PROMPT_ONLY
        except Exception as exc:
            if structured_output:
                if is_response_format_rejection(str(exc)):
                    logger.info(
                        "ai_explanation: the model doesn't support structured output; requesting JSON by prompt."
                    )
                    return EndpointSupport.PROMPT_ONLY
                continue
            error_class = None
            if isinstance(exc, PySparkException):
                error_class = exc.getCondition() if hasattr(exc, "getCondition") else exc.getErrorClass()
            reason = endpoint_unavailable_reason(error_class, str(exc))
            if reason is None and is_endpoint_request_failure(error_class, str(exc)):
                reason = "Model serving endpoint request failed"
            if reason is None:
                raise
            # Only classifier-owned text reaches the log; endpoint names and response bodies may be sensitive.
            logger.warning(f"ai_explanation: serving endpoint not reachable: {reason}; skipping AI explanations.")
    return EndpointSupport.UNREACHABLE


def probe_endpoint_support(spark: object, llm_model_config: LLMModelConfig | None) -> EndpointSupport:
    """Resolve the serving endpoint from *llm_model_config* and probe it once.

    Public entry point so a caller that invokes ``add_explanation_column`` repeatedly within a
    single scoring run can reuse what the probe found through
    ``add_explanation_column(..., endpoint_reachable=..., structured_output=...)``. Prefer letting the
    explainer probe lazily when there may be no visible attribution, because those groups need no serving call.

    Returns:
        *UNREACHABLE*, *STRUCTURED_OUTPUT* (the model accepts the response schema) or *PROMPT_ONLY* (the model is
        reachable but is asked for JSON through the prompt alone).

    Raises:
        InvalidParameterError: When *model_name* does not resolve to a Databricks serving endpoint.
    """
    endpoint = _resolve_ai_query_endpoint((llm_model_config or LLMModelConfig()).model_name)
    return _probe_endpoint(spark, endpoint)


def probe_endpoint_reachable(spark: object, llm_model_config: LLMModelConfig | None) -> bool:
    """Resolve the serving endpoint from *llm_model_config* and probe its reachability once.

    Reports reachability only. A model that is reachable may still lack structured output, which this does not
    say: use *probe_endpoint_support* when the answer feeds ``add_explanation_column``.

    Raises:
        InvalidParameterError: When *model_name* does not resolve to a Databricks serving endpoint.
    """
    return probe_endpoint_support(spark, llm_model_config) is not EndpointSupport.UNREACHABLE


def _add_explanation_column_ai_query(
    df_with_pattern: DataFrame,
    ctx: ExplanationContext,
    is_ensemble: bool,
    drift_summary: str,
    endpoint_reachable: bool | None = None,
    structured_output: bool = True,
) -> DataFrame:
    """ai_query-path explainer: SQL ``ai_query`` on executors, results pinned once per run.

    The per-group LLM results are materialised (collected and rebuilt as a local DataFrame)
    before being joined onto the scored rows. Left lazy, the join would re-invoke ``ai_query``
    for every downstream action on the scored DataFrame (each ``count``/``display``/write is a
    fresh execution of the lineage), multiplying LLM cost and latency per action. Materialising
    once prevents caller actions from resubmitting the serving inputs; platform retries remain
    outside this function's control. The collected payload is bounded by ``max_groups`` rows,
    each holding three length-capped text fields.
    """
    redact_set = redaction_set(ctx.redact_columns, ctx.feature_metadata)
    anomalous = df_with_pattern.filter(F.col(ctx.severity_col) >= F.lit(ctx.threshold))
    kept_sdf, dropped_groups_count, dropped_rows_count, total_groups, has_visible = _aggregate_groups_spark(
        anomalous,
        pattern_col=ctx.pattern_col,
        contributions_col=ctx.contributions_col,
        basis_contributions_col=ctx.basis_contributions_col,
        severity_col=ctx.severity_col,
        score_std_col=ctx.score_std_col,
        redact_set=redact_set,
        max_groups=ctx.max_groups,
    )
    # No anomalies above threshold → short-circuit to a null struct, no ai_query call.
    if total_groups == 0:
        return df_with_pattern.withColumn(ctx.ai_explanation_col, _build_empty_explanation_column()).drop(
            ctx.pattern_col
        )
    _log_dropped_groups(dropped_groups_count, dropped_rows_count, ctx.max_groups)
    visible = F.from_json(F.col(ctx.pattern_col), _PATTERN_SCHEMA)["evidence"] == F.lit("visible")
    # Unavailable attribution is not redaction. These groups need neither a serving probe nor
    # a completion; keep them within the same ranking and group limit as all other groups.
    result_sdf = _explanations_without_visible_attribution(kept_sdf.filter(~visible), ctx)
    if has_visible:
        # With a precomputed reachability the caller's *structured_output* decides whether the schema is sent; the
        # probe run here finds out for itself.
        if endpoint_reachable is None:
            endpoint = _resolve_ai_query_endpoint((ctx.llm_model_config or LLMModelConfig()).model_name)
            support = _probe_endpoint(df_with_pattern.sparkSession, endpoint)
            endpoint_reachable = support is not EndpointSupport.UNREACHABLE
            structured_output = support is not EndpointSupport.PROMPT_ONLY
        if endpoint_reachable:
            result_sdf = result_sdf.unionByName(
                _call_llm_for_groups_ai_query(
                    kept_sdf.filter(visible), ctx, is_ensemble, drift_summary, structured_output=structured_output
                )
            )
    # Pin the generated responses once, regardless of how many
    # actions the caller takes on the returned DataFrame afterwards.
    result_rows = result_sdf.collect()
    result_local = df_with_pattern.sparkSession.createDataFrame(result_rows, schema=result_sdf.schema)
    return _attach_explanation_struct(df_with_pattern, result_local, ctx)


def add_explanation_column(
    df: DataFrame,
    ctx: ExplanationContext,
    is_ensemble: bool,
    drift_summary: str = "none",
    endpoint_reachable: bool | None = None,
    structured_output: bool = True,
) -> DataFrame:
    """Add the AI explanation column to df using the group-based algorithm.

    Anomalous rows are bucketed by a deterministic pattern key — the sorted top-2 contributing SHAP
    features. Each retained group with visible attribution supplies one input to Spark SQL
    ``ai_query`` against a Databricks Model Serving endpoint. Groups without visible attribution
    receive a deterministic statement of that limit. Every row in a group receives the same
    narrative/business_impact/action, plus the group's size and mean severity. Rows below threshold
    or in groups exceeding ``ctx.max_groups`` receive a null struct.

    Preconditions (caller's responsibility):
      - df has ctx.score_std_col, ctx.severity_col, and ctx.contributions_col.

    Args:
        df: Scored DataFrame to annotate with the explanation column.
        ctx: Explanation inputs (columns, threshold, model, redaction, budget).
        is_ensemble: Whether the scoring model is an ensemble (drives the confidence label).
        drift_summary: Baseline-drift summary string for the prompt, or "none".
        endpoint_reachable: Pre-computed serving-endpoint reachability. When None (default) the
            endpoint is probed here with a single 1-token ai_query call, which also finds out whether the
            model supports structured output.
        structured_output: Whether to send the response schema. Used only with a precomputed
            *endpoint_reachable*; pass False for a model that doesn't support structured output (e.g. Claude
            Sonnet 5.5), as found by *probe_endpoint_support*. Ignored when the endpoint is probed here.

    Raises:
      InvalidParameterError: When *model_name* does not resolve to a Databricks serving endpoint.
    """
    redact_set = redaction_set(ctx.redact_columns, ctx.feature_metadata)
    df_with_pattern = df.withColumn(ctx.pattern_col, pattern_spark_expr(ctx.contributions_col, redact_set))
    return _add_explanation_column_ai_query(
        df_with_pattern,
        ctx,
        is_ensemble,
        drift_summary,
        endpoint_reachable=endpoint_reachable,
        structured_output=structured_output,
    )
