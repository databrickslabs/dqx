"""Public explanation-contract regressions with real Spark and a substituted serving boundary.

Only the third-party ai_query expression is replaced. Prompt construction, response parsing,
materialization and the join back to caller rows execute normally, without paid endpoint calls.
"""

from collections import Counter
import json
import re

import numpy as np
import pytest
from pyspark.sql import SparkSession, functions as F

from databricks.labs.dqx.anomaly.anomaly_llm_explainer import (
    ExplanationContext,
    add_explanation_column,
    redaction_set,
)
from databricks.labs.dqx.anomaly.drift import DriftResult, format_drift_summary
from databricks.labs.dqx.anomaly.explainability import format_basis_contributions
from databricks.labs.dqx.anomaly.feature_naming import AttributionKeys
from databricks.labs.dqx.anomaly.transformers import SparkFeatureMetadata


@pytest.mark.parametrize("metadata_mode", ["grouped_temporal", "grouped", "ungrouped", "absent"])
@pytest.mark.parametrize("explanation_serving_boundary", ["context_echo"], indirect=True)
def test_public_explanation_delivers_labels_context_and_response_schema(
    spark: SparkSession, explanation_serving_boundary: list[str], metadata_mode: str
) -> None:
    """Inspect the real serving request and published result, with no private helper calls."""
    grouped = metadata_mode in {"grouped_temporal", "grouped"}
    metadata = (
        SparkFeatureMetadata(
            column_infos=[
                {"name": "amount", "category": "numeric"},
                {"name": "country", "category": "categorical"},
            ],
            categorical_frequency_maps={"country": {"US": 0.7}},
            onehot_categories={"country": {"US": "country_US"}},
            engineered_feature_names=["amount", "amount_rel_baseline", "country_US", "country_freq"],
            baseline_by=["region", "product"] if grouped else [],
            baseline_over_time="event_ts" if metadata_mode == "grouped_temporal" else "",
        )
        if metadata_mode != "absent"
        else None
    )
    contributions = {"amount": 40.0, "amount_rel_baseline": 30.0, "country_US": 20.0, "country_freq": 10.0}
    source = spark.createDataFrame(
        [(1, 99.0, contributions, 0.0)] * 2 + [(2, 50.0, contributions, 0.0)],
        "row_id int, severity double, contributions map<string,double>, score_std double",
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        threshold=95.0,
        model_name="catalog.schema.model",
        feature_metadata=metadata,
    )

    result = add_explanation_column(source, context, is_ensemble=False, endpoint_reachable=True)
    rows = result.collect()

    expected_labels = [
        "amount (40%)",
        "amount vs its group baseline (30%)" if grouped else "amount_rel_baseline (30%)",
        "country = US (20%)" if metadata else "country_US (20%)",
        "country frequency (10%)" if metadata else "country_freq (10%)",
    ]
    assert len(rows) == 3
    assert Counter(
        json.dumps(row.asDict(recursive=True), sort_keys=True) for row in result.select(*source.columns).collect()
    ) == Counter(json.dumps(row.asDict(recursive=True), sort_keys=True) for row in source.collect())
    assert result.select(*source.columns).schema == source.schema
    for row in rows:
        explanation = row.explanation
        if row.row_id == 2:
            assert explanation is None
            continue
        assert explanation.narrative == ", ".join(expected_labels)
        assert explanation.top_drivers == explanation.narrative
        assert explanation.business_impact == ("region, product" if grouped else "none")
        assert explanation.action == ("event_ts" if metadata_mode == "grouped_temporal" else "none")
        assert explanation.group_size == 2

    assert len(explanation_serving_boundary) == 1  # SQL construction, not endpoint invocation count.
    query = explanation_serving_boundary[0]
    response_format = re.search(r"responseFormat\s*=>\s*('(?:\\.|[^'\\])*')", query)
    assert response_format is not None
    # Let Spark interpret the actual SQL string literal, including its escaping.
    schema_json = spark.range(1).select(F.expr(response_format.group(1)).alias("response_format")).first()
    assert schema_json is not None
    response = json.loads(schema_json.response_format)
    assert response["type"] == "json_schema"
    assert response["json_schema"]["strict"] is True
    schema = response["json_schema"]["schema"]
    assert schema["type"] == "object"
    assert schema["additionalProperties"] is False
    assert set(schema["required"]) == {"narrative", "business_impact", "action"}
    assert schema["properties"] == {
        "narrative": {"type": "string"},
        "business_impact": {"type": "string"},
        "action": {"type": "string"},
    }


@pytest.mark.parametrize("redact_all", [False, True])
def test_explanation_redaction_covers_complete_prompt(
    spark: SparkSession,
    explanation_serving_boundary: list[str],
    private_explanation_metadata: SparkFeatureMetadata,
    redact_all: bool,
) -> None:
    metadata = private_explanation_metadata
    redacted: tuple[str, ...] = ("secret_value", "private_group", "private_time")
    if redact_all:
        redacted += ("visible_metric", "visible_group")
    ctx = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        basis_contributions_col="basis",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
        redact_columns=redacted,
        feature_metadata=metadata,
    )
    source = spark.createDataFrame(
        [
            (
                99.0,
                {"secret_value": 80.0, "visible_metric": 20.0},
                {"secret_value = PRIVATE_CATEGORY": 100.0, "visible_metric vs its group baseline": 100.0},
                0.0,
            )
        ],
        "severity double, contributions map<string,double>, basis map<string,double>, score_std double",
    )
    drift = DriftResult(
        drift_detected=True,
        drift_score=4.0,
        drifted_columns=["secret_alias", "secret_value_freq", "secret_value_is_null", "visible_metric"],
        column_scores={name: 4.0 for name in metadata.engineered_feature_names},
        recommendation="",
    )

    result = add_explanation_column(
        source,
        ctx,
        is_ensemble=False,
        drift_summary=format_drift_summary(drift, redaction_set(redacted, metadata)),
        endpoint_reachable=True,
    )
    explanation = result.collect()[0]["explanation"]

    if redact_all:
        assert explanation["business_impact"] is None
        assert "No contributing metrics can be shown" in explanation["narrative"]
        assert "visible_metric" not in explanation["top_drivers"]
        assert explanation["evidence_scope"] == "limited"
    else:
        assert explanation["business_impact"] == "safe", "a redacted name or category reached the complete prompt"
        assert "temporal_baseline: withheld" in explanation["action"]
        assert explanation["action"].startswith("withheld, visible_group")
        assert "drift detected: visible_metric=4.00" in explanation["action"]
        assert "visible_metric" in explanation["top_drivers"]
    assert result.select(*source.columns).collect() == source.collect()
    assert len(explanation_serving_boundary) == (0 if redact_all else 1)


@pytest.mark.parametrize("redact_all", [False, True])
@pytest.mark.parametrize("explanation_serving_boundary", ["basis_redaction"], indirect=True)
def test_colliding_basis_labels_are_redacted_from_the_actual_prompt(spark, explanation_serving_boundary, redact_all):
    private_source = "x vs its group baseline"
    metadata = SparkFeatureMetadata(
        column_infos=[
            {"name": "x", "category": "numeric"},
            {"name": private_source, "category": "boolean"},
            {"name": "secret_value", "category": "categorical"},
        ],
        categorical_frequency_maps={},
        onehot_categories={"secret_value": {"PRIVATE_CATEGORY": "secret_alias"}},
        engineered_feature_names=[
            "x",
            "x_rel_baseline",
            f"{private_source}_bool",
            f"{private_source}_is_null",
            "secret_alias",
            "secret_value_is_null",
        ],
        baseline_by=["group"],
    )
    keys = AttributionKeys.from_metadata(metadata)
    basis = format_basis_contributions(np.ones((1, 6)), keys.blocks, keys.labels, np.array([True]), 1)[0]
    contributions = {"x": 40.0, private_source: 40.0, "secret_value": 20.0}
    source = spark.createDataFrame(
        [(99.0, contributions, basis, 0.0)] * 2,
        "severity double, contributions map<string,double>, basis map<string,double>, score_std double",
    )
    redacted = (private_source, "secret_value", "x") if redact_all else (private_source, "secret_value")
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        basis_contributions_col="basis",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
        redact_columns=redacted,
        feature_metadata=metadata,
    )

    result = add_explanation_column(source, context, is_ensemble=False, endpoint_reachable=True)
    rows = result.collect()

    assert len(rows) == 2
    assert result.select(*source.columns).collect() == source.collect()
    for row in rows:
        explanation = row["explanation"]
        if redact_all:
            assert "No contributing metrics can be shown" in explanation["narrative"]
            assert explanation["business_impact"] is None
        else:
            assert (
                explanation["business_impact"] == "safe"
            ), "the complete prompt leaked evidence or lost the visible basis"
            assert explanation["top_features"] == "x"
        assert "PRIVATE_CATEGORY" not in json.dumps(explanation.asDict(recursive=True))
    assert len(explanation_serving_boundary) == (0 if redact_all else 1)


def test_explanation_preserves_response_named_columns_and_duplicate_rows(
    spark: SparkSession, explanation_serving_boundary: list[str]
) -> None:
    response_names = [
        "narrative",
        "business_impact",
        "top_features",
        "top_drivers",
        "action",
        "group_size",
        "group_avg_severity",
        "__disclosure",
        "__prompt",
        "__raw_response",
        "__parsed",
    ]
    source = spark.createDataFrame(
        [(1, 99.0, {"metric": 100.0}, 0.0), (1, 99.0, {"metric": 100.0}, 0.0), (2, 50.0, {"metric": 100.0}, 0.0)],
        "row_id int, severity double, contributions map<string,double>, score_std double",
    )
    for name in response_names:
        source = source.withColumn(name, F.lit(f"original {name}"))
    ctx = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation_owned",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
    )

    result = add_explanation_column(source, ctx, is_ensemble=False, endpoint_reachable=True)
    first = result.collect()
    second = result.collect()

    assert Counter(json.dumps(row.asDict(recursive=True), sort_keys=True) for row in first) == Counter(
        json.dumps(row.asDict(recursive=True), sort_keys=True) for row in second
    )
    assert result.columns == [*source.columns, "explanation_owned"]
    assert sorted(result.select(*source.columns).collect()) == sorted(source.collect())
    assert len(first) == 3
    for row in first:
        explanation = row["explanation_owned"]
        if row["row_id"] == 2:
            assert explanation is None
        else:
            assert explanation["group_size"] == 2
            assert explanation["business_impact"] == "safe"
        assert all(row[name] == f"original {name}" for name in response_names)
    assert len(explanation_serving_boundary) == 1


@pytest.mark.parametrize(
    "explanation_serving_boundary",
    ["string", "fenced", "prose_wrapped", "envelope", "malformed", "null", "error", "controls"],
    indirect=True,
)
def test_serving_response_shapes_and_failures_preserve_rows(spark, explanation_serving_boundary, request):
    """Real Spark parses each supported response shape and safely handles failed completions."""
    kind = request.node.callspec.params["explanation_serving_boundary"]
    source = spark.createDataFrame(
        [(1, 99.0, {"metric": 100.0}, 0.0), (1, 99.0, {"metric": 100.0}, 0.0), (2, 50.0, {"metric": 100.0}, 0.0)],
        "row_id int, severity double, contributions map<string,double>, score_std double",
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
    )
    result = add_explanation_column(source, context, is_ensemble=False, endpoint_reachable=True)
    rows = result.collect()
    assert len(rows) == 3
    assert sorted(result.select(*source.columns).collect()) == sorted(source.collect())
    for row in rows:
        explanation = row["explanation"]
        if row.row_id == 2 or kind in {"malformed", "null", "error"}:
            assert explanation is None
        else:
            assert explanation is not None
            assert explanation["group_size"] == 2
            assert explanation["top_features"] == "metric"
            for field in ("narrative", "business_impact", "action"):
                value = explanation[field]
                assert value and len(value) <= 500
                assert all(ord(character) >= 32 and ord(character) != 127 for character in value)
    assert len(explanation_serving_boundary) == 1  # SQL expression construction, not endpoint invocation count.


@pytest.mark.parametrize("explanation_serving_boundary", ["string"], indirect=True)
@pytest.mark.parametrize(
    "structured_output, expect_schema", [(True, True), (False, False)], ids=["schema", "prompt_only"]
)
def test_precomputed_reachability_sends_the_schema_only_when_asked_to(
    spark, explanation_serving_boundary, structured_output, expect_schema
):
    """A caller that probed up front can say its model has no structured output, so no schema is requested."""
    source = spark.createDataFrame(
        [(1, 99.0, {"metric": 100.0}, 0.0), (1, 99.0, {"metric": 100.0}, 0.0)],
        "row_id int, severity double, contributions map<string,double>, score_std double",
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
    )
    result = add_explanation_column(
        source, context, is_ensemble=False, endpoint_reachable=True, structured_output=structured_output
    )
    assert all(row["explanation"] is not None for row in result.collect())
    assert len(explanation_serving_boundary) == 1
    assert ("responseFormat" in explanation_serving_boundary[0]) is expect_schema


def test_explanation_budget_keeps_largest_group_and_preserves_dropped_rows(spark, explanation_serving_boundary):
    source = spark.createDataFrame(
        [(1, 99.0, {"first": 100.0}, 0.0), (2, 99.0, {"first": 100.0}, 0.0), (3, 99.0, {"second": 100.0}, 0.0)],
        "row_id int, severity double, contributions map<string,double>, score_std double",
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
        max_groups=1,
    )
    result = add_explanation_column(source, context, is_ensemble=False, endpoint_reachable=True)
    rows = {row.row_id: row for row in result.collect()}
    assert set(rows) == {1, 2, 3}
    assert rows[1]["explanation"]["group_size"] == 2
    assert rows[1]["explanation"] == rows[2]["explanation"]
    assert rows[3]["explanation"] is None
    assert sorted(result.select(*source.columns).collect()) == sorted(source.collect())
    assert len(explanation_serving_boundary) == 1


@pytest.mark.parametrize("explanation_serving_boundary", ["basis_echo"], indirect=True)
def test_basis_prompt_labels_shortlist_as_partial_per_column(spark, explanation_serving_boundary):
    """The real prompt preserves stored basis shares when a global shortlist omits entries."""
    basis = {f"metric_{index}": 45.0 for index in range(1, 6)}
    basis.update({f"metric_{index} baseline": 35.0 for index in range(1, 6)})
    basis.update({f"metric_{index} time": 20.0 for index in range(1, 6)})
    source = spark.createDataFrame(
        [(1, 99.0, {"metric_1": 100.0}, basis, 0.0)],
        "row_id int, severity double, contributions map<string,double>, basis map<string,double>, score_std double",
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        basis_contributions_col="basis",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
    )

    rows = add_explanation_column(source, context, is_ensemble=False, endpoint_reachable=True).collect()

    assert len(rows) == 1
    assert rows[0].explanation.business_impact == "prompt contract ok"
    assert rows[0].explanation.action == "metric and column qualifications ok"
    assert rows[0].explanation.narrative == (
        "metric_1 (45%), metric_2 (45%), metric_3 (45%), metric_4 (45%), metric_5 (45%), "
        "metric_1 baseline (35%), metric_2 baseline (35%), metric_3 baseline (35%), "
        "metric_4 baseline (35%), metric_5 baseline (35%), metric_1 time (20%), metric_2 time (20%)"
    )
    assert len(explanation_serving_boundary) == 1


@pytest.mark.parametrize(
    "withheld,visible,expected_scope",
    [
        (0.0, 100.0, "complete"),
        (50.0, 50.0, "partial"),
        (50.01, 49.99, "limited"),
        (100.0, 0.0, "limited"),
        (0.0, 0.0, "complete"),
    ],
    ids=["none", "exactly_half", "over_half", "all", "no_evidence"],
)
@pytest.mark.parametrize("explanation_serving_boundary", ["string"], indirect=True)
def test_explanation_publishes_actual_evidence_disclosure(
    spark, explanation_serving_boundary, withheld: float, visible: float, expected_scope: str
) -> None:
    """The public result carries Spark's computed disclosure band and its matching narrative limit."""
    source = spark.createDataFrame(
        [(1, 99.0, {"secret_metric": withheld, "visible_metric": visible}, 0.0)],
        "row_id int, severity double, contributions map<string,double>, score_std double",
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
        redact_columns=("secret_metric",),
    )
    result = add_explanation_column(source, context, is_ensemble=False, endpoint_reachable=True)
    rows = result.collect()
    assert len(rows) == 1
    explanation = rows[0]["explanation"]
    assert explanation is not None and explanation["evidence_scope"] == expected_scope
    assert "secret_metric" not in explanation["top_features"]
    assert "secret_metric" not in explanation["top_drivers"]
    narrative = explanation["narrative"]
    if expected_scope == "complete":
        assert "could not be disclosed" not in narrative
    else:
        assert narrative.count("could not be disclosed") == 1
        assert (
            "Most of the contributing evidence" if expected_scope == "limited" else "Some contributing evidence"
        ) in narrative
    assert result.select(*source.columns).collect() == source.collect()
    assert len(explanation_serving_boundary) == (1 if visible > 0 else 0)


@pytest.mark.parametrize("contributions", [None, {}, {"metric": None}, {"metric": 0.0}])
@pytest.mark.parametrize("explanation_serving_boundary", ["false_redaction"], indirect=True)
@pytest.mark.usefixtures("forbid_endpoint_probe")
def test_missing_attribution_is_explained_without_serving(spark, explanation_serving_boundary, contributions):
    source = spark.createDataFrame(
        [(1, 99.0, contributions, 0.0), (1, 99.0, contributions, 0.0), (2, 50.0, contributions, 0.0)],
        "row_id int, severity double, contributions map<string,double>, score_std double",
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
    )
    result = add_explanation_column(source, context, is_ensemble=False)
    rows = result.collect()
    assert len(rows) == 3
    assert Counter(row.row_id for row in rows) == Counter({1: 2, 2: 1})
    for row in rows:
        explanation = row.explanation
        if row.row_id == 2:
            assert explanation is None
            continue
        assert explanation.group_size == 2
        assert explanation.evidence_scope == "complete"
        assert "Feature attribution is unavailable" in explanation.narrative
        assert "disclos" not in explanation.narrative
        assert explanation.business_impact is None
    assert not explanation_serving_boundary
    assert Counter(
        json.dumps(row.asDict(recursive=True), sort_keys=True) for row in result.select(*source.columns).collect()
    ) == Counter(json.dumps(row.asDict(recursive=True), sort_keys=True) for row in source.collect())


@pytest.mark.parametrize("explanation_serving_boundary", ["feature_echo"], indirect=True)
def test_pattern_identity_separates_names_and_evidence_states(spark, explanation_serving_boundary):
    source = spark.createDataFrame(
        [
            (1, 99.0, {"a+b": 100.0}, 0.0),
            (2, 99.0, {"a": 60.0, "b": 40.0}, 0.0),
            (3, 99.0, {"unknown": 100.0}, 0.0),
            (4, 99.0, {"a": None}, 0.0),
            (5, 99.0, {"secret": 100.0}, 0.0),
            (5, 99.0, {"secret": 100.0}, 0.0),
        ],
        "row_id int, severity double, contributions map<string,double>, score_std double",
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
        redact_columns=("secret",),
    )
    result = add_explanation_column(source.repartition(2), context, is_ensemble=False, endpoint_reachable=True)
    rows = result.collect()
    assert len(rows) == 6
    assert Counter(row.row_id for row in rows) == Counter({1: 1, 2: 1, 3: 1, 4: 1, 5: 2})
    by_id = {row.row_id: row.explanation for row in rows}
    assert by_id[1].top_features == by_id[2].top_features == "a+b"
    assert by_id[1].group_size == by_id[2].group_size == 1
    assert by_id[1].narrative == "a+b (100%)"
    assert by_id[2].narrative == "a (60%), b (40%)"
    assert by_id[3].group_size == by_id[4].group_size == 1
    assert by_id[3].narrative == "unknown (100%)"
    assert by_id[4].evidence_scope == "complete"
    assert "unavailable" in by_id[4].narrative
    assert by_id[5].group_size == 2
    assert by_id[5].evidence_scope == "limited"
    assert "could not be disclosed" in by_id[5].narrative
    assert "unavailable" not in by_id[5].narrative
    assert result.columns == [*source.columns, "explanation"]
    assert len(explanation_serving_boundary) == 1  # Expression construction, not endpoint request count.


@pytest.mark.parametrize("partitions", [1, 3])
@pytest.mark.parametrize("explanation_serving_boundary", ["feature_echo"], indirect=True)
def test_tied_contributors_have_stable_patterns_and_prompt_order(spark, explanation_serving_boundary, partitions):
    source = (
        spark.range(2)
        .select(
            "id",
            F.lit(99.0).alias("severity"),
            F.lit(0.0).alias("score_std"),
            F.when(
                F.col("id") == 0,
                F.create_map(F.lit("z"), F.lit(10.0), F.lit("a"), F.lit(10.0), F.lit("b"), F.lit(10.0)),
            )
            .otherwise(F.create_map(F.lit("b"), F.lit(10.0), F.lit("a"), F.lit(10.0), F.lit("z"), F.lit(10.0)))
            .alias("contributions"),
        )
        .repartition(partitions)
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
    )
    rows = add_explanation_column(source, context, is_ensemble=False, endpoint_reachable=True).collect()
    assert len(rows) == 2
    assert rows[0].explanation == rows[1].explanation
    assert rows[0].explanation.group_size == 2
    assert rows[0].explanation.top_features == "a+b"
    assert rows[0].explanation.narrative == "a (33%), b (33%), z (33%)"
    assert len(explanation_serving_boundary) == 1


@pytest.mark.parametrize("explanation_serving_boundary", ["string"], indirect=True)
@pytest.mark.usefixtures("forbid_endpoint_probe")
def test_unavailable_evidence_obeys_group_budget_without_spending_live_calls(spark, explanation_serving_boundary):
    source = spark.createDataFrame(
        [(1, 99.0, None, 0.0), (2, 99.0, None, 0.0), (3, 99.0, {"metric": 100.0}, 0.0)],
        "row_id int, severity double, contributions map<string,double>, score_std double",
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
        max_groups=1,
    )
    rows = {row.row_id: row for row in add_explanation_column(source, context, is_ensemble=False).collect()}
    assert set(rows) == {1, 2, 3}
    assert rows[1].explanation.group_size == 2
    assert rows[2].explanation == rows[1].explanation
    assert rows[3].explanation is None
    assert not explanation_serving_boundary


@pytest.mark.usefixtures("forbid_endpoint_probe")
def test_endpoint_unavailability_does_not_hide_deterministic_evidence_limits(spark, explanation_serving_boundary):
    source = spark.createDataFrame(
        [(1, 99.0, None, 0.0), (2, 99.0, {"metric": 100.0}, 0.0)],
        "row_id int, severity double, contributions map<string,double>, score_std double",
    )
    context = ExplanationContext(
        severity_col="severity",
        contributions_col="contributions",
        score_std_col="score_std",
        ai_explanation_col="explanation",
        pattern_col="pattern_owned",
        threshold=95.0,
        model_name="catalog.schema.model",
    )
    rows = {
        row.row_id: row
        for row in add_explanation_column(source, context, is_ensemble=False, endpoint_reachable=False).collect()
    }
    assert set(rows) == {1, 2}
    assert "Feature attribution is unavailable" in rows[1].explanation.narrative
    assert rows[2].explanation is None
    assert not explanation_serving_boundary
