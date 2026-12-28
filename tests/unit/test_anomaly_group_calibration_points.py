"""The attribution gate scores each row on its own group's severity curve, exactly as scoring does."""

import numpy as np
import pytest

from databricks.labs.dqx.anomaly.explainability import AttributionGate, severity_from_scores
from databricks.labs.dqx.errors import InvalidParameterError

GLOBAL_POINTS = [(0.0, 0.0), (95.0, 20.0), (99.0, 21.0), (100.0, 30.0)]
WIDE = [(0.0, 0.0), (95.0, 1.0), (99.0, 10.0), (100.0, 12.0)]
NARROW = [(0.0, 0.0), (95.0, 8.0), (99.0, 9.0), (100.0, 12.0)]
# p95 == p99: no tail width, so severity above p95 follows the remaining knots linearly.
FLAT_TAIL = [(0.0, 0.0), (95.0, 2.0), (99.0, 2.0), (100.0, 4.0)]
# Repeated knots in the body: the first matching bound wins.
REPEATED = [(0.0, 1.0), (95.0, 1.0), (99.0, 3.0), (100.0, 6.0)]
GROUP_POINTS = {"wide": WIDE, "narrow": NARROW, "flat_tail": FLAT_TAIL, "repeated": REPEATED}
SCORES = np.append(np.linspace(-1.0, 35.0, 361), np.nan)


def grouped_gate(*extra_known: str) -> AttributionGate:
    return AttributionGate.from_calibrations(GROUP_POINTS, GLOBAL_POINTS, known_keys=[*GROUP_POINTS, *extra_known])


def keys_for(key: str, size: int = SCORES.size) -> np.ndarray:
    return np.full(size, key, dtype=object)


def test_ungrouped_gate_uses_global_curve():
    gate = AttributionGate.from_calibrations({}, GLOBAL_POINTS)
    np.testing.assert_array_equal(gate.severity(SCORES), severity_from_scores(SCORES, GLOBAL_POINTS))


@pytest.mark.parametrize("key", list(GROUP_POINTS))
def test_each_row_is_scored_on_its_own_groups_curve(key):
    np.testing.assert_array_equal(
        grouped_gate().severity(SCORES, keys_for(key)), severity_from_scores(SCORES, GROUP_POINTS[key])
    )


def test_a_mixed_batch_matches_each_row_scored_on_its_own():
    rng = np.random.default_rng(7)
    keys = rng.choice(list(GROUP_POINTS), SCORES.size).astype(object)
    expected = [severity_from_scores(np.array([score]), GROUP_POINTS[key])[0] for score, key in zip(SCORES, keys)]
    np.testing.assert_array_equal(grouped_gate().severity(SCORES, keys), expected)


def test_a_score_only_another_groups_curve_flags_is_not_admitted():
    """9.45 is past p99.5 for the narrow group but ordinary for the wide one, so only the narrow row reaches it."""
    severity = grouped_gate().severity(np.array([9.45, 9.45]), np.array(["narrow", "wide"], dtype=object))
    assert severity[0] > 99.5
    assert severity[1] < 99.5


def test_a_known_group_without_a_curve_uses_the_global_curve():
    np.testing.assert_array_equal(
        grouped_gate("small").severity(SCORES, keys_for("small")), severity_from_scores(SCORES, GLOBAL_POINTS)
    )


def test_an_unseen_group_is_never_admitted():
    severity = grouped_gate().severity(np.array([0.0, 35.0]), keys_for("new", 2))
    assert np.isnan(severity).all()


def test_a_calibrated_group_missing_from_the_known_groups_is_unseen():
    """Scoring nulls a row whose key is not a known group, even one with a curve, so the gate skips it too."""
    gate = AttributionGate.from_calibrations(GROUP_POINTS, GLOBAL_POINTS, known_keys=["wide"])
    severity = gate.severity(np.array([9.45, 9.45]), np.array(["narrow", "wide"], dtype=object))
    assert np.isnan(severity[0])
    assert severity[1] == severity_from_scores(np.array([9.45]), GROUP_POINTS["wide"])[0]


def test_without_recorded_groups_no_key_is_unseen():
    """Scoring treats nothing as unseen when no known groups were recorded, so neither does the gate."""
    gate = AttributionGate.from_calibrations(GROUP_POINTS, GLOBAL_POINTS)
    scores = np.array([9.45, 25.0])
    expected = [
        severity_from_scores(scores[:1], GROUP_POINTS["narrow"])[0],
        severity_from_scores(scores[1:], GLOBAL_POINTS)[0],
    ]
    np.testing.assert_array_equal(gate.severity(scores, np.array(["narrow", "new"], dtype=object)), expected)


def test_a_partial_group_curve_takes_missing_bounds_from_the_global_curve():
    gate = AttributionGate.from_calibrations({"partial": [(95.0, 1.0)]}, GLOBAL_POINTS, known_keys=["partial"])
    mixed = [(0.0, 0.0), (95.0, 1.0), (99.0, 21.0), (100.0, 30.0)]
    np.testing.assert_array_equal(gate.severity(SCORES, keys_for("partial")), severity_from_scores(SCORES, mixed))


def test_a_percentile_the_global_curve_lacks_is_ignored():
    """Spark severity reads group bounds only at the global percentiles, so the gate does too."""
    gate = AttributionGate.from_calibrations(
        {"extra": [*GROUP_POINTS["wide"], (50.0, 0.5)]}, GLOBAL_POINTS, known_keys=["extra"]
    )
    np.testing.assert_array_equal(
        gate.severity(SCORES, keys_for("extra")), severity_from_scores(SCORES, GROUP_POINTS["wide"])
    )


def test_a_grouped_gate_requires_one_key_per_row():
    gate = grouped_gate()
    with pytest.raises(InvalidParameterError):
        gate.severity(SCORES)
    with pytest.raises(InvalidParameterError):
        gate.severity(SCORES, keys_for("wide", 1))


def test_only_a_grouped_gate_asks_the_scorer_for_the_key_column():
    assert AttributionGate.from_calibrations({}, GLOBAL_POINTS).key_column("key") is None
    assert grouped_gate().key_column("key") == "key"
    with pytest.raises(InvalidParameterError):
        grouped_gate().key_column(None)


def test_a_gates_curves_cannot_be_changed_in_place():
    """Its curves must keep matching the Spark lookup built from the same calibrations."""
    gate = grouped_gate("small")
    for array in (gate.knots, gate.curve_rows, gate.seen):
        with pytest.raises(ValueError):
            array[0] = array[1]


def test_the_global_curve_is_available_alongside_the_group_curves():
    np.testing.assert_array_equal(grouped_gate().global_severity(SCORES), severity_from_scores(SCORES, GLOBAL_POINTS))


@pytest.mark.parametrize(
    "points, expected",
    [
        ([(0.0, 0.0), (90.0, 1.0), (95.0, 1.0), (99.0, 2.0), (100.0, 3.0)], 90.0),
        ([(0.0, 1.0), (95.0, 1.0), (99.0, 1.0), (100.0, 1.0)], 0.0),
        ([(0.0, 0.0), (90.0, 1.0), (95.0, 1.0)], 90.0),
    ],
)
def test_equal_score_knots_use_first_matching_bound(points, expected):
    assert severity_from_scores(np.array([1.0]), points)[0] == expected


def test_degenerate_tail_uses_remaining_knots_above_anchor():
    points = [(0.0, 0.0), (95.0, 1.0), (99.0, 1.0), (100.0, 2.0)]
    np.testing.assert_allclose(severity_from_scores(np.array([1.0, 1.5, 3.0]), points), [95.0, 99.5, 100.0])
