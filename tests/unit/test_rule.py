"""Unit tests for rule fingerprinting, replacement, expansion, and serialization alignment."""

from collections.abc import Iterator
from enum import Enum
import json
import re

import pytest

from databricks.labs.dqx.check_funcs import is_not_null, is_not_null_and_not_empty, is_unique
from databricks.labs.dqx.errors import InvalidCheckError
from databricks.labs.dqx.rule import DQDatasetRule, DQRowRule
from databricks.labs.dqx.rule_fingerprint import (
    compute_rule_fingerprint,
    compute_rule_set_fingerprint,
    compute_rule_set_fingerprint_by_metadata,
)


def _hex_sha256_pattern() -> re.Pattern[str]:
    return re.compile(r"^[a-f0-9]{64}$")


def test_compute_rule_fingerprint_same_rule_same_fingerprint():
    """Same rule definition produces the same fingerprint (determinism)."""
    check = {
        "name": "id_not_null",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
    }
    fp1 = compute_rule_fingerprint(check)
    fp2 = compute_rule_fingerprint(check)
    assert fp1 == fp2
    assert _hex_sha256_pattern().match(fp1)


def test_compute_rule_fingerprint_set_arguments_order_independent():
    """Set arguments with mixed nested values produce the same fingerprint in any iteration order."""

    class NestedValue(Enum):
        DICT = {"nested": [1, "1"]}

    class IterationOrderedSet(set[object]):
        def __init__(self, values: list[object]) -> None:
            super().__init__(values)
            self.iteration_order = values

        def __iter__(self) -> Iterator[object]:
            return iter(self.iteration_order)

    values = [NestedValue.DICT, 1, "1", ("pair", 2), frozenset({3, "3"})]
    check = {"check": {"function": "is_in_list", "arguments": {"allowed": IterationOrderedSet(values)}}}
    reversed_check = {
        "check": {"function": "is_in_list", "arguments": {"allowed": IterationOrderedSet(list(reversed(values)))}}
    }
    plain_set_check = {"check": {"function": "is_in_list", "arguments": {"allowed": set(values)}}}

    fingerprint = compute_rule_fingerprint(check)
    assert fingerprint == compute_rule_fingerprint(reversed_check)
    # The custom subclass canonicalizes to the same fingerprint as a plain set of the same values.
    assert fingerprint == compute_rule_fingerprint(plain_set_check)

    # A set with different values must produce a different fingerprint (sort does not collapse distinct inputs).
    different_check = {"check": {"function": "is_in_list", "arguments": {"allowed": {1, "1", ("pair", 2)}}}}
    assert compute_rule_fingerprint(different_check) != fingerprint


def test_compute_rule_set_fingerprint_by_metadata_same_set_same_fingerprint():
    """Same rule set produces the same rule_set_fingerprint (determinism)."""
    checks = [
        {"name": "a", "criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "id"}}},
        {"name": "b", "criticality": "warn", "check": {"function": "is_not_null", "arguments": {"column": "name"}}},
    ]
    assert compute_rule_set_fingerprint_by_metadata(checks) == compute_rule_set_fingerprint_by_metadata(checks)


def test_compute_rule_set_fingerprint_by_metadata_for_each_column_deterministic():
    """for_each_column is included in fingerprint; same compact check yields same rule_set_fingerprint."""
    checks = [
        {
            "name": "rule_fec_test",
            "criticality": "warn",
            "check": {
                "function": "is_not_null",
                "arguments": {},
                "for_each_column": ["x", "y"],
            },
        },
    ]
    assert compute_rule_set_fingerprint_by_metadata(checks) == compute_rule_set_fingerprint_by_metadata(checks)


def test_compute_rule_set_fingerprint_by_metadata_order_independent():
    """Rule set fingerprint is order-independent: same rules in different order give same hash."""
    rule_check_first = {
        "name": "rule_first",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "pk"}},
    }
    rule_check_second = {
        "name": "rule_second",
        "criticality": "warn",
        "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "label"}},
    }
    fp_ab = compute_rule_set_fingerprint_by_metadata([rule_check_first, rule_check_second])
    fp_ba = compute_rule_set_fingerprint_by_metadata([rule_check_second, rule_check_first])
    assert fp_ab == fp_ba


def test_dq_rule_rule_fingerprint_equals_compute_rule_fingerprint_of_to_dict():
    """DQRule.rule_fingerprint returns the same hash as compute_rule_fingerprint(rule.to_dict())."""
    rule = DQRowRule(name="id_not_null", criticality="error", check_func=is_not_null, column="id")
    assert rule.rule_fingerprint == compute_rule_fingerprint(rule.to_dict())


def test_compute_rule_fingerprint_includes_for_each_column():
    """for_each_column is included in the fingerprint; different column sets yield different fingerprints."""
    compact_ab = [
        {"criticality": "error", "check": {"function": "is_not_null", "for_each_column": ["a", "b"], "arguments": {}}},
    ]
    compact_ac = [
        {"criticality": "error", "check": {"function": "is_not_null", "for_each_column": ["a", "c"], "arguments": {}}},
    ]
    assert compute_rule_set_fingerprint_by_metadata(compact_ab) != compute_rule_set_fingerprint_by_metadata(compact_ac)


def test_compute_rule_fingerprint_empty_for_each_column_same_as_none():
    """Empty for_each_column list and None both produce the same fingerprint.

    The normalization `sorted(fec) if fec else None` treats [] and None identically
    (both are falsy), so they are canonicalized to None before hashing.
    """
    check_empty_list = {
        "criticality": "error",
        "check": {"function": "is_not_null", "for_each_column": [], "arguments": {"column": "id"}},
    }
    check_none = {
        "criticality": "error",
        "check": {"function": "is_not_null", "for_each_column": None, "arguments": {"column": "id"}},
    }
    check_absent = {
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
    }
    fp_empty = compute_rule_fingerprint(check_empty_list)
    fp_none = compute_rule_fingerprint(check_none)
    fp_absent = compute_rule_fingerprint(check_absent)
    assert fp_empty == fp_none == fp_absent


def test_compute_rule_fingerprint_missing_criticality_same_as_explicit_error():
    """A rule with no criticality key hashes the same as one with criticality='error'.

    check_dict.get('criticality', 'error') returns the default only when the key
    is absent, so missing and explicit 'error' are indistinguishable in the hash.
    """
    check_missing = {"check": {"function": "is_not_null", "arguments": {"column": "id"}}}
    check_explicit = {"criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "id"}}}
    assert compute_rule_fingerprint(check_missing) == compute_rule_fingerprint(check_explicit)


def test_compute_rule_fingerprint_for_each_column_order_independent():
    """for_each_column column order does not affect the fingerprint (columns are sorted)."""
    check_ab = {
        "criticality": "error",
        "check": {"function": "is_not_null", "for_each_column": ["a", "b"], "arguments": {}},
    }
    check_ba = {
        "criticality": "error",
        "check": {"function": "is_not_null", "for_each_column": ["b", "a"], "arguments": {}},
    }
    assert compute_rule_fingerprint(check_ab) == compute_rule_fingerprint(check_ba)


def _id_not_null_check(**extra: object) -> dict:
    return {
        "name": "id_not_null",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        **extra,
    }


def test_compute_rule_fingerprint_user_metadata_value_change():
    """Changing only a user_metadata value changes the fingerprint (issue #1476)."""
    fp_before = compute_rule_fingerprint(_id_not_null_check(user_metadata={"threshold_pct": "50"}))
    fp_after = compute_rule_fingerprint(_id_not_null_check(user_metadata={"threshold_pct": "10"}))
    assert fp_before != fp_after


def test_compute_rule_fingerprint_user_metadata_key_order_independent():
    """user_metadata key order does not affect the fingerprint, including nested keys and non-ASCII text."""
    fp_ab = compute_rule_fingerprint(_id_not_null_check(user_metadata={"a": "1", "b": "2"}))
    fp_ba = compute_rule_fingerprint(_id_not_null_check(user_metadata={"b": "2", "a": "1"}))
    assert fp_ab == fp_ba

    nested = {"owner": {"name": "José Müller", "team": "数据质量"}, "note": "größer als 5 €"}
    nested_reordered = {"note": "größer als 5 €", "owner": {"team": "数据质量", "name": "José Müller"}}
    fp_nested = compute_rule_fingerprint(_id_not_null_check(user_metadata=nested))
    assert fp_nested == compute_rule_fingerprint(_id_not_null_check(user_metadata=nested_reordered))
    # A change inside the nested non-ASCII value still produces a new fingerprint.
    changed = {**nested, "owner": {"name": "José Müller", "team": "数据工程"}}
    assert fp_nested != compute_rule_fingerprint(_id_not_null_check(user_metadata=changed))


def test_compute_rule_fingerprint_user_metadata_non_string_keys():
    """Nested user_metadata with mixed key types hashes, and matches its JSON round trip as stored in Delta or Lakebase."""
    metadata = {"owner": {1: "a", "b": "c"}, "levels": [{2: "x", 10: "y"}], "flags": {True: "on", None: "unset"}}
    fingerprint = compute_rule_fingerprint(_id_not_null_check(user_metadata=metadata))
    round_tripped = json.loads(json.dumps(metadata))
    assert fingerprint == compute_rule_fingerprint(_id_not_null_check(user_metadata=round_tripped))


def test_compute_rule_fingerprint_empty_user_metadata_same_as_none():
    """Absent, None, and empty user_metadata all keep the fingerprint of a rule without metadata."""
    fp_absent = compute_rule_fingerprint(_id_not_null_check())
    fp_none = compute_rule_fingerprint(_id_not_null_check(user_metadata=None))
    fp_empty = compute_rule_fingerprint(_id_not_null_check(user_metadata={}))
    assert fp_absent == fp_none == fp_empty


def test_dq_rule_fingerprint_includes_user_metadata():
    """DQRule.rule_fingerprint and the rule set fingerprint change when only user_metadata changes."""
    rule_v1 = DQRowRule(check_func=is_not_null, column="id", user_metadata={"threshold_pct": "50"})
    rule_v2 = DQRowRule(check_func=is_not_null, column="id", user_metadata={"threshold_pct": "10"})
    assert rule_v1.rule_fingerprint != rule_v2.rule_fingerprint
    assert compute_rule_set_fingerprint([rule_v1]) != compute_rule_set_fingerprint([rule_v2])


def test_compute_rule_set_fingerprint_by_metadata_user_metadata_only_change_new_fingerprint():
    """Changing only user_metadata across the rule set changes the set fingerprint."""
    checks_v1 = [
        {
            "name": "a_not_null",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "a"}},
            "user_metadata": {"version": "1"},
        },
        {
            "name": "b_not_empty",
            "criticality": "warn",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "b"}},
            "user_metadata": {"owner": "alice"},
        },
    ]
    checks_v2 = [
        {
            "name": "a_not_null",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "a"}},
            "user_metadata": {"version": "2", "owner": "bob"},
        },
        {
            "name": "b_not_empty",
            "criticality": "warn",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "b"}},
        },
    ]
    assert compute_rule_set_fingerprint_by_metadata(checks_v1) != compute_rule_set_fingerprint_by_metadata(checks_v2)


def test_compute_rule_fingerprint_different_functions_differ():
    """Two rules identical except for their check function produce different fingerprints."""
    check_not_null = {
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
    }
    check_not_empty = {
        "criticality": "error",
        "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "id"}},
    }
    assert compute_rule_fingerprint(check_not_null) != compute_rule_fingerprint(check_not_empty)


def test_compute_rule_fingerprint_different_filters_differ():
    """Two rules identical except for their filter produce different fingerprints."""
    check_no_filter = {
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
    }
    check_with_filter = {
        "criticality": "error",
        "filter": "country = 'PL'",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
    }
    assert compute_rule_fingerprint(check_no_filter) != compute_rule_fingerprint(check_with_filter)


def test_compute_rule_set_fingerprint_deterministic():
    """compute_rule_set_fingerprint on DQRule objects is deterministic."""
    rules = [
        DQRowRule(name="id_not_null", criticality="error", check_func=is_not_null, column="id"),
        DQRowRule(name="name_not_empty", criticality="warn", check_func=is_not_null_and_not_empty, column="name"),
    ]
    fp1 = compute_rule_set_fingerprint(rules)
    fp2 = compute_rule_set_fingerprint(rules)
    assert fp1 == fp2
    assert re.fullmatch(r"[a-f0-9]{64}", fp1)


def test_compute_rule_set_fingerprint_order_independent():
    """compute_rule_set_fingerprint is order-independent for DQRule objects."""
    rule_a = DQRowRule(name="a_not_null", criticality="error", check_func=is_not_null, column="a")
    rule_b = DQRowRule(name="b_not_empty", criticality="warn", check_func=is_not_null_and_not_empty, column="b")
    assert compute_rule_set_fingerprint([rule_a, rule_b]) == compute_rule_set_fingerprint([rule_b, rule_a])


def test_compute_rule_set_fingerprint_different_rules_differ():
    """Different rule sets produce different fingerprints."""
    rules_v1 = [DQRowRule(name="a", criticality="error", check_func=is_not_null, column="a")]
    rules_v2 = [DQRowRule(name="b", criticality="error", check_func=is_not_null, column="b")]
    assert compute_rule_set_fingerprint(rules_v1) != compute_rule_set_fingerprint(rules_v2)


def test_compute_rule_set_fingerprint_matches_metadata_variant():
    """compute_rule_set_fingerprint on DQRule objects matches compute_rule_set_fingerprint_by_metadata
    on the equivalent dict representation."""
    rules = [
        DQRowRule(name="id_not_null", criticality="error", check_func=is_not_null, column="id"),
    ]
    fp_from_rules = compute_rule_set_fingerprint(rules)
    fp_from_metadata = compute_rule_set_fingerprint_by_metadata([r.to_dict() for r in rules])
    assert fp_from_rules == fp_from_metadata


def test_compute_rule_set_fingerprint_empty_list():
    """Empty rule list produces a deterministic fingerprint (hash of empty sorted list)."""
    fingerprint = compute_rule_set_fingerprint([])
    assert re.fullmatch(r"[a-f0-9]{64}", fingerprint)
    assert fingerprint == compute_rule_set_fingerprint([])


def test_compute_rule_fingerprint_none_arguments_same_as_empty():
    """None arguments and empty dict arguments produce the same fingerprint."""
    check_none_args = {
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": None},
    }
    check_empty_args = {
        "criticality": "error",
        "check": {"function": "is_not_null"},
    }
    # Both resolve to None via `check_inner.get("arguments")` when arguments is absent,
    # vs explicitly None — both are falsy-equivalent in the canonical form.
    fp_none = compute_rule_fingerprint(check_none_args)
    fp_empty = compute_rule_fingerprint(check_empty_args)
    assert fp_none == fp_empty


def test_dq_rule_replace_returns_new_instance_with_overrides_and_preserves_other_fields():
    """`replace()` returns a new rule of the same concrete type with overrides applied and other
    fields preserved, leaving the original (frozen) instance untouched."""
    rule = DQRowRule(name="id_not_null", criticality="error", check_func=is_not_null, column="id")

    replaced = rule.replace(criticality="warn")

    assert replaced is not rule
    assert isinstance(replaced, DQRowRule)
    assert replaced.criticality == "warn"  # overridden
    assert replaced.column == "id"  # preserved
    assert replaced.check_func is is_not_null  # preserved
    assert replaced.name == "id_not_null"  # preserved
    assert rule.criticality == "error"  # original is frozen and must be untouched


def test_dq_rule_replace_recomputes_cached_fingerprint_from_updated_fields():
    """`replace()` recomputes `functools.cached_property` state instead of copying it stale.

    `rule_fingerprint` is cached and derived from the rule's fields. After the cache is populated,
    replacing a fingerprint-affecting field must yield the fingerprint of an equivalently-built rule,
    not the stale pre-replace value. A shallow `model_copy(update=...)` would carry over the cached
    hash and fail this assertion."""
    # `name` is part of the fingerprint, so it is held constant across rule/replaced/expected to
    # isolate `column` as the only fingerprint-affecting difference.
    rule = DQRowRule(name="shared", criticality="error", check_func=is_not_null, column="id")
    original_fingerprint = rule.rule_fingerprint  # populate the cached_property before replacing

    replaced = rule.replace(column="other_col")

    expected = DQRowRule(name="shared", criticality="error", check_func=is_not_null, column="other_col")
    assert replaced.rule_fingerprint == expected.rule_fingerprint
    assert replaced.rule_fingerprint != original_fingerprint


def test_dq_rule_replace_reruns_validation():
    """`replace()` rebuilds through the constructor, so validators re-run against the new fields.

    Swapping a dataset-level function onto a row-level rule must raise `InvalidCheckError`; a shallow
    `model_copy(update=...)` would skip validation and silently produce an invalid rule."""
    rule = DQRowRule(name="id_not_null", criticality="error", check_func=is_not_null, column="id")

    with pytest.raises(InvalidCheckError):
        rule.replace(check_func=is_unique)


def test_dq_rule_rejects_unknown_kwarg():
    """Unknown/misspelled kwargs must be rejected, not silently dropped (extra='forbid').

    Regression: the Pydantic migration defaulted to extra='ignore', so a typo like
    'colummn' was accepted and dropped where the pre-migration dataclass raised TypeError.
    """
    with pytest.raises(InvalidCheckError):
        DQRowRule(check_func=is_not_null, column="id", colummn="typo")


@pytest.mark.parametrize(
    "rule, expected",
    [
        (DQRowRule(check_func=is_not_null, column="id", filter="a > 1"), "a > 1"),
        (
            DQDatasetRule(
                check_func=is_unique, columns=["id"], filter="a > 1", check_func_kwargs={"row_filter": "b > 2"}
            ),
            "a > 1",
        ),
        (DQDatasetRule(check_func=is_unique, columns=["id"], check_func_kwargs={"row_filter": "b > 2"}), "b > 2"),
        (DQDatasetRule(check_func=is_unique, columns=["id"], check_func_args=[True, "b > 2"]), "b > 2"),
        (DQRowRule(check_func=is_not_null, column="id"), None),
        (DQDatasetRule(check_func=is_unique, columns=["id"]), None),
        (DQDatasetRule(check_func=is_unique, columns=["id"], check_func_kwargs={"row_filter": 1}), None),
        (DQDatasetRule(check_func=is_unique, columns=["id"], check_func_args=[True, 1]), None),
    ],
)
def test_dq_rule_effective_filter(rule, expected):
    """`effective_filter` returns the rule filter, else a string `row_filter` from kwargs or positional args."""
    assert rule.effective_filter == expected


def test_dq_rule_effective_filter_returns_none_when_args_do_not_bind():
    """`effective_filter` returns None instead of raising when the check args cannot bind to the signature.
    Normal construction fails validation. This test uses `model_construct` to skip validation."""
    rule = DQDatasetRule.model_construct(
        check_func=is_unique, columns=["id"], check_func_args=[True, "b > 2", False, 1]
    )

    assert rule.effective_filter is None
