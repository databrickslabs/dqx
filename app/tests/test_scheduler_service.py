"""Tests for ``SchedulerService`` — the weekly view-GC logic and product ticks.

We focus on the pieces that landed most recently:

- ``_next_saturday_01_utc`` cron-style boundary maths.
- ``_gc_orphan_views`` orchestration: candidate filtering, in-use
  exclusion, and bounded drop count.
- Data Products product ticks (design spec §4.3, Task 5): 5-field cron
  evaluation (``_parse_cron_field``/``_compute_next_cron_run``) and the
  per-product due-ness/bookkeeping dance (``_tick_one_product``/
  ``_tick_products``).

The async loop itself (``_loop`` / ``_tick``) is exercised via
integration tests; here we keep the surface narrow and deterministic.
"""

import json
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import create_autospec

import pytest
from databricks.sdk.service.jobs import Run, RunLifeCycleState, RunResultState, RunState

from databricks_labs_dqx_app.backend.services.binding_run_service import (
    BindingRunError,
    BindingRunResult,
    BindingRunService,
)
from databricks_labs_dqx_app.backend.services.data_product_service import (
    DataProductRunResult,
    DataProductRunSubmission,
    DataProductService,
    NoRunnableMembersError,
)
from databricks_labs_dqx_app.backend.services.scheduler_service import (
    _ACTIVE_POLL_SECONDS,
    _CRON_WEEKDAY_NAMES,
    _FAILURE_BACKOFF,
    _GC_AGE_HOURS,
    _GC_HOUR_UTC,
    _GC_WEEKDAY_SAT,
    _IDLE_POLL_SECONDS,
    _PROFILE_SAMPLE_LIMIT,
    _RUN_SET_SWEEP_MAX_RUNS,
    _RUN_SET_SWEEP_WINDOW_DAYS,
    _SCORE_RECONCILE_MAX_ATTEMPTS,
    _SCORE_REFRESH_TTL,
    _TAG_RECONCILE_INTERVAL_HOURS,
    _TMP_VIEW_ID_LEN,
    _TMP_VIEW_NAME_RE,
    _TMP_VIEW_SWEEP_INTERVAL_HOURS,
    SchedulerService,
    _parse_tracker_run_ids,
)
from databricks_labs_dqx_app.backend.services.monitored_table_service import MonitoredTableService
from databricks_labs_dqx_app.backend.services.tag_reconcile_service import TagReconcileService
from databricks_labs_dqx_app.backend.services.scheduler_service import logger as scheduler_logger
from databricks_labs_dqx_app.backend.services.score_cache_service import ScoreCacheService


def test_stale_tmp_view_sweep_runs_daily() -> None:
    assert _TMP_VIEW_SWEEP_INTERVAL_HOURS == 24


def test_parse_tracker_run_ids_splits_comma_separated_values() -> None:
    assert _parse_tracker_run_ids("r1,r2") == {"r1", "r2"}
    assert _parse_tracker_run_ids("  r1 , ") == {"r1"}
    assert _parse_tracker_run_ids("") == set()
    assert _parse_tracker_run_ids(None) == set()


@pytest.fixture
def scheduler_caplog(caplog):
    """``caplog`` wired up for the scheduler's logger.

    ``scheduler_logger`` is built via ``get_logger("scheduler")``, which
    sets ``propagate = False`` (to avoid duplicate console output) and
    attaches its own ``StreamHandler``. That means records never reach the
    root logger, so plain ``caplog.at_level(...)`` (which only attaches to
    root by default) sees nothing. Attaching ``caplog.handler`` directly to
    ``scheduler_logger`` sidesteps ``propagate`` entirely.
    """
    previous_level = scheduler_logger.level
    scheduler_logger.addHandler(caplog.handler)
    scheduler_logger.setLevel(logging.WARNING)
    try:
        yield caplog
    finally:
        scheduler_logger.removeHandler(caplog.handler)
        scheduler_logger.setLevel(previous_level)


# ---------------------------------------------------------------------------
# Fixture
#
# The shared :func:`make_scheduler` factory (in ``conftest.py``) routes
# through the real ``SchedulerService(...)`` constructor and injects mocks
# via the public ``oltp_sql=`` parameter. We use ``distinct_sql=True`` and
# ``distinct_tmp_sql=True`` because the view-GC tests need to inspect
# ``_sql`` (in-use cross-check) and ``_tmp_sql`` (DROP VIEW execution) as
# independently addressable mocks. The previous ``object.__new__`` +
# private-attribute pattern coupled the tests to internal field names; the
# helper makes the rename surface (``oltp_sql=`` constructor parameter)
# the test contract instead.
# ---------------------------------------------------------------------------


@pytest.fixture
def gc_scheduler(make_scheduler):
    """Construct a scheduler with distinct ``_sql`` and ``_tmp_sql`` mocks.

    Returns ``(svc, mocks)``. ``mocks.sql`` is the analytical Delta
    executor (for the in-use cross-check); ``mocks.tmp`` is the tmp-
    schema executor (for SHOW VIEWS / DROP VIEW). ``_next_view_gc_at``
    starts at year 2099 (the make_scheduler factory schedules a real
    next-Saturday value; tests that exercise the GC schedule
    explicitly override this).
    """
    svc, mocks = make_scheduler(
        catalog="main",
        schema="dqx",
        tmp_schema="dqx_tmp",
        distinct_sql=True,
        distinct_tmp_sql=True,
    )
    # Park the next-fire well into the future so tests opt into firing
    # by overriding ``_next_view_gc_at`` explicitly. (This one field
    # has no constructor seam because in production it's computed from
    # the current wall clock — the override is an inherent test seam.)
    svc._next_view_gc_at = datetime(2099, 1, 1, tzinfo=timezone.utc)
    return svc, mocks


# ---------------------------------------------------------------------------
# _next_saturday_01_utc — cron-style boundary maths
# ---------------------------------------------------------------------------


class TestNextSaturday01Utc:
    def test_constants_are_correct(self):
        # Sanity-check the module-level constants drive the right schedule.
        assert _GC_WEEKDAY_SAT == 5  # Python's weekday: Mon=0..Sun=6
        assert _GC_HOUR_UTC == 1
        # 48h gives long-running validation jobs plenty of headroom; if
        # this is ever bumped down the per-run cleanup needs to be
        # audited first.
        assert _GC_AGE_HOURS == 48

    def test_friday_morning_returns_next_saturday_at_01(self):
        # Fri 2026-05-01 10:00 UTC → next Sat is 2026-05-02 01:00 UTC.
        now = datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)
        nxt = SchedulerService._next_saturday_01_utc(now)
        assert nxt == datetime(2026, 5, 2, 1, 0, tzinfo=timezone.utc)

    def test_saturday_at_midnight_returns_today_at_01(self):
        # Sat 2026-05-02 00:30 UTC → today (Sat) at 01:00.
        now = datetime(2026, 5, 2, 0, 30, tzinfo=timezone.utc)
        nxt = SchedulerService._next_saturday_01_utc(now)
        assert nxt == datetime(2026, 5, 2, 1, 0, tzinfo=timezone.utc)

    def test_saturday_at_01_exactly_rolls_to_next_week(self):
        # The boundary case: now == target → must roll forward (>= would
        # double-fire). The doc string promises "strictly after now".
        now = datetime(2026, 5, 2, 1, 0, tzinfo=timezone.utc)
        nxt = SchedulerService._next_saturday_01_utc(now)
        assert nxt == datetime(2026, 5, 9, 1, 0, tzinfo=timezone.utc)

    def test_saturday_after_01_rolls_to_next_week(self):
        # Sat 2026-05-02 02:00 UTC → next Sat 2026-05-09 01:00 UTC.
        now = datetime(2026, 5, 2, 2, 0, tzinfo=timezone.utc)
        nxt = SchedulerService._next_saturday_01_utc(now)
        assert nxt == datetime(2026, 5, 9, 1, 0, tzinfo=timezone.utc)

    @pytest.mark.parametrize(
        "weekday,today,expected_offset_days",
        [
            (0, datetime(2026, 4, 27, 9, 0, tzinfo=timezone.utc), 5),  # Mon → Sat = +5
            (1, datetime(2026, 4, 28, 9, 0, tzinfo=timezone.utc), 4),  # Tue → +4
            (2, datetime(2026, 4, 29, 9, 0, tzinfo=timezone.utc), 3),  # Wed → +3
            (3, datetime(2026, 4, 30, 9, 0, tzinfo=timezone.utc), 2),  # Thu → +2
            (4, datetime(2026, 5, 1, 9, 0, tzinfo=timezone.utc), 1),  # Fri → +1
            (6, datetime(2026, 5, 3, 9, 0, tzinfo=timezone.utc), 6),  # Sun → +6
        ],
    )
    def test_every_weekday_lands_on_saturday(self, weekday, today, expected_offset_days):
        assert today.weekday() == weekday
        nxt = SchedulerService._next_saturday_01_utc(today)
        assert nxt.weekday() == _GC_WEEKDAY_SAT
        assert nxt.hour == 1 and nxt.minute == 0 and nxt.second == 0 and nxt.microsecond == 0
        assert (nxt.date() - today.date()).days == expected_offset_days

    def test_microseconds_normalised(self):
        now = datetime(2026, 5, 1, 10, 30, 22, 123456, tzinfo=timezone.utc)
        nxt = SchedulerService._next_saturday_01_utc(now)
        assert nxt.microsecond == 0
        assert nxt.second == 0


# ---------------------------------------------------------------------------
# _compute_next_run — monthly day-of-month clamping
# ---------------------------------------------------------------------------


class TestComputeNextRunMonthly:
    @staticmethod
    def _cfg(dom: int, hour: int = 0, minute: int = 0) -> dict:
        return {"frequency": "monthly", "day_of_month": dom, "hour": hour, "minute": minute}

    def test_day_31_in_30_day_month_fires_on_last_day_not_28(self):
        # April has 30 days. Day 31 must clamp to the 30th, not silently 28.
        after = datetime(2026, 4, 10, tzinfo=timezone.utc)
        nxt = SchedulerService._compute_next_run(self._cfg(31), after)
        assert nxt == datetime(2026, 4, 30, 0, 0, tzinfo=timezone.utc)

    def test_day_31_in_february_non_leap_clamps_to_28(self):
        after = datetime(2026, 2, 5, tzinfo=timezone.utc)
        nxt = SchedulerService._compute_next_run(self._cfg(31), after)
        assert nxt == datetime(2026, 2, 28, 0, 0, tzinfo=timezone.utc)

    def test_day_29_in_february_leap_year_keeps_29(self):
        # 2028 is a leap year — the 29th is a real date and must be honoured.
        after = datetime(2028, 2, 5, tzinfo=timezone.utc)
        nxt = SchedulerService._compute_next_run(self._cfg(29), after)
        assert nxt == datetime(2028, 2, 29, 0, 0, tzinfo=timezone.utc)

    def test_normal_day_is_preserved(self):
        after = datetime(2026, 6, 1, tzinfo=timezone.utc)
        nxt = SchedulerService._compute_next_run(self._cfg(15, hour=9), after)
        assert nxt == datetime(2026, 6, 15, 9, 0, tzinfo=timezone.utc)

    def test_rollover_into_short_month_reclamps_without_error(self):
        # after is past this month's occurrence, forcing a roll into April
        # (30 days). Day 31 must re-clamp to the 30th rather than raising
        # ValueError from replace(day=31) on a 30-day month.
        after = datetime(2026, 3, 31, 23, 0, tzinfo=timezone.utc)
        nxt = SchedulerService._compute_next_run(self._cfg(31), after)
        assert nxt == datetime(2026, 4, 30, 0, 0, tzinfo=timezone.utc)

    def test_december_rollover_into_january(self):
        after = datetime(2026, 12, 31, 23, 0, tzinfo=timezone.utc)
        nxt = SchedulerService._compute_next_run(self._cfg(31), after)
        assert nxt == datetime(2027, 1, 31, 0, 0, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# _advance_after_failure — retry-loop prevention
# ---------------------------------------------------------------------------


class TestAdvanceAfterFailure:
    def test_advances_to_next_occurrence_with_failed_status(self, make_scheduler):
        svc, mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp")
        now = datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)

        svc._advance_after_failure("daily_check", {"frequency": "daily", "hour": 9, "minute": 0}, now, "run123")

        mocks.oltp.upsert.assert_called_once()
        kwargs = mocks.oltp.upsert.call_args.kwargs
        value_cols = kwargs["value_cols"]
        assert value_cols["status"] == "failed"
        assert value_cols["last_run_id"] == "run123"
        # next_run_at is pushed to the next daily occurrence (tomorrow 09:00),
        # strictly in the future relative to ``now`` so the schedule stops
        # re-firing every tick.
        assert "2026-05-02T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_falls_back_to_backoff_when_compute_fails(self, make_scheduler, monkeypatch):
        svc, mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp")
        now = datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)

        def _boom(*_a, **_k):
            raise ValueError("bad cron")

        monkeypatch.setattr(SchedulerService, "_compute_next_run", staticmethod(_boom))

        svc._advance_after_failure("broken", {"frequency": "weekly"}, now, "run456")

        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "failed"
        expected = (now + _FAILURE_BACKOFF).isoformat()
        assert expected in value_cols["next_run_at"].expr

    def test_swallows_persistence_failure(self, make_scheduler):
        svc, mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp")
        mocks.oltp.upsert.side_effect = RuntimeError("db down")
        now = datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)

        # Must not raise — the caller (_tick) relies on this being best-effort.
        svc._advance_after_failure("daily_check", {"frequency": "daily", "hour": 9, "minute": 0}, now, "run789")


# ---------------------------------------------------------------------------
# _gc_orphan_views — happy path + edge cases
# ---------------------------------------------------------------------------


class TestGcOrphanViews:
    def test_no_candidates_returns_quickly(self, gc_scheduler):
        svc, mocks = gc_scheduler
        mocks.tmp.query.return_value = []
        svc._gc_orphan_views()
        # No DROP VIEW issued.
        mocks.tmp.execute.assert_not_called()

    def test_drops_eligible_views_skipping_in_use(self, gc_scheduler):
        svc, mocks = gc_scheduler
        # Three candidates: tmp_view_aaaa1111, tmp_view_bbbb2222, tmp_view_cccc3333
        mocks.tmp.query.return_value = [
            ("tmp_view_aaaa1111",),
            ("tmp_view_bbbb2222",),
            ("tmp_view_cccc3333",),
        ]
        # tmp_view_bbbb2222 is currently in use by a RUNNING dryrun
        mocks.sql.query.return_value = [("main.dqx_tmp.tmp_view_bbbb2222",)]
        svc._gc_orphan_views()

        executed = [c.args[0] for c in mocks.tmp.execute.call_args_list]
        assert any("tmp_view_aaaa1111" in s for s in executed)
        assert any("tmp_view_cccc3333" in s for s in executed)
        assert not any("tmp_view_bbbb2222" in s for s in executed)

    def test_invalid_view_names_are_filtered_out(self, gc_scheduler):
        svc, mocks = gc_scheduler
        # The regex requires tmp_view_<8-32 lowercase hex>; everything else
        # is skipped to keep the GC laser-focused.
        mocks.tmp.query.return_value = [
            ("tmp_view_DEADBEEF",),  # uppercase hex → not matched
            ("tmp_view_short",),  # too short / non-hex
            ("tmp_view_aaaa1111",),  # valid
            ("real_user_view",),  # not the right prefix
            ("tmp_view_zzzzzzzzzz",),  # non-hex characters
        ]
        mocks.sql.query.return_value = []
        svc._gc_orphan_views()

        executed = [c.args[0] for c in mocks.tmp.execute.call_args_list]
        assert len(executed) == 1
        assert "tmp_view_aaaa1111" in executed[0]

    def test_in_use_query_failure_does_not_abort_cleanup(self, gc_scheduler):
        svc, mocks = gc_scheduler
        mocks.tmp.query.return_value = [("tmp_view_aaaa1111",)]
        mocks.sql.query.side_effect = RuntimeError("warehouse cold")
        # Should still drop the candidate using age-only criteria.
        svc._gc_orphan_views()
        mocks.tmp.execute.assert_called_once()

    def test_individual_drop_failure_continues_loop(self, gc_scheduler):
        svc, mocks = gc_scheduler
        mocks.tmp.query.return_value = [
            ("tmp_view_aaaa1111",),
            ("tmp_view_bbbb2222",),
        ]
        mocks.sql.query.return_value = []
        mocks.tmp.execute.side_effect = [RuntimeError("locked"), None]
        # Both DROPs are attempted even when the first one blows up.
        svc._gc_orphan_views()
        assert mocks.tmp.execute.call_count == 2

    def test_list_query_failure_returns_silently(self, gc_scheduler):
        svc, mocks = gc_scheduler
        mocks.tmp.query.side_effect = RuntimeError("warehouse down")
        svc._gc_orphan_views()
        mocks.tmp.execute.assert_not_called()
        # Must not have attempted the in-use cross-check either.
        mocks.sql.query.assert_not_called()

    def test_list_query_targets_information_schema_tables_created(self, gc_scheduler):
        svc, mocks = gc_scheduler
        mocks.tmp.query.return_value = []
        svc._gc_orphan_views()
        list_sql = mocks.tmp.query.call_args_list[0].args[0]
        assert "information_schema.tables" in list_sql
        assert "table_type = 'VIEW'" in list_sql
        assert "created_at" not in list_sql
        assert "created <" in list_sql


# ---------------------------------------------------------------------------
# _maybe_gc_orphan_views — gate-keeper behaviour
# ---------------------------------------------------------------------------


class TestMaybeGcOrphanViews:
    @pytest.mark.asyncio
    async def test_skips_when_not_yet_due(self, gc_scheduler):
        svc, mocks = gc_scheduler
        future = datetime(2099, 1, 1, tzinfo=timezone.utc)
        svc._next_view_gc_at = future

        await svc._maybe_gc_orphan_views(future - timedelta(seconds=1))

        # Schedule untouched, no SQL run.
        assert svc._next_view_gc_at == future
        mocks.tmp.query.assert_not_called()

    @pytest.mark.asyncio
    async def test_advances_schedule_before_running(self, gc_scheduler):
        svc, mocks = gc_scheduler
        # Schedule a fire on 2026-05-02 01:00 UTC.
        due = datetime(2026, 5, 2, 1, 0, tzinfo=timezone.utc)
        svc._next_view_gc_at = due

        # No candidates → no work to do, but the schedule MUST advance.
        mocks.tmp.query.return_value = []
        await svc._maybe_gc_orphan_views(due + timedelta(seconds=1))

        # Next fire is the following Saturday at 01:00.
        assert svc._next_view_gc_at == datetime(2026, 5, 9, 1, 0, tzinfo=timezone.utc)

    @pytest.mark.asyncio
    async def test_failure_in_gc_does_not_propagate(self, gc_scheduler):
        svc, mocks = gc_scheduler
        due = datetime(2026, 5, 2, 1, 0, tzinfo=timezone.utc)
        svc._next_view_gc_at = due

        mocks.tmp.query.side_effect = RuntimeError("nope")
        # Must not raise; just log and reschedule.
        await svc._maybe_gc_orphan_views(due + timedelta(minutes=1))
        assert svc._next_view_gc_at > due


class TestSweepStaleTmpViews:
    def test_drops_views_for_terminal_runs(self, gc_scheduler):
        svc, mocks = gc_scheduler
        mocks.sql.query.side_effect = [
            [("main.dqx_tmp.tmp_view_dead",)],  # terminal profiling
            [],  # running profiling
            [],  # terminal validation
            [],  # running validation
        ]

        svc.sweep_stale_tmp_views()

        mocks.tmp.execute.assert_called_once()
        sql = mocks.tmp.execute.call_args.args[0]
        assert "tmp_view_dead" in sql

    @staticmethod
    def _abandoned_validation_run(mocks: SimpleNamespace, life_cycle: str, result: str | None) -> None:
        """One RUNNING validation row (run r1, job run 42) whose job is in *life_cycle* / *result*."""

        def query(stmt: str, *a: object, **k: object) -> list[tuple[str, ...]]:
            if "dq_validation_runs" in stmt and "status = 'RUNNING'" in stmt:
                return [("r1", "main.dqx_tmp.tmp_view_r1", "42")]
            return []

        mocks.sql.query.side_effect = query
        mocks.ws.jobs.get_run.return_value = Run(
            state=RunState(
                life_cycle_state=RunLifeCycleState(life_cycle),
                result_state=RunResultState(result) if result else None,
                state_message="boom",
            )
        )

    def test_marks_a_running_row_whose_job_ended(self, gc_scheduler):
        # The fallback for a finished run the scheduler stopped tracking
        # (e.g. its job fell out of the bounded completed-runs listing).
        svc, mocks = gc_scheduler
        self._abandoned_validation_run(mocks, "TERMINATED", "FAILED")

        svc.sweep_stale_tmp_views()

        mocks.ws.jobs.get_run.assert_called_once_with(42)
        updates = [c.args[0] for c in mocks.sql.execute.call_args_list if c.args and "UPDATE" in c.args[0]]
        assert len(updates) == 1
        mocks.sql.fqn.assert_called_with("dq_validation_runs")
        assert "status = 'FAILED'" in updates[0]
        assert "WHERE run_id = 'r1' AND status = 'RUNNING'" in updates[0]
        assert "tmp_view_r1" in mocks.tmp.execute.call_args.args[0]

    def test_leaves_a_row_whose_job_is_still_running(self, gc_scheduler):
        svc, mocks = gc_scheduler
        self._abandoned_validation_run(mocks, "RUNNING", None)

        svc.sweep_stale_tmp_views()

        assert not [c for c in mocks.sql.execute.call_args_list if c.args and "UPDATE" in c.args[0]]
        mocks.tmp.execute.assert_not_called()

    @pytest.mark.asyncio
    async def test_maybe_sweep_advances_schedule(self, gc_scheduler):
        svc, mocks = gc_scheduler
        now = datetime(2026, 5, 2, 12, 0, tzinfo=timezone.utc)
        svc._next_tmp_view_sweep_at = now - timedelta(minutes=1)
        mocks.sql.query.return_value = []

        await svc._maybe_sweep_stale_tmp_views(now)

        assert svc._next_tmp_view_sweep_at == now + timedelta(hours=_TMP_VIEW_SWEEP_INTERVAL_HOURS)


# ---------------------------------------------------------------------------
# _maybe_run_tag_reconcile — apply-on-tag reconcile sweep tick (Task 7)
# ---------------------------------------------------------------------------


class TestMaybeRunTagReconcile:
    @pytest.mark.asyncio
    async def test_noop_and_timer_untouched_when_collaborator_absent(self, make_scheduler):
        svc, _ = make_scheduler()  # no tag_reconcile_service
        assert svc._tag_reconcile_service is None
        before = svc._next_tag_reconcile_at
        # Even long past the timer, a None collaborator does nothing.
        await svc._maybe_run_tag_reconcile(before + timedelta(hours=12))
        assert svc._next_tag_reconcile_at == before

    @pytest.mark.asyncio
    async def test_skips_when_not_yet_due(self, make_scheduler):
        reconcile = create_autospec(TagReconcileService, instance=True)
        svc, _ = make_scheduler(tag_reconcile_service=reconcile)
        future = datetime(2099, 1, 1, tzinfo=timezone.utc)
        svc._next_tag_reconcile_at = future

        await svc._maybe_run_tag_reconcile(future - timedelta(seconds=1))

        assert svc._next_tag_reconcile_at == future
        reconcile.sweep.assert_not_called()

    @pytest.mark.asyncio
    async def test_advances_timer_before_running_and_sweeps(self, make_scheduler):
        reconcile = create_autospec(TagReconcileService, instance=True)
        svc, _ = make_scheduler(tag_reconcile_service=reconcile)
        due = datetime(2026, 5, 2, 1, 0, tzinfo=timezone.utc)
        svc._next_tag_reconcile_at = due

        fire = due + timedelta(seconds=1)
        await svc._maybe_run_tag_reconcile(fire)

        reconcile.sweep.assert_called_once()
        # Timer advanced by exactly the interval from ``now``.
        assert svc._next_tag_reconcile_at == fire + timedelta(hours=_TAG_RECONCILE_INTERVAL_HOURS)

    @pytest.mark.asyncio
    async def test_sweep_failure_does_not_propagate(self, make_scheduler):
        reconcile = create_autospec(TagReconcileService, instance=True)
        reconcile.sweep.side_effect = RuntimeError("boom")
        svc, _ = make_scheduler(tag_reconcile_service=reconcile)
        due = datetime(2026, 5, 2, 1, 0, tzinfo=timezone.utc)
        svc._next_tag_reconcile_at = due

        # Must not raise; just log and reschedule.
        await svc._maybe_run_tag_reconcile(due + timedelta(minutes=1))
        assert svc._next_tag_reconcile_at > due


# ---------------------------------------------------------------------------
# tmp_view_<id> generator <-> regex round-trip
#
# This test exists because the GC's ``_TMP_VIEW_NAME_RE`` is the only thing
# standing between us and a runaway DROP VIEW: anything that doesn't match
# the regex is silently skipped. If a future refactor of
# ``_generate_tmp_view_id`` (or its callers ``_create_view`` /
# ``_create_view_from_sql``) changes the suffix shape — e.g. to
# ``uuid4().hex`` (32 chars), uppercase hex, base32, prefix change — the
# regex would silently exclude every newly-created view from cleanup and
# orphans would accumulate forever. We catch that here by feeding the
# regex with names produced through the actual generator.
# ---------------------------------------------------------------------------


class TestTmpViewNameRegexMatchesGenerator:
    def test_id_length_constant_is_within_regex_bounds(self):
        # The regex tolerates a small drift around _TMP_VIEW_ID_LEN, but
        # the configured length itself must be inside the band.
        assert 8 <= _TMP_VIEW_ID_LEN <= 32

    def test_regex_matches_generator_output(self):
        # 1_000 samples is overkill for a 12-hex-char space (~10^14
        # combinations) but it makes a sub-millisecond test that exercises
        # every UUID-derived path. If the generator is ever changed to
        # something that yields a non-hex char or a different length, at
        # least one of these will trip the assertion.
        for _ in range(1000):
            view_id = SchedulerService._generate_tmp_view_id()
            view_name = f"tmp_view_{view_id}"
            assert _TMP_VIEW_NAME_RE.match(view_name), (
                f"View name produced by _generate_tmp_view_id() does not match "
                f"_TMP_VIEW_NAME_RE; one of them drifted: {view_name!r}"
            )

    def test_generator_emits_expected_shape(self):
        # Belt-and-suspenders sanity check on the generator itself, so a
        # later refactor that "still happens to match the regex" but
        # broke an expected invariant (e.g. accidentally returning
        # uppercase) is also caught.
        view_id = SchedulerService._generate_tmp_view_id()
        assert len(view_id) == _TMP_VIEW_ID_LEN
        assert view_id == view_id.lower()
        assert all(c in "0123456789abcdef" for c in view_id)

    def test_regex_rejects_obvious_drift_examples(self):
        # If the regex is ever loosened to match these, GC will start
        # touching things it shouldn't. Lock the negative space too.
        for bad in [
            "tmp_view_DEADBEEF12",  # uppercase hex
            "tmp_view_short",  # too short / non-hex
            "tmp_view_zzzzzzzzzzzz",  # non-hex characters
            "tmp_view_" + "a" * 33,  # one over the regex max
            "tmp_view_" + "a" * 7,  # one under the regex min
            "real_user_view_12345678",  # wrong prefix
            "_tmp_view_12345678",  # leading underscore
            "tmp_view_12345678 ",  # trailing whitespace
        ]:
            assert _TMP_VIEW_NAME_RE.match(bad) is None, f"Regex unexpectedly accepted: {bad!r}"


# ---------------------------------------------------------------------------
# _parse_cron_field / _compute_next_cron_run — Data Products Task 5
# ---------------------------------------------------------------------------


class TestParseCronField:
    def test_wildcard_returns_full_range(self):
        assert SchedulerService._parse_cron_field("*", 0, 4) == {0, 1, 2, 3, 4}

    def test_single_value(self):
        assert SchedulerService._parse_cron_field("9", 0, 23) == {9}

    def test_comma_list(self):
        assert SchedulerService._parse_cron_field("1,3,5", 0, 23) == {1, 3, 5}

    def test_range(self):
        assert SchedulerService._parse_cron_field("1-5", 0, 23) == {1, 2, 3, 4, 5}

    def test_step_over_wildcard(self):
        assert SchedulerService._parse_cron_field("*/15", 0, 59) == {0, 15, 30, 45}

    def test_step_over_range(self):
        assert SchedulerService._parse_cron_field("0-10/5", 0, 59) == {0, 5, 10}

    def test_weekday_names_resolve_via_map(self):
        assert SchedulerService._parse_cron_field("MON-FRI", 0, 7, _CRON_WEEKDAY_NAMES) == {1, 2, 3, 4, 5}

    def test_weekday_names_case_insensitive(self):
        assert SchedulerService._parse_cron_field("mon", 0, 7, _CRON_WEEKDAY_NAMES) == {1}

    @pytest.mark.parametrize("bad", ["", "foo", "60", "-1", "5-1", "1/0"])
    def test_invalid_field_raises(self, bad):
        with pytest.raises(ValueError):
            SchedulerService._parse_cron_field(bad, 0, 59)


class TestComputeNextCronRun:
    def test_daily_after_time_rolls_to_tomorrow(self):
        # "0 9 * * *" — every day at 09:00. Just past today's 09:00 should
        # roll to tomorrow, not fire again today.
        after = datetime(2026, 5, 1, 9, 0, 1, tzinfo=timezone.utc)
        result = SchedulerService._compute_next_cron_run("0 9 * * *", after, None)
        assert result == datetime(2026, 5, 2, 9, 0, tzinfo=timezone.utc)

    def test_daily_before_time_fires_today(self):
        after = datetime(2026, 5, 1, 8, 0, tzinfo=timezone.utc)
        result = SchedulerService._compute_next_cron_run("0 9 * * *", after, None)
        assert result == datetime(2026, 5, 1, 9, 0, tzinfo=timezone.utc)

    def test_weekday_range_skips_weekend(self):
        # "0 6 * * MON-FRI" — 2026-05-01 is a Friday; next occurrence after
        # Friday 06:00 must skip Sat/Sun and land on Monday.
        after = datetime(2026, 5, 1, 6, 0, 1, tzinfo=timezone.utc)
        result = SchedulerService._compute_next_cron_run("0 6 * * MON-FRI", after, None)
        assert result == datetime(2026, 5, 4, 6, 0, tzinfo=timezone.utc)
        assert result.isoweekday() == 1  # Monday

    def test_dom_and_dow_both_restricted_matches_either(self):
        # POSIX rule: when BOTH day-of-month and day-of-week are
        # restricted, a day matches if EITHER matches. "0 0 1 * MON" fires
        # on the 1st of the month OR any Monday.
        after = datetime(2026, 5, 1, 0, 0, 1, tzinfo=timezone.utc)  # just past May 1st (a Friday)
        result = SchedulerService._compute_next_cron_run("0 0 1 * MON", after, None)
        assert result == datetime(2026, 5, 4, 0, 0, tzinfo=timezone.utc)  # next Monday, not June 1st

    def test_timezone_converts_local_wall_clock_to_utc(self):
        # "0 9 * * *" in America/New_York (UTC-4 during EDT in May) means
        # 13:00 UTC, not 09:00 UTC.
        after = datetime(2026, 5, 1, 0, 0, tzinfo=timezone.utc)
        result = SchedulerService._compute_next_cron_run("0 9 * * *", after, "America/New_York")
        assert result == datetime(2026, 5, 1, 13, 0, tzinfo=timezone.utc)

    def test_unknown_timezone_falls_back_to_utc(self):
        after = datetime(2026, 5, 1, 8, 0, tzinfo=timezone.utc)
        result = SchedulerService._compute_next_cron_run("0 9 * * *", after, "Not/A_Real_Zone")
        assert result == datetime(2026, 5, 1, 9, 0, tzinfo=timezone.utc)

    def test_unsatisfiable_expression_raises_without_hanging(self):
        # April never has 31 days — must terminate via _CRON_MAX_STEPS
        # rather than looping forever.
        after = datetime(2026, 5, 1, 0, 0, tzinfo=timezone.utc)
        with pytest.raises(ValueError):
            SchedulerService._compute_next_cron_run("0 0 31 4 *", after, None)

    def test_wrong_field_count_raises(self):
        with pytest.raises(ValueError):
            SchedulerService._compute_next_cron_run("0 9 * *", datetime.now(timezone.utc), None)

    def test_leap_day_from_non_leap_year_rolls_to_next_leap_year(self):
        # "0 0 29 2 *" only has a real date in leap years. Starting from a
        # non-leap year must skip 2026/2027 (no Feb 29) and land on the
        # next leap year (2028) — and must terminate rather than looping
        # forever hunting for a day that doesn't exist in most years.
        after = datetime(2026, 1, 1, tzinfo=timezone.utc)
        result = SchedulerService._compute_next_cron_run("0 0 29 2 *", after, None)
        assert result == datetime(2028, 2, 29, 0, 0, tzinfo=timezone.utc)

    def test_dst_spring_forward_gap_time_fires_once_without_hanging(self):
        # America/New_York DST starts 2026-03-08 at 02:00 local (clocks
        # jump to 03:00), so the wall-clock time 02:30 never occurs that
        # day. The evaluator must still terminate and produce a single,
        # deterministic UTC instant instead of hanging or raising.
        after = datetime(2026, 3, 8, 5, 30, tzinfo=timezone.utc)  # 00:30 EST, before the gap
        result = SchedulerService._compute_next_cron_run("30 2 * * *", after, "America/New_York")
        assert result == datetime(2026, 3, 8, 7, 30, tzinfo=timezone.utc)

        # Firing again from that instant must advance to the *next* day
        # (now in EDT, UTC-4) rather than re-firing the same gap gets hit
        # a second time.
        next_result = SchedulerService._compute_next_cron_run("30 2 * * *", result, "America/New_York")
        assert next_result == datetime(2026, 3, 9, 6, 30, tzinfo=timezone.utc)

    def test_dst_fall_back_ambiguous_time_fires_once(self):
        # America/New_York DST ends 2026-11-01 at 02:00 local (clocks fall
        # back to 01:00), so wall-clock 01:30 occurs twice that day (once
        # in EDT, once in EST). The evaluator must fire exactly once for
        # that day, not twice.
        after = datetime(2026, 10, 31, 20, 0, tzinfo=timezone.utc)
        result = SchedulerService._compute_next_cron_run("30 1 * * *", after, "America/New_York")
        assert result.date().isoformat() == "2026-11-01"

        next_result = SchedulerService._compute_next_cron_run("30 1 * * *", result, "America/New_York")
        # The next occurrence must be the following day, not another
        # 01:30 instance on the same ambiguous day.
        assert next_result.date().isoformat() == "2026-11-02"


# ---------------------------------------------------------------------------
# Product ticks — _tick_one_product / _tick_products (Data Products Task 5)
# ---------------------------------------------------------------------------


def _make_product_scheduler(make_scheduler, *, dp_service=None):
    dp_service = dp_service if dp_service is not None else create_autospec(DataProductService, instance=True)
    dp_service.member_table_fqns.return_value = []
    svc, mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp", data_product_service=dp_service)
    return svc, mocks, dp_service


def _active_task_runner_run(
    app_run_id: str,
    *,
    source_table_fqn: str | None = None,
    started: datetime | None = None,
    task_type: str = "scheduled",
    preview: bool = False,
) -> SimpleNamespace:
    """A Jobs API active-run stub ``parse_task_runner_run`` accepts."""
    params = [
        SimpleNamespace(name="run_id", value=app_run_id, default=None),
        SimpleNamespace(name="task_type", value=task_type, default=None),
    ]
    config: dict[str, object] = {}
    if source_table_fqn is not None:
        config["source_table_fqn"] = source_table_fqn
    if preview:
        config["skip_history"] = True
    if config:
        params.append(SimpleNamespace(name="config_json", value=json.dumps(config), default=None))
    start = started or datetime(2026, 5, 1, 8, 55, tzinfo=timezone.utc)
    return SimpleNamespace(
        run_id=99,
        job_parameters=params,
        state=SimpleNamespace(life_cycle_state=SimpleNamespace(value="RUNNING"), result_state=None, state_message=""),
        start_time=int(start.timestamp() * 1000),
    )


def _tracker_row(
    schedule_name: str,
    next_run_at: str,
    status: str = "success",
    last_run_at: str | None = "2026-04-30T09:00:00+00:00",
    paused: bool = False,
    last_run_id: str = "run_old",
) -> tuple:
    """One ``dq_schedule_runs`` row as ``_get_tracker`` reads it.

    *last_run_at* is overridable because :meth:`SchedulerService.
    _realign_next_run` re-derives a future *next_run_at* from it: a row whose
    two timestamps are more than one cron period apart reads as "the cron
    changed since this row was written" and gets realigned. Tests that assert
    a *future* occurrence is left alone must therefore pass the ``last_run_at``
    that occurrence actually follows.
    """
    return (schedule_name, last_run_at, next_run_at, last_run_id, status, paused)


class TestTickOneProduct:
    def test_due_product_fires_once_and_advances_bookkeeping(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("product:prod1", "2026-05-01T09:00:00+00:00")]
        dp_service.run.return_value = DataProductRunResult(
            run_set_id="rs1",
            submitted=[
                DataProductRunSubmission(
                    binding_id="b1",
                    table_fqn="c.s.t",
                    run_id="r1",
                    job_run_id=1,
                    view_fqn="c.tmp.v1",
                    binding_version=1,
                )
            ],
            skipped=[],
        )
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        dp_service.run.assert_called_once_with(
            "prod1",
            source="approved",
            user_email="scheduler",
            trigger="scheduled",
            sample_size=None,
            scan_mode="full",
        )
        mocks.oltp.upsert.assert_called_once()
        kwargs = mocks.oltp.upsert.call_args.kwargs
        assert kwargs["key_cols"] == {"schedule_name": "product:prod1"}
        value_cols = kwargs["value_cols"]
        assert value_cols["status"] == "success"
        assert value_cols["last_run_id"] == "r1"
        assert "2026-05-02T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_skips_when_previous_product_run_is_still_active(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        svc._job_id = "7"
        mocks.oltp.query.return_value = [
            _tracker_row(
                "product:prod1",
                "2026-05-01T09:00:00+00:00",
                last_run_id="r1",
                last_run_at="2026-05-01T08:55:00+00:00",
            )
        ]
        mocks.ws.jobs.list_runs.return_value = [_active_task_runner_run("r1")]
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"},
            now,
        )

        dp_service.run.assert_not_called()
        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "skipped"
        assert value_cols["last_run_id"] == "r1"
        assert "2026-05-02T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_not_due_product_is_skipped(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [
            _tracker_row("product:prod1", "2026-05-02T09:00:00+00:00", last_run_at="2026-05-01T09:00:00+00:00")
        ]
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        dp_service.run.assert_not_called()
        mocks.oltp.upsert.assert_not_called()

    def test_first_tick_seeds_tracker_without_firing_when_not_yet_due(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.return_value = []  # no existing tracker row
        now = datetime(2026, 5, 1, 8, 0, 0, tzinfo=timezone.utc)  # before today's 09:00

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        dp_service.run.assert_not_called()
        # Seeds a "pending" tracker row so the next tick knows the target time.
        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "pending"
        assert "2026-05-01T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_run_failure_records_failed_status_and_advances_next_run(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("product:prod1", "2026-05-01T09:00:00+00:00")]
        dp_service.run.side_effect = RuntimeError("job submission failed")
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        # Must not raise — a run failure is best-effort, mirroring
        # _advance_after_failure on the scope-config path.
        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "failed"
        assert "2026-05-02T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_zero_runnable_members_records_failed_status_not_an_exception(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("product:prod1", "2026-05-01T09:00:00+00:00")]
        dp_service.run.side_effect = NoRunnableMembersError("zero runnable members")
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "failed"
        assert "2026-05-02T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_missed_tick_catch_up_fires_once_and_advances_from_now(self, make_scheduler):
        # next_run_at is 6 days overdue (e.g. the scheduler was down). A
        # single catch-up run must fire — not one per missed day — and the
        # new next_run_at must be computed from *now*, not replayed forward
        # from the stale next_run_at.
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("product:prod1", "2026-04-25T09:00:00+00:00")]
        dp_service.run.return_value = DataProductRunResult(run_set_id="rs1", submitted=[], skipped=[])
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        dp_service.run.assert_called_once()
        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "success"
        # Advances from *now* (2026-05-01) to tomorrow, not from the stale
        # next_run_at (2026-04-25) forward one day at a time.
        assert "2026-05-02T09:00:00+00:00" in value_cols["next_run_at"].expr


class TestTickOneProductMalformedCronBackoff:
    """Regression coverage for the eternal-log-spam bug (LOW fix #1).

    Before the fix, a published product with a malformed ``schedule_cron``
    and no tracker row yet would raise inside ``_tick_one_product`` before
    any tracker was seeded, so the identical unguarded exception was
    re-raised (and logged as a full stack trace) on *every* tick forever,
    with ``next_run_at`` never advancing. The fix seeds a backoff tracker
    (mirroring ``_advance_product_after_failure``) so the schedule retries
    on the ``_FAILURE_BACKOFF`` cadence, warns instead of dumping a full
    traceback on repeat encounters, and never raises.
    """

    def test_first_encounter_seeds_backoff_tracker_with_exception_log(self, make_scheduler, scheduler_caplog):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.return_value = []  # no tracker row exists yet
        now = datetime(2026, 5, 1, 9, 0, 0, tzinfo=timezone.utc)

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "not a cron", "schedule_tz": "UTC", "schedule_kind": "dq_only"},
            now,
        )

        dp_service.run.assert_not_called()
        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "pending"
        expected_backoff = (now + _FAILURE_BACKOFF).isoformat()
        assert expected_backoff in value_cols["next_run_at"].expr
        # First-ever encounter gets a full exception log (stack trace),
        # not just a bare warning — this is the "log once" half of the fix.
        assert any(r.levelname == "ERROR" and r.exc_info for r in scheduler_caplog.records)

    def test_repeat_encounter_warns_without_full_exception_spam(self, make_scheduler, scheduler_caplog):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        # A tracker row already exists (seeded by a prior failed attempt)
        # but next_run_at is still unset because the cron is still broken.
        mocks.oltp.query.return_value = [("product:prod1", None, None, None, "pending")]
        now = datetime(2026, 5, 1, 9, 0, 0, tzinfo=timezone.utc)

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "not a cron", "schedule_tz": "UTC", "schedule_kind": "dq_only"},
            now,
        )

        dp_service.run.assert_not_called()
        mocks.oltp.upsert.assert_called_once()
        expected_backoff = (now + _FAILURE_BACKOFF).isoformat()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert expected_backoff in value_cols["next_run_at"].expr
        # No full-traceback log spam once a tracker already exists —
        # this is the crux of the eternal-log-spam fix.
        assert not any(r.levelname == "ERROR" for r in scheduler_caplog.records)
        assert any(r.levelname == "WARNING" for r in scheduler_caplog.records)

    def test_tick_never_raises_for_malformed_cron(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.return_value = []
        now = datetime(2026, 5, 1, 9, 0, 0, tzinfo=timezone.utc)

        # Must not raise — this is the core regression: an unguarded raise
        # here previously propagated up through _tick_products every tick.
        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "garbage", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        mocks.oltp.upsert.assert_called_once()


class TestTickProducts:
    def test_noop_without_data_product_service(self, make_scheduler):
        svc, mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp")
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_products(now)  # must not raise, must not touch the OLTP executor

        mocks.oltp.query.assert_not_called()

    def test_query_predicate_filters_by_cron_and_approved_snapshot_version(self, make_scheduler):
        # Changed: the predicate no longer gates on ``status = 'approved'``.
        # A Table Space pending re-approval must keep running its existing
        # frozen (``version > 0``) schedule — see the ruling documented on
        # ``_load_scheduled_products``.
        svc, mocks, _dp = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.return_value = []

        svc._tick_products(datetime.now(timezone.utc))

        sql = mocks.oltp.query.call_args.args[0]
        assert "schedule_cron IS NOT NULL" in sql
        assert "version > 0" in sql
        assert "status = 'approved'" not in sql

    def test_missing_table_is_tolerated(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.side_effect = RuntimeError("TABLE_OR_VIEW_NOT_FOUND")

        svc._tick_products(datetime.now(timezone.utc))  # must not raise

        dp_service.run.assert_not_called()

    def test_one_product_failure_does_not_prevent_the_next(self, make_scheduler, monkeypatch):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        svc._load_scheduled_products = lambda: [  # type: ignore[method-assign]
            {"product_id": "bad", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC"},
            {"product_id": "good", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC"},
        ]

        calls: list[str] = []

        def _tick_one(product, now):
            calls.append(product["product_id"])
            if product["product_id"] == "bad":
                raise RuntimeError("boom")

        monkeypatch.setattr(svc, "_tick_one_product", _tick_one)

        svc._tick_products(datetime.now(timezone.utc))  # must not raise

        assert calls == ["bad", "good"]

    @pytest.mark.parametrize(
        "status,version,expect_fires",
        [
            ("pending_approval", 3, True),  # space rolled to review by a member's republish — vN keeps running
            ("rejected", 2, True),  # rejected-with-a-prior-approved-version keeps running vN
            ("approved", 1, True),  # baseline: approved keeps running
            ("draft", 0, False),  # never approved — nothing frozen to run
            ("pending_approval", 0, False),  # pending on the FIRST-ever approval — still nothing to run
        ],
    )
    def test_scheduling_eligibility_matrix_is_version_gated_not_status_gated(
        self, make_scheduler, status, version, expect_fires
    ):
        """Table Space analogue of the monitored-table matrix in ``TestTickMonitoredTables``.

        Emulates the production ``WHERE schedule_cron IS NOT NULL AND
        version > 0`` predicate in Python (no live DB in these unit tests)
        across every review ``status`` a space can carry, resolving each
        member per pin / latest-approved version exactly as
        ``DataProductService.run`` always has when it does fire.
        """
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        product = {"product_id": "p1", "status": status, "version": version, "schedule_cron": "0 9 * * *"}

        would_be_returned = product["version"] > 0
        svc._load_scheduled_products = lambda: (  # type: ignore[method-assign]
            [{"product_id": product["product_id"], "schedule_cron": product["schedule_cron"], "schedule_tz": "UTC"}]
            if would_be_returned
            else []
        )
        assert would_be_returned == expect_fires

        fired: list[str] = []
        original = svc._tick_one_product
        svc._tick_one_product = lambda p, now: fired.append(p["product_id"])  # type: ignore[method-assign]

        svc._tick_products(datetime.now(timezone.utc))

        assert (fired == ["p1"]) == expect_fires
        svc._tick_one_product = original


# ---------------------------------------------------------------------------
# Monitored-table ticks — _tick_one_table / _tick_monitored_tables (P21 item 14)
# ---------------------------------------------------------------------------


def _make_table_scheduler(make_scheduler, *, br_service=None):
    br_service = br_service if br_service is not None else create_autospec(BindingRunService, instance=True)
    svc, mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp", binding_run_service=br_service)
    return svc, mocks, br_service


def _binding_run_result() -> BindingRunResult:
    return BindingRunResult(run_set_id="rs1", run_id="r1", job_run_id=1, view_fqn="c.tmp.v1")


class TestTickOneTable:
    def test_due_table_fires_once_and_advances_bookkeeping(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00")]
        br_service.run_binding.return_value = _binding_run_result()
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_called_once_with(
            "b1",
            source="approved",
            version=None,
            user_email="scheduler",
            trigger="scheduled",
            sample_size=None,
            scan_mode="full",
        )
        mocks.oltp.upsert.assert_called_once()
        kwargs = mocks.oltp.upsert.call_args.kwargs
        assert kwargs["key_cols"] == {"schedule_name": "table:b1"}
        value_cols = kwargs["value_cols"]
        assert value_cols["status"] == "success"
        assert value_cols["last_run_id"] == "r1"
        assert "2026-05-02T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_incremental_schedule_without_new_versions_advances_as_success(self, make_scheduler):
        from databricks_labs_dqx_app.backend.services.binding_run_service import NoNewVersionsError

        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00")]
        br_service.run_binding.side_effect = NoNewVersionsError("nothing new")
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {
                "binding_id": "b1",
                "schedule_cron": "0 9 * * *",
                "schedule_tz": "UTC",
                "schedule_kind": "dq_only",
                "schedule_scan_mode": "incremental",
            },
            now,
        )

        assert br_service.run_binding.call_args.kwargs["scan_mode"] == "incremental"
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "success"
        assert "2026-05-02T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_skips_when_previous_table_run_is_still_active(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        svc._job_id = "7"
        mocks.oltp.query.return_value = [
            _tracker_row(
                "table:b1",
                "2026-05-01T09:00:00+00:00",
                last_run_id="r1",
                last_run_at="2026-05-01T08:55:00+00:00",
            )
        ]
        mocks.ws.jobs.list_runs.return_value = [_active_task_runner_run("r1")]
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_not_called()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "skipped"
        assert value_cols["last_run_id"] == "r1"
        assert "2026-05-02T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_skips_when_another_schedule_has_the_same_table_in_flight(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        svc._job_id = "7"
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00")]
        mocks.ws.jobs.list_runs.return_value = [
            _active_task_runner_run("other-run", source_table_fqn="main.sales.orders")
        ]
        table = {
            "binding_id": "b1",
            "schedule_cron": "0 9 * * *",
            "schedule_tz": "UTC",
            "schedule_kind": "dq_only",
            "table_fqn": "main.sales.orders",
        }
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(table, now)
        br_service.run_binding.assert_not_called()
        mocks.oltp.upsert.assert_not_called()

        svc._tick_one_table(table, now + timedelta(minutes=3))
        br_service.run_binding.assert_not_called()
        assert mocks.oltp.upsert.call_args.kwargs["value_cols"]["status"] == "skipped"

    def test_preview_or_profile_on_the_table_does_not_skip(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        svc._job_id = "7"
        br_service.run_binding.return_value = _binding_run_result()
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00")]
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)
        table = {
            "binding_id": "b1",
            "schedule_cron": "0 9 * * *",
            "schedule_tz": "UTC",
            "schedule_kind": "dq_only",
            "table_fqn": "main.sales.orders",
        }

        mocks.ws.jobs.list_runs.return_value = [
            _active_task_runner_run(
                "preview-run", source_table_fqn="main.sales.orders", task_type="dryrun", preview=True
            )
        ]
        svc._tick_one_table(table, now)
        br_service.run_binding.assert_called_once()

        br_service.run_binding.reset_mock()
        svc._tick_active_runs_loaded = False
        mocks.ws.jobs.list_runs.return_value = [
            _active_task_runner_run("profile-run", source_table_fqn="main.sales.orders", task_type="profile")
        ]
        svc._tick_one_table(table, now)
        br_service.run_binding.assert_called_once()

    def test_does_not_skip_stale_in_flight_runs(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        svc._job_id = "7"
        mocks.oltp.query.return_value = [
            _tracker_row(
                "table:b1",
                "2026-05-01T09:00:00+00:00",
                last_run_id="r1",
                last_run_at="2026-04-30T09:00:00+00:00",
            )
        ]
        mocks.ws.jobs.list_runs.return_value = [
            _active_task_runner_run("r1", started=datetime(2026, 4, 30, 9, 0, tzinfo=timezone.utc))
        ]
        br_service.run_binding.return_value = _binding_run_result()
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_called_once()

    def test_recent_unknown_jobs_api_skips_then_stale_unknown_does_not(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        br_service.run_binding.return_value = _binding_run_result()
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)
        table = {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}

        mocks.oltp.query.return_value = [
            _tracker_row(
                "table:b1",
                "2026-05-01T09:00:00+00:00",
                last_run_id="r1",
                last_run_at="2026-05-01T08:55:00+00:00",
            )
        ]
        svc._tick_one_table(table, now)
        br_service.run_binding.assert_not_called()

        mocks.oltp.query.return_value = [
            _tracker_row(
                "table:b1",
                "2026-05-01T09:00:00+00:00",
                last_run_id="r1",
                last_run_at="2026-04-30T09:00:00+00:00",
            )
        ]
        svc._tick_one_table(table, now)
        br_service.run_binding.assert_called_once()

    def test_fires_again_once_jobs_api_shows_previous_run_idle(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        svc._job_id = "7"
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00", last_run_id="r1")]
        mocks.ws.jobs.list_runs.return_value = []
        br_service.run_binding.return_value = _binding_run_result()
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_called_once()

    def test_lists_active_runs_once_across_two_due_tables(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        svc._job_id = "7"
        br_service.run_binding.return_value = _binding_run_result()
        mocks.ws.jobs.list_runs.return_value = []
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)
        mocks.oltp.query.side_effect = [
            [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00")],
            [_tracker_row("table:b2", "2026-05-01T09:00:00+00:00")],
        ]

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"},
            now,
        )
        svc._tick_one_table(
            {"binding_id": "b2", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"},
            now,
        )

        assert br_service.run_binding.call_count == 2
        mocks.ws.jobs.list_runs.assert_called_once_with(job_id=7, active_only=True, limit=25)

    def test_paused_table_is_skipped_even_when_due(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00", paused=True)]
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_not_called()
        mocks.oltp.upsert.assert_not_called()

    def test_finishing_a_firing_never_writes_the_pause_flag(self, make_scheduler):
        """A pause issued while a run is in flight must survive that run's bookkeeping write."""
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00")]
        br_service.run_binding.return_value = _binding_run_result()
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert "paused" not in value_cols
        assert value_cols["status"] == "success"

    def test_due_table_passes_the_schedules_sample_size(self, make_scheduler):
        """A schedule with a run scope samples; without one it stays full-table."""
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00")]
        br_service.run_binding.return_value = _binding_run_result()
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {
                "binding_id": "b1",
                "schedule_cron": "0 9 * * *",
                "schedule_tz": "UTC",
                "schedule_kind": "dq_only",
                "schedule_sample_size": 5000,
            },
            now,
        )

        assert br_service.run_binding.call_args.kwargs["sample_size"] == 5000

    def test_not_due_table_is_skipped(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [
            _tracker_row("table:b1", "2026-05-02T09:00:00+00:00", last_run_at="2026-05-01T09:00:00+00:00")
        ]
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_not_called()
        mocks.oltp.upsert.assert_not_called()

    def test_first_tick_seeds_tracker_without_firing_when_not_yet_due(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = []
        now = datetime(2026, 5, 1, 8, 0, 0, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_not_called()
        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "pending"
        assert "2026-05-01T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_binding_run_error_records_failed_status_not_an_exception(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00")]
        br_service.run_binding.side_effect = BindingRunError("never approved")
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "failed"
        assert "2026-05-02T09:00:00+00:00" in value_cols["next_run_at"].expr

    def test_run_failure_records_failed_status_and_advances(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00")]
        br_service.run_binding.side_effect = RuntimeError("job submission failed")
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "failed"

    def test_malformed_cron_seeds_backoff_and_never_raises(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = []
        now = datetime(2026, 5, 1, 9, 0, 0, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "not a cron", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_not_called()
        mocks.oltp.upsert.assert_called_once()
        value_cols = mocks.oltp.upsert.call_args.kwargs["value_cols"]
        assert value_cols["status"] == "pending"
        assert (now + _FAILURE_BACKOFF).isoformat() in value_cols["next_run_at"].expr


class TestRealignNextRunOnCronChange:
    """An edited cron must take effect without waiting out the old occurrence.

    ``update_schedule`` rewrites only the ``schedule_*`` columns, so the
    tracker keeps the occurrence the PREVIOUS cron produced. Before
    ``_realign_next_run`` that value was authoritative until it elapsed: a
    daily 09:18 run moved to 19:42 stayed silent at 19:42 and fired at 09:18
    the next day instead.
    """

    def test_edited_cron_realigns_and_fires_the_missed_occurrence(self, make_scheduler):
        """The reported case: 09:18 daily moved to 19:42 Europe/Berlin."""
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [
            _tracker_row(
                "table:b1",
                "2026-08-22T09:18:00+00:00",  # left over from the old 09:18 cron
                last_run_at="2026-08-21T09:18:17+00:00",
            )
        ]
        br_service.run_binding.return_value = _binding_run_result()
        now = datetime(2026, 8, 21, 17, 56, 0, tzinfo=timezone.utc)

        svc._tick_one_table(
            {
                "binding_id": "b1",
                "schedule_cron": "42 19 * * *",
                "schedule_tz": "Europe/Berlin",
                "schedule_kind": "dq_only",
            },
            now,
        )

        br_service.run_binding.assert_called_once()
        realign, firing = mocks.oltp.upsert.call_args_list
        # 19:42 Berlin == 17:42Z in August: today's occurrence, already past.
        assert "2026-08-21T17:42:00+00:00" in realign.kwargs["value_cols"]["next_run_at"].expr
        assert realign.kwargs["value_cols"]["last_run_id"] == "run_old"
        # Firing re-anchors last_run_at, so the catch-up cannot repeat.
        assert "2026-08-22T17:42:00+00:00" in firing.kwargs["value_cols"]["next_run_at"].expr

    def test_edited_cron_realigns_without_firing_when_still_in_the_future(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [
            _tracker_row("table:b1", "2026-05-02T09:00:00+00:00", last_run_at="2026-05-01T09:00:00+00:00")
        ]
        now = datetime(2026, 5, 1, 9, 30, 0, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 23 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_not_called()
        mocks.oltp.upsert.assert_called_once()
        assert "2026-05-01T23:00:00+00:00" in mocks.oltp.upsert.call_args.kwargs["value_cols"]["next_run_at"].expr

    def test_unchanged_cron_is_left_alone(self, make_scheduler):
        """Steady state writes nothing — the re-derivation reproduces the stored value."""
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [
            _tracker_row("table:b1", "2026-05-02T09:00:00+00:00", last_run_at="2026-05-01T09:00:05+00:00")
        ]
        now = datetime(2026, 5, 1, 9, 30, 0, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_not_called()
        mocks.oltp.upsert.assert_not_called()

    def test_malformed_cron_backoff_is_not_realigned_away(self, make_scheduler):
        """A backoff stamp only exists for a cron that won't parse.

        Both writers of a :data:`_FAILURE_BACKOFF` stamp (the seed branch and
        ``_finish_schedule_firing``) reach it only when ``_compute_next_cron_run``
        raised. The re-derivation in ``_realign_next_run`` raises for that same
        cron, so the stamp is kept and the run that just failed is not re-fired
        before the backoff elapses.
        """
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        now = datetime(2026, 5, 1, 9, 5, 0, tzinfo=timezone.utc)
        mocks.oltp.query.return_value = [
            _tracker_row(
                "table:b1",
                (now + _FAILURE_BACKOFF).isoformat(),
                status="failed",
                last_run_at="2026-05-01T09:00:00+00:00",
            )
        ]

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "not a cron", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_not_called()
        mocks.oltp.upsert.assert_not_called()

    def test_failed_status_with_edited_cron_realigns_and_recovers(self, make_scheduler):
        """A single failed run must NOT freeze the schedule on its old cadence."""
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [
            _tracker_row(
                "table:b1",
                # The occurrence the OLD 09:00 cron left behind after a failed run.
                "2026-08-22T09:00:00+00:00",
                status="failed",
                last_run_at="2026-08-21T09:00:11+00:00",
            )
        ]
        br_service.run_binding.return_value = _binding_run_result()
        now = datetime(2026, 8, 21, 17, 56, 0, tzinfo=timezone.utc)

        svc._tick_one_table(
            {
                "binding_id": "b1",
                "schedule_cron": "42 19 * * *",
                "schedule_tz": "Europe/Berlin",
                "schedule_kind": "dq_only",
            },
            now,
        )

        br_service.run_binding.assert_called_once()
        realign, firing = mocks.oltp.upsert.call_args_list
        # 19:42 Berlin == 17:42Z in August: today's occurrence, already past.
        assert "2026-08-21T17:42:00+00:00" in realign.kwargs["value_cols"]["next_run_at"].expr
        # Firing re-anchors last_run_at, so the catch-up cannot repeat.
        assert "2026-08-22T17:42:00+00:00" in firing.kwargs["value_cols"]["next_run_at"].expr

    def test_seeded_occurrence_that_just_came_due_still_fires(self, make_scheduler):
        """A never-fired row is owed its first run, not the one after it."""
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [
            _tracker_row("table:b1", "2026-05-01T09:00:00+00:00", status="pending", last_run_at=None)
        ]
        br_service.run_binding.return_value = _binding_run_result()
        now = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"}, now
        )

        br_service.run_binding.assert_called_once()
        mocks.oltp.upsert.assert_called_once()

    def test_product_schedules_realign_too(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [
            _tracker_row("product:prod1", "2026-05-02T06:00:00+00:00", last_run_at="2026-05-01T06:00:00+00:00")
        ]
        now = datetime(2026, 5, 1, 6, 30, 0, tzinfo=timezone.utc)

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "43 17 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"},
            now,
        )

        dp_service.run.assert_not_called()
        mocks.oltp.upsert.assert_called_once()
        assert "2026-05-01T17:43:00+00:00" in mocks.oltp.upsert.call_args.kwargs["value_cols"]["next_run_at"].expr


class TestTickMonitoredTables:
    def test_noop_without_binding_run_service(self, make_scheduler):
        svc, mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp")
        svc._tick_monitored_tables(datetime.now(timezone.utc))
        mocks.oltp.query.assert_not_called()

    def test_query_predicate_filters_by_cron_and_approved_snapshot_version(self, make_scheduler):
        # Changed: the predicate no longer gates on ``status = 'approved'``.
        # A following table rolled to ``pending_approval`` by a followed
        # rule's republish (auto-upgrade OFF) must keep running its
        # existing frozen (``version > 0``) schedule — see the ruling
        # documented on ``_load_scheduled_tables``.
        svc, mocks, _br = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = []

        svc._tick_monitored_tables(datetime.now(timezone.utc))

        sql = mocks.oltp.query.call_args.args[0]
        assert "dq_monitored_tables" in sql
        assert "schedule_cron IS NOT NULL" in sql
        assert "version > 0" in sql
        assert "status = 'approved'" not in sql

    def test_load_reads_the_stored_run_scope(self, make_scheduler):
        """A NULL scope loads as None (whole table); a number loads as itself."""
        svc, mocks, _br = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [
            ["b1", "0 9 * * *", "UTC", "cat.sch.t1", "dq_only", "5000"],
            ["b2", "0 9 * * *", "UTC", "cat.sch.t2", "dq_only", None],
        ]

        loaded = svc._load_scheduled_tables()

        assert "schedule_sample_size" in mocks.oltp.query.call_args.args[0]
        assert [t["schedule_sample_size"] for t in loaded] == [5000, None]

    def test_missing_table_is_tolerated(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        mocks.oltp.query.side_effect = RuntimeError("TABLE_OR_VIEW_NOT_FOUND")

        svc._tick_monitored_tables(datetime.now(timezone.utc))  # must not raise

        br_service.run_binding.assert_not_called()

    @pytest.mark.parametrize(
        "status,version,expect_fires",
        [
            ("pending_approval", 3, True),  # follower rolled to review by a republish — vN keeps running
            ("rejected", 2, True),  # rejected-with-a-prior-approved-version keeps running vN
            ("approved", 1, True),  # baseline: approved keeps running
            ("draft", 0, False),  # never approved — nothing frozen to run
            ("pending_approval", 0, False),  # pending on the FIRST-ever approval — still nothing to run
        ],
    )
    def test_scheduling_eligibility_matrix_is_version_gated_not_status_gated(
        self, make_scheduler, status, version, expect_fires
    ):
        """Mirrors the SQL predicate's ``version > 0`` gate for every ``status`` value.

        The real gate lives in the WHERE clause (asserted separately above);
        this test emulates the DB-side filter in Python — using the exact
        same predicate the production SQL applies — so the ruling's full
        status/version matrix is exercised without a live database. It
        proves ``_tick_monitored_tables`` fires purely off of whatever
        ``_load_scheduled_tables`` (i.e. the SQL layer) returns, with no
        additional Python-side status check that could reintroduce the
        pause the ruling rejected.
        """
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        binding = {"binding_id": "b1", "status": status, "version": version, "schedule_cron": "0 9 * * *"}

        # Emulate ``WHERE schedule_cron IS NOT NULL AND version > 0`` — the
        # production predicate in ``_load_scheduled_tables`` — filtering the
        # fixture table before it ever reaches the tick.
        would_be_returned = binding["version"] > 0
        svc._load_scheduled_tables = lambda: (  # type: ignore[method-assign]
            [{"binding_id": binding["binding_id"], "schedule_cron": binding["schedule_cron"], "schedule_tz": "UTC"}]
            if would_be_returned
            else []
        )
        assert would_be_returned == expect_fires

        fired: list[str] = []
        monkeypatch_target = svc._tick_one_table
        svc._tick_one_table = lambda table, now: fired.append(table["binding_id"])  # type: ignore[method-assign]

        svc._tick_monitored_tables(datetime.now(timezone.utc))

        assert (fired == ["b1"]) == expect_fires
        svc._tick_one_table = monkeypatch_target


# ---------------------------------------------------------------------------
# Idle back-off — _tick returns whether any active work exists so _loop can
# stop pinning Lakebase awake with a 60s query when nothing is scheduled
# (letting the endpoint scale to zero). _tick_products / _tick_monitored_tables
# report their found-count; _poll_interval_seconds picks the sleep cadence.
# ---------------------------------------------------------------------------


class TestTickProductsReturnsCount:
    def test_returns_zero_without_service(self, make_scheduler):
        svc, _mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp")
        assert svc._tick_products(datetime.now(timezone.utc)) == 0

    def test_returns_zero_when_none_scheduled(self, make_scheduler):
        svc, _mocks, _dp = _make_product_scheduler(make_scheduler)
        svc._load_scheduled_products = lambda: []  # type: ignore[method-assign]
        assert svc._tick_products(datetime.now(timezone.utc)) == 0

    def test_returns_count_of_scheduled_products(self, make_scheduler):
        svc, _mocks, _dp = _make_product_scheduler(make_scheduler)
        svc._load_scheduled_products = lambda: [  # type: ignore[method-assign]
            {"product_id": "a", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC"},
            {"product_id": "b", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC"},
        ]
        svc._tick_one_product = lambda p, now: None  # type: ignore[method-assign]
        assert svc._tick_products(datetime.now(timezone.utc)) == 2


class TestTickMonitoredTablesReturnsCount:
    def test_returns_zero_without_service(self, make_scheduler):
        svc, _mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp")
        assert svc._tick_monitored_tables(datetime.now(timezone.utc)) == 0

    def test_returns_zero_when_none_scheduled(self, make_scheduler):
        svc, _mocks, _br = _make_table_scheduler(make_scheduler)
        svc._load_scheduled_tables = lambda: []  # type: ignore[method-assign]
        assert svc._tick_monitored_tables(datetime.now(timezone.utc)) == 0

    def test_returns_count_of_scheduled_tables(self, make_scheduler):
        svc, _mocks, _br = _make_table_scheduler(make_scheduler)
        svc._load_scheduled_tables = lambda: [  # type: ignore[method-assign]
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC"},
        ]
        svc._tick_one_table = lambda t, now: None  # type: ignore[method-assign]
        assert svc._tick_monitored_tables(datetime.now(timezone.utc)) == 1


def _stub_idle_sources(svc, *, configs=None, products=0, tables=0):
    """Neutralise every due-ness source _tick consults so its return value
    depends only on what we inject. Trackers return a far-future next_run so
    active configs never actually fire during the assertion."""
    far_future = (datetime.now(timezone.utc) + timedelta(days=3650)).isoformat()
    svc._load_schedule_configs = lambda: configs or {}  # type: ignore[method-assign]
    svc._get_tracker = lambda name: {"next_run_at": far_future}  # type: ignore[method-assign]
    svc._tick_products = lambda now: products  # type: ignore[method-assign]
    svc._tick_monitored_tables = lambda now: tables  # type: ignore[method-assign]
    svc.refresh_scores_for_completed_runs = lambda now: None  # type: ignore[method-assign]


@pytest.mark.asyncio
class TestTickReportsActiveWork:
    async def test_idle_when_nothing_scheduled(self, make_scheduler):
        svc, _mocks = make_scheduler()
        _stub_idle_sources(svc)
        assert await svc._tick() is False

    async def test_active_for_non_manual_config(self, make_scheduler):
        svc, _mocks = make_scheduler()
        _stub_idle_sources(svc, configs={"s1": {"frequency": "daily"}})
        assert await svc._tick() is True

    async def test_manual_and_paused_configs_are_not_active(self, make_scheduler):
        svc, _mocks = make_scheduler()
        _stub_idle_sources(
            svc,
            configs={
                "m": {"frequency": "manual"},
                "p": {"frequency": "daily", "paused": True},
            },
        )
        assert await svc._tick() is False

    async def test_active_for_scheduled_product(self, make_scheduler):
        svc, _mocks = make_scheduler()
        _stub_idle_sources(svc, products=2)
        assert await svc._tick() is True

    async def test_active_for_scheduled_monitored_table(self, make_scheduler):
        svc, _mocks = make_scheduler()
        _stub_idle_sources(svc, tables=1)
        assert await svc._tick() is True

    async def test_failing_source_is_treated_as_active(self, make_scheduler):
        # A due-ness source that errors must not let the loop back off — that
        # could hide real scheduled work behind the longer idle interval.
        svc, _mocks = make_scheduler()
        _stub_idle_sources(svc)

        def _boom(now):
            raise RuntimeError("boom")

        svc._tick_products = _boom  # type: ignore[method-assign]
        assert await svc._tick() is True

    async def test_pending_score_run_keeps_tick_active(self, make_scheduler):
        # A completed-run score refresh rides the 60s tick, so a run still
        # awaiting its terminal row must hold the tight cadence even with nothing
        # scheduled — otherwise its scores stay stale for up to the idle interval.
        svc, _mocks = make_scheduler()
        _stub_idle_sources(svc)
        svc._pending_score_runs["r1"] = datetime.now(timezone.utc)
        assert await svc._tick() is True


class TestPollInterval:
    def test_active_uses_tight_cadence(self, make_scheduler):
        svc, _mocks = make_scheduler()
        assert svc._poll_interval_seconds(True) == _ACTIVE_POLL_SECONDS

    def test_idle_backs_off(self, make_scheduler):
        svc, _mocks = make_scheduler()
        assert svc._poll_interval_seconds(False) == _IDLE_POLL_SECONDS

    def test_idle_interval_is_longer_than_active(self):
        # The whole point: idle must poll less often so Lakebase can suspend.
        assert _IDLE_POLL_SECONDS > _ACTIVE_POLL_SECONDS


# ---------------------------------------------------------------------------
# Schedule scope (B2-52) — profiling_only / dq_only / profiling_and_dq
# branching in _tick_one_table / _tick_one_product plus the _submit_profile_run
# job-parameter contract.
# ---------------------------------------------------------------------------

_DUE_TRACKER_AT = "2026-05-01T09:00:00+00:00"
_DUE_NOW = datetime(2026, 5, 1, 9, 0, 5, tzinfo=timezone.utc)


def _prep_profiling_scheduler(svc):
    """Stub the SP view creation + job id so a profiling submit reaches jobs.run_now."""
    svc._job_id = "123"  # ``int(self._job_id)`` runs before jobs.run_now
    svc._create_view = create_autospec(
        svc._create_view, side_effect=lambda fqn: f"main.dqx_tmp.tmp_view_{fqn.replace('.', '_')}"
    )


class TestSubmitProfileRun:
    def test_builds_profile_task_parameters(self, make_scheduler):
        svc, _mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp")
        _prep_profiling_scheduler(svc)

        run_id = svc._submit_profile_run("c.s.orders", "scheduler:table:b1")

        assert svc._ws.jobs.run_now.call_count == 1
        params = svc._ws.jobs.run_now.call_args.kwargs["job_parameters"]
        assert params["task_type"] == "profile"
        assert params["view_fqn"] == "main.dqx_tmp.tmp_view_c_s_orders"
        assert params["requesting_user"] == "scheduler:table:b1"
        config = json.loads(params["config_json"])
        assert config["source_table_fqn"] == "c.s.orders"
        assert config["sample_limit"] == _PROFILE_SAMPLE_LIMIT
        assert isinstance(run_id, str) and run_id

    def test_raises_without_job_id(self, make_scheduler):
        svc, _mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp")
        svc._job_id = ""
        with pytest.raises(RuntimeError):
            svc._submit_profile_run("c.s.orders", "scheduler:table:b1")
        svc._ws.jobs.run_now.assert_not_called()


class TestTableScheduleKind:
    def test_dq_only_runs_dq_and_never_profiles(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        _prep_profiling_scheduler(svc)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", _DUE_TRACKER_AT)]
        br_service.run_binding.return_value = _binding_run_result()

        svc._tick_one_table(
            {
                "binding_id": "b1",
                "schedule_cron": "0 9 * * *",
                "schedule_tz": "UTC",
                "table_fqn": "c.s.t",
                "schedule_kind": "dq_only",
            },
            _DUE_NOW,
        )

        br_service.run_binding.assert_called_once()
        svc._ws.jobs.run_now.assert_not_called()
        assert mocks.oltp.upsert.call_args.kwargs["value_cols"]["status"] == "success"

    def test_profiling_only_profiles_and_never_runs_dq(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        _prep_profiling_scheduler(svc)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", _DUE_TRACKER_AT)]

        svc._tick_one_table(
            {
                "binding_id": "b1",
                "schedule_cron": "0 9 * * *",
                "schedule_tz": "UTC",
                "table_fqn": "c.s.t",
                "schedule_kind": "profiling_only",
            },
            _DUE_NOW,
        )

        br_service.run_binding.assert_not_called()
        assert svc._ws.jobs.run_now.call_count == 1
        assert svc._ws.jobs.run_now.call_args.kwargs["job_parameters"]["task_type"] == "profile"
        assert mocks.oltp.upsert.call_args.kwargs["value_cols"]["status"] == "success"

    def test_profiling_and_dq_runs_both(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        _prep_profiling_scheduler(svc)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", _DUE_TRACKER_AT)]
        br_service.run_binding.return_value = _binding_run_result()

        svc._tick_one_table(
            {
                "binding_id": "b1",
                "schedule_cron": "0 9 * * *",
                "schedule_tz": "UTC",
                "table_fqn": "c.s.t",
                "schedule_kind": "profiling_and_dq",
            },
            _DUE_NOW,
        )

        br_service.run_binding.assert_called_once()
        assert svc._ws.jobs.run_now.call_count == 1  # profiling submit
        assert mocks.oltp.upsert.call_args.kwargs["value_cols"]["status"] == "success"

    def test_missing_kind_defaults_to_dq_only(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        _prep_profiling_scheduler(svc)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", _DUE_TRACKER_AT)]
        br_service.run_binding.return_value = _binding_run_result()

        # No schedule_kind key at all → normalized to dq_only (DQ runs, profiling does not).
        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "table_fqn": "c.s.t"},
            _DUE_NOW,
        )

        br_service.run_binding.assert_called_once()
        svc._ws.jobs.run_now.assert_not_called()

    def test_profiling_and_dq_partial_when_profiling_fails(self, make_scheduler):
        svc, mocks, br_service = _make_table_scheduler(make_scheduler)
        _prep_profiling_scheduler(svc)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", _DUE_TRACKER_AT)]
        br_service.run_binding.return_value = _binding_run_result()
        svc._ws.jobs.run_now.side_effect = RuntimeError("job submit boom")

        svc._tick_one_table(
            {
                "binding_id": "b1",
                "schedule_cron": "0 9 * * *",
                "schedule_tz": "UTC",
                "table_fqn": "c.s.t",
                "schedule_kind": "profiling_and_dq",
            },
            _DUE_NOW,
        )

        br_service.run_binding.assert_called_once()
        assert mocks.oltp.upsert.call_args.kwargs["value_cols"]["status"] == "partial_failure"


class TestProductScheduleKind:
    def test_dq_only_runs_dq_and_never_profiles(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        _prep_profiling_scheduler(svc)
        mocks.oltp.query.return_value = [_tracker_row("product:prod1", _DUE_TRACKER_AT)]
        dp_service.run.return_value = DataProductRunResult(run_set_id="rs1", submitted=[], skipped=[])

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"},
            _DUE_NOW,
        )

        dp_service.run.assert_called_once()
        dp_service.member_table_fqns.assert_called_once_with("prod1")
        svc._ws.jobs.run_now.assert_not_called()

    def test_profiling_only_fans_out_profiling_per_member(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        _prep_profiling_scheduler(svc)
        mocks.oltp.query.return_value = [_tracker_row("product:prod1", _DUE_TRACKER_AT)]
        dp_service.member_table_fqns.return_value = ["c.s.t1", "c.s.t2"]

        svc._tick_one_product(
            {
                "product_id": "prod1",
                "schedule_cron": "0 9 * * *",
                "schedule_tz": "UTC",
                "schedule_kind": "profiling_only",
            },
            _DUE_NOW,
        )

        dp_service.run.assert_not_called()
        assert svc._ws.jobs.run_now.call_count == 2
        assert {c.kwargs["job_parameters"]["task_type"] for c in svc._ws.jobs.run_now.call_args_list} == {"profile"}
        assert mocks.oltp.upsert.call_args.kwargs["value_cols"]["status"] == "success"

    def test_profiling_and_dq_runs_dq_and_profiles_every_member(self, make_scheduler):
        svc, mocks, dp_service = _make_product_scheduler(make_scheduler)
        _prep_profiling_scheduler(svc)
        mocks.oltp.query.return_value = [_tracker_row("product:prod1", _DUE_TRACKER_AT)]
        dp_service.run.return_value = DataProductRunResult(
            run_set_id="rs1",
            submitted=[
                DataProductRunSubmission(
                    binding_id="b1", table_fqn="c.s.t1", run_id="r1", job_run_id=1, view_fqn="v1", binding_version=1
                )
            ],
            skipped=[],
        )
        dp_service.member_table_fqns.return_value = ["c.s.t1"]

        svc._tick_one_product(
            {
                "product_id": "prod1",
                "schedule_cron": "0 9 * * *",
                "schedule_tz": "UTC",
                "schedule_kind": "profiling_and_dq",
            },
            _DUE_NOW,
        )

        dp_service.run.assert_called_once()
        assert svc._ws.jobs.run_now.call_count == 1  # one member profiled
        assert mocks.oltp.upsert.call_args.kwargs["value_cols"]["status"] == "success"


# ---------------------------------------------------------------------------
# _trigger_run — view_fqn quoting for the task runner (Data Products fix)
# ---------------------------------------------------------------------------


class TestTriggerRunViewFqnQuoting:
    """The runner does ``spark.table(view_fqn)`` for row-level scheduled runs,
    so an exotic real table name must arrive backtick-quoted; simple names and
    synthetic SQL-check keys must stay byte-identical."""

    _DEFAULT_CHECKS = [{"check": {"function": "is_not_null", "arguments": {"column": "id"}}}]

    def _prepare(self, make_scheduler, table_fqn, *, checks=None):
        svc, _mocks = make_scheduler(catalog="main", schema="dqx")
        svc._job_id = "123"  # ``int(self._job_id)`` runs before jobs.run_now
        svc._resolve_scope = lambda cfg: [table_fqn]  # type: ignore[method-assign]
        svc._get_approved_rule = lambda fqn: {"checks": checks or self._DEFAULT_CHECKS}  # type: ignore[method-assign]
        svc._load_custom_metrics = lambda: []  # type: ignore[method-assign]
        return svc

    def _submitted_view_fqn(self, svc):
        svc._trigger_run("nightly", {}, "run")
        assert svc._ws.jobs.run_now.call_count == 1
        return svc._ws.jobs.run_now.call_args.kwargs["job_parameters"]["view_fqn"]

    def test_simple_fqn_passed_unquoted(self, make_scheduler):
        svc = self._prepare(make_scheduler, "main.default.orders")
        assert self._submitted_view_fqn(svc) == "main.default.orders"

    def test_exotic_fqn_is_backtick_quoted(self, make_scheduler):
        # Regression: a real UC schema/table literally named "'ftr_mv_test'"
        # (quote chars included) fails spark.table() unquoted, marking every
        # scheduled run FAILED. It must arrive backtick-quoted.
        fqn = "main.'ftr_mv_test'.'ftr_gold_mv_bkp'"
        svc = self._prepare(make_scheduler, fqn)
        assert self._submitted_view_fqn(svc) == "`main`.`'ftr_mv_test'`.`'ftr_gold_mv_bkp'`"

    def test_synthetic_sql_check_key_passed_raw(self, make_scheduler):
        # Cross-table SQL checks use the table-less synthetic namespace; the
        # runner builds a temp view from the embedded query and never
        # spark.table()s the key, so it must not be quoted.
        checks = [{"check": {"function": "sql_query", "arguments": {"query": "SELECT 1"}}}]
        svc = self._prepare(make_scheduler, "__sql_check__/my_check", checks=checks)
        svc._extract_sql_query = lambda entry_checks: "SELECT 1"  # type: ignore[method-assign]
        assert self._submitted_view_fqn(svc) == "__sql_check__/my_check"


# ---------------------------------------------------------------------------
# Score-cache refresh on observed run completion
# ---------------------------------------------------------------------------


def _make_score_scheduler(make_scheduler, **kwargs):
    score_cache = create_autospec(ScoreCacheService, instance=True)
    svc, mocks = make_scheduler(
        catalog="main",
        schema="dqx",
        tmp_schema="dqx_tmp",
        distinct_sql=True,
        score_cache_service=score_cache,
        **kwargs,
    )
    return svc, mocks, score_cache


def _active_runs(*app_run_ids: str) -> list:
    from databricks.sdk.service.jobs import BaseRun, JobParameter, RunLifeCycleState, RunState

    return [
        BaseRun(
            run_id=i + 1,
            job_parameters=[JobParameter(name="run_id", value=rid), JobParameter(name="task_type", value="scheduled")],
            state=RunState(life_cycle_state=RunLifeCycleState.RUNNING),
        )
        for i, rid in enumerate(app_run_ids)
    ]


class TestScoreRefreshUsesJobsApiForRunState:
    """Tracked runs reach the warehouse only once their job has finished.

    The scheduler used to look every tracked run up in ``dq_validation_runs``
    on every 60s tick until it found a terminal row — so a run that never
    wrote one kept the SQL warehouse awake for the 24h TTL. Run state now
    comes from the Jobs API; the warehouse is queried only for runs whose
    job has finished, and a finished run without a row is dropped.
    """

    NOW = datetime(2026, 5, 1, 9, 5, 0, tzinfo=timezone.utc)

    def _scheduler(self, make_scheduler):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler, job_id="7")
        mocks.sql.query.return_value = []
        return svc, mocks, score_cache

    def test_running_job_costs_no_warehouse_query(self, make_scheduler):
        svc, mocks, score_cache = self._scheduler(make_scheduler)
        svc._pending_score_runs["r1"] = self.NOW - timedelta(minutes=30)
        mocks.ws.jobs.list_runs.return_value = _active_runs("r1")

        svc.refresh_scores_for_completed_runs(self.NOW)

        mocks.sql.query.assert_not_called()
        score_cache.refresh_all_for_tables.assert_not_called()
        assert "r1" in svc._pending_score_runs
        mocks.ws.jobs.list_runs.assert_called_once_with(job_id=7, active_only=True, limit=25)

    def test_finished_job_is_looked_up_once_and_refreshed(self, make_scheduler):
        svc, mocks, score_cache = self._scheduler(make_scheduler)
        svc._pending_score_runs["r1"] = self.NOW - timedelta(seconds=30)
        mocks.ws.jobs.list_runs.return_value = _active_runs("r1")
        svc.refresh_scores_for_completed_runs(self.NOW)

        mocks.ws.jobs.list_runs.return_value = []  # job finished
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]
        svc._tick_active_runs_loaded = False
        svc.refresh_scores_for_completed_runs(self.NOW)

        mocks.sql.query.assert_called_once()
        score_cache.refresh_all_for_tables.assert_called_once_with(["main.sales.orders"])
        assert svc._pending_score_runs == {}

    def test_finished_job_without_a_terminal_row_is_dropped_after_a_second_lookup(self, make_scheduler):
        svc, mocks, _score_cache = self._scheduler(make_scheduler)
        svc._pending_score_runs["orphan"] = self.NOW - timedelta(minutes=10)
        mocks.ws.jobs.list_runs.return_value = []

        svc.refresh_scores_for_completed_runs(self.NOW)
        assert "orphan" in svc._pending_score_runs  # one empty lookup may just be lag
        svc.refresh_scores_for_completed_runs(self.NOW)
        assert svc._pending_score_runs == {}
        svc.refresh_scores_for_completed_runs(self.NOW)

        assert mocks.sql.query.call_count == 2

    def test_run_not_yet_listed_by_the_jobs_api_waits_out_the_grace_period(self, make_scheduler):
        svc, mocks, _score_cache = self._scheduler(make_scheduler)
        svc._pending_score_runs["new"] = self.NOW - timedelta(seconds=30)
        mocks.ws.jobs.list_runs.return_value = []

        svc.refresh_scores_for_completed_runs(self.NOW)
        mocks.sql.query.assert_not_called()

        svc.refresh_scores_for_completed_runs(self.NOW + timedelta(minutes=3))
        mocks.sql.query.assert_called_once()

    def test_jobs_api_failure_falls_back_to_checking_every_tracked_run(self, make_scheduler):
        svc, mocks, score_cache = self._scheduler(make_scheduler)
        svc._pending_score_runs["r1"] = self.NOW - timedelta(seconds=30)
        mocks.ws.jobs.list_runs.side_effect = RuntimeError("jobs api down")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]

        svc.refresh_scores_for_completed_runs(self.NOW)

        mocks.sql.query.assert_called_once()
        score_cache.refresh_all_for_tables.assert_called_once_with(["main.sales.orders"])


class TestScoreCacheRefreshOnCompletion:
    """The server-side completion trigger for the ``dq_score_cache`` refresh.

    The browser-side refresh-scores POST only fires when a user watches a
    run complete; the scheduler must therefore refresh the cache itself
    when a run it launched reaches its terminal ``dq_validation_runs``
    row — otherwise scheduled runs completing with no browser open leave
    the list scores stale/NULL forever.
    """

    NOW = datetime(2026, 5, 1, 9, 5, 0, tzinfo=timezone.utc)

    def test_completion_triggers_exactly_one_refresh_with_the_right_fqns(self, make_scheduler):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        svc._track_run_for_score_refresh("r2")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", ""), ("r2", "main.sales.customers", "")]

        svc.refresh_scores_for_completed_runs(self.NOW)

        score_cache.refresh_all_for_tables.assert_called_once_with(["main.sales.customers", "main.sales.orders"])
        # Completed runs are untracked — the next tick must not refresh again.
        assert svc._pending_score_runs == {}
        svc.refresh_scores_for_completed_runs(self.NOW)
        score_cache.refresh_all_for_tables.assert_called_once()

    def test_completion_also_denormalizes_run_timestamps(self, make_scheduler):
        # T-perf / B2-15: the same completion moment writes last_run_at /
        # last_profiled_at into the OLTP rows so no-browser runs still update
        # the overview "Last run" without the list path hitting the warehouse.
        monitored = create_autospec(MonitoredTableService, instance=True)
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler, monitored_table_service=monitored)
        svc._track_run_for_score_refresh("r1")
        svc._track_run_for_score_refresh("r2")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", ""), ("r2", "main.sales.customers", "")]

        svc.refresh_scores_for_completed_runs(self.NOW)

        monitored.refresh_run_timestamps.assert_called_once_with(["main.sales.customers", "main.sales.orders"])

    def test_timestamp_refresh_failure_is_swallowed(self, make_scheduler):
        monitored = create_autospec(MonitoredTableService, instance=True)
        monitored.refresh_run_timestamps.side_effect = RuntimeError("warehouse hiccup")
        svc, mocks, _score_cache = _make_score_scheduler(make_scheduler, monitored_table_service=monitored)
        svc._track_run_for_score_refresh("r1")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]

        # Best-effort: a timestamp-write failure must not raise out of the tick.
        svc.refresh_scores_for_completed_runs(self.NOW)
        monitored.refresh_run_timestamps.assert_called_once()

    def test_no_timestamp_refresh_without_collaborator(self, make_scheduler):
        svc, mocks, _score_cache = _make_score_scheduler(make_scheduler)  # no monitored_table_service
        svc._track_run_for_score_refresh("r1")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]
        # Must not raise when the collaborator is absent.
        svc.refresh_scores_for_completed_runs(self.NOW)

    def test_no_refresh_while_runs_are_still_running(self, make_scheduler):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        mocks.sql.query.return_value = []  # only the RUNNING placeholder exists

        svc.refresh_scores_for_completed_runs(self.NOW)

        score_cache.refresh_all_for_tables.assert_not_called()
        assert "r1" in svc._pending_score_runs  # re-checked next tick

    def test_partial_completion_refreshes_only_the_finished_run(self, make_scheduler):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        svc._track_run_for_score_refresh("r2")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]

        svc.refresh_scores_for_completed_runs(self.NOW)

        score_cache.refresh_all_for_tables.assert_called_once_with(["main.sales.orders"])
        assert set(svc._pending_score_runs) == {"r2"}

    def test_refresh_failure_is_swallowed_and_never_retried_in_a_loop(self, make_scheduler):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]
        score_cache.refresh_all_for_tables.side_effect = RuntimeError("warehouse hiccup")

        # Best-effort: must not raise out of the tick step.
        svc.refresh_scores_for_completed_runs(self.NOW)

        # The run stays untracked — a persistent warehouse failure must not
        # turn into an every-tick retry loop; the browser refresh or the
        # run's next completion catches up.
        assert svc._pending_score_runs == {}

    def test_synthetic_sql_check_keys_never_trigger_a_refresh(self, make_scheduler):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        mocks.sql.query.return_value = [("r1", "__sql_check__/my_check", "")]

        svc.refresh_scores_for_completed_runs(self.NOW)

        score_cache.refresh_all_for_tables.assert_not_called()
        assert svc._pending_score_runs == {}

    def test_noop_without_a_score_cache_service(self, make_scheduler):
        svc, mocks = make_scheduler(catalog="main", schema="dqx", tmp_schema="dqx_tmp", distinct_sql=True)

        svc._track_run_for_score_refresh("r1")
        assert svc._pending_score_runs == {}

        svc.refresh_scores_for_completed_runs(self.NOW)
        mocks.sql.query.assert_not_called()

    def test_runs_whose_terminal_row_never_lands_expire_after_the_ttl(self, make_scheduler, scheduler_caplog):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r_old")
        svc._pending_score_runs["r_old"] = self.NOW - _SCORE_REFRESH_TTL - timedelta(minutes=1)

        svc.refresh_scores_for_completed_runs(self.NOW)

        assert svc._pending_score_runs == {}
        mocks.sql.query.assert_not_called()  # nothing left to look up
        score_cache.refresh_all_for_tables.assert_not_called()
        assert "never reached a terminal state" in scheduler_caplog.text

    # -- recent-run-set sweep (P5.3) -------------------------------------------

    def test_sweep_tracks_unseen_runs_from_recent_run_sets(self, make_scheduler):
        """Manual UI runs (tab closed) mint run-set rows but were never in
        the scheduler's in-memory tracking — the sweep picks them up from
        the app DB so their completion refreshes the cache too."""
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [("r1",), ("r2",)]
        mocks.sql.query.return_value = []  # nothing terminal yet

        svc.refresh_scores_for_completed_runs(self.NOW)

        assert set(svc._pending_score_runs) == {"r1", "r2"}
        stmt = mocks.oltp.query.call_args[0][0]
        assert "dq_run_set_members" in stmt
        assert "dq_run_sets" in stmt
        assert "rs.source = 'approved'" in stmt  # draft runs never move published scores
        assert f"INTERVAL {_RUN_SET_SWEEP_WINDOW_DAYS} DAY" in stmt  # bounded window
        assert f"LIMIT {_RUN_SET_SWEEP_MAX_RUNS}" in stmt  # bounded rows

    def test_swept_run_completion_refreshes_once_and_never_reprocesses(self, make_scheduler):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [("r1",)]
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]

        svc.refresh_scores_for_completed_runs(self.NOW)

        score_cache.refresh_all_for_tables.assert_called_once_with(["main.sales.orders"])
        assert svc._pending_score_runs == {}

        # Next tick: the run-set row is still inside the 24h window, but
        # the run was already processed — no re-track, no second refresh.
        mocks.sql.query.return_value = []
        svc.refresh_scores_for_completed_runs(self.NOW)
        score_cache.refresh_all_for_tables.assert_called_once()
        assert svc._pending_score_runs == {}

    def test_sweep_never_double_tracks_scheduler_launched_runs(self, make_scheduler):
        svc, mocks, _score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        started = svc._pending_score_runs["r1"]
        mocks.oltp.query.return_value = [("r1",)]  # same run, via its run-set row
        mocks.sql.query.return_value = []

        svc.refresh_scores_for_completed_runs(self.NOW)

        assert set(svc._pending_score_runs) == {"r1"}
        assert svc._pending_score_runs["r1"] == started  # launch time not reset

    def test_seen_set_is_pruned_once_runs_leave_the_window(self, make_scheduler):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        mocks.oltp.query.return_value = [("r1",)]
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]
        svc.refresh_scores_for_completed_runs(self.NOW)
        assert "r1" in svc._seen_score_runs

        mocks.oltp.query.return_value = []  # window moved past r1's run set
        mocks.sql.query.return_value = []
        svc.refresh_scores_for_completed_runs(self.NOW)
        assert svc._seen_score_runs == set()  # bounded across weeks of uptime

    def test_pending_runs_without_run_set_rows_survive_the_prune(self, make_scheduler):
        """Scope-config launches don't mint run sets; while pending they
        must stay tracked (and seen) even though the window never lists
        them."""
        svc, mocks, _score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        mocks.oltp.query.return_value = []
        mocks.sql.query.return_value = []

        svc.refresh_scores_for_completed_runs(self.NOW)

        assert "r1" in svc._pending_score_runs
        assert "r1" in svc._seen_score_runs

    def test_sweep_failure_is_isolated_from_the_completion_pass(self, make_scheduler, scheduler_caplog):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        mocks.oltp.query.side_effect = RuntimeError("postgres down")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]

        svc.refresh_scores_for_completed_runs(self.NOW)  # must not raise

        score_cache.refresh_all_for_tables.assert_called_once_with(["main.sales.orders"])
        assert "sweep" in scheduler_caplog.text.lower()

    # -- startup reconcile (P5.3) ---------------------------------------------

    def test_first_pass_reconciles_every_monitored_table_once(self, make_scheduler):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler, reconcile_scores_on_start=True)
        score_cache.list_monitored_table_fqns.return_value = ["main.sales.orders", "main.hr.people"]
        score_cache.refresh_all_for_tables.return_value = (2, 1)

        svc.refresh_scores_for_completed_runs(self.NOW)

        score_cache.refresh_all_for_tables.assert_called_once_with(["main.hr.people", "main.sales.orders"])
        # Reconciled this boot — the next pass must not reconcile again.
        svc.refresh_scores_for_completed_runs(self.NOW)
        score_cache.refresh_all_for_tables.assert_called_once()
        score_cache.list_monitored_table_fqns.assert_called_once()

    def test_reconcile_supersedes_the_per_run_refresh_for_boot_backlog_runs(self, make_scheduler):
        """A run completing on the reconcile pass is folded into the SAME
        batched recompute (union of monitored + completed-run fqns) — boot
        never runs the warehouse recompute twice for the same tables."""
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler, reconcile_scores_on_start=True)
        score_cache.list_monitored_table_fqns.return_value = ["main.sales.orders"]
        score_cache.refresh_all_for_tables.return_value = (2, 0)
        svc._track_run_for_score_refresh("r1")
        mocks.sql.query.return_value = [("r1", "legacy.scope.table", "")]  # not a monitored table

        svc.refresh_scores_for_completed_runs(self.NOW)

        score_cache.refresh_all_for_tables.assert_called_once_with(["legacy.scope.table", "main.sales.orders"])
        assert svc._pending_score_runs == {}

    def test_reconcile_runs_even_with_no_pending_runs(self, make_scheduler):
        """The whole point of the reconcile: a cold boot with nothing in
        flight still heals stale/NULL cache rows (and the global mean)."""
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler, reconcile_scores_on_start=True)
        score_cache.list_monitored_table_fqns.return_value = []
        score_cache.refresh_all_for_tables.return_value = (0, 0)

        svc.refresh_scores_for_completed_runs(self.NOW)

        # Zero monitored tables still refreshes the derived global row.
        score_cache.refresh_all_for_tables.assert_called_once_with([])

    def test_reconcile_failure_retries_next_pass_then_gives_up_after_the_cap(self, make_scheduler, scheduler_caplog):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler, reconcile_scores_on_start=True)
        score_cache.list_monitored_table_fqns.return_value = ["main.sales.orders"]
        score_cache.refresh_all_for_tables.side_effect = RuntimeError("warehouse down")

        for _ in range(_SCORE_RECONCILE_MAX_ATTEMPTS):
            svc.refresh_scores_for_completed_runs(self.NOW)  # must not raise
        assert score_cache.refresh_all_for_tables.call_count == _SCORE_RECONCILE_MAX_ATTEMPTS

        # Budget exhausted: no further reconcile attempts this boot, and the
        # normal per-run refresh path resumes.
        score_cache.refresh_all_for_tables.side_effect = None
        score_cache.refresh_all_for_tables.return_value = (1, 0)
        svc._track_run_for_score_refresh("r1")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]
        svc.refresh_scores_for_completed_runs(self.NOW)
        assert score_cache.refresh_all_for_tables.call_count == _SCORE_RECONCILE_MAX_ATTEMPTS + 1
        assert score_cache.refresh_all_for_tables.call_args[0][0] == ["main.sales.orders"]
        assert "reconcile" in scheduler_caplog.text

    def test_reconcile_off_by_default_preserves_the_per_run_refresh(self, make_scheduler):
        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        svc.refresh_scores_for_completed_runs(self.NOW)
        score_cache.list_monitored_table_fqns.assert_not_called()
        score_cache.refresh_all_for_tables.assert_not_called()

    # -- launch-path tracking ------------------------------------------------

    def test_table_tick_tracks_its_launched_run(self, make_scheduler):
        br_service = create_autospec(BindingRunService, instance=True)
        svc, mocks, _score_cache = _make_score_scheduler(make_scheduler, binding_run_service=br_service)
        mocks.oltp.query.return_value = [_tracker_row("table:b1", "2026-05-01T09:00:00+00:00")]
        br_service.run_binding.return_value = _binding_run_result()

        svc._tick_one_table(
            {"binding_id": "b1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"},
            self.NOW,
        )

        assert set(svc._pending_score_runs) == {"r1"}

    def test_product_tick_tracks_every_submitted_member_run(self, make_scheduler):
        dp_service = create_autospec(DataProductService, instance=True)
        svc, mocks, _score_cache = _make_score_scheduler(make_scheduler, data_product_service=dp_service)
        mocks.oltp.query.return_value = [_tracker_row("product:prod1", "2026-05-01T09:00:00+00:00")]
        dp_service.run.return_value = DataProductRunResult(
            run_set_id="rs1",
            submitted=[
                DataProductRunSubmission(
                    binding_id="b1",
                    table_fqn="c.s.t1",
                    run_id="r1",
                    job_run_id=1,
                    view_fqn="c.tmp.v1",
                    binding_version=1,
                ),
                DataProductRunSubmission(
                    binding_id="b2",
                    table_fqn="c.s.t2",
                    run_id="r2",
                    job_run_id=2,
                    view_fqn="c.tmp.v2",
                    binding_version=1,
                ),
            ],
            skipped=[],
        )

        svc._tick_one_product(
            {"product_id": "prod1", "schedule_cron": "0 9 * * *", "schedule_tz": "UTC", "schedule_kind": "dq_only"},
            self.NOW,
        )

        assert set(svc._pending_score_runs) == {"r1", "r2"}

    def test_scope_config_trigger_tracks_real_tables_but_not_synthetic_keys(self, make_scheduler):
        svc, _mocks, _score_cache = _make_score_scheduler(make_scheduler)
        svc._job_id = "123"
        svc._resolve_scope = lambda cfg: ["main.default.orders", "__sql_check__/my_check"]  # type: ignore[method-assign]
        svc._get_approved_rule = lambda fqn: {  # type: ignore[method-assign]
            "checks": (
                [{"check": {"function": "sql_query", "arguments": {"query": "SELECT 1"}}}]
                if fqn.startswith("__sql_check__/")
                else [{"check": {"function": "is_not_null", "arguments": {"column": "id"}}}]
            )
        }
        svc._load_custom_metrics = lambda: []  # type: ignore[method-assign]

        errors, submitted = svc._trigger_run("nightly", {}, "run")

        assert errors == []
        assert submitted == ["run_0", "run_1"]
        assert svc._ws.jobs.run_now.call_count == 2
        # Only the real table's run (index 0) is tracked — the synthetic
        # cross-table key has no score-cache row to refresh.
        assert set(svc._pending_score_runs) == {"run_0"}

    # -- tick integration ----------------------------------------------------

    def test_tick_runs_the_refresh_step_and_isolates_its_failure(self, make_scheduler):
        import asyncio

        svc, mocks, score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        mocks.oltp.query.return_value = []  # no schedule configs
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]

        asyncio.run(svc._tick())
        score_cache.refresh_all_for_tables.assert_called_once_with(["main.sales.orders"])

        # And a hard failure inside the step never breaks the tick.
        svc._track_run_for_score_refresh("r2")
        score_cache.refresh_all_for_tables.side_effect = RuntimeError("boom")
        asyncio.run(svc._tick())  # must not raise


# ---------------------------------------------------------------------------
# _drop_completed_run_views — prompt (~60s) view cleanup via scheduler tick
# ---------------------------------------------------------------------------


class TestDropCompletedRunViews:
    """The scheduler drops tmp_view_* FQNs observed terminal this tick."""

    def test_drops_tmp_view(self, gc_scheduler):
        svc, mocks = gc_scheduler
        svc._drop_completed_run_views(["dqx.dqx_studio_tmp.tmp_view_abc123def456"])
        executed = [c.args[0] for c in mocks.tmp.execute.call_args_list]
        assert any("DROP VIEW IF EXISTS" in s and "tmp_view_abc123def456" in s for s in executed)

    def test_skips_non_tmp_view_fqn(self, gc_scheduler):
        svc, mocks = gc_scheduler
        svc._drop_completed_run_views(["`dqx`.`sales`.`orders`"])
        mocks.tmp.execute.assert_not_called()

    def test_drop_failure_swallowed(self, gc_scheduler):
        svc, mocks = gc_scheduler
        mocks.tmp.execute.side_effect = RuntimeError("PERMISSION_DENIED")
        svc._drop_completed_run_views(["dqx.dqx_studio_tmp.tmp_view_abc123def456"])  # must not raise

    def test_empty_list_is_noop(self, gc_scheduler):
        svc, mocks = gc_scheduler
        svc._drop_completed_run_views([])
        mocks.tmp.execute.assert_not_called()

    def test_malformed_fqn_skipped(self, gc_scheduler):
        svc, mocks = gc_scheduler
        # Two-part name isn't a valid 3-part FQN — must not raise, must not DROP.
        svc._drop_completed_run_views(["tmp_view_bad"])
        mocks.tmp.execute.assert_not_called()


# ---------------------------------------------------------------------------
# _collect_completed_score_run_fqns — view_fqn buffering
# ---------------------------------------------------------------------------


class TestCollectCompletedScoreRunFqnsBuffersViewFqns:
    """_collect_completed_score_run_fqns must fill _completed_view_fqns_buffer."""

    NOW = datetime(2026, 5, 1, 9, 5, 0, tzinfo=timezone.utc)

    def test_buffers_view_fqn_of_completed_run(self, make_scheduler):
        svc, mocks, _score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "dqx.dqx_studio_tmp.tmp_view_abc123")]

        result = svc._collect_completed_score_run_fqns(self.NOW)

        assert "main.sales.orders" in result
        assert "dqx.dqx_studio_tmp.tmp_view_abc123" in svc._completed_view_fqns_buffer

    def test_buffer_cleared_at_start_of_each_collect(self, make_scheduler):
        svc, mocks, _score_cache = _make_score_scheduler(make_scheduler)
        # Prime with a stale value from a previous tick.
        svc._completed_view_fqns_buffer = ["stale.view.fqn"]
        svc._track_run_for_score_refresh("r1")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", "")]

        svc._collect_completed_score_run_fqns(self.NOW)

        assert "stale.view.fqn" not in svc._completed_view_fqns_buffer

    def test_null_view_fqn_not_buffered(self, make_scheduler):
        svc, mocks, _score_cache = _make_score_scheduler(make_scheduler)
        svc._track_run_for_score_refresh("r1")
        mocks.sql.query.return_value = [("r1", "main.sales.orders", None)]

        svc._collect_completed_score_run_fqns(self.NOW)

        assert svc._completed_view_fqns_buffer == []
