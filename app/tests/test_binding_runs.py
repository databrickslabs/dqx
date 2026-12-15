"""Tests for :class:`BindingRunService` — the Data Products Task 3 run endpoint.

Drives ``run_binding`` against mocked collaborators (``MonitoredTableService``,
``MonitoredTableVersionService``, ``Materializer``, ``ViewService``,
``JobService``, ``RunSetService``, ``AppSettingsService``) so no Spark or
workspace is needed. Covers the design spec §4.1 resolution matrix (draft
render / pinned snapshot / latest-approved snapshot / never-approved 409 /
missing-snapshot 422), the synthetic ``__sql_check__/`` cross-table
dispatch, run-set minting vs. joining, and that the submitted config
carries EXACTLY the resolved checks.
"""

from unittest.mock import Mock, create_autospec

import pytest
from pyspark.sql import SparkSession

from databricks_labs_dqx_app.backend.registry_models import MonitoredTable
from databricks_labs_dqx_app.backend.services.app_settings_service import (
    DRAFT_RUN_SAMPLE_LIMIT_DEFAULT,
    AppSettingsService,
)
from databricks_labs_dqx_app.backend.services.binding_run_service import (
    BindingNotFoundError,
    BindingRunError,
    BindingRunService,
    ConcurrentScanError,
    IncrementalNotAllowedError,
    MissingSnapshotError,
    NeverApprovedError,
    NoNewVersionsError,
)
from databricks_labs_dqx_app.backend.services.incremental_planner import HistoryEntry
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor
from databricks_labs_dqx_app.backend.services.job_service import JobService
from databricks_labs_dqx_app.backend.services.materializer import Materializer
from databricks_labs_dqx_app.backend.services.monitored_table_service import MonitoredTableDetail, MonitoredTableService
from databricks_labs_dqx_app.backend.services.monitored_table_versions import MonitoredTableVersionService
from databricks_labs_dqx_app.backend.services.run_sets import RunSetService
from databricks_labs_dqx_app.backend.services.view_service import ViewService

_RUNS_TABLE = "dqx_test.dqx_app_test.dq_validation_runs"
_CHECKS = [{"check": {"function": "is_not_null", "arguments": {"column": "id"}}}]
_SCHEMA_CHECKS = [
    {
        "name": "schema_matches",
        "check": {"function": "has_valid_schema", "arguments": {"expected_schema": "id BIGINT"}},
    },
    {"check": {"function": "has_valid_schema", "arguments": {"expected_schema": "id BIGINT, amount DOUBLE"}}},
]
_JSON_SCHEMA_CHECKS = [
    {"check": {"function": "has_valid_json_schema", "arguments": {"column": "payload", "schema": "id BIGINT"}}},
]


def _detail(
    binding_id: str = "b1",
    table_fqn: str = "cat.schema.tbl",
    version: int = 2,
) -> MonitoredTableDetail:
    return MonitoredTableDetail(table=MonitoredTable(binding_id=binding_id, table_fqn=table_fqn, version=version))


@pytest.fixture
def monitored_tables():
    return create_autospec(MonitoredTableService, instance=True)


@pytest.fixture
def version_service():
    return create_autospec(MonitoredTableVersionService, instance=True)


@pytest.fixture
def materializer():
    return create_autospec(Materializer, instance=True)


@pytest.fixture
def view_service():
    mock = create_autospec(ViewService, instance=True)
    mock.create_view.return_value = "dqx_studio_tmp.tmp_view_1"
    mock.create_view_from_sql.return_value = "dqx_studio_tmp.tmp_view_2"
    mock.latest_version.return_value = None
    return mock


@pytest.fixture
def job_service():
    mock = create_autospec(JobService, instance=True)
    mock.submit_run.return_value = 555
    return mock


@pytest.fixture
def run_set_service():
    mock = create_autospec(RunSetService, instance=True)
    mock.create.return_value = "rs-new"
    return mock


@pytest.fixture
def settings_service():
    mock = create_autospec(AppSettingsService, instance=True)
    mock.get_custom_metrics.return_value = []
    mock.get_draft_run_sample_limit.return_value = None  # unset → compiled-in default
    return mock


@pytest.fixture
def service(
    monitored_tables, version_service, materializer, view_service, job_service, run_set_service, settings_service
):
    return BindingRunService(
        monitored_tables=monitored_tables,
        version_service=version_service,
        materializer=materializer,
        view_service=view_service,
        job_service=job_service,
        run_set_service=run_set_service,
        settings_service=settings_service,
        runs_table=_RUNS_TABLE,
    )


class TestResolutionMatrix:
    def test_binding_not_found_raises(self, service, monitored_tables):
        monitored_tables.get.return_value = None
        with pytest.raises(BindingNotFoundError):
            service.run_binding("missing", source="draft", version=None, user_email="alice@x")

    def test_draft_source_renders_live_checks_with_null_binding_version(
        self, service, monitored_tables, materializer, run_set_service
    ):
        monitored_tables.get.return_value = _detail(version=0)  # never approved — draft still works
        materializer.render_binding_checks.return_value = _CHECKS

        result = service.run_binding("b1", source="draft", version=None, user_email="alice@x")

        materializer.render_binding_checks.assert_called_once_with("b1", rule_ids=None)
        run_set_service.add_member.assert_called_once_with("rs-new", result.run_id, "b1", None)

    def test_pinned_version_resolves_that_snapshot(self, service, monitored_tables, version_service, run_set_service):
        monitored_tables.get.return_value = _detail(version=5)
        version_service.get_checks.return_value = _CHECKS

        result = service.run_binding("b1", source="approved", version=3, user_email="alice@x")

        version_service.get_checks.assert_called_once_with("b1", 3)
        run_set_service.add_member.assert_called_once_with("rs-new", result.run_id, "b1", 3)

    def test_latest_approved_uses_binding_version(self, service, monitored_tables, version_service, run_set_service):
        monitored_tables.get.return_value = _detail(version=4)
        version_service.get_checks.return_value = _CHECKS

        result = service.run_binding("b1", source="approved", version=None, user_email="alice@x")

        version_service.get_checks.assert_called_once_with("b1", 4)
        run_set_service.add_member.assert_called_once_with("rs-new", result.run_id, "b1", 4)

    def test_never_approved_latest_raises_409_error(self, service, monitored_tables):
        monitored_tables.get.return_value = _detail(version=0)
        with pytest.raises(NeverApprovedError):
            service.run_binding("b1", source="approved", version=None, user_email="alice@x")

    def test_missing_snapshot_raises_422_error(self, service, monitored_tables, version_service):
        monitored_tables.get.return_value = _detail(version=5)
        version_service.get_checks.side_effect = LookupError("no snapshot")
        with pytest.raises(MissingSnapshotError):
            service.run_binding("b1", source="approved", version=9, user_email="alice@x")

    def test_empty_resolved_checks_raises(self, service, monitored_tables, version_service):
        monitored_tables.get.return_value = _detail(version=2)
        version_service.get_checks.return_value = []
        with pytest.raises(BindingRunError):
            service.run_binding("b1", source="approved", version=2, user_email="alice@x")


class TestSubmission:
    def test_submits_the_resolved_checks_plus_provenance_tags(
        self, service, monitored_tables, version_service, job_service
    ):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS

        service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        _, kwargs = job_service.submit_run.call_args
        submitted = kwargs["config"]["checks"]
        # The functional payload is exactly the resolved checks; the only
        # addition is the uniform run-provenance user_metadata stamp.
        assert [{k: v for k, v in c.items() if k != "user_metadata"} for c in submitted] == _CHECKS
        assert all(c["user_metadata"] == {"run_mode": "published", "binding_version": "2"} for c in submitted)
        assert kwargs["config"]["source_table_fqn"] == "cat.schema.tbl"
        assert kwargs["config"]["is_sql_check"] is False
        assert kwargs["requesting_user"] == "alice@x"

    def test_creates_view_and_returns_view_fqn(self, service, monitored_tables, version_service, view_service):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS

        result = service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        view_service.create_view.assert_called_once_with("cat.schema.tbl")
        assert result.view_fqn == "dqx_studio_tmp.tmp_view_1"
        assert result.job_run_id == 555

    def test_mints_run_set_when_none_supplied(self, service, monitored_tables, version_service, run_set_service):
        monitored_tables.get.return_value = _detail(version=2)
        version_service.get_checks.return_value = _CHECKS

        result = service.run_binding("b1", source="approved", version=2, user_email="alice@x", trigger="manual")

        run_set_service.create.assert_called_once_with(
            product_id=None, product_version=None, source="approved", trigger="manual", created_by="alice@x"
        )
        assert result.run_set_id == "rs-new"

    def test_joins_supplied_run_set_without_minting(self, service, monitored_tables, version_service, run_set_service):
        monitored_tables.get.return_value = _detail(version=2)
        version_service.get_checks.return_value = _CHECKS

        result = service.run_binding("b1", source="approved", version=2, user_email="alice@x", run_set_id="rs-existing")

        run_set_service.create.assert_not_called()
        assert result.run_set_id == "rs-existing"
        run_set_service.add_member.assert_called_once_with("rs-existing", result.run_id, "b1", 2)

    def test_run_set_member_id_matches_the_submitted_job_run_id(
        self, service, monitored_tables, version_service, job_service, run_set_service
    ):
        # The scheduler matches swept run-set members against the Jobs API's
        # active runs by the ``run_id`` job parameter, so the two must be the
        # same id or a still-running member is looked up in Delta every tick.
        monitored_tables.get.return_value = _detail(version=2)
        version_service.get_checks.return_value = _CHECKS

        service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        _, submit_kwargs = job_service.submit_run.call_args
        member_run_id = run_set_service.add_member.call_args.args[1]
        assert member_run_id == submit_kwargs["run_id"]

    def test_records_dryrun_started(self, service, monitored_tables, version_service, job_service):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS

        result = service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        job_service.record_dryrun_started.assert_called_once_with(
            table=_RUNS_TABLE,
            run_id=result.run_id,
            requesting_user="alice@x",
            source_table_fqn="cat.schema.tbl",
            view_fqn="dqx_studio_tmp.tmp_view_1",
            sample_size=0,
            run_type="dryrun",
            job_run_id=555,
        )

    def test_manual_trigger_persists_dryrun_run_type(self, service, monitored_tables, version_service, job_service):
        """A UI-triggered run is recorded as ``dryrun`` (rendered "Manual")."""
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS

        service.run_binding("b1", source="approved", version=2, user_email="alice@x", trigger="manual")

        _, submit_kwargs = job_service.submit_run.call_args
        assert submit_kwargs["config"]["run_type"] == "dryrun"
        _, started_kwargs = job_service.record_dryrun_started.call_args
        assert started_kwargs["run_type"] == "dryrun"

    def test_rule_ids_filters_approved_checks(self, service, monitored_tables, version_service, job_service):
        checks = [
            {
                "check": {"function": "is_not_null", "arguments": {"column": "id"}},
                "user_metadata": {"registry_rule_id": "rule-a"},
            },
            {
                "check": {"function": "is_not_null", "arguments": {"column": "name"}},
                "user_metadata": {"registry_rule_id": "rule-b"},
            },
        ]
        monitored_tables.get.return_value = _detail(version=2)
        version_service.get_checks.return_value = checks

        service.run_binding("b1", source="approved", version=2, user_email="alice@x", rule_ids=["rule-a"])

        _, kwargs = job_service.submit_run.call_args
        submitted = kwargs["config"]["checks"]
        assert len(submitted) == 1
        assert submitted[0]["user_metadata"]["registry_rule_id"] == "rule-a"

    def test_rule_ids_passed_to_draft_render(self, service, monitored_tables, materializer, job_service):
        monitored_tables.get.return_value = _detail(version=0, table_fqn="cat.schema.tbl")
        materializer.render_binding_checks.return_value = _CHECKS

        service.run_binding("b1", source="draft", version=None, user_email="alice@x", rule_ids=["rule-x"])

        materializer.render_binding_checks.assert_called_once_with("b1", rule_ids=["rule-x"])

    def test_scheduled_trigger_persists_scheduled_run_type(
        self, service, monitored_tables, version_service, job_service
    ):
        """A scheduler-fired run threads ``run_type='scheduled'`` into the job
        config and the RUNNING placeholder so Runs History shows "Scheduled"."""
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS

        service.run_binding("b1", source="approved", version=2, user_email="scheduler", trigger="scheduled")

        _, submit_kwargs = job_service.submit_run.call_args
        assert submit_kwargs["config"]["run_type"] == "scheduled"
        _, started_kwargs = job_service.record_dryrun_started.call_args
        assert started_kwargs["run_type"] == "scheduled"

    def test_submit_failure_drops_the_temp_view(
        self, service, monitored_tables, version_service, job_service, view_service
    ):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS
        job_service.submit_run.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError):
            service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        view_service.drop_view.assert_called_once_with("dqx_studio_tmp.tmp_view_1")

    def test_approved_defaults_to_full_table(self, service, monitored_tables, version_service, job_service):
        """An approved run with no caller sample size scans the whole table."""
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS

        service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        _, submit_kwargs = job_service.submit_run.call_args
        assert submit_kwargs["config"]["sample_size"] == 0
        _, started_kwargs = job_service.record_dryrun_started.call_args
        assert started_kwargs["sample_size"] == 0

    def test_manual_approved_uses_caller_sample_size(self, service, monitored_tables, version_service, job_service):
        """A user asking "Run now" on N rows gets a sampled published run.

        The size lands in both the job config and the run row so Runs
        History shows what was actually scanned.
        """
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS

        service.run_binding("b1", source="approved", version=2, user_email="alice@x", trigger="manual", sample_size=250)

        _, submit_kwargs = job_service.submit_run.call_args
        assert submit_kwargs["config"]["sample_size"] == 250
        _, started_kwargs = job_service.record_dryrun_started.call_args
        assert started_kwargs["sample_size"] == 250

    def test_scheduled_approved_uses_the_schedules_sample_size(
        self, service, monitored_tables, version_service, job_service
    ):
        """A schedule carrying a run scope samples, like a manual run does.

        The scheduler passes the schedule's own ``schedule_sample_size``; a
        schedule that never set one passes None and lands on a full table via
        :meth:`test_approved_defaults_to_full_table`.
        """
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS

        service.run_binding(
            "b1", source="approved", version=2, user_email="scheduler", trigger="scheduled", sample_size=250
        )

        _, submit_kwargs = job_service.submit_run.call_args
        assert submit_kwargs["config"]["sample_size"] == 250
        _, started_kwargs = job_service.record_dryrun_started.call_args
        assert started_kwargs["sample_size"] == 250

    def test_draft_uses_caller_sample_size(self, service, monitored_tables, materializer, job_service):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=0)
        materializer.render_binding_checks.return_value = _CHECKS

        service.run_binding("b1", source="draft", version=None, user_email="alice@x", sample_size=250)

        _, submit_kwargs = job_service.submit_run.call_args
        assert submit_kwargs["config"]["sample_size"] == 250
        _, started_kwargs = job_service.record_dryrun_started.call_args
        assert started_kwargs["sample_size"] == 250

    def test_draft_sample_size_zero_means_unlimited(self, service, monitored_tables, materializer, job_service):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=0)
        materializer.render_binding_checks.return_value = _CHECKS

        service.run_binding("b1", source="draft", version=None, user_email="alice@x", sample_size=0)

        _, submit_kwargs = job_service.submit_run.call_args
        assert submit_kwargs["config"]["sample_size"] == 0

    def test_draft_defaults_to_the_whole_table_when_sample_size_omitted(
        self, service, monitored_tables, materializer, job_service
    ):
        """With no caller sample_size and no admin setting, a draft run scans the
        whole table (0 = unlimited) so its pass rate describes the table."""
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=0)
        materializer.render_binding_checks.return_value = _CHECKS

        service.run_binding("b1", source="draft", version=None, user_email="alice@x")

        _, submit_kwargs = job_service.submit_run.call_args
        assert submit_kwargs["config"]["sample_size"] == DRAFT_RUN_SAMPLE_LIMIT_DEFAULT
        assert submit_kwargs["config"]["sample_size"] == 0

    def test_draft_uses_configured_limit_when_admin_set_it(
        self, service, monitored_tables, materializer, job_service, settings_service
    ):
        """Draft runs with no caller sample_size resolve the admin-configured
        limit (not the compiled-in default) — the source-of-truth guard so the
        backend honours the admin knob even if the UI omits the size."""
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=0)
        materializer.render_binding_checks.return_value = _CHECKS
        settings_service.get_draft_run_sample_limit.return_value = 500

        service.run_binding("b1", source="draft", version=None, user_email="alice@x")

        _, submit_kwargs = job_service.submit_run.call_args
        assert submit_kwargs["config"]["sample_size"] == 500
        _, started_kwargs = job_service.record_dryrun_started.call_args
        assert started_kwargs["sample_size"] == 500

    def test_draft_configured_zero_means_unlimited_when_sample_size_omitted(
        self, service, monitored_tables, materializer, job_service, settings_service
    ):
        """An admin who sets the limit to 0 (whole table) is honoured on draft
        runs — 0 is a real configured value, distinct from 'unset' (→ 1000)."""
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=0)
        materializer.render_binding_checks.return_value = _CHECKS
        settings_service.get_draft_run_sample_limit.return_value = 0

        service.run_binding("b1", source="draft", version=None, user_email="alice@x")

        _, submit_kwargs = job_service.submit_run.call_args
        assert submit_kwargs["config"]["sample_size"] == 0

    def test_approved_does_not_consult_the_draft_sample_limit(
        self, service, monitored_tables, version_service, settings_service
    ):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS

        service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        settings_service.get_draft_run_sample_limit.assert_not_called()


class TestRunProvenanceStamping:
    """Task P3.3 — every submitted check carries uniform run-provenance tags.

    The frozen runner's ``_aggregate_rule_labels`` keeps only user_metadata
    keys with the SAME value on every check, so a uniform per-check stamp is
    what carries ``run_mode`` / ``binding_version`` into the run-level
    ``dq_metrics.user_metadata`` map (the score views read it back out).
    The tags never touch name/criticality/function/arguments/filter, so the
    run's ``rule_set_fingerprint`` is unchanged (user_metadata does not
    participate in ``compute_rule_fingerprint``).
    """

    def _submitted_checks(self, job_service) -> list[dict]:
        _, kwargs = job_service.submit_run.call_args
        return kwargs["config"]["checks"]

    def test_draft_run_stamps_run_mode_draft_without_binding_version(
        self, service, monitored_tables, materializer, job_service
    ):
        monitored_tables.get.return_value = _detail(version=0)
        materializer.render_binding_checks.return_value = _CHECKS

        service.run_binding("b1", source="draft", version=None, user_email="alice@x")

        for check in self._submitted_checks(job_service):
            assert check["user_metadata"]["run_mode"] == "draft"
            assert "binding_version" not in check["user_metadata"]

    def test_approved_run_stamps_run_mode_published_and_pinned_version(
        self, service, monitored_tables, version_service, job_service
    ):
        monitored_tables.get.return_value = _detail(version=5)
        version_service.get_checks.return_value = _CHECKS

        service.run_binding("b1", source="approved", version=3, user_email="alice@x")

        for check in self._submitted_checks(job_service):
            assert check["user_metadata"]["run_mode"] == "published"
            assert check["user_metadata"]["binding_version"] == "3"

    def test_latest_approved_stamps_the_binding_version(self, service, monitored_tables, version_service, job_service):
        monitored_tables.get.return_value = _detail(version=4)
        version_service.get_checks.return_value = _CHECKS

        service.run_binding("b1", source="approved", version=None, user_email="alice@x")

        for check in self._submitted_checks(job_service):
            assert check["user_metadata"]["binding_version"] == "4"

    def test_existing_user_metadata_is_preserved_and_uniform_across_checks(
        self, service, monitored_tables, version_service, job_service
    ):
        monitored_tables.get.return_value = _detail(version=2)
        version_service.get_checks.return_value = [
            {
                "name": "c1",
                "check": {"function": "is_not_null", "arguments": {"column": "id"}},
                "user_metadata": {"severity": "High", "dimension": "Completeness"},
            },
            {
                "name": "c2",
                "check": {"function": "is_not_null", "arguments": {"column": "name"}},
            },
        ]

        service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        submitted = self._submitted_checks(job_service)
        assert submitted[0]["user_metadata"] == {
            "severity": "High",
            "dimension": "Completeness",
            "run_mode": "published",
            "binding_version": "2",
        }
        # A check with no prior metadata still gets the full uniform stamp —
        # required for the runner's intersection to keep the keys.
        assert submitted[1]["user_metadata"] == {"run_mode": "published", "binding_version": "2"}

    def test_stamping_never_mutates_the_resolved_snapshot(
        self, service, monitored_tables, version_service, job_service
    ):
        monitored_tables.get.return_value = _detail(version=2)
        snapshot = [
            {
                "name": "c1",
                "check": {"function": "is_not_null", "arguments": {"column": "id"}},
                "user_metadata": {"severity": "High"},
            }
        ]
        version_service.get_checks.return_value = snapshot

        service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        # The stored snapshot object handed back by the version service is
        # untouched — stamping is copy-on-write.
        assert snapshot == [
            {
                "name": "c1",
                "check": {"function": "is_not_null", "arguments": {"column": "id"}},
                "user_metadata": {"severity": "High"},
            }
        ]
        assert self._submitted_checks(job_service)[0] is not snapshot[0]

    def test_stamping_does_not_change_the_rule_set_fingerprint(
        self, service, monitored_tables, version_service, job_service
    ):
        # user_metadata does not participate in compute_rule_fingerprint, so
        # a draft and published run of identical rules fingerprint the same.
        from databricks.labs.dqx.rule_fingerprint import compute_rule_set_fingerprint_by_metadata

        checks = [
            {
                "name": "c1",
                "criticality": "error",
                "check": {"function": "is_not_null", "arguments": {"column": "id"}},
            }
        ]
        monitored_tables.get.return_value = _detail(version=2)
        version_service.get_checks.return_value = checks

        service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        submitted = self._submitted_checks(job_service)
        assert compute_rule_set_fingerprint_by_metadata(submitted) == compute_rule_set_fingerprint_by_metadata(checks)


class TestFailClosedOrdering:
    """Regression coverage for the fail-closed write order in ``run_binding``.

    A ``dq_run_set_members`` row must never be persisted unless it points
    at an existing ``dq_validation_runs`` row. ``record_dryrun_started``
    (which inserts that row) therefore has to run BEFORE the run set is
    minted/joined and BEFORE the member is added — these tests pin that
    ordering by asserting what does and does not get written when each
    step fails.
    """

    def test_record_dryrun_started_failure_persists_no_run_set_member(
        self, service, monitored_tables, version_service, job_service, run_set_service, view_service
    ):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS
        job_service.record_dryrun_started.side_effect = RuntimeError("db unavailable")

        with pytest.raises(RuntimeError, match="db unavailable"):
            service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        # The fail-closed invariant: no member (and no run set) was ever
        # created, because record_dryrun_started — which must succeed
        # first — never did.
        run_set_service.create.assert_not_called()
        run_set_service.add_member.assert_not_called()
        # The temp view is still cleaned up on this failure path.
        view_service.drop_view.assert_called_once_with("dqx_studio_tmp.tmp_view_1")

    def test_run_set_create_failure_after_dryrun_started_leaves_validation_run_orphaned_but_no_member(
        self, service, monitored_tables, version_service, job_service, run_set_service, view_service
    ):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS
        run_set_service.create.side_effect = RuntimeError("run set insert failed")

        with pytest.raises(RuntimeError, match="run set insert failed"):
            service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        # record_dryrun_started already succeeded — the validation-run row
        # exists — but no run-set member was (or could be) written.
        job_service.record_dryrun_started.assert_called_once()
        run_set_service.add_member.assert_not_called()
        # The job run is already live and reading the view; a run-set
        # bookkeeping failure must NOT drop it out from under that run.
        view_service.drop_view.assert_not_called()

    def test_add_member_failure_rolls_back_minted_run_set(
        self, service, monitored_tables, version_service, job_service, run_set_service, view_service
    ):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS
        run_set_service.add_member.side_effect = RuntimeError("member insert failed")

        with pytest.raises(RuntimeError, match="member insert failed"):
            service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        # record_dryrun_started already succeeded (validation run exists),
        # a run set was minted, add_member failed on it — the freshly
        # minted, now-empty run set must be rolled back so it never
        # aggregates as a phantom "success" with zero members.
        job_service.record_dryrun_started.assert_called_once()
        run_set_service.create.assert_called_once()
        run_set_service.delete_empty.assert_called_once_with("rs-new")
        # The job run is already live and reading the view; a run-set
        # bookkeeping failure must NOT drop it out from under that run.
        view_service.drop_view.assert_not_called()

    def test_add_member_failure_on_caller_supplied_run_set_does_not_delete_it(
        self, service, monitored_tables, version_service, job_service, run_set_service, view_service
    ):
        monitored_tables.get.return_value = _detail(table_fqn="cat.schema.tbl", version=2)
        version_service.get_checks.return_value = _CHECKS
        run_set_service.add_member.side_effect = RuntimeError("member insert failed")

        with pytest.raises(RuntimeError, match="member insert failed"):
            service.run_binding("b1", source="approved", version=2, user_email="alice@x", run_set_id="rs-existing")

        # A caller-supplied run set (product fan-out) may already have
        # other members — it must never be deleted just because one
        # binding's add_member failed.
        run_set_service.create.assert_not_called()
        run_set_service.delete_empty.assert_not_called()
        # The job run is already live and reading the view; a run-set
        # bookkeeping failure must NOT drop it out from under that run.
        view_service.drop_view.assert_not_called()


class TestSyntheticCrossTableDispatch:
    def test_synthetic_binding_builds_view_from_sql_query(
        self, service, monitored_tables, version_service, view_service
    ):
        monitored_tables.get.return_value = _detail(table_fqn="__sql_check__/my_rule", version=2)
        checks = [
            {"check": {"function": "sql_query", "arguments": {"query": "SELECT 1"}}},
        ]
        version_service.get_checks.return_value = checks

        result = service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        view_service.create_view_from_sql.assert_called_once_with("SELECT 1")
        view_service.create_view.assert_not_called()
        assert result.view_fqn == "dqx_studio_tmp.tmp_view_2"

    def test_synthetic_binding_missing_sql_query_raises(self, service, monitored_tables, version_service):
        monitored_tables.get.return_value = _detail(table_fqn="__sql_check__/my_rule", version=2)
        version_service.get_checks.return_value = _CHECKS  # no sql_query function present

        with pytest.raises(BindingRunError):
            service.run_binding("b1", source="approved", version=2, user_email="alice@x")


class TestCustomMetrics:
    def test_custom_metrics_included_when_configured(
        self, service, monitored_tables, version_service, job_service, settings_service
    ):
        monitored_tables.get.return_value = _detail(version=2)
        version_service.get_checks.return_value = _CHECKS
        settings_service.get_custom_metrics.return_value = ["metric_a"]

        service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        _, kwargs = job_service.submit_run.call_args
        assert kwargs["config"]["custom_metrics"] == ["metric_a"]

    def test_custom_metrics_omitted_when_empty(
        self, service, monitored_tables, version_service, job_service, settings_service
    ):
        monitored_tables.get.return_value = _detail(version=2)
        version_service.get_checks.return_value = _CHECKS
        settings_service.get_custom_metrics.return_value = []

        service.run_binding("b1", source="approved", version=2, user_email="alice@x")

        _, kwargs = job_service.submit_run.call_args
        assert "custom_metrics" not in kwargs["config"]


_STATE = '{"input_row_count":3,"row_key":["id"],"tracked_dataset_checks":[]}'


@pytest.fixture
def runs_sql():
    mock = create_autospec(SqlExecutor, instance=True)
    mock.query.return_value = []
    return mock


@pytest.fixture
def incremental_service(
    monitored_tables,
    version_service,
    materializer,
    view_service,
    job_service,
    run_set_service,
    settings_service,
    runs_sql,
):
    from databricks.labs.dqx.rule_fingerprint import compute_rule_set_fingerprint_by_metadata

    monitored_tables.get.return_value = _detail()
    version_service.get_checks.return_value = _CHECKS
    settings_service.get_incremental_rebaseline_days.return_value = 7
    settings_service.get_incremental_uncertainty_threshold.return_value = 2.5
    view_service.latest_version.return_value = 15
    view_service.column_types.return_value = [("id", "bigint"), ("amount", "double")]
    view_service.primary_key_columns.return_value = ["id"]
    view_service.history.return_value = [HistoryEntry(v, "MERGE", {}) for v in (15, 14, 13, 12)]
    view_service.create_changes_view.return_value = "dqx_studio_tmp.tmp_view_changes"
    stamped = [{**c, "user_metadata": {"run_mode": "published", "binding_version": "2"}} for c in _CHECKS]
    fingerprint = compute_rule_set_fingerprint_by_metadata(stamped)
    from databricks_labs_dqx_app.backend.services.view_service import schema_hash

    runs_sql.query_dicts.return_value = [
        {
            "run_id": "base-1",
            "end_version": "11",
            "rule_set_fingerprint": fingerprint,
            "schema_hash": schema_hash([("id", "bigint"), ("amount", "double")]),
            "scan_state_json": _STATE,
            "last_full_scan_at": "2099-01-01 00:00:00",
        }
    ]
    return BindingRunService(
        monitored_tables=monitored_tables,
        version_service=version_service,
        materializer=materializer,
        view_service=view_service,
        job_service=job_service,
        run_set_service=run_set_service,
        settings_service=settings_service,
        runs_table=_RUNS_TABLE,
        runs_sql=runs_sql,
    )


def _submitted_scan(job_service) -> dict:
    return job_service.submit_run.call_args.kwargs["config"]["scan"]


class TestIncrementalScans:
    def test_tables_without_history_send_no_scan_config(self, service, monitored_tables, version_service, job_service):
        monitored_tables.get.return_value = _detail()
        version_service.get_checks.return_value = _CHECKS
        service.run_binding("b1", source="approved", version=None, user_email="u")
        assert "scan" not in job_service.submit_run.call_args.kwargs["config"]

    def test_approved_full_runs_are_pinned_and_rebuild_state(
        self, incremental_service, view_service, job_service, runs_sql
    ):
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u")
        view_service.create_view.assert_called_once_with("cat.schema.tbl", version=15)
        view_service.create_changes_view.assert_not_called()
        scan = _submitted_scan(job_service)
        assert (scan["mode"], scan["end_version"], scan["row_key"]) == ("full", 15, ["id"])
        assert scan["fallback_reason"] is None
        runs_sql.query_dicts.assert_not_called()

    @pytest.mark.parametrize(("source", "sample_size"), [("draft", None), ("approved", 500)])
    def test_draft_and_sampled_runs_are_not_pinned(
        self, incremental_service, view_service, job_service, materializer, source, sample_size
    ):
        materializer.render_binding_checks.return_value = _CHECKS
        incremental_service.run_binding("b1", source=source, version=None, user_email="u", sample_size=sample_size)
        view_service.create_view.assert_called_once_with("cat.schema.tbl")
        assert "scan" not in job_service.submit_run.call_args.kwargs["config"]

    def test_incremental_is_refused_while_another_run_is_running(
        self, incremental_service, job_service, view_service, runs_sql
    ):
        runs_sql.query.return_value = [["other-run"]]
        with pytest.raises(ConcurrentScanError):
            incremental_service.run_binding(
                "b1", source="approved", version=None, user_email="u", scan_mode="incremental"
            )
        job_service.submit_run.assert_not_called()
        view_service.create_view.assert_not_called()

    def test_full_run_while_another_runs_leaves_state_alone(self, incremental_service, job_service, runs_sql):
        runs_sql.query.return_value = [["other-run"]]
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u")
        assert _submitted_scan(job_service)["row_key"] == []

    @pytest.mark.parametrize(("source", "sample_size"), [("draft", None), ("approved", 1000)])
    def test_rejected_for_draft_and_sampled_runs(self, incremental_service, job_service, source, sample_size):
        with pytest.raises(IncrementalNotAllowedError):
            incremental_service.run_binding(
                "b1", source=source, version=None, user_email="u", sample_size=sample_size, scan_mode="incremental"
            )
        job_service.submit_run.assert_not_called()

    def test_plans_an_incremental_scan_over_a_pinned_view(self, incremental_service, view_service, job_service):
        result = incremental_service.run_binding(
            "b1", source="approved", version=None, user_email="u", scan_mode="incremental"
        )
        view_service.create_view.assert_called_once_with("cat.schema.tbl", version=15)
        view_service.create_changes_view.assert_called_once_with("cat.schema.tbl", 12, 15)
        scan = _submitted_scan(job_service)
        assert scan["mode"] == "incremental"
        assert (scan["start_version"], scan["end_version"]) == (12, 15)
        assert scan["base_run_id"] == "base-1"
        assert scan["base_state"] == _STATE
        assert scan["uncertainty_threshold"] == 2.5
        assert scan["row_key"] == ["id"]
        assert scan["changes_view_fqn"] == "dqx_studio_tmp.tmp_view_changes"
        assert result.scan_mode == "incremental"

    def test_plans_ddl_schema_rules_without_a_spark_session(self, incremental_service, version_service, job_service):
        assert SparkSession.getActiveSession() is None
        version_service.get_checks.return_value = _SCHEMA_CHECKS
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        assert _submitted_scan(job_service)["fallback_reason"] == "fingerprint_changed"

    def test_rules_without_a_fingerprint_scan_in_full(
        self, incremental_service, version_service, view_service, job_service
    ):
        assert SparkSession.getActiveSession() is None
        version_service.get_checks.return_value = _JSON_SCHEMA_CHECKS
        result = incremental_service.run_binding(
            "b1", source="approved", version=None, user_email="u", scan_mode="incremental"
        )
        view_service.create_view.assert_called_once_with("cat.schema.tbl", version=15)
        view_service.create_changes_view.assert_not_called()
        scan = _submitted_scan(job_service)
        assert (scan["mode"], scan["end_version"], scan["row_key"]) == ("full", 15, ["id"])
        assert scan["fallback_reason"] == "fingerprint_unavailable"
        assert result.fallback_reason == "fingerprint_unavailable"

    def test_full_runs_of_rules_without_a_fingerprint_are_unaffected(
        self, incremental_service, version_service, job_service
    ):
        version_service.get_checks.return_value = _JSON_SCHEMA_CHECKS
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="full")
        assert _submitted_scan(job_service)["fallback_reason"] is None

    def test_unrelated_fingerprint_errors_propagate(self, incremental_service, job_service, monkeypatch):
        import databricks_labs_dqx_app.backend.services.binding_run_service as binding_run_service

        monkeypatch.setattr(
            binding_run_service, "compute_rule_set_fingerprint_by_metadata", Mock(side_effect=RuntimeError("boom"))
        )
        with pytest.raises(RuntimeError, match="boom"):
            incremental_service.run_binding(
                "b1", source="approved", version=None, user_email="u", scan_mode="incremental"
            )
        job_service.submit_run.assert_not_called()

    def test_no_new_versions_skips_without_a_job(self, incremental_service, view_service, job_service):
        view_service.latest_version.return_value = 11
        with pytest.raises(NoNewVersionsError):
            incremental_service.run_binding(
                "b1", source="approved", version=None, user_email="u", scan_mode="incremental"
            )
        job_service.submit_run.assert_not_called()
        view_service.create_view.assert_not_called()

    def test_no_row_key_falls_back_to_a_full_scan(self, incremental_service, view_service, job_service):
        view_service.primary_key_columns.return_value = []
        result = incremental_service.run_binding(
            "b1", source="approved", version=None, user_email="u", scan_mode="incremental"
        )
        scan = _submitted_scan(job_service)
        assert scan["mode"] == "full"
        assert scan["fallback_reason"] == "no_row_key"
        assert result.fallback_reason == "no_row_key"
        view_service.create_view.assert_called_once_with("cat.schema.tbl", version=15)
        view_service.create_changes_view.assert_not_called()

    def test_user_row_key_is_used_without_a_primary_key(
        self, incremental_service, monitored_tables, view_service, job_service
    ):
        view_service.primary_key_columns.return_value = []
        detail = _detail()
        detail.table.row_key_columns = ["id"]
        monitored_tables.get.return_value = detail
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        assert _submitted_scan(job_service)["row_key"] == ["id"]
        assert _submitted_scan(job_service)["mode"] == "incremental"

    def test_user_row_key_matches_columns_case_insensitively(
        self, incremental_service, monitored_tables, view_service, job_service
    ):
        view_service.primary_key_columns.return_value = []
        detail = _detail()
        detail.table.row_key_columns = ["ID"]
        monitored_tables.get.return_value = detail
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        assert (_submitted_scan(job_service)["mode"], _submitted_scan(job_service)["row_key"]) == (
            "incremental",
            ["id"],
        )

    def test_unknown_row_key_column_scans_in_full_without_state(
        self, incremental_service, monitored_tables, view_service, job_service
    ):
        view_service.primary_key_columns.return_value = []
        detail = _detail()
        detail.table.row_key_columns = ["missing"]
        monitored_tables.get.return_value = detail
        result = incremental_service.run_binding(
            "b1", source="approved", version=None, user_email="u", scan_mode="incremental"
        )
        scan = _submitted_scan(job_service)
        assert (scan["mode"], scan["row_key"], scan["fallback_reason"]) == ("full", [], "row_key_invalid")
        assert result.fallback_reason == "row_key_invalid"

    def test_unreadable_schema_scans_in_full_without_state(self, incremental_service, view_service, job_service):
        view_service.column_types.return_value = []
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        scan = _submitted_scan(job_service)
        assert (scan["mode"], scan["row_key"], scan["fallback_reason"]) == ("full", [], "schema_unavailable")
        assert scan["schema_hash"] is None

    def test_full_run_with_an_unreadable_schema_keeps_no_state(self, incremental_service, view_service, job_service):
        view_service.column_types.return_value = []
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u")
        scan = _submitted_scan(job_service)
        assert (scan["mode"], scan["row_key"], scan["fallback_reason"]) == ("full", [], None)

    def test_base_state_keyed_by_another_row_key_rebuilds(self, incremental_service, runs_sql, job_service):
        runs_sql.query_dicts.return_value[0]["scan_state_json"] = '{"input_row_count":3,"row_key":["other"]}'
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        assert _submitted_scan(job_service)["fallback_reason"] == "row_key_changed"

    def test_base_state_without_a_row_key_rebuilds(self, incremental_service, runs_sql, job_service):
        runs_sql.query_dicts.return_value[0]["scan_state_json"] = "not json"
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        assert _submitted_scan(job_service)["fallback_reason"] == "row_key_changed"

    def test_failed_base_run_lookup_rebuilds_from_a_full_scan(self, incremental_service, runs_sql, job_service):
        runs_sql.query_dicts.side_effect = RuntimeError("warehouse down")
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        assert _submitted_scan(job_service)["fallback_reason"] == "no_base_run"

    def test_failed_running_run_lookup_does_not_block_the_scan(self, incremental_service, runs_sql, job_service):
        runs_sql.query.side_effect = RuntimeError("warehouse down")
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        assert _submitted_scan(job_service)["mode"] == "incremental"

    def test_base_run_lookup_ignores_runs_without_a_fingerprint(self, incremental_service, runs_sql):
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        assert "rule_set_fingerprint IS NOT NULL" in runs_sql.query_dicts.call_args.args[0]

    def test_change_feed_view_failure_falls_back_to_a_full_scan(self, incremental_service, view_service, job_service):
        view_service.create_changes_view.side_effect = RuntimeError("[DELTA_MISSING_CHANGE_DATA] x")
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        scan = _submitted_scan(job_service)
        assert scan["mode"] == "full"
        assert scan["fallback_reason"] == "cdf_unavailable"

    def test_tables_without_history_scan_in_full_unpinned(self, incremental_service, view_service, job_service):
        view_service.latest_version.return_value = None
        incremental_service.run_binding("b1", source="approved", version=None, user_email="u", scan_mode="incremental")
        assert "scan" not in job_service.submit_run.call_args.kwargs["config"]
        view_service.create_view.assert_called_once_with("cat.schema.tbl")

    def test_submit_failure_drops_both_views(self, incremental_service, view_service, job_service):
        job_service.submit_run.side_effect = RuntimeError("boom")
        with pytest.raises(RuntimeError):
            incremental_service.run_binding(
                "b1", source="approved", version=None, user_email="u", scan_mode="incremental"
            )
        dropped = [c.args[0] for c in view_service.drop_view.call_args_list]
        assert dropped == ["dqx_studio_tmp.tmp_view_1", "dqx_studio_tmp.tmp_view_changes"]
