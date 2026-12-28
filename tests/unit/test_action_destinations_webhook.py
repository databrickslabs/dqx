"""Unit tests for webhook alert destinations.

Tests cover:
- AlertDestination and WebhookAlertDestination are abstract (inspect.isabstract)
- Each destination delivers to resolved URL with correct allowed_host_suffixes
- Slack payload has top-level 'blocks' key
- Teams payload has '@type': 'MessageCard' and 'sections' key
- Generic webhook payload contains title, condition, observed_metrics keys
- DQSecret webhook_url is resolved through the resolver before posting
- Generic webhook username+password (including DQSecret) passes WebhookAuth; without creds passes auth=None
- validate() raises InvalidActionError for empty name / missing/empty url
"""

import inspect
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal
from unittest.mock import create_autospec

import pytest

from databricks.labs.dqx.actions import DQAction, DQAlert
from databricks.labs.dqx.actions.base import ActionContext, ActionServices
from databricks.labs.dqx.actions.delivery import WebhookAuth, WebhookClient, validate_webhook_url
from databricks.labs.dqx.actions.destinations import (
    AlertDestination,
    DQSlackAlertDestination,
    DQTeamsAlertDestination,
    WebhookAlertDestination,
    DQWebhookAlertDestination,
)
from databricks.labs.dqx.actions.message import AlertMessage
from databricks.labs.dqx.actions.secrets import SecretResolver
from databricks.labs.dqx.config import DQSecret
from databricks.labs.dqx.errors import InvalidActionError, UnsafeWebhookUrlError


# ---------------------------------------------------------------------------
# Fakes / helpers
# ---------------------------------------------------------------------------


@dataclass
class _Call:
    """Records a single WebhookClient.post() invocation."""

    url: str
    payload: dict
    auth: WebhookAuth | None
    allowed_host_suffixes: list[str] | None


class FakeWebhookClient:
    """Records calls to post() without performing any HTTP I/O."""

    def __init__(self) -> None:
        self.calls: list[_Call] = []

    def post(
        self,
        url: str,
        payload: dict,
        *,
        auth: WebhookAuth | None = None,
        allowed_host_suffixes: list[str] | None = None,
    ) -> None:
        self.calls.append(_Call(url=url, payload=payload, auth=auth, allowed_host_suffixes=allowed_host_suffixes))


class FakeSecretResolver:
    """Returns 'resolved_<scope>_<key>' for DQSecret; passes through plain strings."""

    def resolve(self, value: str | DQSecret) -> str:
        if isinstance(value, DQSecret):
            return f"resolved_{value.scope}_{value.key}"
        return value


def _make_message(
    *,
    title: str = "DQX alert: test",
    summary: str = "Test summary",
    condition: str | None = "error_row_count > 0",
    table: str | None = "catalog.schema.table",
    observed_metrics: dict[str, object] | None = None,
    run_id: str = "run-abc",
    run_time: datetime | None = None,
    severity: str = "error",
    fields: dict[str, str] | None = None,
    user_metadata: dict[str, str] | None = None,
    extras: dict[str, dict[str, str]] | None = None,
) -> AlertMessage:
    if observed_metrics is None:
        observed_metrics = {"error_row_count": 5}
    if run_time is None:
        run_time = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
    if fields is None:
        fields = {"condition": condition or "unconditional", "run_id": run_id}
    # Mirror StandardMessageBuilder: user_metadata is also flattened into fields under a
    # user_metadata.* prefix (this is what Teams/webhook render).
    for meta_key, meta_value in (user_metadata or {}).items():
        fields[f"user_metadata.{meta_key}"] = str(meta_value)
    # Mirror StandardMessageBuilder: extras are flattened into fields under extras.<action>.<key>.
    for producer, payload in (extras or {}).items():
        for extra_key, extra_value in payload.items():
            fields[f"extras.{producer}.{extra_key}"] = str(extra_value)
    return AlertMessage(
        title=title,
        summary=summary,
        condition=condition,
        table=table,
        observed_metrics=observed_metrics,
        run_id=run_id,
        run_time=run_time,
        severity=severity,
        fields=fields,
        user_metadata=user_metadata or {},
        extras=extras or {},
    )


def _make_services(
    secret_resolver: FakeSecretResolver | None = None,
    webhook_client: FakeWebhookClient | None = None,
) -> ActionServices:
    resolver = secret_resolver or FakeSecretResolver()
    fake_client = webhook_client or FakeWebhookClient()
    # Wrap FakeSecretResolver in a create_autospec so ActionServices receives a
    # proper SecretResolver-typed mock; the fake's resolve() drives the side effect.
    spec_resolver = create_autospec(SecretResolver, instance=True)
    spec_resolver.resolve.side_effect = resolver.resolve
    # Wrap FakeWebhookClient similarly so ActionServices receives a WebhookClient-
    # typed mock, satisfying mypy.  The fake's post() drives the side effect and
    # records every call on fake_client.calls.
    spec_client = create_autospec(WebhookClient, instance=True)
    spec_client.post.side_effect = fake_client.post
    return ActionServices(
        secret_resolver=spec_resolver,
        webhook_client=spec_client,
    )


# ---------------------------------------------------------------------------
# Abstractness tests
# ---------------------------------------------------------------------------


def test_alert_destination_is_abstract():
    assert inspect.isabstract(AlertDestination), "AlertDestination must be abstract"


def test_webhook_alert_destination_is_abstract():
    assert inspect.isabstract(WebhookAlertDestination), "WebhookAlertDestination must be abstract"


# ---------------------------------------------------------------------------
# Slack destination tests
# ---------------------------------------------------------------------------


def test_slack_delivers_to_resolved_url():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQSlackAlertDestination(name="slack_test", webhook_url="https://hooks.slack.com/services/T/B/x")
    dest.deliver(_make_message(), context, services)

    assert len(client.calls) == 1
    assert client.calls[0].url == "https://hooks.slack.com/services/T/B/x"


def test_slack_allowed_host_suffixes():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQSlackAlertDestination(name="slack_test", webhook_url="https://hooks.slack.com/services/T/B/x")
    dest.deliver(_make_message(), context, services)

    assert client.calls[0].allowed_host_suffixes == ["hooks.slack.com"]


def test_slack_payload_has_blocks():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQSlackAlertDestination(name="slack_test", webhook_url="https://hooks.slack.com/services/T/B/x")
    dest.deliver(_make_message(), context, services)

    payload = client.calls[0].payload
    assert "blocks" in payload, "Slack payload must contain 'blocks' key"
    assert isinstance(payload["blocks"], list), "'blocks' must be a list"
    assert len(payload["blocks"]) > 0, "'blocks' list must not be empty"


def test_slack_payload_renders_user_metadata():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQSlackAlertDestination(name="slack_test", webhook_url="https://hooks.slack.com/services/T/B/x")
    dest.deliver(_make_message(user_metadata={"pipeline": "sales_daily"}), context, services)

    rendered = str(client.calls[0].payload["blocks"])
    assert "Metadata" in rendered
    assert "pipeline: sales_daily" in rendered


def test_slack_payload_omits_metadata_block_when_absent():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQSlackAlertDestination(name="slack_test", webhook_url="https://hooks.slack.com/services/T/B/x")
    dest.deliver(_make_message(), context, services)

    assert "Metadata" not in str(client.calls[0].payload["blocks"])


def test_slack_payload_renders_extras():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQSlackAlertDestination(name="slack_test", webhook_url="https://hooks.slack.com/services/T/B/x")
    dest.deliver(
        _make_message(extras={"collect_lineage": {"lineage_location": "cat.sch.lineage_edges"}}),
        context,
        services,
    )

    rendered = str(client.calls[0].payload["blocks"])
    assert "Extras" in rendered
    assert "collect_lineage.lineage_location: cat.sch.lineage_edges" in rendered


def test_slack_payload_omits_extras_block_when_absent():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQSlackAlertDestination(name="slack_test", webhook_url="https://hooks.slack.com/services/T/B/x")
    dest.deliver(_make_message(), context, services)

    assert "Extras" not in str(client.calls[0].payload["blocks"])


def test_slack_blocks_are_valid_block_kit():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQSlackAlertDestination(name="slack_test", webhook_url="https://hooks.slack.com/services/T/B/x")
    dest.deliver(_make_message(), context, services)

    for block in client.calls[0].payload["blocks"]:
        assert "type" in block, f"Block {block!r} must have 'type'"


def test_slack_no_auth_passed():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQSlackAlertDestination(name="slack_test", webhook_url="https://hooks.slack.com/services/T/B/x")
    dest.deliver(_make_message(), context, services)

    assert client.calls[0].auth is None


def test_slack_type_discriminator():
    dest = DQSlackAlertDestination(name="slack_test", webhook_url="https://hooks.slack.com/services/T/B/x")
    assert dest.type == "slack"


# ---------------------------------------------------------------------------
# Teams destination tests
# ---------------------------------------------------------------------------


def test_teams_delivers_to_resolved_url():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQTeamsAlertDestination(
        name="teams_test",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    dest.deliver(_make_message(), context, services)

    assert (
        client.calls[0].url
        == "https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz"
    )


def test_teams_allowed_host_suffixes():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQTeamsAlertDestination(
        name="teams_test",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    dest.deliver(_make_message(), context, services)

    suffixes = client.calls[0].allowed_host_suffixes
    assert suffixes is not None
    # Both Workflows webhook hosts are allowed: a manual-trigger URL carries its auth in the `sig=`
    # signature on either host, so an anonymous POST works (classic logic.azure.com and the newer
    # Power Automate "direct" trigger URLs on environment.api.powerplatform.com).
    assert "logic.azure.com" in suffixes
    assert "environment.api.powerplatform.com" in suffixes


def test_teams_powerplatform_host_passes_the_real_ssrf_allowlist():
    """A Power Automate "direct" trigger URL on environment.api.powerplatform.com must be delivered.

    The real allowlist is enforced by validate_webhook_url (not the fake client), so drive it with the
    destination's declared suffixes and a real-shaped powerplatform host — this is the regression for
    the host being wrongly rejected with "not in the allowed-host-suffix list". A dot-anchored
    lookalike (evil-powerplatform.com) must still be rejected.
    """
    suffixes = DQTeamsAlertDestination.allowed_host_suffixes

    powerplatform_url = (
        "https://example00000000.ff.environment.api.powerplatform.com:443/powerautomate/automations/"
        "direct/cu/00/workflows/abc/triggers/manual/paths/invoke?api-version=1&sig=xyz"
    )
    # Passes: a genuine environment.api.powerplatform.com subdomain.
    validate_webhook_url(powerplatform_url, suffixes)
    # Passes: the classic Workflows host still works.
    validate_webhook_url("https://prod-00.westus.logic.azure.com/workflows/abc?sig=xyz", suffixes)

    # Rejected: a dot-anchored lookalike must not slip past the suffix match.
    with pytest.raises(UnsafeWebhookUrlError):
        validate_webhook_url("https://evil-environment.api.powerplatform.com.attacker.test/x", suffixes)


class _Ok200:
    """Minimal 200 response usable as a context manager (mirrors urllib's response object)."""

    status = 200

    def __enter__(self) -> "_Ok200":
        return self

    def __exit__(self, *args: object) -> None:
        return None


class _RecordingOpener:
    """Minimal urllib opener that records the request URL and returns a 200, no network I/O.

    Satisfies the WebhookClient opener protocol; lets a test drive the REAL WebhookClient (and thus
    the real validate_webhook_url SSRF/allowlist gate) end-to-end without hitting the network.
    """

    def __init__(self) -> None:
        self.opened_urls: list[str] = []
        self.handlers: list[object] = []

    def open(self, fullurl: object, data: object = None, timeout: object = None) -> _Ok200:
        _ = data, timeout
        self.opened_urls.append(fullurl.full_url if hasattr(fullurl, "full_url") else str(fullurl))
        return _Ok200()


def test_teams_powerplatform_url_delivers_end_to_end_through_the_real_client():
    """End-to-end: DQTeamsAlertDestination.deliver() must POST a powerplatform URL, not reject it.

    Unlike the validator-level test above (which reads the class's suffixes and so would move with a
    regression that narrows them), this drives the whole path — deliver() -> real WebhookClient.post
    -> validate_webhook_url with self.allowed_host_suffixes. If the class allowlist is ever narrowed
    back to logic.azure.com only, the delivery raises UnsafeWebhookUrlError and this fails, pinning the
    end-to-end contract the bug was about.
    """
    opener = _RecordingOpener()
    real_client = WebhookClient(opener=opener, sleeper=lambda _delay: None)
    spec_resolver = create_autospec(SecretResolver, instance=True)
    spec_resolver.resolve.side_effect = lambda value: value  # plain-string passthrough
    services = ActionServices(secret_resolver=spec_resolver, webhook_client=real_client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    powerplatform_url = (
        "https://example00000000.ff.environment.api.powerplatform.com:443/powerautomate/automations/"
        "direct/cu/00/workflows/abc/triggers/manual/paths/invoke?api-version=1&sig=xyz"
    )
    dest = DQTeamsAlertDestination(name="teams_test", webhook_url=powerplatform_url)
    dest.deliver(_make_message(), context, services)  # must not raise UnsafeWebhookUrlError

    assert opener.opened_urls == [powerplatform_url], opener.opened_urls


def test_teams_payload_has_message_card_type():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQTeamsAlertDestination(
        name="teams_test",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    dest.deliver(_make_message(), context, services)

    payload = client.calls[0].payload
    assert payload.get("@type") == "MessageCard"


def test_teams_payload_renders_user_metadata_fact():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQTeamsAlertDestination(
        name="teams_test",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    dest.deliver(_make_message(user_metadata={"pipeline": "sales_daily"}), context, services)

    # Teams renders all message.fields as facts, so the user_metadata.* entry must appear.
    rendered = str(client.calls[0].payload)
    assert "user_metadata.pipeline" in rendered
    assert "sales_daily" in rendered


def test_teams_payload_renders_extras_fact():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQTeamsAlertDestination(
        name="teams_test",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    dest.deliver(
        _make_message(extras={"collect_lineage": {"lineage_location": "cat.sch.lineage_edges"}}),
        context,
        services,
    )

    # Teams renders all message.fields as facts, so the extras.* entry must appear.
    rendered = str(client.calls[0].payload)
    assert "extras.collect_lineage.lineage_location" in rendered
    assert "cat.sch.lineage_edges" in rendered


def test_teams_payload_has_sections():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQTeamsAlertDestination(
        name="teams_test",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    dest.deliver(_make_message(), context, services)

    payload = client.calls[0].payload
    assert "sections" in payload
    assert isinstance(payload["sections"], list)


def test_teams_payload_context_field():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQTeamsAlertDestination(
        name="teams_test",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    dest.deliver(_make_message(), context, services)

    payload = client.calls[0].payload
    assert payload.get("@context") == "http://schema.org/extensions"


def test_teams_type_discriminator():
    dest = DQTeamsAlertDestination(
        name="teams_test",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    assert dest.type == "teams"


# ---------------------------------------------------------------------------
# Generic webhook destination tests
# ---------------------------------------------------------------------------


def test_webhook_delivers_to_resolved_url():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQWebhookAlertDestination(name="wh_test", webhook_url="https://example.com/hook")
    dest.deliver(_make_message(), context, services)

    assert client.calls[0].url == "https://example.com/hook"


def test_webhook_allowed_host_suffixes_none():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQWebhookAlertDestination(name="wh_test", webhook_url="https://example.com/hook")
    dest.deliver(_make_message(), context, services)

    assert client.calls[0].allowed_host_suffixes is None


def test_webhook_payload_contains_required_keys():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQWebhookAlertDestination(name="wh_test", webhook_url="https://example.com/hook")
    dest.deliver(_make_message(), context, services)

    payload = client.calls[0].payload
    assert "title" in payload
    assert "condition" in payload
    assert "observed_metrics" in payload


def test_webhook_payload_run_time_is_isoformat():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))
    run_time = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
    msg = _make_message(run_time=run_time)

    dest = DQWebhookAlertDestination(name="wh_test", webhook_url="https://example.com/hook")
    dest.deliver(msg, context, services)

    payload = client.calls[0].payload
    assert payload["run_time"] == run_time.isoformat()


def test_webhook_type_discriminator():
    dest = DQWebhookAlertDestination(name="wh_test", webhook_url="https://example.com/hook")
    assert dest.type == "webhook"


# ---------------------------------------------------------------------------
# DQSecret URL resolution
# ---------------------------------------------------------------------------


def test_dqsecret_url_is_resolved_before_posting():
    client = FakeWebhookClient()
    fake_resolver = FakeSecretResolver()
    services = _make_services(secret_resolver=fake_resolver, webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    secret_url = DQSecret(scope="myscope", key="mykey")
    dest = DQWebhookAlertDestination(name="wh_test", webhook_url=secret_url)
    dest.deliver(_make_message(), context, services)

    # The resolver should have been called and the resolved URL used.
    assert client.calls[0].url == "resolved_myscope_mykey"


def test_slack_dqsecret_url_resolved():
    client = FakeWebhookClient()
    fake_resolver = FakeSecretResolver()
    services = _make_services(secret_resolver=fake_resolver, webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    secret_url = DQSecret(scope="slack_scope", key="slack_key")
    dest = DQSlackAlertDestination(name="slack_secret", webhook_url=secret_url)
    dest.deliver(_make_message(), context, services)

    assert client.calls[0].url == "resolved_slack_scope_slack_key"


# ---------------------------------------------------------------------------
# Webhook auth tests
# ---------------------------------------------------------------------------


def test_webhook_no_credentials_passes_auth_none():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQWebhookAlertDestination(name="wh_test", webhook_url="https://example.com/hook")
    dest.deliver(_make_message(), context, services)

    assert client.calls[0].auth is None


def test_webhook_with_plain_credentials_passes_webhook_auth():
    client = FakeWebhookClient()
    fake_resolver = FakeSecretResolver()
    services = _make_services(secret_resolver=fake_resolver, webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQWebhookAlertDestination(
        name="wh_test",
        webhook_url="https://example.com/hook",
        username="user1",
        password="pass1",
    )
    dest.deliver(_make_message(), context, services)

    auth = client.calls[0].auth
    assert isinstance(auth, WebhookAuth)
    assert auth.username == "user1"
    assert auth.password == "pass1"


def test_webhook_with_dqsecret_credentials_resolves_and_passes_webhook_auth():
    client = FakeWebhookClient()
    fake_resolver = FakeSecretResolver()
    services = _make_services(secret_resolver=fake_resolver, webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))

    dest = DQWebhookAlertDestination(
        name="wh_test",
        webhook_url="https://example.com/hook",
        username=DQSecret(scope="creds", key="username"),
        password=DQSecret(scope="creds", key="password"),
    )
    dest.deliver(_make_message(), context, services)

    auth = client.calls[0].auth
    assert isinstance(auth, WebhookAuth)
    assert auth.username == "resolved_creds_username"
    assert auth.password == "resolved_creds_password"


def test_webhook_repr_hides_credentials() -> None:
    dest = DQWebhookAlertDestination(
        name="pagerduty",
        webhook_url="https://events.example.com/v2/enqueue",
        username="basic-user",
        password="plaintext-basic-password",
    )

    for text in (repr(dest), str(dest), repr(DQAlert(destinations=[dest]))):
        assert "plaintext-basic-password" not in text
        assert "basic-user" not in text
    assert dest.model_dump()["password"] == "plaintext-basic-password"


def test_webhook_only_username_rejected():
    """Only username set (no password) → construction fails rather than silently dropping auth."""
    with pytest.raises(InvalidActionError, match="both 'username' and 'password'"):
        DQWebhookAlertDestination(
            name="wh_test",
            webhook_url="https://example.com/hook",
            username="user1",
        )


def test_webhook_only_password_rejected():
    """Only password set (no username) → construction fails rather than silently dropping auth."""
    with pytest.raises(InvalidActionError, match="both 'username' and 'password'"):
        DQWebhookAlertDestination(
            name="wh_test",
            webhook_url="https://example.com/hook",
            password="pass1",
        )


# ---------------------------------------------------------------------------
# Construction-time validation (Pydantic model_validator)
# ---------------------------------------------------------------------------


def test_slack_validate_raises_for_empty_name():
    with pytest.raises(InvalidActionError):
        DQSlackAlertDestination(name="", webhook_url="https://hooks.slack.com/services/T/B/x")


def test_slack_validate_raises_for_empty_url():
    with pytest.raises(InvalidActionError):
        DQSlackAlertDestination(name="slack_test", webhook_url="")


def test_teams_validate_raises_for_empty_name():
    with pytest.raises(InvalidActionError):
        DQTeamsAlertDestination(
            name="",
            webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
        )


def test_teams_validate_raises_for_empty_url():
    with pytest.raises(InvalidActionError):
        DQTeamsAlertDestination(name="teams_test", webhook_url="")


def test_webhook_validate_raises_for_empty_name():
    with pytest.raises(InvalidActionError):
        DQWebhookAlertDestination(name="", webhook_url="https://example.com/hook")


def test_webhook_validate_raises_for_empty_url_string():
    with pytest.raises(InvalidActionError):
        DQWebhookAlertDestination(name="wh_test", webhook_url="")


def test_webhook_validate_passes_for_dqsecret_url():
    """A DQSecret webhook_url should be accepted at construction."""
    dest = DQWebhookAlertDestination(
        name="wh_test",
        webhook_url=DQSecret(scope="myscope", key="mykey"),
    )
    assert isinstance(dest.webhook_url, DQSecret)


def test_slack_validate_passes_for_valid_destination():
    """Valid Slack destination with non-empty name and URL must construct."""
    dest = DQSlackAlertDestination(name="slack_ok", webhook_url="https://hooks.slack.com/services/T/B/x")
    assert dest.name == "slack_ok"


def test_teams_validate_passes_for_valid_destination():
    """Valid Teams destination with non-empty name and URL must construct."""
    dest = DQTeamsAlertDestination(
        name="teams_ok",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    assert dest.name == "teams_ok"


# ---------------------------------------------------------------------------
# Teams section assertions
# ---------------------------------------------------------------------------


def test_teams_payload_section_activity_title_matches_message_title():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))
    msg = _make_message(title="My Alert Title")

    dest = DQTeamsAlertDestination(
        name="teams_test",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    dest.deliver(msg, context, services)

    payload = client.calls[0].payload
    sections = payload["sections"]
    assert isinstance(sections, list)
    assert len(sections) >= 1
    first_section = sections[0]
    assert isinstance(first_section, dict)
    assert first_section["activityTitle"] == msg.title


def test_teams_payload_section_facts_derived_from_message_fields():
    client = FakeWebhookClient()
    services = _make_services(webhook_client=client)
    context = ActionContext(metrics={}, run_id="r1", run_time=datetime.now(timezone.utc))
    msg = _make_message(fields={"condition": "error_row_count > 0", "run_id": "run-xyz"})

    dest = DQTeamsAlertDestination(
        name="teams_test",
        webhook_url="https://prod-00.westus.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=xyz",
    )
    dest.deliver(msg, context, services)

    payload = client.calls[0].payload
    sections = payload["sections"]
    assert isinstance(sections, list)
    first_section = sections[0]
    assert isinstance(first_section, dict)
    facts = first_section["facts"]
    assert isinstance(facts, list)
    assert len(facts) > 0
    # Each fact must correspond to an entry in message.fields
    fact_names = [f["name"] for f in facts]
    fact_values = [f["value"] for f in facts]
    for field_name, field_value in msg.fields.items():
        assert field_name in fact_names
        assert field_value in fact_values


# ---------------------------------------------------------------------------
# AlertDestination base name validation
# ---------------------------------------------------------------------------


class _MinimalDestination(AlertDestination):
    """Minimal concrete subclass of the abstract base, for base-class tests."""

    type: Literal["minimal"] = "minimal"

    def deliver(self, message: AlertMessage, context: ActionContext, services: ActionServices) -> None:
        pass  # no-op for testing


def test_alert_destination_base_accepts_non_empty_name():
    """A concrete destination with a non-empty name constructs without error."""
    dest = _MinimalDestination(name="test")
    assert dest.name == "test"


def test_alert_destination_base_rejects_empty_name():
    """The base name validator raises InvalidActionError for an empty name."""
    with pytest.raises(InvalidActionError):
        _MinimalDestination(name="")


# ---------------------------------------------------------------------------
# Plaintext secret-in-URL warning (Slack/Teams webhook_url embeds a token)
# ---------------------------------------------------------------------------

_WEBHOOK_BASE_LOGGER = "databricks.labs.dqx.actions.destinations.webhook_base"


def test_slack_plaintext_url_warns(caplog: pytest.LogCaptureFixture) -> None:
    """A plaintext Slack webhook_url (which embeds a token) warns to prefer DQSecret."""
    with caplog.at_level(logging.WARNING, logger=_WEBHOOK_BASE_LOGGER):
        DQSlackAlertDestination(name="slack", webhook_url="https://hooks.slack.com/services/T/B/x")
    assert any("plaintext" in r.message.lower() and "DQSecret" in r.message for r in caplog.records)


def test_teams_plaintext_url_warns(caplog: pytest.LogCaptureFixture) -> None:
    """A plaintext Teams webhook_url also warns to prefer DQSecret."""
    with caplog.at_level(logging.WARNING, logger=_WEBHOOK_BASE_LOGGER):
        DQTeamsAlertDestination(name="teams", webhook_url="https://x.logic.azure.com/workflows/a?sig=b")
    assert any("plaintext" in r.message.lower() and "DQSecret" in r.message for r in caplog.records)


def test_plaintext_url_warns_only_once_when_nested_in_alert(caplog: pytest.LogCaptureFixture) -> None:
    """Regression: the plaintext warning must fire once per instance even when the destination is
    nested into a DQAlert/DQAction, which re-validates it (pydantic re-runs mode="after" validators)."""
    with caplog.at_level(logging.WARNING, logger=_WEBHOOK_BASE_LOGGER):
        destination = DQSlackAlertDestination(name="slack", webhook_url="https://hooks.slack.com/services/T/B/x")
        DQAction(condition="error_row_count > 0", action=DQAlert(name="a", destinations=[destination]))
    plaintext_warnings = [r for r in caplog.records if "plaintext" in r.message.lower()]
    assert len(plaintext_warnings) == 1


def test_slack_dqsecret_url_does_not_warn(caplog: pytest.LogCaptureFixture) -> None:
    """A DQSecret Slack webhook_url must NOT emit the plaintext warning."""
    with caplog.at_level(logging.WARNING, logger=_WEBHOOK_BASE_LOGGER):
        DQSlackAlertDestination(name="slack", webhook_url=DQSecret(scope="s", key="k"))
    assert not any("plaintext" in r.message.lower() for r in caplog.records)


def test_generic_webhook_plaintext_url_does_not_warn(caplog: pytest.LogCaptureFixture) -> None:
    """The generic webhook (url_contains_secret=False) must not warn for a plaintext URL."""
    with caplog.at_level(logging.WARNING, logger=_WEBHOOK_BASE_LOGGER):
        DQWebhookAlertDestination(name="wh", webhook_url="https://example.com/hook")
    assert not any("plaintext" in r.message.lower() for r in caplog.records)
