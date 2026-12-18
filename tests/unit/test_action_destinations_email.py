"""Unit tests for *DQEmailAlertDestination*.

Delivery is exercised with an autospec'd *EmailClient*, so no SMTP connection is made.
"""

import logging
from datetime import datetime, timezone
from email.message import EmailMessage
from unittest.mock import MagicMock, create_autospec

import pytest

from databricks.labs.dqx.actions import (
    ActionContext,
    ActionServices,
    ActionStatus,
    DQAction,
    DQAlert,
    DQEmailAlertDestination,
    deserialize_actions,
    serialize_actions,
)
from databricks.labs.dqx.actions.delivery import WebhookClient
from databricks.labs.dqx.actions.email_delivery import EmailClient, SmtpCredentials, SmtpServer
from databricks.labs.dqx.actions.message import AlertMessage, StandardMessageBuilder
from databricks.labs.dqx.secrets import SecretResolver
from databricks.labs.dqx.config import DQSecret
from databricks.labs.dqx.errors import AlertDeliveryError, InvalidActionError

_RUN_TIME = datetime(2026, 12, 14, 9, 30, tzinfo=timezone.utc)


def _destination(**overrides: object) -> DQEmailAlertDestination:
    settings: dict[str, object] = {
        "name": "dq-email",
        "smtp_host": "email-smtp.us-east-1.amazonaws.com",
        "sender": "dq-alerts@example.com",
        "recipients": ["data-team@example.com", "oncall@example.com"],
    }
    settings.update(overrides)
    return DQEmailAlertDestination.model_validate(settings)


def _services(secrets: dict[str, str] | None = None) -> tuple[ActionServices, MagicMock]:
    resolver = create_autospec(SecretResolver, instance=True)
    resolver.resolve.side_effect = lambda value: (
        (secrets or {})[value.as_reference()] if isinstance(value, DQSecret) else value
    )
    webhook_client = create_autospec(WebhookClient, instance=True)
    email_client = create_autospec(EmailClient, instance=True)
    services = ActionServices(secret_resolver=resolver, webhook_client=webhook_client, email_client=email_client)
    return services, email_client


def _context() -> ActionContext:
    return ActionContext(metrics={"error_row_count": 12}, run_id="run-1", run_time=_RUN_TIME)


def _message() -> AlertMessage:
    return StandardMessageBuilder.build(
        action_name="orders_errors",
        condition="error_row_count > 0",
        metrics={"error_row_count": 12, "total_row_count": 100},
        run_id="run-1",
        run_time=_RUN_TIME,
        table="main.sales.orders",
        user_metadata={"owner": "sales-data"},
        extras={"collect_lineage": {"lineage_location": "main.dq.lineage"}},
    )


def _sent(email_client: MagicMock) -> tuple[EmailMessage, SmtpServer, SmtpCredentials | None]:
    email_client.send.assert_called_once()
    message, server, credentials = email_client.send.call_args.args
    return message, server, credentials


# ---------------------------------------------------------------------------
# Delivery
# ---------------------------------------------------------------------------


def test_delivers_plain_text_email() -> None:
    services, email_client = _services()
    _destination().deliver(_message(), _context(), services)

    message, server, credentials = _sent(email_client)
    assert message["From"] == "dq-alerts@example.com"
    assert message["To"] == "data-team@example.com, oncall@example.com"
    assert message["Subject"] == "DQX alert: orders_errors"
    assert message["Message-ID"].endswith("@example.com>")
    assert message["Date"]
    assert message.get_content_type() == "text/plain"
    body = message.get_content()
    for expected in (
        "Condition: error_row_count > 0",
        "Table: main.sales.orders",
        "Run ID: run-1",
        "Severity: error",
        "error_row_count: 12",
        "owner: sales-data",
        "collect_lineage.lineage_location: main.dq.lineage",
    ):
        assert expected in body
    assert server == SmtpServer(host="email-smtp.us-east-1.amazonaws.com", port=587)
    assert credentials is None


def test_secrets_are_resolved_at_delivery() -> None:
    services, email_client = _services(
        {"smtp/user": "AKIAEXAMPLE", "smtp/password": "secret-pw", "smtp/ca": "PEM-TEXT"}
    )
    destination = _destination(
        username={"secret": "smtp/user"},
        password={"secret": "smtp/password"},
        ca_certificate={"secret": "smtp/ca"},
    )
    destination.deliver(_message(), _context(), services)

    _, server, credentials = _sent(email_client)
    assert credentials == SmtpCredentials(username="AKIAEXAMPLE", password="secret-pw")
    assert server.ca_certificate == "PEM-TEXT"


def test_subject_stays_on_one_line() -> None:
    services, email_client = _services()
    message = StandardMessageBuilder.build(
        action_name="evil\r\nBcc: attacker@example.com",
        condition=None,
        metrics={},
        run_id="run-1",
        run_time=_RUN_TIME,
        table=None,
    )
    _destination().deliver(message, _context(), services)

    sent, _, _ = _sent(email_client)
    assert "\n" not in sent["Subject"]
    assert sent["Bcc"] is None


def test_delivery_failure_is_isolated_by_dq_alert() -> None:
    services, email_client = _services()
    email_client.send.side_effect = AlertDeliveryError("Email delivery to 'smtp' failed")
    alert = DQAlert(destinations=[_destination()])

    result = alert.execute(_context(), services)

    assert result.status == ActionStatus.UNHEALTHY
    assert "dq-email" in result.destination_errors


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


def test_implicit_tls_on_port_465() -> None:
    destination = _destination(smtp_port=465, use_ssl=True)

    assert destination.use_ssl


@pytest.mark.parametrize(
    "overrides, match",
    [
        ({"smtp_host": "127.0.0.1"}, "loopback"),
        ({"smtp_host": "10.0.0.25"}, "private"),
        ({"smtp_host": "169.254.169.254", "allow_private_hosts": True}, "cloud metadata"),
        ({"smtp_host": "smtp.example.com:587"}, "not a valid host"),
        ({"smtp_port": 8080}, "port 8080"),
        ({"smtp_port": 465}, "use_ssl"),
        ({"smtp_port": 587, "use_ssl": True}, "use_ssl"),
        ({"sender": "Data Team <dq@example.com>"}, "sender"),
        ({"sender": "dq@[10.0.0.1]"}, "sender"),
        ({"recipients": []}, "at least one"),
        ({"recipients": ["a@example.com, b@example.com"]}, "recipients"),
        ({"recipients": ["a@example.com\r\nBcc: attacker@example.com"]}, "recipients"),
        ({"recipients": ["not-an-address"]}, "recipients"),
        ({"recipients": ["alerts@exämple.com"]}, "recipients"),
        ({"recipients": ["ålerts@example.com"]}, "recipients"),
        ({"recipients": ["a@-x"]}, "recipients"),
        ({"sender": "dq@example-.com"}, "sender"),
        ({"ca_certificate": ""}, "empty"),
        ({"ca_certificate": "  "}, "empty"),
        ({"smtp_host": "100.64.0.10"}, "shared address space"),
        ({"username": "user"}, "both 'username' and 'password'"),
        ({"password": "pw"}, "both 'username' and 'password'"),
        ({"ca_certificate": "not a certificate"}, "PEM"),
        ({"name": ""}, "name"),
    ],
)
def test_invalid_settings_are_rejected(overrides: dict[str, object], match: str) -> None:
    with pytest.raises(InvalidActionError, match=match):
        _destination(**overrides)


def test_private_relay_allowed_on_opt_in() -> None:
    destination = _destination(smtp_host="10.0.0.25", smtp_port=25, allow_private_hosts=True)

    assert destination.smtp_host == "10.0.0.25"


def test_invalid_address_is_not_echoed_in_error() -> None:
    with pytest.raises(InvalidActionError) as exc_info:
        _destination(recipients=["person.name@@example.com"])

    assert "person.name" not in str(exc_info.value)


def test_plaintext_password_warns_once(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        DQAlert(destinations=[_destination(username="user", password="plaintext")])

    warnings = [r for r in caplog.records if "plaintext password" in r.getMessage()]
    assert len(warnings) == 1


def test_repr_hides_credentials() -> None:
    destination = _destination(username="AKIAEXAMPLEUSER", password="plaintext-smtp-password")

    for text in (repr(destination), str(destination), repr(DQAlert(destinations=[destination]))):
        assert "plaintext-smtp-password" not in text
        assert "AKIAEXAMPLEUSER" not in text
    assert destination.model_dump()["password"] == "plaintext-smtp-password"


def test_secret_password_does_not_warn(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        _destination(username=DQSecret(scope="smtp", key="user"), password=DQSecret(scope="smtp", key="pw"))

    assert not [r for r in caplog.records if "plaintext password" in r.getMessage()]


# ---------------------------------------------------------------------------
# Metadata form
# ---------------------------------------------------------------------------


def test_metadata_round_trip() -> None:
    metadata: list[dict[str, object]] = [
        {
            "condition": "error_row_count > 0",
            "action": {
                "type": "alert",
                "destinations": [
                    {
                        "type": "email",
                        "name": "dq-email",
                        "smtp_host": "smtp.azurecomm.net",
                        "sender": "DoNotReply@example.com",
                        "recipients": ["data-team@example.com"],
                        "username": {"secret": "smtp/user"},
                        "password": {"secret": "smtp/password"},
                    }
                ],
            },
        }
    ]

    actions = deserialize_actions(metadata)
    alert = actions[0].action
    assert isinstance(alert, DQAlert)
    destination = alert.destinations[0]

    assert isinstance(destination, DQEmailAlertDestination)
    assert destination.password == DQSecret(scope="smtp", key="password")
    assert deserialize_actions(serialize_actions(actions)) == actions


def test_class_and_metadata_forms_match() -> None:
    from_class = DQAction(
        condition="error_row_count > 0",
        action=DQAlert(destinations=[_destination()]),
    )
    from_metadata = deserialize_actions(serialize_actions([from_class]))[0]

    assert from_metadata == from_class
