"""Unit tests for the SMTP email client (*EmailClient*) and its server checks.

No network I/O: every test injects a fake connection through *EmailClient(connector=...)*.
"""

import smtplib
import ssl
from email.message import EmailMessage

import pytest

from databricks.labs.dqx.actions.email_delivery import (
    EmailClient,
    SmtpCredentials,
    SmtpServer,
    build_tls_context,
    validate_smtp_server,
)
from databricks.labs.dqx.errors import AlertDeliveryError, InvalidParameterError

_PASSWORD = "s3cr3t-password"
_RECIPIENT = "oncall@example.com"


class FakeSmtpConnection:
    """Records SMTP calls; raises the queued error for the first matching step."""

    def __init__(
        self, errors: dict[str, Exception] | None = None, refused: dict[str, tuple[int, bytes]] | None = None
    ) -> None:
        self.calls: list[str] = []
        self.login_args: tuple[str, str] | None = None
        self.sent: list[EmailMessage] = []
        self._errors = errors or {}
        self._refused = refused or {}

    def _step(self, name: str) -> None:
        self.calls.append(name)
        if name in self._errors:
            raise self._errors[name]

    def starttls(self, *, context: ssl.SSLContext) -> None:
        assert context.verify_mode == ssl.CERT_REQUIRED
        assert context.check_hostname
        self._step("starttls")

    def login(self, user: str, password: str) -> None:
        self._step("login")
        self.login_args = (user, password)

    def send_message(self, msg: EmailMessage) -> dict[str, tuple[int, bytes]]:
        self._step("send_message")
        self.sent.append(msg)
        return self._refused

    def quit(self) -> None:
        self._step("quit")

    def close(self) -> None:
        self.calls.append("close")


class FakeConnector:
    """Hands out one connection per attempt and records the server settings it was called with."""

    def __init__(self, connections: list[FakeSmtpConnection]) -> None:
        self._connections = list(connections)
        self.servers: list[SmtpServer] = []

    def __call__(self, server: SmtpServer, context: ssl.SSLContext, timeout: float) -> FakeSmtpConnection:
        assert context.minimum_version == ssl.TLSVersion.TLSv1_2
        assert timeout > 0
        self.servers.append(server)
        return self._connections.pop(0)


def _message() -> EmailMessage:
    msg = EmailMessage()
    msg["From"] = "dq@example.com"
    msg["To"] = _RECIPIENT
    msg["Subject"] = "DQX alert: test"
    msg.set_content("body")
    return msg


def _client(connections: list[FakeSmtpConnection], sleeps: list[float] | None = None) -> EmailClient:
    recorded = sleeps if sleeps is not None else []
    return EmailClient(connector=FakeConnector(connections), sleeper=recorded.append)


_SERVER = SmtpServer(host="smtp.example.com")
_CREDENTIALS = SmtpCredentials(username="smtp-user", password=_PASSWORD)


# ---------------------------------------------------------------------------
# Successful sends
# ---------------------------------------------------------------------------


def test_starttls_then_login_then_send() -> None:
    conn = FakeSmtpConnection()
    _client([conn]).send(_message(), _SERVER, _CREDENTIALS)

    assert conn.calls == ["starttls", "login", "send_message", "quit"]
    assert conn.login_args == ("smtp-user", _PASSWORD)
    assert len(conn.sent) == 1


def test_implicit_tls_skips_starttls() -> None:
    conn = FakeSmtpConnection()
    _client([conn]).send(_message(), SmtpServer(host="smtp.example.com", port=465, use_ssl=True), _CREDENTIALS)

    assert conn.calls == ["login", "send_message", "quit"]


def test_no_login_without_credentials() -> None:
    conn = FakeSmtpConnection()
    _client([conn]).send(_message(), _SERVER)

    assert conn.calls == ["starttls", "send_message", "quit"]


def test_close_when_quit_fails() -> None:
    conn = FakeSmtpConnection(errors={"quit": smtplib.SMTPServerDisconnected("gone")})
    _client([conn]).send(_message(), _SERVER)

    assert conn.calls[-2:] == ["quit", "close"]


def test_credentials_repr_hides_password() -> None:
    assert _PASSWORD not in repr(_CREDENTIALS)


# ---------------------------------------------------------------------------
# Retries
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "error",
    [
        smtplib.SMTPServerDisconnected("dropped"),
        smtplib.SMTPDataError(451, b"try again later"),
        smtplib.SMTPSenderRefused(421, b"busy", "dq@example.com"),
        TimeoutError("timed out"),
        smtplib.SMTPRecipientsRefused({_RECIPIENT: (450, b"mailbox busy")}),
    ],
)
def test_temporary_failure_is_retried(error: Exception) -> None:
    sleeps: list[float] = []
    failing = FakeSmtpConnection(errors={"send_message": error})
    healthy = FakeSmtpConnection()
    _client([failing, healthy], sleeps).send(_message(), _SERVER)

    assert len(healthy.sent) == 1
    assert sleeps == [1.0]


def test_retries_back_off_then_give_up() -> None:
    sleeps: list[float] = []
    connections = [FakeSmtpConnection(errors={"send_message": smtplib.SMTPDataError(451, b"later")}) for _ in range(4)]
    with pytest.raises(AlertDeliveryError, match="after 4 attempt"):
        _client(connections, sleeps).send(_message(), _SERVER)

    assert sleeps == [1.0, 2.0, 4.0]


@pytest.mark.parametrize(
    "step, error, match",
    [
        ("login", smtplib.SMTPAuthenticationError(535, b"bad credentials"), "login"),
        ("starttls", smtplib.SMTPNotSupportedError("STARTTLS extension not supported by server."), "STARTTLS"),
        ("login", smtplib.SMTPNotSupportedError("SMTP AUTH extension not supported by server."), r"login \(AUTH\)"),
        ("starttls", ssl.SSLCertVerificationError("certificate verify failed"), "SSLCertVerificationError"),
        ("send_message", smtplib.SMTPDataError(554, b"rejected"), "SMTPDataError"),
        ("send_message", smtplib.SMTPRecipientsRefused({_RECIPIENT: (550, b"no such user")}), "SMTPRecipients"),
    ],
)
def test_permanent_failure_is_not_retried(step: str, error: Exception, match: str) -> None:
    sleeps: list[float] = []
    conn = FakeSmtpConnection(errors={step: error})
    with pytest.raises(AlertDeliveryError, match=match):
        _client([conn], sleeps).send(_message(), _SERVER, _CREDENTIALS)

    assert not sleeps


def test_partly_refused_recipients_raise_without_resending() -> None:
    sleeps: list[float] = []
    conn = FakeSmtpConnection(refused={_RECIPIENT: (550, b"no such user")})
    with pytest.raises(AlertDeliveryError, match="refused 1 recipient") as exc_info:
        _client([conn], sleeps).send(_message(), _SERVER)

    assert len(conn.sent) == 1
    assert not sleeps
    assert _RECIPIENT not in str(exc_info.value)


def test_errors_never_include_password_or_recipients() -> None:
    conn = FakeSmtpConnection(errors={"login": smtplib.SMTPAuthenticationError(535, _PASSWORD.encode())})
    with pytest.raises(AlertDeliveryError) as exc_info:
        _client([conn]).send(_message(), _SERVER, _CREDENTIALS)

    assert _PASSWORD not in str(exc_info.value)
    assert exc_info.value.__cause__ is None


def test_server_is_validated_before_connecting() -> None:
    connector = FakeConnector([])
    client = EmailClient(connector=connector)
    with pytest.raises(InvalidParameterError, match="loopback"):
        client.send(_message(), SmtpServer(host="127.0.0.1"))

    assert not connector.servers


# ---------------------------------------------------------------------------
# validate_smtp_server
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "host",
    ["smtp.example.com", "email-smtp.us-east-1.amazonaws.com", "smtp.azurecomm.net", "smtp.example.com.", "8.8.8.8"],
)
def test_public_hosts_are_allowed(host: str) -> None:
    validate_smtp_server(host, 587)


@pytest.mark.parametrize(
    "host, match",
    [
        ("localhost", "loopback"),
        ("127.0.0.1", "loopback"),
        ("0177.0.0.1", "loopback"),
        ("::1", "loopback"),
        ("10.0.0.5", "private"),
        ("192.168.1.10", "private"),
        ("169.254.169.254", "cloud metadata"),
        ("0.0.0.0", "unspecified"),
        ("", "not a valid host"),
        ("smtp.example.com:587", "not a valid host"),
        ("smtps://smtp.example.com", "not a valid host"),
        ("smtp example.com", "not a valid host"),
        ("-smtp.example.com", "not a valid host"),
        ("smtp.example.com\r\n", "not a valid host"),
    ],
)
def test_unsafe_or_malformed_hosts_are_rejected(host: str, match: str) -> None:
    with pytest.raises(InvalidParameterError, match=match):
        validate_smtp_server(host, 587)


@pytest.mark.parametrize("host", ["10.0.0.5", "172.16.0.1", "192.168.1.10", "fd00::25", "::ffff:10.0.0.5"])
def test_private_hosts_allowed_on_opt_in(host: str) -> None:
    validate_smtp_server(host, 587, allow_private_hosts=True)


@pytest.mark.parametrize(
    "host, match",
    [
        ("localhost", "loopback"),
        ("127.0.0.1", "loopback"),
        ("::ffff:127.0.0.1", "loopback"),
        ("169.254.169.254", "cloud metadata"),
        ("169.254.10.10", "link-local"),
        ("0.0.0.0", "unspecified"),
    ],
)
def test_loopback_metadata_and_link_local_blocked_even_on_opt_in(host: str, match: str) -> None:
    with pytest.raises(InvalidParameterError, match=match):
        validate_smtp_server(host, 587, allow_private_hosts=True)


@pytest.mark.parametrize("port", [25, 465, 587, 2525])
def test_standard_ports_are_allowed(port: int) -> None:
    validate_smtp_server("smtp.example.com", port)


@pytest.mark.parametrize("port", [0, 22, 80, 443, 8025])
def test_other_ports_are_rejected(port: int) -> None:
    with pytest.raises(InvalidParameterError, match="port"):
        validate_smtp_server("smtp.example.com", port)


# ---------------------------------------------------------------------------
# build_tls_context
# ---------------------------------------------------------------------------


def test_default_tls_context_verifies_certificates() -> None:
    context = build_tls_context()

    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname
    assert context.minimum_version == ssl.TLSVersion.TLSv1_2


def test_private_certificate_authority_is_trusted() -> None:
    certifi = pytest.importorskip("certifi")
    with open(certifi.where(), encoding="utf-8") as bundle:
        pem = bundle.read()
    first_cert = pem[pem.index("-----BEGIN CERTIFICATE-----") : pem.index("-----END CERTIFICATE-----") + 25]

    context = build_tls_context(first_cert)

    assert context.verify_mode == ssl.CERT_REQUIRED
    assert len(context.get_ca_certs()) == 1


def test_invalid_certificate_authority_is_rejected() -> None:
    with pytest.raises(InvalidParameterError, match="PEM"):
        build_tls_context("not a certificate")
