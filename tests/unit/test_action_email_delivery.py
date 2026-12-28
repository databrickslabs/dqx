"""Unit tests for the SMTP email client (*EmailClient*) and its server checks.

No network I/O: every test injects a fake connection through *EmailClient(connector=...)*.
"""

import smtplib
import socket
import ssl
from collections.abc import Iterator
from email.message import EmailMessage

import pytest

from databricks.labs.dqx.actions.email_delivery import (
    EmailClient,
    SmtplibConnector,
    is_dns_name,
    resolve_host,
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
    """Hands out one connection per attempt and records the server settings and addresses it was called with."""

    def __init__(self, connections: list[FakeSmtpConnection]) -> None:
        self._connections = list(connections)
        self.servers: list[SmtpServer] = []
        self.addresses: list[list[str]] = []

    def __call__(
        self, server: SmtpServer, addresses: list[str], context: ssl.SSLContext, timeout: float
    ) -> FakeSmtpConnection:
        assert context.minimum_version == ssl.TLSVersion.TLSv1_2
        assert timeout > 0
        self.servers.append(server)
        self.addresses.append(addresses)
        return self._connections.pop(0)


class FakeResolver:
    """Resolves host names from a fixed table, or raises *socket.gaierror* for unknown names."""

    def __init__(self, table: dict[str, list[str]] | None = None) -> None:
        self._table = {"smtp.example.com": ["93.184.216.34"], **(table or {})}
        self.calls: list[str] = []

    def __call__(self, host: str, port: int) -> list[str]:
        assert port > 0
        self.calls.append(host)
        if host not in self._table:
            raise socket.gaierror("name not known")
        return self._table[host]


def _message() -> EmailMessage:
    msg = EmailMessage()
    msg["From"] = "dq@example.com"
    msg["To"] = _RECIPIENT
    msg["Subject"] = "DQX alert: test"
    msg.set_content("body")
    return msg


def _client(
    connections: list[FakeSmtpConnection],
    sleeps: list[float] | None = None,
    resolver: FakeResolver | None = None,
    connector: FakeConnector | None = None,
) -> EmailClient:
    recorded = sleeps if sleeps is not None else []
    return EmailClient(
        connector=connector or FakeConnector(connections),
        sleeper=recorded.append,
        resolver=resolver or FakeResolver(),
    )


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
    "step, error",
    [
        ("starttls", smtplib.SMTPServerDisconnected("dropped")),
        ("login", TimeoutError("timed out")),
        ("send_message", smtplib.SMTPDataError(451, b"try again later")),
        ("send_message", smtplib.SMTPSenderRefused(421, b"busy", "dq@example.com")),
        ("send_message", smtplib.SMTPRecipientsRefused({_RECIPIENT: (450, b"mailbox busy")})),
    ],
)
def test_temporary_failure_is_retried(step: str, error: Exception) -> None:
    sleeps: list[float] = []
    failing = FakeSmtpConnection(errors={step: error})
    healthy = FakeSmtpConnection()
    _client([failing, healthy], sleeps).send(_message(), _SERVER, _CREDENTIALS)

    assert len(healthy.sent) == 1
    assert sleeps == [1.0]


@pytest.mark.parametrize(
    "error", [smtplib.SMTPServerDisconnected("dropped"), TimeoutError("timed out"), ConnectionResetError("reset")]
)
def test_connection_lost_while_sending_is_retried_with_same_message_id(error: Exception) -> None:
    sleeps: list[float] = []
    failing = FakeSmtpConnection(errors={"send_message": error})
    healthy = FakeSmtpConnection()
    message = _message()
    message["Message-ID"] = "<alert-1@example.com>"
    _client([failing, healthy], sleeps).send(message, _SERVER)

    assert failing.calls.count("send_message") == 1
    assert [sent["Message-ID"] for sent in healthy.sent] == ["<alert-1@example.com>"]
    assert sleeps == [1.0]


def test_smtp_exception_without_reply_is_not_retried() -> None:
    sleeps: list[float] = []
    conn = FakeSmtpConnection(errors={"login": smtplib.SMTPException("No suitable authentication method found.")})
    with pytest.raises(AlertDeliveryError, match="after 1 attempt"):
        _client([conn], sleeps).send(_message(), _SERVER, _CREDENTIALS)

    assert not sleeps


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
        ("send_message", smtplib.SMTPNotSupportedError("SMTPUTF8 not supported"), "SMTPNotSupportedError"),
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


@pytest.mark.parametrize("value", ["", "   ", "\n"])
def test_empty_certificate_authority_is_rejected(value: str) -> None:
    with pytest.raises(InvalidParameterError, match="empty"):
        build_tls_context(value)


def test_empty_certificate_authority_is_rejected_when_sending() -> None:
    connector = FakeConnector([])
    with pytest.raises(InvalidParameterError, match="empty"):
        _client([], connector=connector).send(_message(), SmtpServer(host="smtp.example.com", ca_certificate=""))

    assert not connector.addresses


def test_invalid_certificate_authority_is_rejected() -> None:
    with pytest.raises(InvalidParameterError, match="PEM"):
        build_tls_context("not a certificate")


# ---------------------------------------------------------------------------
# Host resolution
# ---------------------------------------------------------------------------


def test_connects_only_to_the_checked_addresses() -> None:
    connector = FakeConnector([FakeSmtpConnection()])
    resolver = FakeResolver({"smtp.example.com": ["93.184.216.34", "2606:2800:220:1::1"]})
    _client([], resolver=resolver, connector=connector).send(_message(), _SERVER)

    assert resolver.calls == ["smtp.example.com"]
    assert connector.addresses == [["93.184.216.34", "2606:2800:220:1::1"]]


@pytest.mark.parametrize(
    "addresses, match",
    [
        (["127.0.0.1"], "loopback"),
        (["93.184.216.34", "10.0.0.5"], "private"),
        (["100.64.0.10"], "shared address space"),
        (["169.254.169.254"], "cloud metadata"),
        (["::1"], "loopback"),
    ],
)
def test_host_name_resolving_to_internal_address_is_rejected(addresses: list[str], match: str) -> None:
    connector = FakeConnector([])
    resolver = FakeResolver({"relay.example.com": addresses})
    client = _client([], resolver=resolver, connector=connector)
    with pytest.raises(InvalidParameterError, match=f"resolves to an address that is not allowed.*{match}"):
        client.send(_message(), SmtpServer(host="relay.example.com"))

    assert not connector.addresses


def test_host_name_resolving_to_private_address_allowed_on_opt_in() -> None:
    connector = FakeConnector([FakeSmtpConnection()])
    resolver = FakeResolver({"relay.corp.example": ["10.0.0.25"]})
    server = SmtpServer(host="relay.corp.example", port=25, allow_private_hosts=True)
    _client([], resolver=resolver, connector=connector).send(_message(), server)

    assert connector.addresses == [["10.0.0.25"]]


def test_loopback_name_blocked_even_on_opt_in() -> None:
    resolver = FakeResolver({"127.0.0.1.nip.io": ["127.0.0.1"]})
    server = SmtpServer(host="127.0.0.1.nip.io", port=25, allow_private_hosts=True)
    with pytest.raises(InvalidParameterError, match="loopback"):
        _client([], resolver=resolver).send(_message(), server)


def test_resolution_failure_is_retried() -> None:
    sleeps: list[float] = []
    connector = FakeConnector([FakeSmtpConnection()])
    resolver = FakeResolver()
    attempts = {"count": 0}

    def flaky(host: str, port: int) -> list[str]:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise socket.gaierror("temporary failure in name resolution")
        return resolver(host, port)

    EmailClient(connector=connector, sleeper=sleeps.append, resolver=flaky).send(_message(), _SERVER)

    assert attempts["count"] == 2
    assert sleeps == [1.0]


# ---------------------------------------------------------------------------
# EmailClient settings
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "max_retries, base_delay, max_delay, timeout",
    [(-1, 1.0, 30.0, 30.0), (3, -1.0, 30.0, 30.0), (3, 1.0, -0.5, 30.0), (3, 1.0, 30.0, 0.0), (3, 1.0, 30.0, -5.0)],
)
def test_invalid_client_settings_are_rejected(
    max_retries: int, base_delay: float, max_delay: float, timeout: float
) -> None:
    with pytest.raises(InvalidParameterError):
        EmailClient(max_retries=max_retries, base_delay=base_delay, max_delay=max_delay, timeout=timeout)


@pytest.mark.parametrize("host", ["example.com", "smtp-relay.gmail.com", "localhost", "a" * 63 + ".com"])
def test_is_dns_name_accepts_ascii_host_names(host: str) -> None:
    assert is_dns_name(host)


@pytest.mark.parametrize("host", ["", "-x", "x-", "exämple.com", "a..b", "a" * 64 + ".com", "a b.com", "[10.0.0.1]"])
def test_is_dns_name_rejects_invalid_names(host: str) -> None:
    assert not is_dns_name(host)


# ---------------------------------------------------------------------------
# SmtplibConnector (real smtplib over an in-memory socket pair; no network)
# ---------------------------------------------------------------------------


class ScriptedSockets:
    """Hands out client ends of socket pairs whose server end has already sent a fixed SMTP script.

    smtplib reads each reply from the buffered client end, so no server thread is needed. Addresses in
    *refuse* raise *ConnectionRefusedError* instead, to test trying the next address.
    """

    def __init__(self, replies: list[bytes], refuse: frozenset[str] = frozenset()) -> None:
        self._replies = replies
        self._refuse = refuse
        self.addresses: list[tuple[str, int]] = []
        self.sockets: list[socket.socket] = []

    def __call__(self, address: tuple[str, int], timeout: float) -> socket.socket:
        assert timeout > 0
        self.addresses.append(address)
        if address[0] in self._refuse:
            raise ConnectionRefusedError("connection refused")
        client, server = socket.socketpair()
        client.settimeout(5)  # fail instead of hanging if the script doesn't match
        server.sendall(b"".join(self._replies))
        self.sockets += [client, server]
        return client

    def close(self) -> None:
        for sock in self.sockets:
            sock.close()


_GREETING = b"220 smtp.example.com ESMTP\r\n"
_EHLO_WITHOUT_STARTTLS = b"250 smtp.example.com\r\n"
_QUIT = b"221 bye\r\n"


@pytest.fixture
def scripted_sockets() -> Iterator[list[ScriptedSockets]]:
    created: list[ScriptedSockets] = []
    yield created
    for sockets in created:
        sockets.close()


def _smtplib_client(
    sockets: ScriptedSockets, resolver: FakeResolver | None = None, sleeps: list[float] | None = None
) -> EmailClient:
    recorded = sleeps if sleeps is not None else []
    return EmailClient(
        connector=SmtplibConnector(create_connection=sockets),
        resolver=resolver or FakeResolver(),
        sleeper=recorded.append,
        max_retries=1,
    )


def test_smtplib_connector_connects_to_checked_address(scripted_sockets: list[ScriptedSockets]) -> None:
    sockets = ScriptedSockets([_GREETING, _EHLO_WITHOUT_STARTTLS, _QUIT])
    scripted_sockets.append(sockets)
    sleeps: list[float] = []
    with pytest.raises(AlertDeliveryError, match="does not support STARTTLS"):
        _smtplib_client(sockets, sleeps=sleeps).send(_message(), _SERVER)

    assert sockets.addresses == [("93.184.216.34", 587)]
    assert not sleeps


def test_smtplib_connector_tries_next_address(scripted_sockets: list[ScriptedSockets]) -> None:
    sockets = ScriptedSockets([_GREETING, _EHLO_WITHOUT_STARTTLS, _QUIT], refuse=frozenset({"93.184.216.34"}))
    scripted_sockets.append(sockets)
    resolver = FakeResolver({"smtp.example.com": ["93.184.216.34", "93.184.216.35"]})
    with pytest.raises(AlertDeliveryError, match="does not support STARTTLS"):
        _smtplib_client(sockets, resolver=resolver).send(_message(), _SERVER)

    assert sockets.addresses == [("93.184.216.34", 587), ("93.184.216.35", 587)]


def test_smtplib_connector_retries_when_every_address_refuses(scripted_sockets: list[ScriptedSockets]) -> None:
    sockets = ScriptedSockets([], refuse=frozenset({"93.184.216.34"}))
    scripted_sockets.append(sockets)
    sleeps: list[float] = []
    with pytest.raises(AlertDeliveryError, match=r"after 2 attempt\(s\) \(ConnectionRefusedError\)"):
        _smtplib_client(sockets, sleeps=sleeps).send(_message(), _SERVER)

    assert len(sockets.addresses) == 2
    assert sleeps == [1.0]


def test_smtplib_connector_fails_when_host_has_no_address(scripted_sockets: list[ScriptedSockets]) -> None:
    sockets = ScriptedSockets([])
    scripted_sockets.append(sockets)
    resolver = FakeResolver({"smtp.example.com": []})
    with pytest.raises(AlertDeliveryError, match=r"after 2 attempt\(s\) \(OSError\)"):
        _smtplib_client(sockets, resolver=resolver).send(_message(), _SERVER)

    assert not sockets.addresses


def test_smtplib_connector_implicit_tls_rejects_plain_server(scripted_sockets: list[ScriptedSockets]) -> None:
    sockets = ScriptedSockets([_GREETING])
    scripted_sockets.append(sockets)
    sleeps: list[float] = []
    server = SmtpServer(host="smtp.example.com", port=465, use_ssl=True)
    with pytest.raises(AlertDeliveryError, match="SSLError"):
        _smtplib_client(sockets, sleeps=sleeps).send(_message(), server)

    assert sockets.addresses == [("93.184.216.34", 465)]
    assert not sleeps


def test_resolve_host_returns_ip_literal_unchanged() -> None:
    assert resolve_host("192.0.2.10", 587) == ["192.0.2.10"]


def test_every_disallowed_reason_is_reported_once() -> None:
    resolver = FakeResolver({"relay.example.com": ["10.0.0.1", "10.0.0.2", "127.0.0.1"]})
    with pytest.raises(InvalidParameterError) as exc_info:
        _client([], resolver=resolver).send(_message(), SmtpServer(host="relay.example.com"))

    message = str(exc_info.value)
    assert message.count("private") == 1
    assert "loopback" in message
