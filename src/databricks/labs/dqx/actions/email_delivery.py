"""SMTP delivery client for email alert destinations.

Provides:
- *SMTP_PORTS* — the standard mail submission ports an SMTP server may use.
- *validate_smtp_server* — checks the host name and port before any connection is made.
- *SmtpServer* / *SmtpCredentials* — connection settings, with secrets already resolved.
- *EmailClient* — sends an *EmailMessage* over TLS with exponential-backoff retry.

Security notes:
- TLS is always used: implicit TLS (*use_ssl*) or STARTTLS, which fails if the server does not offer
  it. Certificates are always verified; a private certificate authority can be supplied instead.
- Host checks match the webhook client (see *disallowed_host_reasons*); private addresses are allowed
  only on explicit opt-in.
- Passwords, recipients and message contents are never included in log messages or raised exceptions.
"""

import smtplib
import socket
import ssl
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from email.message import EmailMessage
from typing import Protocol

from databricks.labs.dqx.actions.delivery import disallowed_host_reasons
from databricks.labs.dqx.actions.log_sanitize import sanitize_for_log
from databricks.labs.dqx.errors import AlertDeliveryError, InvalidParameterError

# Standard SMTP ports: 25 (relay), 465 (implicit TLS), 587 (submission with STARTTLS), and 2525 (a
# common alternative submission port offered by SendGrid, Mailgun, and others).
SMTP_PORTS: frozenset[int] = frozenset({25, 465, 587, 2525})

_MAX_HOST_LENGTH = 253
_MAX_LABEL_LENGTH = 63


def validate_smtp_server(host: str, port: int, *, allow_private_hosts: bool = False) -> None:
    """Validate that *host* and *port* are a safe SMTP server to connect to.

    *host* must be a bare host name or IP literal (no scheme, port, or path). The address checks match
    the webhook client: *localhost* and loopback, private, link-local, reserved, unspecified, and cloud
    metadata IP literals are rejected. *allow_private_hosts* permits private addresses only.

    Args:
        host: The SMTP server host name or IP literal.
        port: The SMTP server port; must be one of *SMTP_PORTS*.
        allow_private_hosts: Allow private IP literals, for an internal mail relay.

    Raises:
        InvalidParameterError: When the host or port is not allowed.
    """
    safe_host = sanitize_for_log(host)
    normalized = host.rstrip(".")
    if not normalized or not _is_host_name_or_ip(normalized):
        raise InvalidParameterError(f"SMTP host '{safe_host}' is not a valid host name or IP address.")
    reasons = disallowed_host_reasons(normalized, allow_private=allow_private_hosts)
    if reasons:
        raise InvalidParameterError(f"SMTP host '{safe_host}' is not allowed ({', '.join(reasons)}).")
    if port not in SMTP_PORTS:
        allowed = ", ".join(str(p) for p in sorted(SMTP_PORTS))
        raise InvalidParameterError(f"SMTP port {port} is not allowed; use one of: {allowed}.")


def _is_host_name_or_ip(host: str) -> bool:
    """Return True if *host* is an IP literal or an ASCII host name made of valid DNS labels."""
    if ":" in host:  # only an IPv6 literal may contain a colon
        return _is_ipv6_literal(host)
    if len(host) > _MAX_HOST_LENGTH:
        return False
    return all(_is_dns_label(label) for label in host.split("."))


def _is_ipv6_literal(host: str) -> bool:
    """Return True if *host* parses as an IPv6 address."""
    try:
        socket.inet_pton(socket.AF_INET6, host)
    except OSError:
        return False
    return True


def _is_dns_label(label: str) -> bool:
    """Return True if *label* is 1-63 ASCII letters, digits, or hyphens, not starting or ending with a hyphen."""
    if not 0 < len(label) <= _MAX_LABEL_LENGTH or label.startswith("-") or label.endswith("-"):
        return False
    return all(ch.isascii() and (ch.isalnum() or ch == "-") for ch in label)


def build_tls_context(ca_certificate: str | None = None) -> ssl.SSLContext:
    """Build a certificate-verifying TLS context, optionally trusting only a private certificate authority.

    Args:
        ca_certificate: PEM text of a private certificate authority. When given, only this authority
            is trusted (for an internal relay with a company-issued certificate); otherwise the system
            trust store is used.

    Returns:
        An *ssl.SSLContext* that verifies certificates and host names and requires TLS 1.2 or newer.

    Raises:
        InvalidParameterError: When *ca_certificate* is not valid PEM certificate text.
    """
    try:
        context = ssl.create_default_context(cadata=ca_certificate) if ca_certificate else ssl.create_default_context()
    except (ssl.SSLError, ValueError):
        raise InvalidParameterError("SMTP 'ca_certificate' is not a valid PEM certificate.") from None
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    return context


@dataclass(frozen=True)
class SmtpServer:
    """Connection settings for an SMTP server.

    Attributes:
        host: The SMTP server host name or IP literal.
        port: The SMTP server port; one of *SMTP_PORTS*.
        use_ssl: *True* for implicit TLS (usually port 465); *False* for STARTTLS (ports 25, 587, 2525).
        allow_private_hosts: Allow a private IP literal as *host*, for an internal mail relay.
        ca_certificate: PEM text of a private certificate authority to trust instead of the system
            trust store, or *None*.
    """

    host: str
    port: int = 587
    use_ssl: bool = False
    allow_private_hosts: bool = False
    ca_certificate: str | None = None


@dataclass(frozen=True)
class SmtpCredentials:
    """SMTP login credentials, already resolved from any secret references.

    Attributes:
        username: The SMTP user name.
        password: The SMTP password. Never logged or included in errors.
    """

    username: str
    password: str = field(repr=False)


class SmtpConnection(Protocol):
    """The subset of *smtplib.SMTP* used by *EmailClient*; any compatible object (e.g. a test fake) works."""

    def starttls(self, *, context: ssl.SSLContext) -> object: ...

    def login(self, user: str, password: str) -> object: ...

    def send_message(self, msg: EmailMessage) -> dict[str, tuple[int, bytes]]: ...

    def quit(self) -> object: ...

    def close(self) -> None: ...


# Opens a connection: (server, tls_context, timeout_seconds) -> connection.
SmtpConnector = Callable[[SmtpServer, ssl.SSLContext, float], SmtpConnection]


def _connect(server: SmtpServer, context: ssl.SSLContext, timeout: float) -> SmtpConnection:
    """Open an *smtplib* connection: implicit TLS when *server.use_ssl*, otherwise plain until STARTTLS."""
    if server.use_ssl:
        return smtplib.SMTP_SSL(server.host, server.port, timeout=timeout, context=context)
    return smtplib.SMTP(server.host, server.port, timeout=timeout)


def _is_transient(exc: Exception) -> bool:
    """Return True if a failed SMTP attempt is worth retrying.

    Temporary SMTP replies (4xx), dropped connections, and network errors are retried. Failed logins,
    a server without a required extension (STARTTLS, AUTH, SMTPUTF8), TLS and certificate errors, and
    permanent replies (5xx) are not.
    """
    if isinstance(exc, (smtplib.SMTPAuthenticationError, smtplib.SMTPNotSupportedError, ssl.SSLError)):
        return False
    if isinstance(exc, smtplib.SMTPRecipientsRefused):
        return all(400 <= code < 500 for code, _ in exc.recipients.values())
    if isinstance(exc, smtplib.SMTPResponseException):
        return 400 <= exc.smtp_code < 500
    # SMTPServerDisconnected, timeouts, refused connections, and DNS failures.
    return isinstance(exc, OSError)


class EmailClient:
    """Sends an *EmailMessage* to an SMTP server over TLS, retrying temporary failures.

    The server settings are validated before any connection is made. Error messages name the host but
    never include the password, recipients, or message contents.

    Args:
        max_retries: Maximum number of retry attempts after the initial attempt fails.
        base_delay: Initial retry delay in seconds; doubles on each subsequent attempt.
        max_delay: Maximum delay cap in seconds.
        timeout: Per-connection socket timeout in seconds.
        sleeper: Callable used to sleep between retries; injectable for testing.
        connector: Callable that opens the SMTP connection; injectable for testing. Defaults to
            *smtplib.SMTP_SSL* or *smtplib.SMTP* depending on *SmtpServer.use_ssl*.
    """

    def __init__(
        self,
        *,
        max_retries: int = 3,
        base_delay: float = 1.0,
        max_delay: float = 30.0,
        timeout: float = 30.0,
        sleeper: Callable[[float], None] = time.sleep,
        connector: SmtpConnector | None = None,
    ) -> None:
        self._max_retries = max_retries
        self._base_delay = base_delay
        self._max_delay = max_delay
        self._timeout = timeout
        self._sleeper = sleeper
        self._connector: SmtpConnector = connector if connector is not None else _connect

    def send(self, message: EmailMessage, server: SmtpServer, credentials: SmtpCredentials | None = None) -> None:
        """Send *message* through *server*, retrying temporary failures with exponential backoff.

        Args:
            message: The email to send; its *From* and *To* headers define the envelope.
            server: The SMTP server settings.
            credentials: Login credentials, or *None* for a relay that does not require login.

        Raises:
            InvalidParameterError: When the server settings or *ca_certificate* are not allowed.
            AlertDeliveryError: When the message cannot be sent, or the server refuses some recipients.
        """
        validate_smtp_server(server.host, server.port, allow_private_hosts=server.allow_private_hosts)
        context = build_tls_context(server.ca_certificate)
        host = sanitize_for_log(server.host)
        total_attempts = self._max_retries + 1

        for attempt in range(total_attempts):
            try:
                refused = self._send_once(message, server, credentials, context)
            except smtplib.SMTPAuthenticationError as exc:
                raise AlertDeliveryError(f"SMTP login to '{host}' failed (code {exc.smtp_code})") from None
            except OSError as exc:  # SMTPException and ssl.SSLError are OSError subclasses
                if not _is_transient(exc) or attempt == total_attempts - 1:
                    raise AlertDeliveryError(
                        f"Email delivery to '{host}' failed after {attempt + 1} attempt(s) ({type(exc).__name__})"
                    ) from None
                self._sleeper(min(self._base_delay * (2**attempt), self._max_delay))
                continue
            if refused:
                # Some recipients got the message; retrying would send it to them again.
                raise AlertDeliveryError(f"SMTP server '{host}' refused {len(refused)} recipient(s)")
            return

    def _send_once(
        self,
        message: EmailMessage,
        server: SmtpServer,
        credentials: SmtpCredentials | None,
        context: ssl.SSLContext,
    ) -> dict[str, tuple[int, bytes]]:
        """Connect, secure the connection, log in, and send *message* once; return any refused recipients.

        Raises:
            AlertDeliveryError: When the server does not support STARTTLS, or does not support login
                while *credentials* are given. Neither is retried.
        """
        host = sanitize_for_log(server.host)
        connection = self._connector(server, context, self._timeout)
        try:
            # smtplib raises SMTPNotSupportedError both for a missing STARTTLS and a missing AUTH
            # extension, so each call reports its own cause.
            if not server.use_ssl:
                try:
                    connection.starttls(context=context)
                except smtplib.SMTPNotSupportedError:
                    raise AlertDeliveryError(f"SMTP server '{host}' does not support STARTTLS") from None
            if credentials is not None:
                try:
                    connection.login(credentials.username, credentials.password)
                except smtplib.SMTPNotSupportedError:
                    raise AlertDeliveryError(f"SMTP server '{host}' does not support login (AUTH)") from None
            return connection.send_message(message)
        finally:
            _close_quietly(connection)


def _close_quietly(connection: SmtpConnection) -> None:
    """End the SMTP session, falling back to closing the socket if the server is unreachable."""
    try:
        connection.quit()
    except OSError:  # includes SMTPException
        connection.close()


__all__ = [
    "SMTP_PORTS",
    "EmailClient",
    "SmtpConnection",
    "SmtpConnector",
    "SmtpCredentials",
    "SmtpServer",
    "build_tls_context",
    "validate_smtp_server",
]
