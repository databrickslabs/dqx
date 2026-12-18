"""SMTP delivery client for email alert destinations.

Provides:
- *SMTP_PORTS* — the standard mail submission ports an SMTP server may use.
- *validate_smtp_server* — checks the host name and port before any connection is made.
- *is_dns_name* — checks that a host name is ASCII and made of valid DNS labels.
- *resolve_host* — resolves a host name to its IP addresses.
- *SmtplibConnector* — opens an *smtplib* connection to one of the checked addresses.
- *SmtpServer* / *SmtpCredentials* — connection settings, with secrets already resolved.
- *EmailClient* — sends an *EmailMessage* over TLS with exponential-backoff retry.

Security notes:
- TLS is always used: implicit TLS (*use_ssl*) or STARTTLS, which fails if the server does not offer
  it. Certificates are always verified; a private certificate authority can be supplied instead.
- Host checks match the webhook client (see *disallowed_host_reasons*); private addresses are allowed
  only on explicit opt-in. Unlike the webhook client, a host name is also resolved before each attempt,
  every resolved address is checked, and the connection goes to an address that was checked.
- Delivery is at least once: a dropped connection is retried even while the message is being sent,
  because a missed alert costs more than a duplicate. A retry resends the same message, with the same
  *Message-ID*, so a mail client can recognise the copy.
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
    return is_dns_name(host)


def is_dns_name(host: str) -> bool:
    """Return True if *host* is an ASCII host name made of valid DNS labels.

    Each label is 1-63 ASCII letters, digits, or hyphens and does not start or end with a hyphen; the
    whole name is at most 253 characters.

    Args:
        host: The host name to check, without a trailing dot.

    Returns:
        True if *host* is a valid ASCII host name.
    """
    if not host or len(host) > _MAX_HOST_LENGTH:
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
            is trusted (for an internal relay with a company-issued certificate). When *None*, the
            system trust store is used. An empty value is rejected rather than treated as *None*, so a
            blank setting or secret can't silently widen trust to every public authority.

    Returns:
        An *ssl.SSLContext* that verifies certificates and host names and requires TLS 1.2 or newer.

    Raises:
        InvalidParameterError: When *ca_certificate* is empty or not valid PEM certificate text.
    """
    if ca_certificate is not None and not ca_certificate.strip():
        raise InvalidParameterError("SMTP 'ca_certificate' is empty; leave it unset to use the system trust store.")
    try:
        context = (
            ssl.create_default_context()
            if ca_certificate is None
            else ssl.create_default_context(cadata=ca_certificate)
        )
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


# Opens a connection: (server, checked_addresses, tls_context, timeout_seconds) -> connection.
SmtpConnector = Callable[[SmtpServer, list[str], ssl.SSLContext, float], SmtpConnection]

# Resolves a host: (host, port) -> IP addresses.
HostResolver = Callable[[str, int], list[str]]


def resolve_host(host: str, port: int) -> list[str]:
    """Resolve *host* to its IP addresses, in the order the system resolver returns them.

    Args:
        host: A host name or IP literal.
        port: The port to resolve for.

    Returns:
        The distinct IP addresses of *host*.

    Raises:
        OSError: When *host* cannot be resolved (*socket.gaierror*).
    """
    infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return list(dict.fromkeys(str(info[4][0]) for info in infos))


# Opens a TCP connection: ((address, port), timeout_seconds) -> socket. Same shape as *socket.create_connection*.
SocketOpener = Callable[[tuple[str, int], float], socket.socket]


class _CheckedAddressSMTP(smtplib.SMTP):
    """*smtplib.SMTP* that opens its socket with *open_socket*, keeping the host name for STARTTLS."""

    def __init__(
        self, host: str, port: int, *, open_socket: Callable[[str, int, float], socket.socket], timeout: float
    ) -> None:
        self._open_checked_socket = open_socket
        super().__init__(host, port, timeout=timeout)

    def _get_socket(self, host: str, port: int, timeout: float) -> socket.socket:
        return self._open_checked_socket(host, port, timeout)


class _CheckedAddressSMTPSSL(smtplib.SMTP_SSL):
    """*smtplib.SMTP_SSL* that opens its socket with *open_socket*, verifying TLS against the host name."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        open_socket: Callable[[str, int, float], socket.socket],
        timeout: float,
        context: ssl.SSLContext,
    ) -> None:
        self._open_checked_socket = open_socket
        super().__init__(host, port, timeout=timeout, context=context)

    def _get_socket(self, host: str, port: int, timeout: float) -> socket.socket:
        return self.context.wrap_socket(self._open_checked_socket(host, port, timeout), server_hostname=host)


class SmtplibConnector:
    """The default *SmtpConnector*: opens an *smtplib* connection to one of the checked addresses.

    Connecting to an address that was checked, instead of resolving the name again, means a DNS answer
    that changes between the check and the connection can't redirect it to a blocked address. The
    host name is still used for TLS, so the certificate is verified against it.

    Args:
        create_connection: Opens a TCP connection to one address; injectable for testing. Defaults to
            *socket.create_connection*.
    """

    def __init__(self, *, create_connection: SocketOpener = socket.create_connection) -> None:
        self._create_connection = create_connection

    def __call__(
        self, server: SmtpServer, addresses: list[str], context: ssl.SSLContext, timeout: float
    ) -> SmtpConnection:
        """Open the connection: implicit TLS when *server.use_ssl*, otherwise plain until STARTTLS.

        Args:
            server: The SMTP server settings.
            addresses: The checked IP addresses of *server.host*, tried in order.
            context: The TLS context.
            timeout: Socket timeout in seconds.

        Returns:
            The open SMTP connection.

        Raises:
            OSError: When no address accepts the connection, or the TLS handshake fails.
        """

        def open_socket(host: str, port: int, socket_timeout: float) -> socket.socket:
            return self._open_first(host, addresses, port, socket_timeout)

        if server.use_ssl:
            return _CheckedAddressSMTPSSL(
                server.host, server.port, open_socket=open_socket, timeout=timeout, context=context
            )
        return _CheckedAddressSMTP(server.host, server.port, open_socket=open_socket, timeout=timeout)

    def _open_first(self, host: str, addresses: list[str], port: int, timeout: float) -> socket.socket:
        """Connect to the first of *addresses* that accepts, trying each in order like *socket.create_connection*."""
        last_error: OSError = OSError(f"No address to connect to for '{sanitize_for_log(host)}'")
        for address in addresses:
            try:
                return self._create_connection((address, port), timeout)
            except OSError as exc:
                last_error = exc
        raise last_error


def _checked_addresses(server: SmtpServer, resolver: HostResolver) -> list[str]:
    """Resolve *server.host* and return its addresses if every one of them is allowed.

    Raises:
        InvalidParameterError: When any resolved address is not allowed. Not retried.
        OSError: When the host cannot be resolved. Retried as a temporary failure.
    """
    addresses = resolver(server.host.rstrip("."), server.port)
    reasons: list[str] = []
    for address in addresses:
        for reason in disallowed_host_reasons(address, allow_private=server.allow_private_hosts):
            if reason not in reasons:
                reasons.append(reason)
    if reasons:
        raise InvalidParameterError(
            f"SMTP host '{sanitize_for_log(server.host)}' resolves to an address that is not allowed "
            f"({', '.join(reasons)})."
        )
    return addresses


def _is_transient(exc: Exception) -> bool:
    """Return True if a failed SMTP attempt is worth retrying.

    Temporary SMTP replies (4xx), dropped connections, and network errors are retried. Failed logins,
    a server without a required extension (STARTTLS, AUTH, SMTPUTF8), other *SMTPException* errors
    such as no usable login method, TLS and certificate errors, and permanent replies (5xx) are not.
    """
    if isinstance(exc, (smtplib.SMTPAuthenticationError, smtplib.SMTPNotSupportedError, ssl.SSLError)):
        return False
    if isinstance(exc, smtplib.SMTPRecipientsRefused):
        return all(400 <= code < 500 for code, _ in exc.recipients.values())
    if isinstance(exc, smtplib.SMTPResponseException):
        return 400 <= exc.smtp_code < 500
    if isinstance(exc, smtplib.SMTPException):
        return isinstance(exc, smtplib.SMTPServerDisconnected)
    # Timeouts, refused connections, and DNS failures.
    return isinstance(exc, OSError)


class EmailClient:
    """Sends an *EmailMessage* to an SMTP server over TLS, retrying temporary failures.

    The server settings are validated, and the host resolved and every address checked, before any
    connection is made. Delivery is at least once: a connection lost while the message is being sent is
    retried, so in that rare case the server may get the message twice; every attempt sends the same
    message with the same *Message-ID*. Error messages name the host but
    never include the password, recipients, or message contents.

    Args:
        max_retries: Maximum number of retry attempts after the initial attempt fails.
        base_delay: Initial retry delay in seconds; doubles on each subsequent attempt.
        max_delay: Maximum delay cap in seconds.
        timeout: Per-connection socket timeout in seconds.
        sleeper: Callable used to sleep between retries; injectable for testing.
        connector: Callable that opens the SMTP connection to one of the checked addresses; injectable
            for testing. Defaults to *SmtplibConnector*.
        resolver: Callable that resolves the SMTP host to IP addresses; injectable for testing. Defaults
            to *resolve_host*.

    Raises:
        InvalidParameterError: When *max_retries*, *base_delay* or *max_delay* is negative, or *timeout*
            is not positive.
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
        resolver: HostResolver | None = None,
    ) -> None:
        if max_retries < 0 or base_delay < 0 or max_delay < 0:
            raise InvalidParameterError("EmailClient 'max_retries', 'base_delay' and 'max_delay' must not be negative.")
        if timeout <= 0:
            raise InvalidParameterError("EmailClient 'timeout' must be positive.")
        self._max_retries = max_retries
        self._base_delay = base_delay
        self._max_delay = max_delay
        self._timeout = timeout
        self._sleeper = sleeper
        default_connector: SmtpConnector = SmtplibConnector()
        self._connector = connector if connector is not None else default_connector
        self._resolver: HostResolver = resolver if resolver is not None else resolve_host

    def send(self, message: EmailMessage, server: SmtpServer, credentials: SmtpCredentials | None = None) -> None:
        """Send *message* through *server*, retrying temporary failures with exponential backoff.

        Args:
            message: The email to send; its *From* and *To* headers define the envelope.
            server: The SMTP server settings.
            credentials: Login credentials, or *None* for a relay that does not require login.

        Raises:
            InvalidParameterError: When the server settings or *ca_certificate* are not allowed, or the
                host resolves to an address that is not allowed.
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
            InvalidParameterError: When the host resolves to an address that is not allowed.
            AlertDeliveryError: When the server does not support STARTTLS, or does not support login while
                *credentials* are given. Neither is retried.
            OSError: When connecting, STARTTLS, login or sending fails otherwise (including
                *SMTPException*); *send* decides whether to retry.
        """
        host = sanitize_for_log(server.host)
        addresses = _checked_addresses(server, self._resolver)
        connection = self._connector(server, addresses, context, self._timeout)
        try:
            _secure_and_login(connection, server, credentials, context, host)
            return connection.send_message(message)
        finally:
            _close_quietly(connection)


def _secure_and_login(
    connection: SmtpConnection,
    server: SmtpServer,
    credentials: SmtpCredentials | None,
    context: ssl.SSLContext,
    host: str,
) -> None:
    """Upgrade to TLS with STARTTLS unless *server.use_ssl*, then log in when *credentials* are given.

    smtplib raises *SMTPNotSupportedError* both for a missing STARTTLS and a missing AUTH extension, so
    each call reports its own cause.

    Raises:
        AlertDeliveryError: When the server does not support STARTTLS, or login while *credentials*
            are given.
    """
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
    "SmtplibConnector",
    "SocketOpener",
    "HostResolver",
    "build_tls_context",
    "is_dns_name",
    "resolve_host",
    "validate_smtp_server",
]
