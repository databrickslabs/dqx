"""Email (SMTP) alert destination.

Delivers DQX alert messages as plain-text email through any SMTP server: Amazon SES, Azure
Communication Services, SendGrid, Mailgun, a Google Workspace relay, or a company mail relay. TLS is
always used and certificates are always verified.
"""

import logging
from email.errors import HeaderParseError
from email.headerregistry import Address
from email.message import EmailMessage
from email.policy import SMTP
from email.utils import formatdate, make_msgid
from typing import Literal

from pydantic import Field, PrivateAttr, model_validator

from databricks.labs.dqx.actions.base import ActionContext, ActionServices
from databricks.labs.dqx.actions.destinations.base import AlertDestination
from databricks.labs.dqx.actions.email_delivery import (
    SmtpCredentials,
    SmtpServer,
    build_tls_context,
    is_dns_name,
    validate_smtp_server,
)
from databricks.labs.dqx.actions.log_sanitize import sanitize_for_log
from databricks.labs.dqx.actions.message import AlertMessage
from databricks.labs.dqx.actions.secret_field import SecretOrStr
from databricks.labs.dqx.config import DQSecret
from databricks.labs.dqx.errors import InvalidActionError, InvalidParameterError

logger = logging.getLogger(__name__)

_IMPLICIT_TLS_PORT = 465
_STARTTLS_PORTS = frozenset({25, 587})


class DQEmailAlertDestination(AlertDestination):
    """Email destination that sends a plain-text alert through an SMTP server.

    The subject is the alert title. The body lists the summary, condition, table, run, severity,
    observed metrics, user metadata, and extras. TLS is always used: implicit TLS when *use_ssl* is
    *True* (port 465), otherwise STARTTLS, which fails if the server does not offer it.

    Attributes:
        type: Discriminator literal, always *"email"*.
        name: Logical name for this destination instance.
        smtp_host: SMTP server host name, e.g. *email-smtp.us-east-1.amazonaws.com*.
        smtp_port: SMTP server port: 25, 465, 587 (default), or 2525.
        use_ssl: *True* for implicit TLS (port 465); *False* (default) for STARTTLS.
        sender: The *From* address: plain ASCII, with no display name. Must be an address the SMTP
            server is allowed to send from.
        recipients: One or more *To* addresses, plain ASCII, with no display names.
        username: Optional SMTP user name (plain string or *DQSecret*). Set together with *password*.
            Not shown in the destination's repr.
        password: Optional SMTP password (plain string or *DQSecret*). Set together with *username*.
            Not shown in the destination's repr. Treat plaintext values as development-only; use
            *DQSecret* in production.
        allow_private_hosts: Allow a private address for *smtp_host*, for an internal mail relay. This
            covers an IP literal and a host name that resolves to a private address (names are resolved
            when sending, and every address is checked). Defaults to *False*. Loopback, link-local, and
            the cloud metadata endpoint stay blocked.
        ca_certificate: Optional PEM text of a private certificate authority (plain string or
            *DQSecret*), for a relay whose certificate is issued by a company authority. When set, only
            this authority is trusted; an empty value is rejected. Certificate verification cannot be
            turned off.
    """

    type: Literal["email"] = "email"
    smtp_host: str
    smtp_port: int = 587
    use_ssl: bool = False
    sender: str
    recipients: list[str]
    # Hidden from repr so plaintext credentials never reach logs, tracebacks or debug output.
    username: SecretOrStr | None = Field(default=None, repr=False)
    password: SecretOrStr | None = Field(default=None, repr=False)
    allow_private_hosts: bool = False
    ca_certificate: SecretOrStr | None = None

    # Guards the plaintext-password warning so it is emitted at most once per instance; pydantic re-runs
    # mode="after" validators when the destination is nested into a DQAlert (see WebhookAlertDestination).
    _plaintext_secret_warned: bool = PrivateAttr(default=False)

    @model_validator(mode="after")
    def _validate_settings(self) -> "DQEmailAlertDestination":
        """Validate the addresses, server, TLS mode for the port, credentials, and certificate authority.

        Returns:
            This destination instance.

        Raises:
            InvalidActionError: If any setting is invalid.
        """
        _validate_address(self.sender, "sender")
        if not self.recipients:
            raise InvalidActionError("DQEmailAlertDestination 'recipients' must contain at least one address.")
        for address in self.recipients:
            _validate_address(address, "recipients")
        try:
            validate_smtp_server(self.smtp_host, self.smtp_port, allow_private_hosts=self.allow_private_hosts)
            if isinstance(self.ca_certificate, str):
                build_tls_context(self.ca_certificate)
        except InvalidParameterError as exc:
            raise InvalidActionError(f"DQEmailAlertDestination: {exc}") from None
        if self.smtp_port == _IMPLICIT_TLS_PORT and not self.use_ssl:
            raise InvalidActionError("DQEmailAlertDestination: port 465 uses implicit TLS; set 'use_ssl' to True.")
        if self.smtp_port in _STARTTLS_PORTS and self.use_ssl:
            raise InvalidActionError(
                f"DQEmailAlertDestination: port {self.smtp_port} uses STARTTLS; set 'use_ssl' to False."
            )
        # XOR: exactly one of username / password is a misconfiguration (see DQWebhookAlertDestination).
        if (self.username is None) != (self.password is None):
            raise InvalidActionError(
                "DQEmailAlertDestination requires both 'username' and 'password' to be set (or neither); "
                "exactly one was provided."
            )
        if isinstance(self.password, str) and not self._plaintext_secret_warned:
            logger.warning(
                f"Destination '{sanitize_for_log(self.name)}' (DQEmailAlertDestination) was given a plaintext "
                "password. Prefer a DQSecret (scope/key) reference; plaintext is for local development only."
            )
            self._plaintext_secret_warned = True
        return self

    def deliver(self, message: AlertMessage, _context: ActionContext, services: ActionServices) -> None:
        """Resolve secrets, build the email, and send it through *services.email_client*.

        The *_context* parameter is unused; it is accepted to satisfy the *AlertDestination* interface.

        Args:
            message: Immutable alert message to deliver.
            services: Injected services (secret resolver, email client, etc.).
        """
        server = SmtpServer(
            host=self.smtp_host,
            port=self.smtp_port,
            use_ssl=self.use_ssl,
            allow_private_hosts=self.allow_private_hosts,
            ca_certificate=self._resolve_optional(self.ca_certificate, services),
        )
        credentials = None
        if self.username is not None and self.password is not None:
            credentials = SmtpCredentials(
                username=services.secret_resolver.resolve(self.username),
                password=services.secret_resolver.resolve(self.password),
            )
        services.email_client.send(self._build_email(message), server, credentials)

    @staticmethod
    def _resolve_optional(value: str | DQSecret | None, services: ActionServices) -> str | None:
        """Resolve *value* through the secret resolver, or return *None* when it is not set."""
        return None if value is None else services.secret_resolver.resolve(value)

    def _build_email(self, message: AlertMessage) -> EmailMessage:
        """Build the plain-text *EmailMessage* for *message*.

        Args:
            message: The alert message to render.

        Returns:
            An *EmailMessage* with *From*, *To*, *Subject*, *Date*, and *Message-ID* headers.
        """
        email_message = EmailMessage(policy=SMTP)
        email_message["From"] = self.sender
        email_message["To"] = ", ".join(self.recipients)
        # The title embeds the user-defined action name; keep the subject on one line.
        email_message["Subject"] = sanitize_for_log(message.title)
        email_message["Date"] = formatdate(usegmt=True)
        email_message["Message-ID"] = make_msgid(domain=self.sender.rsplit("@", 1)[1])
        email_message.set_content(_render_body(message))
        return email_message


def _validate_address(value: str, field_name: str) -> str:
    """Return *value* if it is a single bare ASCII email address whose domain is a valid host name.

    Display names, domain literals, non-ASCII characters and invalid domain labels are rejected here,
    so a destination that couldn't send (non-ASCII needs the SMTPUTF8 extension, which many servers
    don't offer) fails when it is built instead of on every alert. The address itself is not included
    in the error, since addresses are personal data.

    Raises:
        InvalidActionError: If *value* is not a valid address.
    """
    error = InvalidActionError(f"DQEmailAlertDestination '{field_name}' contains an invalid email address.")
    # Rejecting whitespace and control characters up front also stops header injection (CR/LF).
    if not value.isascii() or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise error
    try:
        address = Address(addr_spec=value)
    except (ValueError, HeaderParseError):
        raise error from None
    if address.addr_spec != value or not address.username or not is_dns_name(address.domain):
        raise error
    return value


def _render_body(message: AlertMessage) -> str:
    """Render *message* as plain text: summary, run details, then metrics, metadata, and extras."""
    lines = [
        message.title,
        "",
        message.summary,
        "",
        f"Condition: {message.condition if message.condition is not None else 'unconditional'}",
        f"Table: {message.table if message.table is not None else 'unspecified'}",
        f"Run ID: {message.run_id}",
        f"Run time: {message.run_time!s}",
        f"Severity: {message.severity}",
    ]
    sections = [
        ("Metrics", {name: str(value) for name, value in message.observed_metrics.items()}),
        ("Metadata", message.user_metadata),
        (
            "Extras",
            {
                f"{producer}.{key}": value
                for producer, payload in message.extras.items()
                for key, value in payload.items()
            },
        ),
    ]
    for heading, values in sections:
        if values:
            lines += ["", f"{heading}:"] + [f"  {key}: {value}" for key, value in values.items()]
    return "\n".join(lines) + "\n"


__all__ = ["DQEmailAlertDestination"]
