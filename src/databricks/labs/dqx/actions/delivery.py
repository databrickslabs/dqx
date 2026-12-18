"""Webhook delivery client with retry logic and SSRF guard.

Provides:
- *validate_webhook_url* — enforces HTTPS and blocks private/loopback/link-local addresses.
- *disallowed_host_reasons* — the host checks shared with email delivery.
- *WebhookAuth* — Basic-auth credentials carrier.
- *WebhookClient* — POSTs JSON payloads with exponential-backoff retry; never follows redirects.

Security notes:
- DNS-rebinding is out of scope for this layer; host validation is done on the literal URL value.
- Payload contents and credentials are never included in log messages or raised exceptions.
- The host value is sanitized (newlines/control chars stripped) before interpolation (CWE-117).
"""

import base64
import ipaddress
import json
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPMessage
from typing import IO, Protocol

from databricks.labs.dqx.__version__ import __version__
from databricks.labs.dqx.errors import AlertDeliveryError, UnsafeWebhookUrlError

# User-Agent sent on webhook requests. urllib's default ("Python-urllib/X.Y") is rejected with HTTP
# 403 by many WAF/bot-protected webhook endpoints (e.g. Cloudflare-fronted services); a descriptive
# product UA is treated like a normal client and avoids those spurious rejections.
_USER_AGENT = f"databricks-labs-dqx/{__version__}"

# Cloud-metadata endpoint — blocked explicitly regardless of is_link_local result.
_CLOUD_METADATA_IP = ipaddress.IPv4Address("169.254.169.254")

# Shared address space (carrier-grade NAT, RFC 6598). Python reports it as neither private nor
# reserved, so it is checked explicitly.
_SHARED_ADDRESS_SPACE = ipaddress.IPv4Network("100.64.0.0/10")


def _sanitize_host(host: str) -> str:
    """Strip newlines and ASCII control characters from *host* (CWE-117)."""
    return "".join(ch for ch in host if ch >= " " and ch != "\x7f")


def _parse_retry_after(value: str | None) -> float | None:
    """Parse an HTTP *Retry-After* header value into a non-negative delay in seconds.

    Per RFC 9110 the value is either delta-seconds or an HTTP-date. Returns *None* when the header is
    absent or cannot be parsed, so the caller falls back to its own backoff. A negative or past-dated
    value is clamped to 0.

    Robustness: any parse failure yields *None* rather than propagating. The delta-seconds branch
    accepts a plain *float* (so a non-conformant fractional value like *"1.5"* is honored rather than
    falling through), and *parsedate_to_datetime* — which raises *ValueError*/*TypeError* on malformed
    input in Python 3.10+ — is guarded. HTTP-dates are defined in GMT, so a parsed value without an
    explicit timezone is treated as UTC and compared against *now* in UTC.

    Args:
        value: The raw *Retry-After* header value, or *None* if the header was absent.

    Returns:
        The delay in seconds (>= 0), or *None* when unparseable/absent.
    """
    if value is None:
        return None
    value = value.strip()
    if not value:
        return None
    # delta-seconds form (most common for webhook APIs). Accept float so a fractional value is
    # honored instead of falling through to the (stricter) HTTP-date parser.
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    # HTTP-date form: compute seconds from now, clamped at 0 for past dates. parsedate_to_datetime
    # raises on malformed input, so treat any failure as "unparseable" -> None.
    try:
        parsed = parsedate_to_datetime(value)
    except (ValueError, TypeError):
        return None
    if parsed is None:  # older Pythons returned None instead of raising
        return None
    # HTTP-dates are GMT; a naive parsed value (e.g. a "-0000" offset) must be read as UTC, not local.
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return max(0.0, (parsed - datetime.now(timezone.utc)).total_seconds())


def validate_webhook_url(url: str, allowed_host_suffixes: list[str] | None = None) -> None:
    """Validate that *url* is safe to send a webhook request to.

    Enforces HTTPS scheme and rejects hosts that resolve to private, loopback,
    link-local, or reserved address ranges.  Optionally restricts the host to a
    caller-supplied allowlist.

    Note: DNS-rebinding protection is out of scope for this layer — validation is
    performed on the literal host string in the URL.

    Args:
        url: The webhook URL to validate.
        allowed_host_suffixes: Optional list of host suffixes (e.g. *["hooks.slack.com"]*).
            When provided the URL host must end with one of them (case-insensitive).

    Raises:
        UnsafeWebhookUrlError: When the URL fails any safety check.
    """
    parsed = urllib.parse.urlparse(url)

    if parsed.scheme != "https":
        raise UnsafeWebhookUrlError(f"Webhook URL must use HTTPS scheme; got '{parsed.scheme}'")

    raw_host = parsed.hostname or ""
    # Strip a trailing dot (fully-qualified form): "localhost." and "127.0.0.1." resolve to the
    # same target as the dot-less form, so they must not slip past the loopback/IP checks below.
    host = _sanitize_host(raw_host).rstrip(".")

    if not host:
        raise UnsafeWebhookUrlError("Webhook URL contains no host")

    reasons = disallowed_host_reasons(host)
    if reasons:
        raise UnsafeWebhookUrlError(f"Webhook host '{host}' is not allowed ({', '.join(reasons)})")

    if allowed_host_suffixes is not None:
        host_lower = host.lower()
        # Anchor on a dot boundary so suffix "office.com" matches "x.office.com" but NOT the
        # attacker-registrable "eviloffice.com".
        if not any(_host_matches_suffix(host_lower, suffix) for suffix in allowed_host_suffixes):
            safe_host = _sanitize_host(host)
            raise UnsafeWebhookUrlError(f"Webhook host '{safe_host}' is not in the allowed-host-suffix list")


def _host_matches_suffix(host_lower: str, suffix: str) -> bool:
    """Return True if *host_lower* equals *suffix* or is a subdomain of it (dot-anchored)."""
    suffix_lower = suffix.lower().strip(".")
    return host_lower == suffix_lower or host_lower.endswith("." + suffix_lower)


def disallowed_host_reasons(host: str, *, allow_private: bool = False) -> list[str]:
    """Return the reasons *host* is not a safe outbound destination, or an empty list if it is.

    Rejects *localhost* and literal IP addresses that are loopback, private, shared (carrier-grade
    NAT), link-local, reserved, unspecified, or the cloud metadata endpoint. An IPv4 address embedded in
    an IPv4-mapped or 6to4 IPv6 address is checked too. A domain name other than *localhost* is not
    resolved here, so it always passes; the email client resolves names and checks each address with
    this function. Shared by the webhook and email delivery paths so both apply the same rules.

    Args:
        host: The host name or IP literal, already sanitized and without a trailing dot.
        allow_private: When *True*, private and shared addresses (e.g. an internal mail relay on
            10.x) are allowed. Loopback, link-local, reserved, unspecified, and the cloud metadata
            endpoint stay blocked.

    Returns:
        The list of reasons (e.g. *["loopback"]*); empty when *host* is allowed.
    """
    if host.lower() == "localhost":
        return ["loopback"]
    addr = _parse_ip_literal(host)
    if addr is None:
        return []
    reasons: list[str] = []
    for candidate in _addresses_to_judge(addr):
        for reason in _ip_reasons(candidate, allow_private=allow_private):
            if reason not in reasons:
                reasons.append(reason)
    return reasons


def _addresses_to_judge(
    addr: ipaddress.IPv4Address | ipaddress.IPv6Address,
) -> list[ipaddress.IPv4Address | ipaddress.IPv6Address]:
    """Return the addresses to check for *addr*, looking through IPv4 embedded in IPv6.

    An IPv4-mapped address (::ffff:127.0.0.1) is judged only by its IPv4 form. Its IPv6 form is
    reported only as private, which *allow_private* would let through to loopback, and on some Python
    versions (3.12.3) it falls in the reserved ::/8 block, which would block ::ffff:10.0.0.5 even with
    *allow_private*. A 6to4 address (2002:7f00:1::) is judged by both forms. NAT64 (64:ff9b::/96) is
    reserved, so it is always blocked.
    """
    if isinstance(addr, ipaddress.IPv6Address):
        if addr.ipv4_mapped is not None:
            return [addr.ipv4_mapped]
        if addr.sixtofour is not None:
            return [addr, addr.sixtofour]
    return [addr]


def _ip_reasons(addr: ipaddress.IPv4Address | ipaddress.IPv6Address, *, allow_private: bool) -> list[str]:
    """Return the reasons the IP address *addr* is disallowed (see *disallowed_host_reasons*)."""
    reasons: list[str] = []
    if isinstance(addr, ipaddress.IPv4Address) and addr == _CLOUD_METADATA_IP:
        reasons.append("cloud metadata endpoint")
    if addr.is_loopback:
        reasons.append("loopback")
    if addr.is_private and not allow_private:
        reasons.append("private")
    if isinstance(addr, ipaddress.IPv4Address) and addr in _SHARED_ADDRESS_SPACE and not allow_private:
        reasons.append("shared address space")
    if addr.is_link_local:
        reasons.append("link-local")
    if addr.is_reserved:
        reasons.append("reserved")
    if addr.is_unspecified:
        reasons.append("unspecified")
    return reasons


def _parse_ip_literal(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Parse *host* as an IP literal in any encoding, or return *None* for a domain name.

    *ipaddress* only parses canonical dotted-decimal / IPv6, so it misses octal (0177.0.0.1), hex
    (0x7f000001), and integer (2130706433) IPv4 forms that the OS resolver still maps to
    loopback/private ranges; *socket.inet_aton* catches those.
    """
    try:
        return ipaddress.ip_address(host)
    except ValueError:
        try:
            return ipaddress.IPv4Address(socket.inet_aton(host))
        except OSError:
            return None


@dataclass(frozen=True)
class WebhookAuth:
    """HTTP Basic-auth credentials for a webhook endpoint.

    Attributes:
        username: The username portion of the Basic-auth credential.
        password: The password portion of the Basic-auth credential.
            Treat plaintext values as development-only; prefer secret-scope references
            in production (e.g. *secret_scope/key*).  This field is never logged.
    """

    username: str
    password: str

    def header(self) -> dict[str, str]:
        """Return an HTTP Authorization header for Basic authentication.

        Returns:
            A dict with a single *Authorization* key whose value is
            a *Basic* scheme header containing the base64-encoded *username:password*.
        """
        token = base64.b64encode(f"{self.username}:{self.password}".encode("utf-8")).decode("ascii")
        return {"Authorization": f"Basic {token}"}


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """urllib redirect handler that blocks all redirects.

    Overrides *redirect_request* to return *None*, preventing the opener
    from following any HTTP 3xx response.  This closes a class of SSRF
    vectors where an initially-safe URL redirects to an internal address.
    """

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: HTTPMessage,
        newurl: str,
    ) -> urllib.request.Request | None:
        """Block all redirects (returns None so urllib does not follow them)."""
        return None


class _ResponseCtx(Protocol):
    """Minimal context-manager interface for HTTP responses."""

    def __enter__(self) -> object: ...

    def __exit__(self, *args: object) -> None: ...


class _Opener(Protocol):
    """Structural interface for urllib openers used by *WebhookClient*.

    Any object with a compatible *open* method satisfies this protocol,
    including *urllib.request.OpenerDirector* and test stubs.
    """

    def open(
        self,
        fullurl: urllib.request.Request | str,
        data: bytes | None = None,
        timeout: float | None = None,
    ) -> _ResponseCtx: ...


def _build_default_opener() -> urllib.request.OpenerDirector:
    """Build a urllib opener that does not follow redirects."""
    return urllib.request.build_opener(NoRedirectHandler())


class WebhookClient:
    """HTTP client that POSTs JSON payloads to webhook URLs with exponential-backoff retry.

    Redirects are never followed.  The URL is validated against SSRF rules before
    any network I/O is attempted.  Error messages never include payload contents
    or authentication credentials.

    Args:
        max_retries: Maximum number of retry attempts after the initial request fails.
        base_delay: Initial retry delay in seconds; doubles on each subsequent attempt.
        max_delay: Maximum delay cap in seconds.
        timeout: Per-request socket timeout in seconds.
        sleeper: Callable used to sleep between retries; injectable for testing.
        opener: Opener satisfying the *_Opener* protocol; a no-redirect *OpenerDirector* is built by default.
    """

    def __init__(
        self,
        *,
        max_retries: int = 3,
        base_delay: float = 1.0,
        max_delay: float = 30.0,
        timeout: float = 30.0,
        sleeper: Callable[[float], None] = time.sleep,
        opener: _Opener | None = None,
    ) -> None:
        self._max_retries = max_retries
        self._base_delay = base_delay
        self._max_delay = max_delay
        self._timeout = timeout
        self._sleeper = sleeper
        self._opener: _Opener = opener if opener is not None else _build_default_opener()

    @property
    def opener(self) -> _Opener:
        """The urllib opener used for HTTP requests."""
        return self._opener

    def post(
        self,
        url: str,
        payload: dict,
        *,
        auth: WebhookAuth | None = None,
        allowed_host_suffixes: list[str] | None = None,
    ) -> None:
        """POST a JSON *payload* to *url* with retry on transient failures.

        The URL is validated before any network call.  On repeated failures the
        client waits an exponentially increasing delay between attempts — starting
        at *base_delay* and doubling each attempt, capped at *max_delay* — and
        raises *AlertDeliveryError* after all retries are exhausted.

        Args:
            url: The webhook endpoint URL.  Must pass SSRF validation.
            payload: JSON-serialisable dict to send as the request body.
            auth: Optional Basic-auth credentials.
            allowed_host_suffixes: Optional host-suffix allowlist forwarded to
                *validate_webhook_url*.

        Raises:
            UnsafeWebhookUrlError: When *url* fails SSRF validation.
            AlertDeliveryError: When all delivery attempts fail.
        """
        # Validate BEFORE any I/O — SSRF guard.
        validate_webhook_url(url, allowed_host_suffixes)

        host = _sanitize_host(urllib.parse.urlparse(url).hostname or url)
        headers: dict[str, str] = {"Content-Type": "application/json", "User-Agent": _USER_AGENT}
        if auth is not None:
            headers.update(auth.header())

        body = json.dumps(payload).encode("utf-8")
        last_exc: Exception | None = None
        total_attempts = self._max_retries + 1

        for attempt in range(total_attempts):
            req = urllib.request.Request(url, data=body, headers=headers, method="POST")
            retry_after: float | None = None
            try:
                with self._opener.open(req, timeout=self._timeout):
                    return  # success
            except OSError as exc:
                # OSError is the common base for HTTPError, URLError, TimeoutError, and socket
                # errors. Non-retryable 4xx (other than 429) fail immediately; everything else
                # (5xx, 429, and transport-level errors) is retried with exponential backoff.
                if isinstance(exc, urllib.error.HTTPError):
                    code = exc.code
                    if 400 <= code < 500 and code != 429:
                        raise AlertDeliveryError(f"Webhook delivery to '{host}' failed (HTTP {code})") from exc
                    if code == 429:
                        retry_after = _parse_retry_after(exc.headers.get("Retry-After"))
                last_exc = exc

            if attempt < total_attempts - 1:
                backoff = min(self._base_delay * (2**attempt), self._max_delay)
                # Honor a 429 Retry-After when the server sends one, but never wait longer than
                # max_delay: a hostile or misconfigured endpoint could otherwise return a huge
                # Retry-After and stall the (possibly listener-thread) caller indefinitely.
                delay = min(retry_after, self._max_delay) if retry_after is not None else backoff
                self._sleeper(delay)

        raise AlertDeliveryError(f"Webhook delivery to '{host}' failed after {total_attempts} attempt(s)") from last_exc
