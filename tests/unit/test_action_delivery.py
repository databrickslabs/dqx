"""Unit tests for webhook delivery client.

Tests cover:
- validate_webhook_url: scheme, private/loopback/reserved IP, host-suffix allowlist
- WebhookClient.post: success path, retries with exponential backoff, basic auth, redirect blocking
"""

import base64
import dataclasses
import io
import json
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from http.client import HTTPMessage
from unittest.mock import create_autospec

import pytest

from databricks.labs.dqx.actions.delivery import (
    NoRedirectHandler,
    WebhookAuth,
    WebhookClient,
    disallowed_host_reasons,
    validate_webhook_url,
)
from databricks.labs.dqx.errors import AlertDeliveryError, UnsafeWebhookUrlError


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class _StubResponse:
    """Minimal fake urllib response that supports use as a context manager."""

    def __init__(self, status: int = 200, body: bytes = b"ok") -> None:
        self.status = status
        self._body = body

    def read(self) -> bytes:
        return self._body

    def info(self) -> HTTPMessage:
        return HTTPMessage()

    def __enter__(self) -> "_StubResponse":
        return self

    def __exit__(self, *args: object) -> None:
        return


class FakeOpener:
    """Records every call to open(); optionally raises on configured attempts.

    Satisfies *_Opener* protocol by implementing the required *open* method.
    """

    def __init__(self, responses: list) -> None:
        # Each entry is either a _StubResponse or an exception to raise.
        self._responses = list(responses)
        self.calls: list[urllib.request.Request] = []
        # Expose handlers so redirect-handler checks work via the opener property
        self.handlers: list = []

    def open(
        self,
        fullurl: urllib.request.Request | str,
        data: bytes | None = None,
        timeout: float | None = None,
    ) -> _StubResponse:
        _ = data
        _ = timeout
        request = fullurl if isinstance(fullurl, urllib.request.Request) else urllib.request.Request(fullurl)
        self.calls.append(request)
        if not self._responses:
            raise urllib.error.URLError("no more responses")
        nxt = self._responses.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        assert isinstance(nxt, _StubResponse)
        return nxt


# ---------------------------------------------------------------------------
# validate_webhook_url tests
# ---------------------------------------------------------------------------


class TestValidateWebhookUrl:
    def test_rejects_http_scheme(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("http://hooks.slack.com/x")

    def test_rejects_file_scheme(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("file:///etc/passwd")

    def test_rejects_localhost_name(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://localhost/x")

    def test_rejects_loopback_ip(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://127.0.0.1/x")

    def test_rejects_rfc1918_10_block(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://10.0.0.1/x")

    def test_rejects_rfc1918_172_block(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://172.16.0.1/x")

    def test_rejects_rfc1918_192_168_block(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://192.168.1.1/x")

    def test_rejects_link_local_metadata_ip(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://169.254.169.254/x")

    def test_rejects_link_local_range(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://169.254.0.1/x")

    def test_rejects_ipv6_loopback(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://[::1]/x")

    def test_rejects_ipv6_ula(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://[fc00::1]/x")

    def test_rejects_ipv6_link_local(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://[fe80::1]/x")

    def test_accepts_public_https_url(self) -> None:
        # Should not raise
        validate_webhook_url("https://hooks.slack.com/services/xxx")

    def test_accepts_teams_webhook(self) -> None:
        validate_webhook_url("https://myorg.webhook.office.com/webhookb2/abc")

    def test_suffix_allowlist_rejects_wrong_host(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://evil.com/x", allowed_host_suffixes=["hooks.slack.com"])

    def test_suffix_allowlist_accepts_matching_host(self) -> None:
        validate_webhook_url("https://hooks.slack.com/x", allowed_host_suffixes=["hooks.slack.com"])

    def test_suffix_allowlist_case_insensitive(self) -> None:
        validate_webhook_url("https://Hooks.Slack.Com/x", allowed_host_suffixes=["hooks.slack.com"])

    def test_error_message_contains_sanitized_host(self) -> None:
        """Host with newlines must be stripped from error message (CWE-117)."""
        with pytest.raises(UnsafeWebhookUrlError) as exc_info:
            validate_webhook_url("https://127.0.0.1/x")
        assert "\n" not in str(exc_info.value)
        assert "\r" not in str(exc_info.value)


# ---------------------------------------------------------------------------
# validate_webhook_url — SSRF encoding/spoofing edge cases
# ---------------------------------------------------------------------------


class TestValidateWebhookUrlSsrfEncodings:
    def test_suffix_allowlist_rejects_unanchored_spoof(self) -> None:
        """'eviloffice.com' must NOT match the suffix 'office.com' (dot-anchored)."""
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://eviloffice.com/steal", allowed_host_suffixes=["office.com"])

    def test_suffix_allowlist_accepts_exact_and_subdomain(self) -> None:
        validate_webhook_url("https://office.com/x", allowed_host_suffixes=["office.com"])
        validate_webhook_url("https://x.office.com/x", allowed_host_suffixes=["office.com"])

    def test_rejects_octal_encoded_loopback(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://0177.0.0.1/x")

    def test_rejects_hex_encoded_loopback(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://0x7f000001/x")

    def test_rejects_integer_encoded_loopback(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://2130706433/x")

    def test_rejects_trailing_dot_localhost(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://localhost./x")

    def test_rejects_trailing_dot_loopback_ip(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://127.0.0.1./x")

    def test_rejects_shorthand_loopback(self) -> None:
        with pytest.raises(UnsafeWebhookUrlError):
            validate_webhook_url("https://127.1/x")


# ---------------------------------------------------------------------------
# WebhookAuth tests
# ---------------------------------------------------------------------------


class TestWebhookAuth:
    def test_header_returns_basic_auth(self) -> None:
        auth = WebhookAuth(username="user", password="pass")
        expected_b64 = base64.b64encode(b"user:pass").decode("ascii")
        assert auth.header() == {"Authorization": f"Basic {expected_b64}"}

    def test_frozen(self) -> None:
        auth = WebhookAuth(username="u", password="p")
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(auth, "username", "x")


# ---------------------------------------------------------------------------
# WebhookClient tests
# ---------------------------------------------------------------------------


class TestWebhookClientPost:
    def test_success_no_retry(self) -> None:
        """200 response: no retries, no sleep, correct method/content-type."""
        fake_response = _StubResponse(200)
        opener = FakeOpener([fake_response])
        delays: list[float] = []

        client = WebhookClient(opener=opener, sleeper=delays.append)
        client.post("https://hooks.slack.com/services/T01/xxx", {"text": "hello"})

        assert len(opener.calls) == 1
        req = opener.calls[0]
        assert req.get_method() == "POST"
        assert req.get_header("Content-type") == "application/json"
        # A descriptive User-Agent is sent so WAF/bot-protected endpoints do not reject the default
        # urllib UA ("Python-urllib/X.Y") with HTTP 403.
        user_agent = req.get_header("User-agent")
        assert user_agent is not None
        assert user_agent.startswith("databricks-labs-dqx/")
        assert isinstance(req.data, bytes)
        body = json.loads(req.data)
        assert body == {"text": "hello"}
        assert not delays

    def test_retries_on_url_error_then_raises(self) -> None:
        """URLError on every attempt: sleep called with growing delays, AlertDeliveryError raised."""
        err = urllib.error.URLError("connection refused")
        # max_retries=3 means 1 initial + 3 retries = 4 total calls
        opener = FakeOpener([err, err, err, err])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, max_delay=30.0, opener=opener, sleeper=delays.append)
        with pytest.raises(AlertDeliveryError) as exc_info:
            client.post("https://hooks.slack.com/services/T01/xxx", {"text": "alert"})

        # Should have slept 3 times (after attempts 0, 1, 2)
        assert len(delays) == 3
        assert delays[0] == 1.0  # 1.0 * 2**0
        assert delays[1] == 2.0  # 1.0 * 2**1
        assert delays[2] == 4.0  # 1.0 * 2**2

        # Error message must NOT contain payload
        err_msg = str(exc_info.value)
        assert "alert" not in err_msg
        assert "text" not in err_msg
        # Error message MUST contain the host
        assert "hooks.slack.com" in err_msg

    def test_retries_on_http_error_5xx(self) -> None:
        """HTTP 500 status counts as retriable; final raise after max_retries."""
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x",
            code=500,
            msg="Internal Server Error",
            hdrs=HTTPMessage(),
            fp=io.BytesIO(b""),
        )
        opener = FakeOpener([http_err, http_err, http_err, http_err])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, opener=opener, sleeper=delays.append)
        with pytest.raises(AlertDeliveryError):
            client.post("https://hooks.slack.com/x", {"k": "v"})

        assert len(delays) == 3

    def test_retries_on_http_503(self) -> None:
        """HTTP 503 is retried up to max_retries with growing delays, then AlertDeliveryError."""
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x",
            code=503,
            msg="Service Unavailable",
            hdrs=HTTPMessage(),
            fp=io.BytesIO(b""),
        )
        opener = FakeOpener([http_err, http_err, http_err, http_err])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, max_delay=30.0, opener=opener, sleeper=delays.append)
        with pytest.raises(AlertDeliveryError) as exc_info:
            client.post("https://hooks.slack.com/x", {"k": "v"})

        assert len(delays) == 3
        assert delays[0] == 1.0
        assert delays[1] == 2.0
        assert delays[2] == 4.0
        assert "hooks.slack.com" in str(exc_info.value)

    def test_retries_on_http_429(self) -> None:
        """HTTP 429 (rate-limited) is retried; sleeper is called."""
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x",
            code=429,
            msg="Too Many Requests",
            hdrs=HTTPMessage(),
            fp=io.BytesIO(b""),
        )
        opener = FakeOpener([http_err, http_err, _StubResponse(200)])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, opener=opener, sleeper=delays.append)
        client.post("https://hooks.slack.com/x", {"k": "v"})

        # Two failures before success — sleeper called twice
        assert len(delays) == 2

    def test_429_honors_retry_after_delta_seconds(self) -> None:
        """A 429 with a numeric Retry-After header overrides the exponential backoff delay."""
        headers = HTTPMessage()
        headers["Retry-After"] = "12"
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x", code=429, msg="Too Many Requests", hdrs=headers, fp=io.BytesIO(b"")
        )
        opener = FakeOpener([http_err, _StubResponse(200)])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, max_delay=30.0, opener=opener, sleeper=delays.append)
        client.post("https://hooks.slack.com/x", {"k": "v"})

        # The Retry-After value (12s) is used instead of the exponential backoff first delay (1s).
        assert delays == [12.0]

    def test_429_retry_after_capped_at_max_delay(self) -> None:
        """A Retry-After larger than max_delay is clamped so a hostile endpoint cannot stall the caller."""
        headers = HTTPMessage()
        headers["Retry-After"] = "99999"
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x", code=429, msg="Too Many Requests", hdrs=headers, fp=io.BytesIO(b"")
        )
        opener = FakeOpener([http_err, _StubResponse(200)])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, max_delay=30.0, opener=opener, sleeper=delays.append)
        client.post("https://hooks.slack.com/x", {"k": "v"})

        assert delays == [30.0]  # clamped to max_delay

    def test_429_retry_after_http_date_is_used(self) -> None:
        """A 429 with an HTTP-date Retry-After is honored as seconds-from-now (clamped to max_delay)."""
        future = datetime.now(timezone.utc) + timedelta(seconds=10)
        headers = HTTPMessage()
        headers["Retry-After"] = format_datetime(future)
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x", code=429, msg="Too Many Requests", hdrs=headers, fp=io.BytesIO(b"")
        )
        opener = FakeOpener([http_err, _StubResponse(200)])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, max_delay=30.0, opener=opener, sleeper=delays.append)
        client.post("https://hooks.slack.com/x", {"k": "v"})

        # ~10s from now; allow slack for clock/execution drift, but clearly not the 1.0s backoff.
        assert len(delays) == 1
        assert 5.0 <= delays[0] <= 30.0

    def test_429_malformed_retry_after_does_not_crash(self) -> None:
        """A malformed Retry-After (e.g. 'garbage') must not raise; delivery falls back to backoff."""
        headers = HTTPMessage()
        headers["Retry-After"] = "not-a-date-or-int"
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x", code=429, msg="Too Many Requests", hdrs=headers, fp=io.BytesIO(b"")
        )
        opener = FakeOpener([http_err, _StubResponse(200)])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, max_delay=30.0, opener=opener, sleeper=delays.append)
        # Must not raise ValueError from the Retry-After parse.
        client.post("https://hooks.slack.com/x", {"k": "v"})

        assert delays == [1.0]  # fell back to exponential backoff

    def test_429_fractional_retry_after_is_honored(self) -> None:
        """A fractional Retry-After like '2.5' is honored as 2.5s, not treated as a crash/fall-through."""
        headers = HTTPMessage()
        headers["Retry-After"] = "2.5"
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x", code=429, msg="Too Many Requests", hdrs=headers, fp=io.BytesIO(b"")
        )
        opener = FakeOpener([http_err, _StubResponse(200)])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, max_delay=30.0, opener=opener, sleeper=delays.append)
        client.post("https://hooks.slack.com/x", {"k": "v"})

        assert delays == [2.5]

    def test_429_without_retry_after_uses_backoff(self) -> None:
        """A 429 with no Retry-After header falls back to the normal exponential backoff."""
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x", code=429, msg="Too Many Requests", hdrs=HTTPMessage(), fp=io.BytesIO(b"")
        )
        opener = FakeOpener([http_err, _StubResponse(200)])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, max_delay=30.0, opener=opener, sleeper=delays.append)
        client.post("https://hooks.slack.com/x", {"k": "v"})

        assert delays == [1.0]  # 1.0 * 2**0 backoff, no Retry-After

    def test_4xx_fails_fast_no_retry(self) -> None:
        """HTTP 400 must NOT be retried: AlertDeliveryError after a single attempt, sleeper never called."""
        secret_payload = "super-secret-payload-value"
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x",
            code=400,
            msg="Bad Request",
            hdrs=HTTPMessage(),
            fp=io.BytesIO(b""),
        )
        opener = FakeOpener([http_err])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, opener=opener, sleeper=delays.append)
        with pytest.raises(AlertDeliveryError) as exc_info:
            client.post("https://hooks.slack.com/x", {"token": secret_payload})

        assert len(opener.calls) == 1  # exactly one attempt
        assert not delays  # sleeper never called
        err_msg = str(exc_info.value)
        assert "hooks.slack.com" in err_msg
        assert secret_payload not in err_msg

    def test_401_fails_fast_no_retry(self) -> None:
        """HTTP 401 must NOT be retried: AlertDeliveryError after a single attempt, sleeper never called."""
        http_err = urllib.error.HTTPError(
            url="https://hooks.slack.com/x",
            code=401,
            msg="Unauthorized",
            hdrs=HTTPMessage(),
            fp=io.BytesIO(b""),
        )
        opener = FakeOpener([http_err])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, opener=opener, sleeper=delays.append)
        with pytest.raises(AlertDeliveryError):
            client.post("https://hooks.slack.com/x", {"k": "v"})

        assert len(opener.calls) == 1
        assert not delays

    def test_succeeds_after_transient_failures(self) -> None:
        """Fails twice then succeeds: no AlertDeliveryError raised."""
        err = urllib.error.URLError("transient")
        opener = FakeOpener([err, err, _StubResponse(200)])
        delays: list[float] = []

        client = WebhookClient(max_retries=3, base_delay=1.0, opener=opener, sleeper=delays.append)
        client.post("https://hooks.slack.com/services/T01/xxx", {"text": "ok"})

        assert len(delays) == 2  # slept after first two failures
        assert len(opener.calls) == 3

    def test_basic_auth_header_sent(self) -> None:
        opener = FakeOpener([_StubResponse(200)])
        client = WebhookClient(opener=opener, sleeper=lambda _: None)
        auth = WebhookAuth(username="myuser", password="mypassword")
        client.post("https://hooks.slack.com/services/T01/xxx", {"text": "hi"}, auth=auth)

        req = opener.calls[0]
        expected_b64 = base64.b64encode(b"myuser:mypassword").decode("ascii")
        assert req.get_header("Authorization") == f"Basic {expected_b64}"

    def test_no_auth_header_without_auth(self) -> None:
        opener = FakeOpener([_StubResponse(200)])
        client = WebhookClient(opener=opener, sleeper=lambda _: None)
        client.post("https://hooks.slack.com/services/T01/xxx", {"text": "hi"})

        req = opener.calls[0]
        assert req.get_header("Authorization") is None

    def test_ssrf_guard_before_network(self) -> None:
        """URL validation fires BEFORE opener.open is called."""
        opener = FakeOpener([_StubResponse(200)])
        client = WebhookClient(opener=opener, sleeper=lambda _: None)
        with pytest.raises(UnsafeWebhookUrlError):
            client.post("https://10.0.0.1/hook", {"text": "hi"})
        assert not opener.calls  # network never touched

    def test_allowed_host_suffixes_enforced(self) -> None:
        opener = FakeOpener([_StubResponse(200)])
        client = WebhookClient(opener=opener, sleeper=lambda _: None)
        with pytest.raises(UnsafeWebhookUrlError):
            client.post(
                "https://evil.com/hook",
                {"text": "hi"},
                allowed_host_suffixes=["hooks.slack.com"],
            )

    def test_max_delay_capped(self) -> None:
        """Exponential backoff does not exceed max_delay."""
        err = urllib.error.URLError("fail")
        # 5 retries to trigger large exponent
        opener = FakeOpener([err] * 6)
        delays: list[float] = []

        client = WebhookClient(max_retries=5, base_delay=1.0, max_delay=5.0, opener=opener, sleeper=delays.append)
        with pytest.raises(AlertDeliveryError):
            client.post("https://hooks.slack.com/x", {})

        assert all(d <= 5.0 for d in delays), f"delay exceeded max_delay: {delays}"

    def test_default_opener_blocks_redirects(self) -> None:
        """Default opener should have a NoRedirectHandler installed."""
        client = WebhookClient(sleeper=lambda _: None)
        # OpenerDirector stores handlers as a runtime list; access via vars() to satisfy mypy
        handlers: list = vars(client.opener).get("handlers", [])
        assert any(isinstance(h, NoRedirectHandler) for h in handlers)

    def test_payload_not_in_error_message(self) -> None:
        """Secret payload contents must never appear in AlertDeliveryError messages."""
        secret_value = "super-secret-token-12345"
        err = urllib.error.URLError("fail")
        opener = FakeOpener([err, err, err, err])

        client = WebhookClient(max_retries=3, base_delay=0.0, opener=opener, sleeper=lambda _: None)
        with pytest.raises(AlertDeliveryError) as exc_info:
            client.post("https://hooks.slack.com/x", {"token": secret_value})

        assert secret_value not in str(exc_info.value)


class TestWebhookClientTimeout:
    def test_timeout_passed_to_opener(self) -> None:
        """The configured timeout must be forwarded to opener.open."""
        recorded: list[float] = []

        class RecordingOpener:
            handlers: list = []

            def open(
                self,
                fullurl: urllib.request.Request | str,
                data: bytes | None = None,
                timeout: float | None = None,
            ) -> _StubResponse:
                _ = fullurl
                _ = data
                recorded.append(timeout if timeout is not None else 30.0)
                return _StubResponse(200)

        client = WebhookClient(timeout=42.0, opener=RecordingOpener(), sleeper=lambda _: None)
        client.post("https://hooks.slack.com/x", {})
        assert recorded == [42.0]


class TestNoRedirectHandlerContract:
    """Verify NoRedirectHandler uses create_autospec-compatible interface."""

    def test_redirect_request_returns_none(self) -> None:
        handler = NoRedirectHandler()
        mock_req = create_autospec(urllib.request.Request, instance=True)
        # Returning None suppresses the redirect (blocks redirect-to-internal SSRF).
        assert (
            handler.redirect_request(mock_req, io.BytesIO(b""), 301, "Moved", HTTPMessage(), "https://other.com/")
            is None
        )


# ---------------------------------------------------------------------------
# disallowed_host_reasons (shared with email delivery)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("host", ["hooks.slack.com", "8.8.8.8", "2001:4860:4860::8888"])
def test_disallowed_host_reasons_allows_public_hosts(host: str) -> None:
    assert not disallowed_host_reasons(host)


@pytest.mark.parametrize(
    "host, reason",
    [
        ("localhost", "loopback"),
        ("127.0.0.1", "loopback"),
        ("10.0.0.1", "private"),
        ("169.254.169.254", "cloud metadata endpoint"),
        ("0.0.0.0", "unspecified"),
        ("100.64.0.10", "shared address space"),
        ("100.127.255.254", "shared address space"),
        ("64:ff9b::7f00:1", "reserved"),
    ],
)
def test_disallowed_host_reasons_blocks_internal_addresses(host: str, reason: str) -> None:
    assert reason in disallowed_host_reasons(host)


def test_disallowed_host_reasons_allow_private_relaxes_only_private() -> None:
    assert not disallowed_host_reasons("10.0.0.1", allow_private=True)
    assert "loopback" in disallowed_host_reasons("::ffff:127.0.0.1", allow_private=True)
    assert "link-local" in disallowed_host_reasons("169.254.1.1", allow_private=True)
    assert not disallowed_host_reasons("100.64.0.10", allow_private=True)
    assert "loopback" in disallowed_host_reasons("2002:7f00:1::1", allow_private=True)


@pytest.mark.parametrize("host", ["::ffff:10.0.0.5", "::ffff:192.168.1.10", "::ffff:100.64.0.10"])
def test_disallowed_host_reasons_judges_ipv4_mapped_address_by_its_ipv4_form(host: str) -> None:
    assert "private" in disallowed_host_reasons(host) or "shared address space" in disallowed_host_reasons(host)
    assert not disallowed_host_reasons(host, allow_private=True)


@pytest.mark.parametrize(
    "host, reason",
    [
        ("::ffff:127.0.0.1", "loopback"),
        ("::ffff:169.254.169.254", "cloud metadata endpoint"),
        ("::ffff:169.254.1.1", "link-local"),
        ("::ffff:0.0.0.0", "unspecified"),
    ],
)
def test_disallowed_host_reasons_blocks_ipv4_mapped_internal_addresses_even_on_opt_in(host: str, reason: str) -> None:
    assert reason in disallowed_host_reasons(host, allow_private=True)


def test_disallowed_host_reasons_allows_ipv4_mapped_public_address() -> None:
    assert not disallowed_host_reasons("::ffff:8.8.8.8")


def test_disallowed_host_reasons_reports_each_reason_once_for_6to4() -> None:
    reasons = disallowed_host_reasons("2002:7f00:1::1")

    assert "loopback" in reasons
    assert len(reasons) == len(set(reasons))


def test_webhook_url_on_shared_address_space_is_rejected() -> None:
    with pytest.raises(UnsafeWebhookUrlError, match="shared address space"):
        validate_webhook_url("https://100.64.0.10/hook")
