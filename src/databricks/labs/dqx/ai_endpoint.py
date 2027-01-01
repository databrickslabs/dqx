"""Safe classification of model-serving availability errors."""

import re

# Only the head of an error message is scanned, so a large response body cannot slow classification.
_SCAN_LIMIT = 2000

_HTTP_ERROR_CLASS = "REMOTE_FUNCTION_HTTP_FAILED_ERROR"
_HTTP_STATUS_RE = re.compile(r"(?:code|status(?: code)?)\s+[\"']?(403|404|429|503)\b", re.IGNORECASE)
_ANY_HTTP_STATUS_RE = re.compile(r"(?:code|status(?: code)?)\s+[\"']?([1-5]\d\d)\b", re.IGNORECASE)
_HTTP_REASONS = {
    "403": "Model serving endpoint permission denied (HTTP 403)",
    "404": "Model serving endpoint is unavailable (HTTP 404)",
    "429": "Model serving endpoint is rate limited (HTTP 429)",
    "503": "Model serving endpoint is temporarily unavailable (HTTP 503)",
}

# A missing, retired, or inaccessible endpoint is now reported while ai_query is compiled, before any HTTP
# call, as "[AI_FUNCTION_COMPILATION_ERROR] ... INVALID_ARGUMENT: '<endpoint>' does not exist or is not
# accessible". Seen in CI once Claude 3.7 Sonnet was retired. Only that wording is an availability
# failure: other compilation errors (bad arguments, malformed model parameters) are regressions and
# must propagate.
_COMPILATION_ERROR_CLASS = "AI_FUNCTION_COMPILATION_ERROR"
_MISSING_ENDPOINT_RE = re.compile(r"does not exist or is not accessible", re.IGNORECASE)
_MISSING_ENDPOINT_REASON = "Model serving endpoint does not exist or is not accessible"


# A model that doesn't support structured output (for example Claude Sonnet 5.5) rejects any ai_query call that
# sets responseFormat with "The responseFormat is invalid or unsupported by the model." Through Spark Connect the
# failure carries no error class, so the wording is the only signal.
_RESPONSE_FORMAT_REJECTED_RE = re.compile(r"responseFormat is invalid or unsupported by the model", re.IGNORECASE)


def is_response_format_rejection(message: str) -> bool:
    """Whether an ai_query failure is the model refusing the *responseFormat* (structured output) argument.

    Args:
        message: Text of the failure.

    Returns:
        True when the model doesn't accept a *responseFormat*; the same request without it may succeed.
    """
    return _RESPONSE_FORMAT_REJECTED_RE.search(message[:_SCAN_LIMIT]) is not None


def _is_tagged(head: str, name: str) -> bool:
    """Whether *head* carries the ``[NAME]`` or ``[NAME.SUBCLASS]`` error tag."""
    return re.search(rf"\[{re.escape(name)}(?:\.[A-Z0-9_]+)?\]", head) is not None


def _has_error_class(error_class: str | None, head: str, name: str) -> bool:
    """Whether the failure is *name* or one of its subclasses.

    Read from *error_class* when the exception carried one, and from the message tag otherwise, which is
    the case for exceptions that are not a *PySparkException*.
    """
    if error_class is not None:
        return error_class == name or error_class.startswith(f"{name}.")
    return _is_tagged(head, name)


def is_endpoint_request_failure(error_class: str | None, message: str) -> bool:
    """Whether the failure is the serving endpoint failing on its side, after receiving the request.

    Covers what *endpoint_unavailable_reason* deliberately leaves unclassified on the endpoint side: a 5xx,
    or a response that does not match the requested schema (no status). A caller that can do without the
    endpoint may degrade on these. A 4xx is excluded, because it is the endpoint rejecting the request DQX
    built, and failures of the query itself are excluded too: both are DQX-side problems that must surface.
    """
    head = message[:_SCAN_LIMIT]
    is_http_failure = _has_error_class(error_class, head, _HTTP_ERROR_CLASS) or (
        _has_error_class(error_class, head, _COMPILATION_ERROR_CLASS) and _is_tagged(head, _HTTP_ERROR_CLASS)
    )
    if not is_http_failure:
        return False
    # A 4xx is the endpoint rejecting the request DQX sent (a parameter it does not accept, a malformed
    # payload), which is a DQX-side problem and must surface. The 4xx statuses that mean "unavailable"
    # (403, 404, 429) are already classified by *endpoint_unavailable_reason* before this is consulted.
    status = _ANY_HTTP_STATUS_RE.search(head)
    return status is None or not status[1].startswith("4")


def endpoint_unavailable_reason(error_class: str | None, message: str) -> str | None:
    """Classify explicit endpoint availability failures without exposing response bodies.

    Other Spark failures must propagate so SQL, schema, and application regressions
    cannot turn into apparently successful test skips.
    """
    if error_class in {"PERMISSION_DENIED", "INSUFFICIENT_PERMISSIONS"}:
        return "Model serving endpoint permission denied"
    head = message[:_SCAN_LIMIT]
    is_compilation_error = _has_error_class(error_class, head, _COMPILATION_ERROR_CLASS)
    if is_compilation_error and _MISSING_ENDPOINT_RE.search(head):
        return _MISSING_ENDPOINT_REASON
    # A compilation error can wrap the HTTP failure of the endpoint lookup itself, so its status still counts.
    is_http_error = _has_error_class(error_class, head, _HTTP_ERROR_CLASS) or (
        is_compilation_error and _is_tagged(head, _HTTP_ERROR_CLASS)
    )
    if not is_http_error:
        return None
    match = _HTTP_STATUS_RE.search(head)
    return _HTTP_REASONS[match[1]] if match else None
