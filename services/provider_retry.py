"""Classify provider failures without inspecting or logging exception messages."""
from datetime import timezone
from email.utils import parsedate_to_datetime
from enum import StrEnum, auto
from json import JSONDecodeError
import re
import ssl

import groq
import httpx
from langchain_core.exceptions import OutputParserException
from pydantic import ValidationError


class Failure(StrEnum):
    RATE_LIMIT = auto()
    UNAVAILABLE = auto()
    CONNECT = auto()
    TIMEOUT = auto()
    AMBIGUOUS = auto()
    AUTHENTICATION = auto()
    AUTHORIZATION = auto()
    ACCOUNT_LIMIT = auto()
    CONFIGURATION = auto()
    INVALID_REQUEST = auto()
    MODEL_UNAVAILABLE = auto()
    INVALID_JSON = auto()
    INVALID_OUTPUT = auto()
    UNKNOWN = auto()
    DEADLINE = auto()
    CANCELLED = auto()


RETRYABLE = {Failure.RATE_LIMIT, Failure.UNAVAILABLE, Failure.CONNECT}
INVALID_RESULTS = {Failure.INVALID_JSON, Failure.INVALID_OUTPUT}
RETRY_DELAYS_SECONDS = (1, 2, 4)
# Three shared retry slots plus the initial call and at most one model switch.
MAX_DISPATCHES = 1 + len(RETRY_DELAYS_SECONDS) + 1
MODEL_TIMEOUT_SECONDS = 120


class ProviderFailure(RuntimeError):
    def __init__(self, category: Failure):
        self.category = category
        super().__init__(category.value)


def _status_failure(status: int, body: object) -> Failure:
    if status == 401:
        return Failure.AUTHENTICATION
    if status == 403:
        return Failure.AUTHORIZATION
    error = body.get("error", body) if isinstance(body, dict) else None
    if not isinstance(error, dict):
        error = {}
    code = error.get("code")
    codes = {item for item in (code, error.get("type")) if isinstance(item, str)}
    if status == 402 or codes & {"insufficient_quota", "quota_exceeded", "billing_hard_limit_reached",
                                 "account_deactivated", "account_disabled", "organization_restricted"}:
        return Failure.ACCOUNT_LIMIT
    if codes & {"invalid_api_key", "authentication_error"}:
        return Failure.AUTHENTICATION
    if codes & {"permission_denied", "permission_error"}:
        return Failure.AUTHORIZATION
    if status in (400, 404, 503) and codes & {"model_decommissioned", "model_not_found", "model_unavailable"}:
        return Failure.MODEL_UNAVAILABLE
    if "json_validate_failed" in codes:
        return Failure.INVALID_JSON
    if "tool_use_failed" in codes:
        return Failure.INVALID_OUTPUT
    if status == 429:
        return Failure.RATE_LIMIT if code in (None, "rate_limit_exceeded", "rate_limit_error") else Failure.UNKNOWN
    if status == 503:
        return Failure.UNAVAILABLE if code in (None, "service_unavailable", "overloaded") else Failure.UNKNOWN
    if status in (408, 504):
        return Failure.TIMEOUT
    if status in (500, 502):
        return Failure.AMBIGUOUS
    if status in (404, 405):
        return Failure.CONFIGURATION
    if 400 <= status < 500:
        return Failure.INVALID_REQUEST
    return Failure.UNKNOWN


def classify(error: Exception) -> Failure:
    if isinstance(error, (groq.APIStatusError, httpx.HTTPStatusError)):
        if isinstance(error, groq.APIStatusError):
            body = error.body
        else:
            try:
                body = error.response.json()
            except (ValueError, httpx.ResponseNotRead):
                body = None
        return _status_failure(error.response.status_code, body)
    if isinstance(error, (JSONDecodeError, OutputParserException)):
        return Failure.INVALID_JSON
    if isinstance(error, (ValidationError, groq.APIResponseValidationError)):
        return Failure.INVALID_OUTPUT

    # Groq wraps both pre-send failures and lost responses in APIConnectionError.
    cause = error.__cause__ if isinstance(error, groq.APIConnectionError) else error
    if isinstance(cause, (httpx.InvalidURL, httpx.UnsupportedProtocol, httpx.LocalProtocolError, ssl.SSLError)):
        return Failure.CONFIGURATION
    if isinstance(cause, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)):
        # HTTPX may wrap an httpcore exception which wraps the TLS failure.
        if isinstance(cause.__cause__, ssl.SSLError) or isinstance(
                getattr(cause.__cause__, "__cause__", None), ssl.SSLError):
            return Failure.CONFIGURATION
        return Failure.CONNECT
    if isinstance(error, (groq.APITimeoutError, TimeoutError)) or isinstance(cause, httpx.TimeoutException):
        return Failure.TIMEOUT
    if isinstance(error, groq.APIConnectionError) or isinstance(cause, httpx.TransportError):
        return Failure.AMBIGUOUS
    return Failure.UNKNOWN


def provider_forbids_retry(error: Exception) -> bool:
    # Honor the SDK's explicit veto without letting a positive hint override policy.
    if not isinstance(error, (groq.APIStatusError, httpx.HTTPStatusError)):
        return False
    hints = error.response.headers.get_list("x-should-retry", split_commas=True)
    return any(value.strip().lower() == "false" for value in hints)


def retry_after(error: Exception, now: float) -> float:
    """Minimum delay. Never truncate an excessive wait to fit the budget."""
    if not isinstance(error, (groq.APIStatusError, httpx.HTTPStatusError)):
        return 0.0
    headers = error.response.headers
    delay = 0.0
    for name, scale in (("retry-after-ms", 1000), ("retry-after", 1)):
        # Preserve commas in HTTP dates and honor every separately sent field.
        for value in headers.get_list(name):
            value = value.strip()
            if re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value):
                delay = max(delay, float(value) / scale)
                continue
            if name != "retry-after" or not value:
                continue
            try:
                date = parsedate_to_datetime(value)
                if date.tzinfo is None:
                    # HTTP's asctime date form omits the GMT suffix.
                    if not re.fullmatch(r"[A-Za-z]{3} [A-Za-z]{3} [ 0-9]\d \d\d:\d\d:\d\d \d{4}", value):
                        continue
                    date = date.replace(tzinfo=timezone.utc)
                delay = max(delay, date.timestamp() - now)
            except (ValueError, TypeError, OverflowError, OSError):
                continue
    return delay
