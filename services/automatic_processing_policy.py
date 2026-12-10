"""Validated, deliberately narrow policy for one controller invocation.

The policy is data only: it does not open services, read environment variables,
or decide when a controller starts.  Its fixed UTC cutoff makes one invocation's
eligible population stable across restarts.
"""
from dataclasses import dataclass
from datetime import datetime, timezone


APPROVED_AUTOMATIC_SOURCES = frozenset({"api", "csv"})
MAX_CONTROLLER_ADMISSIONS = 10
MAX_AUTOMATIC_ATTEMPTS = 2
CONTROLLER_CONCURRENCY = 1
CONTROLLER_INFERENCE_DEADLINE_SECONDS = 110
CONTROLLER_REQUEST_TIMEOUT_SECONDS = 20
CONTROLLER_OUTPUT_TOKEN_BUDGET = 256


class InvalidControllerCutoff(ValueError):
    pass


@dataclass(frozen=True)
class AutomaticProcessingPolicy:
    """Scope and hard limits for a single explicitly activated run.

    ``received_before`` is inclusive.  It is an upper receipt-time boundary,
    rather than a moving "now" value, so a later restart cannot admit tickets
    which were not in the operator-approved population.
    """

    scopes: frozenset[tuple[str, str]]
    received_before: datetime
    max_admissions: int = MAX_CONTROLLER_ADMISSIONS
    max_attempts: int = MAX_AUTOMATIC_ATTEMPTS
    inference_deadline_seconds: int = CONTROLLER_INFERENCE_DEADLINE_SECONDS
    request_timeout_seconds: int = CONTROLLER_REQUEST_TIMEOUT_SECONDS
    output_token_budget: int = CONTROLLER_OUTPUT_TOKEN_BUDGET

    def __post_init__(self):
        if not isinstance(self.received_before, datetime) or self.received_before.utcoffset() is None:
            raise InvalidControllerCutoff("Controller cutoff must be a timezone-aware datetime")
        try:
            cutoff = self.received_before.astimezone(timezone.utc)
        except (OverflowError, ValueError):
            raise InvalidControllerCutoff("Controller cutoff is out of range in UTC") from None
        object.__setattr__(self, "received_before", cutoff)
        if self.received_before > datetime.now(timezone.utc):
            raise InvalidControllerCutoff("Controller cutoff must not be in the future")

        if not isinstance(self.scopes, frozenset) or not self.scopes:
            raise ValueError("At least one explicit API or CSV origin scope is required")
        for scope in self.scopes:
            if not isinstance(scope, tuple) or len(scope) != 2:
                raise ValueError("Controller scopes must be (source, origin) pairs")
            source, origin = scope
            if source not in APPROVED_AUTOMATIC_SOURCES:
                raise ValueError("Only trusted API and CSV sources may be automatically processed")
            if origin == "local":
                raise ValueError("The default local origin is ambiguous for automatic processing")
            if (not isinstance(origin, str) or not origin or origin != origin.strip()
                    or "\x00" in origin or len(origin) > 64):
                raise ValueError("Controller origin scope is invalid")

        self._bounded_int("max_admissions", self.max_admissions, 1, MAX_CONTROLLER_ADMISSIONS)
        # The persisted attempt count is the only durable attempt budget in the
        # current schema.  Treating it as a shared upper bound is conservative
        # when a ticket has previously been handled manually.
        self._bounded_int("max_attempts", self.max_attempts, 1, MAX_AUTOMATIC_ATTEMPTS)
        self._bounded_int("inference_deadline_seconds", self.inference_deadline_seconds, 1,
                          CONTROLLER_INFERENCE_DEADLINE_SECONDS)
        self._bounded_int("request_timeout_seconds", self.request_timeout_seconds, 1,
                          min(self.inference_deadline_seconds, CONTROLLER_REQUEST_TIMEOUT_SECONDS))
        self._bounded_int("output_token_budget", self.output_token_budget, 32, CONTROLLER_OUTPUT_TOKEN_BUDGET)

    @staticmethod
    def _bounded_int(name, value, minimum, maximum):
        if type(value) is not int or not minimum <= value <= maximum:
            raise ValueError(f"{name} must be an integer from {minimum} to {maximum}")
