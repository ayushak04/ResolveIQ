"""Intentional analysis only: short SQL transactions surround an unlocked LLM call."""
import asyncio
import logging
from dataclasses import dataclass
from uuid import uuid4

from dtos.analysis import AnalysisVersion, compact_output
from models.ticket import Ticket
from repositories.analysis_repository import AnalysisRepository
from services.analysis_policy import input_hash, pipeline_version
from services.cache_policy import cache_call
from services.provider_retry import INVALID_RESULTS, MODEL_TIMEOUT_SECONDS, ProviderFailure
from services.triage_service import TriageService

logger = logging.getLogger(__name__)
PROCESSING_LEASE_SECONDS = 180
# Allow pool checkout, connection setup, fenced completion and commit. The
# dedicated engine bounds pool/connect at 5s and individual commands at 8s.
LEASE_WRITE_MARGIN_SECONDS = 45


class TicketNotFound(Exception):
    pass


class ProcessingBusy(Exception):
    pass


class AnalysisFailed(Exception):
    def __init__(self, *, durable_failure_recorded=True):
        super().__init__("Analysis failed")
        self.durable_failure_recorded = durable_failure_recorded


class ProcessingLeaseLost(Exception):
    pass


@dataclass(frozen=True)
class ProcessingResult:
    ticket: Ticket
    output: object
    processed: bool


class ProcessingService:
    def __init__(self, sessions, cache, classifier, *, model_timeout_seconds=None, run_deadline=None):
        if model_timeout_seconds is not None and (
                type(model_timeout_seconds) is not int or not 1 <= model_timeout_seconds <= MODEL_TIMEOUT_SECONDS):
            raise ValueError("model_timeout_seconds must be a positive bounded integer")
        self.sessions = sessions
        self.cache = cache
        self.classifier = classifier
        self.model_timeout_seconds = model_timeout_seconds
        self.run_deadline = run_deadline

    async def process(self, ticket_id, *, force=False, automatic_policy=None):
        if automatic_policy is not None and force:
            raise ValueError("Automatic processing cannot be forced")
        token = uuid4()
        version = pipeline_version()
        async with self.sessions() as session:
            async with session.begin():
                ticket = await session.get(Ticket, ticket_id)
                if ticket is None:
                    raise TicketNotFound()
                fingerprint = input_hash(ticket)
                repo = AnalysisRepository(session)
                # New API/CSV records create this row durably during ingestion.
                # Do not create state for a legacy/unscoped record merely because
                # a controller was given a stale or malicious ID.
                if automatic_policy is None:
                    await repo.ensure_pending(ticket_id)
                if automatic_policy is None and not force:
                    # Under READ COMMITTED this next SELECT gets a fresh snapshot
                    # after a competing completion releases the processing row.
                    await repo.lock_processing(ticket_id)
                    records = await repo.get_many([ticket_id])
                    old = records.get(ticket_id)
                    if old and old.input_hash == fingerprint and old.pipeline_version == version:
                        return ProcessingResult(ticket, old.output(), False)
                clock = asyncio.get_running_loop().time
                claim_started = clock()
                if not await repo.claim(ticket_id, token, PROCESSING_LEASE_SECONDS,
                                        automatic_policy=automatic_policy):
                    raise ProcessingBusy()
                # If commit acknowledgement is lost (including cancellation),
                # inference is never reached. A committed token then expires;
                # an uncertain claim must never be cleared unconditionally.
        # The claim has committed and every SQL session is closed before Groq.
        timeout = self.model_timeout_seconds or MODEL_TIMEOUT_SECONDS
        if automatic_policy is not None:
            timeout = min(timeout, automatic_policy.inference_deadline_seconds)
            try:
                query_started = clock()
                async with self.sessions() as session:
                    remaining = await AnalysisRepository(session).remaining_lease(ticket_id, token)
                # Charge the whole round trip, including session closure, to the
                # lease. No assumption about host versus database clock offsets.
                safe_until = query_started + remaining.total_seconds() if remaining is not None else 0
                if self.run_deadline is not None:
                    safe_until = min(safe_until, self.run_deadline)
                deadline = clock() + timeout
                if deadline + LEASE_WRITE_MARGIN_SECONDS > safe_until:
                    raise ProcessingLeaseLost()
            except (Exception, asyncio.CancelledError):
                # A replaced/expired token cannot fail a successor. If SQL is
                # unavailable, the committed lease is left for expiry recovery.
                await self._fail(ticket_id, token, "lease_check_failed")
                raise
        else:
            # Charge manual claim latency conservatively without an extra SQL read.
            deadline = min(clock() + timeout, claim_started + PROCESSING_LEASE_SECONDS - LEASE_WRITE_MARGIN_SECONDS)
        try:
            if deadline <= clock():
                raise TimeoutError
            # Keep the two-argument contract for injected classifiers.
            options = {"deadline": deadline} if isinstance(self.classifier, TriageService) else {}
            async with asyncio.timeout_at(deadline):
                result = await self.classifier.triage_with_metadata(ticket.subject, ticket.body, **options)
            output = compact_output(result.output)
            if not result.model_identifier or len(result.model_identifier) > 120:
                raise ValueError("Invalid model metadata")
        except asyncio.CancelledError:
            await self._fail(ticket_id, token, "cancelled")
            raise
        except Exception as exc:
            invalid = isinstance(exc, ValueError) or (
                isinstance(exc, ProviderFailure) and exc.category in INVALID_RESULTS)
            recorded = await self._fail(ticket_id, token, "invalid_result" if invalid else "provider_failed")
            raise AnalysisFailed(durable_failure_recorded=recorded) from None
        try:
            async with self.sessions() as session:
                async with session.begin():
                    if not await AnalysisRepository(session).complete(ticket_id, token, output, result.model_identifier, fingerprint, version):
                        raise ProcessingLeaseLost()
        except (Exception, asyncio.CancelledError):
            # If COMMIT actually succeeded the token is already cleared. An
            # unavailable database leaves expiry recovery as the fallback.
            await self._fail(ticket_id, token, "storage_failed")
            raise
        # Only a successful SQL commit reaches cache publication/invalidation.
        metadata = AnalysisVersion(ticket_id, token, fingerprint, version)
        try:
            await cache_call(self.cache.set(ticket_id, output, version=metadata))
            await cache_call(self.cache.invalidate_overview())
        except Exception as exc:
            logger.warning("Committed analysis retained; cache update skipped (%s)", type(exc).__name__)
        return ProcessingResult(ticket, output, True)

    async def _fail(self, ticket_id, token, code):
        try:
            async with self.sessions() as session:
                async with session.begin():
                    recorded = await AnalysisRepository(session).fail(ticket_id, token, code)
            return bool(recorded)
        except Exception as exc:
            # The committed lease remains recoverable by a later explicit retry.
            logger.error("Unable to record processing failure (%s)", type(exc).__name__)
            return False
