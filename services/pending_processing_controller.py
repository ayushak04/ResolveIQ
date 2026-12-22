"""One-shot, explicitly activated coordinator for trusted pending tickets.

This module owns neither ingestion nor interpretation.  It asks the ticket
repository for a small advisory ID list, then delegates each individual claim
and analysis to ``ProcessingService``.  The service/repository repeat the
policy during the atomic claim, which makes the controller safe against stale
selection and competing workers.
"""
import asyncio
from dataclasses import dataclass
import inspect
import logging

from repositories.ticket_repository import TicketRepository
from services.controller_provider_logging import protect_provider_logs
from services.processing_service import (AnalysisFailed, LEASE_WRITE_MARGIN_SECONDS, ProcessingBusy,
                                         ProcessingLeaseLost, ProcessingService,
                                         TicketNotFound)
from services.triage_service import TriageService


logger = logging.getLogger(__name__)
RUN_DEADLINE_SECONDS = 25 * 60
CLOSE_TIMEOUT_SECONDS = 5


@dataclass
class ControllerRunSummary:
    selected: int = 0
    admitted: int = 0
    processed: int = 0
    contended: int = 0
    stale: int = 0
    failed: int = 0
    stopped: bool = False

    def safe_text(self) -> str:
        state = "stopped" if self.stopped else "complete"
        return (f"Controller {state}: selected={self.selected}; admitted={self.admitted}; "
                f"processed={self.processed}; contended={self.contended}; "
                f"stale={self.stale}; failed={self.failed}")


class PendingProcessingController:
    """Execute at most one small, policy-scoped controller run.

    ``classifier_factory`` is injectable solely for offline tests.  It receives
    the validated policy and must return a classifier with
    ``triage_with_metadata``; a real controller-created TriageService is
    closed in this event loop before ``run`` returns.
    """

    def __init__(self, sessions, cache, policy, *, classifier_factory=None):
        self.sessions = sessions
        self.cache = cache
        self.policy = policy
        self.classifier_factory = classifier_factory or TriageService.for_controller

    async def run(self) -> ControllerRunSummary:
        summary = ControllerRunSummary()
        with protect_provider_logs():
            try:
                deadline = asyncio.get_running_loop().time() + RUN_DEADLINE_SECONDS
                async with asyncio.timeout_at(deadline):
                    await self._run(summary, deadline)
            except TimeoutError:
                summary.stopped = True
                logger.error("Controller deadline exceeded")
            except Exception:
                summary.stopped = True
                logger.error("Controller setup or discovery failed")
        return summary

    async def _run(self, summary, deadline):
        # A short read session discovers only IDs.  No transaction or row lock
        # survives into provider work.
        async with self.sessions() as session:
            candidates = await TicketRepository(session).discover_automatic_processing_ids(self.policy)
        # The repository query is bounded and unique, but retain this local
        # guard so a future repository regression cannot create duplicate or
        # over-limit provider admissions.
        ticket_ids = list(dict.fromkeys(candidates))[:self.policy.max_admissions]

        summary.selected = len(ticket_ids)
        if not ticket_ids:
            return

        classifier = self.classifier_factory(self.policy)
        if inspect.isawaitable(classifier):
            classifier = await classifier
        try:
            service = ProcessingService(self.sessions, self.cache, classifier, run_deadline=deadline,
                                        model_timeout_seconds=self.policy.inference_deadline_seconds)
            # Concurrency is deliberately one.  The fixed candidate list means
            # this loop cannot poll, reschedule, or admit more than its bound.
            for ticket_id in ticket_ids:
                if deadline - asyncio.get_running_loop().time() <= self.policy.inference_deadline_seconds + LEASE_WRITE_MARGIN_SECONDS:
                    raise TimeoutError
                summary.admitted += 1
                try:
                    outcome = await service.process(ticket_id, automatic_policy=self.policy)
                    if outcome.processed:
                        summary.processed += 1
                    else:
                        # The atomic policy excludes reusable/completed rows;
                        # keep a conservative observable outcome if storage is
                        # inconsistent rather than issuing more work.
                        summary.stale += 1
                except ProcessingBusy:
                    summary.contended += 1
                except TicketNotFound:
                    # A delete between discovery and claim has no provider work.
                    summary.stale += 1
                except AnalysisFailed as exc:
                    summary.failed += 1
                    if not exc.durable_failure_recorded:
                        summary.stopped = True
                        logger.error("Controller stopped after an unconfirmed failure record")
                        break
                except ProcessingLeaseLost:
                    summary.stopped = True
                    logger.error("Controller stopped after a lost processing lease")
                    break
                except asyncio.CancelledError:
                    logger.warning("Controller cancellation requested")
                    raise
                except Exception as exc:
                    # Includes SQL errors and uncertain completion commits.  A
                    # later explicitly activated run can rely on durable lease
                    # expiry/token fencing; this run admits no more work.
                    summary.stopped = True
                    logger.error("Controller stopped after control/storage error (%s)", type(exc).__name__)
                    break
        finally:
            close = getattr(classifier, "aclose", None)
            if close is not None:
                try:
                    result = close()
                    if inspect.isawaitable(result):
                        async with asyncio.timeout(CLOSE_TIMEOUT_SECONDS):
                            await result
                except Exception:
                    summary.stopped = True
                    logger.warning("Controller classifier cleanup failed")
