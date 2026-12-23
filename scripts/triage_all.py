"""Intentional CLI analysis plus an opt-in bounded pending controller.

The default path preserves explicit ticket/batch/force processing. Automatic
pending processing requires explicit scope and a fixed receipt-time cutoff.
"""
import argparse
import asyncio
from contextlib import AsyncExitStack
from datetime import datetime
import logging
import sys

from redis.asyncio import Redis, ConnectionPool
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from services.automatic_processing_policy import AutomaticProcessingPolicy, InvalidControllerCutoff
from services.controller_provider_logging import (
    UNSAFE_LOGGING_MESSAGE, UnsafeProviderLogging, require_safe_provider_logging,
)


logger = logging.getLogger(__name__)
PACING_SECONDS = 2.0
CONTROLLER_LOCK_TIMEOUT = "1s"


def _parse_scope(value: str) -> tuple[str, str]:
    source, separator, origin = value.partition(":")
    if not separator or not source or not origin or origin != origin.strip() or "\x00" in origin:
        raise argparse.ArgumentTypeError("Controller scope must be source:origin")
    return source, origin


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse embeds the rejected value in many diagnostics.
        self.exit(2, "Invalid arguments. See --help for accepted options.\n")


def build_parser() -> argparse.ArgumentParser:
    parser = _Parser(allow_abbrev=False, description="Intentionally analyze stored requests using durable reuse.")
    parser.add_argument("--limit", type=int, default=None,
                        help="Maximum processing attempts; completed results do not consume the limit.")
    parser.add_argument("--id", dest="ticket_id", default=None)
    parser.add_argument("--force", action="store_true", help="Explicitly replace an existing completed analysis.")
    parser.add_argument("--pending-controller", action="store_true",
                        help="Explicitly run one bounded pending API/CSV processing pass.")
    parser.add_argument("--controller-scope", action="append", type=_parse_scope, default=[],
                        help="Required with --pending-controller; repeat exact source:origin pairs (api or csv only).")
    parser.add_argument("--controller-received-before",
                        help="Include all eligible history through this receipt time, oldest first. Default origin local is refused.")
    parser.add_argument("--controller-max-admissions", type=int, default=None,
                        help="Controller-only maximum claims to attempt (1-10; default 10).")
    return parser


def controller_policy_from_args(args) -> AutomaticProcessingPolicy | None:
    controller_options = bool(args.controller_scope or args.controller_received_before is not None
                              or args.controller_max_admissions is not None)
    if not args.pending_controller:
        if controller_options:
            raise ValueError("Controller options require --pending-controller")
        return None
    if args.ticket_id is not None or args.force or args.limit is not None:
        raise ValueError("--pending-controller cannot be combined with --id, --limit, or --force")
    if args.controller_received_before is None:
        raise ValueError("--pending-controller requires --controller-received-before")
    try:
        cutoff = datetime.fromisoformat(args.controller_received_before)
    except ValueError:
        raise InvalidControllerCutoff("Controller cutoff must be ISO-8601 with a timezone") from None
    return AutomaticProcessingPolicy(scopes=frozenset(args.controller_scope),
                                     received_before=cutoff,
                                     max_admissions=(10 if args.controller_max_admissions is None
                                                     else args.controller_max_admissions))


def _controller_engine(url):
    # These limits belong only to connections opened for this one controller.
    return create_async_engine(url, hide_parameters=True, pool_timeout=5,
        connect_args={"timeout": 5, "command_timeout": 8, "server_settings": {
            "lock_timeout": CONTROLLER_LOCK_TIMEOUT, "statement_timeout": "5s"}})


async def _close_owned(close):
    async with asyncio.timeout(5):
        await close()


async def _controller_main(policy, classifier_factory):
    summary = None
    try:
        require_safe_provider_logging()
        # Settings validation can itself raise an exception with private inputs.
        from db.session import settings
        from repositories.triage_cache_repository import TriageCacheRepository
        from services.pending_processing_controller import PendingProcessingController

        async with AsyncExitStack() as stack:
            engine = _controller_engine(settings.database_url)
            stack.push_async_callback(_close_owned, engine.dispose)
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            pool = ConnectionPool.from_url(settings.redis_url, decode_responses=True, max_connections=1)
            stack.push_async_callback(_close_owned, pool.disconnect)
            client = Redis(connection_pool=pool)
            stack.push_async_callback(_close_owned, client.aclose)
            summary = await PendingProcessingController(sessions, TriageCacheRepository(client), policy,
                classifier_factory=classifier_factory).run()
    except UnsafeProviderLogging:
        print(UNSAFE_LOGGING_MESSAGE, file=sys.stderr)
        return 2
    except Exception:
        print("Controller stopped during setup or shutdown.")
        if summary is None:
            return 1
        summary.stopped = True
    print(summary.safe_text())
    return int(summary.stopped)


async def main(limit: int | None, ticket_id: str | None, force: bool, *, controller_policy=None,
               classifier_factory=None):
    if controller_policy is not None:
        if limit is not None or ticket_id is not None or force:
            raise ValueError("Controller mode cannot be combined with manual processing options")
        return await _controller_main(controller_policy, classifier_factory)

    from db.redis_client import redis_client
    from db.session import SessionLocal
    from repositories.analysis_repository import AnalysisRepository
    from repositories.ticket_repository import TicketRepository
    from repositories.triage_cache_repository import TriageCacheRepository
    from services.overview_service import OverviewService
    from services.processing_service import ProcessingService
    from services.triage_service import TriageService
    if limit is not None and limit < 1:
        raise ValueError("limit must be positive")
    async with SessionLocal() as session:
        repo = TicketRepository(session)
        if ticket_id:
            ticket = await repo.get_by_id(ticket_id)
            tickets = [ticket] if ticket else []
        else:
            tickets = await repo.list_all(limit=10_000, offset=0)
    cache = TriageCacheRepository(redis_client)
    processed = skipped = failed = 0
    async with TriageService.for_manual() as classifier:
        service = ProcessingService(SessionLocal, cache, classifier)
        for ticket in tickets:
            if limit is not None and processed + failed >= limit:
                break
            try:
                outcome = await service.process(ticket.id, force=force)
                if not outcome.processed:
                    skipped += 1
                    continue
                processed += 1
            except Exception as exc:
                failed += 1
                logger.error("Intentional analysis failed (%s)", type(exc).__name__)
            await asyncio.sleep(PACING_SECONDS)
    print(f"Analyzed: {processed}; reused: {skipped}; failed: {failed}")
    async with SessionLocal() as session:
        await OverviewService(TicketRepository(session), cache, redis_client, AnalysisRepository(session)).refresh_overview()


if __name__ == "__main__":
    parser = build_parser()
    args = parser.parse_args()
    try:
        policy = controller_policy_from_args(args)
    except InvalidControllerCutoff:
        parser.exit(2, "Invalid --controller-received-before. Supply an ISO-8601 timestamp with a timezone "
                       "that is representable in UTC and at or before now.\n")
    except ValueError as exc:
        parser.error(str(exc))
    try:
        raise SystemExit(asyncio.run(main(args.limit, args.ticket_id, args.force, controller_policy=policy)))
    except KeyboardInterrupt:
        raise SystemExit(130) from None
