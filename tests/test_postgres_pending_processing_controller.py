"""Isolated PostgreSQL coverage for Stage 3.5B automatic claim fencing."""
import asyncio
from datetime import datetime, timedelta, timezone
import os
import unittest
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

from sqlalchemy import event, func, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from dtos.analysis import ClassificationResult
from models.analysis import TicketAnalysis, TicketProcessing
from models.csv_import import CsvImport, CsvImportRow
from models.ingestion import TicketIngestion
from models.ticket import Ticket
from repositories.analysis_repository import AnalysisRepository
from repositories.ticket_repository import TicketRepository
from repositories.triage_cache_repository import TriageCacheRepository
from services.automatic_processing_policy import AutomaticProcessingPolicy
from services.csv_import_service import row_operation_key
from services.pending_processing_controller import PendingProcessingController
from services.processing_service import ProcessingLeaseLost, ProcessingService
from scripts.triage_all import _controller_engine
from services.triage_service import PRIMARY_MODEL
from tests.helpers import MemoryRedis
from tests.test_analysis import output
from tests.test_postgres_analysis import assert_isolated


TEST_URL = os.environ.get("RESOLVEIQ_TEST_DATABASE_URL")
RECEIVED = datetime(2026, 10, 20, 12, tzinfo=timezone.utc)
CUTOFF = datetime(2026, 11, 1, tzinfo=timezone.utc)


@unittest.skipUnless(TEST_URL, "Requires a newly created isolated PostgreSQL database")
class PostgresPendingProcessingControllerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        name = assert_isolated(TEST_URL)
        self.engine = create_async_engine(TEST_URL, hide_parameters=True,
            connect_args={"server_settings": {"application_name": "resolveiq_stage35b_tests"}})
        async with self.engine.begin() as connection:
            self.assertEqual(await connection.scalar(text("SELECT current_database()")), name)
            await connection.execute(text("TRUNCATE TABLE csv_import_rows, csv_imports, ticket_ingestion, ticket_analyses, ticket_processing, tickets"))
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.cache = TriageCacheRepository(MemoryRedis())
        self.policy = AutomaticProcessingPolicy(frozenset({("api", "client-a"), ("csv", "client-a")} ),
                                                CUTOFF, max_admissions=10)
        self.classifier = Mock(triage_with_metadata=AsyncMock(return_value=ClassificationResult(output(), PRIMARY_MODEL)))
        self.service = ProcessingService(self.sessions, self.cache, self.classifier)

    async def asyncTearDown(self):
        await self.engine.dispose()

    async def add(self, ticket_id, *, source="api", origin="client-a", received_at=RECEIVED,
                  status="pending", attempts=0, lease_expires_at=None, claim_token=None,
                  processing_created_at=RECEIVED, analysis=False, idempotency_key=None, session=None):
        if session is None:
            async with self.sessions() as owned_session:
                async with owned_session.begin():
                    await self.add(ticket_id, source=source, origin=origin, received_at=received_at,
                        status=status, attempts=attempts, lease_expires_at=lease_expires_at,
                        claim_token=claim_token, processing_created_at=processing_created_at,
                        analysis=analysis, idempotency_key=idempotency_key, session=owned_session)
            return
        session.add(Ticket(id=ticket_id, subject="Subject", body="Body", from_name="Sender",
            from_email="sender@example.com", created_at=RECEIVED))
        # The compact ORM models intentionally have no relationships; flush the
        # parent before adding independent FK rows.
        await session.flush()
        if source is not None:
            session.add(TicketIngestion(ticket_id=ticket_id, source=source, origin=origin,
                idempotency_key=idempotency_key or "key-" + ticket_id, payload_hash="a" * 64, received_at=received_at))
        values = dict(ticket_id=ticket_id, status=status, attempt_count=attempts,
            created_at=processing_created_at, updated_at=processing_created_at)
        if status == "processing":
            values.update(claim_token=claim_token or uuid4(), lease_expires_at=lease_expires_at)
        session.add(TicketProcessing(**values))
        if analysis:
            session.add(TicketAnalysis(ticket_id=ticket_id, **output().model_dump(),
                model_identifier=PRIMARY_MODEL, input_hash="a" * 64, pipeline_version="b" * 64,
                analysis_token=uuid4()))

    async def add_csv_import(self, session, origin, *, status="completed", total_rows=1):
        import_id = uuid4().hex
        parent = CsvImport(id=import_id, origin=origin, operation_key=import_id,
                           content_fingerprint="a" * 64, filename="synthetic.csv",
                           status=status, total_rows=total_rows)
        if status == "processing":
            parent.claim_token = uuid4()
            parent.lease_expires_at = func.now() + timedelta(minutes=1)
        session.add(parent)
        await session.flush()
        return import_id

    async def add_accepted_csv_row(self, session, ticket_id, import_id, origin, **processing):
        await self.add(ticket_id, source="csv", origin=origin, session=session,
                       idempotency_key=row_operation_key(import_id, 1), **processing)
        await session.flush()
        session.add(CsvImportRow(import_id=import_id, row_number=1, row_fingerprint="a" * 64,
                                 outcome="accepted", ticket_id=ticket_id))

    async def candidates(self):
        async with self.sessions() as session:
            return await TicketRepository(session).discover_automatic_processing_ids(self.policy)

    async def state(self, ticket_id):
        async with self.sessions() as session:
            return await session.get(TicketProcessing, ticket_id)

    async def test_selection_filters_scope_cutoff_legacy_terminal_and_analysis_rows(self):
        self.policy = AutomaticProcessingPolicy(frozenset({("api", "client-a"), ("csv", "client-b")}), CUTOFF)
        async with self.sessions() as session:
            async with session.begin():
                await self.add("ticket_001", processing_created_at=RECEIVED - timedelta(seconds=2), session=session)
                at_cutoff = await self.add_csv_import(session, "client-b")
                await self.add_accepted_csv_row(session, "ticket_002", at_cutoff, "client-b", received_at=CUTOFF)
                older = await self.add_csv_import(session, "client-b")
                await self.add_accepted_csv_row(session, "older_csv", older, "client-b",
                                                received_at=RECEIVED - timedelta(days=90))
                out_of_scope = await self.add_csv_import(session, "client-a")
                await self.add_accepted_csv_row(session, "ticket_010", out_of_scope, "client-a")
                await self.add("ticket_003", origin="client-b", session=session)
                await self.add("ticket_004", source="website", session=session)
                await self.add("ticket_005", received_at=CUTOFF + timedelta(microseconds=1), session=session)
                await self.add("ticket_006", source=None, session=session)
                await self.add("ticket_007", status="failed", session=session)
                await self.add("ticket_008", status="completed", session=session)
                await self.add("ticket_009", analysis=True, session=session)
        self.assertEqual(await self.candidates(), ["older_csv", "ticket_001", "ticket_002"])

    async def test_csv_discovery_and_claim_require_same_origin_accepted_receipt(self):
        async with self.sessions.begin() as session:
            unfinished = await self.add_csv_import(session, "client-a", status="processing", total_rows=2)
            await self.add_accepted_csv_row(session, "unfinished", unfinished, "client-a")
            mixed = await self.add_csv_import(session, "client-a", status="completed_with_errors", total_rows=2)
            await self.add_accepted_csv_row(session, "mixed", mixed, "client-a")
            # A rejected receipt cannot reference a ticket under the CHECK constraint.
            session.add(CsvImportRow(import_id=mixed, row_number=2, row_fingerprint="b" * 64,
                                     outcome="rejected", error_code="invalid_row"))
            await self.add("rejected_row_key", source="csv", session=session,
                           idempotency_key=row_operation_key(mixed, 2))
            await self.add("no_receipt", source="csv", session=session)
            foreign = await self.add_csv_import(session, "client-b")
            await self.add_accepted_csv_row(session, "wrong_origin", foreign, "client-a")
            formerly_owned = await self.add_csv_import(session, "client-a")
            await self.add_accepted_csv_row(session, "stale_candidate", formerly_owned, "client-a")

        self.assertEqual(await self.candidates(), ["mixed", "stale_candidate", "unfinished"])
        # Model a bad association arriving after discovery to exercise the claim-time check.
        async with self.sessions.begin() as session:
            await session.execute(update(CsvImport).where(CsvImport.id == formerly_owned).values(origin="client-b"))

        async with self.sessions.begin() as session:
            repo = AnalysisRepository(session)
            for ticket_id in ("no_receipt", "rejected_row_key", "wrong_origin", "stale_candidate"):
                with self.subTest(ticket_id=ticket_id):
                    self.assertFalse(await repo.claim(ticket_id, uuid4(), 180, automatic_policy=self.policy))
                    state = await session.get(TicketProcessing, ticket_id)
                    self.assertEqual((state.status, state.attempt_count, state.claim_token), ("pending", 0, None))
            for ticket_id in ("mixed", "unfinished"):
                with self.subTest(ticket_id=ticket_id):
                    self.assertTrue(await repo.claim(ticket_id, uuid4(), 180, automatic_policy=self.policy))
        self.assertEqual(await self.candidates(), [])

    async def test_manual_processing_can_process_receipt_free_csv(self):
        key = "manual_csv"
        await self.add(key, source="csv")
        self.assertEqual(await self.candidates(), [])
        self.assertTrue((await self.service.process(key)).processed)
        self.assertFalse((await self.service.process(key)).processed)
        self.classifier.triage_with_metadata.assert_awaited_once()
        state = await self.state(key)
        self.assertEqual((state.status, state.attempt_count, state.claim_token), ("completed", 1, None))

    async def test_manual_reuses_controller_winner_then_refreshes_stale_and_forced(self):
        key = "race"
        await self.add(key)
        at_boundary, release = asyncio.Event(), asyncio.Event()
        original = AnalysisRepository.lock_processing
        async def gate(repo, ticket_id):
            if asyncio.current_task() is manual and not at_boundary.is_set():
                self.assertEqual(await repo.session.scalar(text("SHOW transaction_isolation")), "read committed")
                at_boundary.set()
                await release.wait()
            await original(repo, ticket_id)

        async def metadata():
            async with self.sessions() as session:
                return (await session.execute(select(TicketAnalysis.analysis_token, TicketAnalysis.analyzed_at,
                    TicketAnalysis.input_hash, TicketAnalysis.pipeline_version, TicketAnalysis.model_identifier)
                    .where(TicketAnalysis.ticket_id == key))).one()

        async with asyncio.timeout(30):
            with patch.object(AnalysisRepository, "lock_processing", gate):
                manual = asyncio.create_task(self.service.process(key))
                try:
                    await at_boundary.wait()
                    await self.service.process(key, automatic_policy=self.policy)
                    winner = await metadata()
                finally:
                    release.set()
                    reused = await manual
        self.assertFalse(reused.processed)
        self.assertEqual(await metadata(), winner)
        self.classifier.triage_with_metadata.assert_awaited_once()
        self.assertEqual((await self.state(key)).attempt_count, 1)
        async with self.sessions.begin() as session:
            await session.execute(update(TicketAnalysis).where(TicketAnalysis.ticket_id == key)
                                  .values(pipeline_version="old-version"))
        self.assertTrue((await self.service.process(key)).processed)
        self.assertTrue((await self.service.process(key, force=True)).processed)
        self.assertEqual(self.classifier.triage_with_metadata.await_count, 3)

    async def test_controller_lock_wait_times_out_before_inference(self):
        key = "locked"
        await self.add(key)
        with patch("scripts.triage_all.CONTROLLER_LOCK_TIMEOUT", "100ms"):
            engine = _controller_engine(TEST_URL)
        self.addAsyncCleanup(engine.dispose)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with sessions() as check:
            self.assertEqual(await check.scalar(text("SELECT current_database()")), assert_isolated(TEST_URL))
            self.assertEqual(await check.scalar(text("SHOW statement_timeout")), "5s")
        async with self.sessions.begin() as holder:
            await AnalysisRepository(holder).lock_processing(key)
            service = ProcessingService(sessions, self.cache, self.classifier)
            async with asyncio.timeout(10):
                with self.assertRaises(DBAPIError) as error:
                    await service.process(key, automatic_policy=self.policy)
            self.assertEqual(error.exception.orig.sqlstate, "55P03")
        self.classifier.triage_with_metadata.assert_not_awaited()
        self.assertEqual((await self.state(key)).attempt_count, 0)

    async def test_lease_starts_after_lock_release(self):
        key = "delayed"
        await self.add(key)
        pid_ready = asyncio.get_running_loop().create_future()
        async def claim():
            async with self.sessions.begin() as session:
                pid_ready.set_result(await session.scalar(text("SELECT pg_backend_pid()")))
                return await AnalysisRepository(session).claim(key, uuid4(), 10, automatic_policy=self.policy)
        async with asyncio.timeout(20):
            async with asyncio.TaskGroup() as group:
                async with self.sessions.begin() as holder:
                    await AnalysisRepository(holder).lock_processing(key)
                    worker = group.create_task(claim())
                    pid = await pid_ready
                    while not await holder.scalar(text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:pid))"), {"pid": pid}):
                        pass  # Each query yields; release only after a real lock wait.
                    release_time = await holder.scalar(select(func.clock_timestamp()))
            self.assertTrue(worker.result())
        self.assertGreaterEqual((await self.state(key)).lease_expires_at, release_time + timedelta(seconds=10))

    async def test_insufficient_committed_lease_stops_and_records_failure(self):
        key = "short"
        await self.add(key)
        with patch("services.processing_service.PROCESSING_LEASE_SECONDS", 10):
            with self.assertRaises(ProcessingLeaseLost):
                await self.service.process(key, automatic_policy=self.policy)
        state = await self.state(key)
        self.assertEqual((state.status, state.last_error_code), ("failed", "lease_check_failed"))
        self.classifier.triage_with_metadata.assert_not_awaited()

    async def test_cancellation_cannot_fail_expired_or_successor_claim(self):
        key = "cancel"
        await self.add(key)
        entered = asyncio.Event()
        async def classify(*args):
            entered.set()
            await asyncio.Future()
        self.classifier.triage_with_metadata.side_effect = classify
        task = asyncio.create_task(self.service.process(key, automatic_policy=self.policy))
        successor = uuid4()
        try:
            await asyncio.wait_for(entered.wait(), 15)
            old = (await self.state(key)).claim_token
            async with self.sessions.begin() as session:
                await session.execute(update(TicketProcessing).where(TicketProcessing.ticket_id == key)
                    .values(lease_expires_at=func.clock_timestamp() - timedelta(seconds=1)))
                repo = AnalysisRepository(session)
                self.assertFalse(await repo.fail(key, old, "provider_failed"))
                self.assertTrue(await repo.claim(key, successor, 180, automatic_policy=self.policy))
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual((await self.state(key)).claim_token, successor)

    async def test_atomic_claim_rechecks_state_scope_cutoff_and_attempt_budget(self):
        await self.add("ticket_011")
        self.assertEqual(await self.candidates(), ["ticket_011"])
        # Selection ownership does not exist: a state transition before claim
        # makes the later UPDATE a safe no-op.
        async with self.sessions() as session:
            async with session.begin():
                await session.execute(update(TicketProcessing).where(
                    TicketProcessing.ticket_id == "ticket_011").values(status="failed"))
        async with self.sessions() as session:
            async with session.begin():
                self.assertFalse(await AnalysisRepository(session).claim("ticket_011", uuid4(), 180,
                    automatic_policy=self.policy))

        await self.add("ticket_012", attempts=2)
        await self.add("ticket_013", origin="client-b")
        await self.add("ticket_014", received_at=CUTOFF + timedelta(seconds=1))
        async with self.sessions() as session:
            async with session.begin():
                self.assertFalse(await AnalysisRepository(session).claim("ticket_012", uuid4(), 180,
                    automatic_policy=self.policy))
                self.assertFalse(await AnalysisRepository(session).claim("ticket_013", uuid4(), 180,
                    automatic_policy=self.policy))
                self.assertFalse(await AnalysisRepository(session).claim("ticket_014", uuid4(), 180,
                    automatic_policy=self.policy))

    async def test_concurrent_claims_admit_one_and_expired_recovery_is_bounded(self):
        await self.add("ticket_021")
        async def claim():
            async with self.sessions() as session:
                async with session.begin():
                    return await AnalysisRepository(session).claim("ticket_021", uuid4(), 180,
                        automatic_policy=self.policy)
        self.assertEqual(sorted(await asyncio.gather(claim(), claim())), [False, True])
        self.assertEqual((await self.state("ticket_021")).attempt_count, 1)

        async with self.sessions.begin() as session:
            import_id = await self.add_csv_import(session, "client-a")
            await self.add_accepted_csv_row(session, "ticket_022", import_id, "client-a",
                                           status="processing", attempts=1,
                                           lease_expires_at=func.now() + timedelta(days=1))
        async with self.sessions() as session:
            async with session.begin():
                self.assertFalse(await AnalysisRepository(session).claim("ticket_022", uuid4(), 180,
                    automatic_policy=self.policy))
                await session.execute(update(TicketProcessing).where(TicketProcessing.ticket_id == "ticket_022").values(
                    lease_expires_at=func.now() - timedelta(seconds=1)))
        async with self.sessions() as session:
            async with session.begin():
                self.assertTrue(await AnalysisRepository(session).claim("ticket_022", uuid4(), 180,
                    automatic_policy=self.policy))
        async with self.sessions() as session:
            async with session.begin():
                await session.execute(update(TicketProcessing).where(TicketProcessing.ticket_id == "ticket_022").values(
                    lease_expires_at=func.now() - timedelta(seconds=1)))
                self.assertFalse(await AnalysisRepository(session).claim("ticket_022", uuid4(), 180,
                    automatic_policy=self.policy))

    async def test_fenced_completion_preserves_existing_analysis_and_no_transaction_spans_inference(self):
        await self.add("ticket_031")
        old_token = uuid4()
        async with self.sessions() as session:
            async with session.begin():
                self.assertTrue(await AnalysisRepository(session).claim("ticket_031", old_token, 180,
                    automatic_policy=self.policy))
        async with self.sessions() as session:
            async with session.begin():
                await session.execute(update(TicketProcessing).where(TicketProcessing.ticket_id == "ticket_031").values(
                    lease_expires_at=func.now() - timedelta(seconds=1)))

        class Classifier:
            async def triage_with_metadata(inner, subject, body):
                async with self.sessions() as check:
                    active = await check.scalar(text("SELECT count(*) FROM pg_stat_activity WHERE "
                        "datname=current_database() AND application_name='resolveiq_stage35b_tests' "
                        "AND state='idle in transaction'"))
                self.assertEqual(active, 0)
                return ClassificationResult(output(), PRIMARY_MODEL)
            async def aclose(inner):
                return None

        service = ProcessingService(self.sessions, self.cache, Classifier(), model_timeout_seconds=110)
        await service.process("ticket_031", automatic_policy=self.policy)
        async with self.sessions() as session:
            async with session.begin():
                self.assertFalse(await AnalysisRepository(session).complete("ticket_031", old_token, output(),
                    PRIMARY_MODEL, "a" * 64, "b" * 64))
        self.assertEqual((await self.state("ticket_031")).status, "completed")

    async def test_controller_failure_is_durable_and_is_not_selected_for_automatic_retry(self):
        await self.add("ticket_041")
        class FailingClassifier:
            async def triage_with_metadata(self, subject, body):
                raise RuntimeError("private provider detail")
            async def aclose(self):
                return None
        first = await PendingProcessingController(self.sessions, self.cache, self.policy,
            classifier_factory=lambda _: FailingClassifier()).run()
        self.assertEqual((first.admitted, first.failed), (1, 1))
        self.assertEqual((await self.state("ticket_041")).status, "failed")
        second = await PendingProcessingController(self.sessions, self.cache, self.policy,
            classifier_factory=lambda _: FailingClassifier()).run()
        self.assertEqual((second.selected, second.admitted), (0, 0))

    async def test_failure_recording_rollback_stops_further_admissions(self):
        await self.add("a")
        await self.add("b")
        original = AnalysisRepository.fail
        async def rollback(repo, *args):
            self.assertTrue(await original(repo, *args))
            raise RuntimeError("synthetic failure before commit")
        self.classifier.triage_with_metadata.side_effect = ValueError("synthetic provider failure")
        self.classifier.aclose = AsyncMock()
        with patch.object(AnalysisRepository, "fail", rollback):
            summary = await PendingProcessingController(self.sessions, self.cache, self.policy,
                classifier_factory=lambda _: self.classifier).run()
        self.assertTrue(summary.stopped)
        self.assertEqual((summary.admitted, summary.failed), (1, 1))
        self.assertEqual((await self.state("a")).status, "processing")
        self.assertEqual((await self.state("b")).attempt_count, 0)

    async def test_lost_ack_after_real_claim_commit_leaves_expiry_recovery(self):
        await self.add("a")
        await self.add("b")
        maker = sessionmaker()
        sessions = async_sessionmaker(self.engine, sync_session_class=maker, expire_on_commit=False)
        def lose_ack(_):
            raise RuntimeError("synthetic lost acknowledgement")
        event.listen(maker, "after_commit", lose_ack)
        self.addCleanup(event.remove, maker, "after_commit", lose_ack)
        self.classifier.aclose = AsyncMock()
        summary = await PendingProcessingController(sessions, self.cache, self.policy,
            classifier_factory=lambda _: self.classifier).run()
        self.assertTrue(summary.stopped)
        self.assertEqual(summary.admitted, 1)
        self.classifier.triage_with_metadata.assert_not_awaited()
        state = await self.state("a")
        self.assertEqual((state.status, state.attempt_count), ("processing", 1))
        self.assertIsNotNone(state.claim_token)
        self.assertEqual((await self.state("b")).attempt_count, 0)
        async with self.sessions.begin() as session:
            await session.execute(update(TicketProcessing).where(TicketProcessing.ticket_id == "a")
                .values(lease_expires_at=func.clock_timestamp() - timedelta(seconds=1)))
        self.assertTrue((await self.service.process("a", automatic_policy=self.policy)).processed)
