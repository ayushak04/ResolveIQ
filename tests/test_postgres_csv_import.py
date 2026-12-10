"""Actual PostgreSQL locks, receipts and rollback. Guarded isolation only."""
import asyncio
from datetime import timedelta
import os
import unittest
from unittest.mock import AsyncMock, Mock, patch

from sqlalchemy import event, func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.intake_security import APIIntegration
from models.csv_import import CsvImport, CsvImportRow
from models.ticket import Ticket
from models.ingestion import TicketIngestion
from models.analysis import TicketProcessing, TicketAnalysis
from repositories.csv_import_repository import CsvImportRepository
from services.csv_import_service import (CsvImportService, ImportNotFound, ImportConflict,
    ImportBusy, ImportClaimLost, row_operation_key)
from services.ingestion_service import IngestionService, IdempotencyConflict, ExternalIdConflict
from tests.test_csv_import import registration, identity, problem
from tests.test_ingestion import intake, context
from tests.test_postgres_analysis import assert_isolated

TEST_URL = os.environ.get("RESOLVEIQ_TEST_DATABASE_URL")
A, B = APIIntegration("integration-a"), APIIntegration("integration-b")


@unittest.skipUnless(TEST_URL, "Requires fresh isolated PostgreSQL; never use working data")
class PostgresCsvImportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        name = assert_isolated(TEST_URL)
        self.engine = create_async_engine(TEST_URL, poolclass=NullPool, hide_parameters=True)
        async with self.engine.begin() as connection:
            self.assertEqual(await connection.scalar(text("SELECT current_database()")), name)
            await connection.execute(text("TRUNCATE csv_import_rows, csv_imports, ticket_ingestion, ticket_analyses, ticket_processing, tickets"))
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.service = CsvImportService(self.sessions)
        self.guards = [
            patch("services.triage_service.ChatGroq", side_effect=AssertionError("No provider")),
            patch("services.processing_service.ProcessingService.process", new_callable=AsyncMock,
                side_effect=AssertionError("No analysis")),
            patch("db.redis_client.redis_client.execute_command", new_callable=AsyncMock,
                side_effect=AssertionError("No Redis")),
        ]
        self.forbidden = [guard.start() for guard in self.guards]

    async def asyncTearDown(self):
        for mock in self.forbidden:
            mock.assert_not_called()
        for guard in reversed(self.guards):
            guard.stop()
        await self.engine.dispose()

    async def counts(self):
        async with self.sessions() as session:
            return tuple([await session.scalar(select(func.count()).select_from(model))
                for model in (CsvImport, CsvImportRow, Ticket, TicketIngestion, TicketProcessing, TicketAnalysis)])

    async def claimed(self, **changes):
        result = await self.service.register(A, registration(**changes))
        return result.record.import_id, await self.service.claim(A, result.record.import_id)

    async def expire(self, import_id):
        async with self.sessions() as session:
            async with session.begin():
                await session.execute(update(CsvImport).where(CsvImport.id == import_id)
                    .values(lease_expires_at=func.clock_timestamp() - timedelta(seconds=1)))

    async def test_registration_replay_and_content_conflict(self):
        one = await self.service.register(A, registration())
        replay = await self.service.register(A, registration(filename="different.csv"))
        self.assertFalse(one.replayed); self.assertTrue(replay.replayed)
        self.assertEqual(one.record.import_id, replay.record.import_id)
        self.assertEqual(replay.record.filename, "requests.csv")
        self.assertEqual(one.record.status, "registered")
        self.assertIsNone(one.record.total_rows); self.assertIsNone(one.record.unfinished)
        with self.assertRaises(ImportConflict):
            await self.service.register(A, registration(content_fingerprint="c" * 64))
        self.assertEqual(await self.counts(), (1,0,0,0,0,0))

    async def test_independent_equal_files_and_owner_scoped_operations(self):
        records = [await self.service.register(owner, registration(operation_key=key))
            for owner, key in ((A,"one"), (A,"two"), (B,"one"))]
        self.assertEqual(len({r.record.import_id for r in records}), 3)
        self.assertEqual(await self.counts(), (3,0,0,0,0,0))

    async def test_concurrent_registration_has_one_winner_and_one_replay(self):
        original = CsvImportRepository.by_operation
        gate = asyncio.Event()
        arrivals = 0
        async def synchronized(repo, *args):
            nonlocal arrivals
            found = await original(repo, *args)
            if found is None and arrivals < 2:
                arrivals += 1
                if arrivals == 2: gate.set()
                await asyncio.wait_for(gate.wait(), 10)
            return found
        with patch.object(CsvImportRepository, "by_operation", new=synchronized):
            results = await asyncio.gather(self.service.register(A, registration()),
                self.service.register(A, registration()))
        self.assertEqual(len({r.record.import_id for r in results}), 1)
        self.assertEqual(sum(r.replayed for r in results), 1)
        self.assertEqual(await self.counts(), (1,0,0,0,0,0))

    async def test_registration_id_collision_is_bounded_and_retried(self):
        fixed = CsvImportService(self.sessions, id_factory=lambda:"a" * 32)
        first = await fixed.register(A, registration())
        with self.assertRaises(ImportConflict):
            await fixed.register(A, registration(operation_key="other"))
        factory = Mock(side_effect=[first.record.import_id, "b" * 32])
        second = await CsvImportService(self.sessions, id_factory=factory).register(A, registration(operation_key="other"))
        self.assertEqual(second.record.import_id, "b" * 32)
        self.assertEqual(factory.call_count, 2)

    async def test_every_lookup_and_mutation_is_owner_scoped(self):
        import_id, claim = await self.claimed()
        operations = [
            lambda: self.service.get_owned(B, import_id),
            lambda: self.service.claim(B, import_id),
            lambda: self.service.renew(B, claim),
            lambda: self.service.set_total_rows(B, claim, 0),
            lambda: self.service.record_ticket(B, claim, identity(), intake()),
            lambda: self.service.record_problem(B, claim, problem()),
            lambda: self.service.get_row(B, import_id, 1),
            lambda: self.service.finalize(B, claim),
            lambda: self.service.fail(B, claim),
        ]
        for operation in operations:
            with self.assertRaises(ImportNotFound): await operation()
        self.assertEqual((await self.service.get_owned(A, import_id)).status, "processing")
        self.assertEqual(await self.counts(), (1,0,0,0,0,0))

    async def test_concurrent_claims_serialize_and_only_one_is_active(self):
        import_id = (await self.service.register(A, registration())).record.import_id
        results = await asyncio.gather(self.service.claim(A, import_id),
            self.service.claim(A, import_id), return_exceptions=True)
        self.assertEqual(sum(isinstance(r, ImportBusy) for r in results), 1)
        self.assertEqual(sum(not isinstance(r, Exception) for r in results), 1)

    async def test_lease_expiration_recovery_and_stale_writer_fencing(self):
        import_id, old = await self.claimed()
        with self.assertRaises(ImportBusy): await self.service.claim(A, import_id)
        renewed = await self.service.renew(A, old)
        self.assertEqual(old.token, renewed.token)
        await self.expire(import_id)
        with self.assertRaises(ImportClaimLost): await self.service.record_ticket(A, old, identity(), intake())
        current = await self.service.claim(A, import_id)
        self.assertTrue(current.recovered); self.assertNotEqual(current.token, old.token)
        with self.assertRaises(ImportClaimLost): await self.service.record_problem(A, old, problem())
        receipt = await self.service.record_ticket(A, current, identity(), intake())
        self.assertEqual(receipt.outcome, "accepted")

    async def test_atomic_ticket_receipt_and_no_analysis(self):
        import_id, claim = await self.claimed()
        receipt = await self.service.record_ticket(A, claim, identity(), intake())
        self.assertEqual(await self.counts(), (1,1,1,1,1,0))
        async with self.sessions() as session:
            provenance = await session.get(TicketIngestion, receipt.ticket_id)
            state = await session.get(TicketProcessing, receipt.ticket_id)
            self.assertEqual((provenance.source, provenance.origin, provenance.idempotency_key),
                ("csv", A.origin, row_operation_key(import_id,1)))
            self.assertEqual((state.status, state.attempt_count), ("pending",0))
        self.assertEqual((await self.service.get_row(A, import_id,1)).ticket_id, receipt.ticket_id)

    async def test_same_row_replay_and_conflicting_input_cannot_duplicate(self):
        _, claim = await self.claimed()
        first = await self.service.record_ticket(A, claim, identity(), intake())
        second = await self.service.record_ticket(A, claim, identity(), intake())
        self.assertEqual(first.ticket_id, second.ticket_id); self.assertTrue(second.replayed)
        with self.assertRaises(ImportConflict):
            await self.service.record_ticket(A, claim, identity(row_fingerprint="c"*64), intake())
        with self.assertRaises(IdempotencyConflict):
            await self.service.record_ticket(A, claim, identity(), intake(body="Changed canonical input"))
        self.assertEqual(await self.counts(), (1,1,1,1,1,0))

    async def test_concurrent_identical_row_calls_create_one_ticket(self):
        _, claim = await self.claimed()
        results = await asyncio.gather(self.service.record_ticket(A, claim, identity(), intake()),
            self.service.record_ticket(A, claim, identity(), intake()))
        self.assertEqual(len({r.ticket_id for r in results}), 1)
        self.assertEqual(sum(r.replayed for r in results), 1)
        self.assertEqual(await self.counts(), (1,1,1,1,1,0))

    async def test_interruption_preserves_progress_and_can_resume(self):
        import_id, claim = await self.claimed()
        first = await self.service.record_ticket(A, claim, identity(), intake())
        await self.service.set_total_rows(A, claim, 2)
        failed = await self.service.fail(A, claim)
        self.assertEqual((failed.status,failed.accepted,failed.unfinished), ("failed",1,1))
        current = await CsvImportService(self.sessions).claim(A, import_id)
        replay = await self.service.record_ticket(A, current, identity(), intake())
        self.assertEqual(replay.ticket_id, first.ticket_id)
        await self.service.record_problem(A, current, problem(2))
        done = await self.service.finalize(A, current)
        self.assertEqual((done.status,done.accepted,done.rejected,done.unfinished),
            ("completed_with_errors",1,1,0))

    async def test_failed_row_can_retry_but_does_not_count_as_finished(self):
        import_id, claim = await self.claimed()
        await self.service.set_total_rows(A, claim, 1)
        await self.service.record_problem(A, claim, problem(outcome="failed", error_code="storage_failed"))
        view = await self.service.get_owned(A, import_id)
        self.assertEqual((view.failed,view.unfinished), (1,1))
        with self.assertRaises(ImportConflict): await self.service.finalize(A, claim)
        receipt = await self.service.record_ticket(A, claim, identity(), intake())
        self.assertFalse(receipt.replayed)
        self.assertEqual((await self.service.finalize(A, claim)).status, "completed")
        self.assertEqual(await self.counts(), (1,1,1,1,1,0))

    async def test_rejected_rows_terminal_and_problems_replay_safely(self):
        _, claim = await self.claimed()
        self.assertFalse((await self.service.record_problem(A, claim, problem())).replayed)
        self.assertTrue((await self.service.record_problem(A, claim, problem())).replayed)
        with self.assertRaises(ImportConflict): await self.service.record_ticket(A, claim, identity(), intake())
        with self.assertRaises(ImportConflict):
            await self.service.record_problem(A, claim, problem(error_code="missing_required"))
        self.assertEqual(await self.counts(), (1,1,0,0,0,0))

    async def test_eof_gaps_and_total_bounds_prevent_false_completion(self):
        _, claim = await self.claimed()
        with self.assertRaises(ImportConflict): await self.service.finalize(A, claim)
        await self.service.record_problem(A, claim, problem(2))
        with self.assertRaises(ImportConflict): await self.service.set_total_rows(A, claim, 1)
        await self.service.set_total_rows(A, claim, 2)
        with self.assertRaises(ImportConflict): await self.service.finalize(A, claim)
        with self.assertRaises(ImportConflict): await self.service.record_problem(A, claim, problem(3))
        with self.assertRaises(ImportConflict): await self.service.set_total_rows(A, claim, 3)
        await self.service.record_problem(A, claim, problem(1))
        self.assertEqual((await self.service.finalize(A, claim)).status, "completed_with_errors")

    async def test_empty_import_completion_is_explicit_and_terminal(self):
        import_id, claim = await self.claimed()
        await self.service.set_total_rows(A, claim, 0)
        done = await self.service.finalize(A, claim)
        self.assertEqual((done.status,done.total_rows,done.unfinished), ("completed",0,0))
        self.assertEqual(await self.service.finalize(A, claim), done)
        with self.assertRaises(ImportConflict): await self.service.claim(A, import_id)
        with self.assertRaises(ImportClaimLost): await self.service.record_problem(A, claim, problem())

    async def test_completion_does_not_complete_ticket_ai_state(self):
        _, claim = await self.claimed()
        receipt = await self.service.record_ticket(A, claim, identity(), intake())
        await self.service.set_total_rows(A, claim,1)
        await self.service.finalize(A, claim)
        async with self.sessions() as session:
            self.assertEqual((await session.get(TicketProcessing, receipt.ticket_id)).status,"pending")
        self.assertEqual(await self.counts(), (1,1,1,1,1,0))

    async def test_receipt_failure_rolls_back_already_staged_ticket(self):
        _, claim = await self.claimed()
        async with self.sessions() as session: sync_class = type(session.sync_session)
        def abort_receipt(session, *args):
            if any(isinstance(item, CsvImportRow) for item in session.new):
                raise RuntimeError("Synthetic receipt failure")
        event.listen(sync_class, "before_flush", abort_receipt)
        try:
            with self.assertRaises(RuntimeError):
                await self.service.record_ticket(A, claim, identity(), intake())
        finally: event.remove(sync_class, "before_flush", abort_receipt)
        self.assertEqual(await self.counts(), (1,0,0,0,0,0))
        self.assertFalse((await self.service.record_ticket(A, claim, identity(), intake())).replayed)

    async def test_outer_commit_failure_rolls_back_receipt_and_ticket(self):
        _, claim = await self.claimed()
        async with self.sessions() as session: sync_class = type(session.sync_session)
        def abort_commit(session):
            if not session.in_nested_transaction():
                session.flush()
                raise RuntimeError("Synthetic outer commit failure")
        event.listen(sync_class, "before_commit", abort_commit)
        try:
            with self.assertRaises(RuntimeError): await self.service.record_ticket(A, claim, identity(), intake())
        finally: event.remove(sync_class, "before_commit", abort_commit)
        self.assertEqual(await self.counts(), (1,0,0,0,0,0))

    async def test_unique_ticket_association_and_receipt_constraints(self):
        import_id, claim = await self.claimed()
        receipt = await self.service.record_ticket(A, claim, identity(), intake())
        for changes in ({"row_number":2,"ticket_id":receipt.ticket_id,"outcome":"accepted","error_code":None},
                        {"row_number":1,"ticket_id":None,"outcome":"failed","error_code":"interrupted"},
                        {"row_number":2,"ticket_id":None,"outcome":"accepted","error_code":None},
                        {"row_number":2,"ticket_id":None,"outcome":"failed","error_code":"private error text"}):
            with self.subTest(changes=changes):
                with self.assertRaises(IntegrityError):
                    async with self.sessions() as session:
                        async with session.begin():
                            session.add(CsvImportRow(import_id=import_id,row_fingerprint="b"*64,
                                error_fields=[],**changes))
        self.assertEqual(await self.counts(), (1,1,1,1,1,0))

    async def test_existing_external_namespace_conflict_is_not_silently_linked(self):
        _, first = await self.claimed()
        await self.service.record_ticket(A, first, identity(), intake(external_id="upstream"))
        _, second = await self.claimed(operation_key="second")
        with self.assertRaises(ExternalIdConflict):
            await self.service.record_ticket(A, second, identity(), intake(external_id="upstream"))
        self.assertEqual(await self.counts(), (2,1,1,1,1,0))

    async def test_rest_namespace_and_ticket_id_collision_remain_compatible(self):
        import_id, claim = await self.claimed()
        key = row_operation_key(import_id,1)
        rest = await IngestionService(self.sessions,id_factory=lambda:"a"*20).ingest(
            intake(),context(origin=A.origin,idempotency_key=key))
        factory = Mock(side_effect=[rest.ticket_id,"b"*20])
        csv = CsvImportService(self.sessions,ingestion=IngestionService(self.sessions,id_factory=factory))
        receipt = await csv.record_ticket(A,claim,identity(),intake())
        self.assertEqual(receipt.ticket_id,"b"*20)
        self.assertEqual(await self.counts(), (1,1,2,2,2,0))

    async def test_caller_owned_ingestion_requires_transaction_and_can_roll_back(self):
        service = IngestionService(self.sessions)
        async with self.sessions() as session:
            with self.assertRaises(ValueError): await service.ingest_in_transaction(session,intake(),context())
            with self.assertRaises(RuntimeError):
                async with session.begin():
                    await service.ingest_in_transaction(session,intake(),context())
                    raise RuntimeError("Caller abandons transaction")
        self.assertEqual(await self.counts(), (0,0,0,0,0,0))

    async def test_concurrent_registration_changed_fingerprint_is_conflict(self):
        original = CsvImportRepository.by_operation
        gate = asyncio.Event()
        arrivals = 0
        async def synchronized(repo, *args):
            nonlocal arrivals
            found = await original(repo, *args)
            if found is None and arrivals < 2:
                arrivals += 1
                if arrivals == 2: gate.set()
                await asyncio.wait_for(gate.wait(),10)
            return found
        with patch.object(CsvImportRepository,"by_operation",new=synchronized):
            results = await asyncio.gather(self.service.register(A,registration()),
                self.service.register(A,registration(content_fingerprint="c"*64)),return_exceptions=True)
        self.assertEqual(sum(isinstance(r,ImportConflict) for r in results),1)
        self.assertEqual(await self.counts(),(1,0,0,0,0,0))

    async def test_expiry_during_ticket_work_rolls_back_all_row_changes(self):
        import_id, claim = await self.claimed()
        original = self.service.ingestion.ingest_in_transaction
        async def expire_inside(session,*args):
            result = await original(session,*args)
            expired = await session.scalar(select(func.clock_timestamp())) - timedelta(seconds=1)
            await session.execute(update(CsvImport).where(CsvImport.id==import_id).values(lease_expires_at=expired))
            return result
        with patch.object(self.service.ingestion,"ingest_in_transaction",new=expire_inside):
            with self.assertRaises(ImportClaimLost):
                await self.service.record_ticket(A,claim,identity(),intake())
        self.assertEqual(await self.counts(),(1,0,0,0,0,0))

    async def test_an_accepted_receipt_cannot_be_rebound_to_another_ticket(self):
        import_id, claim = await self.claimed()
        first = await self.service.record_ticket(A,claim,identity(),intake())
        from dtos.ingestion import IngestionResult
        with patch.object(self.service.ingestion,"ingest_in_transaction",new_callable=AsyncMock,
                          return_value=IngestionResult("f"*20,"csv","pending",True)):
            with self.assertRaises(ImportConflict):
                await self.service.record_ticket(A,claim,identity(),intake())
        self.assertEqual((await self.service.get_row(A,import_id,1)).ticket_id,first.ticket_id)
        self.assertEqual(await self.counts(),(1,1,1,1,1,0))

    async def test_registration_commit_failure_leaves_no_import(self):
        async with self.sessions() as session: sync_class=type(session.sync_session)
        def abort(session):
            raise RuntimeError("Synthetic registration commit failure")
        event.listen(sync_class,"before_commit",abort)
        try:
            with self.assertRaises(RuntimeError): await self.service.register(A,registration())
        finally: event.remove(sync_class,"before_commit",abort)
        self.assertEqual(await self.counts(),(0,0,0,0,0,0))
