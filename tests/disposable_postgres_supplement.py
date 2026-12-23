"""Additional PostgreSQL regressions, loaded only by the disposable worker."""
from datetime import datetime, timedelta, timezone
import unittest
from uuid import uuid4

import asyncpg
from sqlalchemy import text

from app.csv_limits import CsvUploadLimits
from app.intake_security import APIIntegration
from repositories.analysis_repository import AnalysisRepository
from repositories.ticket_repository import TicketRepository
from scripts.disposable.isolation import require
from scripts.disposable.worker import Connections
from services.automatic_processing_policy import AutomaticProcessingPolicy
from services.csv_import_service import CsvImportService
from services.csv_upload_service import CsvUploadService
from tests import test_postgres_csv_import as foundation
from tests import test_postgres_pending_processing_controller as controller
from tests.test_analysis import ticket


class SupplementalTests(unittest.IsolatedAsyncioTestCase):
    add = controller.PostgresPendingProcessingControllerTests.add
    counts = foundation.PostgresCsvImportTests.counts

    async def asyncSetUp(self):
        gate = getattr(asyncpg.connect, "__self__", None)
        require(isinstance(gate, Connections) and gate.created and gate.migrated and not gate.denied)
        await controller.PostgresPendingProcessingControllerTests.asyncSetUp(self)
        self.addAsyncCleanup(self.engine.dispose)

    async def check_eligible(self, session, policy):
        self.assertEqual(await TicketRepository(session).discover_automatic_processing_ids(policy), ["api-valid"])
        self.assertTrue(await AnalysisRepository(session).claim("api-valid", uuid4(), 180, automatic_policy=policy))

    async def test_same_origin_api_and_receipt_free_csv(self):
        await self.add("csv-unlinked", source="csv")
        await self.add("api-valid")
        async with self.sessions.begin() as session:
            self.assertFalse(await AnalysisRepository(session).claim(
                "csv-unlinked", uuid4(), 180, automatic_policy=self.policy))
            await self.check_eligible(session, self.policy)

    async def test_api_only_without_csv_privileges(self):
        await self.add("api-valid")
        policy = AutomaticProcessingPolicy(frozenset({("api", "client-a")}), controller.CUTOFF)
        async with self.sessions() as session:
            try:
                for sql in (
                    "CREATE ROLE rq_rest_only NOLOGIN",
                    "GRANT USAGE ON SCHEMA public TO rq_rest_only",
                    "GRANT SELECT ON tickets, ticket_processing, ticket_ingestion, ticket_analyses TO rq_rest_only",
                    "GRANT UPDATE ON ticket_processing TO rq_rest_only",
                    "SET LOCAL ROLE rq_rest_only",
                ):
                    await session.execute(text(sql))
                for table in ("public.csv_imports", "public.csv_import_rows"):
                    self.assertIs(await session.scalar(text(
                        "SELECT has_table_privilege(current_user, :table, 'SELECT')"), {"table": table}), False)
                await self.check_eligible(session, policy)
            finally:
                await session.rollback()  # Also undoes CREATE ROLE and its grants.

    async def test_utc_overflow_neighbours_durable_pending_and_replay(self):
        upload = CsvUploadService(CsvImportService(self.sessions, bounded_transactions=True),
                                  CsvUploadLimits(_env_file=None))
        data = (
            b"subject,body,from_name,from_email,occurred_at\n"
            b"First,Body,Tester,test@example.com,2026-01-01T01:00:00+01:00\n"
            b"Low,Body,Tester,test@example.com,0001-01-01T00:00:00+01:00\n"
            b"High,Body,Tester,test@example.com,9999-12-31T23:59:59-01:00\n"
            b"Last,Body,Tester,test@example.com,2026-01-02T00:00:00Z\n"
        )
        args = (APIIntegration("client-a"), data, "synthetic.csv", "same-key")
        status, item = await upload.upload(*args)
        self.assertEqual((status, item.status, item.accepted, item.rejected), (201, "completed_with_errors", 2, 2))
        self.assertEqual([row.outcome for row in item.rows], ["accepted", "rejected", "rejected", "accepted"])
        for row in item.rows[1:3]:
            self.assertEqual((row.error_code, tuple(row.error_fields), row.ticket_id),
                             ("invalid_value", ("occurred_at",), None))
        self.assertEqual(await self.counts(), (1, 4, 2, 2, 2, 0))
        status, replay = await upload.upload(*args)
        self.assertEqual((status, replay.replayed, replay.import_id, replay.rows), (200, True, item.import_id, item.rows))
        self.assertEqual(await self.counts(), (1, 4, 2, 2, 2, 0))
        async with self.sessions() as session:
            rows = (await session.execute(text("""
                SELECT r.row_number, r.ticket_id, i.idempotency_key, t.created_at
                FROM csv_import_rows r JOIN ticket_ingestion i USING (ticket_id)
                JOIN tickets t ON t.id = r.ticket_id JOIN ticket_processing p ON p.ticket_id = t.id
                WHERE r.import_id = :upload AND r.outcome = 'accepted'
                  AND i.source = 'csv' AND i.origin = 'client-a'
                  AND p.status = 'pending' AND p.attempt_count = 0 AND p.claim_token IS NULL
                ORDER BY r.row_number
            """), {"upload": item.import_id})).all()
            self.assertEqual(rows, [
                (number, item.rows[number - 1].ticket_id, f"csv-v1:{item.import_id}:{number}",
                 datetime(2026, 1, day, tzinfo=timezone.utc)) for number, day in ((1, 1), (4, 2))
            ])

    async def test_tied_timestamptz_across_pages_on_static_data(self):
        async with self.sessions.begin() as session:
            for number in (4, 7, 1, 3, 5, 2, 6):
                row = ticket()
                row.id = f"tie_{number}"
                row.created_at = row.created_at.astimezone(timezone(timedelta(hours=number)))
                session.add(row)
        for _ in range(2):
            async with self.sessions() as session:
                repo = TicketRepository(session)
                actual = []
                for offset in range(0, 10, 2):
                    actual.extend(row.id for row in await repo.list_all(limit=2, offset=offset))
                self.assertEqual(actual, [f"tie_{n}" for n in range(7, 0, -1)])
