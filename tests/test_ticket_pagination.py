"""Exercise legacy pagination offline with PostgreSQL compilation and in-memory SQLite."""
from datetime import timedelta
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, Mock, call, patch

import httpx
from sqlalchemy import create_engine
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import Session

from tests.test_analysis import output, ticket
from tests.helpers import MemoryAnalysisRepository, MemoryRedis
from tests.test_pending_processing_controller import policy
from app.dependencies import get_analysis_reader, get_ticket_repo
from app.main import app
from dtos.csv_history import CsvHistoryQuery
from models.ticket import Ticket
from repositories.csv_import_repository import CsvImportRepository
from repositories.ticket_repository import TicketRepository
from repositories.triage_cache_repository import TriageCacheRepository
from scripts import triage_all
from services.analysis_reader import AnalysisReader
from services.dashboard_service import DashboardService
from services.overview_service import OverviewService
from services.processing_service import ProcessingService
from services.triage_service import TriageService


def postgres_sql(statement):
    compiled = statement.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True})
    return " ".join(str(compiled).split())


class TicketPaginationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        engine = create_engine("sqlite+pysqlite:///:memory:")
        self.addCleanup(engine.dispose)
        Ticket.__table__.create(engine)
        self.db = self.enterContext(Session(engine))
        # Only the async boundary is mocked. SQLite executes the repository's SELECT.
        self.session = Mock(execute=AsyncMock(side_effect=self.db.execute))
        self.repo = TicketRepository(self.session)

    def seed(self):
        # Five equal instants span three pages. The newest ID sorts last by ID alone.
        rows = []
        for number, seconds in ((4, 0), (99, -1), (8, 0), (2, 0), (1, 1), (3, 0), (5, 0)):
            row = ticket()
            row.id = f"ticket_{number:03d}"
            row.created_at += timedelta(seconds=seconds)
            rows.append(row)
        self.db.add_all(rows)
        self.db.flush()
        self.expected = [f"ticket_{n:03d}" for n in (1, 8, 5, 4, 3, 2, 99)]
        self.analysis = MemoryAnalysisRepository(rows, {"ticket_005": output()})
        self.redis = MemoryRedis()
        self.cache = TriageCacheRepository(self.redis)

    async def test_postgres_statement_orders_by_time_then_unique_id_before_paging(self):
        await self.repo.list_all(limit=3, offset=2)
        sql = postgres_sql(self.session.execute.await_args.args[0])
        self.assertTrue(sql.endswith("ORDER BY tickets.created_at DESC, tickets.id DESC LIMIT 3 OFFSET 2"), sql)

    async def test_empty_single_and_repository_defaults(self):
        self.assertEqual(await self.repo.list_all(), [])
        self.assertTrue(postgres_sql(self.session.execute.await_args.args[0]).endswith("LIMIT 100 OFFSET 0"))
        row = ticket()
        self.db.add(row)
        self.db.flush()
        self.assertEqual(await self.repo.list_all(limit=1), [row])
        self.assertEqual(await self.repo.list_all(limit=1, offset=1), [])

    async def test_repeatable_complete_pages_across_ties_on_unchanged_data(self):
        self.seed()
        for size in (1, 2, 3, 4, 7):
            for _ in range(2):
                seen = []
                for start in range(0, len(self.expected), size):
                    page = await self.repo.list_all(limit=size, offset=start)
                    ids = [row.id for row in page]
                    self.assertEqual(ids, self.expected[start:start + size])
                    seen.extend(ids)
                self.assertEqual(seen, self.expected)
                self.assertEqual(len(set(seen)), len(self.expected))
                self.assertEqual(await self.repo.list_all(limit=size, offset=len(seen)), [])

    async def test_ticket_endpoint_preserves_defaults_validation_and_analysis_by_id(self):
        self.seed()
        reader = AnalysisReader(self.analysis, self.cache)
        self.enterContext(patch.dict(app.dependency_overrides, {
            get_ticket_repo: lambda: self.repo,
            get_analysis_reader: lambda: reader,
        }))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://offline") as client:
            for params in ({"limit": 0}, {"limit": 201}, {"offset": -1}, {"limit": "bad"}):
                self.assertEqual((await client.get("/tickets", params=params)).status_code, 422)
            self.session.execute.assert_not_called()
            default = await client.get("/tickets")
            self.assertEqual(default.status_code, 200)
            self.assertTrue(postgres_sql(self.session.execute.await_args.args[0]).endswith("LIMIT 20 OFFSET 0"))
            response = await client.get("/tickets", params={"limit": 2, "offset": 2})
            self.assertEqual(response.status_code, 200)
            first, second = response.json()
            self.assertEqual([first["id"], second["id"]], self.expected[2:4])
            self.assertEqual(set(first), {"id", "subject", "body", "from_name", "from_email", "created_at", "triage"})
            self.assertEqual(first["triage"], output().model_dump())
            self.assertIsNone(second["triage"])
            self.assertEqual((await client.get("/tickets?limit=200&offset=7")).json(), [])

    async def test_dashboard_and_overview_keep_all_tickets_and_matching_analysis(self):
        self.seed()
        data = await DashboardService(self.repo, self.cache, self.analysis).load()
        overview = await OverviewService(self.repo, self.cache, self.redis, self.analysis).refresh_overview()
        self.assertEqual([row["id"] for row in data.requests], self.expected)
        self.assertEqual([row["id"] for row in data.analyzed_requests], ["ticket_005"])
        self.assertEqual(data.overview, overview)
        self.assertEqual((overview.total_tickets, overview.by_priority), (7, {"high": 1}))

    async def test_manual_batch_processes_first_three_in_order(self):
        self.seed()
        sessions = MagicMock()
        sessions.return_value.__aenter__.return_value = self.session
        process = AsyncMock(return_value=SimpleNamespace(processed=True))
        with patch("db.session.SessionLocal", sessions), patch.object(triage_all, "PACING_SECONDS", 0), \
             patch.object(TriageService, "_with_transports", return_value=Mock(aclose=AsyncMock())), \
             patch.object(ProcessingService, "process", process), patch.object(OverviewService, "refresh_overview"):
            await triage_all.main(3, None, False)
        self.assertEqual(process.await_args_list, [call(key, force=False) for key in self.expected[:3]])
        self.assertTrue(postgres_sql(self.session.execute.await_args.args[0]).endswith("LIMIT 10000 OFFSET 0"))

    async def test_automatic_discovery_keeps_receipt_time_and_id_ascending(self):
        result = Mock()
        result.scalars.return_value.all.return_value = []
        session = Mock(execute=AsyncMock(return_value=result))
        await TicketRepository(session).discover_automatic_processing_ids(policy())
        sql = postgres_sql(session.execute.await_args.args[0])
        self.assertIn("ticket_ingestion.received_at <=", sql)
        self.assertIn("csv_import_rows.outcome = 'accepted'", sql)
        self.assertIn("csv_imports.origin = ticket_ingestion.origin", sql)
        self.assertIn("ORDER BY (SELECT ticket_ingestion.received_at", sql)
        self.assertTrue(sql.endswith(") ASC, tickets.id ASC LIMIT 3"), sql)

    async def test_csv_history_keeps_owner_filters_and_keyset_boundary(self):
        stamp = ticket().created_at
        cursor = SimpleNamespace(created_at=stamp, import_id="a" * 32)
        session = Mock(scalars=AsyncMock(return_value=Mock(all=Mock(return_value=[]))))
        query = CsvHistoryQuery(limit=2, status="completed", created_from=stamp - timedelta(days=1))
        await CsvImportRepository(session).history("client-a", query, cursor)
        sql = postgres_sql(session.scalars.await_args.args[0])
        self.assertIn("csv_imports.origin = 'client-a'", sql)
        self.assertIn("csv_imports.status = 'completed'", sql)
        self.assertIn("csv_imports.created_at >=", sql)
        self.assertIn("(csv_imports.created_at, csv_imports.id) <", sql)
        self.assertTrue(sql.endswith("ORDER BY csv_imports.created_at DESC, csv_imports.id DESC LIMIT 3"), sql)
