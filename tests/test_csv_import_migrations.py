"""0003 -> 0004 -> 0003 against guarded PostgreSQL; no working connections."""
import os
from pathlib import Path
import unittest
from uuid import uuid4

from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import inspect, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.intake_security import APIIntegration
from models.ticket import Base
from models.csv_import import CsvImport, CsvImportRow
from services.csv_import_service import CsvImportService
from tests.test_csv_import import registration, problem
from tests.test_postgres_analysis import assert_isolated

TEST_URL = os.environ.get("RESOLVEIQ_TEST_DATABASE_URL")
ROOT = Path(__file__).resolve().parents[1]


@unittest.skipUnless(TEST_URL, "Requires an isolated PostgreSQL database")
class CsvMigrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        name = assert_isolated(TEST_URL)
        self.engine = create_async_engine(TEST_URL, poolclass=NullPool, hide_parameters=True)
        async with self.engine.connect() as connection:
            self.assertEqual(await connection.scalar(text("SELECT current_database()")), name)

    async def asyncTearDown(self):
        try: await self.migrate("upgrade", "head")
        finally: await self.engine.dispose()

    async def migrate(self, direction, target):
        async with self.engine.begin() as connection:
            def run(sync):
                config = Config(str(ROOT / "alembic.ini"))
                config.attributes["connection"] = sync
                getattr(command, direction)(config, target)
            await connection.run_sync(run)

    async def snapshot(self):
        async with self.engine.connect() as connection:
            result = []
            for table, key in (("tickets","id"),("ticket_ingestion","ticket_id"),
                               ("ticket_processing","ticket_id"),("ticket_analyses","ticket_id")):
                result.append(await connection.scalar(text(
                    f"SELECT md5(string_agg(md5(row_to_json(t)::text), '' ORDER BY {key})) FROM {table} t")))
            return result

    async def test_upgrade_downgrade_preserves_all_old_data_and_matches_full_metadata(self):
        await self.migrate("downgrade", "0003_ticket_ingestion")
        async with self.engine.begin() as connection:
            await connection.execute(text("TRUNCATE ticket_ingestion, ticket_analyses, ticket_processing, tickets"))
            await connection.execute(text("INSERT INTO tickets VALUES ('legacy_csv_check','Synthetic fixture','Synthetic body','Test sender','test@example.com',now())"))
            await connection.execute(text("INSERT INTO ticket_processing(ticket_id) VALUES ('legacy_csv_check')"))
            await connection.execute(text("INSERT INTO ticket_ingestion(ticket_id,source,origin,idempotency_key,payload_hash) VALUES ('legacy_csv_check','api','old-integration','old-key',:hash)"), {"hash":"a"*64})
            await connection.execute(text("INSERT INTO ticket_analyses(ticket_id,priority,category,sentiment,summary,tags,model_identifier,input_hash,pipeline_version,analysis_token) VALUES ('legacy_csv_check','low','general','neutral','Existing analysis',ARRAY[]::varchar[],'mock',:hash,:hash,:token)"), {"hash":"b"*64,"token":uuid4()})
        before = await self.snapshot()
        await self.migrate("upgrade", "0004_csv_import_foundation")
        self.assertEqual(await self.snapshot(), before)
        async with self.engine.connect() as connection:
            self.assertEqual(await connection.scalar(text("SELECT count(*) FROM csv_imports")), 0)
            self.assertEqual(await connection.scalar(text("SELECT count(*) FROM csv_import_rows")), 0)
            differences = await connection.run_sync(lambda sync: compare_metadata(
                MigrationContext.configure(sync, opts={"compare_type":True}), Base.metadata))
            self.assertEqual(differences, [])
            def constraints(sync):
                inspector = inspect(sync)
                self.assertEqual(inspector.get_pk_constraint("csv_import_rows")["constrained_columns"], ["import_id","row_number"])
                self.assertEqual(len(inspector.get_foreign_keys("csv_import_rows")), 2)
                self.assertIn("uq_csv_import_operation", {c['name'] for c in inspector.get_unique_constraints("csv_imports")})
                self.assertIn("uq_csv_import_row_ticket", {c['name'] for c in inspector.get_unique_constraints("csv_import_rows")})
            await connection.run_sync(constraints)
        from sqlalchemy.ext.asyncio import async_sessionmaker
        service = CsvImportService(async_sessionmaker(self.engine, expire_on_commit=False))
        owner = APIIntegration("migration-integration")
        record = await service.register(owner, registration())
        claim = await service.claim(owner, record.record.import_id)
        await service.record_problem(owner, claim, problem())
        await service.set_total_rows(owner, claim, 1)
        self.assertEqual((await service.finalize(owner,claim)).status, "completed_with_errors")
        await self.migrate("downgrade", "0003_ticket_ingestion")
        self.assertEqual(await self.snapshot(), before)
        async with self.engine.connect() as connection:
            self.assertIsNone(await connection.scalar(text("SELECT to_regclass('public.csv_import_rows')")))
            self.assertIsNone(await connection.scalar(text("SELECT to_regclass('public.csv_imports')")))
        await self.migrate("upgrade", "head")
        self.assertEqual(await self.snapshot(), before)
