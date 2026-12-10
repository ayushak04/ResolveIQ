"""Upgrade/downgrade tests against the explicitly isolated PostgreSQL target only."""
import os
from pathlib import Path
import unittest

from alembic import command
from alembic.config import Config
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from models.ticket import Base
from models.analysis import TicketAnalysis, TicketProcessing
from tests.test_postgres_analysis import assert_isolated

TEST_URL=os.environ.get("RESOLVEIQ_TEST_DATABASE_URL")
ROOT=Path(__file__).resolve().parents[1]


@unittest.skipUnless(TEST_URL,"Isolated PostgreSQL not configured; use scripts/run_isolated_tests.py")
class MigrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        name=assert_isolated(TEST_URL)
        self.engine=create_async_engine(TEST_URL,poolclass=NullPool,hide_parameters=True)
        async with self.engine.connect() as conn:self.assertEqual(await conn.scalar(text("SELECT current_database()")),name)

    async def asyncTearDown(self):await self.engine.dispose()

    async def migrate(self,action,target):
        async with self.engine.begin() as conn:
            def run(sync):
                config=Config(str(ROOT/'alembic.ini'));config.attributes['connection']=sync
                getattr(command,action)(config,target)
            await conn.run_sync(run)

    async def test_upgrade_downgrade_upgrade_preserves_raw_tickets_and_backfills_pending(self):
        await self.migrate('downgrade','base')
        async with self.engine.begin() as conn:
            await conn.execute(text('DELETE FROM tickets'))
            await conn.execute(text("INSERT INTO tickets VALUES ('ticket_902','Migration test','Synthetic body','Offline sender','migration@example.com',now())"))
        await self.migrate('upgrade','head')
        async with self.engine.connect() as conn:
            self.assertEqual(await conn.scalar(text('SELECT count(*) FROM tickets')),1)
            self.assertEqual(await conn.scalar(text('SELECT status FROM ticket_processing')),'pending')
            self.assertEqual(await conn.scalar(text('SELECT attempt_count FROM ticket_processing')),0)
            self.assertEqual(await conn.scalar(text('SELECT count(*) FROM ticket_analyses')),0)
        await self.migrate('downgrade','0001_existing_tickets')
        async with self.engine.connect() as conn:
            self.assertEqual(await conn.scalar(text('SELECT count(*) FROM tickets')),1)
            self.assertIsNone(await conn.scalar(text("SELECT to_regclass('public.ticket_analyses')")))
        await self.migrate('upgrade','head')
        async with self.engine.connect() as conn:
            self.assertEqual(await conn.scalar(text('SELECT count(*) FROM tickets')),1)
            differences=await conn.run_sync(lambda sync:compare_metadata(MigrationContext.configure(sync,opts={'compare_type':True}),Base.metadata))
            self.assertEqual(differences,[])
