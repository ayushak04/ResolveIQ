"""Isolated 0002 -> 0003 -> 0002 verification, preserving prior durable data."""
import os
from pathlib import Path
import unittest
from uuid import uuid4

from alembic import command
from alembic.config import Config
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import MetaData, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from models.ticket import Base
from models.ingestion import TicketIngestion
from tests.test_postgres_analysis import assert_isolated

TEST_URL=os.environ.get("RESOLVEIQ_TEST_DATABASE_URL")
ROOT=Path(__file__).resolve().parents[1]


@unittest.skipUnless(TEST_URL,"Requires isolated PostgreSQL; never use working database")
class IngestionMigrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        name=assert_isolated(TEST_URL)
        self.engine=create_async_engine(TEST_URL,poolclass=NullPool,hide_parameters=True)
        async with self.engine.connect() as conn:
            self.assertEqual(await conn.scalar(text('SELECT current_database()')),name)

    async def asyncTearDown(self):
        try: await self.migrate('upgrade','head')
        finally: await self.engine.dispose()

    async def migrate(self,direction,revision):
        async with self.engine.begin() as conn:
            def run(sync):
                config=Config(str(ROOT/'alembic.ini'));config.attributes['connection']=sync
                getattr(command,direction)(config,revision)
            await conn.run_sync(run)

    async def test_upgrade_downgrade_preserves_ticket_analysis_and_processing(self):
        await self.migrate('downgrade','0002_durable_analysis')
        async with self.engine.begin() as conn:
            await conn.execute(text('TRUNCATE ticket_analyses, ticket_processing, tickets'))
            await conn.execute(text("INSERT INTO tickets VALUES ('ticket_903','Migration fixture','Synthetic text','Sender','migration@example.com',now())"))
            await conn.execute(text("INSERT INTO ticket_processing (ticket_id) VALUES ('ticket_903')"))
            await conn.execute(text("INSERT INTO ticket_analyses (ticket_id,priority,category,sentiment,summary,tags,model_identifier,input_hash,pipeline_version,analysis_token) VALUES ('ticket_903','low','general','neutral','Stored summary',ARRAY[]::varchar[],'mock',:hash,:hash,:token)"),{'hash':'a'*64,'token':uuid4()})
        async def snapshot():
            async with self.engine.connect() as conn:
                return [(await conn.execute(text(f'SELECT md5(row_to_json(t)::text) FROM {table} t'))).scalar_one()
                    for table in ('tickets','ticket_analyses','ticket_processing')]
        before=await snapshot()
        await self.migrate('upgrade','0003_ticket_ingestion')
        self.assertEqual(await snapshot(),before)
        async with self.engine.begin() as conn:
            self.assertEqual(await conn.scalar(text('SELECT count(*) FROM ticket_ingestion')),0)
            # Compare 0003 against exactly its historical tables. The new 0004
            # suite separately compares head against the full current metadata.
            historical = MetaData()
            for table in Base.metadata.sorted_tables:
                if table.name not in {'csv_imports', 'csv_import_rows'}:
                    table.to_metadata(historical)
            differences=await conn.run_sync(lambda sync:compare_metadata(MigrationContext.configure(sync,opts={'compare_type':True}),historical))
            self.assertEqual(differences,[])
            await conn.execute(text("INSERT INTO ticket_ingestion (ticket_id,source,idempotency_key,payload_hash) VALUES ('ticket_903','api','stable',:hash)"),{'hash':'a'*64})
            self.assertEqual(await conn.scalar(text("SELECT origin FROM ticket_ingestion")),'local')
            self.assertIsNotNone(await conn.scalar(text('SELECT received_at FROM ticket_ingestion')))
        await self.migrate('downgrade','0002_durable_analysis')
        self.assertEqual(await snapshot(),before)
        async with self.engine.connect() as conn:
            self.assertIsNone(await conn.scalar(text("SELECT to_regclass('public.ticket_ingestion')")))
        await self.migrate('upgrade','0003_ticket_ingestion')
        self.assertEqual(await snapshot(),before)
