"""Real PostgreSQL tests, enabled only for a separately created isolated database."""
import asyncio
from datetime import timedelta
import os
import unittest
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

import httpx
from sqlalchemy import select, func, text, event, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from sqlalchemy.pool import NullPool

from app.main import app
from app import dependencies
from dtos.analysis import ClassificationResult
from models.ticket import Ticket
from models.analysis import TicketAnalysis, TicketProcessing
from models.ingestion import TicketIngestion
from repositories.analysis_repository import AnalysisRepository
from repositories.triage_cache_repository import TriageCacheRepository, _key
from services.analysis_policy import input_hash, pipeline_version
from services.processing_service import ProcessingService, ProcessingBusy
from services.triage_service import PRIMARY_MODEL
from tests.helpers import MemoryRedis
from tests.test_analysis import ticket, output

TEST_URL = os.environ.get("RESOLVEIQ_TEST_DATABASE_URL")


def assert_isolated(url):
    name = make_url(url).database or ""
    if not name.startswith("resolveiq_stage31_test_") or name == os.environ.get("RESOLVEIQ_WORKING_DATABASE_NAME"):
        raise RuntimeError("Refusing mutation outside a dedicated ResolveIQ Stage 3.1 test database")
    return name


@unittest.skipUnless(TEST_URL, "Isolated PostgreSQL not configured; use scripts/run_isolated_tests.py")
class PostgresAnalysisTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        name = assert_isolated(TEST_URL)
        self.engine = create_async_engine(TEST_URL, poolclass=NullPool, hide_parameters=True,
            connect_args={"server_settings":{"application_name":"resolveiq_stage31_tests"}})
        async with self.engine.begin() as conn:
            self.assertEqual(await conn.scalar(text("SELECT current_database()")), name)
            await conn.execute(text("TRUNCATE TABLE csv_import_rows, csv_imports, ticket_ingestion, ticket_analyses, ticket_processing, tickets"))
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.redis = MemoryRedis(); self.cache = TriageCacheRepository(self.redis)
        self.redis_patch = patch.object(dependencies, "redis_client", self.redis)
        self.redis_patch.start()
        self.classifier = Mock(triage_with_metadata=AsyncMock(return_value=ClassificationResult(output(), PRIMARY_MODEL)))
        self.service = ProcessingService(self.sessions, self.cache, self.classifier)
        async def session():
            async with self.sessions() as value: yield value
        app.dependency_overrides.update({dependencies.get_session:session,
            dependencies.get_processing_service:lambda:self.service,
            dependencies.get_cache_repo:lambda:self.cache})
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False), base_url="http://isolated")

    async def asyncTearDown(self):
        await self.client.aclose(); app.dependency_overrides.clear(); self.redis_patch.stop(); await self.engine.dispose()

    def request(self):
        value = ticket()
        return {key:(getattr(value,key).isoformat() if key=="created_at" else getattr(value,key)) for key in ["id","subject","body","from_name","from_email","created_at"]}

    async def row(self, cls):
        async with self.sessions() as session: return await session.get(cls, "ticket_901")

    async def count(self, cls):
        async with self.sessions() as session: return await session.scalar(select(func.count()).select_from(cls))

    async def raw_request(self):
        async with self.sessions() as session:
            session.add(ticket()); await session.flush()
            session.add(TicketProcessing(ticket_id="ticket_901")); await session.commit()

    async def test_01_create_commits_durable_output_and_metadata(self):
        response = await self.client.post("/tickets", json=self.request())
        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.json()["triage"], output().model_dump())
        record = await self.row(TicketAnalysis); state = await self.row(TicketProcessing)
        self.assertEqual(record.model_identifier, PRIMARY_MODEL)
        self.assertEqual(record.input_hash, input_hash(ticket()))
        self.assertEqual(record.pipeline_version, pipeline_version())
        self.assertIsNotNone(record.analyzed_at)
        self.assertEqual((state.status,state.attempt_count), ("completed",1))
        self.assertIsNone(state.claim_token)

    async def test_02_provider_failure_preserves_raw_request_and_failed_state(self):
        self.classifier.triage_with_metadata.side_effect = RuntimeError("private simulated provider details")
        response = await self.client.post("/tickets", json=self.request())
        self.assertEqual(response.status_code, 201); self.assertIsNone(response.json()["triage"])
        self.assertEqual(await self.count(Ticket),1); self.assertEqual(await self.count(TicketAnalysis),0)
        state = await self.row(TicketProcessing)
        self.assertEqual((state.status,state.last_error_code,state.attempt_count), ("failed","provider_failed",1))
        self.assertIsNotNone(state.finished_at)
        self.assertEqual(self.redis.values,{})

    async def test_03_analysis_survives_cache_expiration_without_another_model_call(self):
        await self.client.post("/tickets", json=self.request())
        self.redis.values.clear()
        response = await self.client.get("/tickets")
        self.assertEqual(response.status_code,200)
        self.assertEqual(response.json()[0]["triage"],output().model_dump())
        self.classifier.triage_with_metadata.assert_awaited_once()
        self.assertIn(_key("ticket_901"),self.redis.values)

    async def test_04_redis_outage_does_not_lose_analysis_or_statistics(self):
        self.redis.unavailable=True
        response=await self.client.post("/tickets",json=self.request())
        self.assertEqual(response.status_code,201);self.assertEqual(await self.count(TicketAnalysis),1)
        listing=await self.client.get("/tickets");self.assertEqual(listing.status_code,200)
        self.assertIsNotNone(listing.json()[0]["triage"])
        overview=await self.client.get("/overview");self.assertEqual(overview.status_code,200)
        self.assertEqual(overview.json()["by_priority"],{"high":1})
        self.classifier.triage_with_metadata.assert_awaited_once()

    async def test_05_finish_commit_failure_has_no_orphan_successful_cache(self):
        armed={"value":False}
        async def classify(*args):
            armed["value"]=True
            return ClassificationResult(output(),PRIMARY_MODEL)
        self.classifier.triage_with_metadata.side_effect=classify
        def fail_once(conn):
            if armed["value"]:
                armed["value"]=False
                raise RuntimeError("Simulated completed-analysis commit failure")
        event.listen(self.engine.sync_engine,"commit",fail_once)
        try: response=await self.client.post("/tickets",json=self.request())
        finally:event.remove(self.engine.sync_engine,"commit",fail_once)
        self.assertEqual(response.status_code,500)
        self.assertEqual(await self.count(Ticket),1);self.assertEqual(await self.count(TicketAnalysis),0)
        self.redis.set.assert_not_called()
        self.assertEqual((await self.row(TicketProcessing)).last_error_code,"storage_failed")

    async def test_06_raw_commit_failure_never_calls_provider(self):
        armed={"value":True}
        def fail_once(conn):
            if armed["value"]:
                armed["value"]=False;raise RuntimeError("Simulated raw-request commit failure")
        event.listen(self.engine.sync_engine,"commit",fail_once)
        try:response=await self.client.post("/tickets",json=self.request())
        finally:event.remove(self.engine.sync_engine,"commit",fail_once)
        self.assertEqual(response.status_code,500);self.assertEqual(await self.count(Ticket),0)
        self.classifier.triage_with_metadata.assert_not_called();self.redis.set.assert_not_called()

    async def test_07_duplicate_concurrent_processing_claims_make_one_model_call(self):
        await self.raw_request();started=asyncio.Event();release=asyncio.Event()
        async def classify(*args):
            started.set();await release.wait();return ClassificationResult(output(),PRIMARY_MODEL)
        self.classifier.triage_with_metadata.side_effect=classify
        first=asyncio.create_task(self.service.process("ticket_901",force=True))
        try:
            await asyncio.wait_for(started.wait(),5)
            with self.assertRaises(ProcessingBusy):await self.service.process("ticket_901",force=True)
        finally:release.set();await first
        self.classifier.triage_with_metadata.assert_awaited_once()
        self.assertEqual(await self.count(TicketAnalysis),1)
        self.assertEqual((await self.row(TicketProcessing)).attempt_count,1)

    async def test_08_explicit_reanalysis_replaces_one_row_and_rejects_old_cache(self):
        await self.client.post("/tickets",json=self.request())
        old_cache=dict(self.redis.values);old=(await self.row(TicketAnalysis)).analysis_token
        replacement=output(priority="critical",summary="Replacement result")
        self.classifier.triage_with_metadata.return_value=ClassificationResult(replacement,PRIMARY_MODEL)
        response=await self.client.post("/tickets/ticket_901/triage")
        self.assertEqual(response.status_code,200);self.assertEqual(response.json()["triage"],replacement.model_dump())
        self.assertEqual(await self.count(TicketAnalysis),1)
        self.assertNotEqual((await self.row(TicketAnalysis)).analysis_token,old)
        self.redis.values=old_cache
        self.assertEqual((await self.client.get("/tickets")).json()[0]["triage"],replacement.model_dump())
        self.assertEqual((await self.row(TicketProcessing)).attempt_count,2)

    async def test_09_failed_reanalysis_keeps_last_completed_result(self):
        await self.client.post("/tickets",json=self.request())
        old=(await self.row(TicketAnalysis)).analysis_token
        self.classifier.triage_with_metadata.side_effect=RuntimeError("Offline provider failure")
        self.assertEqual((await self.client.post("/tickets/ticket_901/triage")).status_code,503)
        self.assertEqual((await self.row(TicketAnalysis)).analysis_token,old)
        self.assertEqual((await self.row(TicketProcessing)).status,"failed")
        self.assertEqual((await self.client.get("/tickets")).json()[0]["triage"],output().model_dump())

    async def test_10_invalid_output_is_not_stored(self):
        self.classifier.triage_with_metadata.return_value=ClassificationResult(output(tags=["x"]*6),PRIMARY_MODEL)
        self.assertEqual((await self.client.post("/tickets",json=self.request())).status_code,201)
        self.assertEqual(await self.count(TicketAnalysis),0)
        self.assertEqual((await self.row(TicketProcessing)).last_error_code,"invalid_result")

    async def test_11_expired_claim_recovers_and_fences_old_completion(self):
        await self.raw_request();old=uuid4()
        async with self.sessions() as session:
            await session.execute(update(TicketProcessing).values(status="processing",claim_token=old,
                lease_expires_at=func.now()-timedelta(seconds=10),attempt_count=1))
            await session.commit()
        await self.service.process("ticket_901",force=True)
        async with self.sessions() as session:
            async with session.begin():
                accepted=await AnalysisRepository(session).complete("ticket_901",old,output(priority="low"),PRIMARY_MODEL,input_hash(ticket()),pipeline_version())
        self.assertFalse(accepted);self.assertEqual((await self.row(TicketAnalysis)).priority,"high")
        self.assertEqual((await self.row(TicketProcessing)).attempt_count,2)

    async def test_12_no_sql_transaction_is_held_during_provider_await(self):
        async def classify(*args):
            async with self.engine.connect() as conn:
                count=await conn.scalar(text("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='resolveiq_stage31_tests' AND state='idle in transaction'"))
                self.assertEqual(count,0)
            return ClassificationResult(output(),PRIMARY_MODEL)
        self.classifier.triage_with_metadata.side_effect=classify
        self.assertEqual((await self.client.post("/tickets",json=self.request())).status_code,201)

    async def test_13_duplicate_creation_is_409_without_another_model_call(self):
        await self.client.post("/tickets",json=self.request())
        self.assertEqual((await self.client.post("/tickets",json=self.request())).status_code,409)
        self.classifier.triage_with_metadata.assert_awaited_once()
        self.assertEqual(await self.count(Ticket),1)

    async def test_14_missing_request_and_busy_http_policy(self):
        self.assertEqual((await self.client.post("/tickets/ticket_901/triage")).status_code,404)
        await self.raw_request()
        async with self.sessions() as session:
            async with session.begin():await AnalysisRepository(session).claim("ticket_901",uuid4(),180)
        self.assertEqual((await self.client.post("/tickets/ticket_901/triage")).status_code,409)
        self.classifier.triage_with_metadata.assert_not_called()
