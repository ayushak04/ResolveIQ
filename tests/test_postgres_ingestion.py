"""Real intake tests; mutations are guarded to the harness-created database."""
import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import unittest
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

from sqlalchemy import event, func, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from models.ticket import Ticket
from models.analysis import TicketAnalysis, TicketProcessing
from models.ingestion import TicketIngestion
from repositories.analysis_repository import AnalysisRepository
from repositories.ingestion_repository import IngestionRepository
from services.ingestion_service import IngestionService, IdempotencyConflict, ExternalIdConflict, TicketIdExhausted
from tests.test_ingestion import intake, context
from tests.test_postgres_analysis import assert_isolated

TEST_URL=os.environ.get("RESOLVEIQ_TEST_DATABASE_URL")
RECEIVED=datetime(2026,10,18,10,tzinfo=timezone.utc)


@unittest.skipUnless(TEST_URL,"Requires a newly created isolated PostgreSQL database")
class PostgresIngestionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        name=assert_isolated(TEST_URL)
        self.engine=create_async_engine(TEST_URL,poolclass=NullPool,hide_parameters=True)
        async with self.engine.begin() as conn:
            self.assertEqual(await conn.scalar(text("SELECT current_database()")),name)
            await conn.execute(text("TRUNCATE csv_import_rows, csv_imports, ticket_ingestion, ticket_analyses, ticket_processing, tickets"))
        self.sessions=async_sessionmaker(self.engine,expire_on_commit=False)
        self.service=IngestionService(self.sessions,clock=lambda:RECEIVED)

    async def asyncTearDown(self):
        await self.engine.dispose()

    async def counts(self):
        async with self.sessions() as session:
            return tuple([await session.scalar(select(func.count()).select_from(model))
                for model in (Ticket,TicketIngestion,TicketProcessing,TicketAnalysis)])

    async def test_atomic_creation_provenance_and_pending_state(self):
        result=await self.service.ingest(intake(external_id="upstream-1"),context(source="website",origin="site-a"))
        self.assertEqual(await self.counts(),(1,1,1,0))
        self.assertFalse(result.replayed);self.assertEqual(result.processing_status,"pending")
        self.assertRegex(result.ticket_id,r"^[0-9a-f]{20}$")
        async with self.sessions() as session:
            ticket=await session.get(Ticket,result.ticket_id)
            metadata=await session.get(TicketIngestion,result.ticket_id)
            pending=await session.get(TicketProcessing,result.ticket_id)
            self.assertEqual(ticket.created_at,RECEIVED)
            self.assertEqual((metadata.source,metadata.origin,metadata.external_id,metadata.received_at),
                ("website","site-a","upstream-1",RECEIVED))
            self.assertRegex(metadata.payload_hash,r"^[0-9a-f]{64}$")
            self.assertEqual((pending.status,pending.attempt_count),("pending",0))

    async def test_same_normalized_payload_replays_without_generating_defaults(self):
        first=await self.service.ingest(intake(subject=" Question ",from_email="sender@EXAMPLE.COM"),context())
        forbidden=Mock(side_effect=AssertionError("Replay must not generate ID/time"))
        second=await IngestionService(self.sessions,id_factory=forbidden,clock=forbidden).ingest(
            intake(subject="Question",occurred_at=None),context())
        self.assertEqual(first.ticket_id,second.ticket_id);self.assertTrue(second.replayed)
        forbidden.assert_not_called();self.assertEqual(await self.counts(),(1,1,1,0))

    async def test_same_key_changed_payload_is_conflict(self):
        await self.service.ingest(intake(),context())
        for changes in ({"body":"Different body"},{"from_name":"Other person"},
                        {"external_id":"new-upstream"},{"occurred_at":"2026-01-01T00:00:00Z"}):
            with self.subTest(changes=list(changes)):
                with self.assertRaises(IdempotencyConflict): await self.service.ingest(intake(**changes),context())
        self.assertEqual(await self.counts(),(1,1,1,0))

    def synchronize_empty_lookup(self, method):
        original=getattr(IngestionRepository,method)
        ready=asyncio.Event();arrivals=0
        async def lookup(repo,*args):
            nonlocal arrivals
            value=await original(repo,*args)
            if value is None and arrivals<2:
                arrivals+=1
                if arrivals==2: ready.set()
                await asyncio.wait_for(ready.wait(),10)
            return value
        return patch.object(IngestionRepository,method,new=lookup)

    async def test_concurrent_same_key_creates_one_ticket(self):
        with self.synchronize_empty_lookup("by_key"):
            results=await asyncio.gather(*[self.service.ingest(intake(),context()) for _ in range(2)])
        self.assertEqual(len({r.ticket_id for r in results}),1)
        self.assertEqual(sum(r.replayed for r in results),1)
        self.assertEqual(await self.counts(),(1,1,1,0))

    async def test_concurrent_key_changed_payload_rolls_back_loser(self):
        with self.synchronize_empty_lookup("by_key"):
            results=await asyncio.gather(self.service.ingest(intake(),context()),
                self.service.ingest(intake(body="Changed"),context()),return_exceptions=True)
        self.assertEqual(sum(isinstance(r,IdempotencyConflict) for r in results),1)
        self.assertEqual(await self.counts(),(1,1,1,0))

    async def test_external_id_different_token_is_explicit_conflict(self):
        await self.service.ingest(intake(external_id="up-1"),context())
        with self.assertRaises(ExternalIdConflict):
            await self.service.ingest(intake(external_id="up-1"),context(idempotency_key="different"))
        self.assertEqual(await self.counts(),(1,1,1,0))

    async def test_concurrent_external_identity_rolls_back_loser(self):
        with self.synchronize_empty_lookup("by_external_id"):
            results=await asyncio.gather(self.service.ingest(intake(external_id="up-1"),context()),
                self.service.ingest(intake(external_id="up-1"),context(idempotency_key="different")),
                return_exceptions=True)
        self.assertEqual(sum(isinstance(r,ExternalIdConflict) for r in results),1)
        self.assertEqual(await self.counts(),(1,1,1,0))

    async def test_source_and_origin_scope_both_unique_identities(self):
        ids=[]
        for source,origin in (("api","one"),("api","two"),("website","one"),("csv","one")):
            ids.append((await self.service.ingest(intake(external_id="same-upstream"),
                context(source=source,origin=origin))).ticket_id)
        self.assertEqual(len(set(ids)),4);self.assertEqual(await self.counts(),(4,4,4,0))

    async def test_multiple_null_external_ids_and_legitimate_equal_content(self):
        one=await self.service.ingest(intake(),context(idempotency_key="one"))
        two=await self.service.ingest(intake(),context(idempotency_key="two"))
        self.assertNotEqual(one.ticket_id,two.ticket_id)
        self.assertEqual(await self.counts(),(2,2,2,0))

    async def test_timestamp_offsets_equivalent_and_receipt_independent(self):
        first=await self.service.ingest(intake(occurred_at="2026-01-01T05:30:00+05:30"),context())
        second=await self.service.ingest(intake(occurred_at="2026-01-01T00:00:00Z"),context())
        self.assertEqual(first.ticket_id,second.ticket_id);self.assertTrue(second.replayed)
        async with self.sessions() as session:
            self.assertEqual((await session.get(Ticket,first.ticket_id)).created_at,
                datetime(2026,1,1,tzinfo=timezone.utc))
            self.assertEqual((await session.get(TicketIngestion,first.ticket_id)).received_at,RECEIVED)

    async def legacy_ticket(self, ticket_id):
        async with self.sessions() as session:
            async with session.begin():
                session.add(Ticket(id=ticket_id,**intake().model_dump(exclude={"occurred_at","external_id"}),created_at=RECEIVED))
                await session.flush()
                await AnalysisRepository(session).ensure_pending(ticket_id)

    async def test_primary_key_collision_retried_without_overwrite(self):
        await self.legacy_ticket("a"*20)
        factory=Mock(side_effect=["a"*20,"b"*20])
        result=await IngestionService(self.sessions,id_factory=factory).ingest(intake(),context())
        self.assertEqual(result.ticket_id,"b"*20);self.assertEqual(factory.call_count,2)
        self.assertEqual(await self.counts(),(2,1,2,0))

    async def test_primary_key_collision_retry_is_bounded(self):
        await self.legacy_ticket("a"*20)
        factory=Mock(return_value="a"*20)
        with self.assertRaises(TicketIdExhausted):
            await IngestionService(self.sessions,id_factory=factory).ingest(intake(),context())
        self.assertEqual(factory.call_count,3);self.assertEqual(await self.counts(),(1,0,1,0))

    async def test_pending_insert_failure_rolls_back_ticket_and_metadata(self):
        with patch.object(AnalysisRepository,"ensure_pending",new_callable=AsyncMock,
                          side_effect=RuntimeError("Synthetic pending failure")):
            with self.assertRaises(RuntimeError): await self.service.ingest(intake(),context())
        self.assertEqual(await self.counts(),(0,0,0,0))
        self.assertFalse((await self.service.ingest(intake(),context())).replayed)

    async def test_commit_failure_rolls_back_all_three_rows(self):
        async with self.sessions() as sample: sync_class=type(sample.sync_session)
        def abort(session):
            session.flush()
            for model in (Ticket,TicketIngestion,TicketProcessing):
                self.assertEqual(session.scalar(select(func.count()).select_from(model)),1)
            raise RuntimeError("Synthetic commit failure")
        event.listen(sync_class,"before_commit",abort)
        try:
            with self.assertRaises(RuntimeError): await self.service.ingest(intake(),context())
        finally: event.remove(sync_class,"before_commit",abort)
        self.assertEqual(await self.counts(),(0,0,0,0))

    async def test_database_constraint_failure_is_not_treated_as_id_collision(self):
        original=AnalysisRepository.ensure_pending
        async def invalid_metadata(repo,ticket_id):
            await original(repo,ticket_id)
            await repo.session.flush()
            await repo.session.execute(text("UPDATE ticket_ingestion SET payload_hash='invalid'"))
        factory=Mock(return_value="c"*20)
        with patch.object(AnalysisRepository,"ensure_pending",new=invalid_metadata):
            from sqlalchemy.exc import IntegrityError
            with self.assertRaises(IntegrityError):
                await IngestionService(self.sessions,id_factory=factory).ingest(intake(),context())
        self.assertEqual(factory.call_count,1);self.assertEqual(await self.counts(),(0,0,0,0))

    async def test_replay_returns_current_status_without_reset(self):
        first=await self.service.ingest(intake(),context())
        async with self.sessions() as session:
            async with session.begin():
                await session.execute(update(TicketProcessing).where(TicketProcessing.ticket_id==first.ticket_id)
                    .values(status="failed",attempt_count=1,last_error_code="provider_failed"))
        replay=await self.service.ingest(intake(),context())
        self.assertEqual(replay.processing_status,"failed");self.assertTrue(replay.replayed)
        async with self.sessions() as session:
            self.assertEqual((await session.get(TicketProcessing,first.ticket_id)).attempt_count,1)

    async def test_no_provider_processing_or_redis_calls(self):
        with patch("services.triage_service.ChatGroq",side_effect=AssertionError("No provider")) as groq, \
             patch("services.processing_service.ProcessingService.process",new_callable=AsyncMock,
                   side_effect=AssertionError("No automatic processing")) as process, \
             patch("db.redis_client.redis_client.execute_command",new_callable=AsyncMock,
                   side_effect=AssertionError("No Redis writes")) as redis:
            await self.service.ingest(intake(),context())
            await self.service.ingest(intake(),context())
        groq.assert_not_called();process.assert_not_awaited();redis.assert_not_awaited()
        self.assertEqual(await self.counts(),(1,1,1,0))

    async def test_preserves_300_isolated_fixtures_and_existing_analysis(self):
        from dtos.request import TicketSeedRequest
        root=Path(__file__).resolve().parents[1]
        raw=[item for i in range(1,7) for item in json.loads((root/'data'/f'batch_{i}.json').read_text(encoding="utf-8"))]
        self.assertEqual(len(raw),300)
        async with self.sessions() as session:
            async with session.begin():
                for values in raw:
                    value=TicketSeedRequest(**values)
                    session.add(Ticket(**value.model_dump()))
                await session.flush()
                await session.execute(text("INSERT INTO ticket_processing (ticket_id) SELECT id FROM tickets"))
                session.add(TicketAnalysis(ticket_id=raw[0]['id'],priority="high",category="technical",
                    sentiment="negative",summary="Isolated stored analysis",tags=["test"],
                    model_identifier="mock-model",input_hash="a"*64,pipeline_version="b"*64,analysis_token=uuid4()))
        async def snapshots():
            async with self.sessions() as session:
                hashes=[]
                for table,key in (("tickets","id"),("ticket_processing","ticket_id"),("ticket_analyses","ticket_id")):
                    hashes.append(await session.scalar(text(f"SELECT md5(string_agg(md5(row_to_json(t)::text), '' ORDER BY {key})) FROM {table} t WHERE {key} LIKE 'ticket_%'")))
                return hashes
        before=await snapshots()
        await self.service.ingest(intake(),context())
        self.assertEqual(await snapshots(),before)
        self.assertEqual(await self.counts(),(301,1,301,1))

    async def test_completed_analysis_remains_unchanged_on_replay(self):
        first=await self.service.ingest(intake(),context())
        token=uuid4()
        async with self.sessions() as session:
            async with session.begin():
                session.add(TicketAnalysis(ticket_id=first.ticket_id,priority="low",category="general",
                    sentiment="neutral",summary="Previously stored",tags=[],model_identifier="mock",
                    input_hash="a"*64,pipeline_version="b"*64,analysis_token=token))
                await session.execute(update(TicketProcessing).where(TicketProcessing.ticket_id==first.ticket_id)
                    .values(status="completed",attempt_count=1))
        replay=await self.service.ingest(intake(),context())
        self.assertEqual(replay.processing_status,"completed")
        async with self.sessions() as session:
            self.assertEqual((await session.get(TicketAnalysis,first.ticket_id)).analysis_token,token)
        self.assertEqual(await self.counts(),(1,1,1,1))

    async def test_database_rejects_invalid_metadata_even_outside_dto(self):
        from sqlalchemy.exc import IntegrityError
        await self.legacy_ticket("a"*20)
        for changes in ({"source":"unknown"},{"origin":"\t\n "},
                        {"idempotency_key":"\t "},{"external_id":"\n\t"},{"payload_hash":"bad"}):
            with self.subTest(fields=list(changes)):
                values=dict(ticket_id="a"*20,source="api",origin="local",idempotency_key="key",payload_hash="a"*64)
                values.update(changes)
                with self.assertRaises(IntegrityError):
                    async with self.sessions() as session:
                        async with session.begin(): session.add(TicketIngestion(**values))
        self.assertEqual(await self.counts(),(1,0,1,0))
