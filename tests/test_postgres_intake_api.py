"""Authenticated intake integration tests; fresh isolated PostgreSQL only."""
import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import httpx
from pydantic import SecretStr
from sqlalchemy import event, func, select, text, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.main import app
from app import dependencies
from db.session import settings
from models.ticket import Ticket
from models.analysis import TicketAnalysis, TicketProcessing
from models.ingestion import TicketIngestion
from repositories.analysis_repository import AnalysisRepository
from repositories.triage_cache_repository import TriageCacheRepository, _key
from services.ingestion_service import IngestionService
from services.analysis_reader import AnalysisReader
from services.analysis_policy import input_hash, pipeline_version
from tests.helpers import MemoryRedis
from tests.test_analysis import output
from tests.test_ingestion import intake, context
from tests.test_intake_api import KEY_A, KEY_B, REGISTRY, headers, payload
from tests.test_postgres_analysis import assert_isolated

TEST_URL=os.environ.get('RESOLVEIQ_TEST_DATABASE_URL')
WHEN=datetime(2026,10,19,tzinfo=timezone.utc)


@unittest.skipUnless(TEST_URL,'Requires the isolated PostgreSQL test harness')
class PostgresIntakeAPITests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        name=assert_isolated(TEST_URL)
        self.engine=create_async_engine(TEST_URL,poolclass=NullPool,hide_parameters=True)
        async with self.engine.begin() as conn:
            self.assertEqual(await conn.scalar(text('SELECT current_database()')),name)
            await conn.execute(text('TRUNCATE csv_import_rows, csv_imports, ticket_ingestion, ticket_analyses, ticket_processing, tickets'))
        self.sessions=async_sessionmaker(self.engine,expire_on_commit=False)
        self.redis=MemoryRedis();self.cache=TriageCacheRepository(self.redis)
        self.service=IngestionService(self.sessions)
        async def session():
            async with self.sessions() as value: yield value
        app.dependency_overrides.update({dependencies.get_session:session,
            dependencies.get_cache_repo:lambda:self.cache,dependencies.get_ingestion_service:lambda:self.service})
        self.patches=[patch.object(settings,'api_integrations',SecretStr(json.dumps(REGISTRY))),
            patch('services.triage_service.ChatGroq',side_effect=AssertionError('No live provider')),
            patch('services.processing_service.ProcessingService.process',new_callable=AsyncMock,
                side_effect=AssertionError('No automatic processing'))]
        self.mocks=[p.start() for p in self.patches]
        self.client=httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://isolated')

    async def asyncTearDown(self):
        await self.client.aclose();app.dependency_overrides.clear()
        for p in reversed(self.patches): p.stop()
        await self.engine.dispose()

    async def submit(self,**changes):
        response=await self.client.post('/intake/tickets',headers=headers(),json=payload(**changes))
        self.assertEqual(response.status_code,201)
        return response.json()['ticket_id']

    async def counts(self):
        async with self.sessions() as s:
            return tuple([await s.scalar(select(func.count()).select_from(model))
                for model in (Ticket,TicketIngestion,TicketProcessing,TicketAnalysis)])

    async def store_analysis(self,ticket_id,*,status='completed'):
        async with self.sessions() as s:
            async with s.begin():
                ticket=await s.get(Ticket,ticket_id)
                s.add(TicketAnalysis(ticket_id=ticket_id,**output().model_dump(),model_identifier='offline-stored-model',
                    input_hash=input_hash(ticket),pipeline_version=pipeline_version(),analysis_token=uuid4(),analyzed_at=WHEN))
                await s.execute(update(TicketProcessing).where(TicketProcessing.ticket_id==ticket_id)
                    .values(status=status,attempt_count=2 if status=='failed' else 1,
                        last_error_code='provider_failed' if status=='failed' else None))

    async def test_post_commit_and_pending_get_use_durable_rows(self):
        ticket_id=await self.submit()
        self.assertEqual(await self.counts(),(1,1,1,0))
        self.assertRegex(ticket_id,r'^[0-9a-f]{20}$')
        async with self.sessions() as s:
            metadata=await s.get(TicketIngestion,ticket_id);state=await s.get(TicketProcessing,ticket_id)
            self.assertEqual((metadata.source,metadata.origin,metadata.idempotency_key),('api','client-a','stable-request-1'))
            self.assertNotIn(KEY_A,metadata.origin);self.assertEqual((state.status,state.attempt_count),('pending',0))
        read=await self.client.get('/intake/tickets/'+ticket_id,headers=headers())
        self.assertEqual(read.status_code,200)
        self.assertIsNone(read.json()['analysis']);self.assertEqual(read.json()['processing_status'],'pending')
        self.mocks[1].assert_not_called();self.mocks[2].assert_not_awaited()
        self.assertEqual(self.redis.values,{})

    async def test_same_key_replay_200_and_changed_payload_409(self):
        first=await self.submit()
        retry=await self.client.post('/intake/tickets',headers=headers(),json=payload())
        self.assertEqual(retry.status_code,200);self.assertTrue(retry.json()['replayed'])
        self.assertEqual(retry.json()['ticket_id'],first)
        changed=await self.client.post('/intake/tickets',headers=headers(),json=payload(body='Changed body'))
        self.assertEqual(changed.status_code,409);self.assertEqual(await self.counts(),(1,1,1,0))

    async def test_concurrent_http_retries_create_one_ticket(self):
        responses=await asyncio.gather(*[self.client.post('/intake/tickets',headers=headers(),json=payload()) for _ in range(4)])
        self.assertEqual(sorted(r.status_code for r in responses),[200,200,200,201])
        self.assertEqual(len({r.json()['ticket_id'] for r in responses}),1)
        self.assertEqual(await self.counts(),(1,1,1,0))

    async def test_external_reference_conflict_is_scoped(self):
        await self.submit(external_id='upstream-1')
        conflict=await self.client.post('/intake/tickets',headers=headers(retry='different'),json=payload(external_id='upstream-1'))
        self.assertEqual(conflict.status_code,409)
        other=await self.client.post('/intake/tickets',headers=headers(key=KEY_B),json=payload(external_id='upstream-1'))
        self.assertEqual(other.status_code,201);self.assertEqual(await self.counts(),(2,2,2,0))

    async def test_cross_integration_get_and_fake_origin_are_denied(self):
        first=await self.submit()
        denied=await self.client.get('/intake/tickets/'+first,headers={**headers(key=KEY_B),'X-Integration-Origin':'client-a'})
        missing=await self.client.get('/intake/tickets/'+'f'*20,headers=headers(key=KEY_B))
        self.assertEqual((denied.status_code,missing.status_code),(404,404))
        self.assertEqual(denied.json(),missing.json())
        self.redis.mget.assert_not_awaited();self.redis.set.assert_not_awaited()

    async def test_same_retry_identity_is_isolated_between_integrations(self):
        first=await self.submit()
        other=await self.client.post('/intake/tickets',headers=headers(key=KEY_B),json=payload())
        self.assertEqual(other.status_code,201);second=other.json()['ticket_id']
        self.assertNotEqual(first,second)
        for key,owned,unowned in ((KEY_A,first,second),(KEY_B,second,first)):
            self.assertEqual((await self.client.get('/intake/tickets/'+owned,headers=headers(key=key))).status_code,200)
            self.assertEqual((await self.client.get('/intake/tickets/'+unowned,headers=headers(key=key))).status_code,404)

    async def test_other_source_with_same_origin_is_not_an_api_submission(self):
        stored=await self.service.ingest(intake(),context(source='website',origin='client-a'))
        read=await self.client.get('/intake/tickets/'+stored.ticket_id,headers=headers())
        self.assertEqual(read.status_code,404)

    async def test_rejected_auth_and_payload_do_not_write(self):
        for h,data,code in (({},payload(),401),(headers(key='invalid'),payload(),401),
                (headers(),payload(from_email='invalid'),422),(headers(),payload(origin='client-b'),422),
                ({'X-API-Key':KEY_A},payload(),422)):
            response=await self.client.post('/intake/tickets',headers=h,json=data)
            self.assertEqual(response.status_code,code)
        with patch.object(settings,'api_integrations',None):
            self.assertEqual((await self.client.post('/intake/tickets',headers=headers(),json=payload())).status_code,503)
        self.assertEqual(await self.counts(),(0,0,0,0))

    async def test_completed_analysis_read_is_sql_backed_and_reusable(self):
        ticket_id=await self.submit();await self.store_analysis(ticket_id)
        first=await self.client.get('/intake/tickets/'+ticket_id,headers=headers())
        self.assertEqual(first.status_code,200)
        self.assertEqual(first.json()['analysis'],output().model_dump())
        self.assertEqual(first.json()['analyzed_at'],'2026-10-19T00:00:00Z')
        self.assertEqual(first.json()['processing_status'],'completed')
        self.assertIn(_key(ticket_id),self.redis.values)
        second=await self.client.get('/intake/tickets/'+ticket_id,headers=headers())
        self.assertEqual(second.json(),first.json())
        self.mocks[1].assert_not_called();self.mocks[2].assert_not_awaited()

    async def test_failed_processing_retains_prior_analysis_and_attempts(self):
        ticket_id=await self.submit();await self.store_analysis(ticket_id,status='failed')
        read=await self.client.get('/intake/tickets/'+ticket_id,headers=headers())
        self.assertEqual(read.status_code,200)
        self.assertEqual(read.json()['processing_status'],'failed')
        self.assertEqual(read.json()['last_error_code'],'provider_failed')
        self.assertIsNotNone(read.json()['analysis']);self.assertEqual(read.json()['attempt_count'],2)
        replay=await self.client.post('/intake/tickets',headers=headers(),json=payload())
        self.assertEqual(replay.status_code,200);self.assertEqual(replay.json()['processing_status'],'failed')

    async def test_redis_unavailable_still_returns_durable_analysis(self):
        ticket_id=await self.submit();await self.store_analysis(ticket_id);self.redis.unavailable=True
        read=await self.client.get('/intake/tickets/'+ticket_id,headers=headers())
        self.assertEqual(read.status_code,200);self.assertEqual(read.json()['analysis'],output().model_dump())
        self.mocks[1].assert_not_called();self.mocks[2].assert_not_awaited()

    async def test_stale_pipeline_analysis_is_not_misrepresented(self):
        ticket_id=await self.submit();await self.store_analysis(ticket_id)
        async with self.sessions() as s:
            async with s.begin():
                await s.execute(update(TicketAnalysis).where(TicketAnalysis.ticket_id==ticket_id).values(pipeline_version='0'*64))
        read=await self.client.get('/intake/tickets/'+ticket_id,headers=headers())
        self.assertEqual(read.json()['processing_status'],'completed')
        self.assertIsNone(read.json()['analysis']);self.assertIsNone(read.json()['analyzed_at'])

    async def test_repeatable_snapshot_pairs_analysis_and_timestamp_during_reanalysis(self):
        ticket_id=await self.submit();await self.store_analysis(ticket_id)
        original=AnalysisReader.get_many;updated=False
        async def concurrent(reader,tickets,**kwargs):
            nonlocal updated
            outputs=await original(reader,tickets,**kwargs)
            if not updated:
                updated=True
                async with self.sessions() as s:
                    async with s.begin():
                        await s.execute(update(TicketAnalysis).where(TicketAnalysis.ticket_id==ticket_id)
                            .values(summary='New stored result',analysis_token=uuid4(),analyzed_at=WHEN+timedelta(hours=1)))
            return outputs
        with patch.object(AnalysisReader,'get_many',new=concurrent):
            first=await self.client.get('/intake/tickets/'+ticket_id,headers=headers())
        self.assertEqual(first.status_code,200)
        self.assertEqual(first.json()['analysis']['summary'],output().summary)
        self.assertEqual(first.json()['analyzed_at'],'2026-10-19T00:00:00Z')
        following=await self.client.get('/intake/tickets/'+ticket_id,headers=headers())
        self.assertEqual(following.json()['analysis']['summary'],'New stored result')
        self.assertEqual(following.json()['analyzed_at'],'2026-10-19T01:00:00Z')

    async def test_http_pending_failure_rolls_back_and_same_token_can_retry(self):
        with patch.object(AnalysisRepository,'ensure_pending',new_callable=AsyncMock,
                          side_effect=SQLAlchemyError('PRIVATE_FAILURE_DETAIL')):
            response=await self.client.post('/intake/tickets',headers=headers(),json=payload())
        self.assertEqual(response.status_code,503);self.assertNotIn('PRIVATE_FAILURE_DETAIL',response.text)
        self.assertEqual(await self.counts(),(0,0,0,0))
        await self.submit();self.assertEqual(await self.counts(),(1,1,1,0))

    async def test_http_commit_failure_has_no_partial_submission(self):
        async with self.sessions() as sample: sync_class=type(sample.sync_session)
        def abort(s):
            s.flush()
            self.assertEqual(s.scalar(select(func.count()).select_from(TicketIngestion)),1)
            raise SQLAlchemyError('PRIVATE_COMMIT_FAILURE')
        event.listen(sync_class,'before_commit',abort)
        try:
            response=await self.client.post('/intake/tickets',headers=headers(),json=payload())
        finally: event.remove(sync_class,'before_commit',abort)
        self.assertEqual(response.status_code,503);self.assertNotIn('PRIVATE_COMMIT_FAILURE',response.text)
        self.assertEqual(await self.counts(),(0,0,0,0))

    async def test_new_api_does_not_modify_legacy_ticket_or_analysis(self):
        async with self.sessions() as s:
            async with s.begin():
                s.add(Ticket(id='ticket_901',**intake().model_dump(exclude={'occurred_at','external_id'}),created_at=WHEN))
                await s.flush();await AnalysisRepository(s).ensure_pending('ticket_901')
        await self.store_analysis('ticket_901')
        async def fingerprint():
            async with self.sessions() as s:
                return [await s.scalar(text(f"SELECT md5(row_to_json(t)::text) FROM {table} t WHERE {key}='ticket_901'"))
                    for table,key in (('tickets','id'),('ticket_processing','ticket_id'),('ticket_analyses','ticket_id'))]
        before=await fingerprint();await self.submit()
        denied=await self.client.get('/intake/tickets/ticket_901',headers=headers())
        self.assertEqual(denied.status_code,404);self.assertEqual(await fingerprint(),before)
