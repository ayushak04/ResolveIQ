"""CSV HTTP/coordinator evidence against a disposable, guarded PostgreSQL only."""
import asyncio
import json
import os
from datetime import timedelta
import unittest
from unittest.mock import AsyncMock, patch

import httpx
from pydantic import SecretStr
from sqlalchemy import event, select, func, text, update

from app.main import app
from app.intake_security import APIIntegration
from app.csv_limits import CsvUploadLimits, UploadAdmission
from app.routers.csv_intake import get_csv_upload_service, get_csv_limits, get_csv_admission
from db.session import settings
from models.csv_import import CsvImport, CsvImportRow
from models.ticket import Ticket
from models.ingestion import TicketIngestion
from models.analysis import TicketProcessing
from services.csv_import_service import CsvImportService, ImportClaimLost
from services.csv_upload_service import CsvUploadService, CsvUploadFailure
from tests import test_postgres_csv_import as foundation_tests
from tests.test_csv_import import identity
from tests.test_csv_upload import VALID, HEADER, LIMITS
from tests.test_intake_api import KEY_A, KEY_B, REGISTRY, headers

TEST_URL=os.environ.get('RESOLVEIQ_TEST_DATABASE_URL')
A,B=APIIntegration('client-a'),APIIntegration('client-b')


@unittest.skipUnless(TEST_URL,'Use guarded isolated PostgreSQL harness')
class PostgresCsvUploadTests(unittest.IsolatedAsyncioTestCase):
    counts=foundation_tests.PostgresCsvImportTests.counts

    async def asyncSetUp(self):
        await foundation_tests.PostgresCsvImportTests.asyncSetUp(self)
        self.service=CsvImportService(self.sessions,bounded_transactions=True)
        self.upload=CsvUploadService(self.service,LIMITS)
        self.registry=patch.object(settings,'api_integrations',SecretStr(json.dumps(REGISTRY)))
        self.registry.start()
        app.dependency_overrides.update({get_csv_upload_service:lambda:self.upload,
            get_csv_limits:lambda:LIMITS,get_csv_admission:lambda:self.admission})
        self.admission=UploadAdmission(LIMITS)
        self.client=httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://isolated')

    async def asyncTearDown(self):
        await self.client.aclose();app.dependency_overrides.clear();self.registry.stop()
        await foundation_tests.PostgresCsvImportTests.asyncTearDown(self)

    async def post(self,data=VALID,key='upload-one',owner=KEY_A):
        return await self.client.post('/intake/csv-imports',headers=headers(key=owner,retry=key),
            files={'file':('synthetic.csv',data.encode(),'text/csv')})

    async def test_http_partial_success_persists_exact_associations_pending_no_analysis(self):
        raw=VALID+'bad,width\n'+VALID.split('\n')[1]+'\n'
        response=await self.post(raw)
        self.assertEqual(response.status_code,201,response.text)
        body=response.json();self.assertEqual((body['accepted'],body['rejected'],body['unfinished']),(2,1,0))
        self.assertEqual(body['status'],'completed_with_errors')
        self.assertEqual(await self.counts(),(1,3,2,2,2,0))
        async with self.sessions() as session:
            rows=(await session.execute(select(CsvImportRow,TicketIngestion,TicketProcessing)
                .join(TicketIngestion,CsvImportRow.ticket_id==TicketIngestion.ticket_id)
                .join(TicketProcessing,TicketIngestion.ticket_id==TicketProcessing.ticket_id))).all()
            self.assertEqual(len(rows),2)
            for receipt,provenance,state in rows:
                self.assertEqual((provenance.source,provenance.origin,state.status),('csv','client-a','pending'))
                self.assertEqual(provenance.idempotency_key,f'csv-v1:{body["import_id"]}:{receipt.row_number}')

    async def test_http_replay_and_conflict_preserve_ids_and_receipt_timestamps(self):
        one=await self.post();before=await self.counts()
        async with self.sessions() as s:stamp=await s.scalar(select(CsvImportRow.updated_at))
        two=await self.post();conflict=await self.post(VALID.replace('Test body','Changed'))
        self.assertEqual((one.status_code,two.status_code,conflict.status_code),(201,200,409))
        self.assertEqual(one.json()['rows'],two.json()['rows'])
        self.assertEqual(await self.counts(),before)
        async with self.sessions() as s:self.assertEqual(await s.scalar(select(CsvImportRow.updated_at)),stamp)

    async def test_owner_isolation_and_equal_keys_under_different_owners(self):
        one=await self.post();two=await self.post(owner=KEY_B)
        self.assertEqual((one.status_code,two.status_code),(201,201))
        self.assertNotEqual(one.json()['import_id'],two.json()['import_id'])
        from services.csv_import_service import ImportNotFound
        with self.assertRaises(ImportNotFound):await self.service.snapshot(B,one.json()['import_id'])
        for owner,other in ((B,one),(A,two)):
            with self.assertRaises(ImportNotFound):await self.service.claim(owner,other.json()['import_id'])

    async def test_all_invalid_is_completed_with_errors_and_no_tickets(self):
        r=await self.post(HEADER+'A,B,C,not-an-email\n')
        self.assertEqual(r.status_code,201);self.assertEqual(r.json()['rejected'],1)
        self.assertEqual(await self.counts(),(1,1,0,0,0,0))

    async def test_late_structural_error_and_resource_failure_write_nothing(self):
        for data in (VALID+'"unfinished',VALID+'x'*50_001):
            r=await self.post(data)
            self.assertIn(r.status_code,(413,422));self.assertEqual(await self.counts(),(0,0,0,0,0,0))

    async def test_external_id_conflicts_within_and_across_imports(self):
        raw=HEADER.strip()+',external_id\nA,B,C,test@example.com,external-one\n'
        first=await self.post(raw+raw.split('\n')[1]+'\n')
        second=await self.post(raw,key='independent-import')
        self.assertEqual(first.status_code,201);self.assertEqual(first.json()['accepted'],1)
        self.assertEqual(first.json()['rows'][1]['error_code'],'external_id_conflict')
        self.assertEqual(second.json()['rows'][0]['error_code'],'external_id_conflict')
        self.assertEqual(await self.counts(),(2,3,1,1,1,0))

    async def test_uncertain_commit_preserved_and_retry_continues_without_duplicate(self):
        original=self.service.record_ticket
        calls=0
        async def lost_reply(*args):
            nonlocal calls
            calls+=1
            receipt=await original(*args)
            if calls==1:raise ConnectionError('PRIVATE_LOST_COMMIT_REPLY')
            return receipt
        raw=VALID+VALID.split('\n')[1]+'\n'
        with patch.object(self.service,'record_ticket',side_effect=lost_reply):
            first=await self.post(raw)
        self.assertEqual(first.status_code,503)
        self.assertEqual(first.json()['detail']['progress']['accepted'],1)
        self.assertEqual(await self.counts(),(1,1,1,1,1,0))
        second=await self.post(raw)
        self.assertEqual(second.status_code,200);self.assertTrue(second.json()['resumed'])
        self.assertEqual(await self.counts(),(1,2,2,2,2,0))

    async def test_failed_receipt_can_retry_to_accepted_and_counts_are_truthful(self):
        with patch.object(self.service,'record_ticket',side_effect=RuntimeError('Synthetic outage')):
            first=await self.post()
        p=first.json()['detail']['progress']
        self.assertEqual((p['accepted'],p['failed'],p['unfinished']),(0,1,1))
        second=await self.post()
        self.assertEqual(second.status_code,200);self.assertEqual(second.json()['failed'],0)
        self.assertEqual(await self.counts(),(1,1,1,1,1,0))

    async def test_receipt_insert_failure_rolls_back_ticket_pending_and_provenance(self):
        def reject(*args):raise RuntimeError('Synthetic receipt failure')
        event.listen(CsvImportRow,'before_insert',reject)
        try:r=await self.post()
        finally:event.remove(CsvImportRow,'before_insert',reject)
        self.assertEqual(r.status_code,503)
        self.assertEqual(await self.counts(),(1,0,0,0,0,0))
        retry=await self.post();self.assertEqual(retry.status_code,200)
        self.assertEqual(await self.counts(),(1,1,1,1,1,0))

    async def test_concurrent_uploads_one_import_and_one_ticket(self):
        outcomes=await asyncio.gather(self.upload.upload(A,VALID.encode(),'one.csv','shared'),
            self.upload.upload(A,VALID.encode(),'two.csv','shared'),return_exceptions=True)
        for value in outcomes:
            if isinstance(value,CsvUploadFailure):self.assertEqual(value.status,409)
            else:self.assertIn(value[0],(200,201))
        self.assertTrue(any(not isinstance(v,Exception) for v in outcomes))
        self.assertEqual(await self.counts(),(1,1,1,1,1,0))

    async def test_expiry_during_rejection_flush_rolls_back_receipt(self):
        from tests.test_csv_import import registration,problem
        registered=await self.service.register(A,registration())
        claim=await self.service.claim(A,registered.record.import_id)
        original=self.service._fenced;calls=0
        async def expired(*args):
            nonlocal calls
            calls+=1
            if calls==2:
                session=args[0]
                await session.execute(update(CsvImport).where(CsvImport.id==claim.import_id)
                    .values(lease_expires_at=func.clock_timestamp()-timedelta(seconds=1)))
            return await original(*args)
        with patch.object(self.service,'_fenced',side_effect=expired):
            with self.assertRaises(ImportClaimLost):await self.service.record_problem(A,claim,problem())
        self.assertEqual(await self.counts(),(1,0,0,0,0,0))

    async def test_timeouts_are_csv_local_and_transaction_scoped(self):
        async with self.sessions() as s:
            async with s.begin():before=await s.scalar(text('SHOW statement_timeout'))
            async with self.service._transaction(s):
                self.assertEqual(await s.scalar(text('SHOW statement_timeout')),'5s')
                self.assertEqual(await s.scalar(text('SHOW lock_timeout')),'1s')
            async with s.begin():self.assertEqual(await s.scalar(text('SHOW statement_timeout')),before)

    async def test_resume_after_external_id_rejection_does_not_reprocess_terminal_row(self):
        raw=HEADER.strip()+',external_id\nA,B,C,test@example.com,duplicate\nA,B,C,test@example.com,duplicate\nA,B,C,test@example.com,last\n'
        original=self.service.record_ticket
        async def interrupted(owner,claim,identity,data):
            if identity.row_number==3:raise RuntimeError('Synthetic interruption after rejection')
            return await original(owner,claim,identity,data)
        with patch.object(self.service,'record_ticket',side_effect=interrupted):first=await self.post(raw)
        self.assertEqual(first.status_code,503)
        self.assertEqual(first.json()['detail']['progress']['rejected'],1)
        retry=await self.post(raw)
        self.assertEqual(retry.status_code,200,retry.text)
        self.assertEqual((retry.json()['accepted'],retry.json()['rejected'],retry.json()['failed']),(2,1,0))
        self.assertEqual(await self.counts(),(1,3,2,2,2,0))

    async def test_upload_lock_wait_timeout_does_not_steal_claim(self):
        from tests.test_csv_import import registration
        item=await self.service.register(A,registration())
        async with self.sessions() as locker:
            async with locker.begin():
                await locker.scalar(select(CsvImport).where(CsvImport.id==item.record.import_id).with_for_update())
                from sqlalchemy.exc import DBAPIError
                with self.assertRaises(DBAPIError):await self.service.claim(A,item.record.import_id)
        record=await self.service.get_owned(A,item.record.import_id)
        self.assertEqual(record.status,'registered')

    async def test_legacy_ticket_api_and_old_analysis_remain_unchanged(self):
        from tests.test_ingestion import intake,context
        from services.ingestion_service import IngestionService
        legacy=await IngestionService(self.sessions).ingest(intake(),context())
        async with self.sessions() as s:
            async with s.begin():
                await s.execute(text("INSERT INTO ticket_analyses(ticket_id,priority,category,sentiment,summary,tags,model_identifier,input_hash,pipeline_version,analysis_token) VALUES (:id,'low','general','neutral','Synthetic retained analysis',ARRAY[]::varchar[],'mock',:hash,:hash,gen_random_uuid())"),{'id':legacy.ticket_id,'hash':'a'*64})
            async with s.begin():
                before=await s.scalar(text("SELECT md5(row_to_json(t)::text) FROM tickets t WHERE id=:id"),{'id':legacy.ticket_id})
                old_analysis=await s.scalar(text('SELECT md5(row_to_json(a)::text) FROM ticket_analyses a WHERE ticket_id=:id'),{'id':legacy.ticket_id})
        self.assertEqual((await self.post()).status_code,201)
        async with self.sessions() as s:
            self.assertEqual(await s.scalar(text('SELECT md5(row_to_json(t)::text) FROM tickets t WHERE id=:id'),{'id':legacy.ticket_id}),before)
            self.assertEqual(await s.scalar(text('SELECT md5(row_to_json(a)::text) FROM ticket_analyses a WHERE ticket_id=:id'),{'id':legacy.ticket_id}),old_analysis)
