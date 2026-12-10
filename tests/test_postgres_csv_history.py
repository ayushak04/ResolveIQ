"""Read-only owner-scoped history evidence on guarded disposable PostgreSQL."""
from datetime import datetime, timezone, timedelta
import json
import os
import unittest
from unittest.mock import patch
from uuid import uuid4

import httpx
from pydantic import SecretStr
from sqlalchemy import select, update, delete, text, event

from app.main import app
from app.intake_security import APIIntegration
from app.routers.csv_intake import get_csv_read_service
from db.session import settings
from dtos.csv_import import CsvImportRegistration, CsvRowIdentity, CsvRowProblem
from dtos.csv_history import CsvHistoryQuery, CsvRowsQuery
from models.csv_import import CsvImport, CsvImportRow
from models.ingestion import TicketIngestion
from models.ticket import Ticket
from models.analysis import TicketAnalysis, TicketProcessing
from repositories.csv_import_repository import CsvImportRepository
from services.analysis_policy import input_hash, pipeline_version
from services.csv_import_service import CsvImportService
from services.csv_upload_service import CsvUploadService
from tests import test_postgres_csv_import as foundation_tests
from tests.test_csv_upload import VALID, LIMITS
from tests.test_ingestion import intake
from tests.test_intake_api import KEY_A, KEY_B, REGISTRY, headers

TEST_URL=os.environ.get('RESOLVEIQ_TEST_DATABASE_URL')
A,B=APIIntegration('client-a'),APIIntegration('client-b')
NOW=datetime(2026,11,1,tzinfo=timezone.utc)


@unittest.skipUnless(TEST_URL,'Use disposable PostgreSQL harness')
class PostgresCsvHistoryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await foundation_tests.PostgresCsvImportTests.asyncSetUp(self)
        self.service=CsvImportService(self.sessions,bounded_transactions=True)
        self.upload=CsvUploadService(self.service,LIMITS)
        self.registry=patch.object(settings,'api_integrations',SecretStr(json.dumps(REGISTRY)));self.registry.start()
        app.dependency_overrides[get_csv_read_service]=lambda:self.service
        self.client=httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://isolated')
        self.counter=0

    async def asyncTearDown(self):
        await self.client.aclose();app.dependency_overrides.clear();self.registry.stop()
        await foundation_tests.PostgresCsvImportTests.asyncTearDown(self)

    async def make(self,owner=A):
        self.counter+=1
        _,result=await self.upload.upload(owner,VALID.encode(),f'synthetic-{self.counter}.csv',f'op-{self.counter}')
        return result

    async def get(self,path='',key=KEY_A):
        return await self.client.get('/intake/csv-imports'+path,headers=headers(key=key))

    async def fingerprint(self):
        async with self.sessions() as s:
            result=[]
            for table,order in [('tickets','id'),('ticket_ingestion','ticket_id'),('ticket_processing','ticket_id'),
                ('ticket_analyses','ticket_id'),('csv_imports','id'),('csv_import_rows','import_id,row_number')]:
                result.append(await s.scalar(text(f"SELECT md5(coalesce(string_agg(md5(row_to_json(t)::text),'' ORDER BY {order}),'')) FROM {table} t")))
            return result

    async def test_owned_history_empty_and_other_owner_counts_do_not_leak(self):
        self.assertEqual((await self.get()).json()['items'],[])
        a,b=await self.make(),await self.make(B)
        response=await self.get();self.assertEqual(response.status_code,200,response.text)
        self.assertEqual([i['import_id'] for i in response.json()['items']],[a.import_id])
        self.assertNotIn(b.import_id,response.text)
        self.assertEqual(response.json()['items'][0]['accepted'],1)

    async def test_unknown_and_foreign_detail_rows_identical_404(self):
        b=await self.make(B)
        for tail in ('','/rows'):
            foreign=await self.get('/'+b.import_id+tail);missing=await self.get('/'+'0'*32+tail)
            self.assertEqual(foreign.status_code,404);self.assertEqual(foreign.json(),missing.json())

    async def test_keyset_equal_timestamps_both_directions(self):
        values=[await self.make() for _ in range(5)]
        await self.make(B)
        async with self.sessions() as s:
            async with s.begin():await s.execute(update(CsvImport).values(created_at=NOW))
        for direction in ('asc','desc'):
            query=CsvHistoryQuery(limit=2,direction=direction)
            actual=[]
            while True:
                result=await self.service.list_owned(A,query)
                self.assertLessEqual(len(result.items),2);actual.extend(i.import_id for i in result.items)
                if not result.has_more:break
                query=query.model_copy(update={'cursor':result.next_cursor})
            self.assertEqual(actual,sorted([v.import_id for v in values],reverse=direction=='desc'))

    async def test_cursor_cannot_cross_owner_or_filter_context(self):
        await self.make();await self.make()
        first=await self.get('?limit=1');cursor=first.json()['next_cursor']
        for suffix,key in [('?limit=1&cursor='+cursor,KEY_B),('?limit=2&cursor='+cursor,KEY_A),
                           ('?limit=1&direction=asc&cursor='+cursor,KEY_A)]:
            self.assertEqual((await self.get(suffix,key)).status_code,422)

    async def test_status_and_exclusive_utc_date_filters(self):
        a=await self.make()
        async with self.sessions() as s:
            async with s.begin():await s.execute(update(CsvImport).values(created_at=NOW))
        self.assertEqual(len((await self.get('?status=completed&created_from=2026-11-01T00:00:00Z&created_to=2026-11-02T00:00:00Z')).json()['items']),1)
        self.assertEqual((await self.get('?created_to=2026-11-01T00:00:00Z')).json()['items'],[])
        self.assertEqual((await self.get('?status=failed')).json()['items'],[])

    async def partial(self):
        record=await self.service.register(A,CsvImportRegistration(operation_key='partial',content_fingerprint='a'*64,filename='partial.csv'))
        claim=await self.service.claim(A,record.record.import_id)
        await self.service.set_total_rows(A,claim,5)
        await self.service.record_ticket(A,claim,CsvRowIdentity(row_number=1,row_fingerprint='1'*64),intake())
        await self.service.record_problem(A,claim,CsvRowProblem(row_number=2,row_fingerprint='2'*64,outcome='rejected',error_code='missing_required',error_fields=('body',)))
        await self.service.record_problem(A,claim,CsvRowProblem(row_number=3,row_fingerprint='3'*64,outcome='failed',error_code='storage_failed'))
        await self.service.fail(A,claim)
        return record.record.import_id

    async def test_partial_failed_missing_partition_and_receipt_pagination(self):
        import_id=await self.partial()
        detail=(await self.get('/'+import_id)).json()
        self.assertEqual([detail[k] for k in ('accepted','rejected','failed','unfinished','missing')],[1,1,1,3,2])
        page=(await self.get('/'+import_id+'/rows?limit=2')).json()
        self.assertEqual([r['row_number'] for r in page['items']],[1,2]);self.assertTrue(page['has_more'])
        self.assertEqual(page['next_after_row'],2)
        second=(await self.get('/'+import_id+'/rows?limit=2&after_row=2')).json()
        self.assertEqual([r['row_number'] for r in second['items']],[3]);self.assertFalse(second['has_more'])
        filtered=(await self.get('/'+import_id+'/rows?outcome=failed')).json()
        self.assertEqual([r['row_number'] for r in filtered['items']],[3])
        self.assertEqual(filtered['progress']['missing'],2)

    async def test_unknown_total_and_empty_rows(self):
        record=await self.service.register(A,CsvImportRegistration(operation_key='unknown',content_fingerprint='a'*64,filename='unknown.csv'))
        response=await self.get('/'+record.record.import_id+'/rows')
        self.assertEqual(response.status_code,200);p=response.json()['progress']
        self.assertIsNone(p['unfinished']);self.assertIsNone(p['missing']);self.assertEqual(response.json()['items'],[])

    async def test_completed_counts_no_missing(self):
        a=await self.make();d=(await self.get('/'+a.import_id)).json()
        self.assertEqual([d[k] for k in ('accepted','rejected','failed','unfinished','missing')],[1,0,0,0,0])

    async def test_foreign_source_missing_provenance_or_processing_fail_closed(self):
        for damage in ('owner','source','state'):
            a=await self.make();ticket_id=a.rows[0].ticket_id
            async with self.sessions() as s:
                async with s.begin():
                    if damage=='owner':await s.execute(update(TicketIngestion).where(TicketIngestion.ticket_id==ticket_id).values(origin='client-b'))
                    if damage=='source':await s.execute(update(TicketIngestion).where(TicketIngestion.ticket_id==ticket_id).values(source='api'))
                    if damage=='state':await s.execute(delete(TicketProcessing).where(TicketProcessing.ticket_id==ticket_id))
            response=await self.get('/'+a.import_id+'/rows')
            self.assertEqual(response.status_code,503);self.assertNotIn(ticket_id,response.text)

    async def test_valid_analysis_with_failed_reanalysis_and_private_fields_omitted(self):
        a=await self.make();ticket_id=a.rows[0].ticket_id
        async with self.sessions() as s:
            async with s.begin():
                ticket=await s.get(Ticket,ticket_id)
                s.add(TicketAnalysis(ticket_id=ticket_id,priority='high',category='billing',sentiment='negative',
                    summary='PRIVATE_SUMMARY',tags=['PRIVATE_TAG'],model_identifier='mock',
                    input_hash=input_hash(ticket),pipeline_version=pipeline_version(),analysis_token=uuid4()))
                state=await s.get(TicketProcessing,ticket_id);state.status='failed';state.last_error_code='PRIVATE_ERROR'
        response=await self.get('/'+a.import_id+'/rows');self.assertEqual(response.status_code,200,response.text)
        p=response.json()['items'][0]['processing']
        self.assertEqual(p['status'],'failed');self.assertTrue(p['analysis_available']);self.assertEqual(p['analysis']['priority'],'high')
        self.assertEqual(p['last_error_code'],'processing_failed');self.assertNotIn('PRIVATE',response.text)

    async def test_stale_hash_and_pipeline_are_unavailable_without_reprocessing(self):
        a=await self.make();ticket_id=a.rows[0].ticket_id
        async with self.sessions() as s:
            async with s.begin():
                ticket=await s.get(Ticket,ticket_id)
                s.add(TicketAnalysis(ticket_id=ticket_id,priority='low',category='general',sentiment='neutral',summary='Synthetic',tags=[],
                    model_identifier='mock',input_hash='0'*64,pipeline_version=pipeline_version(),analysis_token=uuid4()))
        for changes in ({},{'input_hash':input_hash(ticket),'pipeline_version':'stale'}):
            if changes:
                async with self.sessions() as s:
                    async with s.begin():await s.execute(update(TicketAnalysis).values(**changes))
            p=(await self.get('/'+a.import_id+'/rows')).json()['items'][0]['processing']
            self.assertFalse(p['analysis_available']);self.assertIsNone(p['analysis'])

    async def test_reads_leave_all_six_tables_unchanged_and_never_issue_dml(self):
        a=await self.make();before=await self.fingerprint();statements=[]
        def capture(conn,cursor,sql,*args):statements.append(sql.strip().split()[0].upper())
        event.listen(self.engine.sync_engine,'before_cursor_execute',capture)
        try:
            for path in ('','/'+a.import_id,'/'+a.import_id+'/rows'):
                self.assertEqual((await self.get(path)).status_code,200)
        finally:event.remove(self.engine.sync_engine,'before_cursor_execute',capture)
        self.assertTrue(set(statements).issubset({'SELECT','SET'}),statements)
        self.assertEqual(await self.fingerprint(),before)

    async def test_page_query_count_is_constant_not_n_plus_one(self):
        for _ in range(5):await self.make()
        selects=[]
        def capture(conn,cursor,sql,*args):
            if sql.lstrip().upper().startswith('SELECT'):selects.append(sql)
        event.listen(self.engine.sync_engine,'before_cursor_execute',capture)
        try:result=await self.service.list_owned(A,CsvHistoryQuery(limit=3))
        finally:event.remove(self.engine.sync_engine,'before_cursor_execute',capture)
        self.assertEqual(len(result.items),3);self.assertTrue(result.has_more)
        self.assertEqual(len(selects),3)

    async def test_response_snapshot_survives_concurrent_import_change(self):
        a=await self.make();original=CsvImportRepository.counts
        async def change(repo,*args):
            async with self.sessions() as writer:
                async with writer.begin():await writer.execute(update(CsvImport).where(CsvImport.id==a.import_id).values(status='failed',total_rows=2))
            return await original(repo,*args)
        with patch.object(CsvImportRepository,'counts',change):first=await self.service.read_detail(A,a.import_id)
        self.assertEqual((first.status,first.total_rows,first.missing),('completed',1,0))
        second=await self.service.read_detail(A,a.import_id)
        self.assertEqual((second.status,second.total_rows,second.missing),('failed',2,1))

    async def test_changes_between_pages_are_live_not_offset_duplicates(self):
        values=[await self.make() for _ in range(3)]
        first=await self.service.list_owned(A,CsvHistoryQuery(limit=1))
        await self.make()  # newer insertion must not shift the old keyset boundary
        second=await self.service.list_owned(A,CsvHistoryQuery(limit=1,cursor=first.next_cursor))
        self.assertNotEqual(first.items[0].import_id,second.items[0].import_id)
        self.assertIn(second.items[0].import_id,[v.import_id for v in values])

    async def test_inconsistent_completed_progress_fails_without_repair(self):
        a=await self.make()
        async with self.sessions() as s:
            async with s.begin():await s.execute(delete(CsvImportRow).where(CsvImportRow.import_id==a.import_id))
        before=await self.fingerprint()
        response=await self.get('/'+a.import_id)
        self.assertEqual(response.status_code,503);self.assertNotIn(a.import_id,response.text)
        self.assertEqual(await self.fingerprint(),before)
