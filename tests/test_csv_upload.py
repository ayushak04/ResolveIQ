"""Offline CSV v1, bounded transport, coordinator, admission and privacy tests."""
import asyncio
import csv
from dataclasses import replace
from datetime import datetime, timezone
import hashlib
import io
import json
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

import httpx
from pydantic import SecretStr, ValidationError
from starlette.datastructures import Headers
from starlette.requests import Request, ClientDisconnect
from starlette.formparsers import MultiPartParser

from app.main import app
from app.csv_limits import CsvUploadLimits, UploadAdmission
from app.intake_security import APIIntegration
from app.routers.csv_intake import (get_csv_limits, get_csv_admission, get_csv_upload_service,
                                   receive_file, CompleteMultipartParser)
from db.session import settings
from dtos.csv_import import CsvImportView, CsvRegistrationResult, CsvRowReceipt
from dtos.csv_upload import CsvUploadResponse
from services.csv_parser import CsvInputError, parse_csv, fingerprint, FIELDS
from services.csv_upload_service import CsvUploadService, CsvUploadFailure
from services.csv_import_service import ImportConflict, ImportClaimLost, ImportBusy
from services.ingestion_service import ExternalIdConflict
from tests.test_ingestion import UTC_OVERFLOWS
from tests.test_intake_api import KEY_A, KEY_B, REGISTRY, headers

LIMITS = CsvUploadLimits(_env_file=None)
HEADER = ','.join(FIELDS[:4]) + '\n'
VALID = HEADER + 'Synthetic request,Test body,Test Sender,test@example.com\n'
OWNER = APIIntegration('client-a')
NOW = datetime.now(timezone.utc)


def mixed_timestamps(timestamp):
    return ('subject,body,from_name,from_email,occurred_at\n'
            f'Bad,PRIVATE_BODY,C,test@example.com,{timestamp}\n'
            'A,B,C,test@example.com,2026-01-01T05:30:00+05:30\n')


def view(**changes):
    return CsvImportView(**dict(dict(import_id='a'*32, origin='client-a', filename='test.csv',
        status='completed', total_rows=1, accepted=1, rejected=0, failed=0, unfinished=0,
        created_at=NOW, updated_at=NOW), **changes))


def result(**changes):
    return CsvUploadResponse(**dict(dict(import_id='a'*32, filename='test.csv', status='completed',
        replayed=False, resumed=False, total_rows=1, accepted=1, rejected=0, failed=0,
        unfinished=0, rows=[]), **changes))


def foundation():
    return Mock(resolve_operation=AsyncMock(return_value=None),
        register=AsyncMock(return_value=CsvRegistrationResult(view(status='registered'), False)),
        claim=AsyncMock(return_value=SimpleNamespace(token='server-only')),
        set_total_rows=AsyncMock(), record_ticket=AsyncMock(), record_problem=AsyncMock(),
        renew=AsyncMock(return_value=SimpleNamespace(token='renewed')), fail=AsyncMock(),
        resolved_rows=AsyncMock(return_value={}),
        finalize=AsyncMock(), snapshot=AsyncMock(return_value=(view(), [
            CsvRowReceipt('a'*32,1,'accepted','b'*20,None,(),False)])))


class ParserTests(unittest.TestCase):
    def parse(self, value=VALID, limits=LIMITS):
        return parse_csv(value.encode('utf-8'), limits)

    def test_valid_normalization(self):
        row=self.parse(HEADER+'  Test  , Body , Sender ,test@example.com\n')[0]
        self.assertEqual((row.ticket.subject,row.ticket.body,row.ticket.from_name),('Test','Body','Sender'))
        self.assertEqual(row.identity.row_number,1)

    def test_bom_and_header_normalization(self):
        self.assertIsNotNone(self.parse('\ufeff Subject ,BODY,from_name,from_email\nA,B,C,test@example.com\n')[0].ticket)

    def test_quoted_multiline_and_escaped_quotes(self):
        row=self.parse(HEADER+'"a,b","line1\r\nline2 ""quoted""",Sender,test@example.com\r\n')[0]
        self.assertEqual(row.ticket.body,'line1\r\nline2 "quoted"')

    def test_exact_retry_hashes_stable(self):
        self.assertEqual(self.parse(),self.parse())
        self.assertEqual(fingerprint(VALID.encode()),hashlib.sha256(VALID.encode()).hexdigest())
        self.assertNotEqual(fingerprint(VALID.encode()),fingerprint(VALID.replace('\n','\r\n').encode()))

    def test_logical_numbering_includes_blanks_and_wrong_width(self):
        rows=self.parse(VALID+'\nwrong,width\n'+VALID.split('\n')[1]+'\n')
        self.assertEqual([r.identity.row_number for r in rows],[1,2,3,4])
        self.assertEqual([r.error_code for r in rows],[None,'invalid_row','invalid_row',None])

    def test_required_headers_unknown_duplicate_and_ai_fields(self):
        for h in ('subject,body,from_email','subject,body,from_name,from_email, SUBJECT',
                  HEADER.strip()+',priority',HEADER.strip()+',origin',HEADER.strip()+',api_key'):
            with self.subTest(header=h),self.assertRaises(CsvInputError):self.parse(h+'\nA,B,C,D\n')

    def test_empty_header_only_whitespace_files(self):
        for text in ('','   ','\n',HEADER,HEADER+'   '):
            # A spaces-only DATA row is a rejected row, not an absent record.
            if text==HEADER+'   ':self.assertEqual(self.parse(text)[0].error_code,'invalid_row')
            else:
                with self.subTest(text=text),self.assertRaises(CsvInputError):self.parse(text)

    def test_invalid_encoding_and_nul_are_file_errors(self):
        for data in (b'\xff',b'\xff\xfeA\x00',VALID.encode()+b'\x00'):
            with self.assertRaises(CsvInputError):parse_csv(data,LIMITS)

    def test_malformed_quotes_anywhere_reject_entire_file(self):
        for bad in ('a"b,c,d,e','"a"oops,b,c,d','"unterminated,b,c,d'):
            with self.subTest(bad=bad),self.assertRaises(CsvInputError):self.parse(VALID+bad)

    def test_missing_blank_invalid_fields_and_no_pii_errors(self):
        for row in (',B,C,test@example.com','A, ,C,test@example.com','A,B, ,test@example.com','A,B,C,PRIVATE_INVALID_EMAIL'):
            parsed=self.parse(HEADER+row)[0]
            self.assertIsNone(parsed.ticket);self.assertIsNotNone(parsed.error_code)
            self.assertNotIn('PRIVATE',repr((parsed.error_code,parsed.error_fields)))

    def test_optional_blanks_and_utc(self):
        h=','.join(FIELDS)+'\n'
        one=self.parse(h+'A,B,C,test@example.com,,\n')[0].ticket
        self.assertIsNone(one.occurred_at);self.assertIsNone(one.external_id)
        two=self.parse(h+'A,B,C,test@example.com,2026-10-31T10:00:00+05:30,ref-001\n')[0].ticket
        self.assertEqual(two.occurred_at.hour,4);self.assertEqual(two.occurred_at.minute,30)
        self.assertEqual(two.external_id,'ref-001')

    def test_naive_invalid_and_numeric_timestamps_rejected(self):
        for value in ('2026-10-31T10:00:00','nonsense','12345','x'*65):
            row=self.parse(','.join(FIELDS)+'\nA,B,C,test@example.com,'+value+',\n')[0]
            self.assertEqual(row.error_fields,('occurred_at',))

    def test_bad_timestamp_only_rejects_its_own_row(self):
        for timestamp in UTC_OVERFLOWS + ('malformed', '2026-01-01T00:00:00'):
            with self.subTest(timestamp=timestamp):
                bad, good = self.parse(mixed_timestamps(timestamp))
                self.assertIsNone(bad.ticket)
                self.assertEqual((bad.error_code, bad.error_fields), ('invalid_value', ('occurred_at',)))
                self.assertEqual((bad.identity.row_number, good.identity.row_number), (1, 2))
                self.assertEqual(good.ticket.occurred_at, datetime(2026, 1, 1, tzinfo=timezone.utc))
                # CSV row identity uses the original field text, even for equivalent offsets.
                self.assertEqual(good.identity.row_fingerprint,
                    'd70086a40009341b91a5a44a53c448997a2f8539173c94427e6a43d4e1cb66ca')

    def test_canonical_oversize_is_row_rejection(self):
        row=self.parse(HEADER+'x'*501+',B,C,test@example.com\n')[0]
        self.assertEqual(row.error_fields,('subject',))

    def test_resource_bounds_and_global_csv_setting_unchanged(self):
        before=csv.field_size_limit()
        for data,limit in [(VALID,LIMITS.model_copy(update={'file_bytes':3})),
            (VALID+VALID.split('\n')[1],LIMITS.model_copy(update={'max_rows':1})),
            (VALID+','.join(['x']*33),LIMITS),
            (HEADER+'a,'+'x'*50_001+',C,test@example.com',LIMITS)]:
            with self.assertRaises(CsvInputError) as exc:self.parse(data,limit)
            self.assertEqual(exc.exception.status,413)
        self.assertEqual(csv.field_size_limit(),before)

    def test_formula_and_leading_zero_are_inert_text(self):
        row=self.parse(HEADER+'=SUM(A1),000123,C,test@example.com')[0]
        self.assertEqual(row.ticket.subject,'=SUM(A1)');self.assertEqual(row.ticket.body,'000123')

    def test_limits_validation(self):
        for values in ({'max_rows':501},{'active_uploads':3},{'file_bytes':3000000},
                       {'file_bytes':100,'envelope_bytes':50},{'receive_seconds':0}):
            with self.assertRaises(ValidationError):CsvUploadLimits(_env_file=None,**values)

    def test_legitimate_writer_output_and_boundary_fields(self):
        values=['ordinary','a,b','a"b','"','line1\nline2','line1\r\nline2',' =SUM(A1) ']
        buf=io.StringIO(newline='');writer=csv.writer(buf);writer.writerow(FIELDS[:4])
        for value in values:writer.writerow([value,value,'Sender','test@example.com'])
        rows=self.parse(buf.getvalue())
        self.assertEqual([r.ticket.body for r in rows],[v.strip() for v in values])
        boundary=HEADER+'x'*500+','+'x'*50_000+','+'n'*200+',test@example.com\n'
        self.assertIsNotNone(self.parse(boundary)[0].ticket)

    def test_exact_row_ceiling(self):
        row=VALID.split('\n')[1]+'\n'
        self.assertEqual(len(self.parse(HEADER+row*500)),500)
        with self.assertRaises(CsvInputError) as e:self.parse(HEADER+row*501)
        self.assertEqual(e.exception.status,413)


class AdmissionTests(unittest.TestCase):
    def test_per_owner_global_release_and_rate(self):
        now=[0.0];limit=CsvUploadLimits(_env_file=None,attempts_per_minute=1)
        gate=UploadAdmission(limit,clock=lambda:now[0])
        with gate.enter('a'):
            with self.assertRaises(CsvInputError):
                with gate.enter('a'):pass
            with gate.enter('b'):
                with self.assertRaises(CsvInputError):
                    with gate.enter('c'):pass
        self.assertEqual(gate.active,0)
        with self.assertRaises(CsvInputError):
            with gate.enter('a'):pass
        now[0]=61
        with gate.enter('a'):pass

    def test_registry_rotation_does_not_grow_state(self):
        gate=UploadAdmission(LIMITS)
        for i in range(32):
            with gate.enter(str(i)):pass
        with self.assertRaises(CsvInputError):
            with gate.enter('33'):pass
        self.assertEqual(len(gate.entries),32)


class CoordinatorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.repo=foundation();self.service=CsvUploadService(self.repo,LIMITS)

    async def test_new_and_no_provider_dependencies(self):
        code,body=await self.service.upload(OWNER,VALID.encode(),'test.csv','one')
        self.assertEqual(code,201);self.assertEqual(body.accepted,1)
        self.repo.record_ticket.assert_awaited_once();self.repo.finalize.assert_awaited_once()

    async def test_completed_replay_does_not_parse_claim_or_write(self):
        self.repo.resolve_operation.return_value=CsvRegistrationResult(view(),True)
        with patch('services.csv_upload_service.parse_csv',side_effect=AssertionError('No parse')):
            code,res=await self.service.upload(OWNER,VALID.encode(),'other.csv','one')
        self.assertEqual(code,200);self.assertTrue(res.replayed);self.assertFalse(res.resumed)
        self.repo.claim.assert_not_awaited();self.repo.record_ticket.assert_not_awaited()

    async def test_changed_content_conflict_before_parse(self):
        self.repo.resolve_operation.side_effect=ImportConflict()
        with self.assertRaises(CsvUploadFailure) as e:
            await self.service.upload(OWNER,b'invalid csv','test.csv','one')
        self.assertEqual(e.exception.status,409);self.repo.register.assert_not_awaited()

    async def test_structural_failure_does_not_register(self):
        with self.assertRaises(CsvInputError):await self.service.upload(OWNER,b'bad','test.csv','one')
        self.repo.register.assert_not_awaited()

    async def test_invalid_row_and_external_conflict_become_receipts(self):
        await self.service.upload(OWNER,(HEADER+'A,B,C,invalid').encode(),'test.csv','one')
        self.assertEqual(self.repo.record_problem.await_args.args[-1].outcome,'rejected')
        self.repo.record_ticket.side_effect=ExternalIdConflict()
        await self.service.upload(OWNER,VALID.encode(),'test.csv','two')
        self.assertEqual(self.repo.record_problem.await_args.args[-1].error_code,'external_id_conflict')

    async def test_resume_and_renewal(self):
        self.repo.register.return_value=CsvRegistrationResult(view(status='failed'),True)
        times=iter([0,16,16,16,17])
        self.service.clock=lambda:next(times)
        code,body=await self.service.upload(OWNER,VALID.encode(),'test.csv','one')
        self.assertEqual(code,200);self.assertTrue(body.resumed);self.repo.renew.assert_awaited_once()

    async def test_busy_and_stale_claim_do_not_mark_other_worker_failed(self):
        for error in (ImportBusy(),ImportClaimLost()):
            self.repo.claim.side_effect=error
            with self.assertRaises(CsvUploadFailure) as e:await self.service.upload(OWNER,VALID.encode(),'test.csv','one')
            self.assertEqual(e.exception.status,409)
        self.repo.fail.assert_not_awaited()

    async def test_budget_stops_before_next_row(self):
        times=iter([0,121]);self.service.clock=lambda:next(times)
        with self.assertRaises(CsvUploadFailure) as e:await self.service.upload(OWNER,VALID.encode(),'test.csv','one')
        self.assertEqual(e.exception.detail['code'],'csv_work_budget')
        self.repo.record_ticket.assert_not_awaited();self.repo.finalize.assert_not_awaited()

    async def test_storage_failure_safe_and_unavailable_progress_not_zero(self):
        self.repo.record_ticket.side_effect=RuntimeError('PRIVATE_ROW_SQL_SECRET')
        self.repo.snapshot.side_effect=RuntimeError('PRIVATE_CONNECTION')
        with self.assertLogs('services.csv_upload_service',level='WARNING') as logs:
            with self.assertRaises(CsvUploadFailure) as e:await self.service.upload(OWNER,VALID.encode(),'test.csv','one')
        self.assertEqual(e.exception.status,503);self.assertFalse(e.exception.detail['progress_available'])
        self.assertNotIn('PRIVATE',str(e.exception.detail)+' '.join(logs.output))

    async def test_disconnect_and_cancellation_release_claim(self):
        with self.assertRaises(ClientDisconnect):
            await self.service.upload(OWNER,VALID.encode(),'test.csv','one',disconnected=AsyncMock(return_value=True))
        self.repo.fail.assert_awaited();self.repo.record_ticket.assert_not_awaited()
        self.repo.record_ticket.side_effect=asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):await self.service.upload(OWNER,VALID.encode(),'test.csv','two')
        self.assertEqual(self.repo.fail.await_args.args[-1],'interrupted')

    async def test_operation_timeout(self):
        async def slow(*a):await asyncio.sleep(.1)
        self.repo.record_ticket.side_effect=slow
        self.service.limits=LIMITS.model_copy(update={'operation_seconds':.01})
        with self.assertRaises(CsvUploadFailure) as e:await self.service.upload(OWNER,VALID.encode(),'test.csv','one')
        self.assertEqual(e.exception.status,503)

    async def test_cancelled_parser_thread_finishes_before_admission_released(self):
        entered,release=threading.Event(),threading.Event()
        original=parse_csv
        def slow(*args):
            entered.set();release.wait(timeout=2)
            return original(*args)
        gate=UploadAdmission(LIMITS)
        async def operation():
            with gate.enter('client-a'):
                return await self.service.upload(OWNER,VALID.encode(),'test.csv','one')
        with patch('services.csv_upload_service.parse_csv',side_effect=slow):
            task=asyncio.create_task(operation())
            for _ in range(200):
                if entered.is_set():break
                await asyncio.sleep(.005)
            self.assertTrue(entered.is_set())
            task.cancel();await asyncio.sleep(.02)
            self.assertFalse(task.done());self.assertEqual(gate.active,1)
            release.set()
            with self.assertRaises(asyncio.CancelledError):await task
        self.assertEqual(gate.active,0);self.repo.register.assert_not_awaited()

    async def test_resume_skips_terminal_external_conflict_receipt(self):
        parsed=parse_csv(VALID.encode(),LIMITS)
        self.repo.resolved_rows.return_value={1:(parsed[0].identity.row_fingerprint,'rejected')}
        self.repo.register.return_value=CsvRegistrationResult(view(status='failed'),True)
        await self.service.upload(OWNER,VALID.encode(),'test.csv','one')
        self.repo.record_ticket.assert_not_awaited();self.repo.record_problem.assert_not_awaited()

    async def test_resume_rejects_changed_row_interpretation(self):
        self.repo.resolved_rows.return_value={1:('f'*64,'accepted')}
        with self.assertRaises(CsvUploadFailure) as e:await self.service.upload(OWNER,VALID.encode(),'test.csv','one')
        self.assertEqual(e.exception.status,409);self.repo.record_ticket.assert_not_awaited()


class CsvHttpTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.patch=patch.object(settings,'api_integrations',SecretStr(json.dumps(REGISTRY)));self.patch.start()
        self.gate=UploadAdmission(LIMITS)
        self.service=Mock(upload=AsyncMock(return_value=(201,result())))
        app.dependency_overrides.update({get_csv_upload_service:lambda:self.service,
            get_csv_limits:lambda:LIMITS,get_csv_admission:lambda:self.gate})
        self.client=httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://offline')

    async def asyncTearDown(self):
        await self.client.aclose();app.dependency_overrides.clear();self.patch.stop()

    async def post(self,data=VALID.encode(),**kwargs):
        return await self.client.post('/intake/csv-imports',headers=kwargs.pop('headers',headers()),
            files=kwargs.pop('files',{'file':('test.csv',data,'text/csv')}),**kwargs)

    async def test_valid_upload_server_owner_and_safe_basename(self):
        r=await self.post(files={'file':('../../test.csv',VALID.encode(),'text/csv')})
        self.assertEqual(r.status_code,201);self.assertEqual(r.headers['cache-control'],'no-store')
        args=self.service.upload.await_args.args
        self.assertEqual((args[0].origin,args[2],args[3]),('client-a','test.csv','stable-request-1'))

    async def test_timestamp_overflow_returns_safe_partial_results(self):
        repo = foundation()
        self.service = CsvUploadService(repo, LIMITS)
        repo.snapshot.return_value = (view(status='completed_with_errors', total_rows=2, rejected=1), [
            CsvRowReceipt('a'*32, 1, 'rejected', None, 'invalid_value', ('occurred_at',), False),
            CsvRowReceipt('a'*32, 2, 'accepted', 'b'*20, None, (), False)])
        timestamp = UTC_OVERFLOWS[0]
        data = mixed_timestamps(timestamp).encode()
        response = await self.post(data)
        self.assertEqual(response.status_code, 201)
        registration = repo.register.await_args.args[1]
        self.assertEqual(registration.operation_key, headers()['Idempotency-Key'])
        self.assertEqual(registration.content_fingerprint, fingerprint(data))
        repo.record_problem.assert_awaited_once()
        problem = repo.record_problem.await_args.args[-1]
        self.assertEqual((problem.row_number, problem.outcome, problem.error_code, problem.error_fields),
                         (1, 'rejected', 'invalid_value', ('occurred_at',)))
        repo.record_ticket.assert_awaited_once()
        identity, ticket = repo.record_ticket.await_args.args[-2:]
        self.assertEqual((identity.row_number, ticket.subject), (2, 'A'))
        repo.finalize.assert_awaited_once()
        body = response.json()
        self.assertEqual((body['status'], body['rejected'], body['accepted']), ('completed_with_errors', 1, 1))
        self.assertEqual(body['rows'][0]['error_fields'], ['occurred_at'])
        self.assertEqual(body['rows'][1]['ticket_id'], 'b'*20)
        for private in (timestamp, 'PRIVATE_BODY', 'test@example.com', KEY_A):
            self.assertNotIn(private, response.text)

    async def test_authentication_before_receive_or_parse(self):
        for supplied,expected in (({},401),(headers(key='invalid'),401)):
            with patch('app.routers.csv_intake.receive_file',new_callable=AsyncMock) as receive:
                r=await self.post(headers=supplied)
                self.assertEqual(r.status_code,expected);receive.assert_not_awaited()
        with patch.object(settings,'api_integrations',None):
            with patch('app.routers.csv_intake.receive_file',new_callable=AsyncMock) as receive:
                self.assertEqual((await self.post()).status_code,503);receive.assert_not_awaited()

    async def test_retry_header_rejected_before_body(self):
        for h in ({'X-API-Key':KEY_A},headers(retry=' '),headers(retry='a b'),headers(retry='x'*129)):
            with patch('app.routers.csv_intake.receive_file',new_callable=AsyncMock) as receive:
                self.assertEqual((await self.post(headers=h)).status_code,422);receive.assert_not_awaited()

    async def test_extra_files_fields_and_wrong_part(self):
        for files in ([('file',('a.csv',b'a')),('file',('b.csv',b'b'))],
                      {'other':('a.csv',b'a')},[('file',('a.csv',b'a')),('owner',(None,'client-b'))]):
            self.assertEqual((await self.post(files=files)).status_code,400)
        self.service.upload.assert_not_awaited()

    async def test_missing_closing_boundary_rejected_and_file_closed(self):
        r=httpx.Request('POST','http://offline/intake/csv-imports',headers=headers(),files={'file':('a.csv',VALID)})
        raw=r.read();boundary=r.headers['content-type'].split('boundary=')[1].encode()
        raw=raw[:-len(b'--'+boundary+b'--\r\n')]
        files=[];original=MultiPartParser.on_headers_finished
        def collect(parser):
            original(parser)
            if parser._current_part.file:files.append(parser._current_part.file.file)
        with patch.object(MultiPartParser,'on_headers_finished',collect):
            response=await self.client.post('/intake/csv-imports',headers={**headers(),'Content-Type':r.headers['content-type']},content=raw)
        self.assertEqual(response.status_code,400);self.assertTrue(files);self.assertTrue(all(f.closed for f in files))

    async def test_success_cleanup_and_spool_rollover(self):
        files=[];original=MultiPartParser.on_headers_finished
        def collect(parser):
            original(parser)
            if parser._current_part.file:files.append(parser._current_part.file.file)
        with patch.object(MultiPartParser,'on_headers_finished',collect):r=await self.post(b'x'*1_100_000)
        self.assertEqual(r.status_code,201);self.assertTrue(all(f.closed for f in files))
        self.assertTrue(files[0]._rolled)

    async def test_file_size_limit_and_bad_filename(self):
        self.assertEqual((await self.post(b'x'*(LIMITS.file_bytes+1))).status_code,413)
        self.assertEqual((await self.post(files={'file':('x'*256,VALID)})).status_code,422)
        self.service.upload.assert_not_awaited()

    async def test_type_encoding_and_malformed_multipart(self):
        for hdr,body,expected in [({'Content-Type':'text/plain'},b'a',415),
            ({'Content-Type':'multipart/form-data'},b'a',400),
            ({'Content-Type':'multipart/form-data; boundary=x','Content-Encoding':'gzip'},b'a',415),
            ({'Content-Type':'multipart/form-data; boundary=x'},b'not multipart',400)]:
            r=await self.client.post('/intake/csv-imports',headers={**headers(),**hdr},content=body)
            self.assertEqual(r.status_code,expected)

    async def test_safe_error_and_admission_release(self):
        self.service.upload.side_effect=RuntimeError('PRIVATE_SQL_'+KEY_A)
        with self.assertLogs('app.routers.intake',level='WARNING') as logs:r=await self.post()
        self.assertEqual(r.status_code,503);self.assertNotIn(KEY_A,r.text+' '.join(logs.output))
        self.assertEqual(self.gate.active,0)

    async def test_rate_limit(self):
        with self.gate.enter('client-a'):
            r=await self.post()
        self.assertEqual(r.status_code,429);self.assertEqual(r.headers['retry-after'],'60')

    async def test_explicit_openapi_and_unchanged_rest_auth(self):
        spec=app.openapi();op=spec['paths']['/intake/csv-imports']['post']
        self.assertEqual(op['security'],[{'IntakeAPIKey':[]}])
        self.assertIn('multipart/form-data',op['requestBody']['content'])
        self.assertEqual(op['requestBody']['content']['multipart/form-data']['schema']['required'],['file'])

    async def test_startup_validates_csv_configuration_before_services(self):
        from app.main import lifespan
        with patch('app.main.csv_intake.get_csv_limits',side_effect=ValueError('invalid CSV settings')):
            with patch('app.main.engine',Mock(dispose=AsyncMock())) as engine:
                with self.assertRaises(ValueError):
                    async with lifespan(app):self.fail('Invalid settings must prevent startup')
                engine.dispose.assert_not_awaited()

    async def test_malformed_part_headers_do_not_leak_canary_or_resources(self):
        raw=b'--x\r\nContent-Disposition: form-data; name="file"; filename="test.csv"\r\nBad Header: PRIVATE_CANARY\r\n\r\ntext\r\n--x--\r\n'
        with self.assertLogs('python_multipart.multipart',level='WARNING') as logs:
            r=await self.client.post('/intake/csv-imports',headers={**headers(),'Content-Type':'multipart/form-data; boundary=x'},content=raw)
        self.assertEqual(r.status_code,400);self.assertNotIn('PRIVATE_CANARY',r.text+' '.join(logs.output))
        self.assertEqual(self.gate.active,0)

    async def test_cancellation_waits_for_multipart_file_write_then_cleans(self):
        from starlette.datastructures import UploadFile
        entered,release=asyncio.Event(),asyncio.Event()
        files=[];original=UploadFile.write
        async def delayed(upload,data):
            files.append(upload.file);entered.set();await release.wait()
            return await original(upload,data)
        with patch.object(UploadFile,'write',delayed):
            task=asyncio.create_task(self.post())
            await asyncio.wait_for(entered.wait(),2)
            task.cancel();await asyncio.sleep(.02)
            self.assertFalse(task.done());self.assertEqual(self.gate.active,1)
            release.set()
            with self.assertRaises(asyncio.CancelledError):await task
        self.assertTrue(all(f.closed for f in files));self.assertEqual(self.gate.active,0)


class RawReceiveTests(unittest.IsolatedAsyncioTestCase):
    def request(self,chunks,headers=()):
        async def receive():
            if chunks:
                item=chunks.pop(0)
                if isinstance(item,BaseException):raise item
                return {'type':'http.request','body':item,'more_body':bool(chunks)}
            return {'type':'http.disconnect'}
        return Request({'type':'http','method':'POST','path':'/','headers':
            [(b'content-type',b'multipart/form-data; boundary=x'),*headers]},receive)

    async def test_no_content_length_and_lying_length_actual_ceiling(self):
        for supplied in ([],[(b'content-length',b'1')]):
            with self.assertRaises(CsvInputError) as e:
                await receive_file(self.request([b'x'*120,b'x'*120],supplied),LIMITS.model_copy(update={'envelope_bytes':200}))
            self.assertEqual(e.exception.status,413)

    async def test_negative_duplicate_and_length_mismatch(self):
        for hs in ([(b'content-length',b'-1')],[(b'content-length',b'1')]*2,[(b'content-length',b'2')]):
            with self.assertRaises(CsvInputError) as e:await receive_file(self.request([b'x'],hs),LIMITS)
            self.assertEqual(e.exception.status,400)

    async def test_receive_timeout_and_disconnect(self):
        async def slow():await asyncio.sleep(.1)
        req=Request({'type':'http','headers':[(b'content-type',b'multipart/form-data; boundary=x')]},slow)
        with self.assertRaises(CsvInputError) as e:await receive_file(req,LIMITS.model_copy(update={'receive_seconds':.01}))
        self.assertEqual(e.exception.status,408)
        with self.assertRaises(ClientDisconnect):await receive_file(self.request([ClientDisconnect()]),LIMITS)

    async def test_unauthorized_asgi_does_not_read_body(self):
        receive=AsyncMock(side_effect=AssertionError('Unauthorized body read'))
        sent=[]
        async def send(message):sent.append(message)
        with patch.object(settings,'api_integrations',SecretStr(json.dumps(REGISTRY))):
            await app({'type':'http','asgi':{'version':'3.0'},'http_version':'1.1','method':'POST',
                'scheme':'http','path':'/intake/csv-imports','raw_path':b'/intake/csv-imports',
                'query_string':b'','headers':[(b'content-type',b'multipart/form-data; boundary=x')],
                'server':('offline',80),'client':('offline',1)},receive,send)
        self.assertEqual(sent[0]['status'],401);receive.assert_not_awaited()
