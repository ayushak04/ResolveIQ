"""Offline read-contract, cursor and HTTP isolation checks with dummy credentials."""
import base64
import asyncio
from datetime import datetime, timezone
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

import httpx
from pydantic import SecretStr, ValidationError

from app.main import app
from app.routers.csv_intake import get_csv_read_service
from db.session import settings
from dtos.csv_history import CsvHistoryQuery, CsvRowsQuery, CsvImportSummary, CsvImportDetail, CsvImportPage, CsvImportRowPage
from services.csv_history_cursor import decode_cursor, encode_cursor, InvalidCsvCursor
from services.csv_import_service import CsvImportService, ImportNotFound, CsvReadIntegrityError
from tests.test_ingestion import UTC_LIMITS, UTC_OVERFLOWS
from tests.test_intake_api import KEY_A, REGISTRY, headers

NOW=datetime(2026,11,1,tzinfo=timezone.utc)
ID='a'*32


def summary(**changes):
    return CsvImportSummary(**dict(dict(import_id=ID,filename='synthetic.csv',status='processing',
        created_at=NOW,updated_at=NOW,total_rows=5,accepted=1,rejected=1,failed=1,unfinished=3,missing=2),**changes))


def detail(**changes):
    return CsvImportDetail(**summary(**changes).model_dump(),last_error_code=None,observed_at=NOW)


def page(items=None, **changes):
    return CsvImportPage(**dict(dict(items=items or [],limit=20,has_more=False,next_cursor=None,observed_at=NOW),**changes))


def row_page():
    return CsvImportRowPage(items=[],limit=50,has_more=False,next_after_row=None,progress=detail(),observed_at=NOW)


class ReadContractTests(unittest.TestCase):
    def test_progress_partitions_missing_inside_unfinished(self):
        value=summary()
        self.assertEqual(value.failed+value.missing,value.unfinished)
        self.assertEqual(value.accepted+value.rejected+value.unfinished,value.total_rows)
        self.assertIsNone(summary(total_rows=None,unfinished=None,missing=None).missing)

    def test_invalid_counts_and_query_bounds(self):
        with self.assertRaises(ValidationError):summary(missing=3)
        for args in ({'limit':0},{'limit':101},{'status':'unknown'},{'direction':'sql'},
            {'created_from':'2026-11-01'},{'created_to':'1234'},{'origin':'foreign'},
            {'created_from':NOW,'created_to':NOW}):
            with self.subTest(args=args),self.assertRaises(ValidationError):CsvHistoryQuery(**args)
        for args in ({'limit':101},{'after_row':-1},{'after_row':2147483648},{'outcome':'missing'}):
            with self.assertRaises(ValidationError):CsvRowsQuery(**args)

    def test_cursor_roundtrip_and_context_binding(self):
        query=CsvHistoryQuery();record=SimpleNamespace(created_at=NOW,id=ID)
        encoded=encode_cursor('owner-a',query,record)
        self.assertEqual(decode_cursor('owner-a',query.model_copy(update={'cursor':encoded})).import_id,ID)
        for origin,q in [('owner-b',query),('owner-a',CsvHistoryQuery(limit=1)),
                         ('owner-a',CsvHistoryQuery(direction='asc')),('owner-a',CsvHistoryQuery(status='failed'))]:
            with self.assertRaises(InvalidCsvCursor):decode_cursor(origin,q.model_copy(update={'cursor':encoded}))

    def test_malformed_cursor_shapes_are_not_trusted(self):
        good=encode_cursor('a',CsvHistoryQuery(),SimpleNamespace(created_at=NOW,id=ID))
        decoded=json.loads(base64.urlsafe_b64decode(good+'='*(-len(good)%4)))
        for change in ({'version':2},{'version':True},{'created_at':'2026-11-01'},{'created_at':0},
                       {'import_id':'bad'},{'extra':'private'}):
            raw=base64.urlsafe_b64encode(json.dumps(dict(decoded,**change)).encode()).decode().rstrip('=')
            with self.assertRaises(InvalidCsvCursor):decode_cursor('a',CsvHistoryQuery(cursor=raw))
        raw=base64.urlsafe_b64encode(b'{"version":1,"version":1}').decode().rstrip('=')
        with self.assertRaises(InvalidCsvCursor):decode_cursor('a',CsvHistoryQuery(cursor=raw))
        with self.assertRaises(InvalidCsvCursor):decode_cursor('a',CsvHistoryQuery(cursor='abc'))

    def test_utc_filter_normalization(self):
        q=CsvHistoryQuery(created_from='2026-11-01T05:30:00+05:30')
        self.assertEqual(q.created_from,NOW)

    def test_history_accepts_utc_limits_and_rejects_out_of_range_filters(self):
        query = CsvHistoryQuery(created_from=UTC_LIMITS[0], created_to=UTC_LIMITS[1])
        self.assertEqual(query.created_from, datetime.min.replace(tzinfo=timezone.utc))
        self.assertEqual(query.created_to, datetime.max.replace(tzinfo=timezone.utc))
        self.assertEqual(CsvHistoryQuery(created_from=None, created_to=None), CsvHistoryQuery())
        for field in ('created_from', 'created_to'):
            for timestamp in UTC_OVERFLOWS:
                with self.subTest(field=field, timestamp=timestamp):
                    with self.assertRaises(ValidationError) as raised:
                        CsvHistoryQuery(**{field: timestamp})
                    self.assertEqual(raised.exception.errors()[0]['loc'], (field,))


class ReadApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.registry=patch.object(settings,'api_integrations',SecretStr(json.dumps(REGISTRY)));self.registry.start()
        self.service=Mock(list_owned=AsyncMock(return_value=page()),read_detail=AsyncMock(return_value=detail()),
            read_rows=AsyncMock(return_value=row_page()))
        app.dependency_overrides[get_csv_read_service]=lambda:self.service
        self.client=httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://offline')

    async def asyncTearDown(self):
        await self.client.aclose();app.dependency_overrides.clear();self.registry.stop()

    async def test_empty_history_authenticated_no_retry_header_needed(self):
        r=await self.client.get('/intake/csv-imports',headers={'X-API-Key':KEY_A})
        self.assertEqual(r.status_code,200);self.assertEqual(r.json()['items'],[])
        self.assertEqual(r.headers['cache-control'],'no-store')
        self.assertEqual(self.service.list_owned.await_args.args[0].origin,'client-a')

    async def test_all_get_routes_reject_missing_invalid_auth(self):
        for suffix in ('','/'+ID,'/'+ID+'/rows'):
            for supplied in ({},{'X-API-Key':'invalid'}):
                r=await self.client.get('/intake/csv-imports'+suffix,headers=supplied)
                self.assertEqual(r.status_code,401)
        self.service.list_owned.assert_not_awaited();self.service.read_detail.assert_not_awaited()
        self.service.read_rows.assert_not_awaited()

    async def test_registry_failure_closed(self):
        with patch.object(settings,'api_integrations',None):
            r=await self.client.get('/intake/csv-imports',headers=headers())
        self.assertEqual(r.status_code,503);self.service.list_owned.assert_not_awaited()

    async def test_detail_and_rows_safe_fields(self):
        for suffix in ('/'+ID,'/'+ID+'/rows'):
            r=await self.client.get('/intake/csv-imports'+suffix,headers=headers())
            self.assertEqual(r.status_code,200)
            for key in ('origin','operation_key','content_fingerprint','claim_token','body','subject','from_email','summary','tags'):
                self.assertNotIn('"'+key+'"',r.text)

    async def test_foreign_and_unknown_have_same_404(self):
        for method in (self.service.read_detail,self.service.read_rows):method.side_effect=ImportNotFound('PRIVATE_ID')
        for suffix in ('/'+ID,'/'+ID+'/rows'):
            r=await self.client.get('/intake/csv-imports'+suffix,headers=headers())
            self.assertEqual(r.status_code,404);self.assertEqual(r.json(),{'detail':'Import not found.'})

    async def test_query_and_identifier_validation_never_echo_values(self):
        urls=['?limit=101','?status=PRIVATE_MARKER','?created_from=PRIVATE_MARKER',
            '?created_from=2026-11-02T00:00:00Z&created_to=2026-11-01T00:00:00Z',
            '?origin=PRIVATE_MARKER','?limit=1&limit=2','/'+ID+'?origin=PRIVATE_MARKER',
            '/bad','/'+ID+'/rows?outcome=PRIVATE_MARKER','/'+ID+'/rows?after_row=-1']
        for suffix in urls:
            r=await self.client.get('/intake/csv-imports'+suffix,headers=headers())
            self.assertEqual(r.status_code,422,(suffix,r.text));self.assertNotIn('PRIVATE_MARKER',r.text)
        self.service.list_owned.assert_not_awaited();self.service.read_rows.assert_not_awaited()

    async def test_overflow_filters_are_sanitized_before_history_read(self):
        for field, timestamp in zip(('created_from', 'created_to'), UTC_OVERFLOWS):
            with self.subTest(field=field):
                response = await self.client.get('/intake/csv-imports', params={field: timestamp}, headers=headers())
                self.assertEqual(response.status_code, 422)
                error, = response.json()['detail']
                self.assertEqual(error['loc'], ['query', field])
                self.assertEqual(set(error), {'loc', 'msg', 'type'})
                self.assertNotIn(timestamp, response.text)
                self.assertNotIn(KEY_A, response.text)
        self.service.list_owned.assert_not_called()

    async def test_cursor_timestamp_overflow_is_invalid_before_opening_a_session(self):
        sessions = Mock()
        self.service = CsvImportService(sessions)
        valid = encode_cursor('client-a', CsvHistoryQuery(), SimpleNamespace(created_at=NOW, id=ID))
        fields = json.loads(base64.urlsafe_b64decode(valid + '=' * (-len(valid) % 4)))
        for timestamp in UTC_OVERFLOWS:
            with self.subTest(timestamp=timestamp):
                raw = json.dumps(dict(fields, created_at=timestamp)).encode()
                cursor = base64.urlsafe_b64encode(raw).decode().rstrip('=')
                response = await self.client.get('/intake/csv-imports', params={'cursor': cursor}, headers=headers())
                self.assertEqual(response.status_code, 422)
                self.assertEqual(response.json(), {'detail': {'code': 'invalid_csv_cursor'}})
        sessions.assert_not_called()

    async def test_cursor_rejection_and_storage_errors_sanitized(self):
        self.service.list_owned.side_effect=InvalidCsvCursor()
        r=await self.client.get('/intake/csv-imports?cursor=abc',headers=headers())
        self.assertEqual(r.status_code,422)
        self.service.read_rows.side_effect=CsvReadIntegrityError('PRIVATE_VALUE')
        with self.assertLogs('app.routers.intake',level='WARNING') as logs:
            r=await self.client.get('/intake/csv-imports/'+ID+'/rows',headers=headers())
        self.assertEqual(r.status_code,503);self.assertNotIn('PRIVATE_VALUE',r.text+' '.join(logs.output))

    async def test_get_openapi_no_body_or_retry_required(self):
        spec=app.openapi()
        for path in ('/intake/csv-imports','/intake/csv-imports/{import_id}','/intake/csv-imports/{import_id}/rows'):
            op=spec['paths'][path]['get']
            self.assertEqual(op['security'],[{'IntakeAPIKey':[]}])
            self.assertNotIn('requestBody',op)
            self.assertFalse(any(p['name']=='Idempotency-Key' for p in op.get('parameters',[])))

    async def test_read_deadline_sanitized(self):
        async def slow(*args):await asyncio.sleep(.1)
        self.service.list_owned.side_effect=slow
        with patch('app.routers.csv_intake.CSV_READ_TIMEOUT',.01):
            r=await self.client.get('/intake/csv-imports',headers=headers())
        self.assertEqual(r.status_code,503)
