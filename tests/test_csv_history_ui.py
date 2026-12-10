"""Offline loopback-client, presentation isolation and navigation-state checks."""
import json
import logging
from pathlib import Path
import tomllib
import unittest
from unittest.mock import Mock, AsyncMock, patch

import httpx
from pydantic import SecretStr, ValidationError
from streamlit.testing.v1 import AppTest

from app.csv_access_log import CsvAccessLogFilter
from csv_import_ui import sync_auth_context, sync_filters, sync_rows
from dtos.csv_history import CsvHistoryQuery, CsvRowsQuery, CsvImportRowResult
from repositories.ticket_repository import TicketRepository
from services.overview_service import OverviewService
from services.csv_history_client import CsvHistoryUISettings, CsvHistoryClient, CsvHistoryClientError
from tests.test_csv_history import page, detail, row_page, summary, ID
from tests.test_intake_api import KEY_A

ROOT=Path(__file__).resolve().parents[1]


def config(**changes):
    return CsvHistoryUISettings(_env_file=None,api_key=SecretStr(KEY_A),**changes)


def json_response(value,**kwargs):
    return httpx.Response(200,headers={'content-type':'application/json',**kwargs},
        stream=httpx.ByteStream(value.model_dump_json().encode()))


class ClientTests(unittest.TestCase):
    def test_loopback_only_and_safe_configuration_errors(self):
        for value in ('https://example.com','http://example.com','http://127.0.0.1.evil',
            'http://user:PRIVATE@localhost:8000','http://localhost:8000/path','http://localhost:8000?key=PRIVATE',
            'http://localhost:0','file:///tmp/api','http://[::1%25zone]:8000','http://localhost:8000/#PRIVATE'):
            with self.subTest(value=value),self.assertRaises(ValidationError) as e:config(api_base_url=value)
            self.assertNotIn('PRIVATE',str(e.exception))
        self.assertEqual(config(api_base_url='http://localhost:8000/').api_base_url,'http://127.0.0.1:8000')
        self.assertEqual(config(api_base_url='http://[::1]:8000').api_base_url,'http://[::1]:8000')
        self.assertNotIn(KEY_A,repr(config()))

    def test_header_only_credentials_and_get_queries(self):
        requests=[]
        def respond(request):
            requests.append(request)
            return json_response(page())
        client=CsvHistoryClient(config(),transport=httpx.MockTransport(respond))
        try:client.history(CsvHistoryQuery(limit=2))
        finally:client.close()
        request=requests[0]
        self.assertEqual(request.method,'GET');self.assertEqual(request.headers['x-api-key'],KEY_A)
        self.assertNotIn(KEY_A,str(request.url));self.assertEqual(request.url.params['limit'],'2')

    def test_redirects_not_followed_and_proxy_inheritance_disabled(self):
        calls=[]
        def respond(request):
            calls.append(request)
            return httpx.Response(302,headers={'location':'http://foreign.example/steal'})
        with patch('services.csv_history_client.httpx.Client',wraps=httpx.Client) as factory:
            client=CsvHistoryClient(config(),transport=httpx.MockTransport(respond))
            try:
                with self.assertRaises(CsvHistoryClientError):client.history(CsvHistoryQuery())
            finally:client.close()
        self.assertEqual(len(calls),1);self.assertFalse(factory.call_args.kwargs['trust_env'])
        self.assertFalse(factory.call_args.kwargs['follow_redirects'])
        self.assertEqual(factory.call_args.kwargs['timeout'].connect,3)

    def test_oversized_compressed_and_invalid_responses_fail_safely(self):
        responses=[lambda:httpx.Response(200,headers={'content-type':'application/json'},stream=httpx.ByteStream(b'x'*524289)),
            lambda:httpx.Response(200,headers={'content-type':'application/json','content-encoding':'gzip'},stream=httpx.ByteStream(b'PRIVATE')),
            lambda:httpx.Response(200,headers={'content-type':'application/json'},stream=httpx.ByteStream(b'{"PRIVATE":"SECRET"}')),
            lambda:httpx.Response(200,headers={'content-type':'text/html'},stream=httpx.ByteStream(b'PRIVATE'))]
        for response in responses:
            client=CsvHistoryClient(config(),transport=httpx.MockTransport(lambda r:response()))
            try:
                with self.assertRaises(CsvHistoryClientError) as e:client.history(CsvHistoryQuery())
                self.assertNotIn('PRIVATE',str(e.exception))
            finally:client.close()

    def test_timeout_errors_and_error_bodies_not_exposed(self):
        def timeout(request):raise httpx.ReadTimeout('PRIVATE_'+KEY_A,request=request)
        for respond in (timeout,lambda r:httpx.Response(503,text='PRIVATE_SQL_'+KEY_A)):
            client=CsvHistoryClient(config(),transport=httpx.MockTransport(respond))
            try:
                with self.assertRaises(CsvHistoryClientError) as e:client.history(CsvHistoryQuery())
                self.assertNotIn(KEY_A,str(e.exception));self.assertNotIn('PRIVATE',str(e.exception))
            finally:client.close()

    def test_id_validation_and_mismatched_parent_rejected(self):
        transport=Mock(side_effect=lambda request:json_response(detail(import_id='b'*32)))
        client=CsvHistoryClient(config(),transport=httpx.MockTransport(transport))
        try:
            with self.assertRaises(CsvHistoryClientError):client.detail('../foreign')
            transport.assert_not_called()
            with self.assertRaises(CsvHistoryClientError):client.detail(ID)
            transport.side_effect=lambda request:json_response(row_page().model_copy(update={'progress':detail(import_id='b'*32)}))
            with self.assertRaises(CsvHistoryClientError) as error:client.rows(ID,CsvRowsQuery())
            self.assertEqual(error.exception.code,'protocol')
        finally:client.close()

    def test_context_changes_on_key_or_base(self):
        a=CsvHistoryClient(config());b=CsvHistoryClient(config(api_base_url='http://127.0.0.1:8001'))
        c=CsvHistoryClient(CsvHistoryUISettings(api_key=SecretStr('x'*40)))
        try:self.assertEqual(len({a.context,b.context,c.context}),3)
        finally:a.close();b.close();c.close()


class StateTests(unittest.TestCase):
    def test_owner_switch_discards_all_csv_widget_and_paging_state(self):
        state={'csv_auth_context':'a','csv_selected':ID,'csv_history_stack':['old'],
            'csv_from':'date','unrelated':'preserved'}
        sync_auth_context(state,'b')
        self.assertEqual(state,{'csv_auth_context':'b','unrelated':'preserved'})

    def test_filter_and_import_outcome_switch_reset_correct_paging(self):
        state={'csv_filter_context':'old','csv_history_stack':['old'],'csv_selected':ID,'csv_row_stack':[0,2],'csv_outcome':'failed'}
        sync_filters(state,'new')
        self.assertNotIn('csv_selected',state);self.assertNotIn('csv_history_stack',state)
        state['csv_row_stack']=[0,10];sync_rows(state,('id-one','accepted'))
        self.assertEqual(state['csv_row_stack'],[0])
        state['csv_row_stack'].append(4);sync_rows(state,('id-one','accepted'))
        self.assertEqual(state['csv_row_stack'],[0,4])
        sync_rows(state,('id-two','accepted'));self.assertEqual(state['csv_row_stack'],[0])

    def test_server_config_defaults_to_loopback(self):
        value=tomllib.loads((ROOT/'.streamlit/config.toml').read_text())
        self.assertEqual(value['server']['address'],'127.0.0.1')

    def test_access_log_redacts_csv_values_but_preserves_legacy(self):
        filter_=CsvAccessLogFilter()
        record=logging.LogRecord('uvicorn.access',20,'',1,'%s - "%s %s HTTP/%s" %d',
            ('local','GET','/intake/csv-imports/PRIVATE?status=PRIVATE','1.1',422),None)
        filter_.filter(record)
        self.assertNotIn('PRIVATE',record.getMessage())
        record.args=('local','GET','/health','1.1',200);filter_.filter(record)
        self.assertIn('/health',record.getMessage())


class CsvDashboardTests(unittest.TestCase):
    def client(self,items=None):
        return Mock(context='context-a',history=Mock(return_value=page(items=items)),
            detail=Mock(return_value=detail()),rows=Mock(return_value=row_page()),close=Mock())

    def run_csv(self,client):
        app=AppTest.from_file(str(ROOT/'dashboard.py'),default_timeout=30)
        app.session_state['dashboard_view']='CSV Imports'
        app.run()
        self.assertEqual(len(app.exception),0,[e.value for e in app.exception])
        return app

    def test_empty_csv_view_never_loads_global_sql_or_redis(self):
        client=self.client()
        with patch('csv_import_ui.get_csv_client',return_value=client),\
             patch.object(TicketRepository,'count',new_callable=AsyncMock) as count,\
             patch.object(OverviewService,'get_overview',new_callable=AsyncMock) as overview,\
             patch('db.redis_client.redis_client.execute_command',new_callable=AsyncMock) as redis:
            app=self.run_csv(client)
        self.assertTrue(any('No imports match' in x.value for x in app.info))
        count.assert_not_awaited();overview.assert_not_awaited();redis.assert_not_awaited()
        client.close.assert_called_once()

    def test_partial_counts_and_safe_errors_render_without_keys_or_upload(self):
        client=self.client([summary()])
        with patch('csv_import_ui.get_csv_client',return_value=client):app=self.run_csv(client)
        self.assertEqual([m.value for m in app.metric],['1','1','1','3','2'])
        self.assertTrue(any('Missing is a subset' in c.value for c in app.caption))
        text=' '.join(x.value for x in app.text)+ ' '.join(x.value for x in app.error)
        self.assertNotIn(KEY_A,text)
        self.assertEqual(len(app.get('file_uploader')),0)
        self.assertEqual(len(app.get('download_button')),0)

    def test_api_failure_does_not_render_cached_results(self):
        client=self.client();client.history.side_effect=CsvHistoryClientError('authentication')
        with patch('csv_import_ui.get_csv_client',return_value=client):app=self.run_csv(client)
        self.assertTrue(any('authentication' in x.value for x in app.error));self.assertEqual(len(app.dataframe),0)
        self.assertTrue(app.session_state['csv_reset_pending'])

    def test_next_previous_and_filter_reset(self):
        first=page([summary()],has_more=True,next_cursor='abc')
        second=page([summary(import_id='b'*32)])
        client=self.client()
        client.history.side_effect=lambda q:second if q.cursor else first
        with patch('csv_import_ui.get_csv_client',return_value=client):
            app=self.run_csv(client)
            app.button(key='csv_next_imports').click().run()
            self.assertEqual(client.history.call_args.args[0].cursor,'abc')
            app.button(key='csv_prev_imports').click().run()
            self.assertIsNone(client.history.call_args.args[0].cursor)
            app.selectbox(key='csv_status').set_value('failed').run()
            self.assertEqual(client.history.call_args.args[0].status,'failed')
            self.assertIsNone(client.history.call_args.args[0].cursor)
            self.assertEqual(len(app.exception),0,[x.value for x in app.exception])

    def test_row_paging_import_change_and_outcome_change(self):
        client=self.client([summary(),summary(import_id='b'*32)])
        def rows(import_id,q):
            value=row_page()
            item=CsvImportRowResult(row_number=2 if q.after_row else 1,outcome='rejected',ticket_id=None,
                error_code='missing_required',error_fields=('body',),processing=None)
            return value.model_copy(update={'items':[item],'has_more':q.after_row==0,
                'next_after_row':1 if q.after_row==0 else None})
        client.rows.side_effect=rows
        with patch('csv_import_ui.get_csv_client',return_value=client):
            app=self.run_csv(client)
            app.button(key='csv_next_rows').click().run()
            self.assertEqual(client.rows.call_args.args[1].after_row,1)
            app.button(key='csv_prev_rows').click().run()
            self.assertEqual(client.rows.call_args.args[1].after_row,0)
            app.button(key='csv_next_rows').click().run()
            app.selectbox(key='csv_outcome').set_value('rejected').run()
            self.assertEqual(client.rows.call_args.args[1].after_row,0)
            app.button(key='csv_next_rows').click().run()
            app.selectbox(key='csv_selected').set_value('b'*32).run()
            self.assertEqual(client.rows.call_args.args[1].after_row,0)
            self.assertEqual(len(app.exception),0,[x.value for x in app.exception])

    def test_authentication_context_change_resets_selected_import(self):
        client=self.client([summary()])
        with patch('csv_import_ui.get_csv_client',return_value=client):
            app=self.run_csv(client)
            client.context='context-b'
            client.history.return_value=page([summary(import_id='b'*32)])
            app.run()
            self.assertEqual(app.selectbox(key='csv_selected').value,'b'*32)
            self.assertIsNone(client.history.call_args.args[0].cursor)
            self.assertEqual(len(app.exception),0,[x.value for x in app.exception])
