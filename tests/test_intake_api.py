"""Offline FastAPI intake/auth tests; dummy keys only and no service connections."""
from datetime import datetime, timezone
import hashlib
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

import httpx
from pydantic import SecretStr
from sqlalchemy.exc import SQLAlchemyError

from app.main import app
from app import dependencies
from app.intake_security import _registry
from db.session import settings
from dtos.ingestion import IngestionResult
from models.ticket import Ticket
from services.ingestion_service import IdempotencyConflict, ExternalIdConflict, TicketIdExhausted
from tests.test_ingestion import UTC_OVERFLOWS, intake
from tests.test_analysis import output

KEY_A="dummy-integration-a-key-for-offline-tests-only-0001"
KEY_B="dummy-integration-b-key-for-offline-tests-only-0002"
REGISTRY={"client-a":hashlib.sha256(KEY_A.encode()).hexdigest(),
          "client-b":hashlib.sha256(KEY_B.encode()).hexdigest()}
TICKET_ID="a"*20


def headers(key=KEY_A, retry="stable-request-1"):
    return {"X-API-Key":key,"Idempotency-Key":retry}


def payload(**changes):
    return dict(intake().model_dump(mode="json"),**changes)


class IntakeRegistryTests(unittest.TestCase):
    def test_missing_or_invalid_configuration_fails_closed(self):
        from fastapi import HTTPException
        invalid=[None,"","{}","[]","not-json",json.dumps({"x":"not-a-digest"}),
            json.dumps({"":"a"*64}),json.dumps({" bad":"a"*64}),json.dumps({"a"*65:"a"*64}),
            json.dumps({"a":"a"*64,"b":"a"*64}),'{"a":"'+"a"*64+'","a":"'+"b"*64+'"}']
        for raw in invalid:
            with self.subTest(case=invalid.index(raw)):
                with patch.object(settings,"api_integrations",SecretStr(raw) if raw is not None else None):
                    with self.assertRaises(HTTPException) as error: _registry()
                    self.assertEqual(error.exception.status_code,503)
                    self.assertEqual(error.exception.detail,"API intake authentication is unavailable.")

    def test_valid_digest_registry_keeps_trusted_origins(self):
        with patch.object(settings,"api_integrations",SecretStr(json.dumps(REGISTRY))):
            self.assertEqual(_registry(),REGISTRY)

    def test_settings_reads_actual_environment_name_without_exposing_it(self):
        from db.session import Settings
        import os
        with patch.dict(os.environ,{"RESOLVEIQ_API_INTEGRATIONS":json.dumps(REGISTRY)}):
            configured=Settings(_env_file=None,database_url="offline",redis_url="offline",groq_api_key="offline")
        self.assertEqual(json.loads(configured.api_integrations.get_secret_value()),REGISTRY)
        self.assertNotIn(REGISTRY['client-a'],repr(configured))


class IntakeEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.registry_patch=patch.object(settings,"api_integrations",SecretStr(json.dumps(REGISTRY)))
        self.registry_patch.start()
        self.service=Mock(ingest=AsyncMock(return_value=IngestionResult(TICKET_ID,"api","pending",False)))
        self.state=SimpleNamespace(status="pending",attempt_count=0,last_error_code=None)
        self.ticket=Ticket(id=TICKET_ID,subject="Subject",body="Body",from_name="Sender",from_email="sender@example.com",created_at=datetime.now(timezone.utc))
        self.repo=Mock(owned_api_ticket=AsyncMock(return_value=(SimpleNamespace(source="api"),self.ticket,self.state)))
        self.token=uuid4();self.when=datetime(2026,10,19,tzinfo=timezone.utc)
        self.session=Mock(execute=AsyncMock(),get=AsyncMock(return_value=SimpleNamespace(analysis_token=self.token,analyzed_at=self.when)))
        self.reader=Mock(versions=AsyncMock(return_value={TICKET_ID:SimpleNamespace(analysis_token=self.token)}),
                         get_many=AsyncMock(return_value={}))
        async def session(): yield self.session
        app.dependency_overrides.update({dependencies.get_ingestion_service:lambda:self.service,
            dependencies.get_session:session,dependencies.get_ingestion_repo:lambda:self.repo,
            dependencies.get_analysis_reader:lambda:self.reader})
        self.client=httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://offline")

    async def asyncTearDown(self):
        await self.client.aclose();app.dependency_overrides.clear();self.registry_patch.stop()

    async def test_new_submission_201_uses_shared_service_trusted_context(self):
        response=await self.client.post('/intake/tickets',headers={**headers(),"X-Integration-Origin":"client-b"},json=payload())
        self.assertEqual(response.status_code,201)
        self.assertEqual(response.json(),dict(ticket_id=TICKET_ID,source="api",processing_status="pending",replayed=False))
        data,context=self.service.ingest.await_args.args
        self.assertEqual(data,intake());self.assertEqual((context.source,context.origin,context.idempotency_key),("api","client-a","stable-request-1"))
        self.assertEqual(response.headers['cache-control'],'no-store')

    async def test_replay_200_preserves_actual_processing_status(self):
        self.service.ingest.return_value=IngestionResult(TICKET_ID,"api","failed",True)
        response=await self.client.post('/intake/tickets',headers=headers(),json=payload())
        self.assertEqual(response.status_code,200)
        self.assertTrue(response.json()['replayed']);self.assertEqual(response.json()['processing_status'],'failed')

    async def test_both_ingestion_conflicts_are_409(self):
        for conflict in (IdempotencyConflict,ExternalIdConflict):
            self.service.ingest.side_effect=conflict()
            response=await self.client.post('/intake/tickets',headers=headers(),json=payload())
            self.assertEqual(response.status_code,409)

    async def test_authentication_missing_invalid_duplicate_or_malformed_is_401(self):
        cases=[{},headers(key="wrong"),headers(key="x"*40),headers(key="x"*257),
               [("X-API-Key",KEY_A),("X-API-Key",KEY_B),("Idempotency-Key","stable")]]
        for supplied in cases:
            response=await self.client.post('/intake/tickets',headers=supplied,json=payload())
            self.assertEqual(response.status_code,401)
            self.assertEqual(response.headers['www-authenticate'],'ApiKey')
            self.assertNotIn(KEY_A,response.text);self.assertNotIn(KEY_B,response.text)
        self.service.ingest.assert_not_awaited()

    async def test_missing_auth_also_protects_retrieval(self):
        response=await self.client.get('/intake/tickets/'+TICKET_ID)
        self.assertEqual(response.status_code,401)
        self.repo.owned_api_ticket.assert_not_awaited()

    async def test_disabled_registry_returns_503_without_persistence(self):
        with patch.object(settings,"api_integrations",None):
            response=await self.client.post('/intake/tickets',headers=headers(),json=payload())
            read=await self.client.get('/intake/tickets/'+TICKET_ID,headers=headers())
        self.assertEqual((response.status_code,read.status_code),(503,503))
        self.service.ingest.assert_not_awaited();self.repo.owned_api_ticket.assert_not_awaited()

    async def test_idempotency_header_missing_blank_oversized_or_duplicate_is_422(self):
        cases=[{"X-API-Key":KEY_A},headers(retry=" "),headers(retry="x"*129),
            [("X-API-Key",KEY_A),("Idempotency-Key","one"),("Idempotency-Key","two")]]
        for supplied in cases:
            response=await self.client.post('/intake/tickets',headers=supplied,json=payload())
            self.assertEqual(response.status_code,422)
            self.assertEqual(response.json()['detail'][0]['loc'],['header','Idempotency-Key'])
        self.service.ingest.assert_not_awaited()

    async def test_invalid_body_is_422_with_field_level_errors(self):
        for changes in ({"subject":" "},{"body":"x"*50_001},{"from_email":"invalid"},
                        {"occurred_at":"2026-01-01T00:00:00"},{"source":"website"},
                        {"origin":"client-b"},{"id":"client-chosen"},{"priority":"critical"}):
            response=await self.client.post('/intake/tickets',headers=headers(),json=payload(**changes))
            self.assertEqual(response.status_code,422)
            self.assertEqual(response.json()['detail'][0]['loc'][0],'body')
        self.service.ingest.assert_not_awaited()

    async def test_invalid_timestamp_is_sanitized_before_ingestion(self):
        for timestamp in UTC_OVERFLOWS + ("2026-01-01T00:00:00", "PRIVATE_INVALID_TIME"):
            with self.subTest(timestamp=timestamp):
                response = await self.client.post("/intake/tickets", headers=headers(),
                    json=payload(occurred_at=timestamp, body="PRIVATE_TICKET_BODY"))
                self.assertEqual(response.status_code, 422)
                self.assertEqual(response.headers["cache-control"], "no-store")
                error, = response.json()["detail"]
                self.assertEqual(error["loc"], ["body", "occurred_at"])
                self.assertEqual(set(error), {"loc", "msg", "type"})
                for private in (timestamp, "PRIVATE_TICKET_BODY", KEY_A):
                    self.assertNotIn(private, response.text)
        self.service.ingest.assert_not_called()

    async def test_validation_never_echoes_private_inputs_or_supplied_credentials(self):
        response=await self.client.post('/intake/tickets',headers=headers(),json=payload(api_key=KEY_A,subject=" "))
        self.assertEqual(response.status_code,422);self.assertNotIn(KEY_A,response.text)
        for error in response.json()['detail']:
            self.assertNotIn('input',error);self.assertNotIn('ctx',error)
        malformed=await self.client.post('/intake/tickets',headers={**headers(),'Content-Type':'application/json'},content='{'+KEY_A)
        self.assertEqual(malformed.status_code,422);self.assertNotIn(KEY_A,malformed.text)

    async def test_pending_status_returns_no_analysis(self):
        response=await self.client.get('/intake/tickets/'+TICKET_ID,headers=headers())
        self.assertEqual(response.status_code,200)
        data=response.json();self.assertEqual(data['processing_status'],'pending')
        self.assertIsNone(data['analysis']);self.assertIsNone(data['analyzed_at'])
        self.repo.owned_api_ticket.assert_awaited_once_with(TICKET_ID,'client-a')
        self.assertIn('REPEATABLE READ READ ONLY',str(self.session.execute.await_args.args[0]))

    async def test_failed_state_can_return_previous_valid_analysis(self):
        self.state.status='failed';self.state.attempt_count=2;self.state.last_error_code='provider_failed'
        self.reader.get_many.return_value={TICKET_ID:output()}
        response=await self.client.get('/intake/tickets/'+TICKET_ID,headers=headers())
        self.assertEqual(response.status_code,200)
        self.assertEqual(response.json()['processing_status'],'failed')
        self.assertEqual(response.json()['analysis']['priority'],'high')
        self.assertEqual(response.json()['analyzed_at'],'2026-10-19T00:00:00Z')

    async def test_unowned_or_nonexistent_ticket_is_404_before_analysis(self):
        self.repo.owned_api_ticket.return_value=None
        response=await self.client.get('/intake/tickets/'+TICKET_ID,headers=headers())
        self.assertEqual(response.status_code,404)
        self.reader.versions.assert_not_awaited();self.reader.get_many.assert_not_awaited()

    async def test_sanitized_database_and_internal_errors(self):
        marker='PRIVATE_CONNECTION_OR_CUSTOMER_VALUE'
        for error in (SQLAlchemyError(marker),RuntimeError(marker),TicketIdExhausted(marker)):
            self.service.ingest.side_effect=error
            with self.assertLogs('app.routers.intake',level='WARNING') as logs:
                response=await self.client.post('/intake/tickets',headers=headers(),json=payload())
            self.assertEqual(response.status_code,503)
            self.assertNotIn(marker,response.text);self.assertNotIn(marker,'\n'.join(logs.output))

    async def test_read_database_failure_is_sanitized(self):
        self.repo.owned_api_ticket.side_effect=SQLAlchemyError('PRIVATE_DB_VALUE')
        response=await self.client.get('/intake/tickets/'+TICKET_ID,headers=headers())
        self.assertEqual(response.status_code,503);self.assertNotIn('PRIVATE_DB_VALUE',response.text)

    async def test_unknown_error_code_is_not_exposed(self):
        self.state.last_error_code='PRIVATE_UNEXPECTED_VALUE'
        response=await self.client.get('/intake/tickets/'+TICKET_ID,headers=headers())
        self.assertEqual(response.json()['last_error_code'],'processing_failed')

    async def test_legacy_health_stays_public_with_intake_disabled(self):
        with patch.object(settings,'api_integrations',None):
            response=await self.client.get('/health')
        self.assertEqual(response.status_code,200)

    async def test_new_openapi_auth_header_and_unique_operations(self):
        spec=app.openapi();paths=spec['paths']
        self.assertIn('/intake/tickets',paths);self.assertIn('/intake/tickets/{ticket_id}',paths)
        self.assertEqual(spec['components']['securitySchemes']['IntakeAPIKey']['in'],'header')
        for operation in (paths['/intake/tickets']['post'],paths['/intake/tickets/{ticket_id}']['get']):
            self.assertEqual(operation['security'],[{'IntakeAPIKey':[]}])
        retry=next(p for p in paths['/intake/tickets']['post']['parameters'] if p['name']=='Idempotency-Key')
        self.assertTrue(retry['required'])
        ids=[op['operationId'] for methods in paths.values() for op in methods.values()]
        self.assertEqual(len(ids),len(set(ids)))
