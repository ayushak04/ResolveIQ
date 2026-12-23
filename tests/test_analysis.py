"""Permanent offline coverage for cache-aside, processing and legacy contracts."""
from contextlib import asynccontextmanager
import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import unittest
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

os.environ.setdefault("GROQ_API_KEY", "offline-placeholder")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://offline:offline@localhost:55432/offline")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")

from app.main import app
from app.routers.tickets import create_ticket
from dtos.analysis import ClassificationResult, compact_output
from dtos.llm import TriageOutput
from dtos.request import TicketSeedRequest
from models.ticket import Ticket
from repositories.triage_cache_repository import TriageCacheRepository, _key
from services.analysis_reader import AnalysisReader
from services.analysis_policy import input_hash, pipeline_version
from services.overview_service import OverviewService, OVERVIEW_KEY
from services.processing_service import ProcessingService, ProcessingBusy, AnalysisFailed, ProcessingLeaseLost
from services.triage_service import TriageService, PRIMARY_MODEL, FALLBACK_MODEL
from tests.helpers import MemoryAnalysisRepository, MemoryRedis


def ticket():
    return Ticket(id="ticket_901", subject="Offline subject", body="Offline body", from_name="Offline sender",
                  from_email="offline@example.com", created_at=datetime(2026, 1, 1, tzinfo=timezone.utc))


def output(**changes):
    return TriageOutput(**dict(dict(priority="high", category="technical", sentiment="negative", summary="Offline summary", tags=["offline-test"]), **changes))


class ContractTests(unittest.TestCase):
    def test_legacy_schemas_routes_and_operation_ids(self):
        spec = app.openapi()
        contract = {"schemas": spec["components"]["schemas"], "operations": {
            f"{method.upper()} {path}": {k: op[k] for k in ["operationId", "parameters", "requestBody", "responses"] if k in op}
            for path, methods in spec["paths"].items() for method, op in methods.items()}}
        baseline = json.loads((Path(__file__).parent / "fixtures" / "legacy_openapi.json").read_text())
        # Additive routes/schemas are allowed; every frozen legacy component and
        # all six exact method/path/operationId/parameter/body/response contracts
        # must still match the original fixture. Never regenerate that fixture.
        self.assertEqual(len(baseline["operations"]), 6)
        for name, schema in baseline["schemas"].items():
            self.assertIn(name, contract["schemas"])
            self.assertEqual(contract["schemas"][name], schema)
        for operation, definition in baseline["operations"].items():
            self.assertIn(operation, contract["operations"])
            self.assertEqual(contract["operations"][operation], definition)

    def test_storage_tags_bounded_without_changing_public_schema(self):
        self.assertEqual(compact_output(output(tags=[])).tags, [])
        for tags in [["x"] * 6, ["x" * 65], [""]]:
            with self.assertRaises(ValueError):
                compact_output(output(tags=tags))
        self.assertEqual(len(output(tags=["x"] * 6).tags), 6)  # Public contract unchanged.

    def test_fingerprint_only_uses_classifier_input(self):
        value = ticket(); first = input_hash(value)
        value.from_name = "Another sender"
        self.assertEqual(first, input_hash(value))
        value.body += " changed"
        self.assertNotEqual(first, input_hash(value))
        self.assertEqual(len(pipeline_version()), 64)


class ReaderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.ticket = ticket(); self.output = output()
        self.repo = MemoryAnalysisRepository([self.ticket], {self.ticket.id: self.output})
        self.redis = MemoryRedis({self.ticket.id: self.output}, self.repo.versions)
        self.cache = TriageCacheRepository(self.redis)
        self.reader = AnalysisReader(self.repo, self.cache)

    async def test_versioned_cache_hit_avoids_payload_sql(self):
        result = await self.reader.get_many([self.ticket])
        self.assertEqual(result[self.ticket.id], self.output)
        self.repo.get_many.assert_not_called()

    async def test_expiration_loads_durable_record_and_repopulates(self):
        self.redis.values.clear()
        result = await self.reader.get_many([self.ticket])
        self.assertEqual(result[self.ticket.id], self.output)
        self.assertEqual(self.redis.ttls[_key(self.ticket.id)], 604800)

    async def test_redis_outage_returns_durable_record(self):
        self.redis.unavailable = True
        self.assertEqual((await self.reader.get_many([self.ticket]))[self.ticket.id], self.output)

    async def test_unresponsive_cache_is_bounded_and_falls_back_to_sql(self):
        async def slow(*args):
            await asyncio.sleep(30)
        self.redis.mget.side_effect = slow
        with patch("services.cache_policy.CACHE_TIMEOUT_SECONDS", 0.01):
            result = await asyncio.wait_for(self.reader.get_many([self.ticket]), 1)
        self.assertEqual(result[self.ticket.id], self.output)

    async def test_malformed_legacy_and_stale_values_cannot_override_sql(self):
        for raw in ["invalid-json", "[]", self.output.model_dump_json(), json.dumps(dict(self.output.model_dump(), _analysis_token=str(uuid4())))]:
            self.redis.values[_key(self.ticket.id)] = raw
            self.assertEqual((await self.reader.get_many([self.ticket]))[self.ticket.id], self.output)

    async def test_redis_only_result_without_durable_record_is_not_authoritative(self):
        self.repo.versions.clear(); self.repo.records.clear()
        self.assertEqual(await self.reader.get_many([self.ticket]), {})

    async def test_changed_input_and_pipeline_reject_old_results(self):
        self.ticket.body += " changed"
        self.assertEqual(await self.reader.get_many([self.ticket]), {})
        self.ticket = ticket()
        with patch("services.analysis_reader.pipeline_version", return_value="new-pipeline"):
            self.assertEqual(await self.reader.get_many([self.ticket]), {})

    async def test_concurrently_changed_payload_uses_its_committed_token(self):
        self.redis.values.clear()
        self.repo.records[self.ticket.id].analysis_token = uuid4()
        self.assertEqual((await self.reader.get_many([self.ticket]))[self.ticket.id], self.output)
        cached = json.loads(self.redis.values[_key(self.ticket.id)])
        self.assertEqual(cached["_analysis_token"], str(self.repo.records[self.ticket.id].analysis_token))

    async def test_batch_stops_repopulating_cache_after_first_write_failure(self):
        second = ticket(); second.id = "ticket_902"
        repo = MemoryAnalysisRepository([self.ticket, second], {self.ticket.id: self.output, second.id: self.output})
        redis = MemoryRedis(); redis.set.side_effect = ConnectionError("Offline")
        result = await AnalysisReader(repo, TriageCacheRepository(redis)).get_many([self.ticket, second])
        self.assertEqual(len(result), 2)
        redis.set.assert_awaited_once()

    async def test_overview_rejects_unversioned_cache_and_survives_redis_outage(self):
        tickets = Mock(count=AsyncMock(return_value=1), list_all=AsyncMock(return_value=[self.ticket]))
        self.redis.values[OVERVIEW_KEY] = json.dumps(dict(total_tickets=999, by_priority={"low":999}, by_category={}, by_sentiment={}))
        service = OverviewService(tickets, self.cache, self.redis, self.repo)
        first = await service.get_overview()
        self.assertEqual(first.by_priority, {"high":1})
        self.assertEqual(first, await service.get_overview())
        self.redis.unavailable = True
        self.assertEqual(first, await service.get_overview())
        self.assertEqual(first, await service.refresh_overview())


class Sessions:
    def __init__(self, value, fail_commit=None):
        self.ticket = value; self.active = 0; self.transactions = 0; self.events = []
        self.fail_commit = fail_commit

    @asynccontextmanager
    async def __call__(self):
        owner = self
        class Session:
            async def get(self, *args): return owner.ticket
            @asynccontextmanager
            async def begin(self):
                owner.active += 1; owner.transactions += 1
                index = owner.transactions
                try:
                    yield
                    if index == owner.fail_commit:
                        raise RuntimeError("Simulated SQL commit failure")
                    owner.events.append("commit")
                finally:
                    owner.active -= 1
        yield Session()


class ProcessingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sessions = Sessions(ticket())
        self.repo = Mock(ensure_pending=AsyncMock(), lock_processing=AsyncMock(), get_many=AsyncMock(return_value={}),
                         claim=AsyncMock(return_value=True), complete=AsyncMock(return_value=True), fail=AsyncMock())
        self.cache = Mock(set=AsyncMock(), invalidate_overview=AsyncMock())
        async def classify(*args):
            self.assertEqual(self.sessions.active, 0)
            self.assertGreaterEqual(len(self.sessions.events), 1)
            return ClassificationResult(output(), PRIMARY_MODEL)
        self.classifier = Mock(triage_with_metadata=AsyncMock(side_effect=classify))
        self.service = ProcessingService(self.sessions, self.cache, self.classifier)
        self.patch = patch("services.processing_service.AnalysisRepository", return_value=self.repo)
        self.patch.start(); self.addCleanup(self.patch.stop)

    async def test_sql_commits_bracket_provider_and_cache(self):
        async def cache(*args, **kwargs): self.assertEqual(self.sessions.events, ["commit", "commit"])
        self.cache.set.side_effect = cache
        self.assertTrue((await self.service.process("ticket_901")).processed)
        self.repo.complete.assert_awaited_once()

    async def test_finish_commit_failure_never_publishes_successful_cache(self):
        self.sessions.fail_commit = 2
        with self.assertRaises(RuntimeError): await self.service.process("ticket_901")
        self.cache.set.assert_not_called()
        self.repo.fail.assert_awaited_once()

    async def test_initial_claim_commit_failure_never_calls_provider(self):
        self.sessions.fail_commit = 1
        with self.assertRaises(RuntimeError): await self.service.process("ticket_901")
        self.classifier.triage_with_metadata.assert_not_called()
        self.cache.set.assert_not_called()

    async def test_cache_failure_does_not_turn_committed_analysis_into_failure(self):
        self.cache.set.side_effect = ConnectionError("Offline")
        result = await self.service.process("ticket_901")
        self.assertEqual(result.output, output())
        self.repo.fail.assert_not_called()

    async def test_busy_claim_does_not_call_model(self):
        self.repo.claim.return_value = False
        with self.assertRaises(ProcessingBusy): await self.service.process("ticket_901", force=True)
        self.classifier.triage_with_metadata.assert_not_called()

    async def test_provider_failure_has_only_safe_error_code(self):
        self.classifier.triage_with_metadata.side_effect = RuntimeError("sensitive-provider-message")
        with self.assertRaises(AnalysisFailed): await self.service.process("ticket_901")
        self.assertEqual(self.repo.fail.call_args.args[-1], "provider_failed")
        self.cache.set.assert_not_called()

    async def test_model_deadline_records_failure_without_cache_publication(self):
        async def slow(*args):
            await asyncio.sleep(30)
        self.classifier.triage_with_metadata.side_effect = slow
        with patch("services.processing_service.MODEL_TIMEOUT_SECONDS", 0.01):
            with self.assertRaises(AnalysisFailed):
                await self.service.process("ticket_901")
        self.assertEqual(self.repo.fail.call_args.args[-1], "provider_failed")
        self.cache.set.assert_not_called()

    async def test_invalid_bounded_tags_are_not_persisted(self):
        self.classifier.triage_with_metadata.side_effect = None
        self.classifier.triage_with_metadata.return_value = ClassificationResult(output(tags=["x"] * 6), PRIMARY_MODEL)
        with self.assertRaises(AnalysisFailed): await self.service.process("ticket_901")
        self.repo.complete.assert_not_called()
        self.assertEqual(self.repo.fail.call_args.args[-1], "invalid_result")

    async def test_lost_lease_does_not_publish_cache(self):
        self.repo.complete.return_value = False
        with self.assertRaises(ProcessingLeaseLost): await self.service.process("ticket_901")
        self.cache.set.assert_not_called()

    async def test_current_analysis_is_reused_only_when_processing_is_not_forced(self):
        durable = MemoryAnalysisRepository([self.sessions.ticket], {"ticket_901": output()})
        self.repo.get_many.return_value = durable.records
        self.assertFalse((await self.service.process("ticket_901")).processed)
        self.classifier.triage_with_metadata.assert_not_called()
        self.assertTrue((await self.service.process("ticket_901", force=True)).processed)


class APICreationTests(unittest.IsolatedAsyncioTestCase):
    async def test_ticket_commit_happens_before_processing(self):
        value = ticket(); session = Mock(add=Mock(), flush=AsyncMock(), commit=AsyncMock())
        async def process(*args):
            session.commit.assert_awaited_once()
            raise AnalysisFailed()
        service = Mock(process=AsyncMock(side_effect=process))
        request = TicketSeedRequest.model_validate({key: getattr(value,key) for key in ["id","subject","body","from_name","from_email","created_at"]})
        response = await create_ticket(request, session, service)
        self.assertIsNone(response.triage)
        self.assertEqual(response.id, value.id)

    async def test_raw_commit_failure_never_calls_processing(self):
        value = ticket(); session = Mock(add=Mock(), flush=AsyncMock(), commit=AsyncMock(side_effect=RuntimeError("commit")))
        service = Mock(process=AsyncMock())
        request = TicketSeedRequest.model_validate({key: getattr(value,key) for key in ["id","subject","body","from_name","from_email","created_at"]})
        with self.assertRaises(RuntimeError): await create_ticket(request, session, service)
        service.process.assert_not_called()


class ModelMetadataTests(unittest.IsolatedAsyncioTestCase):
    async def test_actual_fallback_model_is_recorded_and_legacy_triage_still_returns_dto(self):
        import groq
        import httpx

        response = httpx.Response(404, request=httpx.Request("POST", "https://example.invalid"))
        unavailable = groq.NotFoundError("Offline", response=response, body={"error": {"code": "model_not_found"}})
        with patch("services.triage_service.ChatGroq", side_effect=[Mock(), Mock()]):
            service = TriageService(api_key="synthetic")
        service._primary.ainvoke = AsyncMock(side_effect=unavailable)
        service._fallback.ainvoke = AsyncMock(return_value=output())
        result = await service.triage_with_metadata("Offline", "Offline")
        self.assertEqual(result.model_identifier, FALLBACK_MODEL)
        self.assertEqual(result.output, output())
        self.assertEqual(await service.triage("Offline", "Offline"), output())
        self.assertEqual((service._primary.ainvoke.await_count, service._fallback.ainvoke.await_count), (2, 2))


class StandaloneTests(unittest.TestCase):
    def test_standalone_form_still_uses_session_state_with_mocked_groq(self):
        from streamlit.testing.v1 import AppTest
        fake = Mock(with_structured_output=Mock(return_value=Mock(invoke=Mock(return_value=output().model_dump()))))
        with patch("langchain_groq.ChatGroq", return_value=fake):
            ui = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "streamlit_app.py"), default_timeout=30).run()
            self.assertEqual(len(ui.exception), 0)
            self.assertIn("Analyze Request", [tab.label for tab in ui.tabs])
            ui.text_input[0].input("Offline sender"); ui.text_input[1].input("Offline subject")
            ui.text_area[0].input("Offline body"); ui.button[0].click().run()
            self.assertEqual(len(ui.exception), 0)
            self.assertEqual(len(ui.session_state.tickets), 51)
