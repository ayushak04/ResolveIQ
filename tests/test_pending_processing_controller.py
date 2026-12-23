"""Offline controller policy/orchestration tests; no database, Redis or Groq."""
import asyncio
from contextlib import ExitStack, asynccontextmanager, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
import os
import io
import logging
import runpy
import subprocess
import sys
import unittest
from unittest.mock import AsyncMock, MagicMock, Mock, patch
from uuid import uuid4
import httpx
from sqlalchemy.dialects import postgresql

os.environ.setdefault("GROQ_API_KEY", "offline-placeholder")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://offline:offline@localhost:55432/offline")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")

from repositories.analysis_repository import AnalysisRepository
from repositories.ticket_repository import TicketRepository
from scripts import triage_all
from scripts.triage_all import build_parser, controller_policy_from_args
from services.automatic_processing_policy import (AutomaticProcessingPolicy,
    CONTROLLER_CONCURRENCY, MAX_AUTOMATIC_ATTEMPTS, MAX_CONTROLLER_ADMISSIONS)
from services.controller_provider_logging import _controller_work
from services.pending_processing_controller import ControllerRunSummary, PendingProcessingController
from services.processing_service import (AnalysisFailed, ProcessingBusy,
    ProcessingResult)
from services.triage_service import TriageService
from services.provider_retry import Failure, ProviderFailure
from tests.test_analysis import output


CUTOFF = datetime(2026, 11, 1, tzinfo=timezone.utc)
SENSITIVE_MARKER = "RESOLVEIQ_SYNTHETIC_TICKET_81fa75c2"


def controller_args(cutoff):
    return ["--pending-controller", "--controller-scope", "api:client-a",
            "--controller-received-before", cutoff]


def policy(**changes):
    values = dict(scopes=frozenset({("api", "client-a"), ("csv", "client-a")} ),
                  received_before=CUTOFF, max_admissions=3)
    values.update(changes)
    return AutomaticProcessingPolicy(**values)


class Sessions:
    @asynccontextmanager
    async def __call__(self):
        yield object()


class ControllerPolicyTests(unittest.TestCase):
    def assert_cli_rejected_before_setup(self, cutoff, diagnostic):
        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.object(sys, "argv", ["triage_all", *controller_args(cutoff)]), \
             patch("sqlalchemy.ext.asyncio.create_async_engine") as engine, \
             patch.object(triage_all.ConnectionPool, "from_url") as pool, \
             patch.object(PendingProcessingController, "run", new_callable=AsyncMock) as run, \
             patch("services.triage_service.ChatGroq") as adapter, \
             redirect_stdout(stdout), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            runpy.run_path(triage_all.__file__, run_name="__main__")
        self.assertEqual(raised.exception.code, 2)
        self.assertIn(diagnostic, stderr.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())
        self.assertNotIn(SENSITIVE_MARKER, stdout.getvalue() + stderr.getvalue())
        engine.assert_not_called()
        pool.assert_not_called()
        run.assert_not_called()
        adapter.assert_not_called()

    def test_invalid_cutoffs_exit_two_before_setup(self):
        for cutoff in ("0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00",
                       "2026-11-01T00:00:00", "2026-02-30T00:00:00Z", SENSITIVE_MARKER,
                       (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()):
            with self.subTest(cutoff=cutoff):
                self.assert_cli_rejected_before_setup(cutoff, "Invalid --controller-received-before")

    def test_valid_cutoffs_normalize_to_same_utc_instant(self):
        for cutoff in ("2026-11-01T00:00:00Z", "2026-11-01T05:30:00+05:30",
                       "2026-10-31T17:00:00-07:00"):
            with self.subTest(cutoff=cutoff):
                args = build_parser().parse_args(controller_args(cutoff))
                normalized = controller_policy_from_args(args).received_before
                self.assertEqual(normalized, CUTOFF)
                self.assertIs(normalized.tzinfo, timezone.utc)

    def test_groq_debug_rejected_at_cli_boundary(self):
        from groq._utils._logs import setup_logging

        # Exercise the installed SDK's environment setup and a separate
        # programmatic logger override when the environment is safe.
        parent = logging.getLogger("groq")
        child = logging.getLogger("groq._response")
        with ExitStack() as stack:
            for logger in (parent, child, logging.getLogger("httpx")):
                stack.callback(logger.setLevel, logger.level)
            with patch.dict(os.environ, {"GROQ_LOG": "debug"}), patch("logging.basicConfig"):
                setup_logging()
                self.assertTrue(parent.isEnabledFor(logging.DEBUG))
                self.assert_cli_rejected_before_setup(CUTOFF.isoformat(), "Disable GROQ_LOG=debug")
            child.setLevel(logging.DEBUG)
            parent.setLevel(logging.INFO)
            with patch.dict(os.environ, {"GROQ_LOG": "info"}):
                self.assert_cli_rejected_before_setup(CUTOFF.isoformat(), "Disable GROQ_LOG=debug")

    def test_cli_setup_failure_exits_nonzero_without_private_traceback(self):
        marker = "PRIVATE_SETTINGS_MARKER"
        # An unparsable URL fails in SQLAlchemy before any engine can connect.
        env = dict(os.environ, DATABASE_URL=marker, GROQ_API_KEY="offline-placeholder")
        proc = subprocess.run([sys.executable, "-B", "-m", "scripts.triage_all",
            "--pending-controller", "--controller-scope", "api:client-a",
            "--controller-received-before", CUTOFF.isoformat()],
            env=env, capture_output=True, text=True, timeout=20)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("Controller stopped", proc.stdout)
        self.assertNotIn(marker, proc.stdout + proc.stderr)
        self.assertNotIn("Traceback", proc.stderr)

    def test_policy_is_explicit_bounded_and_has_fixed_inclusive_upper_cutoff(self):
        value = policy()
        self.assertEqual(value.received_before, CUTOFF)
        self.assertEqual(value.max_admissions, 3)
        self.assertEqual(value.max_attempts, MAX_AUTOMATIC_ATTEMPTS)
        self.assertEqual(CONTROLLER_CONCURRENCY, 1)
        with self.assertRaises(ValueError):
            policy(scopes=frozenset())
        with self.assertRaises(ValueError):
            policy(scopes=frozenset({("website", "site-a")}))
        for source in ("api", "csv"):
            with self.assertRaises(ValueError):
                policy(scopes=frozenset({(source, "local")}))
        with self.assertRaises(ValueError):
            policy(max_admissions=MAX_CONTROLLER_ADMISSIONS + 1)
        for override in ({"output_token_budget": 257}, {"request_timeout_seconds": 21}):
            with self.assertRaises(ValueError):
                policy(**override)
        with self.assertRaises(ValueError):
            policy(received_before=datetime(2026, 11, 1))
        with self.assertRaises(ValueError):
            policy(received_before=datetime.now(timezone.utc) + timedelta(days=1))

    def test_cli_does_not_enable_controller_without_all_required_opt_in(self):
        parser = build_parser()
        self.assertIsNone(controller_policy_from_args(parser.parse_args([])))
        with self.assertRaises(ValueError):
            controller_policy_from_args(parser.parse_args(["--pending-controller"]))
        with self.assertRaises(ValueError):
            controller_policy_from_args(parser.parse_args([
                "--pending-controller", "--controller-received-before", "2026-11-01T00:00:00+00:00",
                "--id", "ticket_1",
            ]))
        with self.assertRaises(ValueError):
            controller_policy_from_args(parser.parse_args([
                "--controller-scope", "api:client-a",
            ]))
        value = controller_policy_from_args(parser.parse_args([
            "--pending-controller", "--controller-scope", "api:client-a",
            "--controller-received-before", "2026-11-01T00:00:00+00:00",
        ]))
        self.assertEqual(value.scopes, frozenset({("api", "client-a")}))
        for manual in (["--id", "x"], ["--force"], ["--limit", "1"]):
            args = parser.parse_args(["--pending-controller", "--controller-scope", "csv:client-a",
                "--controller-received-before", CUTOFF.isoformat(), *manual])
            with self.assertRaises(ValueError):
                controller_policy_from_args(args)
        errors = io.StringIO()
        with redirect_stderr(errors), self.assertRaises(SystemExit) as rejected:
            parser.parse_args(["--pending-controller", "--controller-max-admissions", "PRIVATE_MARKER"])
        self.assertEqual(rejected.exception.code, 2)
        self.assertNotIn("PRIVATE_MARKER", errors.getvalue())

    def test_provider_options_are_explicit_only_for_controller_instances(self):
        primary = Mock(with_structured_output=Mock(return_value=Mock()))
        fallback = Mock(with_structured_output=Mock(return_value=Mock()))
        with patch("services.triage_service.ChatGroq", side_effect=[primary, fallback]) as constructor:
            TriageService(api_key="offline-key", request_timeout=20, sdk_max_retries=0, max_output_tokens=256)
        for call in constructor.call_args_list:
            self.assertEqual(call.kwargs["timeout"], 20)
            self.assertEqual(call.kwargs["max_retries"], 0)
            self.assertEqual(call.kwargs["max_tokens"], 256)
        primary = Mock(with_structured_output=Mock(return_value=Mock()))
        fallback = Mock(with_structured_output=Mock(return_value=Mock()))
        with patch("services.triage_service.ChatGroq", side_effect=[primary, fallback]) as constructor:
            TriageService(api_key="offline-key")
        self.assertNotIn("timeout", constructor.call_args.kwargs)
        self.assertEqual([call.kwargs["max_retries"] for call in constructor.call_args_list], [0, 0])
        self.assertNotIn("max_tokens", constructor.call_args.kwargs)

    def test_shared_selection_claim_predicate_uses_only_trusted_metadata_and_durable_state(self):
        from sqlalchemy import select
        from models.analysis import TicketProcessing
        from repositories.processing_eligibility import automatic_processing_predicates
        query = select(TicketProcessing.ticket_id).where(*automatic_processing_predicates(policy()))
        sql = str(query.compile(dialect=postgresql.dialect()))
        self.assertIn("ticket_ingestion.source", sql)
        self.assertIn("ticket_ingestion.origin", sql)
        self.assertIn("ticket_ingestion.received_at <=", sql)
        self.assertIn("ticket_processing.attempt_count <", sql)
        self.assertIn("ticket_processing.lease_expires_at <= clock_timestamp()", sql)
        self.assertIn("ticket_analyses", sql)


class ControllerEligibilitySqlTests(unittest.IsolatedAsyncioTestCase):
    async def test_csv_predicate_is_correlated_in_discovery_and_claim(self):
        result = Mock()
        result.scalars.return_value.all.return_value = []
        session = Mock(execute=AsyncMock(return_value=result))
        await TicketRepository(session).discover_automatic_processing_ids(policy())
        discovery = session.execute.await_args.args[0].compile(dialect=postgresql.dialect())
        await AnalysisRepository(session).claim("synthetic", uuid4(), 180, automatic_policy=policy())
        claim = session.execute.await_args.args[0].compile(dialect=postgresql.dialect())

        for statement in (discovery, claim):
            sql = str(statement)
            self.assertIn("FROM csv_import_rows JOIN csv_imports ON csv_imports.id = csv_import_rows.import_id", sql)
            self.assertIn("csv_import_rows.ticket_id = ticket_ingestion.ticket_id", sql)
            self.assertIn("csv_imports.origin = ticket_ingestion.origin", sql)
            self.assertIn("csv_import_rows.outcome =", sql)
            self.assertIn("accepted", statement.params.values())
            self.assertIn(CUTOFF, statement.params.values())
            self.assertNotIn("csv_imports.status", sql)

    async def test_rest_only_and_manual_statements_do_not_reference_csv_tables(self):
        result = Mock()
        result.scalars.return_value.all.return_value = []
        session = Mock(execute=AsyncMock(return_value=result))
        rest_policy = policy(scopes=frozenset({("api", "client-a")}))
        await TicketRepository(session).discover_automatic_processing_ids(rest_policy)
        for automatic_policy in (rest_policy, None):
            await AnalysisRepository(session).claim("synthetic", uuid4(), 180, automatic_policy=automatic_policy)
        for call in session.execute.await_args_list:
            sql = str(call.args[0].compile(dialect=postgresql.dialect()))
            self.assertNotIn("csv_import", sql)


class ControllerRunTests(unittest.IsolatedAsyncioTestCase):
    async def test_httpx_request_logs_are_private_during_controller_run(self):
        credential = "RESOLVEIQ_SYNTHETIC_URL_CREDENTIAL_551b"
        outside_message = "unrelated HTTPX INFO from a sibling task"
        url_logger = logging.getLogger("httpx")
        loop = asyncio.get_running_loop()
        for url_env, use_sdk_info, use_credential in (
            ("GROQ_API_BASE", True, True),
            ("GROQ_BASE_URL", False, True),
            ("GROQ_API_BASE", False, False),
        ):
            with self.subTest(url_env=url_env, sdk_info=use_sdk_info, credential=use_credential), ExitStack() as stack:
                stdout, stderr = io.StringIO(), io.StringIO()
                requests, classifiers = [], []
                release = asyncio.Event()
                expected = output()
                base_url = f"https://review:{credential}@example.invalid/gateway" if use_credential else (
                    "https://example.invalid/gateway")

                def reply(request):
                    requests.append(request)
                    if use_credential:
                        code = "model_decommissioned" if len(requests) == 1 else "invalid_request_error"
                        return httpx.Response(400, json={"error": {"code": code, "message": SENSITIVE_MARKER}})
                    return httpx.Response(200, json={"choices": [{
                        "index": 0, "finish_reason": "tool_calls", "message": {
                            "role": "assistant", "tool_calls": [{"id": "synthetic-call", "type": "function",
                                "function": {"name": "TriageOutput", "arguments": expected.model_dump_json()}}]
                        }
                    }]})

                transport = httpx.MockTransport(reply)

                class SyncClient(httpx.Client):
                    def __init__(self, **kwargs):
                        super().__init__(transport=transport, trust_env=False, **kwargs)

                class AsyncClient(httpx.AsyncClient):
                    def __init__(self, **kwargs):
                        super().__init__(transport=transport, trust_env=False, **kwargs)

                async def unrelated():
                    await release.wait()
                    url_logger.info(outside_message)

                def build_processing(sessions, cache, classifier, **kwargs):
                    classifiers.append(classifier)

                    async def process(*args, **kwargs):
                        release.set()
                        await sibling
                        if use_credential:
                            with self.assertRaises(ProviderFailure) as failure:
                                await classifier.triage_with_metadata("Synthetic", SENSITIVE_MARKER)
                            self.assertEqual(failure.exception.category, Failure.INVALID_REQUEST)
                            raise AnalysisFailed(durable_failure_recorded=True)
                        result = await classifier.triage_with_metadata("Synthetic", SENSITIVE_MARKER)
                        self.assertEqual(result.output, expected)
                        return ProcessingResult(Mock(), result.output, True)

                    return Mock(process=process)

                stack.enter_context(patch.dict(os.environ))
                for name in ("GROQ_LOG", "GROQ_API_BASE", "GROQ_BASE_URL"):
                    os.environ.pop(name, None)
                os.environ[url_env] = base_url
                groq_logger = logging.getLogger("groq")
                for logger in (url_logger, groq_logger):
                    stack.callback(logger.setLevel, logger.level)
                if use_sdk_info:
                    os.environ["GROQ_LOG"] = "info"
                    from groq._utils._logs import setup_logging
                    with patch("logging.basicConfig"):
                        setup_logging()
                else:
                    url_logger.setLevel(logging.INFO)
                self.assertTrue(url_logger.isEnabledFor(logging.INFO))

                original_filters, original_debug = url_logger.filters[:], loop.get_debug()
                capture = logging.StreamHandler(stderr)
                emitted = stack.enter_context(patch.object(capture, "emit", wraps=capture.emit))
                url_logger.addHandler(capture)
                stack.callback(url_logger.removeHandler, capture)
                stack.enter_context(patch.object(url_logger, "propagate", False))
                stack.enter_context(redirect_stdout(stdout))
                stack.enter_context(redirect_stderr(stderr))
                stack.enter_context(patch("services.triage_service.httpx.Client", SyncClient))
                stack.enter_context(patch("services.triage_service.httpx.AsyncClient", AsyncClient))
                stack.enter_context(patch("services.pending_processing_controller.TicketRepository."
                    "discover_automatic_processing_ids", AsyncMock(return_value=["synthetic"])))
                stack.enter_context(patch("services.pending_processing_controller.ProcessingService",
                    side_effect=build_processing))
                baseline_tasks = asyncio.all_tasks()
                sibling = asyncio.create_task(unrelated())
                try:
                    summary = await PendingProcessingController(Sessions(), Mock(), policy()).run()
                finally:
                    release.set()
                    await sibling
                self.assertFalse(summary.stopped)
                self.assertEqual((summary.admitted, summary.processed, summary.failed),
                                 (1, int(not use_credential), int(use_credential)))
                self.assertEqual(len(requests), 2 if use_credential else 1)
                for request in requests:
                    self.assertEqual(request.url.host, "example.invalid")
                    self.assertEqual(request.url.path, "/gateway/openai/v1/chat/completions")
                    self.assertTrue(request.url.password == (credential if use_credential else ""))
                    self.assertIn(SENSITIVE_MARKER.encode(), request.content)
                for model in (classifiers[0]._primary_client, classifiers[0]._fallback_client):
                    self.assertEqual((model.request_timeout, model.max_retries, model.max_tokens), (20, 0, 256))
                    self.assertTrue(model.http_client.is_closed and model.http_async_client.is_closed)
                self.assertEqual(url_logger.filters, original_filters)
                self.assertEqual(loop.get_debug(), original_debug)
                self.assertFalse(_controller_work.get())
                self.assertFalse(asyncio.all_tasks() - baseline_tasks)
                records = [call.args[0] for call in emitted.call_args_list]
                captured = stdout.getvalue() + stderr.getvalue() + "".join(record.getMessage() for record in records)
                self.assertFalse(any(marker in captured for marker in (credential, SENSITIVE_MARKER)),
                                 "Private provider content reached an output or logging handler")
                self.assertEqual([record.getMessage() for record in records], [outside_message])

    async def test_groq_mocked_error_cannot_log_ticket_after_runtime_debug_change(self):
        requests = []
        def provider_error(request):
            # Verify the actual adapter sent the synthetic ticket to the fake
            # transport, which reflects the marker in its error too.
            self.assertIn(SENSITIVE_MARKER.encode(), request.content)
            requests.append(request)
            code = "model_decommissioned" if len(requests) == 1 else "invalid_request_error"
            return httpx.Response(400, json={"error": {"code": code, "message": SENSITIVE_MARKER}})

        transport = httpx.MockTransport(provider_error)

        class SyncClient(httpx.Client):
            def __init__(self, **kwargs):
                super().__init__(transport=transport, trust_env=False, **kwargs)

        class AsyncClient(httpx.AsyncClient):
            def __init__(self, **kwargs):
                super().__init__(transport=transport, trust_env=False, **kwargs)

        stdout, stderr, sdk_messages = io.StringIO(), io.StringIO(), io.StringIO()
        sdk_log = logging.getLogger("groq._base_client")
        handler = logging.StreamHandler(sdk_messages)
        console = logging.StreamHandler(stderr)
        real_service = None
        loop = asyncio.get_running_loop()

        async def process(*args, **kwargs):
            # After safe startup and admission, change the actual originating
            # logger to DEBUG. Handler thresholds alone cannot protect this.
            sdk_log.setLevel(logging.DEBUG)
            self.assertTrue(sdk_log.isEnabledFor(logging.DEBUG))
            self.assertFalse(loop.get_debug())
            with self.assertRaises(ProviderFailure) as failure:
                await real_service.triage_with_metadata("Synthetic", SENSITIVE_MARKER)
            self.assertEqual(failure.exception.category, Failure.INVALID_REQUEST)
            raise AnalysisFailed(durable_failure_recorded=True)

        def processing_factory(sessions, cache, classifier, **kwargs):
            nonlocal real_service
            real_service = classifier
            return Mock(process=process)

        with ExitStack() as stack:
            stack.callback(loop.set_debug, loop.get_debug())
            loop.set_debug(True)
            stack.callback(sdk_log.setLevel, sdk_log.level)
            original_filters = sdk_log.filters[:]
            sdk_log.setLevel(logging.INFO)
            sdk_log.addHandler(handler)
            stack.callback(sdk_log.removeHandler, handler)
            root = logging.getLogger()
            root.addHandler(console)
            stack.callback(root.removeHandler, console)
            stack.enter_context(redirect_stdout(stdout))
            stack.enter_context(redirect_stderr(stderr))
            stack.enter_context(patch.dict(os.environ, {"GROQ_LOG": "info"}))
            stack.enter_context(patch("services.triage_service.httpx.Client", SyncClient))
            stack.enter_context(patch("services.triage_service.httpx.AsyncClient", AsyncClient))
            stack.enter_context(patch("services.pending_processing_controller.TicketRepository."
                "discover_automatic_processing_ids", AsyncMock(return_value=["synthetic"])))
            stack.enter_context(patch("services.pending_processing_controller.ProcessingService",
                side_effect=processing_factory))
            summary = await PendingProcessingController(Sessions(), Mock(), policy()).run()
            self.assertFalse(summary.stopped)
            self.assertEqual((summary.admitted, summary.failed, len(requests)), (1, 1, 2))
            self.assertEqual(sdk_log.filters, original_filters)
            self.assertTrue(loop.get_debug())
            self.assertNotIn(SENSITIVE_MARKER, stdout.getvalue() + stderr.getvalue() + sdk_messages.getvalue())

    async def _run(self, candidates, outcomes):
        repo = Mock(discover_automatic_processing_ids=AsyncMock(return_value=candidates))
        service = Mock(process=AsyncMock(side_effect=outcomes))
        classifier = Mock(aclose=AsyncMock())
        with patch("services.pending_processing_controller.TicketRepository", return_value=repo), \
             patch("services.pending_processing_controller.ProcessingService", return_value=service) as processing:
            result = await PendingProcessingController(Sessions(), Mock(), policy(),
                classifier_factory=lambda _: classifier).run()
        return result, repo, service, processing, classifier

    async def test_single_run_deduplicates_and_never_admits_over_policy_bound(self):
        processed = ProcessingResult(Mock(), output(), True)
        result, repo, service, processing, classifier = await self._run(
            ["a", "a", "b", "c", "d"], [processed, ProcessingBusy(), processed])
        self.assertEqual((result.selected, result.admitted, result.processed, result.contended), (3, 3, 2, 1))
        self.assertEqual([call.args[0] for call in service.process.await_args_list], ["a", "b", "c"])
        self.assertTrue(all(call.kwargs["automatic_policy"].max_attempts == 2
                            for call in service.process.await_args_list))
        processing.assert_called_once()
        classifier.aclose.assert_awaited_once()

    async def test_unconfirmed_failure_stops_new_admissions_and_cleanup_still_runs(self):
        result, _, service, _, classifier = await self._run(
            ["a", "b"], [AnalysisFailed(durable_failure_recorded=False)])
        self.assertTrue(result.stopped)
        self.assertEqual((result.admitted, result.failed), (1, 1))
        self.assertEqual(service.process.await_count, 1)
        classifier.aclose.assert_awaited_once()

    async def test_durable_provider_failure_is_not_automatically_retried_in_same_run(self):
        processed = ProcessingResult(Mock(), output(), True)
        result, _, service, _, _ = await self._run(
            ["a", "b"], [AnalysisFailed(durable_failure_recorded=True), processed])
        self.assertFalse(result.stopped)
        self.assertEqual((result.admitted, result.failed, result.processed), (2, 1, 1))
        self.assertEqual([call.args[0] for call in service.process.await_args_list], ["a", "b"])

    async def test_deadline_during_discovery_and_before_admission(self):
        async def blocked(*args):
            await asyncio.Future()
        for discover in (AsyncMock(side_effect=blocked), AsyncMock(return_value=["a"])):
            with patch("services.pending_processing_controller.RUN_DEADLINE_SECONDS", 0.05), \
                 patch("services.pending_processing_controller.TicketRepository.discover_automatic_processing_ids", discover):
                classifier = Mock(aclose=AsyncMock(), triage_with_metadata=AsyncMock())
                summary = await PendingProcessingController(Sessions(), Mock(), policy(),
                    classifier_factory=lambda _: classifier).run()
                self.assertTrue(summary.stopped)
                self.assertEqual(summary.admitted, 0)
                classifier.triage_with_metadata.assert_not_called()

    async def test_provider_partial_construction_and_close_error_attempt_all_transports(self):
        for build_failure in (False, True):
            sync, asynchronous = MagicMock(), MagicMock()
            asynchronous.__aexit__.side_effect = RuntimeError("private-close")
            fallback = RuntimeError("private-construction") if build_failure else Mock()
            with patch("services.triage_service.httpx.Client", return_value=sync), \
                 patch("services.triage_service.httpx.AsyncClient", return_value=asynchronous), \
                 patch("services.triage_service.ChatGroq", side_effect=[Mock(), fallback]) as groq:
                with self.assertRaises(RuntimeError):
                    classifier = await TriageService.for_controller(policy())
                    await classifier.aclose()
            for call in groq.call_args_list:
                self.assertIs(call.kwargs["http_client"], sync.__enter__.return_value)
                self.assertIs(call.kwargs["http_async_client"], asynchronous.__aenter__.return_value)
                self.assertEqual((call.kwargs["timeout"], call.kwargs["max_retries"], call.kwargs["max_tokens"]),
                                 (20, 0, 256))
            sync.__exit__.assert_called_once()
            asynchronous.__aexit__.assert_awaited_once()

    async def test_installed_adapter_uses_owned_transports_and_budgets_without_sending(self):
        service = await TriageService.for_controller(policy())
        try:
            for model in (service._primary_client, service._fallback_client):
                self.assertEqual((model.request_timeout, model.max_retries, model.max_tokens), (20, 0, 256))
                self.assertEqual(model.async_client._client.max_retries, 0)
                self.assertEqual(model.async_client._client.timeout, 20)
                self.assertIs(model.async_client._client._client, model.http_async_client)
        finally:
            await service.aclose()
        for model in (service._primary_client, service._fallback_client):
            self.assertTrue(model.http_client.is_closed)
            self.assertTrue(model.http_async_client.is_closed)

    async def test_discovery_exception_is_sanitized_before_cli_reporting(self):
        marker = "PRIVATE_DISCOVERY_ERROR"
        with patch("services.pending_processing_controller.TicketRepository.discover_automatic_processing_ids",
                   AsyncMock(side_effect=RuntimeError(marker))), self.assertLogs("services.pending_processing_controller") as logs:
            summary = await PendingProcessingController(Sessions(), Mock(), policy()).run()
        self.assertTrue(summary.stopped)
        self.assertEqual(summary.admitted, 0)
        self.assertNotIn(marker, str(logs.output) + summary.safe_text())

    async def test_owned_cli_resources_exit_status_and_sanitized_errors(self):
        marker = "SYNTHETIC_PRIVATE_MARKER"
        for case in ("ok", "stopped", "setup", "discovery", "cleanup", "cancel"):
            with self.subTest(case=case):
                engine = Mock(dispose=AsyncMock())
                pool = Mock(disconnect=AsyncMock())
                client = Mock(aclose=AsyncMock())
                run = AsyncMock(return_value=ControllerRunSummary(stopped=case == "stopped"))
                if case == "cleanup":
                    client.aclose.side_effect = RuntimeError(marker)
                if case == "cancel":
                    run.side_effect = asyncio.CancelledError()
                if case == "discovery":
                    run.side_effect = RuntimeError(marker)
                stdout = io.StringIO()
                with patch.object(triage_all, "_controller_engine", return_value=engine), \
                     patch.object(triage_all.ConnectionPool, "from_url", return_value=pool), \
                     patch.object(triage_all, "Redis", return_value=client,
                                  side_effect=RuntimeError(marker) if case == "setup" else None), \
                     patch.object(PendingProcessingController, "run", run), redirect_stdout(stdout):
                    invocation = triage_all.main(None, None, False, controller_policy=policy())
                    if case == "cancel":
                        with self.assertRaises(asyncio.CancelledError):
                            await invocation
                    else:
                        self.assertEqual(await invocation, 0 if case == "ok" else 1)
                self.assertNotIn(marker, stdout.getvalue())
                engine.dispose.assert_awaited_once()
                pool.disconnect.assert_awaited_once()
                self.assertEqual(client.aclose.await_count, int(case != "setup"))

    async def test_cancelled_processing_closes_classifier_on_owner_loop(self):
        entered = asyncio.Event()
        loop = asyncio.get_running_loop()
        debug = loop.get_debug()
        url_logger = logging.getLogger("httpx")
        original_filters = url_logger.filters[:]
        async def blocked(*args, **kwargs):
            entered.set()
            await asyncio.Future()
        async def close():
            self.assertIs(asyncio.get_running_loop(), loop)
            self.assertTrue(_controller_work.get())
            self.assertEqual(len(url_logger.filters), len(original_filters) + 1)
            self.assertFalse(url_logger.filter(logging.LogRecord("httpx", logging.INFO, "", 0, "probe", (), None)))
        classifier = Mock(aclose=AsyncMock(side_effect=close))

        async def run_and_check_restoration():
            try:
                await PendingProcessingController(Sessions(), Mock(), policy(),
                    classifier_factory=lambda _: classifier).run()
            finally:
                self.assertEqual(url_logger.filters, original_filters)
                self.assertEqual(loop.get_debug(), debug)
                self.assertFalse(_controller_work.get())

        with patch("services.pending_processing_controller.TicketRepository.discover_automatic_processing_ids",
                   AsyncMock(return_value=["a", "b"])), \
             patch("services.pending_processing_controller.ProcessingService.process", AsyncMock(side_effect=blocked)) as process:
            task = asyncio.create_task(run_and_check_restoration())
            try:
                await asyncio.wait_for(entered.wait(), 2)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            process.assert_awaited_once()
            classifier.aclose.assert_awaited_once()

    async def test_httpx_filter_restored_when_classifier_shutdown_raises(self):
        url_logger = logging.getLogger("httpx")
        original_filters = url_logger.filters[:]
        loop = asyncio.get_running_loop()
        debug = loop.get_debug()

        async def close():
            self.assertTrue(_controller_work.get())
            self.assertEqual(len(url_logger.filters), len(original_filters) + 1)
            raise RuntimeError(SENSITIVE_MARKER)

        classifier = Mock(aclose=AsyncMock(side_effect=close))
        with patch("services.pending_processing_controller.TicketRepository.discover_automatic_processing_ids",
                   AsyncMock(return_value=["a"])), \
             patch("services.pending_processing_controller.ProcessingService.process",
                   AsyncMock(return_value=ProcessingResult(Mock(), output(), True))), \
             self.assertLogs("services.pending_processing_controller") as logs:
            summary = await PendingProcessingController(Sessions(), Mock(), policy(),
                classifier_factory=lambda _: classifier).run()
        self.assertTrue(summary.stopped)
        self.assertEqual(summary.processed, 1)
        classifier.aclose.assert_awaited_once()
        self.assertNotIn(SENSITIVE_MARKER, "".join(logs.output))
        self.assertEqual(url_logger.filters, original_filters)
        self.assertEqual(loop.get_debug(), debug)
        self.assertFalse(_controller_work.get())
