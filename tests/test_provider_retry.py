"""Offline provider policy tests. All requests use fakes or in-memory HTTP transports."""
import asyncio
from datetime import timedelta
from email.utils import formatdate
import json
import ssl
import unittest
from unittest.mock import AsyncMock, Mock, call, patch

import groq
import httpx

from langchain_core.exceptions import OutputParserException

from tests.test_analysis import Sessions, output, ticket
from tests.test_pending_processing_controller import policy
from app.dependencies import get_triage_service
from scripts import triage_all
from services.processing_service import AnalysisFailed, ProcessingLeaseLost, ProcessingService
from services.provider_retry import Failure, ProviderFailure
from services.triage_service import FALLBACK_MODEL, PRIMARY_MODEL, TriageService


def status_error(status, code=None, headers=None):
    request = httpx.Request("POST", "https://example.invalid")
    body = {"error": {"code": code, "message": "PRIVATE_RESPONSE"}}
    response = httpx.Response(status, request=request, headers=headers, json=body)
    cls = {400: groq.BadRequestError, 401: groq.AuthenticationError, 403: groq.PermissionDeniedError,
           404: groq.NotFoundError, 429: groq.RateLimitError, 503: groq.InternalServerError}
    return cls.get(status, groq.APIStatusError)("PRIVATE_RESPONSE", response=response, body=body)


def fake_service(primary, fallback=(), **options):
    chains = [Mock(ainvoke=AsyncMock(side_effect=items)) for items in (primary, fallback)]
    adapters = [Mock(with_structured_output=Mock(return_value=chain)) for chain in chains]
    with patch("services.triage_service.ChatGroq", side_effect=adapters):
        return TriageService(api_key="synthetic", **options)


class RegressionTests(unittest.IsolatedAsyncioTestCase):
    async def test_generate_json_message_does_not_trigger_throttling_or_fallback(self):
        error = RuntimeError("Failed to generate JSON")
        service = fake_service([error] * 4, [error] * 4)
        with patch("asyncio.sleep", new_callable=AsyncMock) as wait:
            with self.assertRaises(ProviderFailure) as failure:
                await service.triage("Synthetic", "Synthetic")
        self.assertEqual(failure.exception.category, Failure.UNKNOWN)
        self.assertEqual((service._primary.ainvoke.await_count, service._fallback.ainvoke.await_count,
                          wait.await_count), (1, 0, 0))

    async def test_invalid_credentials_cannot_be_rescued_by_fallback(self):
        service = fake_service([status_error(401)], [output()])
        with self.assertRaises(ProviderFailure) as failure:
            await service.triage("Synthetic", "Synthetic")
        self.assertEqual(failure.exception.category, Failure.AUTHENTICATION)
        service._primary.ainvoke.assert_awaited_once()
        service._fallback.ainvoke.assert_not_called()


class RetryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.now = 100.0
        self.enterContext(patch("services.triage_service._clock", side_effect=lambda: self.now))
        self.enterContext(patch("services.triage_service.time", return_value=1700000000))
        self.jitter = self.enterContext(patch("services.triage_service.uniform", side_effect=lambda a, b: b / 2))
        self.sleep = self.enterContext(patch("asyncio.sleep", new=AsyncMock(side_effect=self.advance)))

    async def advance(self, seconds):
        self.now += seconds

    async def rejected(self, service, category, counts=(1, 0), **options):
        with self.assertRaises(ProviderFailure) as caught:
            await service.triage_with_metadata("PRIVATE_SUBJECT", "PRIVATE_BODY", **options)
        self.assertEqual(caught.exception.category, category)
        self.assertEqual(str(caught.exception), category.value)
        self.assertIsNone(caught.exception.__context__)
        self.assertEqual((service._primary.ainvoke.await_count, service._fallback.ainvoke.await_count), counts)

    async def test_primary_success_preserves_validated_output_and_identity(self):
        service = fake_service([output().model_dump()])
        result = await service.triage_with_metadata("a", "b")
        self.assertEqual((result.model_identifier, result.output), (PRIMARY_MODEL, output()))
        service._primary.ainvoke.assert_awaited_once()
        service._fallback.ainvoke.assert_not_called()
        self.sleep.assert_not_called()

    async def test_rate_limit_recovers_and_uses_full_jitter_bounds(self):
        service = fake_service([status_error(429, "rate_limit_exceeded")] * 3 + [output()])
        self.assertEqual(await service.triage("a", "b"), output())
        self.assertEqual(self.jitter.call_args_list, [call(0, 1), call(0, 2), call(0, 4)])
        self.assertEqual(self.sleep.await_args_list, [call(0.5), call(1.0), call(2.0)])
        self.assertEqual(service._primary.ainvoke.await_count, 4)
        service._fallback.ainvoke.assert_not_called()

    async def test_retry_after_is_a_floor_for_seconds_dates_and_milliseconds(self):
        for headers, expected in (({"Retry-After": "6"}, 6), ({"retry-after": "0"}, 0.5),
                                  ({"Retry-After": formatdate(1700000007, usegmt=True)}, 7),
                                  ({"retry-after-ms": "1500"}, 1.5)):
            with self.subTest(headers=headers):
                service = fake_service([status_error(429, headers=headers), output()])
                self.assertEqual(await service.triage("a", "b"), output())
                self.sleep.assert_awaited_once_with(expected)
                self.sleep.reset_mock()
                self.assertEqual(service._primary.ainvoke.await_count, 2)

    async def test_bad_retry_after_uses_jitter(self):
        for value in ("nonsense", "-1", "NaN", "", "Wed, 31 Feb 2027 12:00:00 GMT"):
            with self.subTest(value=value):
                service = fake_service([status_error(503, headers={"Retry-After": value}), output()])
                self.assertEqual(await service.triage("a", "b"), output())
                self.sleep.assert_awaited_once_with(0.5)
                self.sleep.reset_mock()
                self.assertEqual(service._primary.ainvoke.await_count, 2)

    async def test_excessive_retry_after_never_sleeps_or_switches_early(self):
        for status, code in ((429, None), (503, None), (503, "model_unavailable")):
            for delay in ("91", "99999999999", "9" * 500):
                with self.subTest(status=status, code=code):
                    service = fake_service([status_error(status, code, {"Retry-After": delay})])
                    await self.rejected(service, Failure.DEADLINE, deadline=self.now + 110)
        self.sleep.assert_not_called()

    async def test_http_date_and_repeated_delays_preserve_the_longest_wait(self):
        # The HTTP asctime form is in GMT even though it has no zone suffix.
        for headers, delay in (({"Retry-After": "Tue Nov 14 22:13:27 2023"}, 7),
                               ([("Retry-After", "12"), ("Retry-After", "10")], 12)):
            with self.subTest(headers=headers):
                self.sleep.reset_mock()
                service = fake_service([status_error(429, headers=headers), output()])
                self.assertEqual(await service.triage("a", "b"), output())
                self.sleep.assert_awaited_once_with(delay)

    async def test_retry_after_rejects_non_decimal_numeric_syntax(self):
        for value in ("1_0", "Infinity", "1e2"):
            with self.subTest(value=value):
                self.sleep.reset_mock()
                service = fake_service([status_error(429, headers={"Retry-After": value}), output()])
                self.assertEqual(await service.triage("a", "b"), output())
                self.sleep.assert_awaited_once_with(0.5)

    async def test_repeated_headers_cannot_override_a_veto_or_exceed_the_deadline(self):
        veto = [("x-should-retry", "true"), ("x-should-retry", "false")]
        await self.rejected(fake_service([status_error(429, headers=veto)]), Failure.RATE_LIMIT)
        delays = [("Retry-After", "91"), ("Retry-After", "1")]
        await self.rejected(fake_service([status_error(429, headers=delays)]), Failure.DEADLINE,
                            deadline=self.now + 110)
        self.sleep.assert_not_called()

    async def test_retry_after_exact_fit_and_just_over_the_budget(self):
        for delay in ("90", "90.001"):
            service = fake_service([status_error(429, headers={"Retry-After": delay}), output()])
            if delay == "90":
                result = await service.triage_with_metadata("a", "b", deadline=self.now + 110)
                self.assertEqual(result.output, output())
                self.sleep.assert_awaited_once_with(90)
                self.sleep.reset_mock()
            else:
                await self.rejected(service, Failure.DEADLINE, deadline=self.now + 110)
                self.sleep.assert_not_called()

    async def test_late_result_cannot_consume_the_reserved_write_window(self):
        async def late(messages):
            # Synchronous adapter work can finish before asyncio delivers cancellation.
            self.now += 21
            return output()

        await self.rejected(fake_service(late), Failure.DEADLINE, deadline=self.now + 20)
        await self.rejected(fake_service(late), Failure.TIMEOUT, deadline=self.now + 110)
        self.sleep.assert_not_called()

    async def test_provider_wide_outage_exhausts_three_retries_without_switching(self):
        for status, category in ((429, Failure.RATE_LIMIT), (503, Failure.UNAVAILABLE)):
            with self.subTest(status=status):
                service = fake_service([status_error(status)] * 4)
                await self.rejected(service, category, (4, 0))
                self.assertEqual(self.sleep.await_count, 3)
                self.sleep.reset_mock()

    async def test_provider_retry_veto_and_unrecognized_codes_fail_closed(self):
        for status, code, category in ((429, None, Failure.RATE_LIMIT), (503, None, Failure.UNAVAILABLE),
                                       (400, "model_decommissioned", Failure.MODEL_UNAVAILABLE)):
            error = status_error(status, code, {"x-should-retry": "false"})
            await self.rejected(fake_service([error]), category)
        for status in (429, 503):
            await self.rejected(fake_service([status_error(status, "unrecognized")]), Failure.UNKNOWN)
        response = status_error(429, "insufficient_quota").response
        direct = httpx.HTTPStatusError("private", response=response, request=response.request)
        await self.rejected(fake_service([direct]), Failure.ACCOUNT_LIMIT)
        self.sleep.assert_not_called()

    async def test_permanent_errors_never_retry_or_switch(self):
        for status, code, category in (
            (401, "model_not_found", Failure.AUTHENTICATION), (403, "model_unavailable", Failure.AUTHORIZATION),
            (402, None, Failure.ACCOUNT_LIMIT), (429, "insufficient_quota", Failure.ACCOUNT_LIMIT),
            (429, "account_deactivated", Failure.ACCOUNT_LIMIT), (400, None, Failure.INVALID_REQUEST),
            (404, None, Failure.CONFIGURATION), (422, None, Failure.INVALID_REQUEST),
            (400, "json_validate_failed", Failure.INVALID_JSON), (400, "tool_use_failed", Failure.INVALID_OUTPUT),
        ):
            with self.subTest(status=status, code=code):
                await self.rejected(fake_service([status_error(status, code)]), category)
        self.sleep.assert_not_called()

    async def test_invalid_json_and_schema_do_not_repeat_completed_inference(self):
        for result, category in (
            (json.JSONDecodeError("PRIVATE_RESPONSE", "invalid", 0), Failure.INVALID_JSON),
            (OutputParserException("PRIVATE_RESPONSE"), Failure.INVALID_JSON),
            ({"priority": "PRIVATE_RESPONSE"}, Failure.INVALID_OUTPUT), (None, Failure.INVALID_OUTPUT),
        ):
            with self.subTest(category=category):
                await self.rejected(fake_service([result]), category)
        self.sleep.assert_not_called()

    async def test_only_confirmed_connection_setup_failures_retry(self):
        request = httpx.Request("POST", "https://example.invalid")
        for cause in (httpx.ConnectError("offline"), httpx.ConnectTimeout("offline"), httpx.PoolTimeout("offline")):
            with self.subTest(cause=type(cause)):
                error = groq.APIConnectionError(request=request) if isinstance(cause, httpx.ConnectError) else (
                    groq.APITimeoutError(request=request))
                error.__cause__ = cause
                service = fake_service([error, output()])
                self.assertEqual(await service.triage("a", "b"), output())
                self.assertEqual(service._primary.ainvoke.await_count, 2)
                service._fallback.ainvoke.assert_not_called()
        self.assertEqual(self.sleep.await_count, 3)

    async def test_invalid_connection_configuration_stops(self):
        error = httpx.ConnectError("private")
        error.__cause__ = ssl.SSLCertVerificationError()
        for cause in (httpx.InvalidURL("private"), httpx.UnsupportedProtocol("private"), error):
            await self.rejected(fake_service([cause]), Failure.CONFIGURATION)
        self.sleep.assert_not_called()

    async def test_uncertain_acceptance_never_resends(self):
        request = httpx.Request("POST", "https://example.invalid")
        lost = groq.APIConnectionError(request=request)
        lost.__cause__ = httpx.ReadError("private")
        for error in (groq.APITimeoutError(request=request), TimeoutError(), httpx.ReadTimeout("lost"),
                      httpx.WriteTimeout("lost"), status_error(504), status_error(408)):
            await self.rejected(fake_service([error]), Failure.TIMEOUT)
        for error in (lost, groq.APIConnectionError(request=request), httpx.RemoteProtocolError("lost"),
                      httpx.WriteError("lost"), status_error(502), status_error(500)):
            await self.rejected(fake_service([error]), Failure.AMBIGUOUS)
        self.sleep.assert_not_called()

    async def test_unknown_errors_and_misleading_text_are_never_rendered(self):
        class PrivateError(Exception):
            def __str__(self):
                raise AssertionError("Exception was rendered")

        with self.assertLogs("services.triage_service", level="INFO") as logs:
            for error in (PrivateError(), RuntimeError("429 rate limit timeout error failed PRIVATE_RESPONSE")):
                await self.rejected(fake_service([error]), Failure.UNKNOWN)
        for line in logs.output:
            self.assertIn("dispatches=1 retries=0 fallbacks=0 outcome=unknown", line)
            self.assertNotIn("PRIVATE", line)
        self.sleep.assert_not_called()

    async def test_model_specific_rejection_switches_once_and_respects_retry_after(self):
        service = fake_service([status_error(503, "model_unavailable", {"Retry-After": "3"})], [output()])
        result = await service.triage_with_metadata("a", "b")
        self.assertEqual((result.model_identifier, result.output), (FALLBACK_MODEL, output()))
        service._primary.ainvoke.assert_awaited_once()
        service._fallback.ainvoke.assert_awaited_once()
        self.sleep.assert_awaited_once_with(3)

    async def test_fallback_cannot_switch_again(self):
        error = status_error(400, "model_decommissioned")
        await self.rejected(fake_service([error], [error]), Failure.MODEL_UNAVAILABLE, (1, 1))
        self.sleep.assert_not_called()

    async def test_shared_budget_and_backoff_across_switch(self):
        throttle = status_error(429)
        service = fake_service([throttle, throttle, status_error(404, "model_not_found")], [throttle, throttle])
        with self.assertLogs("services.triage_service", level="INFO") as logs:
            await self.rejected(service, Failure.RATE_LIMIT, (3, 2))
        self.assertEqual(self.sleep.await_args_list, [call(0.5), call(1), call(2)])
        self.assertIn("dispatches=5 retries=3 fallbacks=1 outcome=rate_limit", logs.output[-1])

    async def test_deadline_prevents_dispatch_without_a_request_window(self):
        for remaining in (-1, 0, 19):
            await self.rejected(fake_service([output()]), Failure.DEADLINE, (0, 0), deadline=self.now + remaining)
        self.sleep.assert_not_called()

    async def test_slow_primary_leaves_no_time_for_fallback(self):
        async def slow(messages):
            self.now += 15
            raise status_error(404, "model_not_found")

        await self.rejected(fake_service(slow), Failure.DEADLINE, deadline=self.now + 30)
        self.sleep.assert_not_called()

    async def test_oversleep_cannot_start_late_retry(self):
        async def oversleep(seconds):
            self.now += seconds + 10

        self.sleep.side_effect = oversleep
        await self.rejected(fake_service([status_error(429)]), Failure.DEADLINE, deadline=self.now + 22)
        self.sleep.assert_awaited_once_with(0.5)

    async def test_cancellation_during_request_or_backoff_propagates(self):
        for during_delay in (False, True):
            entered = asyncio.Event()

            async def block(*args):
                entered.set()
                await asyncio.Future()

            if during_delay:
                self.sleep.side_effect = block
            service = fake_service([status_error(429)] if during_delay else block)
            with self.assertLogs("services.triage_service", level="INFO") as logs:
                task = asyncio.create_task(service.triage("a", "b"))
                await asyncio.wait_for(entered.wait(), 2)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            self.assertIn("dispatches=1 retries=0 fallbacks=0 outcome=cancelled", logs.output[-1])
            service._primary.ainvoke.assert_awaited_once()
            service._fallback.ainvoke.assert_not_called()
            self.assertEqual(self.sleep.await_count, int(during_delay))


class ProviderIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def mock_transport(self, handler):
        transport = httpx.MockTransport(handler)

        class Sync(httpx.Client):
            def __init__(self, **kwargs):
                super().__init__(transport=transport, trust_env=False, **kwargs)

        class Async(httpx.AsyncClient):
            def __init__(self, **kwargs):
                super().__init__(transport=transport, trust_env=False, **kwargs)

        self.enterContext(patch("services.triage_service.httpx.Client", Sync))
        self.enterContext(patch("services.triage_service.httpx.AsyncClient", Async))

    def assert_closed(self, service):
        for model in (service._primary_client, service._fallback_client):
            self.assertTrue(model.http_client.is_closed)
            self.assertTrue(model.http_async_client.is_closed)

    async def test_manual_dependency_real_sdk_has_no_nested_retries_or_private_diagnostics(self):
        models = []

        def handler(request):
            models.append(json.loads(request.content)["model"])
            return httpx.Response(429, json={"error": {"code": "rate_limit_exceeded", "message": "PRIVATE_REPLY"}})

        self.mock_transport(handler)
        with patch("services.triage_service.uniform", return_value=0), \
             patch("services.triage_service.settings", groq_api_key="PRIVATE_KEY"), \
             self.assertLogs("services.triage_service", level="INFO") as logs:
            dependency = get_triage_service()
            service = await anext(dependency)
            try:
                for model in (service._primary_client, service._fallback_client):
                    self.assertEqual((model.request_timeout, model.max_retries, model.max_tokens), (20, 0, None))
                    self.assertEqual(model.async_client._client.max_retries, 0)
                with self.assertRaises(ProviderFailure) as caught:
                    await service.triage("PRIVATE_SUBJECT", "PRIVATE_BODY")
            finally:
                await dependency.aclose()
        self.assert_closed(service)
        self.assertEqual(models, [PRIMARY_MODEL] * 4)
        self.assertEqual(caught.exception.category, Failure.RATE_LIMIT)
        self.assertIsNone(caught.exception.__context__)
        self.assertIn("dispatches=4 retries=3 fallbacks=0 outcome=rate_limit", logs.output[-1])
        self.assertNotIn("PRIVATE", "".join(logs.output) + repr(caught.exception))

    async def test_real_sdk_connect_retry_then_lost_response_stops(self):
        calls = []

        def handler(request):
            calls.append(request)
            if len(calls) == 1:
                raise httpx.ConnectError("offline", request=request)
            raise httpx.ReadTimeout("PRIVATE_REPLY", request=request)

        self.mock_transport(handler)
        service = await TriageService.for_controller(policy())
        try:
            with patch("services.triage_service.uniform", return_value=0), self.assertRaises(ProviderFailure) as caught:
                await service.triage("a", "b")
            self.assertEqual(caught.exception.category, Failure.TIMEOUT)
            self.assertEqual(len(calls), 2)
            for request in calls:
                sent = json.loads(request.content)
                self.assertEqual((sent["model"], sent["max_tokens"]), (PRIMARY_MODEL, 256))
        finally:
            await service.aclose()
        self.assert_closed(service)

    async def test_cancelled_manual_request_closes_both_transports(self):
        entered = asyncio.Event()
        services = []

        async def handler(request):
            entered.set()
            await asyncio.Future()

        async def run():
            async with TriageService.for_manual() as service:
                services.append(service)
                await service.triage("a", "b")

        self.mock_transport(handler)
        task = asyncio.create_task(run())
        try:
            await asyncio.wait_for(entered.wait(), 2)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assert_closed(services[0])

    async def test_manual_cli_preserves_force_and_closes_on_cancellation(self):
        sessions = Sessions(ticket())
        repo = Mock(get_by_id=AsyncMock(return_value=ticket()))
        process = AsyncMock(side_effect=asyncio.CancelledError)
        classifier = Mock(aclose=AsyncMock())
        with patch("db.session.SessionLocal", sessions), \
             patch("repositories.ticket_repository.TicketRepository", return_value=repo), \
             patch.object(TriageService, "_with_transports", return_value=classifier), \
             patch.object(ProcessingService, "process", process):
            with self.assertRaises(asyncio.CancelledError):
                await triage_all.main(1, "ticket_901", True)
        process.assert_awaited_once_with("ticket_901", force=True)
        classifier.aclose.assert_awaited_once()

    async def test_nonzero_sdk_retries_rejected_before_client_construction(self):
        with patch("services.triage_service.ChatGroq") as adapter:
            with self.assertRaises(ValueError):
                TriageService(api_key="synthetic", sdk_max_retries=1)
            adapter.assert_not_called()

    async def test_single_request_controller_window_allows_an_initial_call(self):
        with patch("services.triage_service.ChatGroq", side_effect=[Mock(), Mock()]):
            service = await TriageService.for_controller(policy(inference_deadline_seconds=20))
        try:
            service._primary.ainvoke = AsyncMock(side_effect=status_error(429))
            with self.assertRaises(ProviderFailure) as caught:
                await service.triage("a", "b")
            self.assertEqual(caught.exception.category, Failure.DEADLINE)
            service._primary.ainvoke.assert_awaited_once()
            service._fallback.ainvoke.assert_not_called()
        finally:
            await service.aclose()

    async def test_manual_configuration_error_sanitized_after_both_transports_close(self):
        with patch("services.triage_service.ChatGroq", side_effect=[Mock(), ValueError("PRIVATE_KEY")]) as adapter:
            with self.assertRaises(ProviderFailure) as caught:
                async with TriageService.for_manual():
                    self.fail("Invalid setup yielded a classifier")
        self.assertEqual(caught.exception.category, Failure.CONFIGURATION)
        self.assertIsNone(caught.exception.__context__)
        self.assertTrue(adapter.call_args.kwargs["http_client"].is_closed)
        self.assertTrue(adapter.call_args.kwargs["http_async_client"].is_closed)

    async def test_overlapping_inferences_keep_log_protection_until_last_return(self):
        loop = asyncio.get_running_loop()
        self.addCleanup(loop.set_debug, loop.get_debug())
        loop.set_debug(True)
        tasks = []
        releases = []
        try:
            for _ in range(2):
                entered, release = asyncio.Event(), asyncio.Event()
                releases.append(release)

                async def hold(messages, ready=entered, done=release):
                    ready.set()
                    await done.wait()
                    return output()

                tasks.append(asyncio.create_task(fake_service(hold).triage("a", "b")))
                await asyncio.wait_for(entered.wait(), 2)
            releases[0].set()
            await tasks[0]
            self.assertFalse(loop.get_debug())
            releases[1].set()
            await tasks[1]
            self.assertTrue(loop.get_debug())
        finally:
            for release in releases:
                release.set()
            await asyncio.gather(*tasks)


class ProcessingIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.repo = Mock(ensure_pending=AsyncMock(), claim=AsyncMock(return_value=True),
                         remaining_lease=AsyncMock(return_value=timedelta(seconds=179)),
                         fail=AsyncMock(return_value=True), complete=AsyncMock(return_value=True))
        self.enterContext(patch("services.processing_service.AnalysisRepository", return_value=self.repo))
        self.cache = Mock(set=AsyncMock(), invalidate_overview=AsyncMock())
        self.sessions = Sessions(ticket())

    async def test_multiple_calls_one_automatic_claim_and_one_fenced_completion(self):
        classifier = fake_service([status_error(429), status_error(404, "model_not_found")], [output()])
        service = ProcessingService(self.sessions, self.cache, classifier)
        with patch("services.triage_service.uniform", return_value=0):
            result = await service.process("ticket_901", automatic_policy=policy())
        self.assertTrue(result.processed)
        self.assertEqual(self.sessions.events, ["commit", "commit"])
        self.repo.claim.assert_awaited_once()
        self.repo.complete.assert_awaited_once()
        self.assertEqual(self.repo.complete.await_args.args[1], self.repo.claim.await_args.args[1])
        self.assertEqual(self.repo.complete.await_args.args[3], FALLBACK_MODEL)
        self.repo.fail.assert_not_called()
        self.cache.set.assert_awaited_once()

    async def test_manual_terminal_failure_records_once_without_requeue_or_publication(self):
        for error, durable in ((status_error(400, "json_validate_failed"), "invalid_result"),
                               (httpx.ReadError("PRIVATE"), "provider_failed")):
            with self.subTest(durable=durable):
                classifier = fake_service([error])
                service = ProcessingService(self.sessions, self.cache, classifier)
                with self.assertRaises(AnalysisFailed) as failure:
                    await service.process("ticket_901", force=True)
                self.assertEqual(str(failure.exception), "Analysis failed")
                self.repo.claim.assert_awaited_once()
                self.repo.fail.assert_awaited_once_with("ticket_901", self.repo.claim.await_args.args[1], durable)
                self.repo.complete.assert_not_called()
                self.cache.set.assert_not_called()
                self.repo.reset_mock()

    async def test_lease_and_controller_run_both_reserve_write_margin(self):
        for lease, run in ((154, 300), (179, 154)):
            with self.subTest(lease=lease, run=run):
                self.repo.remaining_lease.return_value = timedelta(seconds=lease)
                classifier = fake_service([output()])
                service = ProcessingService(self.sessions, self.cache, classifier,
                                            run_deadline=asyncio.get_running_loop().time() + run)
                with self.assertRaises(ProcessingLeaseLost):
                    await service.process("ticket_901", automatic_policy=policy())
                classifier._primary.ainvoke.assert_not_called()
                self.assertEqual(self.repo.fail.await_args.args[-1], "lease_check_failed")
                self.cache.set.assert_not_called()

    async def test_shorter_outer_deadline_prevents_retry_at_processing_boundary(self):
        classifier = fake_service([status_error(429, headers={"Retry-After": "10"})])
        service = ProcessingService(self.sessions, self.cache, classifier, model_timeout_seconds=25)
        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep, self.assertRaises(AnalysisFailed):
            await service.process("ticket_901", force=True)
        sleep.assert_not_called()
        classifier._primary.ainvoke.assert_awaited_once()
        classifier._fallback.ainvoke.assert_not_called()
        self.repo.fail.assert_awaited_once()
