"""Structured Groq triage with one request and time budget per classification."""

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
import inspect
import logging
from random import uniform
from time import time

import httpx
from langchain_core.messages import SystemMessage, HumanMessage
from langchain_groq import ChatGroq

from db.session import settings
from dtos.llm import TriageOutput
from dtos.analysis import ClassificationResult
from services.automatic_processing_policy import CONTROLLER_REQUEST_TIMEOUT_SECONDS
from services.controller_provider_logging import UnsafeProviderLogging, protect_provider_logs
from services.provider_retry import (
    Failure, MAX_DISPATCHES, MODEL_TIMEOUT_SECONDS, ProviderFailure, RETRYABLE,
    RETRY_DELAYS_SECONDS, classify, provider_forbids_retry, retry_after,
)


logger = logging.getLogger(__name__)


PRIMARY_MODEL = "openai/gpt-oss-120b"
FALLBACK_MODEL = "openai/gpt-oss-20b"

SYSTEM_PROMPT = (
    "You are an expert support ticket triager. "
    "Analyze the email below and produce structured triage labels — priority, "
    "category, sentiment, a one-sentence summary, and 2–5 short kebab-case tags. "
    "Pick exactly one value from each constrained field; do not invent new values."
)


class TriageService:
    """Async service that turns (subject, body) into a validated TriageOutput.

    Wraps two Groq models behind one method — caller doesn't see which model
    actually produced the result.
    """

    def __init__(self, api_key: str | None = None, *, request_timeout: int | None = None,
                 sdk_max_retries: int | None = None, max_output_tokens: int | None = None,
                 _http_clients=None) -> None:
        key = api_key or settings.groq_api_key
        options = dict(model=PRIMARY_MODEL, api_key=key, temperature=0, max_retries=0)
        self._owned_transports = None
        self._request_timeout = request_timeout or CONTROLLER_REQUEST_TIMEOUT_SECONDS
        self._inference_seconds = MODEL_TIMEOUT_SECONDS
        if _http_clients is not None:
            options.update(http_client=_http_clients[0], http_async_client=_http_clients[1])
        self._validate_provider_options(request_timeout, sdk_max_retries, max_output_tokens)
        if request_timeout is not None:
            options["timeout"] = request_timeout
        if max_output_tokens is not None:
            options["max_tokens"] = max_output_tokens

        self._primary_client = ChatGroq(**options)
        fallback_options = dict(options, model=FALLBACK_MODEL)
        self._fallback_client = ChatGroq(**fallback_options)
        self._primary = self._primary_client.with_structured_output(TriageOutput)
        self._fallback = self._fallback_client.with_structured_output(TriageOutput)

    @staticmethod
    def _validate_provider_options(request_timeout, sdk_max_retries, max_output_tokens):
        if request_timeout is not None and (type(request_timeout) is not int or not 1 <= request_timeout <= 120):
            raise ValueError("request_timeout must be an integer from 1 to 120")
        if sdk_max_retries is not None and (type(sdk_max_retries) is not int or sdk_max_retries != 0):
            raise ValueError("SDK retries must be disabled")
        if max_output_tokens is not None and (type(max_output_tokens) is not int or not 32 <= max_output_tokens <= 512):
            raise ValueError("max_output_tokens must be an integer from 32 to 512")

    @classmethod
    async def for_controller(cls, policy):
        service = await cls._with_transports(policy.request_timeout_seconds, policy.output_token_budget)
        service._inference_seconds = policy.inference_deadline_seconds
        return service

    @classmethod
    @asynccontextmanager
    async def for_manual(cls):
        """One owned client pair per API request or intentional CLI batch."""
        service = await cls._with_transports(CONTROLLER_REQUEST_TIMEOUT_SECONDS, None)
        try:
            yield service
        finally:
            try:
                await service.aclose()
            except Exception:
                logger.warning("Manual classifier cleanup failed")

    @classmethod
    async def _with_transports(cls, timeout, tokens):
        # Register transports before constructing either adapter.
        try:
            async with AsyncExitStack() as stack:
                sync = stack.enter_context(httpx.Client(timeout=timeout))
                asynchronous = await stack.enter_async_context(httpx.AsyncClient(timeout=timeout))
                service = cls(request_timeout=timeout, sdk_max_retries=0, max_output_tokens=tokens,
                              _http_clients=(sync, asynchronous))
                service._owned_transports = stack.pop_all()
                return service
        except Exception:
            # Adapter configuration exceptions may contain keys and base URLs.
            pass
        raise ProviderFailure(Failure.CONFIGURATION)

    async def aclose(self) -> None:
        """Close clients created for a bounded run, if supported.

        The installed adapter exposes closeable Groq clients below its
        completions resources.  This is capability-checked to keep the method
        compatible with test doubles and future adapter versions.
        """
        if self._owned_transports is not None:
            await self._owned_transports.aclose()
            return
        # Older callers can still explicitly close adapter-created SDK clients.
        async with AsyncExitStack() as stack:
            seen = set()
            for model in (self._primary_client, self._fallback_client):
                for resource in (model.client, model.async_client):
                    client = getattr(resource, "_client", None)
                    if client is not None and id(client) not in seen:
                        seen.add(id(client))
                        if inspect.iscoroutinefunction(client.close):
                            stack.push_async_callback(client.close)
                        else:
                            stack.callback(client.close)

    async def triage(self, subject: str, body: str) -> TriageOutput:
        """Triage one ticket. Preserve the legacy output-only interface."""
        return (await self.triage_with_metadata(subject, body)).output

    async def triage_with_metadata(self, subject: str, body: str, *,
                                   deadline: float | None = None) -> ClassificationResult:
        """Bound all model calls to one monotonic inference deadline."""
        limit = _clock() + self._inference_seconds
        messages = [
            SystemMessage(content=SYSTEM_PROMPT),
            HumanMessage(content=self._format_ticket(subject, body)),
        ]
        try:
            with protect_provider_logs():
                return await self._classify(messages, min(limit, deadline) if deadline is not None else limit)
        except UnsafeProviderLogging:
            raise ProviderFailure(Failure.CONFIGURATION) from None

    async def _classify(self, messages: list, deadline: float) -> ClassificationResult:
        calls = retries = fallbacks = 0
        chain, model = self._primary, PRIMARY_MODEL
        category = Failure.DEADLINE
        delay = 0.0
        try:
            for _ in range(MAX_DISPATCHES):
                remaining = deadline - _clock()
                # A policy may set the entire inference window to one request.
                # In that case charge setup to the initial call, with no room for retries.
                window = self._request_timeout
                if not calls and self._inference_seconds == window:
                    window = min(window, remaining)
                if remaining <= 0 or remaining < delay + window:
                    category = Failure.DEADLINE
                    break
                if delay:
                    await asyncio.sleep(delay)
                    if deadline - _clock() < self._request_timeout:
                        category = Failure.DEADLINE
                        break

                if calls and category == Failure.MODEL_UNAVAILABLE:
                    chain, model = self._fallback, FALLBACK_MODEL
                    fallbacks += 1
                elif calls:
                    retries += 1
                calls += 1
                request_deadline = _clock() + window
                try:
                    async with asyncio.timeout(window):
                        result = await chain.ainvoke(messages)
                    output = TriageOutput.model_validate(result)
                except Exception as error:
                    category = classify(error)
                    if provider_forbids_retry(error):
                        break
                    if category == Failure.MODEL_UNAVAILABLE and not fallbacks:
                        delay = retry_after(error, time())
                    elif category in RETRYABLE and retries < len(RETRY_DELAYS_SECONDS):
                        jitter = uniform(0, RETRY_DELAYS_SECONDS[retries])
                        delay = max(jitter, retry_after(error, time()))
                    else:
                        break
                else:
                    # Synchronous parsing can overrun a timer before the loop
                    # gets a chance to deliver asyncio's cancellation.
                    finished = _clock()
                    if finished >= deadline or finished >= request_deadline:
                        category = Failure.DEADLINE if finished >= deadline else Failure.TIMEOUT
                        break
                    category = None
                    return ClassificationResult(output, model)
            # Leave the provider exception handler before raising a safe error.
            raise ProviderFailure(category)
        except asyncio.CancelledError:
            category = Failure.CANCELLED
            raise
        finally:
            # Local adapter invocations only. Acceptance and billing are unknown.
            logger.info("Inference dispatches=%d retries=%d fallbacks=%d outcome=%s",
                        calls, retries, fallbacks, category or "success")

    @staticmethod
    def _format_ticket(subject: str, body: str) -> str:
        """Build the user-message payload from the raw ticket fields."""
        return f"Subject: {subject}\n\nBody:\n{body}"


def _clock() -> float:
    return asyncio.get_running_loop().time()
