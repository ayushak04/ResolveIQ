"""LLM-powered triage service.

Calls Groq with TriageOutput as the constrained schema (structured output).
Implements two layers of resilience:

  Layer 1: retry with exponential backoff on 429 (rate limit) errors.
  Layer 2: model-level fallback — if the primary model exhausts retries or
           fails for any reason, the call is repeated against a smaller,
           faster fallback model with its own rate-limit pool.

services/triage_service.py uses:
- dtos/llm.py            → TriageOutput (the constrained LLM output schema)
- db/session.py          → settings.groq_api_key
"""

import asyncio
from contextlib import AsyncExitStack
import inspect
import logging
from typing import Any

import httpx
from langchain_core.messages import SystemMessage, HumanMessage
from langchain_groq import ChatGroq

from db.session import settings
from dtos.llm import TriageOutput
from dtos.analysis import ClassificationResult


logger = logging.getLogger(__name__)


PRIMARY_MODEL = "openai/gpt-oss-120b"
FALLBACK_MODEL = "openai/gpt-oss-20b"

# Backoff schedule for 429 (rate-limit) retries.
# Applied INDEPENDENTLY to whichever model is currently being tried.
RETRY_DELAYS_SECONDS = [1, 2, 4]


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
        options = dict(model=PRIMARY_MODEL, api_key=key, temperature=0)
        self._owned_transports = None
        if _http_clients is not None:
            options.update(http_client=_http_clients[0], http_async_client=_http_clients[1])
        self._validate_provider_options(request_timeout, sdk_max_retries, max_output_tokens)
        if request_timeout is not None:
            options["timeout"] = request_timeout
        if sdk_max_retries is not None:
            options["max_retries"] = sdk_max_retries
        if max_output_tokens is not None:
            options["max_tokens"] = max_output_tokens

        # Each ChatGroq + with_structured_output pair forces the model to return
        # JSON matching TriageOutput's schema.  No optional provider controls
        # are passed for legacy callers, preserving the adapter's old defaults.
        self._primary_client = ChatGroq(**options)
        fallback_options = dict(options, model=FALLBACK_MODEL)
        self._fallback_client = ChatGroq(**fallback_options)
        self._primary = self._primary_client.with_structured_output(TriageOutput)
        self._fallback = self._fallback_client.with_structured_output(TriageOutput)

    @staticmethod
    def _validate_provider_options(request_timeout, sdk_max_retries, max_output_tokens):
        if request_timeout is not None and (type(request_timeout) is not int or not 1 <= request_timeout <= 120):
            raise ValueError("request_timeout must be an integer from 1 to 120")
        if sdk_max_retries is not None and (type(sdk_max_retries) is not int or not 0 <= sdk_max_retries <= 2):
            raise ValueError("sdk_max_retries must be an integer from 0 to 2")
        if max_output_tokens is not None and (type(max_output_tokens) is not int or not 32 <= max_output_tokens <= 512):
            raise ValueError("max_output_tokens must be an integer from 32 to 512")

    @classmethod
    async def for_controller(cls, policy):
        # Register both public transports before building either adapter. Even
        # a constructor/structured-output error unwinds every acquired client.
        async with AsyncExitStack() as stack:
            sync = stack.enter_context(httpx.Client(timeout=policy.request_timeout_seconds))
            asynchronous = await stack.enter_async_context(httpx.AsyncClient(timeout=policy.request_timeout_seconds))
            service = cls(request_timeout=policy.request_timeout_seconds, sdk_max_retries=0,
                          max_output_tokens=policy.output_token_budget, _http_clients=(sync, asynchronous))
            service._owned_transports = stack.pop_all()
            return service

    async def aclose(self) -> None:
        """Close clients created for a bounded controller run, if supported.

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
        """Triage one ticket. Tries primary model with retries, then fallback."""
        return (await self.triage_with_metadata(subject, body)).output

    async def triage_with_metadata(self, subject: str, body: str) -> ClassificationResult:
        """Same classifier and retry behavior, with the actual producing model."""
        messages = [
            SystemMessage(content=SYSTEM_PROMPT),
            HumanMessage(content=self._format_ticket(subject, body)),
        ]

        # Layer 1+2: try primary with retries; fall back if exhausted
        try:
            output = await self._call_with_retry(self._primary, messages, model_name=PRIMARY_MODEL)
            return ClassificationResult(output, PRIMARY_MODEL)
        except Exception as primary_err:
            logger.warning(
                "Primary model %s failed (%s). Falling back to %s.",
                PRIMARY_MODEL, type(primary_err).__name__, FALLBACK_MODEL,
            )

        # Fallback model path
        try:
            output = await self._call_with_retry(self._fallback, messages, model_name=FALLBACK_MODEL)
            return ClassificationResult(output, FALLBACK_MODEL)
        except Exception as fallback_err:
            logger.error(
                "Fallback model %s also failed (%s). Both models exhausted.",
                FALLBACK_MODEL, type(fallback_err).__name__,
            )
            raise   # Let the caller decide what to do (mark for later retry, skip, etc.)

    @staticmethod
    def _format_ticket(subject: str, body: str) -> str:
        """Build the user-message payload from the raw ticket fields."""
        return f"Subject: {subject}\n\nBody:\n{body}"

    @staticmethod
    async def _call_with_retry(
        chain: Any,                # LangChain runnable wrapping ChatGroq + structured output
        messages: list,
        model_name: str,           # Just for logging
    ) -> TriageOutput:
        """Invoke `chain` with exponential backoff on rate-limit errors."""
        for attempt in range(len(RETRY_DELAYS_SECONDS) + 1):
            try:
                result = await chain.ainvoke(messages)
                # If result is already a TriageOutput, return it as-is.
                # Otherwise, parse it through Pydantic to turn it into one.
                return result if isinstance(result, TriageOutput) else TriageOutput.model_validate(result)
            except Exception as e:
                err_text = str(e).lower()
                is_rate_limited = "429" in err_text or "rate" in err_text or "too many" in err_text

                if is_rate_limited and attempt < len(RETRY_DELAYS_SECONDS):
                    delay = RETRY_DELAYS_SECONDS[attempt]
                    logger.warning(
                        "%s rate-limited (attempt %d). Sleeping %ds.",
                        model_name, attempt + 1, delay,
                    )
                    await asyncio.sleep(delay)
                    continue

                # Either not a rate-limit error or out of retries — propagate up
                # so the outer try in triage() can decide to fall back.
                raise
        # Should be unreachable, but satisfies the type checker
        raise RuntimeError(f"{model_name} retry loop exited without result")
