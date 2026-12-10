"""Async Redis repository for triage results.

Key pattern: triage:ticket:{ticket_id}
Value:       JSON-serialized TriageOutput
TTL:         7 days

repositories/triage_cache_repository.py uses:
- dtos/llm.py → TriageOutput (for serialize on set / parse on get)
"""

from datetime import timedelta
import logging
import json

from pydantic import ValidationError
from redis.asyncio import Redis

from dtos.llm import TriageOutput
from dtos.analysis import compact_output


TRIAGE_KEY_PREFIX = "triage:ticket"
TRIAGE_TTL = timedelta(days=7)
READ_BATCH_SIZE = 500

logger = logging.getLogger(__name__)


def _key(ticket_id: str) -> str:
    """Build the Redis key for a given ticket."""
    return f"{TRIAGE_KEY_PREFIX}:{ticket_id}"


class TriageCacheRepository:
    def __init__(self, client: Redis):
        self._client = client                  # Client is injected — same DI pattern as TicketRepository

    async def set(self, ticket_id: str, triage: TriageOutput, *, version=None) -> None:
        """Cache a triage result for a ticket. Overwrites any existing value. Resets TTL."""
        data = triage.model_dump()
        if version is not None:
            data.update(_analysis_token=str(version.analysis_token), _input_hash=version.input_hash,
                        _pipeline_version=version.pipeline_version)
        payload = json.dumps(data)
        await self._client.set(
            _key(ticket_id),
            payload,
            ex=int(TRIAGE_TTL.total_seconds()),   # `ex` = expiry in seconds (7 days = 604_800)
        )

    async def get(self, ticket_id: str) -> TriageOutput | None:
        """Read a cached triage for a ticket. Returns None if missing or expired."""
        raw = await self._client.get(_key(ticket_id))
        if raw is None:
            return None
        return TriageOutput.model_validate_json(raw)   # JSON string → validated TriageOutput

    async def exists(self, ticket_id: str) -> bool:
        """True if a triage exists for this ticket (and hasn't expired)."""
        return await self._client.exists(_key(ticket_id)) == 1

    async def invalidate_overview(self):
        await self._client.delete("triage:overview")

    async def get_current_many(self, versions):
        """Legacy/unversioned, malformed and superseded values are cache misses."""
        results = {}
        ids = list(versions)
        for start in range(0, len(ids), READ_BATCH_SIZE):
            batch = ids[start:start + READ_BATCH_SIZE]
            values = await self._client.mget(*[_key(key) for key in batch])
            for ticket_id, raw in zip(batch, values):
                if raw is None:
                    continue
                try:
                    data = json.loads(raw)
                    version = versions[ticket_id]
                    if not isinstance(data, dict) or any(data.get(key) != expected for key, expected in (
                        ("_analysis_token", str(version.analysis_token)), ("_input_hash", version.input_hash),
                        ("_pipeline_version", version.pipeline_version),
                    )):
                        continue
                    results[ticket_id] = compact_output(data)
                except (ValueError, TypeError):
                    logger.warning("Ignoring invalid cached analysis for %s", ticket_id)
        return results

    async def get_many(self, ticket_ids: list[str]) -> dict[str, TriageOutput]:
        """Read known request IDs in bounded MGET batches, without scanning Redis.

        Missing, expired, or invalid entries are omitted. Keep IDs attached to
        their results so sparse caches cannot shift labels onto another request.
        """
        results = {}
        for start in range(0, len(ticket_ids), READ_BATCH_SIZE):
            batch = ticket_ids[start:start + READ_BATCH_SIZE]
            values = await self._client.mget(*[_key(ticket_id) for ticket_id in batch])
            for ticket_id, raw in zip(batch, values):
                if raw is None:
                    continue
                try:
                    results[ticket_id] = TriageOutput.model_validate_json(raw)
                except ValidationError:
                    # Never log the cached payload or validation error contents.
                    logger.warning("Ignoring invalid cached analysis for %s", ticket_id)
        return results

    async def get_all(self) -> list[TriageOutput]:
        """Read every triage currently in the cache.

        Used by OverviewService.refresh_overview() to recompute aggregates.
        Uses MGET (Multi-GET) so all keys are fetched in one Redis round-trip — much
        faster than calling get() in a loop.

        scan_iter is the safe, non-blocking way to iterate over Redis keys.
        """
        keys = [k async for k in self._client.scan_iter(match=f"{TRIAGE_KEY_PREFIX}:*")]
        if not keys:
            return []
        # One round-trip batch read. Returns a list of JSON strings (same order as keys);
        # entries are None for keys that vanished between SCAN and MGET.
        raw_values = await self._client.mget(*keys)
        return [
            TriageOutput.model_validate_json(v)   # JSON string → typed TriageOutput (Pydantic validates schema)
            for v in raw_values
            if v is not None                       # Defensive: skip any key that vanished mid-scan
        ]
