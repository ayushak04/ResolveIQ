"""SQL-authoritative statistics with a version-checked disposable Redis cache."""
from collections import Counter
from datetime import timedelta
import json
import logging

from dtos.response import OverviewResponse
from services.analysis_reader import AnalysisReader
from services.analysis_policy import snapshot_hash
from services.cache_policy import cache_call

OVERVIEW_KEY = "triage:overview"
OVERVIEW_TTL = timedelta(hours=24)
logger = logging.getLogger(__name__)


class OverviewService:
    def __init__(self, ticket_repo, cache_repo, redis_client, analysis_repo):
        self._ticket_repo = ticket_repo
        self._reader = AnalysisReader(analysis_repo, cache_repo)
        self._redis = redis_client

    async def _snapshot(self):
        total = await self._ticket_repo.count()
        tickets = await self._ticket_repo.list_all(limit=total, offset=0) if total else []
        versions = await self._reader.versions(tickets)
        return total, tickets, versions, snapshot_hash(tickets, versions)

    async def get_overview(self) -> OverviewResponse:
        total, tickets, versions, fingerprint = await self._snapshot()
        try:
            raw = await cache_call(self._redis.get(OVERVIEW_KEY))
            data = json.loads(raw) if raw is not None else None
            if isinstance(data, dict) and data.get("_snapshot_hash") == fingerprint:
                result = OverviewResponse.model_validate(data)
                totals = [sum(getattr(result, field).values()) for field in ("by_priority", "by_category", "by_sentiment")]
                if result.total_tickets == total and totals == [len(versions)] * 3 and all(
                    n >= 0 for field in ("by_priority", "by_category", "by_sentiment") for n in getattr(result, field).values()
                ):
                    return result
        except Exception as exc:
            logger.warning("Overview cache unavailable/invalid (%s); using PostgreSQL", type(exc).__name__)
        return await self._compute(total, tickets, versions, fingerprint)

    async def refresh_overview(self) -> OverviewResponse:
        return await self._compute(*(await self._snapshot()))

    async def _compute(self, total, tickets, versions, fingerprint):
        outputs = await self._reader.get_many(tickets, versions=versions, use_cache=False)
        fingerprint = snapshot_hash(tickets, versions)
        result = OverviewResponse(total_tickets=total,
            by_priority=dict(Counter(x.priority for x in outputs.values())),
            by_category=dict(Counter(x.category for x in outputs.values())),
            by_sentiment=dict(Counter(x.sentiment for x in outputs.values())))
        try:
            payload = dict(result.model_dump(), _snapshot_hash=fingerprint)
            await cache_call(self._redis.set(OVERVIEW_KEY, json.dumps(payload), ex=int(OVERVIEW_TTL.total_seconds())))
        except Exception as exc:
            logger.warning("SQL overview retained; cache write skipped (%s)", type(exc).__name__)
        return result
