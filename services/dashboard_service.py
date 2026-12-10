"""Read-only request/analysis snapshot for the connected Streamlit dashboard."""

from collections import Counter
from dataclasses import dataclass

from dtos.response import OverviewResponse
from repositories.ticket_repository import TicketRepository
from repositories.triage_cache_repository import TriageCacheRepository
from services.analysis_reader import AnalysisReader


@dataclass
class DashboardData:
    overview: OverviewResponse
    requests: list[dict]

    @property
    def analyzed_requests(self) -> list[dict]:
        return [row for row in self.requests if row["priority"] is not None]


class DashboardService:
    def __init__(self, ticket_repo: TicketRepository, cache_repo: TriageCacheRepository, analysis_repo):
        self._ticket_repo = ticket_repo
        self._cache_repo = cache_repo
        self._reader = AnalysisReader(analysis_repo, cache_repo)

    async def load(self) -> DashboardData:
        """Join requests to current durable analyses, with optional Redis acceleration.

        Two PostgreSQL queries (count and list) cover the current dataset.
        Redis reads are batched; cache misses may be repopulated. No scans,
        classification calls or assumptions that cached payloads are authoritative.
        """
        total = await self._ticket_repo.count()
        tickets = await self._ticket_repo.list_all(limit=total, offset=0) if total else []
        analyses = await self._reader.get_many(tickets)
        rows = []
        for ticket in tickets:
            analysis = analyses.get(ticket.id)
            rows.append({
                "id": ticket.id,
                "from_name": ticket.from_name,
                "subject": ticket.subject,
                "priority": analysis.priority if analysis else None,
                "category": analysis.category if analysis else None,
                "sentiment": analysis.sentiment if analysis else None,
                "summary": analysis.summary if analysis else None,
            })

        analyzed = [row for row in rows if row["priority"] is not None]
        overview = OverviewResponse(
            total_tickets=total,
            by_priority=dict(Counter(row["priority"] for row in analyzed)),
            by_category=dict(Counter(row["category"] for row in analyzed)),
            by_sentiment=dict(Counter(row["sentiment"] for row in analyzed)),
        )
        return DashboardData(overview=overview, requests=rows)
