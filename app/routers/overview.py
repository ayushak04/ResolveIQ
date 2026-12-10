"""Support Intelligence Overview endpoints.

GET   /overview           → returns SQL-derived counts with optional validated cache
POST  /overview/refresh   → recomputes from sources and re-caches

The aggregate cache has a 24h TTL; a miss or outage falls back to PostgreSQL.

app/routers/overview.py uses:
- app/dependencies.py            → DI factories
- dtos/response.py               → OverviewResponse shape
- services/overview_service.py   → get/refresh implementation
"""

from fastapi import APIRouter, Depends, HTTPException, status

from app.dependencies import get_overview_service
from dtos.response import OverviewResponse
from services.overview_service import OverviewService


router = APIRouter(prefix="/overview", tags=["Support Analytics"])


@router.get(
    "",
    response_model=OverviewResponse,
    summary="Read Support Intelligence Overview",
    description=(
        "Returns the saved Support Intelligence Overview: total stored support requests "
        "and counts by priority, category, and sentiment from current durable AI analysis. "
        "Missing, stale or unavailable cache entries fall back to PostgreSQL without new AI calls. "
        "Use `POST /overview/refresh` to explicitly rebuild the aggregate."
    ),
)
async def get_overview(
    service: OverviewService = Depends(get_overview_service),
) -> OverviewResponse:
    overview = await service.get_overview()
    if overview is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="No cached overview yet. POST /overview/refresh to compute one.",
        )
    return overview


@router.post(
    "/refresh",
    response_model=OverviewResponse,
    summary="Refresh Support Intelligence Overview",
    description=(
        "Recalculates the Support Intelligence Overview from stored PostgreSQL requests "
        "and current durable AI analysis. Best-effort saves the updated overview in Redis "
        "and returns it. Does not run new AI analysis."
    ),
)
async def refresh_overview(
    service: OverviewService = Depends(get_overview_service),
) -> OverviewResponse:
    return await service.refresh_overview()
