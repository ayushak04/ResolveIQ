"""Support request creation, browsing, and AI-powered analysis endpoints.

POST   /tickets                       → create and analyze a support request
GET    /tickets                       → paginated requests with AI analysis results
POST   /tickets/{ticket_id}/triage    → re-analyze an existing support request

Analysis on POST /tickets is graceful — if the AI provider fails entirely, the
request is still persisted with `triage=None`. The caller can retry via
POST /tickets/{ticket_id}/triage later.

app/routers/tickets.py uses:
- app/dependencies.py                        → DI factories
- dtos/request.py                            → TicketSeedRequest validation
- dtos/response.py                           → TicketResponse shape
- models/ticket.py                           → Ticket ORM
- repositories/ticket_repository.py          → Postgres CRUD
- repositories/triage_cache_repository.py    → Redis triage cache
- services/triage_service.py                 → LLM pipeline
"""

import logging

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import IntegrityError

from app.dependencies import (
    get_session,
    get_ticket_repo,
    get_processing_service,
    get_analysis_reader,
)
from dtos.request import TicketSeedRequest
from dtos.response import TicketResponse
from models.ticket import Ticket
from repositories.ticket_repository import TicketRepository
from models.analysis import TicketProcessing
from services.analysis_reader import AnalysisReader
from services.processing_service import ProcessingService, TicketNotFound, ProcessingBusy, AnalysisFailed, ProcessingLeaseLost


logger = logging.getLogger(__name__)

router = APIRouter(prefix="/tickets", tags=["Support Requests"])


def _orm_to_response(ticket: Ticket, triage=None) -> TicketResponse:
    """Coerce an ORM Ticket + optional triage into the API response shape."""
    return TicketResponse(
        id=ticket.id,
        subject=ticket.subject,
        body=ticket.body,
        from_name=ticket.from_name,
        from_email=ticket.from_email,
        created_at=ticket.created_at,
        triage=triage,
    )


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    response_model=TicketResponse,
    summary="Create and Analyze Support Request",
    description=(
        "Creates a support request and attempts AI-powered support request analysis "
        "for priority, category, sentiment, summary, and tags. Supply `id`, `subject`, "
        "`body`, `from_name`, `from_email`, and `created_at`. Returns 409 if the ID "
        "already exists. If both AI models fail, the request is still stored and "
        "`triage` is `null` in the response. The `triage` field contains AI Analysis "
        "Results when analysis succeeds."
    ),
)
async def create_ticket(
    request: TicketSeedRequest,
    session: AsyncSession = Depends(get_session),
    processing_service: ProcessingService = Depends(get_processing_service),
) -> TicketResponse:
    ticket_repo = TicketRepository(session)

    # 2. Build ORM instance from caller-provided fields.
    ticket = Ticket(
        id=request.id,
        subject=request.subject,
        body=request.body,
        from_name=request.from_name,
        from_email=str(request.from_email),    # EmailStr → plain str for the DB column
        created_at=request.created_at,
    )

    # Raw request and pending state become durable before any provider request.
    try:
        await ticket_repo.insert(ticket)
        session.add(TicketProcessing(ticket_id=ticket.id))
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        if getattr(exc.orig, "sqlstate", None) == "23505":
            raise HTTPException(status_code=409, detail=(
                f"Ticket {request.id!r} already exists. "
                f"Use POST /tickets/{request.id}/triage to re-triage, or POST with a different id."
            )) from None
        raise
    triage = None
    try:
        triage = (await processing_service.process(ticket.id)).output
    except (AnalysisFailed, ProcessingBusy, ProcessingLeaseLost):
        logger.warning("Request %s retained; analysis not completed", ticket.id)

    return _orm_to_response(ticket, triage)


@router.get(
    "",
    response_model=list[TicketResponse],
    summary="List Support Requests",
    description=(
        "Returns stored support requests, newest first, using `limit` and `offset` "
        "for pagination. Each request includes available AI Analysis Results in the "
        "`triage` field, or `null` when no current durable analysis is available. "
        "Does not run new AI analysis."
    ),
)
async def list_tickets(
    limit: int = Query(default=20, ge=1, le=200, description="Max tickets returned (1-200)"),
    offset: int = Query(default=0, ge=0, description="Pagination offset"),
    ticket_repo: TicketRepository = Depends(get_ticket_repo),
    analysis_reader: AnalysisReader = Depends(get_analysis_reader),
) -> list[TicketResponse]:
    tickets = await ticket_repo.list_all(limit=limit, offset=offset)

    triages = await analysis_reader.get_many(tickets)
    return [_orm_to_response(t, triages.get(t.id)) for t in tickets]


@router.post(
    "/{ticket_id}/triage",
    response_model=TicketResponse,
    summary="Re-analyze Existing Support Request",
    description=(
        "Runs AI-powered support request analysis for an existing request, even if "
        "cached results are available. Returns the request with fresh AI Analysis "
        "Results in the `triage` field and replaces the current durable analysis after commit. "
        "Returns 404 if the request is not found, or 503 if both AI models fail. "
        "Concurrent analysis returns 409; failed reanalysis retains the previous completed result."
    ),
)
async def retriage_ticket(
    ticket_id: str,
    processing_service: ProcessingService = Depends(get_processing_service),
) -> TicketResponse:
    try:
        result = await processing_service.process(ticket_id, force=True)
    except TicketNotFound:
        raise HTTPException(status_code=404, detail=f"Ticket {ticket_id!r} not found.") from None
    except (ProcessingBusy, ProcessingLeaseLost):
        raise HTTPException(status_code=409, detail="Analysis already processing or its lease changed; retry explicitly later.") from None
    except AnalysisFailed:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="LLM triage failed (both primary and fallback exhausted).",
        ) from None
    return _orm_to_response(result.ticket, result.output)
