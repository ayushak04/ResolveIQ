"""Additive authenticated intake. Submission stores pending data; reads never classify."""
import logging

from fastapi import APIRouter, Depends, Header, HTTPException, Path, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.dependencies import get_analysis_reader, get_ingestion_repo, get_ingestion_service, get_session
from app.intake_security import APIIntegration, get_api_integration
from dtos.ingestion import IngestionContext, TicketIntake
from dtos.intake_api import IntakeSubmissionResponse, IntakeTicketStatus
from models.analysis import TicketAnalysis
from repositories.ingestion_repository import IngestionRepository
from services.analysis_reader import AnalysisReader
from services.ingestion_service import IngestionService, IdempotencyConflict, ExternalIdConflict

logger = logging.getLogger(__name__)


class IntakeRoute(APIRoute):
    """Sanitize new-route failures without changing legacy validation/errors."""
    def get_route_handler(self):
        original = super().get_route_handler()
        async def handler(request):
            try:
                result = await original(request)
            except RequestValidationError as error:
                # Do not echo input/ctx: these can contain keys or private text.
                detail = [{"loc":list(e["loc"]), "msg":e["msg"], "type":e["type"]} for e in error.errors()]
                result = JSONResponse(status_code=422, content={"detail":detail})
            except HTTPException as error:
                result = JSONResponse(status_code=error.status_code, content={"detail":error.detail}, headers=error.headers)
            except Exception as error:
                # Do not log exception messages, SQL, bound values or tracebacks.
                logger.warning("Intake operation unavailable (%s)", type(error).__name__)
                result = JSONResponse(status_code=503, content={"detail":"API intake storage is temporarily unavailable."})
            result.headers["Cache-Control"] = "no-store"
            return result
        return handler


router = APIRouter(prefix="/intake/tickets", tags=["API Intake"], route_class=IntakeRoute)


async def get_idempotency_key(request: Request, key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128,
    description="Stable retry token for this integration; reuse for retries of the same submitted data.")) -> str:
    value = key.strip()
    if len(request.headers.getlist("idempotency-key")) != 1 or not 1 <= len(value) <= 128 or any(not 32 <= ord(c) <= 126 for c in value):
        raise HTTPException(status_code=422, detail=[{"loc":["header","Idempotency-Key"],
            "msg":"Supply one nonblank Idempotency-Key of at most 128 printable ASCII characters.","type":"value_error"}])
    return value


@router.post("", status_code=201, response_model=IntakeSubmissionResponse,
    summary="Accept API Support Request", responses={200:{"model":IntakeSubmissionResponse,"description":"Idempotent replay"},
        401:{"description":"Missing or invalid API key"},409:{"description":"Retry token or external ID conflict"},503:{"description":"Intake unavailable"}},
    description="Stores a validated request with API provenance and pending processing state. Requires X-API-Key and a stable Idempotency-Key. Never invokes AI analysis.")
async def submit_ticket(data: TicketIntake, response: Response,
    integration: APIIntegration = Depends(get_api_integration),
    retry_key: str = Depends(get_idempotency_key),
    service: IngestionService = Depends(get_ingestion_service)) -> IntakeSubmissionResponse:
    try:
        result = await service.ingest(data, IngestionContext(source="api", origin=integration.origin, idempotency_key=retry_key))
    except IdempotencyConflict:
        raise HTTPException(status_code=409, detail="Idempotency-Key conflicts with an existing submission.") from None
    except ExternalIdConflict:
        raise HTTPException(status_code=409, detail="External reference conflicts with an existing submission.") from None
    response.status_code = 200 if result.replayed else 201
    return IntakeSubmissionResponse(ticket_id=result.ticket_id, source=result.source,
        processing_status=result.processing_status, replayed=result.replayed)


@router.get("/{ticket_id}", response_model=IntakeTicketStatus, summary="Read API Request Status and Analysis",
    responses={401:{"description":"Missing or invalid API key"},404:{"description":"Request not found for this integration"},503:{"description":"Intake unavailable"}},
    description="Reads only this integration's API submissions. Processing status and current valid analysis availability are independent. No AI analysis is triggered.")
async def ticket_status(ticket_id: str = Path(min_length=1, max_length=20),
    integration: APIIntegration = Depends(get_api_integration),
    session: AsyncSession = Depends(get_session),
    repository: IngestionRepository = Depends(get_ingestion_repo),
    reader: AnalysisReader = Depends(get_analysis_reader)) -> IntakeTicketStatus:
    # One PostgreSQL snapshot pairs the returned labels with their SQL timestamp,
    # even when reanalysis commits concurrently or Redis contains a newer token.
    await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
    owned = await repository.owned_api_ticket(ticket_id, integration.origin)
    if owned is None:
        raise HTTPException(status_code=404, detail="Request not found.")
    metadata, ticket, state = owned
    if state is None:
        raise RuntimeError("Ingested ticket has no processing state")
    versions = await reader.versions([ticket])
    analysis = (await reader.get_many([ticket], versions=versions)).get(ticket.id)
    analyzed_at = None
    if analysis is not None:
        record = await session.get(TicketAnalysis, ticket.id)
        if record is None or record.analysis_token != versions[ticket.id].analysis_token:
            raise RuntimeError("Analysis version mismatch")
        analyzed_at = record.analyzed_at
    safe_error = state.last_error_code
    if safe_error is not None and safe_error not in {"provider_failed","invalid_result","storage_failed"}:
        safe_error = "processing_failed"
    return IntakeTicketStatus(ticket_id=ticket.id, source=metadata.source, processing_status=state.status,
        attempt_count=state.attempt_count, last_error_code=safe_error, analysis=analysis, analyzed_at=analyzed_at)
