"""Compact intake API responses; existing legacy schemas remain unchanged."""
from pydantic import AwareDatetime, BaseModel, Field

from dtos.ingestion import IngestionSource, ProcessingStatus
from dtos.llm import TriageOutput


class IntakeSubmissionResponse(BaseModel):
    ticket_id: str
    source: IngestionSource
    processing_status: ProcessingStatus
    replayed: bool


class IntakeTicketStatus(BaseModel):
    ticket_id: str
    source: IngestionSource
    processing_status: ProcessingStatus
    attempt_count: int = Field(ge=0)
    last_error_code: str | None
    analysis: TriageOutput | None
    analyzed_at: AwareDatetime | None
