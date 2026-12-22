"""New intake contracts; never use these to relax the legacy seed/API DTO."""
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, EmailStr, Field, StrictStr, field_validator

from dtos.timestamps import normalize_utc

IngestionSource = Literal["website", "csv", "api"]
ProcessingStatus = Literal["pending", "processing", "completed", "failed"]


class TicketIntake(BaseModel):
    """User data only. Provenance, retry identity, IDs and AI fields are forbidden."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    subject: Annotated[StrictStr, Field(min_length=1, max_length=500)]
    body: Annotated[StrictStr, Field(min_length=1, max_length=50_000)]
    from_name: Annotated[StrictStr, Field(min_length=1, max_length=200)]
    from_email: Annotated[EmailStr, Field(max_length=300)]
    occurred_at: AwareDatetime | None = None
    external_id: Annotated[StrictStr, Field(min_length=1, max_length=128)] | None = None

    @field_validator("subject", "body", "from_name", "from_email", "external_id", mode="before")
    @classmethod
    def trim_outer_whitespace(cls, value):
        # Preserve internal text and case; strip is normalization, not truncation.
        if isinstance(value, str) and "\x00" in value:
            raise ValueError("Text must not contain NUL characters")
        return value.strip() if isinstance(value, str) else value

    @field_validator("occurred_at", mode="before")
    @classmethod
    def timestamp_input(cls, value):
        if value is not None and not isinstance(value, (str, datetime)):
            raise ValueError("occurred_at must be an ISO-8601 timestamp with a timezone")
        if isinstance(value, str):
            # Pydantic also accepts numeric strings as Unix seconds. Parse ISO
            # explicitly so timezone-free epoch inputs cannot bypass the policy.
            try:
                return datetime.fromisoformat(value)
            except ValueError:
                raise ValueError("occurred_at must be an ISO-8601 timestamp with a timezone") from None
        return value

    @field_validator("occurred_at")
    @classmethod
    def utc_timestamp(cls, value: datetime | None) -> datetime | None:
        return normalize_utc(value) if value is not None else None


class IngestionContext(BaseModel):
    """Trusted adapter context, passed separately; not a public request body.

    Future adapters must assign source/origin and retain the same retry token.
    This type supplies validation, not authentication or tenant authorization.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    source: IngestionSource
    origin: Annotated[StrictStr, Field(min_length=1, max_length=64)] = "local"
    idempotency_key: Annotated[StrictStr, Field(min_length=1, max_length=128)]

    @field_validator("origin", "idempotency_key", mode="before")
    @classmethod
    def trim_context(cls, value):
        if isinstance(value, str) and "\x00" in value:
            raise ValueError("Ingestion context must not contain NUL characters")
        return value.strip() if isinstance(value, str) else value


@dataclass(frozen=True)
class IngestionResult:
    ticket_id: str
    source: IngestionSource
    processing_status: ProcessingStatus
    replayed: bool
