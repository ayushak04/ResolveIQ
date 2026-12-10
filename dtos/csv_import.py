"""CSV persistence contracts only; no upload/parser or untrusted ownership fields."""
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, field_validator

Digest = Annotated[StrictStr, Field(pattern=r"^[0-9a-f]{64}$")]
RowNumber = Annotated[StrictInt, Field(ge=1, le=2_147_483_647)]
ErrorCode = Literal["invalid_row", "missing_required", "invalid_value",
                    "external_id_conflict", "storage_failed", "interrupted"]
ErrorField = Literal["subject", "body", "from_name", "from_email", "occurred_at", "external_id"]


class CsvImportRegistration(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    operation_key: Annotated[StrictStr, Field(min_length=1, max_length=128)]
    content_fingerprint: Digest
    filename: Annotated[StrictStr, Field(min_length=1, max_length=255)]

    @field_validator("operation_key", mode="before")
    @classmethod
    def retry_token(cls, value):
        if isinstance(value, str):
            value = value.strip()
            if any(not 33 <= ord(c) <= 126 for c in value):
                raise ValueError("Operation key must contain visible ASCII characters")
        return value

    @field_validator("filename", mode="before")
    @classmethod
    def display_name(cls, value):
        if isinstance(value, str):
            # Display metadata, never a storage path. Reject controls before
            # removing directory components; never truncate an oversized name.
            if any(ord(c) < 32 or 127 <= ord(c) <= 159 for c in value):
                raise ValueError("Filename must not contain control characters")
            value = value.replace("\\", "/").rsplit("/", 1)[-1].strip()
            if value in {".", ".."}:
                raise ValueError("Filename must be a display basename")
        return value


class CsvRowIdentity(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    row_number: RowNumber
    row_fingerprint: Digest


class CsvRowProblem(CsvRowIdentity):
    outcome: Literal["rejected", "failed"]
    error_code: ErrorCode
    error_fields: Annotated[tuple[ErrorField, ...], Field(max_length=6)] = ()

    @field_validator("error_fields")
    @classmethod
    def unique_fields(cls, value):
        if len(set(value)) != len(value):
            raise ValueError("Error fields must not repeat")
        return value


@dataclass(frozen=True)
class CsvImportView:
    import_id: str
    origin: str
    filename: str
    status: str
    total_rows: int | None
    accepted: int
    rejected: int
    failed: int
    unfinished: int | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class CsvRegistrationResult:
    record: CsvImportView
    replayed: bool


@dataclass(frozen=True)
class CsvImportClaim:
    import_id: str
    token: UUID
    recovered: bool
    lease_expires_at: datetime


@dataclass(frozen=True)
class CsvRowReceipt:
    import_id: str
    row_number: int
    outcome: str
    ticket_id: str | None
    error_code: str | None
    error_fields: tuple[str, ...]
    replayed: bool
