"""Bounded public upload outcomes, separate from frozen REST ticket contracts."""
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field
from dtos.csv_import import ErrorCode, ErrorField


class CsvUploadRow(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True)
    row_number: int = Field(ge=1)
    outcome: Literal['accepted', 'rejected', 'failed']
    ticket_id: str | None = Field(default=None, max_length=20)
    error_code: ErrorCode | None = None
    error_fields: tuple[ErrorField, ...] = Field(default=(), max_length=6)


class CsvUploadResponse(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True)
    import_id: str = Field(pattern=r'^[0-9a-f]{32}$')
    source: Literal['csv'] = 'csv'
    filename: str = Field(max_length=255)
    status: Literal['registered', 'processing', 'completed', 'completed_with_errors', 'failed']
    replayed: bool
    resumed: bool
    total_rows: int | None
    accepted: int
    rejected: int
    failed: int
    unfinished: int | None
    rows: list[CsvUploadRow] = Field(max_length=500)
