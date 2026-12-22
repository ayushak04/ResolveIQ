"""Privacy-limited, bounded CSV read contracts."""
from datetime import datetime
from typing import Annotated, Literal

from pydantic import AfterValidator, BeforeValidator, AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from dtos.csv_import import ErrorCode, ErrorField
from dtos.llm import TriageOutput
from dtos.timestamps import normalize_utc


def iso_time(value):
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            raise ValueError('Timezone-aware ISO timestamp required') from None
    if not isinstance(value, datetime):
        raise ValueError('Timezone-aware ISO timestamp required')
    return value


UtcTime = Annotated[AwareDatetime, BeforeValidator(iso_time), AfterValidator(normalize_utc)]
ImportId = Annotated[str, Field(pattern=r'^[0-9a-f]{32}$')]
ImportStatus = Literal['registered', 'processing', 'completed', 'completed_with_errors', 'failed']
Outcome = Literal['accepted', 'rejected', 'failed']
Priority = TriageOutput.model_fields['priority'].annotation
Category = TriageOutput.model_fields['category'].annotation
Sentiment = TriageOutput.model_fields['sentiment'].annotation


class ReadModel(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True, hide_input_in_errors=True)


class CsvHistoryQuery(ReadModel):
    limit: int = Field(default=20, ge=1, le=100)
    status: ImportStatus | None = None
    created_from: UtcTime | None = None
    created_to: UtcTime | None = None
    direction: Literal['asc', 'desc'] = 'desc'
    cursor: str | None = Field(default=None, min_length=1, max_length=1024, pattern=r'^[A-Za-z0-9_-]+$')

    @model_validator(mode='after')
    def date_order(self):
        if self.created_from is not None and self.created_to is not None and self.created_from >= self.created_to:
            raise ValueError('Creation range must be increasing; upper bound is exclusive')
        return self


class CsvRowsQuery(ReadModel):
    limit: int = Field(default=50, ge=1, le=100)
    after_row: int = Field(default=0, ge=0, le=2_147_483_647)
    outcome: Outcome | None = None


class CsvImportSummary(ReadModel):
    import_id: ImportId
    filename: str = Field(min_length=1, max_length=255)
    status: ImportStatus
    created_at: UtcTime
    updated_at: UtcTime
    total_rows: int | None = Field(ge=0)
    accepted: int = Field(ge=0)
    rejected: int = Field(ge=0)
    failed: int = Field(ge=0)
    unfinished: int | None = Field(ge=0)
    missing: int | None = Field(ge=0)

    @model_validator(mode='after')
    def counts(self):
        if self.total_rows is None:
            if self.unfinished is not None or self.missing is not None:
                raise ValueError('Unknown totals require unknown remainder counts')
        elif (self.unfinished != self.total_rows-self.accepted-self.rejected
              or self.missing != self.unfinished-self.failed):
            raise ValueError('Inconsistent progress')
        return self


class CsvImportDetail(CsvImportSummary):
    last_error_code: ErrorCode | None
    observed_at: UtcTime


class CsvImportPage(ReadModel):
    items: list[CsvImportSummary] = Field(max_length=100)
    limit: int = Field(ge=1, le=100)
    has_more: bool
    next_cursor: str | None = Field(max_length=1024, pattern=r'^[A-Za-z0-9_-]+$')
    observed_at: UtcTime

    @model_validator(mode='after')
    def pagination(self):
        if (len(self.items) > self.limit or len({item.import_id for item in self.items}) != len(self.items)
                or self.has_more != (self.next_cursor is not None) or (self.has_more and not self.items)):
            raise ValueError('Inconsistent history page')
        return self


class CsvClassification(ReadModel):
    priority: Priority
    category: Category
    sentiment: Sentiment
    analyzed_at: UtcTime


class CsvProcessing(ReadModel):
    status: Literal['pending', 'processing', 'completed', 'failed']
    attempt_count: int = Field(ge=0)
    last_error_code: Literal['provider_failed', 'invalid_result', 'storage_failed', 'processing_failed'] | None
    analysis_available: bool
    analysis: CsvClassification | None

    @model_validator(mode='after')
    def availability(self):
        if self.analysis_available != (self.analysis is not None):
            raise ValueError('Inconsistent analysis availability')
        return self


class CsvImportRowResult(ReadModel):
    row_number: int = Field(ge=1, le=2_147_483_647)
    outcome: Outcome
    ticket_id: str | None = Field(max_length=20)
    error_code: ErrorCode | None
    error_fields: tuple[ErrorField, ...] = Field(max_length=6)
    processing: CsvProcessing | None

    @model_validator(mode='after')
    def association(self):
        if self.outcome == 'accepted':
            if self.ticket_id is None or self.processing is None or self.error_code is not None or self.error_fields:
                raise ValueError('Invalid accepted result')
        elif self.ticket_id is not None or self.processing is not None or self.error_code is None:
            raise ValueError('Invalid rejected or failed result')
        return self


class CsvImportRowPage(ReadModel):
    items: list[CsvImportRowResult] = Field(max_length=100)
    limit: int = Field(ge=1, le=100)
    has_more: bool
    next_after_row: int | None = Field(ge=1, le=2_147_483_647)
    progress: CsvImportDetail
    observed_at: UtcTime

    @model_validator(mode='after')
    def pagination(self):
        numbers = [row.row_number for row in self.items]
        if (len(numbers) > self.limit or numbers != sorted(set(numbers))
                or self.observed_at != self.progress.observed_at
                or self.has_more != (self.next_after_row is not None)
                or (self.has_more and (not numbers or self.next_after_row != numbers[-1]))):
            raise ValueError('Inconsistent row page')
        return self
