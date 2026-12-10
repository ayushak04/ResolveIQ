"""Durable CSV operation identity and receipts; existing ticket tables unchanged."""
from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Integer, String, UniqueConstraint, Uuid, func
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import Mapped, mapped_column

from models.ticket import Base


class CsvImport(Base):
    __tablename__ = "csv_imports"
    __table_args__ = (
        UniqueConstraint("origin", "operation_key", name="uq_csv_import_operation"),
        CheckConstraint("id ~ '^[0-9a-f]{32}$'", name="csv_import_id"),
        CheckConstraint("origin ~ '[^[:space:]]'", name="csv_import_origin"),
        CheckConstraint("operation_key ~ '^[!-~]{1,128}$'", name="csv_import_operation"),
        CheckConstraint("content_fingerprint ~ '^[0-9a-f]{64}$'", name="csv_import_fingerprint"),
        CheckConstraint("length(filename) BETWEEN 1 AND 255", name="csv_import_filename"),
        CheckConstraint("status IN ('registered','processing','completed','completed_with_errors','failed')", name="csv_import_status"),
        CheckConstraint("total_rows IS NULL OR total_rows >= 0", name="csv_import_total"),
        CheckConstraint("(status = 'processing' AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL) OR (status <> 'processing' AND claim_token IS NULL AND lease_expires_at IS NULL)", name="csv_import_claim"),
        CheckConstraint("status NOT IN ('completed','completed_with_errors') OR total_rows IS NOT NULL", name="csv_import_completion"),
        CheckConstraint("last_error_code IS NULL OR last_error_code IN ('invalid_row','missing_required','invalid_value','external_id_conflict','storage_failed','interrupted')", name="csv_import_error"),
    )
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    origin: Mapped[str] = mapped_column(String(64), nullable=False)
    operation_key: Mapped[str] = mapped_column(String(128), nullable=False)
    content_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    filename: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False, server_default="registered")
    total_rows: Mapped[int | None] = mapped_column(Integer)
    claim_token: Mapped[UUID | None] = mapped_column(Uuid)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error_code: Mapped[str | None] = mapped_column(String(32))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class CsvImportRow(Base):
    __tablename__ = "csv_import_rows"
    __table_args__ = (
        UniqueConstraint("ticket_id", name="uq_csv_import_row_ticket"),
        CheckConstraint("row_number >= 1", name="csv_row_number"),
        CheckConstraint("row_fingerprint ~ '^[0-9a-f]{64}$'", name="csv_row_fingerprint"),
        CheckConstraint("outcome IN ('accepted','rejected','failed')", name="csv_row_outcome"),
        CheckConstraint("(outcome = 'accepted' AND ticket_id IS NOT NULL AND error_code IS NULL AND cardinality(error_fields) = 0) OR (outcome IN ('rejected','failed') AND ticket_id IS NULL AND error_code IS NOT NULL)", name="csv_row_receipt"),
        CheckConstraint("error_code IS NULL OR error_code IN ('invalid_row','missing_required','invalid_value','external_id_conflict','storage_failed','interrupted')", name="csv_row_error"),
        CheckConstraint("cardinality(error_fields) <= 6 AND array_position(error_fields, NULL) IS NULL AND error_fields <@ ARRAY['subject','body','from_name','from_email','occurred_at','external_id']::varchar[]", name="csv_row_error_fields"),
    )
    import_id: Mapped[str] = mapped_column(String(32), ForeignKey("csv_imports.id", ondelete="RESTRICT"), primary_key=True)
    row_number: Mapped[int] = mapped_column(Integer, primary_key=True)
    row_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    outcome: Mapped[str] = mapped_column(String(8), nullable=False)
    ticket_id: Mapped[str | None] = mapped_column(String(20), ForeignKey("ticket_ingestion.ticket_id", ondelete="RESTRICT"))
    error_code: Mapped[str | None] = mapped_column(String(32))
    error_fields: Mapped[list[str]] = mapped_column(ARRAY(String(32)), nullable=False, server_default="{}")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
