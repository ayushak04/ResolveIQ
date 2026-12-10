"""One compact authoritative classification and processing state per request."""
from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Integer, String, Uuid, func
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import Mapped, mapped_column

from dtos.analysis import compact_output
from models.ticket import Base


class TicketAnalysis(Base):
    __tablename__ = "ticket_analyses"
    __table_args__ = (
        CheckConstraint("priority IN ('low','medium','high','critical')", name="analysis_priority"),
        CheckConstraint("category IN ('billing','technical','feature_request','complaint','general')", name="analysis_category"),
        CheckConstraint("sentiment IN ('positive','neutral','negative','angry')", name="analysis_sentiment"),
        CheckConstraint("length(summary) BETWEEN 1 AND 500", name="analysis_summary"),
        CheckConstraint("cardinality(tags) <= 5 AND array_position(tags, NULL) IS NULL AND array_position(tags, '') IS NULL", name="analysis_tags"),
    )
    ticket_id: Mapped[str] = mapped_column(String(20), ForeignKey("tickets.id", ondelete="CASCADE"), primary_key=True)
    priority: Mapped[str] = mapped_column(String(8), nullable=False)
    category: Mapped[str] = mapped_column(String(20), nullable=False)
    sentiment: Mapped[str] = mapped_column(String(8), nullable=False)
    summary: Mapped[str] = mapped_column(String(500), nullable=False)
    tags: Mapped[list[str]] = mapped_column(ARRAY(String(64)), nullable=False)
    model_identifier: Mapped[str] = mapped_column(String(120), nullable=False)
    input_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    pipeline_version: Mapped[str] = mapped_column(String(64), nullable=False)
    analysis_token: Mapped[UUID] = mapped_column(Uuid, nullable=False)
    analyzed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    def output(self):
        return compact_output({name: getattr(self, name) for name in ("priority", "category", "sentiment", "summary", "tags")})


class TicketProcessing(Base):
    __tablename__ = "ticket_processing"
    __table_args__ = (
        CheckConstraint("status IN ('pending','processing','completed','failed')", name="processing_status"),
        CheckConstraint("attempt_count >= 0", name="processing_attempts"),
        CheckConstraint("(status = 'processing' AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL) OR (status <> 'processing' AND claim_token IS NULL AND lease_expires_at IS NULL)", name="processing_claim"),
    )
    ticket_id: Mapped[str] = mapped_column(String(20), ForeignKey("tickets.id", ondelete="CASCADE"), primary_key=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default="pending")
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    claim_token: Mapped[UUID | None] = mapped_column(Uuid)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error_code: Mapped[str | None] = mapped_column(String(64))
