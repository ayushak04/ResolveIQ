"""Compact new-intake provenance; legacy tickets need no metadata row."""
from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, String, UniqueConstraint, func
from sqlalchemy.orm import Mapped, mapped_column

from models.ticket import Base


class TicketIngestion(Base):
    __tablename__ = "ticket_ingestion"
    __table_args__ = (
        UniqueConstraint("source", "origin", "idempotency_key", name="uq_ingestion_idempotency"),
        # PostgreSQL's normal UNIQUE semantics allow multiple NULL external IDs.
        UniqueConstraint("source", "origin", "external_id", name="uq_ingestion_external_id"),
        CheckConstraint("source IN ('website','csv','api')", name="ingestion_source"),
        CheckConstraint("origin ~ '[^[:space:]]'", name="ingestion_origin_nonblank"),
        CheckConstraint("idempotency_key ~ '[^[:space:]]'", name="ingestion_key_nonblank"),
        CheckConstraint("external_id IS NULL OR external_id ~ '[^[:space:]]'", name="ingestion_external_nonblank"),
        CheckConstraint("payload_hash ~ '^[0-9a-f]{64}$'", name="ingestion_payload_hash"),
    )

    ticket_id: Mapped[str] = mapped_column(String(20), ForeignKey("tickets.id", ondelete="CASCADE"), primary_key=True)
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    origin: Mapped[str] = mapped_column(String(64), nullable=False, server_default="local")
    external_id: Mapped[str | None] = mapped_column(String(128))
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
