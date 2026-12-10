"""Atomic intake only: no application settings, Groq, Redis or processing calls."""
import hashlib
import json
import secrets
from datetime import datetime, timezone

from sqlalchemy.exc import IntegrityError

from dtos.ingestion import IngestionContext, IngestionResult, TicketIntake
from models.analysis import TicketProcessing
from models.ingestion import TicketIngestion
from models.ticket import Ticket
from repositories.analysis_repository import AnalysisRepository
from repositories.ingestion_repository import IngestionRepository
from repositories.ticket_repository import TicketRepository

MAX_ID_ATTEMPTS = 3


class IdempotencyConflict(Exception):
    """A retry identity was reused for different normalized input."""


class ExternalIdConflict(Exception):
    """An upstream identity already belongs to another submission token."""


class TicketIdExhausted(Exception):
    """Bounded random-ID collision retries were exhausted."""


def _unique_constraint(error):
    """asyncpg adapter wraps diagnostic fields on its original cause."""
    original = error.orig
    if getattr(original, "sqlstate", None) != "23505":
        return None
    return getattr(original, "constraint_name", None) or getattr(
        getattr(original, "__cause__", None), "constraint_name", None)


class IngestionService:
    def __init__(self, sessions, *, id_factory=None, clock=None):
        self.sessions = sessions
        self.id_factory = id_factory if id_factory is not None else lambda: secrets.token_hex(10)
        self.clock = clock if clock is not None else lambda: datetime.now(timezone.utc)

    async def _existing(self, session, data, context, fingerprint):
        repo = IngestionRepository(session)
        existing = await repo.by_key(context.source, context.origin, context.idempotency_key)
        if existing is not None:
            if existing.payload_hash != fingerprint:
                raise IdempotencyConflict("Retry token already belongs to different submitted data")
            state = await session.get(TicketProcessing, existing.ticket_id)
            if state is None:
                raise RuntimeError("Ingested ticket has no durable processing state")
            return IngestionResult(existing.ticket_id, existing.source, state.status, True)
        if data.external_id is not None and await repo.by_external_id(
            context.source, context.origin, data.external_id
        ) is not None:
            raise ExternalIdConflict("Upstream identifier already belongs to another submission")
        return None

    @staticmethod
    def _fingerprint(data, context):
        if not isinstance(data, TicketIntake) or not isinstance(context, IngestionContext):
            raise TypeError("Validated TicketIntake and trusted IngestionContext are required")
        payload = json.dumps(data.model_dump(mode="json"), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    async def _write(self, session, data, context, fingerprint):
        """Shared insertion path; no transaction ownership or provider calls."""
        existing = await self._existing(session, data, context, fingerprint)
        if existing is not None:
            return existing
        ticket_id = self.id_factory()
        if not isinstance(ticket_id, str) or not ticket_id.strip() or len(ticket_id) > 20:
            raise ValueError("Backend ticket ID must contain 1-20 characters")
        received_at = self.clock()
        if not isinstance(received_at, datetime) or received_at.utcoffset() is None:
            raise ValueError("Server receipt clock must be timezone-aware")
        received_at = received_at.astimezone(timezone.utc)
        ticket = Ticket(id=ticket_id, subject=data.subject, body=data.body,
            from_name=data.from_name, from_email=str(data.from_email),
            created_at=data.occurred_at if data.occurred_at is not None else received_at)
        await TicketRepository(session).insert(ticket)
        session.add(TicketIngestion(ticket_id=ticket_id, source=context.source,
            origin=context.origin, external_id=data.external_id,
            idempotency_key=context.idempotency_key, payload_hash=fingerprint,
            received_at=received_at))
        await AnalysisRepository(session).ensure_pending(ticket_id)
        return IngestionResult(ticket_id, context.source, "pending", False)

    async def ingest_in_transaction(self, session, data: TicketIntake, context: IngestionContext) -> IngestionResult:
        """Add ticket/provenance/pending within the caller's existing transaction.

        CSV receipts can commit atomically with these rows. Returned success is
        provisional until the caller commits. Savepoints isolate uniqueness
        recovery without releasing the caller's import lock. Legacy ingest()
        keeps its original single-transaction commit semantics.
        """
        fingerprint = self._fingerprint(data, context)
        if not session.in_transaction():
            raise ValueError("An explicit caller-owned transaction is required")
        for _ in range(MAX_ID_ATTEMPTS):
            try:
                async with session.begin_nested():
                    result = await self._write(session, data, context, fingerprint)
                    await session.flush()
                return result
            except IntegrityError as error:
                constraint = _unique_constraint(error)
                if constraint == "tickets_pkey":
                    continue
                if constraint in {"uq_ingestion_idempotency", "uq_ingestion_external_id"}:
                    existing = await self._existing(session, data, context, fingerprint)
                    if existing is not None:
                        return existing
                raise
        raise TicketIdExhausted("Unable to allocate an unused ticket identifier")

    async def ingest(self, data: TicketIntake, context: IngestionContext) -> IngestionResult:
        # Omitted/default-null fields are equivalent. UTC normalization happens in
        # the DTO. Neither generated IDs nor receipt time affect retry identity.
        fingerprint = self._fingerprint(data, context)
        for _ in range(MAX_ID_ATTEMPTS):
            try:
                async with self.sessions() as session:
                    async with session.begin():
                        result = await self._write(session, data, context, fingerprint)
                    # No success can escape the transaction context before commit.
                return result
            except IntegrityError as error:
                # Both context managers have rolled back/closed before recovery.
                constraint = _unique_constraint(error)
                if constraint == "tickets_pkey":
                    continue
                if constraint in {"uq_ingestion_idempotency", "uq_ingestion_external_id"}:
                    # Concurrent winner has committed before PostgreSQL raises its
                    # uniqueness error. A new transaction sees that durable row.
                    async with self.sessions() as session:
                        async with session.begin():
                            existing = await self._existing(session, data, context, fingerprint)
                    if existing is not None:
                        return existing
                raise
        raise TicketIdExhausted("Unable to allocate an unused ticket identifier")
