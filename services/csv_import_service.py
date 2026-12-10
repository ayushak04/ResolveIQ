"""Owned import/receipt transactions only. No files, upload routes, Redis or AI.

Every mutation locks its owned import row before validating a fenced lease.
Use short READ COMMITTED transactions, one validated row at a time. Future
adapters must parse/hash outside these transactions and keep mapping stable.
"""
from datetime import timedelta
from contextlib import asynccontextmanager
import re
from uuid import uuid4

from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError

from app.intake_security import APIIntegration
from dtos.csv_import import (CsvImportClaim, CsvImportRegistration, CsvImportView,
    CsvRegistrationResult, CsvRowIdentity, CsvRowProblem, CsvRowReceipt)
from dtos.ingestion import IngestionContext, TicketIntake
from models.csv_import import CsvImport, CsvImportRow
from repositories.csv_import_repository import CsvImportRepository
from services.ingestion_service import IngestionService, _unique_constraint
from dtos.csv_history import (CsvHistoryQuery, CsvRowsQuery, CsvImportSummary, CsvImportDetail,
    CsvImportPage, CsvImportRowResult, CsvImportRowPage, CsvProcessing, CsvClassification)
from services.csv_history_cursor import decode_cursor, encode_cursor
from services.analysis_policy import input_hash, pipeline_version
from typing import get_args
from dtos.csv_import import ErrorCode

TERMINAL = {"completed", "completed_with_errors"}


class ImportNotFound(Exception):
    """Same error for absent and other-owner imports."""


class ImportConflict(Exception):
    pass


class ImportBusy(Exception):
    pass


class ImportClaimLost(Exception):
    pass


class CsvReadIntegrityError(Exception):
    """Unusable stored relationships; never include row content or identifiers."""


def row_operation_key(import_id, row_number):
    if not isinstance(import_id, str) or not re.fullmatch(r"[0-9a-f]{32}", import_id):
        raise ValueError("Invalid import ID")
    if type(row_number) is not int or not 1 <= row_number <= 2_147_483_647:
        raise ValueError("Invalid logical data-row index")
    return f"csv-v1:{import_id}:{row_number}"


class CsvImportService:
    def __init__(self, sessions, *, ingestion=None, lease_seconds=60, id_factory=None,
                 bounded_transactions=False):
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 900:
            raise ValueError("Lease must be 1-900 seconds")
        self.sessions = sessions
        self.ingestion = ingestion if ingestion is not None else IngestionService(sessions)
        self.lease_seconds = lease_seconds
        self.id_factory = id_factory if id_factory is not None else lambda: uuid4().hex
        self.bounded_transactions = bounded_transactions

    @asynccontextmanager
    async def _transaction(self, session, *, readonly=False):
        async with session.begin():
            if readonly:
                await session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            if self.bounded_transactions:
                await session.execute(text("SET LOCAL statement_timeout = '5s'"))
                await session.execute(text("SET LOCAL lock_timeout = '1s'"))
            yield

    async def resolve_operation(self, owner, data: CsvImportRegistration):
        """Read-only preflight; registration still arbitrates concurrent insertions."""
        origin = self._origin(owner)
        async with self.sessions() as session:
            async with self._transaction(session, readonly=True):
                record = await CsvImportRepository(session).by_operation(origin, data.operation_key)
                if record is None:
                    return None
                self._registration(record, data)
                return CsvRegistrationResult(await self._view(session, record), True)

    async def snapshot(self, owner, import_id, *, limit=500):
        if type(limit) is not int or not 1 <= limit <= 500:
            raise ValueError('Invalid receipt limit')
        async with self.sessions() as session:
            async with self._transaction(session, readonly=True):
                record = await self._owned(session, owner, import_id)
                view = await self._view(session, record)
                rows = await CsvImportRepository(session).rows(record.id, record.origin, limit+1)
                if len(rows) > limit or (view.total_rows is not None and view.total_rows > limit):
                    raise ImportConflict('Import exceeds upload response bounds')
                return view, [self._receipt(row, True) for row in rows]

    async def resolved_rows(self, owner, import_id, *, limit=500):
        """Internal bounded recovery map; fingerprints never enter HTTP output."""
        if type(limit) is not int or not 1 <= limit <= 500:
            raise ValueError('Invalid receipt limit')
        async with self.sessions() as session:
            async with self._transaction(session, readonly=True):
                record = await self._owned(session, owner, import_id)
                rows = await CsvImportRepository(session).rows(record.id, record.origin, limit+1)
                if len(rows) > limit:
                    raise ImportConflict('Import exceeds upload response bounds')
                return {row.row_number: (row.row_fingerprint, row.outcome) for row in rows}

    @staticmethod
    def _summary(record, counts):
        accepted, rejected, failed, highest = counts
        total = record.total_rows
        if total is not None and (accepted+rejected+failed > total or highest > total):
            raise CsvReadIntegrityError('Inconsistent import progress')
        if record.status in TERMINAL and (total is None or accepted+rejected != total or failed):
            raise CsvReadIntegrityError('Inconsistent completed import')
        unfinished = None if total is None else total-accepted-rejected
        missing = None if unfinished is None else unfinished-failed
        return CsvImportSummary(import_id=record.id, filename=record.filename, status=record.status,
            created_at=record.created_at, updated_at=record.updated_at, total_rows=total,
            accepted=accepted, rejected=rejected, failed=failed, unfinished=unfinished, missing=missing)

    @staticmethod
    def _detail(summary, record, observed):
        error = record.last_error_code if record.last_error_code in get_args(ErrorCode) else None
        return CsvImportDetail(**summary.model_dump(), last_error_code=error, observed_at=observed)

    async def list_owned(self, owner, query: CsvHistoryQuery):
        if not isinstance(query, CsvHistoryQuery):
            raise TypeError('Validated history query required')
        origin = self._origin(owner)
        cursor = decode_cursor(origin, query)
        async with self.sessions() as session:
            async with self._transaction(session, readonly=True):
                observed = await session.scalar(select(func.transaction_timestamp()))
                repo = CsvImportRepository(session)
                records = await repo.history(origin, query, cursor)
                more = len(records) > query.limit
                records = records[:query.limit]
                counts = await repo.page_counts(origin, [record.id for record in records])
                return CsvImportPage(items=[self._summary(r, counts.get(r.id, (0,0,0,0))) for r in records],
                    limit=query.limit, has_more=more, observed_at=observed,
                    next_cursor=encode_cursor(origin, query, records[-1]) if more else None)

    async def read_detail(self, owner, import_id):
        async with self.sessions() as session:
            async with self._transaction(session, readonly=True):
                record = await self._owned(session, owner, import_id)
                observed = await session.scalar(select(func.transaction_timestamp()))
                counts = await CsvImportRepository(session).counts(record.id, record.origin)
                return self._detail(self._summary(record, counts), record, observed)

    async def read_rows(self, owner, import_id, query: CsvRowsQuery):
        if not isinstance(query, CsvRowsQuery):
            raise TypeError('Validated rows query required')
        async with self.sessions() as session:
            async with self._transaction(session, readonly=True):
                record = await self._owned(session, owner, import_id)
                observed = await session.scalar(select(func.transaction_timestamp()))
                repo = CsvImportRepository(session)
                progress = self._detail(self._summary(record, await repo.counts(record.id, record.origin)), record, observed)
                rows = await repo.row_page(record.id, record.origin, query)
                more = len(rows) > query.limit
                items = []
                current_pipeline = pipeline_version()
                for receipt, provenance, ticket, state, analysis in rows[:query.limit]:
                    processing = None
                    if receipt.outcome == 'accepted':
                        if provenance is None or ticket is None or state is None:
                            raise CsvReadIntegrityError('Invalid accepted-row association')
                        classification = None
                        if analysis is not None and analysis.input_hash == input_hash(ticket) and analysis.pipeline_version == current_pipeline:
                            try:
                                output = analysis.output()
                                classification = CsvClassification(priority=output.priority, category=output.category,
                                    sentiment=output.sentiment, analyzed_at=analysis.analyzed_at)
                            except ValueError:
                                pass  # Invalid stored analysis is unavailable, never regenerated.
                        error = state.last_error_code
                        if error is not None and error not in {'provider_failed', 'invalid_result', 'storage_failed'}:
                            error = 'processing_failed'
                        processing = CsvProcessing(status=state.status, attempt_count=state.attempt_count,
                            last_error_code=error, analysis_available=classification is not None, analysis=classification)
                    items.append(CsvImportRowResult(row_number=receipt.row_number, outcome=receipt.outcome,
                        ticket_id=provenance.ticket_id if processing is not None else None,
                        error_code=receipt.error_code, error_fields=tuple(receipt.error_fields), processing=processing))
                return CsvImportRowPage(items=items, limit=query.limit, has_more=more,
                    next_after_row=items[-1].row_number if more else None, progress=progress, observed_at=observed)

    @staticmethod
    def _origin(owner):
        # This is an internal trusted dependency, never a request-body field.
        # Authentication still belongs to the existing API-key dependency.
        if not isinstance(owner, APIIntegration):
            raise TypeError("Authenticated APIIntegration is required")
        return IngestionContext(source="csv", origin=owner.origin, idempotency_key="check").origin

    @staticmethod
    def _registration(record, data):
        if record.content_fingerprint != data.content_fingerprint:
            raise ImportConflict("Upload operation already belongs to different content")
        # Filename is descriptive only; first committed display name wins.

    async def _view(self, session, record):
        accepted, rejected, failed, _ = await CsvImportRepository(session).counts(record.id, record.origin)
        unfinished = None if record.total_rows is None else record.total_rows - accepted - rejected
        return CsvImportView(record.id, record.origin, record.filename, record.status,
            record.total_rows, accepted, rejected, failed, unfinished, record.created_at, record.updated_at)

    async def register(self, owner, data: CsvImportRegistration):
        origin = self._origin(owner)
        if not isinstance(data, CsvImportRegistration):
            raise TypeError("Validated registration is required")
        for _ in range(3):
            try:
                async with self.sessions() as session:
                    async with self._transaction(session):
                        record = await CsvImportRepository(session).by_operation(origin, data.operation_key)
                        replayed = record is not None
                        if record is None:
                            import_id = self.id_factory()
                            row_operation_key(import_id, 1)  # Validate server ID before SQL.
                            record = CsvImport(id=import_id, origin=origin,
                                operation_key=data.operation_key, content_fingerprint=data.content_fingerprint,
                                filename=data.filename, status="registered")
                            session.add(record)
                            await session.flush()
                        self._registration(record, data)
                        result = CsvRegistrationResult(await self._view(session, record), replayed)
                return result
            except IntegrityError as error:
                constraint = _unique_constraint(error)
                if constraint == "csv_imports_pkey":
                    continue
                if constraint != "uq_csv_import_operation":
                    raise
                # The unique-index wait finishes after the winner commits.
                # Resolve the winner with a fresh READ COMMITTED transaction.
                async with self.sessions() as session:
                    async with self._transaction(session):
                        record = await CsvImportRepository(session).by_operation(origin, data.operation_key)
                        if record is None:
                            raise ImportConflict("Concurrent import could not be resolved") from None
                        self._registration(record, data)
                        result = CsvRegistrationResult(await self._view(session, record), True)
                return result
        raise ImportConflict("Unable to allocate an import ID")

    async def _owned(self, session, owner, import_id, *, lock=False):
        row_operation_key(import_id, 1)
        record = await CsvImportRepository(session).owned(import_id, self._origin(owner), lock=lock)
        if record is None:
            raise ImportNotFound("Import not found")
        return record

    async def get_owned(self, owner, import_id):
        async with self.sessions() as session:
            async with self._transaction(session, readonly=True):
                # Read-only snapshot keeps status and counts consistent without
                # taking a mutation lock or touching the lease.
                record = await self._owned(session, owner, import_id)
                return await self._view(session, record)

    async def claim(self, owner, import_id):
        async with self.sessions() as session:
            async with self._transaction(session):
                record = await self._owned(session, owner, import_id, lock=True)
                now = await session.scalar(select(func.clock_timestamp()))
                if record.status in TERMINAL:
                    raise ImportConflict("Completed imports cannot be reopened")
                if record.status == "processing" and record.lease_expires_at > now:
                    raise ImportBusy("Import already has an active claim")
                recovered = record.status != "registered"
                record.status = "processing"
                record.claim_token = uuid4()
                record.lease_expires_at = now + timedelta(seconds=self.lease_seconds)
                record.updated_at = now
                record.last_error_code = None
                result = CsvImportClaim(record.id, record.claim_token, recovered, record.lease_expires_at)
        return result

    async def _fenced(self, session, owner, claim):
        if not isinstance(claim, CsvImportClaim):
            raise TypeError("Server-issued CsvImportClaim is required")
        record = await self._owned(session, owner, claim.import_id, lock=True)
        now = await session.scalar(select(func.clock_timestamp()))
        if (record.status != "processing" or record.claim_token != claim.token
                or record.lease_expires_at <= now):
            raise ImportClaimLost("Import claim expired or was replaced")
        return record, now

    async def renew(self, owner, claim):
        async with self.sessions() as session:
            async with self._transaction(session):
                record, now = await self._fenced(session, owner, claim)
                record.lease_expires_at = now + timedelta(seconds=self.lease_seconds)
                record.updated_at = now
                result = CsvImportClaim(record.id, claim.token, claim.recovered, record.lease_expires_at)
        return result

    async def set_total_rows(self, owner, claim, total_rows):
        if type(total_rows) is not int or not 0 <= total_rows <= 2_147_483_647:
            raise ValueError("Expected a nonnegative logical row count")
        async with self.sessions() as session:
            async with self._transaction(session):
                record, now = await self._fenced(session, owner, claim)
                counts = await CsvImportRepository(session).counts(record.id, record.origin)
                if (record.total_rows is not None and record.total_rows != total_rows) or counts[3] > total_rows:
                    raise ImportConflict("Declared total conflicts with durable row identities")
                record.total_rows = total_rows
                record.updated_at = now
                result = await self._view(session, record)
        return result

    @staticmethod
    def _receipt(row, replayed):
        return CsvRowReceipt(row.import_id, row.row_number, row.outcome, row.ticket_id,
            row.error_code, tuple(row.error_fields), replayed)

    async def get_row(self, owner, import_id, row_number):
        row_operation_key(import_id, row_number)
        async with self.sessions() as session:
            async with self._transaction(session):
                record = await self._owned(session, owner, import_id)
                row = await CsvImportRepository(session).row(record.id, record.origin, row_number)
                return None if row is None else self._receipt(row, True)

    async def _row(self, session, record, identity):
        if record.total_rows is not None and identity.row_number > record.total_rows:
            raise ImportConflict("Row index exceeds declared total")
        row = await CsvImportRepository(session).row(record.id, record.origin, identity.row_number)
        if row is not None and row.row_fingerprint != identity.row_fingerprint:
            raise ImportConflict("Row identity already belongs to different input")
        return row

    async def record_ticket(self, owner, claim, identity: CsvRowIdentity, data: TicketIntake):
        """Foundation hook for ONE already-validated row; never parses files.

        Ticket, provenance, pending state, receipt and progress commit together.
        No arbitrary ticket ID can be attached to somebody else's import.
        """
        if not isinstance(identity, CsvRowIdentity) or not isinstance(data, TicketIntake):
            raise TypeError("Validated row identity and canonical ticket are required")
        async with self.sessions() as session:
            async with self._transaction(session):
                record, now = await self._fenced(session, owner, claim)
                row = await self._row(session, record, identity)
                if row is not None and row.outcome == "rejected":
                    raise ImportConflict("A rejected row is terminal")
                result = await self.ingestion.ingest_in_transaction(session, data,
                    IngestionContext(source="csv", origin=record.origin,
                        idempotency_key=row_operation_key(record.id, identity.row_number)))
                if row is not None and row.outcome == "accepted" and row.ticket_id != result.ticket_id:
                    raise ImportConflict("Row already references another ticket")
                replayed = row is not None and row.outcome == "accepted"
                if not replayed:
                    if row is None:
                        row = CsvImportRow(import_id=record.id, row_number=identity.row_number,
                            row_fingerprint=identity.row_fingerprint)
                        session.add(row)
                    row.outcome, row.ticket_id = "accepted", result.ticket_id
                    row.error_code, row.error_fields, row.updated_at = None, [], now
                    record.updated_at = now
                # A provider is never called while the import row is locked.
                # Fence again after DB work; an expired operation rolls back all.
                await self._fenced(session, owner, claim)
                await session.flush()
                receipt = self._receipt(row, replayed)
        return receipt

    async def record_problem(self, owner, claim, problem: CsvRowProblem):
        if not isinstance(problem, CsvRowProblem):
            raise TypeError("Validated non-sensitive row problem is required")
        async with self.sessions() as session:
            async with self._transaction(session):
                record, now = await self._fenced(session, owner, claim)
                row = await self._row(session, record, problem)
                replayed = False
                if row is not None and row.outcome in {"accepted", "rejected"}:
                    if (row.outcome != problem.outcome or row.error_code != problem.error_code
                            or tuple(row.error_fields) != problem.error_fields):
                        raise ImportConflict("A terminal row outcome cannot be replaced")
                    replayed = True
                if not replayed:
                    if row is None:
                        row = CsvImportRow(import_id=record.id, row_number=problem.row_number,
                            row_fingerprint=problem.row_fingerprint)
                        session.add(row)
                    row.outcome, row.ticket_id = problem.outcome, None
                    row.error_code, row.error_fields = problem.error_code, list(problem.error_fields)
                    row.updated_at, record.updated_at = now, now
                await session.flush()
                await self._fenced(session, owner, claim)
                result = self._receipt(row, replayed)
        return result

    async def fail(self, owner, claim, error_code="interrupted"):
        # Reuse the bounded code validator; never persist arbitrary exceptions.
        problem = CsvRowProblem(row_number=1, row_fingerprint="0" * 64,
            outcome="failed", error_code=error_code)
        async with self.sessions() as session:
            async with self._transaction(session):
                record, now = await self._fenced(session, owner, claim)
                record.status, record.last_error_code = "failed", problem.error_code
                record.claim_token = record.lease_expires_at = None
                record.updated_at = now
                result = await self._view(session, record)
        return result

    async def finalize(self, owner, claim):
        if not isinstance(claim, CsvImportClaim):
            raise TypeError("Server-issued CsvImportClaim is required")
        async with self.sessions() as session:
            async with self._transaction(session):
                record = await self._owned(session, owner, claim.import_id, lock=True)
                if record.status not in TERMINAL:
                    record, now = await self._fenced(session, owner, claim)
                    accepted, rejected, failed, _ = await CsvImportRepository(session).counts(record.id, record.origin)
                    if record.total_rows is None or failed or accepted + rejected != record.total_rows:
                        raise ImportConflict("EOF total and terminal receipt for every row are required")
                    record.status = "completed_with_errors" if rejected else "completed"
                    record.claim_token = record.lease_expires_at = None
                    record.updated_at = now
                result = await self._view(session, record)
        return result
