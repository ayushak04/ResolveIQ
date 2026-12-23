"""Deliverable B3 binding check. Original acceptance SQL, catalog SQL and fixture bytes."""
import hashlib
from datetime import timedelta

from sqlalchemy import DateTime, bindparam, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from .isolation import require

ACCEPTED = """
SELECT c.status = 'completed' AND c.total_rows = 1 AS import_complete,
       c.filename = 'stage35cb-csv-a.csv' AS filename_matches,
       c.operation_key = 'stage35cb-csv-a-upload-01' AS operation_matches,
       c.content_fingerprint = :file_sha AS file_matches,
       c.claim_token IS NULL AND c.lease_expires_at IS NULL
           AND c.last_error_code IS NULL AS import_clean,
       r.outcome = 'accepted' AND r.error_code IS NULL
           AND cardinality(r.error_fields) = 0 AS receipt_clean,
       i.external_id = 'stage35cb-csv-a-ticket-01' AS external_id_matches,
       i.idempotency_key = :expected_row_key AS row_key_matches,
       t.subject = 'Synthetic CSV pilot: export question'
           AND t.body = 'In a fictional demo workspace how can I export a sample report?'
           AND t.from_name = 'Synthetic Fixture'
           AND t.from_email = 'resolveiq-csv-pilot@example.com' AS fixture_matches,
       p.status = 'pending' AND p.attempt_count = 0
           AND p.claim_token IS NULL AND p.lease_expires_at IS NULL
           AND p.last_error_code IS NULL AS ticket_fresh_pending,
       NOT EXISTS (SELECT 1 FROM public.ticket_analyses a
                   WHERE a.ticket_id = t.id) AS no_analysis,
       i.received_at <= :cutoff AS receipt_in_cutoff,
       i.received_at
FROM public.csv_imports c
JOIN public.csv_import_rows r ON r.import_id = c.id AND r.row_number = 1
JOIN public.ticket_ingestion i ON i.ticket_id = r.ticket_id
JOIN public.tickets t ON t.id = i.ticket_id
JOIN public.ticket_processing p ON p.ticket_id = t.id
WHERE c.origin = 'stage35cb-csv-a' AND c.id = :import_id
  AND i.source = 'csv' AND i.origin = c.origin AND i.ticket_id = :ticket_id
"""
CATALOG = """
SELECT coalesce(to_regclass(:name) = to_regclass(:qualified), false) AS resolves_to_public,
       NOT row_security_active(to_regclass(:qualified)) AS full_visibility,
       ARRAY(SELECT col FROM unnest(CAST(:columns AS text[])) AS c(col)
             WHERE NOT has_column_privilege(CAST(to_regclass(:qualified) AS oid), col, 'SELECT')) AS missing
"""
origin = "stage35cb-csv-a"
fixture = (
    b"subject,body,from_name,from_email,external_id\n"
    b"Synthetic CSV pilot: export question,In a fictional demo workspace how can I export "
    b"a sample report?,Synthetic Fixture,resolveiq-csv-pilot@example.com,"
    b"stage35cb-csv-a-ticket-01\n"
)


async def verify_binding(target):
    # The worker verifies cluster, role, database and revision on every connection.
    engine = create_async_engine(target, poolclass=NullPool, hide_parameters=True,
        connect_args={"timeout": 5, "command_timeout": 8,
                      "server_settings": {"statement_timeout": "5s", "lock_timeout": "1s"}})
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SET TRANSACTION READ ONLY"))
            empty = await conn.scalar(text("""
                SELECT NOT EXISTS (SELECT 1 FROM public.csv_imports WHERE origin = :origin)
                   AND NOT EXISTS (SELECT 1 FROM public.ticket_ingestion WHERE source='csv' AND origin = :origin)
            """), {"origin": origin})
            require(empty is True)

        from app.csv_limits import CsvUploadLimits
        from app.intake_security import APIIntegration
        from repositories.ticket_repository import TicketRepository
        from services.automatic_processing_policy import AutomaticProcessingPolicy
        from services.csv_import_service import CsvImportService
        from services.csv_upload_service import CsvUploadService

        sessions = async_sessionmaker(engine, expire_on_commit=False)
        upload = CsvUploadService(CsvImportService(sessions, bounded_transactions=True), CsvUploadLimits())
        status, item = await upload.upload(APIIntegration(origin), fixture, "stage35cb-csv-a.csv",
                                           "stage35cb-csv-a-upload-01")
        require(status == 201 and item.status == "completed" and item.accepted == 1 and len(item.rows) == 1
                and item.rows[0].outcome == "accepted")
        import_id, ticket_id = item.import_id, item.rows[0].ticket_id
        statement = text(ACCEPTED).bindparams(bindparam("cutoff", type_=DateTime(timezone=True)))
        require(set(statement.compile(dialect=engine.dialect).params) ==
                {"cutoff", "expected_row_key", "file_sha", "import_id", "ticket_id"})
        async with sessions.begin() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            await session.execute(text("SET LOCAL TIME ZONE 'UTC'"))
            catalog = (await session.execute(text(CATALOG), {"name": "csv_import_rows",
                "qualified": "public.csv_import_rows", "columns": ["import_id","ticket_id","outcome"]})).mappings().one()
            require(catalog["resolves_to_public"] and catalog["full_visibility"] and not catalog["missing"])
            receipt = await session.scalar(text("""
                SELECT received_at FROM public.ticket_ingestion
                WHERE source='csv' AND origin=:origin AND ticket_id=:ticket_id
            """), {"origin": origin, "ticket_id": ticket_id})
            require(receipt is not None and receipt.utcoffset() is not None)
            for cutoff, included in ((receipt, True), (receipt - timedelta(microseconds=1), False)):
                flags = dict((await session.execute(statement, {
                    "cutoff": cutoff, "expected_row_key": f"csv-v1:{import_id}:1",
                    "file_sha": hashlib.sha256(fixture).hexdigest(),
                    "import_id": import_id, "ticket_id": ticket_id,
                })).mappings().one())
                require(flags.pop("received_at") == receipt and flags.pop("receipt_in_cutoff") is included
                        and all(v is True for v in flags.values()))
                policy = AutomaticProcessingPolicy(frozenset({("csv", origin)}), cutoff, max_admissions=2)
                candidates = await TicketRepository(session).discover_automatic_processing_ids(policy)
                require(candidates == ([ticket_id] if included else []))
    finally:
        await engine.dispose()
