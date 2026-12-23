"""SQL predicates shared by pending-ID discovery and atomic automatic claims."""
from sqlalchemy import and_, exists, func, or_, select

from models.analysis import TicketAnalysis, TicketProcessing
from models.csv_import import CsvImport, CsvImportRow
from models.ingestion import TicketIngestion


def automatic_processing_predicates(policy):
    """Return predicates that use only trusted durable provenance/state.

    The predicates are intentionally usable in both a selection query and the
    UPDATE used for a claim.  Selection is advisory; the UPDATE re-evaluates
    every predicate atomically at claim time.
    """
    scopes = [and_(TicketIngestion.source == source, TicketIngestion.origin == origin)
              for source, origin in sorted(policy.scopes)]
    trusted_ingestion = select(TicketIngestion.ticket_id).where(
        TicketIngestion.ticket_id == TicketProcessing.ticket_id,
        or_(*scopes),
        TicketIngestion.received_at <= policy.received_before,
    )
    # Keep REST-only queries independent of CSV table permissions.
    if any(source == "csv" for source, _ in policy.scopes):
        # The accepted row is durable independently of import finalization.
        accepted_receipt = exists(select(CsvImportRow.ticket_id)
            .join(CsvImport, CsvImport.id == CsvImportRow.import_id)
            .where(CsvImportRow.ticket_id == TicketIngestion.ticket_id,
                   CsvImportRow.outcome == "accepted", CsvImport.origin == TicketIngestion.origin))
        trusted_ingestion = trusted_ingestion.where(
            or_(TicketIngestion.source != "csv", accepted_receipt))
    no_completed_analysis = ~exists(select(TicketAnalysis.ticket_id).where(
        TicketAnalysis.ticket_id == TicketProcessing.ticket_id,
    ))
    claimable_state = or_(
        TicketProcessing.status == "pending",
        and_(TicketProcessing.status == "processing",
             TicketProcessing.lease_expires_at <= func.clock_timestamp()),
    )
    return (
        exists(trusted_ingestion),
        no_completed_analysis,
        claimable_state,
        TicketProcessing.attempt_count < policy.max_attempts,
    )
