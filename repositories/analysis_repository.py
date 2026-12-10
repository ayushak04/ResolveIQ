"""SQL persistence and atomic fenced claims; callers own short transactions."""
from datetime import timedelta

from sqlalchemy import select, update, or_, func
from sqlalchemy.dialects.postgresql import insert

from dtos.analysis import AnalysisVersion
from models.analysis import TicketAnalysis, TicketProcessing
from repositories.processing_eligibility import automatic_processing_predicates


class AnalysisRepository:
    def __init__(self, session):
        self.session = session

    async def get_versions(self, ticket_ids):
        versions = {}
        for start in range(0, len(ticket_ids), 500):
            rows = await self.session.execute(select(
                TicketAnalysis.ticket_id, TicketAnalysis.analysis_token,
                TicketAnalysis.input_hash, TicketAnalysis.pipeline_version,
            ).where(TicketAnalysis.ticket_id.in_(ticket_ids[start:start + 500])))
            versions.update({row.ticket_id: AnalysisVersion(*row) for row in rows})
        return versions

    async def get_many(self, ticket_ids):
        records = {}
        for start in range(0, len(ticket_ids), 500):
            result = await self.session.execute(select(TicketAnalysis).where(TicketAnalysis.ticket_id.in_(ticket_ids[start:start + 500])))
            records.update({row.ticket_id: row for row in result.scalars()})
        return records

    async def ensure_pending(self, ticket_id):
        await self.session.execute(insert(TicketProcessing).values(ticket_id=ticket_id).on_conflict_do_nothing(index_elements=["ticket_id"]))

    async def lock_processing(self, ticket_id):
        await self.session.execute(select(TicketProcessing.ticket_id)
            .where(TicketProcessing.ticket_id == ticket_id).with_for_update())

    async def remaining_lease(self, ticket_id, token):
        """Sample the committed owner's remaining interval using PostgreSQL's clock."""
        return await self.session.scalar(select(TicketProcessing.lease_expires_at - func.clock_timestamp())
            .where(TicketProcessing.ticket_id == ticket_id, TicketProcessing.status == "processing",
                   TicketProcessing.claim_token == token))

    async def claim(self, ticket_id, token, lease_seconds, *, automatic_policy=None):
        """Atomically fence a claim, optionally enforcing controller policy.

        Ordinary/manual callers retain the existing broad reanalysis semantics.
        An automatic caller supplies a validated policy, which is rechecked in
        this UPDATE rather than trusting a potentially stale candidate list.
        """
        # Acquire the row in a separate statement: UPDATE expressions can be
        # evaluated before a lock wait. The lease starts only after this returns.
        await self.lock_processing(ticket_id)
        predicates = (automatic_processing_predicates(automatic_policy) if automatic_policy is not None
                      else (or_(TicketProcessing.status != "processing",
                                TicketProcessing.lease_expires_at <= func.clock_timestamp()),))
        statement = update(TicketProcessing).where(TicketProcessing.ticket_id == ticket_id, *predicates).values(
            status="processing", attempt_count=TicketProcessing.attempt_count + 1,
            started_at=func.clock_timestamp(), updated_at=func.clock_timestamp(), finished_at=None,
            claim_token=token, lease_expires_at=func.clock_timestamp() + timedelta(seconds=lease_seconds), last_error_code=None,
        ).returning(TicketProcessing.ticket_id)
        return (await self.session.execute(statement)).scalar_one_or_none() is not None

    async def complete(self, ticket_id, token, output, model_identifier, fingerprint, version):
        await self.lock_processing(ticket_id)
        claim = await self.session.execute(update(TicketProcessing).where(
            TicketProcessing.ticket_id == ticket_id, TicketProcessing.status == "processing",
            TicketProcessing.claim_token == token, TicketProcessing.lease_expires_at > func.clock_timestamp(),
        ).values(status="completed", claim_token=None, lease_expires_at=None,
                 updated_at=func.now(), finished_at=func.now(), last_error_code=None).returning(TicketProcessing.ticket_id))
        if claim.scalar_one_or_none() is None:
            return False
        values = dict(ticket_id=ticket_id, **output.model_dump(), model_identifier=model_identifier,
                      input_hash=fingerprint, pipeline_version=version, analysis_token=token, analyzed_at=func.now())
        await self.session.execute(insert(TicketAnalysis).values(**values).on_conflict_do_update(
            index_elements=["ticket_id"], set_={key: value for key, value in values.items() if key != "ticket_id"}))
        return True

    async def fail(self, ticket_id, token, code):
        await self.lock_processing(ticket_id)
        result = await self.session.execute(update(TicketProcessing).where(
            TicketProcessing.ticket_id == ticket_id, TicketProcessing.claim_token == token,
            TicketProcessing.status == "processing", TicketProcessing.lease_expires_at > func.clock_timestamp(),
        ).values(status="failed", claim_token=None, lease_expires_at=None,
                 updated_at=func.now(), finished_at=func.now(), last_error_code=code)
                 .returning(TicketProcessing.ticket_id))
        return result.scalar_one_or_none() is not None
