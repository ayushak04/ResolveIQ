"""Scoped ingestion lookups; the service owns transactions and commits."""
from sqlalchemy import select

from models.ingestion import TicketIngestion
from models.ticket import Ticket
from models.analysis import TicketProcessing


class IngestionRepository:
    def __init__(self, session):
        self.session = session

    async def by_key(self, source, origin, key):
        return await self.session.scalar(select(TicketIngestion).where(
            TicketIngestion.source == source, TicketIngestion.origin == origin,
            TicketIngestion.idempotency_key == key,
        ))

    async def by_external_id(self, source, origin, external_id):
        return await self.session.scalar(select(TicketIngestion).where(
            TicketIngestion.source == source, TicketIngestion.origin == origin,
            TicketIngestion.external_id == external_id,
        ))

    async def owned_api_ticket(self, ticket_id, origin):
        """Authorize in SQL before reading analysis/cache or exposing existence."""
        result = await self.session.execute(select(TicketIngestion, Ticket, TicketProcessing)
            .join(Ticket, Ticket.id == TicketIngestion.ticket_id)
            .outerjoin(TicketProcessing, TicketProcessing.ticket_id == Ticket.id)
            .where(TicketIngestion.ticket_id == ticket_id,
                TicketIngestion.source == "api", TicketIngestion.origin == origin))
        return result.one_or_none()
