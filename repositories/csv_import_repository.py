"""Owner-scoped SQL operations; CsvImportService owns transactions and locks."""
from sqlalchemy import and_, func, select, tuple_

from models.csv_import import CsvImport, CsvImportRow
from models.ingestion import TicketIngestion
from models.ticket import Ticket
from models.analysis import TicketProcessing, TicketAnalysis


class CsvImportRepository:
    def __init__(self, session):
        self.session = session

    async def owned(self, import_id, origin, *, lock=False):
        query = select(CsvImport).where(CsvImport.id == import_id, CsvImport.origin == origin)
        return await self.session.scalar(query.with_for_update() if lock else query)

    async def by_operation(self, origin, operation_key):
        return await self.session.scalar(select(CsvImport).where(
            CsvImport.origin == origin, CsvImport.operation_key == operation_key))

    async def row(self, import_id, origin, row_number):
        return await self.session.scalar(select(CsvImportRow).join(CsvImport).where(
            CsvImport.id == import_id, CsvImport.origin == origin,
            CsvImportRow.row_number == row_number))

    async def counts(self, import_id, origin):
        row = (await self.session.execute(select(
            func.count().filter(CsvImportRow.outcome == "accepted"),
            func.count().filter(CsvImportRow.outcome == "rejected"),
            func.count().filter(CsvImportRow.outcome == "failed"),
            func.coalesce(func.max(CsvImportRow.row_number), 0),
        ).select_from(CsvImportRow).join(CsvImport).where(
            CsvImport.id == import_id, CsvImport.origin == origin))).one()
        return tuple(row)

    async def rows(self, import_id, origin, limit):
        return list((await self.session.scalars(select(CsvImportRow).join(CsvImport).where(
            CsvImport.id == import_id, CsvImport.origin == origin
        ).order_by(CsvImportRow.row_number).limit(limit))).all())

    async def history(self, origin, query, cursor):
        statement = select(CsvImport).where(CsvImport.origin == origin)
        if query.status is not None:
            statement = statement.where(CsvImport.status == query.status)
        if query.created_from is not None:
            statement = statement.where(CsvImport.created_at >= query.created_from)
        if query.created_to is not None:
            statement = statement.where(CsvImport.created_at < query.created_to)
        position = tuple_(CsvImport.created_at, CsvImport.id)
        if cursor is not None:
            boundary = (cursor.created_at, cursor.import_id)
            statement = statement.where(position < boundary if query.direction == 'desc' else position > boundary)
        order = (CsvImport.created_at.desc(), CsvImport.id.desc()) if query.direction == 'desc' else (CsvImport.created_at, CsvImport.id)
        return list((await self.session.scalars(statement.order_by(*order).limit(query.limit+1))).all())

    async def page_counts(self, origin, import_ids):
        if not import_ids:
            return {}
        result = await self.session.execute(select(CsvImportRow.import_id,
            func.count().filter(CsvImportRow.outcome == 'accepted'),
            func.count().filter(CsvImportRow.outcome == 'rejected'),
            func.count().filter(CsvImportRow.outcome == 'failed'), func.max(CsvImportRow.row_number)
        ).join(CsvImport).where(CsvImport.origin == origin,
            CsvImportRow.import_id.in_(import_ids)).group_by(CsvImportRow.import_id))
        return {row[0]: tuple(row[1:]) for row in result}

    async def row_page(self, import_id, origin, query):
        # Foreign associations never join ticket content or processing/analysis.
        statement = select(CsvImportRow, TicketIngestion, Ticket, TicketProcessing, TicketAnalysis).join(
            CsvImport, CsvImport.id == CsvImportRow.import_id).outerjoin(TicketIngestion, and_(
                TicketIngestion.ticket_id == CsvImportRow.ticket_id,
                TicketIngestion.source == 'csv', TicketIngestion.origin == origin)).outerjoin(
            Ticket, Ticket.id == TicketIngestion.ticket_id).outerjoin(
            TicketProcessing, TicketProcessing.ticket_id == TicketIngestion.ticket_id).outerjoin(
            TicketAnalysis, TicketAnalysis.ticket_id == TicketIngestion.ticket_id).where(
                CsvImport.id == import_id, CsvImport.origin == origin,
                CsvImportRow.row_number > query.after_row)
        if query.outcome is not None:
            statement = statement.where(CsvImportRow.outcome == query.outcome)
        return list((await self.session.execute(statement.order_by(
            CsvImportRow.row_number).limit(query.limit+1))).all())
