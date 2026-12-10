"""Cache-aside reads, always anchored to committed PostgreSQL versions."""
import logging

from dtos.analysis import AnalysisVersion
from services.analysis_policy import input_hash, pipeline_version
from services.cache_policy import cache_call

logger = logging.getLogger(__name__)


class AnalysisReader:
    def __init__(self, repository, cache):
        self.repository = repository
        self.cache = cache

    async def versions(self, tickets):
        versions = await self.repository.get_versions([ticket.id for ticket in tickets])
        current = pipeline_version()
        return {ticket.id: versions[ticket.id] for ticket in tickets if ticket.id in versions
                and versions[ticket.id].input_hash == input_hash(ticket)
                and versions[ticket.id].pipeline_version == current}

    async def get_many(self, tickets, *, versions=None, use_cache=True):
        versions = await self.versions(tickets) if versions is None else versions
        outputs = {}
        cache_healthy = use_cache
        tickets_by_id = {ticket.id: ticket for ticket in tickets}
        if use_cache:
            try:
                outputs = await cache_call(self.cache.get_current_many(versions))
            except Exception as exc:
                cache_healthy = False
                logger.warning("Analysis cache unavailable (%s); using PostgreSQL", type(exc).__name__)
        missing = [ticket_id for ticket_id in versions if ticket_id not in outputs]
        records = await self.repository.get_many(missing) if missing else {}
        for ticket_id, record in records.items():
            # A concurrent reanalysis can commit between metadata/payload reads.
            # Use the committed row's own version, never an older cache token.
            if record.input_hash != input_hash(tickets_by_id[ticket_id]) or record.pipeline_version != pipeline_version():
                continue
            versions[ticket_id] = AnalysisVersion(ticket_id, record.analysis_token, record.input_hash, record.pipeline_version)
            try:
                output = record.output()
            except ValueError:
                logger.warning("Invalid durable classification omitted for request %s", ticket_id)
                continue
            outputs[ticket_id] = output
            if cache_healthy:
                try:
                    await cache_call(self.cache.set(ticket_id, output, version=versions[ticket_id]))
                except Exception as exc:
                    cache_healthy = False
                    logger.warning("Analysis cache write skipped (%s)", type(exc).__name__)
        return outputs
