import json
from unittest.mock import AsyncMock
from uuid import uuid5, NAMESPACE_URL

from dtos.analysis import AnalysisVersion
from dtos.llm import TriageOutput
from models.analysis import TicketAnalysis
from repositories.triage_cache_repository import _key
from services.analysis_policy import input_hash, pipeline_version


class MemoryAnalysisRepository:
    def __init__(self, tickets, outputs):
        self.records = {}
        for ticket in tickets:
            output = outputs.get(ticket.id)
            if not isinstance(output, TriageOutput):
                continue
            self.records[ticket.id] = TicketAnalysis(ticket_id=ticket.id, **output.model_dump(),
                model_identifier="offline-model", input_hash=input_hash(ticket), pipeline_version=pipeline_version(),
                analysis_token=uuid5(NAMESPACE_URL, ticket.id + output.model_dump_json()))
        self.versions = {key: AnalysisVersion(key, row.analysis_token, row.input_hash, row.pipeline_version) for key, row in self.records.items()}
        self.get_versions = AsyncMock(side_effect=lambda ids: {key: self.versions[key] for key in ids if key in self.versions})
        self.get_many = AsyncMock(side_effect=lambda ids: {key: self.records[key] for key in ids if key in self.records})


class MemoryRedis:
    def __init__(self, outputs=None, versions=None):
        self.values = {}
        self.ttls = {}
        self.unavailable = False
        versions = versions or {}
        for key, value in (outputs or {}).items():
            data = value.model_dump() if isinstance(value, TriageOutput) else value
            if isinstance(data, dict) and key in versions:
                version = versions[key]
                data.update(_analysis_token=str(version.analysis_token), _input_hash=version.input_hash, _pipeline_version=version.pipeline_version)
            self.values[_key(key)] = json.dumps(data) if isinstance(data, dict) else data
        self.mget = AsyncMock(side_effect=self._mget)
        self.get = AsyncMock(side_effect=self._get)
        self.set = AsyncMock(side_effect=self._set)
        self.delete = AsyncMock(side_effect=self._delete)

    def _available(self):
        if self.unavailable:
            raise ConnectionError("Offline Redis unavailable")

    async def _mget(self, *keys):
        self._available()
        return [self.values.get(key) for key in keys]

    async def _get(self, key):
        self._available()
        return self.values.get(key)

    async def _set(self, key, value, ex=None):
        self._available()
        self.values[key] = value
        self.ttls[key] = ex

    async def _delete(self, key):
        self._available()
        self.values.pop(key, None)
