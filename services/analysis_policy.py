"""Stable fingerprints for reuse and cache validation; no model invocation."""
import hashlib
import json

from dtos.llm import TriageOutput
from services.triage_service import PRIMARY_MODEL, FALLBACK_MODEL, SYSTEM_PROMPT


def input_hash(ticket) -> str:
    return hashlib.sha256(json.dumps([ticket.subject, ticket.body], ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def pipeline_version() -> str:
    value = ["resolveiq-classification-v1", SYSTEM_PROMPT, TriageOutput.model_json_schema(), PRIMARY_MODEL, FALLBACK_MODEL, 0]
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def snapshot_hash(tickets, versions) -> str:
    value = [(ticket.id, str(versions[ticket.id].analysis_token) if ticket.id in versions else None) for ticket in tickets]
    return hashlib.sha256(json.dumps(sorted(value), separators=(",", ":")).encode()).hexdigest()
