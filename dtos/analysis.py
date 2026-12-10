"""Internal storage metadata; the public TriageOutput schema stays unchanged."""
from dataclasses import dataclass
from uuid import UUID

from dtos.llm import TriageOutput


@dataclass(frozen=True)
class ClassificationResult:
    output: TriageOutput
    model_identifier: str


@dataclass(frozen=True)
class AnalysisVersion:
    ticket_id: str
    analysis_token: UUID
    input_hash: str
    pipeline_version: str


def compact_output(value) -> TriageOutput:
    """Bound stored/cache tags without changing the classifier's public schema."""
    output = TriageOutput.model_validate(value)
    if len(output.tags) > 5 or any(not tag or len(tag) > 64 for tag in output.tags):
        raise ValueError("Classification tags exceed storage bounds")
    return output
