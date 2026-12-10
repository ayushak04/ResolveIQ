"""Bounded keyset positions bound to owner/filter context, never authorization."""
import base64
import hashlib
import json

from typing import Annotated
from pydantic import Field, StrictInt, ValidationError
from dtos.csv_history import ReadModel, UtcTime, ImportId


class InvalidCsvCursor(ValueError):
    pass


class Cursor(ReadModel):
    version: Annotated[StrictInt, Field(ge=1, le=1)]
    context: str = Field(pattern=r'^[0-9a-f]{64}$')
    created_at: UtcTime
    import_id: ImportId


def context_hash(origin, query):
    data = [origin, query.model_dump(mode='json', exclude={'cursor'})]
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def encode_cursor(origin, query, record):
    value = Cursor(version=1, context=context_hash(origin, query),
                   created_at=record.created_at, import_id=record.id)
    return base64.urlsafe_b64encode(value.model_dump_json().encode()).decode().rstrip('=')


def decode_cursor(origin, query):
    if query.cursor is None:
        return None
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError('Duplicate cursor field')
            result[key] = value
        return result
    try:
        raw = base64.b64decode(query.cursor+'='*(-len(query.cursor) % 4), altchars=b'-_', validate=True)
        if len(raw) > 768:
            raise ValueError('Cursor too large')
        value = Cursor.model_validate(json.loads(raw, object_pairs_hook=unique))
        if value.context != context_hash(origin, query):
            raise ValueError('Cursor context changed')
        return value
    except (ValueError, ValidationError, UnicodeError, RecursionError):
        raise InvalidCsvCursor('Invalid CSV cursor') from None
