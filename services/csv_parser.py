"""Pure, fixed CSV v1 interpretation. No settings, files, services or global CSV changes."""
import csv
from dataclasses import dataclass
import hashlib
import io
import json

from pydantic import ValidationError

from dtos.csv_import import CsvRowIdentity
from dtos.ingestion import TicketIntake

FIELDS = ('subject', 'body', 'from_name', 'from_email', 'occurred_at', 'external_id')
REQUIRED = FIELDS[:4]


class CsvInputError(Exception):
    def __init__(self, code, status=422):
        self.code, self.status = code, status
        super().__init__(code)  # Never retain customer input or parser messages.


@dataclass(frozen=True)
class ParsedRow:
    identity: CsvRowIdentity
    ticket: TicketIntake | None
    error_code: str | None = None
    error_fields: tuple[str, ...] = ()


def fingerprint(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _quote_preflight(text, limits):
    """Validate RFC-style quote placement and raw field/cell bounds before allocation.

    This does not split records. csv.reader remains the record parser. In particular,
    strict=True alone permits bare quotes in unquoted fields. Doubled quotes and
    newlines INSIDE quoted values are legitimate. No process-global setting changes.
    """
    state, size, cells, i = 'start', 0, 1, 0
    while i < len(text):
        char = text[i]
        if state == 'quoted':
            if char == '"':
                state = 'closed'
            else:
                size += 1
        elif state == 'closed' and char == '"':
            size += 1
            state = 'quoted'
        elif char in ',\r\n':
            if char == ',':
                cells += 1
                if cells > limits.max_cells:
                    raise CsvInputError('csv_cell_limit', 413)
            else:
                cells = 1
                if char == '\r' and i + 1 < len(text) and text[i+1] == '\n':
                    i += 1
            state, size = 'start', 0
        elif state == 'closed':
            raise CsvInputError('csv_invalid_quoting')
        elif char == '"':
            if state != 'start':
                raise CsvInputError('csv_invalid_quoting')
            state = 'quoted'
        else:
            state = 'unquoted'
            size += 1
        if size > limits.field_chars:
            raise CsvInputError('csv_field_limit', 413)
        i += 1
    if state == 'quoted':
        raise CsvInputError('csv_invalid_quoting')


def parse_csv(data: bytes, limits) -> tuple[ParsedRow, ...]:
    if len(data) > limits.file_bytes:
        raise CsvInputError('csv_file_limit', 413)
    try:
        text = data.decode('utf-8-sig', errors='strict')
    except UnicodeDecodeError:
        raise CsvInputError('csv_invalid_encoding') from None
    if '\x00' in text:
        raise CsvInputError('csv_nul')
    _quote_preflight(text, limits)
    # If another component lowered the global limit, fail closed, never mutate it.
    if csv.field_size_limit() < limits.field_chars:
        raise CsvInputError('csv_parser_configuration', 503)
    reader = csv.reader(io.StringIO(text, newline=''), delimiter=',', quotechar='"',
                        doublequote=True, skipinitialspace=False, strict=True)
    rows = []
    try:
        header = next(reader, [])
        header = [cell.strip().lower() for cell in header]
        if (not set(REQUIRED).issubset(header) or len(header) != len(set(header))
                or any(cell not in FIELDS for cell in header)):
            raise CsvInputError('csv_invalid_headers')
        for number, cells in enumerate(reader, 1):
            if number > limits.max_rows:
                raise CsvInputError('csv_row_limit', 413)
            if len(cells) != len(header):
                raw = {'v': 1, 'invalid_cells': cells, 'header': header}
                ticket, code, fields = None, 'invalid_row', ()
            else:
                values = dict(zip(header, cells))
                for name in FIELDS[4:]:
                    values[name] = values.get(name) or None
                    if isinstance(values[name], str) and not values[name].strip():
                        values[name] = None
                raw = {'v': 1, 'values': {name: values.get(name) for name in FIELDS}}
                ticket, code, fields = None, None, ()
                if values['occurred_at'] is not None and len(values['occurred_at']) > limits.timestamp_chars:
                    code, fields = 'invalid_value', ('occurred_at',)
                else:
                    try:
                        ticket = TicketIntake.model_validate(values)
                    except ValidationError as error:
                        fields = tuple(name for name in FIELDS if any(e['loc'][0] == name for e in error.errors()))
                        code = 'missing_required' if any(not values[name].strip() for name in REQUIRED) else 'invalid_value'
            digest = fingerprint(json.dumps(raw, sort_keys=True, ensure_ascii=False,
                                             separators=(',', ':')).encode('utf-8'))
            rows.append(ParsedRow(CsvRowIdentity(row_number=number, row_fingerprint=digest), ticket, code, fields))
    except csv.Error:
        raise CsvInputError('csv_invalid_structure') from None
    if not rows:
        raise CsvInputError('csv_no_data')
    return tuple(rows)
