"""Server-side loopback GET client. No credential forwarding or result caching."""
import hashlib
import re
from urllib.parse import urlsplit, urlunsplit

import httpx
from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from dtos.csv_history import CsvHistoryQuery, CsvRowsQuery, CsvImportPage, CsvImportDetail, CsvImportRowPage


class CsvHistoryUISettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='RESOLVEIQ_CSV_UI_', frozen=True,
        extra='ignore', hide_input_in_errors=True)
    api_key: SecretStr | None = None
    api_base_url: str = 'http://127.0.0.1:8000'

    @field_validator('api_base_url')
    @classmethod
    def loopback(cls, value):
        try:
            url = urlsplit(value)
            if (url.scheme != 'http' or url.hostname not in {'localhost','127.0.0.1','::1'}
                    or url.username is not None or url.password is not None or url.query or url.fragment
                    or url.path not in {'','/'} or '\\' in value):
                raise ValueError()
            port = 8000 if url.port is None else url.port
            if not 1 <= port <= 65535:
                raise ValueError()
            host = '[::1]' if url.hostname == '::1' else '127.0.0.1'
            return urlunsplit(('http',f'{host}:{port}','','',''))
        except ValueError:
            raise ValueError('A loopback HTTP API target is required') from None

    @field_validator('api_key')
    @classmethod
    def valid_key(cls, value):
        if value is not None:
            key = value.get_secret_value()
            if not 32 <= len(key) <= 256 or any(not 33 <= ord(c) <= 126 for c in key):
                raise ValueError('Invalid development integration credential')
        return value


class CsvHistoryClientError(Exception):
    def __init__(self, code):
        self.code = code
        super().__init__(code)  # No response/request bodies or underlying exception.


class CsvHistoryClient:
    def __init__(self, settings: CsvHistoryUISettings, *, transport=None):
        if settings.api_key is None:
            raise CsvHistoryClientError('configuration')
        key = settings.api_key.get_secret_value()
        self.context = hashlib.sha256((settings.api_base_url+'\x00'+key).encode()).hexdigest()
        self.base = settings.api_base_url
        self.http = httpx.Client(headers={'X-API-Key':key, 'Accept-Encoding':'identity'},
            follow_redirects=False, trust_env=False, transport=transport,
            timeout=httpx.Timeout(10, connect=3, write=3, pool=3))

    def close(self):
        self.http.close()

    def _get(self, path, model, query=None):
        try:
            params = query.model_dump(mode='json', exclude_none=True) if query is not None else None
            with self.http.stream('GET', self.base+path, params=params) as response:
                if response.status_code != 200:
                    codes = {401:'authentication',403:'authentication',404:'not_found',422:'query',429:'busy',503:'unavailable'}
                    raise CsvHistoryClientError(codes.get(response.status_code,'protocol'))
                if response.headers.get('content-encoding','identity').lower() != 'identity':
                    raise CsvHistoryClientError('protocol')
                if response.headers.get('content-type','').split(';')[0].strip() != 'application/json':
                    raise CsvHistoryClientError('protocol')
                data = bytearray()
                for chunk in response.iter_raw(chunk_size=65_536):
                    if len(data)+len(chunk) > 524_288:
                        raise CsvHistoryClientError('response_limit')
                    data.extend(chunk)
                return model.model_validate_json(bytes(data))
        except CsvHistoryClientError:
            raise
        except Exception:
            raise CsvHistoryClientError('unavailable') from None

    @staticmethod
    def _id(import_id):
        if not isinstance(import_id,str) or not re.fullmatch(r'[0-9a-f]{32}',import_id):
            raise CsvHistoryClientError('query')
        return import_id

    def history(self, query: CsvHistoryQuery):
        return self._get('/intake/csv-imports', CsvImportPage, query)

    def detail(self, import_id):
        result = self._get('/intake/csv-imports/'+self._id(import_id), CsvImportDetail)
        if result.import_id != import_id:
            raise CsvHistoryClientError('protocol')
        return result

    def rows(self, import_id, query: CsvRowsQuery):
        result = self._get('/intake/csv-imports/'+self._id(import_id)+'/rows', CsvImportRowPage, query)
        if result.progress.import_id != import_id:
            raise CsvHistoryClientError('protocol')
        return result
