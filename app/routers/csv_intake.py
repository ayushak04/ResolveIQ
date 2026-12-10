"""Authentication-first multipart adapter. Only localhost/synthetic development."""
import asyncio
from functools import lru_cache

import anyio
from typing import Annotated
from fastapi import APIRouter, Depends, HTTPException, Request, Response, Query, Path
from pydantic import ValidationError
from python_multipart.exceptions import FormParserError
from python_multipart.multipart import parse_options_header
from starlette.datastructures import UploadFile
from starlette.formparsers import MultiPartParser, MultiPartException

from app.csv_limits import CsvUploadLimits, UploadAdmission
from app.intake_security import APIIntegration, get_api_integration
from app.routers.intake import IntakeRoute, get_idempotency_key
from db.session import SessionLocal
from dtos.csv_import import CsvImportRegistration
from dtos.csv_upload import CsvUploadResponse
from services.csv_import_service import CsvImportService
from services.csv_parser import CsvInputError
from services.csv_upload_service import CsvUploadService, CsvUploadFailure, complete_before_cancellation
from dtos.csv_history import CsvHistoryQuery, CsvRowsQuery, CsvImportPage, CsvImportDetail, CsvImportRowPage
from services.csv_history_cursor import InvalidCsvCursor
from services.csv_import_service import ImportNotFound


@lru_cache
def get_csv_limits():
    return CsvUploadLimits()


@lru_cache
def get_csv_admission():
    return UploadAdmission(get_csv_limits())


def get_csv_upload_service(limits=Depends(get_csv_limits)):
    return CsvUploadService(CsvImportService(SessionLocal, bounded_transactions=True), limits)


class CompleteMultipartParser(MultiPartParser):
    """Starlette 1.7.0 callback hook; python-multipart finalize() is not an EOF check.

    No boundary scanner or private parser-state access. The dependency versions are
    explicit because this narrow extension must be re-tested when they change.
    """
    complete = False

    def on_end(self):
        self.complete = True


async def receive_file(request, limits):
    try:
        if len(request.headers.getlist('content-type')) != 1:
            raise CsvInputError('csv_multipart_type', 415)
        media, params = parse_options_header(request.headers['content-type'])
        if media != b'multipart/form-data':
            raise CsvInputError('csv_multipart_type', 415)
        if request.headers.get('content-encoding', 'identity').lower() != 'identity':
            raise CsvInputError('csv_content_encoding', 415)
        boundary = params.get(b'boundary', b'')
        if not 1 <= len(boundary) <= 70 or any(not 32 <= b <= 126 for b in boundary):
            raise CsvInputError('csv_invalid_multipart', 400)
        lengths = request.headers.getlist('content-length')
        declared = None
        if lengths:
            if len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdigit() or len(lengths[0]) > 12:
                raise CsvInputError('csv_invalid_length', 400)
            declared = int(lengths[0])
            if declared > limits.envelope_bytes:
                raise CsvInputError('csv_envelope_limit', 413)
        body = bytearray()
        try:
            async with asyncio.timeout(limits.receive_seconds):
                async for chunk in request.stream():
                    if len(body) + len(chunk) > limits.envelope_bytes:
                        raise CsvInputError('csv_envelope_limit', 413)
                    body.extend(chunk)
        except TimeoutError:
            raise CsvInputError('csv_receive_timeout', 408) from None
        if declared is not None and declared != len(body):
            raise CsvInputError('csv_invalid_length', 400)

        task = asyncio.create_task(_parse_file(request, body, limits))
        return await complete_before_cancellation(task)
    except (FormParserError, ValueError, KeyError):
        raise CsvInputError('csv_invalid_multipart', 400) from None


async def _parse_file(request, body, limits):
    form = None
    try:
        async def stream():
            for start in range(0, len(body), 65_536):
                yield bytes(body[start:start+65_536])
            # Fail INSIDE Starlette.parse(), so its BaseException cleanup also
            # closes an unfinished file which was never added to FormData.
            if not parser.complete:
                raise MultiPartException('Incomplete multipart envelope')
        parser = CompleteMultipartParser(request.headers, stream(), max_files=1, max_fields=0)
        form = await parser.parse()
        parts = form.multi_items()
        if not parser.complete or len(parts) != 1 or parts[0][0] != 'file' or not isinstance(parts[0][1], UploadFile):
            raise CsvInputError('csv_invalid_multipart', 400)
        upload = parts[0][1]
        if len(upload.headers.getlist('content-disposition')) != 1 or len(upload.headers.getlist('content-type')) > 1:
            raise CsvInputError('csv_invalid_multipart', 400)
        data = await upload.read(limits.file_bytes + 1)
        if len(data) > limits.file_bytes:
            raise CsvInputError('csv_file_limit', 413)
        try:
            safe = CsvImportRegistration(operation_key='check', content_fingerprint='0'*64, filename=upload.filename or '')
        except ValidationError:
            raise CsvInputError('csv_invalid_filename') from None
        return data, safe.filename
    except (MultiPartException, FormParserError, ValueError, KeyError):
        raise CsvInputError('csv_invalid_multipart', 400) from None
    finally:
        if form is not None:
            with anyio.move_on_after(limits.cleanup_seconds, shield=True):
                await form.close()


router = APIRouter(prefix='/intake/csv-imports', tags=['CSV Intake'], route_class=IntakeRoute)


@router.post('', response_model=CsvUploadResponse, status_code=201,
    summary='Import CSV Support Requests',
    description='Local synthetic-data CSV v1 ingestion. No AI inference. Reuse key and exact file for recovery.',
    responses={200:{'model':CsvUploadResponse},400:{'description':'Malformed multipart'},
        401:{'description':'Invalid credentials'},404:{'description':'Owned import not found'},
        408:{'description':'Receive timeout if connected'},409:{'description':'Content or claim conflict'},
        413:{'description':'Resource ceiling'},415:{'description':'Unsupported media'},
        422:{'description':'Invalid CSV or retry header'},429:{'description':'Local admission limit'},
        503:{'description':'Unavailable; same-key retry may recover committed rows'}},
    openapi_extra={'requestBody':{'required':True,'content':{'multipart/form-data':{'schema':{
        'type':'object','required':['file'],'additionalProperties':False,
        'properties':{'file':{'type':'string','format':'binary'}}}}}}})
async def upload_csv(request: Request, response: Response,
    integration: APIIntegration = Depends(get_api_integration),
    retry_key: str = Depends(get_idempotency_key),
    limits: CsvUploadLimits = Depends(get_csv_limits),
    admission: UploadAdmission = Depends(get_csv_admission),
    service: CsvUploadService = Depends(get_csv_upload_service)):
    try:
        if any(not 33 <= ord(c) <= 126 for c in retry_key):
            raise CsvInputError('csv_invalid_retry_key')
        with admission.enter(integration.origin):
            data, filename = await receive_file(request, limits)
            status, result = await service.upload(integration, data, filename, retry_key,
                                                   disconnected=request.is_disconnected)
            response.status_code = status
            return result
    except CsvInputError as error:
        raise HTTPException(error.status, detail={'code':error.code},
            headers={'Retry-After':'60'} if error.status == 429 else None) from None
    except CsvUploadFailure as error:
        raise HTTPException(error.status, detail=error.detail) from None


def get_csv_read_service():
    return CsvImportService(SessionLocal, bounded_transactions=True)


CSV_READ_TIMEOUT = 10


def _check_query(request, allowed):
    keys = list(request.query_params.keys())
    if set(keys)-allowed or any(len(request.query_params.getlist(key)) != 1 for key in keys):
        raise HTTPException(422, detail={'code':'invalid_csv_query'})


async def check_history_query(request: Request, owner=Depends(get_api_integration)):
    _check_query(request, set(CsvHistoryQuery.model_fields))


async def check_rows_query(request: Request, owner=Depends(get_api_integration)):
    _check_query(request, set(CsvRowsQuery.model_fields))


async def check_detail_query(request: Request, owner=Depends(get_api_integration)):
    _check_query(request, set())


@router.get('', response_model=CsvImportPage, dependencies=[Depends(check_history_query)],
    summary='List Owned CSV Imports', responses={401:{},422:{},503:{}})
async def list_csv_imports(query: Annotated[CsvHistoryQuery, Query()],
    owner=Depends(get_api_integration), service: CsvImportService=Depends(get_csv_read_service)):
    try:
        async with asyncio.timeout(CSV_READ_TIMEOUT):
            return await service.list_owned(owner, query)
    except InvalidCsvCursor:
        raise HTTPException(422, detail={'code':'invalid_csv_cursor'}) from None


@router.get('/{import_id}', response_model=CsvImportDetail, dependencies=[Depends(check_detail_query)],
    summary='Read Owned CSV Import', responses={401:{},404:{},422:{},503:{}})
async def csv_import_detail(import_id: str=Path(pattern=r'^[0-9a-f]{32}$'),
    owner=Depends(get_api_integration), service: CsvImportService=Depends(get_csv_read_service)):
    try:
        async with asyncio.timeout(CSV_READ_TIMEOUT):
            return await service.read_detail(owner, import_id)
    except ImportNotFound:
        raise HTTPException(404, detail='Import not found.') from None


@router.get('/{import_id}/rows', response_model=CsvImportRowPage, dependencies=[Depends(check_rows_query)],
    summary='Read Owned CSV Row Results', responses={401:{},404:{},422:{},503:{}})
async def csv_import_rows(query: Annotated[CsvRowsQuery, Query()],
    import_id: str=Path(pattern=r'^[0-9a-f]{32}$'), owner=Depends(get_api_integration),
    service: CsvImportService=Depends(get_csv_read_service)):
    try:
        async with asyncio.timeout(CSV_READ_TIMEOUT):
            return await service.read_rows(owner, import_id, query)
    except ImportNotFound:
        raise HTTPException(404, detail='Import not found.') from None
