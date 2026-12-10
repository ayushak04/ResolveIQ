"""Bounded upload orchestration. CSV persistence remains in CsvImportService."""
import asyncio
from dataclasses import asdict
import logging
import time

import anyio
from starlette.requests import ClientDisconnect

from dtos.csv_import import CsvImportRegistration, CsvRowProblem
from dtos.csv_upload import CsvUploadResponse, CsvUploadRow
from services.csv_import_service import (TERMINAL, ImportConflict, ImportBusy,
                                        ImportClaimLost, ImportNotFound)
from services.csv_parser import CsvInputError, parse_csv, fingerprint
from services.ingestion_service import ExternalIdConflict, IdempotencyConflict

logger = logging.getLogger(__name__)


class CsvUploadFailure(Exception):
    def __init__(self, status, code, *, import_id=None, progress=None):
        self.status = status
        self.detail = {'code': code, 'progress_available': progress is not None}
        if import_id is not None:
            self.detail['import_id'] = import_id
        if progress is not None:
            self.detail['progress'] = progress.model_dump(mode='json')
        super().__init__(code)


class WorkBudgetExpired(Exception):
    pass


async def complete_before_cancellation(task):
    """Do not release a resource slot while bounded thread/file work still runs.

    AnyIO's non-abandoning mode handles CancelScope cancellation, but direct
    asyncio.Task.cancel() must also wait. Shield only bounded parsing/file work,
    never ingestion transactions. Retrieve exceptions even when caller cancelled.
    """
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not task.cancelled():
            task.exception()
        raise


class CsvUploadService:
    def __init__(self, imports, limits, *, clock=time.monotonic):
        self.imports, self.limits, self.clock = imports, limits, clock

    async def _call(self, method, *args, **kwargs):
        async with asyncio.timeout(self.limits.operation_seconds):
            return await method(*args, **kwargs)

    async def _response(self, owner, import_id, replayed, resumed):
        view, rows = await self._call(self.imports.snapshot, owner, import_id, limit=self.limits.max_rows)
        values = {name: getattr(view, name) for name in (
            'import_id', 'filename', 'status', 'total_rows', 'accepted', 'rejected', 'failed', 'unfinished')}
        return CsvUploadResponse(**values, replayed=replayed, resumed=resumed,
            rows=[CsvUploadRow(**{key: value for key, value in asdict(row).items()
                                 if key not in {'import_id', 'replayed'}}) for row in rows])

    async def _cleanup(self, owner, claim, code):
        if claim is not None:
            # Cancellation may prevent cleanup. Lease expiry remains the recovery
            # boundary; never shield the whole upload or resurrect expired tokens.
            with anyio.move_on_after(self.limits.cleanup_seconds, shield=True):
                try:
                    await self.imports.fail(owner, claim, code)
                except Exception:
                    pass

    async def upload(self, owner, data, filename, key, *, disconnected=None):
        import_id, claim, replayed, resumed = None, None, False, False
        current = None
        try:
            registration = CsvImportRegistration(operation_key=key,
                content_fingerprint=fingerprint(data), filename=filename)
            resolved = await self._call(self.imports.resolve_operation, owner, registration)
            if resolved is not None:
                import_id, replayed = resolved.record.import_id, True
                if resolved.record.status in TERMINAL:
                    return 200, await self._response(owner, import_id, True, False)
            # Non-abandoning: request admission remains held until the parser exits.
            parser_task = asyncio.create_task(anyio.to_thread.run_sync(
                parse_csv, data, self.limits, abandon_on_cancel=False))
            parsed = await complete_before_cancellation(parser_task)
            result = await self._call(self.imports.register, owner, registration)
            import_id, replayed = result.record.import_id, result.replayed
            if result.record.status in TERMINAL:
                return 200, await self._response(owner, import_id, True, False)
            try:
                claim = await self._call(self.imports.claim, owner, import_id)
            except ImportConflict:
                latest = await self._call(self.imports.get_owned, owner, import_id)
                if latest.status in TERMINAL:
                    return 200, await self._response(owner, import_id, True, False)
                raise
            resumed = replayed
            started = renewed = self.clock()
            await self._call(self.imports.set_total_rows, owner, claim, len(parsed))
            known = await self._call(self.imports.resolved_rows, owner, import_id, limit=self.limits.max_rows)
            for current in parsed:
                if self.clock() - started >= self.limits.work_seconds:
                    raise WorkBudgetExpired()
                if disconnected is not None and await disconnected():
                    raise ClientDisconnect()
                if self.clock() - renewed >= self.limits.renewal_seconds:
                    claim = await self._call(self.imports.renew, owner, claim)
                    renewed = self.clock()
                stored = known.get(current.identity.row_number)
                if stored is not None:
                    if stored[0] != current.identity.row_fingerprint:
                        raise ImportConflict('Row interpretation changed')
                    if stored[1] in {'accepted', 'rejected'}:
                        current = None
                        continue
                identity = current.identity.model_dump()
                if current.ticket is not None:
                    try:
                        await self._call(self.imports.record_ticket, owner, claim, current.identity, current.ticket)
                    except ExternalIdConflict:
                        await self._call(self.imports.record_problem, owner, claim,
                            CsvRowProblem(**identity, outcome='rejected', error_code='external_id_conflict',
                                          error_fields=('external_id',)))
                else:
                    await self._call(self.imports.record_problem, owner, claim,
                        CsvRowProblem(**identity, outcome='rejected', error_code=current.error_code,
                                      error_fields=current.error_fields))
                current = None  # An acknowledged commit must never be marked failed.
            if self.clock() - started >= self.limits.work_seconds:
                raise WorkBudgetExpired()
            await self._call(self.imports.finalize, owner, claim)
            return (200 if replayed else 201), await self._response(owner, import_id, replayed, resumed)
        except CsvInputError:
            raise
        except ImportBusy:
            raise CsvUploadFailure(409, 'import_busy', import_id=import_id) from None
        except ImportClaimLost:
            raise CsvUploadFailure(409, 'import_claim_lost', import_id=import_id) from None
        except (ImportConflict, IdempotencyConflict):
            # Do not mark a competing claimant's import failed.
            raise CsvUploadFailure(409, 'import_content_conflict', import_id=import_id) from None
        except ImportNotFound:
            raise CsvUploadFailure(404, 'import_not_found') from None
        except (asyncio.CancelledError, ClientDisconnect):
            await self._cleanup(owner, claim, 'interrupted')
            raise
        except Exception as error:
            interrupted = isinstance(error, WorkBudgetExpired)
            logger.warning('CSV upload unavailable (%s)', type(error).__name__)
            # A commit may have succeeded before its acknowledgment was lost. A
            # terminal accepted receipt cannot be overwritten by this best effort.
            if current is not None and claim is not None and not interrupted:
                with anyio.move_on_after(self.limits.cleanup_seconds, shield=True):
                    try:
                        await self.imports.record_problem(owner, claim,
                            CsvRowProblem(**current.identity.model_dump(), outcome='failed', error_code='storage_failed'))
                    except Exception:
                        pass
            await self._cleanup(owner, claim, 'interrupted' if interrupted else 'storage_failed')
            progress = None
            if import_id is not None:
                try:
                    progress = await self._response(owner, import_id, replayed, resumed)
                except Exception:
                    pass
            raise CsvUploadFailure(503, 'csv_work_budget' if interrupted else 'csv_storage_unavailable',
                                   import_id=import_id, progress=progress) from None
