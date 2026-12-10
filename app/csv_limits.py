"""Validated local MVP limits. Environment overrides may LOWER hard ceilings."""
from collections import deque
from contextlib import contextmanager
import threading
import time

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from services.csv_parser import CsvInputError


class CsvUploadLimits(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='RESOLVEIQ_CSV_', frozen=True, extra='ignore')
    file_bytes: int = Field(default=2_097_152, ge=1, le=2_097_152)
    envelope_bytes: int = Field(default=2_359_296, ge=1, le=2_359_296)
    max_rows: int = Field(default=500, ge=1, le=500)
    max_cells: int = Field(default=32, ge=6, le=32)
    field_chars: int = Field(default=50_000, ge=1, le=50_000)
    timestamp_chars: int = Field(default=64, ge=1, le=64)
    active_uploads: int = Field(default=2, ge=1, le=2)
    attempts_per_minute: int = Field(default=10, ge=1, le=10)
    receive_seconds: float = Field(default=15, gt=0, le=15)
    work_seconds: float = Field(default=120, gt=0, le=120)
    operation_seconds: float = Field(default=10, gt=0, le=10)
    cleanup_seconds: float = Field(default=5, gt=0, le=5)
    renewal_seconds: float = Field(default=15, gt=0, le=15)

    @model_validator(mode='after')
    def envelope_covers_file(self):
        if self.envelope_bytes < self.file_bytes:
            raise ValueError('Envelope ceiling must cover file ceiling')
        return self


class UploadAdmission:
    """Single-process only. No queue, Redis or distributed quota claims."""
    def __init__(self, limits, *, clock=time.monotonic):
        self.limits, self.clock = limits, clock
        self.entries, self.active = {}, 0
        self.lock = threading.Lock()

    @contextmanager
    def enter(self, origin):
        with self.lock:
            now = self.clock()
            for key, (busy, times) in list(self.entries.items()):
                while times and times[0] <= now - 60:
                    times.popleft()
                if not busy and not times:
                    del self.entries[key]
            if origin not in self.entries:
                if len(self.entries) >= 32:
                    raise CsvInputError('csv_admission_limit', 429)
                self.entries[origin] = [False, deque()]
            entry = self.entries[origin]
            if entry[0] or self.active >= self.limits.active_uploads or len(entry[1]) >= self.limits.attempts_per_minute:
                raise CsvInputError('csv_admission_limit', 429)
            entry[0] = True
            entry[1].append(now)
            self.active += 1
        try:
            yield
        finally:
            with self.lock:
                entry[0] = False
                self.active -= 1
