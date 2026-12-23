"""Input boundaries shared by the parent and the isolated Python process."""
import ast
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import tempfile

ROOT = Path(__file__).resolve().parents[2]
PIN = "RESOLVEIQ_TEST_POSTGRES_IMAGE_ID"
BASELINE = {
    "tests.test_postgres_pending_processing_controller": 14,
    "tests.test_postgres_csv_upload": 15,
    "tests.test_postgres_csv_history": 16,
    "tests.test_postgres_intake_api": 16,
}
SUPPLEMENT = "tests.disposable_postgres_supplement"
SUPPLEMENT_IDS = {SUPPLEMENT + ".SupplementalTests.test_" + name for name in (
    "same_origin_api_and_receipt_free_csv", "api_only_without_csv_privileges",
    "utc_overflow_neighbours_durable_pending_and_replay", "tied_timestamptz_across_pages_on_static_data",
)}
# Deliberately enumerate files, including uncommitted verification code. Never
# traverse the checkout for matches or copy a directory of fixtures wholesale.
FILES = frozenset("""
alembic.ini
app/__init__.py
app/csv_access_log.py
app/csv_limits.py
app/dependencies.py
app/intake_security.py
app/main.py
app/routers/__init__.py
app/routers/csv_intake.py
app/routers/health.py
app/routers/intake.py
app/routers/overview.py
app/routers/tickets.py
db/__init__.py
db/redis_client.py
db/session.py
dtos/__init__.py
dtos/analysis.py
dtos/csv_history.py
dtos/csv_import.py
dtos/csv_upload.py
dtos/ingestion.py
dtos/intake_api.py
dtos/llm.py
dtos/request.py
dtos/response.py
dtos/timestamps.py
migrations/env.py
migrations/script.py.mako
migrations/versions/0001_existing_tickets.py
migrations/versions/0002_durable_analysis.py
migrations/versions/0003_ticket_ingestion.py
migrations/versions/0004_csv_import_foundation.py
models/__init__.py
models/analysis.py
models/csv_import.py
models/ingestion.py
models/ticket.py
repositories/__init__.py
repositories/analysis_repository.py
repositories/csv_import_repository.py
repositories/ingestion_repository.py
repositories/processing_eligibility.py
repositories/ticket_repository.py
repositories/triage_cache_repository.py
scripts/__init__.py
scripts/disposable/__init__.py
scripts/disposable/acceptance.py
scripts/disposable/baseline.txt
scripts/disposable/isolation.py
scripts/disposable/worker.py
scripts/run_isolated_tests.py
scripts/triage_all.py
services/__init__.py
services/analysis_policy.py
services/analysis_reader.py
services/automatic_processing_policy.py
services/cache_policy.py
services/controller_provider_logging.py
services/csv_history_cursor.py
services/csv_import_service.py
services/csv_parser.py
services/csv_upload_service.py
services/ingestion_service.py
services/overview_service.py
services/pending_processing_controller.py
services/processing_service.py
services/provider_retry.py
services/triage_service.py
tests/__init__.py
tests/disposable_postgres_supplement.py
tests/fixtures/legacy_openapi.json
tests/helpers.py
tests/test_analysis.py
tests/test_csv_import.py
tests/test_csv_upload.py
tests/test_ingestion.py
tests/test_intake_api.py
tests/test_postgres_analysis.py
tests/test_postgres_csv_history.py
tests/test_postgres_csv_import.py
tests/test_postgres_csv_upload.py
tests/test_postgres_intake_api.py
tests/test_postgres_pending_processing_controller.py
""".split())
DIRECTORIES = {str(p.as_posix()) for name in FILES for p in Path(name).parents if p != Path(".")}
SYSTEM_KEYS = {"SYSTEMROOT", "WINDIR", "SYSTEMDRIVE", "COMSPEC", "PATHEXT", "NUMBER_OF_PROCESSORS",
               "PROCESSOR_ARCHITECTURE"}
HOME_KEYS = {"HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "TEMP", "TMP", "TMPDIR"}


def require(condition):
    if not condition:
        raise RuntimeError("Disposable verification invariant failed")


def image_pin(env):
    # Inspect key names only. Never parse ambient connection strings or secrets.
    for key in env:
        require(not key.upper().startswith(("DOCKER_", "PG", "POSTGRES_", "DATABASE_URL",
                                            "RESOLVEIQ_TEST_DATABASE", "RESOLVEIQ_WORKING_DATABASE")))
    pin = env.get(PIN, "")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", pin))
    return pin


def clean_env(home, env):
    result = {k: env[k] for k in SYSTEM_KEYS if k in env}
    result.update({k: str(home) for k in HOME_KEYS})
    result.update(PYTHON_DOTENV_DISABLED="1", LC_ALL="C")
    return result


def regular(path, *, directory=False):
    info = path.lstat()
    require(not (getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT))
    require(stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode) and info.st_nlink == 1)
    return info.st_dev, info.st_ino


def fingerprint(root, *, exact):
    regular(root, directory=True)
    for folder in sorted(DIRECTORIES):
        regular(root / folder, directory=True)
    if exact:
        for folder in (".", *sorted(DIRECTORIES)):
            for item in (root / folder).iterdir():
                require(item.relative_to(root).as_posix() in FILES | DIRECTORIES)
    digest = hashlib.sha256()
    for name in sorted(FILES):
        path = root / name
        regular(path)
        digest.update(name.encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def identities(root, module):
    path = root / (module.replace(".", "/") + ".py")
    result = []
    for cls in ast.parse(path.read_bytes()).body:
        if isinstance(cls, ast.ClassDef):
            result.extend(f"{module}.{cls.name}.{fn.name}" for fn in cls.body
                          if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef))
                          and fn.name.startswith("test_"))
    require(len(result) == len(set(result)) > 0)
    return result


def baseline_ids(root):
    approved = (root / "scripts/disposable/baseline.txt").read_text(encoding="utf8").splitlines()
    require(len(approved) == len(set(approved)) == 61)
    require(Counter(key.rsplit(".", 2)[0] for key in approved) == BASELINE)
    actual = [key for module in BASELINE for key in identities(root, module)]
    require(Counter(actual) == Counter(approved))
    return approved


def check_sources(root):
    # Never auto-include new files. A new backend module needs an explicit decision.
    excluded = {"services/csv_history_client.py", "services/dashboard_service.py"}
    for folder in DIRECTORIES:
        if folder.split("/")[0] in {"scripts", "tests"}:
            continue
        for item in (root / folder).iterdir():
            name = item.relative_to(root).as_posix()
            if item.suffix == ".py":
                require(name in FILES or name in excluded)
            elif item.name != "__pycache__" and item.is_dir() and not item.name.startswith("."):
                require(name in DIRECTORIES)
    baseline_ids(root)
    require(set(identities(root, SUPPLEMENT)) == SUPPLEMENT_IDS)


class Scratch:
    """Keep the manifest outside the source copy until all cleanup succeeds."""

    def __init__(self, token):
        require(re.fullmatch("[0-9a-f]{32}", token))
        self.token = token
        parent = Path(tempfile.gettempdir()).resolve(strict=True)
        self.path = Path(tempfile.mkdtemp(prefix=f"resolveiq-{token}-", dir=parent))
        self.source = self.path / "src"
        self.home = self.path / "home"
        self.manifest = self.path / "manifest.json"
        self.identity = None
        self.children = {}

    def owned(self):
        require(self.identity and self.path.resolve(strict=True) == self.path and self.identity[1])
        require(regular(self.path, directory=True) == self.identity)
        regular(self.manifest)
        marker = json.loads(self.manifest.read_bytes())
        require(marker == self.record)
        for path, identity in self.children.items():
            require(regular(path, directory=True) == identity)

    def save(self, **values):
        if values:
            self.owned()
        updated = {**self.record, **values}
        stage = self.path / "manifest.tmp"
        with stage.open("x", encoding="utf8") as stream:
            json.dump(updated, stream, sort_keys=True)
        stage.replace(self.manifest)
        self.record = updated

    def prepare(self, root):
        self.identity = regular(self.path, directory=True)
        self.record = {"run": self.token, "directory_id": list(self.identity)}
        self.save()
        self.owned()
        for path in (self.home, self.source):
            path.mkdir()
            self.children[path] = regular(path, directory=True)
        original = fingerprint(root, exact=False)
        check_sources(root)
        for name in sorted(FILES):
            target = self.source / name
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("xb") as stream:
                stream.write((root / name).read_bytes())
        require(fingerprint(self.source, exact=True) == original == fingerprint(root, exact=False))
        check_sources(self.source)
        self.save(source_sha256=original)

    def check(self):
        self.owned()
        require(fingerprint(self.source, exact=True) == self.record["source_sha256"])

    def remove(self, *, keep_manifest=False):
        self.owned()
        require(set(self.path.iterdir()) <= {self.manifest, *self.children})
        # Do not follow a replaced directory, junction, link or substituted file.
        def abort(error):
            raise error

        for parent, directories, files in os.walk(self.path, topdown=True, onerror=abort, followlinks=False):
            for name in directories:
                regular(Path(parent) / name, directory=True)
            for name in files:
                regular(Path(parent) / name)
        for path in list(self.children):
            self.owned()
            shutil.rmtree(path)
            require(not path.exists())
            del self.children[path]
        self.owned()
        if not keep_manifest:
            self.manifest.unlink()
            self.path.rmdir()
            require(not self.path.exists())
