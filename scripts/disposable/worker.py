"""Private one-use Python child. No CLI or caller-provided database URL."""
import asyncio
from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import re
import socket
import sys
import unittest

from .isolation import (BASELINE, FILES, HOME_KEYS, ROOT, SUPPLEMENT, SUPPLEMENT_IDS, SYSTEM_KEYS,
                        baseline_ids, fingerprint, identities, require)

HEAD = "0004_csv_import_foundation"
HOST = "127.0.0.1"
STAGES = ("migration", "baseline", "supplemental", "timestamp")
IDENTITY = """
SELECT current_database(), session_user, current_user,
       (pg_catalog.pg_control_system()).system_identifier::text,
       current_setting('server_version_num')::int / 10000
"""


class Connections:
    """The sole administrative session creates one database. All others are test-only."""

    def __init__(self, token, password, port, system, driver, evidence=None):
        from sqlalchemy.engine import URL

        require(re.fullmatch("[0-9a-f]{32}", token) and re.fullmatch("[0-9a-f]{64}", password))
        require(type(port) is int and 1024 <= port <= 65535 and re.fullmatch("[1-9][0-9]{0,19}", system))
        self.system = system
        self.driver = driver
        self.target = URL.create("postgresql+asyncpg", username="rq_" + token, password=password,
                                 host=HOST, port=port, database="resolveiq_stage31_test_" + token)
        self.sentinel = self.target.set(database="rq_disposable_sentinel")
        self.migrated = False
        self.created = False
        self.denied = False
        self.evidence = {} if evidence is None else evidence

    def deny(self, *args, **kwargs):
        self.denied = True
        self.evidence["blocked"] = True
        raise RuntimeError("Blocked disposable target override or outbound access")

    def check(self, condition):
        if not condition:
            self.deny()
        require(not self.denied)

    def sql_connect(self, dialect, record, args, kwargs):
        self.check(dialect.name == "postgresql" and dialect.driver == "asyncpg" and not args)
        self.validate(self.target.database, kwargs)

    async def connect(self, *args, **kwargs):
        self.check(self.created and not args)
        return await self.verified(self.target.database, kwargs)

    def validate(self, database, kwargs):
        self.check(database == (self.target.database if self.created else "postgres"))
        expected = self.target.set(database=database).translate_connect_args(username="user")
        self.check(all(kwargs.get(k) == v for k, v in expected.items()))
        self.check(set(kwargs) <= set(expected) | {"server_settings", "timeout", "command_timeout"})
        settings = kwargs.get("server_settings", {})
        self.check(set(settings) <= {"application_name", "statement_timeout", "lock_timeout"})
        self.check(not any(k.upper().startswith(("PG", "POSTGRES_")) for k in os.environ))
        self.check(os.environ.get("RESOLVEIQ_WORKING_DATABASE_NAME") == self.sentinel.database)
        url = (self.target if self.created else self.sentinel).render_as_string(hide_password=False)
        self.check(os.environ.get("DATABASE_URL") == url)
        self.check(os.environ.get("RESOLVEIQ_TEST_DATABASE_URL") == (url if self.created else None))

    async def verified(self, database, kwargs):
        # Explicit settings prevent fallback to libpq files, TLS keys and service DSNs.
        self.validate(database, kwargs)
        options = {"timeout": 5, "command_timeout": 30, **kwargs, "ssl": False}
        connection = await self.driver(**options)
        try:
            user = self.target.username
            actual = await connection.fetchrow(IDENTITY)
            self.check(tuple(actual) == (database, user, user, self.system, 16))
            if self.migrated:
                revision = await connection.fetchval("SELECT (SELECT version_num FROM public.alembic_version)")
                self.check(revision == HEAD)
            self.evidence["verified"] = self.evidence.get("verified", 0) + 1
            return connection
        except BaseException:
            self.denied = True
            self.evidence["blocked"] = True
            await connection.close()
            raise

    async def bootstrap(self, migrate):
        self.check(not self.created)
        admin = self.target.set(database="postgres")
        connection = await self.verified("postgres", admin.translate_connect_args(username="user"))
        try:
            await connection.execute(f'CREATE DATABASE "{self.target.database}" TEMPLATE template0')
        finally:
            await connection.close()
        self.created = True
        url = self.target.render_as_string(hide_password=False)
        os.environ.update(DATABASE_URL=url, RESOLVEIQ_TEST_DATABASE_URL=url)
        await migrate(self.target)
        self.migrated = True
        # A new physical connection must see the committed revision.
        probe = await self.connect(**self.target.translate_connect_args(username="user"))
        await probe.close()

    def audit(self, event, args):
        if event == "open" and isinstance(args[0], str):
            parts = Path(args[0]).parts
            if any(p.lower().startswith(".env") or p.lower() in {
                    ".secrets", "secrets.toml", ".pgpass", "pgpass.conf", ".pg_service.conf",
                    ".netrc", "_netrc"} for p in parts):
                self.deny()
        if event in ("socket.bind", "socket.connect"):
            caller = sys._getframe(1)
            # Windows asyncio uses a private loopback socket pair for wakeups.
            pair = getattr(socket, "_fallback_socketpair", None)
            if pair and caller.f_code is pair.__code__:
                if event == "socket.bind" and args[1] == (HOST, 0):
                    return
                if event == "socket.connect" and args[1] == caller.f_locals["lsock"].getsockname()[:2]:
                    return
            if event == "socket.bind" and args[1] == ("::1", 0) and (
                    caller.f_globals.get("__name__") == "urllib3.util.connection"):
                raise OSError("IPv6 capability probe disabled")
            self.check(event == "socket.connect" and args[1] == (HOST, self.target.port))
        if event == "socket.getaddrinfo":
            self.check(args[:2] == (HOST, self.target.port))
        if event in ("socket.sendto", "socket.sendmsg", "subprocess.Popen", "os.system"):
            self.deny()

    def install(self):
        # These are process-lifetime guards in the isolated child only.
        import asyncpg
        import httpx
        import redis
        import redis.asyncio
        from sqlalchemy import event
        from sqlalchemy.engine import Engine

        sys.addaudithook(self.audit)
        original = asyncio.BaseEventLoop.create_connection

        async def local(loop, factory, host=None, port=None, **kwargs):
            self.check((host, port) == (HOST, self.target.port) and "sock" not in kwargs)
            return await original(loop, factory, host, port, **kwargs)

        asyncio.BaseEventLoop.create_connection = local
        asyncpg.connect = asyncpg.connection.connect = self.connect
        event.listen(Engine, "do_connect", self.sql_connect)
        httpx.HTTPTransport.handle_request = self.deny
        httpx.AsyncHTTPTransport.handle_async_request = self.deny
        redis.Redis.execute_command = redis.asyncio.Redis.execute_command = self.deny


def flatten(suite):
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            yield from flatten(item)
        else:
            yield item


def collect(modules, expected):
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromNames(list(modules))
    found = [case.id() for case in flatten(suite)]
    require(not loader.errors and len(found) == len(set(found)) and Counter(found) == Counter(expected))
    return suite


def failure_location(tb):
    # Report the innermost reviewed source line, never exception text or locals.
    location = None
    while tb:
        path = Path(tb.tb_frame.f_code.co_filename)
        if path.is_relative_to(ROOT):
            name = path.relative_to(ROOT).as_posix()
            if name in FILES:
                location = [name, tb.tb_lineno]
        tb = tb.tb_next
    return location


def run_suite(suite, count, evidence=None):
    report = {} if evidence is None else evidence
    expected = {test.id() for test in flatten(suite)}
    passed = set()

    class Results(unittest.TextTestResult):
        def addSuccess(self, test):
            super().addSuccess(test)
            passed.add(test.id())
            module = test.id().rsplit(".", 2)[0]
            counts = report.setdefault("counts", {})
            counts[module] = counts.get(module, 0) + 1

        def _exc_info_to_string(self, err, test):
            report["location"] = failure_location(err[2])
            return "Diagnostics withheld"

    result = unittest.TextTestRunner(stream=io.StringIO(), verbosity=0, failfast=True,
                                     resultclass=Results).run(suite)
    for category, issues in (("failure", result.failures), ("error", result.errors), ("skip", result.skipped)):
        if issues:
            case = issues[0][0]
            key = getattr(case, "test_case", case).id()
            report["problem"] = category
            if key in expected:
                report["case"] = key
            break
    require(result.testsRun == count and result.wasSuccessful() and not result.skipped
            and not result.expectedFailures and not result.unexpectedSuccesses
            and passed == expected and len(passed) == count)


def verify(payload, progress, evidence=None):
    require(sys.argv[1:] == ["--no-working-snapshot"] and Path.cwd() == ROOT)
    require(sys.flags.isolated and sys.dont_write_bytecode)
    require(set(os.environ) <= SYSTEM_KEYS | HOME_KEYS | {"LC_ALL", "PYTHON_DOTENV_DISABLED"})
    require(os.environ.get("PYTHON_DOTENV_DISABLED") == "1")
    require(fingerprint(ROOT, exact=True) == payload.pop("source_sha256"))
    approved = baseline_ids(ROOT)
    extra = identities(ROOT, SUPPLEMENT)
    require(set(extra) == SUPPLEMENT_IDS)

    import asyncpg
    gate = Connections(driver=asyncpg.connect, evidence=evidence, **payload)
    gate.install()
    sentinel = gate.sentinel
    os.environ.update(DATABASE_URL=sentinel.render_as_string(hide_password=False),
                      RESOLVEIQ_WORKING_DATABASE_NAME=sentinel.database,
                      GROQ_API_KEY="offline-placeholder", REDIS_URL="redis://127.0.0.1:1/0")
    from scripts.run_isolated_tests import migrate
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    require(ScriptDirectory.from_config(Config(str(ROOT / "alembic.ini"))).get_heads() == [HEAD])
    asyncio.run(gate.bootstrap(migrate))
    progress.append("migration")
    baseline = collect(BASELINE, approved)
    supplemental = collect([SUPPLEMENT], extra)
    for stage, suite, count in (("baseline", baseline, len(approved)), ("supplemental", supplemental, len(extra))):
        run_suite(suite, count, evidence)
        require(not gate.denied)
        progress.append(stage)

    from .acceptance import verify_binding
    asyncio.run(verify_binding(gate.target))
    require(not gate.denied)
    progress.append("timestamp")


def main():
    progress = []
    evidence = {}
    code = 0
    try:
        with open(os.devnull, "w") as quiet, redirect_stderr(quiet), redirect_stdout(quiet):
            verify(json.load(sys.stdin), progress, evidence)
    except BaseException as exc:
        evidence.setdefault("location", failure_location(exc.__traceback__))
        code = 1
    print(json.dumps([progress, evidence]))
    return code
