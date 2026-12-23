"""Offline tests only. No Docker process or database client is invoked against a service."""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

from scripts import verify_disposable_postgres as cli
from scripts.disposable import docker, isolation, worker

TOKEN = "1" * 32
PASSWORD = "2" * 64
IMAGE = "sha256:" + "3" * 64
NETWORK = "4" * 64
CONTAINER = "5" * 64
PORT = 49238
SYSTEM = "7531123456789123456"

# Exercise the actual isolated imports, guards, Alembic head lookup and unittest
# discovery. Replace the driver before installing the gate. Never run a migration,
# a PostgreSQL test case, a service request or the binding query in this rehearsal.
REHEARSAL = """
import asyncio, json, os, sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
sys.path.insert(0, os.getcwd())
import asyncpg, httpx, redis, redis.asyncio
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg
from scripts.disposable import worker, acceptance
from scripts.disposable.isolation import require
payload = json.load(sys.stdin)
calls = []

async def fake(**kw):
    calls.append(kw['database'])
    role = 'rq_' + payload['token']
    db = AsyncMock()
    db.fetchrow.return_value = (kw['database'], role, role, payload['system'], 16)
    db.fetchval.return_value = worker.HEAD
    return db

asyncpg.connect = asyncpg.connection.connect = fake
import scripts.run_isolated_tests as harness
async def migration_stub(target):
    engine = create_async_engine(target)
    try:
        dialect = engine.dialect
        args, kwargs = dialect.create_connect_args(target)
        gate = asyncpg.connect.__self__
        require(worker.Connections.sql_connect.__get__(gate) in dialect.dispatch.do_connect)
        gate.sql_connect(dialect, None, args, kwargs)
        await asyncpg.connect(*args, **kwargs)
    finally:
        await engine.dispose()

async def binding_stub(target):
    from repositories.ticket_repository import TicketRepository
    from services.csv_upload_service import CsvUploadService
    engine = MagicMock(dialect=PGDialect_asyncpg(), dispose=AsyncMock())
    engine.connect.return_value.__aenter__.return_value = AsyncMock()
    engine.connect.return_value.__aenter__.return_value.scalar.return_value = True
    acceptance.create_async_engine = Mock(return_value=engine)
    acceptance.async_sessionmaker = MagicMock()
    session = AsyncMock()
    acceptance.async_sessionmaker.return_value.begin.return_value.__aenter__.return_value = session
    row = SimpleNamespace(outcome="accepted", ticket_id="ticket")
    item = SimpleNamespace(status="completed", accepted=1, import_id="a"*32, rows=[row])
    CsvUploadService.upload = AsyncMock(return_value=(201, item))
    receipt = datetime(2025, 1, 1, tzinfo=timezone.utc)
    session.scalar.return_value = receipt
    cutoffs = [receipt, receipt - timedelta(microseconds=1)]
    def execute(stmt, params=None):
        if params is None:
            return
        result = Mock()
        if str(stmt) == acceptance.CATALOG:
            require(params["columns"] == ["import_id", "ticket_id", "outcome"])
            values = dict(resolves_to_public=True, full_visibility=True, missing=[])
        else:
            require(str(stmt) == acceptance.ACCEPTED)
            require(params["expected_row_key"] == "csv-v1:" + item.import_id + ":1")
            require(params["cutoff"] == cutoffs.pop(0))
            values = dict(received_at=receipt, receipt_in_cutoff=params["cutoff"] >= receipt, receipt_clean=True)
        result.mappings.return_value.one.return_value = values
        return result
    session.execute.side_effect = execute
    discover = AsyncMock(side_effect=[["ticket"], []])
    TicketRepository.discover_automatic_processing_ids = discover
    await binding_check(target)
    require(not cutoffs and [c.args[0].received_before for c in discover.await_args_list] ==
            [receipt, receipt - timedelta(microseconds=1)])
    engine.dispose.assert_awaited_once()

harness.migrate = migration_stub
binding_check = acceptance.verify_binding
acceptance.verify_binding = binding_stub
counts = []
def discovery_only(suite, count, evidence):
    require(suite.countTestCases() == count)
    require(not any(getattr(case, '__unittest_skip__', False) for case in worker.flatten(suite)))
    counts.append(count)
worker.run_suite = discovery_only
progress = []
evidence = {}
worker.verify(payload.copy(), progress, evidence)
require(progress == list(worker.STAGES) and counts == [61, 4])
require(evidence == {"verified": 3})
gate = asyncpg.connect.__self__
require(calls == ['postgres', gate.target.database, gate.target.database])
require(httpx.ASGITransport.handle_async_request != gate.deny)
require(httpx.MockTransport.handle_request != gate.deny)
for method in (httpx.HTTPTransport.handle_request, httpx.AsyncHTTPTransport.handle_async_request,
               redis.Redis.execute_command, redis.asyncio.Redis.execute_command):
    require(method == gate.deny)
    try:
        method(None)
    except RuntimeError:
        require(gate.denied)
    else:
        raise AssertionError
print('discovery only 61 + 4')
"""


def payload(scratch):
    return dict(token=scratch.token, password=PASSWORD, port=PORT, system=SYSTEM,
                source_sha256=scratch.record["source_sha256"])


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.private = tempfile.TemporaryDirectory()
        self.addCleanup(self.private.cleanup)
        with patch.object(tempfile, "gettempdir", return_value=self.private.name):
            self.scratch = isolation.Scratch(TOKEN)
        self.scratch.prepare(isolation.ROOT)
        self.source = self.scratch.source

    def test_discovery_in_real_isolated_child_with_fake_driver(self):
        result = subprocess.run(
            [sys.executable, "-I", "-B", "-c", REHEARSAL, "--no-working-snapshot"],
            cwd=self.source, env=isolation.clean_env(self.scratch.home, os.environ),
            input=json.dumps(payload(self.scratch)), capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(result.returncode, 0, result.stderr[-1300:])
        self.assertEqual(result.stdout.strip(), "discovery only 61 + 4")

    def test_exact_snapshot_contains_migrations_fixture_and_current_code_only(self):
        files = {p.relative_to(self.source).as_posix() for p in self.source.rglob("*") if p.is_file()}
        self.assertEqual(files, isolation.FILES)
        self.assertIn("tests/fixtures/legacy_openapi.json", files)
        self.assertEqual(len([n for n in files if n.startswith("migrations/versions/")]), 4)
        for name in files:
            self.assertEqual((self.source / name).read_bytes(), (isolation.ROOT / name).read_bytes())
            self.assertFalse(any(part.startswith(".") for part in Path(name).parts))
        self.scratch.remove()
        self.assertFalse(self.scratch.path.exists())

    def test_unexpected_file_blocks_child(self):
        (self.source / "backup.sql").write_bytes(b"synthetic")
        with patch.object(subprocess, "run") as run, self.assertRaises(RuntimeError):
            cli.child(self.scratch, {}, PASSWORD, PORT, SYSTEM)
        run.assert_not_called()

    def test_new_backend_module_requires_allowlist_review(self):
        (self.source / "services/new_module.py").write_bytes(b"# new")
        with self.assertRaises(RuntimeError):
            isolation.check_sources(self.source)

    def test_substituted_supplement_with_same_count_is_rejected(self):
        path = self.source / "tests/disposable_postgres_supplement.py"
        path.write_bytes(path.read_bytes().replace(b"test_same_origin", b"test_replacement"))
        with self.assertRaises(RuntimeError):
            isolation.check_sources(self.source)

    def test_replaced_source_content_blocks_child(self):
        (self.source / "db/session.py").write_bytes(b"# changed")
        with self.assertRaises(RuntimeError):
            self.scratch.check()

    def test_modified_manifest_cannot_authorize_deletion(self):
        self.scratch.manifest.write_bytes(b"{}")
        with self.assertRaises(RuntimeError):
            self.scratch.remove()
        self.assertTrue(self.source.is_dir())

    def test_replaced_directory_blocks_removal(self):
        self.source.rename(self.scratch.path / "previous")
        self.source.mkdir()
        with self.assertRaises(RuntimeError):
            self.scratch.remove()
        self.assertTrue(self.source.is_dir())

    def test_missing_and_renamed_baseline_methods_fail_even_with_same_count(self):
        ids = isolation.baseline_ids(self.source)
        self.assertEqual(len(ids), 61)
        module, _, method = ids[0].rsplit(".", 2)
        path = self.source / (module.replace(".", "/") + ".py")
        original = path.read_bytes()
        for replacement in (b"removed", b"test_different"):
            path.write_bytes(original.replace(method.encode(), replacement))
            with self.assertRaises(RuntimeError):
                isolation.baseline_ids(self.source)

    def test_injected_child_environment_stops_before_bootstrap(self):
        with patch.object(sys, "argv", ["-c", "--no-working-snapshot"]), \
                patch.object(sys, "flags", Mock(isolated=True)), patch.object(sys, "dont_write_bytecode", True), \
                patch.object(worker, "ROOT", Path.cwd()), patch.object(worker, "fingerprint") as fingerprint, \
                patch.dict(os.environ, {"DATABASE_URL": "forbidden", "PYTHON_DOTENV_DISABLED": "1"}, clear=True):
            with self.assertRaises(RuntimeError):
                worker.verify(payload(self.scratch), [])
            fingerprint.assert_not_called()


class FakeRuntime:
    """Interpreter for the exact CLI operations, with a fault at a selected stage."""

    def __init__(self, fault):
        self.fault = fault
        self.commands = []
        self.running = False
        self.child = None
        self.envs = []
        self.removals = []
        self.child_manifest = None

    def __call__(self, argv, **options):
        if argv[1] == "-I":
            self.child = (argv, options)
            self.child_manifest = (Path(options["cwd"]).parent / "manifest.json").read_text()
            if self.fault == "cancel":
                raise KeyboardInterrupt
            if self.fault == "subprocess_timeout":
                raise subprocess.TimeoutExpired(argv, 900)
            if self.fault == "diagnostics":
                return subprocess.CompletedProcess(argv, 1, b"secret-value", b"secret-value")
            count = worker.STAGES.index(self.fault) if self.fault in worker.STAGES else 4
            counts = dict(isolation.BASELINE) if count >= 2 else {}
            if count >= 3:
                counts[isolation.SUPPLEMENT] = 4
            evidence = {"verified": 12, "counts": counts}
            if self.fault == "false_success":
                counts.clear()
            if self.fault == "baseline":
                evidence.update(problem="error", case="secret-value", location=["scripts/disposable/worker.py", 70])
            response = [worker.STAGES[:count], evidence]
            return subprocess.CompletedProcess(argv, int(count != 4), json.dumps(response).encode())

        if argv[1:5] != ["--config", str(options["cwd"]), "--host", docker.LOCAL]:
            raise AssertionError("Expected private Docker configuration and local socket")
        args = argv[5:]
        self.commands.append(args)
        self.envs.append(options["env"])
        body, code = self.respond(args)
        return subprocess.CompletedProcess(argv, code, body.encode(), b"secret-value")

    def respond(self, args):
        kind, action = args[:2]
        if kind == "info":
            changed = (self.fault == "engine" and len(self.commands) > 1
                       or self.fault == "switch" and self.child is not None)
            return ("engine-02" if changed else "engine-01") + "|linux", 0
        if kind == "image":
            if "{{json .Config.Volumes}}" in args:
                return json.dumps({docker.DATA: {}, "/other": {}} if self.fault == "volume" else {docker.DATA: {}}), 0
            return ("different" if self.fault == "image" else IMAGE) + "|linux", int(self.fault == "missing")
        if action == "ls":
            if self.fault == kind:
                return ("rq-net-" if kind == "network" else "rq-pg-") + TOKEN, 0
            if self.fault == "residue" and kind == "container" and self.removals:
                return CONTAINER, 0
            return "", 0
        if action == "create":
            if kind == "container" and self.fault == "partial":
                raise subprocess.TimeoutExpired(args, 10)
            return NETWORK if kind == "network" else CONTAINER, 0
        labels = {docker.LABEL: TOKEN}
        if action == "inspect" and kind == "network":
            members = {CONTAINER: {}} if self.running else {}
            if self.fault == "foreign" and self.child:
                members["other"] = {}
            return json.dumps([NETWORK, "rq-net-" + TOKEN, labels, "bridge", members]), 0
        if action == "inspect" and kind == "container":
            if self.fault == "ownership" and self.child:
                labels[docker.LABEL] = "unowned"
            ip = "0.0.0.0" if self.fault == "port" else "127.0.0.1"
            requested = "0.0.0.0" if self.fault == "unsafe_request" else "127.0.0.1"
            mount = "bind" if self.fault == "mount" else "tmpfs"
            return json.dumps([CONTAINER, "/rq-pg-" + TOKEN, labels, IMAGE, self.running, NETWORK,
                               [{"Type": mount, "Target": docker.DATA}], None,
                               [{"Type": mount, "Destination": docker.DATA}],
                               {"test": {"NetworkID": NETWORK}},
                               {"5432/tcp": [{"HostIp": ip, "HostPort": str(PORT)}]},
                               {"5432/tcp": [{"HostIp": requested, "HostPort": ""}]},
                               self.fault == "publish_all"]), 0
        if action == "start":
            self.running = True
            return "", int(self.fault == "start")
        if kind == "exec" and "pg_isready" in args:
            return "", int(self.fault == "timeout")
        if kind == "exec" and "pg_controldata" in args:
            return "Database system identifier: " + SYSTEM, 0
        if action == "rm":
            self.removals.append(args[-1])
            self.running = False
            return "", int(self.fault == "cleanup")
        raise AssertionError("Unexpected CLI operation")


class LifecycleTests(unittest.TestCase):
    def simulate(self, fault=None, expected=0, **overrides):
        fake = FakeRuntime(fault)
        output = io.StringIO()
        env = {isolation.PIN: IMAGE, "REDIS_URL": "secret-value", "GROQ_API_KEY": "secret-value",
               "HTTP_PROXY": "secret-value", "LANGCHAIN_TRACING_V2": "true", "PYTHONPATH": "bad", **overrides}
        with tempfile.TemporaryDirectory() as private, \
                patch.object(tempfile, "gettempdir", return_value=private), \
                patch.object(docker.shutil, "which", return_value=sys.executable), \
                patch.object(cli.secrets, "token_hex", side_effect=[TOKEN, PASSWORD]), \
                patch.object(docker.time, "sleep"), patch.object(subprocess, "run", side_effect=fake), \
                redirect_stdout(output):
            code = cli.verify(env)
            self.assertEqual(code, expected, output.getvalue())
            self.assertNotIn("secret-value", output.getvalue())
            self.assertNotIn(PASSWORD, output.getvalue())
            self.assertIn(f"exit {expected}", output.getvalue())
            if code == 8:
                marker, = Path(private).glob("*/manifest.json")
                self.assertEqual(list(marker.parent.iterdir()), [marker])
                self.assertNotIn(PASSWORD, marker.read_text())
                self.assertIn("cleanup uncertain", output.getvalue())
            else:
                self.assertFalse(list(Path(private).iterdir()))
        return fake, output.getvalue()

    def test_success_pinned_tmpfs_loopback_no_secrets_in_arguments(self):
        fake, output = self.simulate()
        self.assertIn("baseline passed 61/61", output)
        self.assertIn("supplemental passed 4/4", output)
        self.assertIn("timestamp passed", output)
        self.assertEqual(fake.removals, [CONTAINER, NETWORK])
        argv, options = fake.child
        self.assertEqual(argv[-1], "--no-working-snapshot")
        self.assertEqual(json.loads(options["input"])["system"], SYSTEM)
        self.assertNotIn(PASSWORD, repr([argv, fake.commands, fake.child_manifest]))
        self.assertEqual(json.loads(fake.child_manifest)["container"], CONTAINER)
        create, = [cmd for cmd in fake.commands if cmd[:2] == ["container", "create"]]
        self.assertEqual(create[-1], IMAGE)
        self.assertIn("127.0.0.1::5432/tcp", create)
        self.assertEqual(create[create.index("--pull") + 1], "never")
        self.assertIn("type=tmpfs", create[create.index("--mount") + 1])
        for env in [*fake.envs, options["env"]]:
            self.assertFalse(env.keys() & {"REDIS_URL", "GROQ_API_KEY", "HTTP_PROXY", "LANGCHAIN_TRACING_V2",
                                           "PYTHONPATH", "DATABASE_URL", "DOCKER_HOST"})
        self.assertEqual(sum("POSTGRES_PASSWORD" in env for env in fake.envs), 1)
        self.assertNotIn("POSTGRES_PASSWORD", options["env"])

    def test_ambient_urls_or_engine_overrides_never_reach_cli(self):
        for key in ("DATABASE_URL", "RESOLVEIQ_TEST_DATABASE_URL", "PGHOST", "DOCKER_HOST", "DOCKER_CONTEXT"):
            with self.subTest(key=key):
                fake, _ = self.simulate(expected=2, **{key: "secret-value"})
                self.assertFalse(fake.commands)

    def test_invalid_or_missing_image_pin_fails_closed(self):
        for pin in ("", "postgres:latest", "sha256:1234"):
            self.assertFalse(self.simulate(expected=2, **{isolation.PIN: pin})[0].commands)

    def test_missing_or_wrong_local_image_no_pull(self):
        for fault in ("missing", "image"):
            fake, _ = self.simulate(fault, 3)
            self.assertTrue(all(c[0] in ("info", "image") for c in fake.commands))
            self.assertFalse(fake.removals)

    def test_container_or_network_collision_no_create_or_delete(self):
        for fault in ("container", "network"):
            fake, _ = self.simulate(fault, 3)
            self.assertFalse(any(c[1] in ("create", "rm") for c in fake.commands))

    def test_engine_changes_block_creation_and_deletion(self):
        fake, _ = self.simulate("engine", 3)
        self.assertTrue(all(c[0] == "info" for c in fake.commands))
        self.assertFalse(self.simulate("switch", 8)[0].removals)

    def test_unconfirmed_container_never_removed_by_name(self):
        fake, _ = self.simulate("partial", 8)
        self.assertEqual(fake.removals, [NETWORK])
        self.assertIsNone(fake.child)

    def test_wrong_mount_prevents_start_and_unsafe_deletion(self):
        fake, _ = self.simulate("mount", 8)
        self.assertFalse(any(c[1] == "start" for c in fake.commands))
        self.assertFalse(fake.removals)

    def test_additional_image_volume_prevents_any_creation(self):
        fake, _ = self.simulate("volume", 3)
        self.assertFalse(any(c[1] == "create" for c in fake.commands))

    def test_wildcard_request_and_publish_all_blocked_before_start(self):
        for fault in ("unsafe_request", "publish_all"):
            fake, _ = self.simulate(fault, 3)
            self.assertFalse(any(c[1] == "start" for c in fake.commands))
            self.assertIsNone(fake.child)
            self.assertEqual(fake.removals, [CONTAINER, NETWORK])

    def test_zero_exit_without_test_evidence_fails_closed(self):
        fake, output = self.simulate("false_success", 4)
        self.assertNotIn("baseline passed", output)
        self.assertEqual(fake.removals, [CONTAINER, NETWORK])

    def test_failed_start_or_unsafe_endpoint_cleans_owned_ids_only(self):
        for fault in ("start", "port"):
            fake, _ = self.simulate(fault, 3)
            self.assertIsNone(fake.child)
            self.assertEqual(fake.removals, [CONTAINER, NETWORK])

    def test_readiness_timeout_is_bounded_and_cleaned(self):
        fake, _ = self.simulate("timeout", 3)
        self.assertEqual(sum("pg_isready" in cmd for cmd in fake.commands), 30)
        self.assertIsNone(fake.child)
        self.assertEqual(fake.removals, [CONTAINER, NETWORK])

    def test_stage_failures_return_distinct_codes_and_cleanup(self):
        for code, fault in enumerate(worker.STAGES, 4):
            with self.subTest(stage=fault):
                fake, output = self.simulate(fault, code)
                self.assertIn(fault + " incomplete", output)
                self.assertEqual(fake.removals, [CONTAINER, NETWORK])

    def test_cancel_or_worker_timeout_cleans_owned_resources(self):
        for fault, code in (("cancel", 130), ("subprocess_timeout", 4)):
            self.assertEqual(self.simulate(fault, code)[0].removals, [CONTAINER, NETWORK])

    def test_changed_ownership_or_foreign_member_blocks_deletion(self):
        for fault in ("ownership", "foreign"):
            self.assertFalse(self.simulate(fault, 8)[0].removals)

    def test_failed_or_incomplete_removal_blocks_success(self):
        for fault in ("cleanup", "residue"):
            self.assertEqual(self.simulate(fault, 8)[0].removals, [CONTAINER])

    def test_untrusted_output_not_rendered(self):
        fake, output = self.simulate("diagnostics", 4)
        self.assertIn("migration incomplete", output)
        self.assertEqual(fake.removals, [CONTAINER, NETWORK])


class ConnectionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        env = patch.dict(os.environ, {}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.reset_gate()

    def reset_gate(self):
        self.db = AsyncMock()
        self.driver = AsyncMock(return_value=self.db)
        self.gate = worker.Connections(TOKEN, PASSWORD, PORT, SYSTEM, self.driver)
        self.migrate = AsyncMock()
        self.role = self.gate.target.username
        self.name = self.gate.target.database
        self.kwargs = self.gate.target.translate_connect_args(username="user")
        os.environ.clear()
        os.environ.update(DATABASE_URL=self.gate.sentinel.render_as_string(hide_password=False),
                          RESOLVEIQ_WORKING_DATABASE_NAME=self.gate.sentinel.database)

    def enable_target(self):
        self.gate.created = True
        url = self.gate.target.render_as_string(hide_password=False)
        os.environ.update(DATABASE_URL=url, RESOLVEIQ_TEST_DATABASE_URL=url)

    def identity(self, name):
        return (name, self.role, self.role, SYSTEM, 16)

    async def test_success_checks_admin_and_committed_revision(self):
        self.db.fetchrow.side_effect = [self.identity("postgres"), self.identity(self.name)]
        self.db.fetchval.return_value = worker.HEAD
        await self.gate.bootstrap(self.migrate)
        self.assertEqual([call.kwargs["database"] for call in self.driver.await_args_list], ["postgres", self.name])
        self.db.execute.assert_awaited_once_with(f'CREATE DATABASE "{self.name}" TEMPLATE template0')
        self.migrate.assert_awaited_once_with(self.gate.target)
        self.db.fetchval.assert_awaited_once()
        with self.assertRaises(RuntimeError):
            await self.gate.bootstrap(self.migrate)
        self.assertEqual(self.driver.await_count, 2)

    async def test_reject_wrong_database_roles_cluster_or_version_before_create(self):
        for index, bad in enumerate(("different", "wrong-login", "wrong-role", "901234", 15)):
            with self.subTest(field=index):
                self.reset_gate()
                actual = list(self.identity("postgres"))
                actual[index] = bad
                self.db.fetchrow.return_value = actual
                with self.assertRaises(RuntimeError):
                    await self.gate.bootstrap(self.migrate)
                self.db.execute.assert_not_awaited()
                self.migrate.assert_not_awaited()
                self.db.close.assert_awaited_once()
                self.assertTrue(self.gate.denied)

    async def test_post_creation_target_mismatch_never_hands_connection_to_caller(self):
        self.enable_target()
        self.db.fetchrow.return_value = self.identity("postgres")
        with self.assertRaises(RuntimeError):
            await self.gate.connect(**self.kwargs)
        self.db.execute.assert_not_awaited()
        self.db.close.assert_awaited_once()
        with self.assertRaises(RuntimeError):
            await self.gate.connect(**self.kwargs)
        self.driver.assert_awaited_once()

    async def test_wrong_revision_prevents_test_access(self):
        self.enable_target()
        self.gate.migrated = True
        self.db.fetchrow.return_value = self.identity(self.name)
        self.db.fetchval.return_value = "unexpected"
        with self.assertRaises(RuntimeError):
            await self.gate.connect(**self.kwargs)
        self.db.execute.assert_not_awaited()
        self.db.close.assert_awaited_once()

    async def test_migration_failure_does_not_enable_suite(self):
        self.db.fetchrow.return_value = self.identity("postgres")
        self.migrate.side_effect = RuntimeError("migration failed")
        with self.assertRaises(RuntimeError):
            await self.gate.bootstrap(self.migrate)
        self.assertFalse(self.gate.migrated)
        self.driver.assert_awaited_once()
        self.db.close.assert_awaited_once()

    async def test_admin_overrides_blocked_before_driver(self):
        for key in ("DATABASE_URL", "RESOLVEIQ_TEST_DATABASE_URL", "PGSERVICE", "PGHOST"):
            self.reset_gate()
            os.environ[key] = "wrong"
            with self.assertRaises(RuntimeError):
                await self.gate.bootstrap(self.migrate)
            self.driver.assert_not_called()

    async def test_sqlalchemy_and_asyncpg_overrides_blocked_before_driver(self):
        dialect = Mock(driver="asyncpg")
        dialect.name = "postgresql"
        for override in ({"host": "other"}, {"port": 5432}, {"database": "postgres"}, {"user": "other"},
                         {"password": "other"}, {"dsn": "different"}, {"async_creator_fn": Mock()},
                         {"server_settings": {"search_path": "other"}}, {"ssl": True}):
            for sqlalchemy in (False, True):
                self.reset_gate()
                self.enable_target()
                args = {**self.kwargs, **override}
                with self.assertRaises(RuntimeError):
                    if sqlalchemy:
                        self.gate.sql_connect(dialect, None, [], args)
                    else:
                        await self.gate.connect(**args)
                self.driver.assert_not_called()

    async def test_positional_dsn_and_client_env_changes_blocked(self):
        self.enable_target()
        with self.assertRaises(RuntimeError):
            await self.gate.connect("postgresql://invalid")
        self.driver.assert_not_called()
        self.reset_gate()
        self.enable_target()
        os.environ["DATABASE_URL"] = "different"
        with self.assertRaises(RuntimeError):
            await self.gate.connect(**self.kwargs)
        self.driver.assert_not_called()

    async def test_network_and_dotenv_audit_rejects_without_io(self):
        for event, args in (("socket.connect", (None, ("127.0.0.1", 6379))),
                            ("socket.getaddrinfo", ("provider.invalid", 443)),
                            ("open", (".env.local",)), ("open", ("home/.secrets/secrets.toml",)),
                            ("subprocess.Popen", ())):
            self.reset_gate()
            with self.assertRaises(RuntimeError):
                self.gate.audit(event, args)
            self.assertTrue(self.gate.denied)


class ResultTests(unittest.TestCase):
    def test_actual_suite_evidence_includes_only_success_counts_and_safe_failure_site(self):
        class LocalCases(unittest.TestCase):
            def test_a(self):
                pass

            def test_b(self):
                raise ValueError("secret-value")

        evidence = {}
        with self.assertRaises(RuntimeError):
            worker.run_suite(unittest.defaultTestLoader.loadTestsFromTestCase(LocalCases), 2, evidence)
        self.assertEqual(sum(evidence["counts"].values()), 1)
        self.assertEqual(evidence["problem"], "error")
        self.assertTrue(evidence["case"].endswith(".test_b"))
        self.assertNotIn("secret-value", repr(evidence))

    def test_missing_or_duplicate_discovery_is_rejected(self):
        case = unittest.FunctionTestCase(lambda: None)
        for tests in ([], [case, case]):
            with patch.object(unittest.TestLoader, "loadTestsFromNames", return_value=unittest.TestSuite(tests)):
                with self.assertRaises(RuntimeError):
                    worker.collect(["unused"], [case.id()])

    def test_skips_failures_errors_and_incomplete_execution_rejected(self):
        for exc in (unittest.SkipTest(), AssertionError(), RuntimeError()):
            def failure():
                raise exc
            with self.assertRaises(RuntimeError):
                worker.run_suite(unittest.TestSuite([unittest.FunctionTestCase(failure)]), 1)
        with self.assertRaises(RuntimeError):
            worker.run_suite(unittest.TestSuite(), 1)

    def test_original_binding_sql_and_fixture_contract(self):
        from hashlib import sha256
        from sqlalchemy import DateTime, bindparam, text
        from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg
        from scripts.disposable import acceptance

        stmt = text(acceptance.ACCEPTED).bindparams(bindparam("cutoff", type_=DateTime(timezone=True)))
        bound = stmt.compile(dialect=PGDialect_asyncpg())
        self.assertEqual(set(bound.params), {"cutoff", "expected_row_key", "file_sha", "import_id", "ticket_id"})
        self.assertTrue(bound.binds["cutoff"].type.timezone)
        self.assertEqual(set(text(acceptance.CATALOG).compile().params), {"name", "qualified", "columns"})
        material = (acceptance.ACCEPTED + acceptance.CATALOG).encode() + acceptance.fixture
        self.assertEqual(sha256(material).hexdigest(),
                         "bc2b2a659b9f81a121218a982d39c97d8f330ec3a53576b0f8ef46c4fd8901fd")
