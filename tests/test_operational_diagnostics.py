"""Offline checks for operational database configuration diagnostics."""

import argparse
import ast
from contextlib import nullcontext
import io
import logging
from pathlib import Path
import sys
import traceback
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError, InvalidRequestError
from sqlalchemy.pool import NullPool


_ROOT = Path(__file__).resolve().parents[1]
_ALEMBIC_PATH = _ROOT / "migrations" / "env.py"
_RUNNER_PATH = _ROOT / "scripts" / "run_isolated_tests.py"
_MARKER = "SYNTH_OPERATIONAL_PORT"
_BAD_URL = f"postgresql+asyncpg://127.0.0.1:{_MARKER}/fixture"
_ENV_URL = "postgresql+asyncpg://127.0.0.1:1/env_fixture"
_DOTENV_URL = "postgresql+asyncpg://127.0.0.1:1/dotenv_fixture"


def _load_definitions(path, names, **bindings):
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    body = [
        node for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names
    ]
    namespace = {"__file__": str(path), **bindings}
    exec(compile(ast.Module(body=body, type_ignores=[]), str(path), "exec"), namespace)
    return tree, namespace


def _complete(coro):
    """Advance fully stubbed coroutines without starting an event loop."""
    try:
        coro.send(None)
    except StopIteration as done:
        return done.value
    finally:
        coro.close()
    raise AssertionError("A stubbed coroutine unexpectedly suspended")


class _StoppedBeforeDatabase(BaseException):
    """Terminate simulated CLI execution at the preparation boundary."""


class OperationalDiagnosticsTests(unittest.TestCase):
    def _assert_diagnostic(self, action, kind, expected):
        try:
            action()
        except kind as error:
            self.assertIs(type(error), kind)
            self.assertTrue(error.args == (expected,), "Unexpected diagnostic message")
            self.assertIsNone(error.__cause__)
            self.assertIsNone(error.__context__)
            self.assertEqual(vars(error), {})
            if kind is SystemExit:
                self.assertEqual(error.code, expected)
            rendered = io.StringIO()
            logger = logging.Logger("operational-diagnostic-test")
            logger.addHandler(logging.StreamHandler(rendered))
            logger.error("Synthetic startup failure", exc_info=(type(error), error, error.__traceback__))
            trace = "".join(traceback.format_exception(error))
            for channel, value in {
                "text": str(error),
                "representation": repr(error),
                "traceback": trace,
                "log": rendered.getvalue(),
            }.items():
                self.assertFalse("SYNTH_OPERATIONAL_" in value, f"Input leaked through {channel}")
        else:
            self.fail("Expected a diagnostic failure")

    def _alembic(self, *, env=None, dotenv=None, attributes=None):
        config = SimpleNamespace(attributes=attributes or {})
        context = Mock()
        context.is_offline_mode.return_value = False
        context.begin_transaction.side_effect = nullcontext
        dotenv_values = Mock(return_value=dotenv or {})
        factory = Mock(side_effect=lambda url, **kwargs: make_url(url))
        tree, ns = _load_definitions(
            _ALEMBIC_PATH, {"database_url", "migrate", "_create_online_engine", "online"},
            config=config, context=context, os=SimpleNamespace(environ=env or {}),
            Path=Path, dotenv_values=dotenv_values, create_async_engine=factory,
            NullPool=NullPool, target_metadata=object(),
            ArgumentError=ArgumentError, InvalidRequestError=InvalidRequestError,
        )
        return tree, ns

    def _runner(self, *, env=None, dotenv=None, args=()):
        prepare = Mock(side_effect=_StoppedBeforeDatabase)
        dotenv_values = Mock(return_value=dotenv or {})
        tree, ns = _load_definitions(
            _RUNNER_PATH, {"_load_source"}, argparse=argparse, make_url=make_url,
            ArgumentError=ArgumentError, os=SimpleNamespace(environ=env or {}),
            dotenv_values=dotenv_values, ROOT=_ROOT,
            asyncio=SimpleNamespace(run=Mock()), prepare=prepare,
        )
        main = next(node for node in tree.body if isinstance(node, ast.If))
        code = compile(ast.Module(body=main.body, type_ignores=[]), str(_RUNNER_PATH), "exec")

        def run_startup():
            with patch.object(sys, "argv", [str(_RUNNER_PATH), *args]):
                exec(code, ns)

        return run_startup, ns

    def test_alembic_malformed_targets_produce_fixed_diagnostic(self):
        for case, kwargs in {
            "injected": {"attributes": {"database_url": _BAD_URL}},
            "environment": {"env": {"DATABASE_URL": _BAD_URL}},
            "dotenv": {"dotenv": {"DATABASE_URL": _BAD_URL}},
            "unparseable": {"env": {"DATABASE_URL": _MARKER}},
        }.items():
            with self.subTest(case=case):
                _, ns = self._alembic(**kwargs)
                self._assert_diagnostic(
                    lambda: _complete(ns["online"]()), RuntimeError,
                    "Invalid Alembic database configuration. Check DATABASE_URL or the injected target.",
                )
                self.assertEqual(ns["create_async_engine"].call_count, 1)
                ns["context"].run_migrations.assert_not_called()

    def test_alembic_sanitizes_expected_driver_errors(self):
        _, ns = self._alembic(env={"DATABASE_URL": _ENV_URL})
        ns["create_async_engine"].side_effect = InvalidRequestError(_MARKER)
        self._assert_diagnostic(
            lambda: _complete(ns["online"]()), RuntimeError,
            "Invalid Alembic database configuration. Check DATABASE_URL or the injected target.",
        )

    def test_alembic_keeps_the_missing_target_error(self):
        _, ns = self._alembic()
        self._assert_diagnostic(
            lambda: _complete(ns["online"]()), RuntimeError,
            "DATABASE_URL is required; values must not be logged",
        )
        ns["create_async_engine"].assert_not_called()

    def test_alembic_preserves_the_injected_url_and_engine_lifecycle(self):
        injected = make_url("postgresql+asyncpg://127.0.0.1:1/injected_fixture")
        _, ns = self._alembic(
            env={"DATABASE_URL": _ENV_URL}, dotenv={"DATABASE_URL": _DOTENV_URL},
            attributes={"database_url": injected},
        )
        actions = []

        class Connection:
            async def run_sync(self, migrate):
                actions.append("migrate")
                if migrate is not ns["migrate"]:
                    raise AssertionError("Unexpected migration callback")

        class Engine:
            def connect(self):
                actions.append("connect")
                return self

            async def __aenter__(self):
                return Connection()

            async def __aexit__(self, *exc):
                actions.append("close connection")

            async def dispose(self):
                actions.append("dispose")

        factory = ns["create_async_engine"]
        factory.side_effect = None
        factory.return_value = Engine()
        _complete(ns["online"]())
        self.assertEqual(factory.call_count, 1)
        self.assertIs(factory.call_args.args[0], injected)
        self.assertEqual(factory.call_args.kwargs, {"poolclass": NullPool, "hide_parameters": True})
        self.assertEqual(actions, ["connect", "migrate", "close connection", "dispose"])
        ns["dotenv_values"].assert_not_called()

    def test_alembic_preserves_environment_and_dotenv_precedence(self):
        _, ns = self._alembic(env={"DATABASE_URL": _ENV_URL}, dotenv={"DATABASE_URL": _DOTENV_URL})
        self.assertEqual(ns["database_url"](), _ENV_URL)
        ns["dotenv_values"].assert_not_called()
        ns["os"].environ["DATABASE_URL"] = ""
        self.assertEqual(ns["database_url"](), _DOTENV_URL)
        ns["dotenv_values"].assert_called_once_with(_ROOT / ".env")

    def test_alembic_offline_and_injected_connection_skip_engine_creation(self):
        for offline in (True, False):
            with self.subTest(offline=offline):
                connection = object()
                tree, ns = self._alembic(attributes={"connection": connection})
                ns["context"].is_offline_mode.return_value = offline
                dispatch = next(node for node in tree.body if isinstance(node, ast.If))
                exec(compile(ast.Module(body=[dispatch], type_ignores=[]), str(_ALEMBIC_PATH), "exec"), ns)
                ns["create_async_engine"].assert_not_called()
                ns["dotenv_values"].assert_not_called()
                ns["context"].begin_transaction.assert_called_once_with()
                ns["context"].run_migrations.assert_called_once_with()
                if offline:
                    ns["context"].configure.assert_called_once_with(
                        url="postgresql+asyncpg://", target_metadata=ns["target_metadata"],
                        literal_binds=True, dialect_opts={"paramstyle": "named"},
                    )
                else:
                    ns["context"].configure.assert_called_once_with(
                        connection=connection, target_metadata=ns["target_metadata"], compare_type=True,
                    )

    def test_alembic_propagates_unexpected_engine_errors(self):
        _, ns = self._alembic(env={"DATABASE_URL": _ENV_URL})
        problem = TypeError("synthetic programming error")
        ns["create_async_engine"].side_effect = problem
        with self.assertRaises(TypeError) as raised:
            _complete(ns["online"]())
        self.assertIs(raised.exception, problem)

    def test_runner_blocks_missing_or_malformed_url_before_preparation(self):
        for case, kwargs in {
            "missing": {},
            "empty": {"env": {"DATABASE_URL": ""}, "dotenv": {"DATABASE_URL": ""}},
            "environment": {"env": {"DATABASE_URL": _BAD_URL}, "dotenv": {"DATABASE_URL": _DOTENV_URL}},
            "dotenv": {"dotenv": {"DATABASE_URL": _BAD_URL}},
            "unparseable": {"env": {"DATABASE_URL": _MARKER}},
        }.items():
            with self.subTest(case=case):
                start, ns = self._runner(**kwargs)
                self._assert_diagnostic(
                    start, SystemExit, "Isolated database setup BLOCKED. Check DATABASE_URL."
                )
                ns["prepare"].assert_not_called()
                ns["asyncio"].run.assert_not_called()

    def test_runner_preserves_target_selection_and_snapshot_flag(self):
        for args, env, expected in (
            ((), {"DATABASE_URL": _ENV_URL}, "env_fixture"),
            (("--no-working-snapshot",), {"DATABASE_URL": ""}, "dotenv_fixture"),
        ):
            with self.subTest(args=args):
                start, ns = self._runner(env=env, dotenv={"DATABASE_URL": _DOTENV_URL}, args=args)
                with self.assertRaises(_StoppedBeforeDatabase):
                    start()
                self.assertEqual(ns["prepare"].call_count, 1)
                self.assertEqual(ns["prepare"].call_args.args[0].database, expected)
                self.assertEqual(ns["prepare"].call_args.kwargs, {"snapshot_working": not args})
                if env["DATABASE_URL"]:
                    ns["dotenv_values"].assert_not_called()
                else:
                    ns["dotenv_values"].assert_called_once_with(_ROOT / ".env")

    def test_runner_propagates_unexpected_url_parser_errors(self):
        start, ns = self._runner(env={"DATABASE_URL": _ENV_URL})
        problem = TypeError("synthetic programming error")
        ns["make_url"] = Mock(side_effect=problem)
        with self.assertRaises(TypeError) as raised:
            start()
        self.assertIs(raised.exception, problem)
        ns["prepare"].assert_not_called()
