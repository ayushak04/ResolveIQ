"""Exercise startup diagnostics with synthetic settings and no service clients."""

import importlib.util
import io
import json
import logging
import os
from pathlib import Path
import socket
import sys
import traceback
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from pydantic import ValidationError
from pydantic_settings import DotEnvSettingsSource
import redis.asyncio as redis_asyncio
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession


_ROOT = Path(__file__).resolve().parents[1]
_GROQ = "SYNTH_DIAG_GROQ"
_DATABASE_PASSWORD = "SYNTH_DIAG_DATABASE_PASSWORD"
_REGISTRY = "SYNTH_DIAG_REGISTRY"
_REDIS_PASSWORD = "SYNTH_DIAG_REDIS_PASSWORD"
_URL_COMPONENT = "SYNTH_DIAG_URL_COMPONENT"
_VALIDATOR_MESSAGE = "SYNTH_DIAG_VALIDATOR_MESSAGE"
_DATABASE_URL = f"postgresql+asyncpg://fixture:{_DATABASE_PASSWORD}@127.0.0.1:1/fixture"
_REDIS_URL = f"redis://:{_REDIS_PASSWORD}@127.0.0.1:1/0"
_REDIS_FROM_URL = redis_asyncio.ConnectionPool.from_url.__func__


def _load_module(filename):
    spec = importlib.util.spec_from_file_location(
        f"_resolveiq_diagnostic_test_{Path(filename).stem}", _ROOT / "db" / filename
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _deny_network(*args, **kwargs):
    raise AssertionError("Offline diagnostic tests attempted network access.")


class ConfigurationDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {
            "DATABASE_URL": _DATABASE_URL,
            "REDIS_URL": _REDIS_URL,
            "GROQ_API_KEY": _GROQ,
            "RESOLVEIQ_API_INTEGRATIONS": json.dumps({"fixture": _REGISTRY}),
        }, clear=True))
        self.dotenv = self.enterContext(
            patch.object(DotEnvSettingsSource, "_read_env_files", return_value={})
        )
        for name in ("connect", "connect_ex", "sendto"):
            self.enterContext(patch.object(socket.socket, name, _deny_network))
        for name in ("create_connection", "getaddrinfo", "gethostbyname", "gethostbyname_ex"):
            self.enterContext(patch.object(socket, name, _deny_network))

        self.engine = object()
        self.session_factory = object()
        self.redis_pool = object()
        self.redis_client = object()
        self.build_engine = self.enterContext(
            patch("sqlalchemy.ext.asyncio.create_async_engine", side_effect=self._parse_database_url)
        )
        self.build_session_factory = self.enterContext(
            patch("sqlalchemy.ext.asyncio.async_sessionmaker", return_value=self.session_factory)
        )
        self.build_pool = Mock(return_value=self.redis_pool)
        self.pool_type = self.enterContext(patch.object(redis_asyncio, "ConnectionPool"))
        self.pool_type.from_url.side_effect = self._parse_redis_url
        self.build_client = self.enterContext(
            patch.object(redis_asyncio, "Redis", return_value=self.redis_client)
        )

    def _parse_database_url(self, url, **kwargs):
        make_url(url).get_dialect(_is_async=True)
        return self.engine

    def _parse_redis_url(self, url, **kwargs):
        return _REDIS_FROM_URL(self.build_pool, url, **kwargs)

    def _load_redis(self, session):
        with patch.dict(sys.modules, {"db.session": session}):
            return _load_module("redis_client.py")

    def _assert_sanitized(self, action, expected):
        try:
            action()
        except RuntimeError as error:
            self.assertIs(type(error), RuntimeError)
            rendered = io.StringIO()
            logger = logging.Logger("configuration-test")
            logger.addHandler(logging.StreamHandler(rendered))
            logger.error("Startup failed", exc_info=(type(error), error, error.__traceback__))
            self.assertIsNone(error.__cause__)
            self.assertIsNone(error.__context__)
            self.assertEqual(vars(error), {})
            self.assertFalse(hasattr(error, "errors"))
            self.assertFalse(hasattr(error, "json"))
            self.assertTrue(error.args == (expected,), "Unexpected diagnostic message")
            views = {
                "text": str(error),
                "repr": repr(error),
                "structured": json.dumps({"args": error.args, **vars(error)}),
                "traceback": "".join(traceback.format_exception(error)),
                "log": rendered.getvalue(),
            }
            for channel, output in views.items():
                self.assertFalse("SYNTH_DIAG_" in output, f"Marker leaked through {channel}")
        else:
            self.fail("Expected a sanitized startup failure")

    def test_missing_settings_report_only_known_fields(self):
        with patch.dict(os.environ, {
            "GROQ_API_KEY": _GROQ,
            "RESOLVEIQ_API_INTEGRATIONS": json.dumps({"fixture": _REGISTRY}),
        }, clear=True):
            self._assert_sanitized(
                lambda: _load_module("session.py"),
                "Invalid backend configuration. Check DATABASE_URL, REDIS_URL.",
            )
        with patch.dict(os.environ, {"DATABASE_URL": _DATABASE_URL}, clear=True):
            self._assert_sanitized(
                lambda: _load_module("session.py"),
                "Invalid backend configuration. Check GROQ_API_KEY, REDIS_URL.",
            )
        self.build_engine.assert_not_called()

    def test_untrusted_validation_locations_and_messages_are_dropped(self):
        session = _load_module("session.py")
        error = ValidationError.from_exception_data("SyntheticSettings", [{
            "type": "value_error",
            "loc": (_REGISTRY,),
            "input": _GROQ,
            "ctx": {"error": ValueError(_VALIDATOR_MESSAGE)},
        }])
        with patch.object(session, "Settings", side_effect=error):
            self._assert_sanitized(session._load_settings, "Invalid backend configuration.")

    def test_model_hides_inputs_in_standard_rendering(self):
        session = _load_module("session.py")
        with patch.dict(os.environ, {"GROQ_API_KEY": _GROQ}, clear=True):
            try:
                session.Settings()
            except ValidationError as error:
                self.assertFalse("SYNTH_DIAG_" in str(error))
                self.assertFalse("SYNTH_DIAG_" in repr(error))
            else:
                self.fail("Expected the original required-field semantics")

    def test_malformed_postgresql_url_is_sanitized(self):
        for kind, url in {
            "port": f"postgresql+asyncpg://127.0.0.1:{_URL_COMPONENT}/fixture",
            "url": _URL_COMPONENT,
            "unknown_driver": f"postgresql+{_URL_COMPONENT}://127.0.0.1/fixture",
        }.items():
            with self.subTest(kind=kind), patch.dict(os.environ, {"DATABASE_URL": url}):
                self._assert_sanitized(
                    lambda: _load_module("session.py"),
                    "Invalid PostgreSQL configuration. Check DATABASE_URL.",
                )
        self.build_session_factory.assert_not_called()

    def test_postgresql_async_driver_requirement_is_sanitized(self):
        def reject_sync_driver(*args, **kwargs):
            AsyncEngine(SimpleNamespace(dialect=SimpleNamespace(
                is_async=False, driver=_URL_COMPONENT,
            )))

        self.build_engine.side_effect = reject_sync_driver
        self._assert_sanitized(
            lambda: _load_module("session.py"),
            "Invalid PostgreSQL configuration. Check DATABASE_URL.",
        )

    def test_malformed_redis_url_is_sanitized_at_pool_startup(self):
        for kind, url in {
            "port": f"redis://127.0.0.1:{_URL_COMPONENT}/0",
            "query": f"redis://127.0.0.1:1/0?socket_timeout={_URL_COMPONENT}",
        }.items():
            with self.subTest(kind=kind), patch.dict(os.environ, {"REDIS_URL": url}):
                session = _load_module("session.py")
                self.assertIs(session.engine, self.engine)
                self.pool_type.from_url.assert_not_called()
                self._assert_sanitized(
                    lambda: self._load_redis(session),
                    "Invalid Redis configuration. Check REDIS_URL.",
                )
                self.pool_type.from_url.reset_mock()
        self.build_pool.assert_not_called()
        self.build_client.assert_not_called()

    def test_valid_engine_and_redis_pool_keep_existing_arguments(self):
        session = _load_module("session.py")
        redis_module = self._load_redis(session)
        self.assertIs(session.engine, self.engine)
        self.assertIs(session.SessionLocal, self.session_factory)
        self.assertIs(redis_module.redis_client, self.redis_client)
        self.assertEqual(self.build_engine.call_count, 1)
        self.assertTrue(self.build_engine.call_args.args == (_DATABASE_URL,))
        self.assertEqual(self.build_engine.call_args.kwargs, {
            "echo": False, "hide_parameters": True, "pool_pre_ping": True,
        })
        self.build_session_factory.assert_called_once_with(
            bind=self.engine, class_=AsyncSession, expire_on_commit=False,
        )
        self.assertEqual(self.pool_type.from_url.call_count, 1)
        self.assertTrue(self.pool_type.from_url.call_args.args == (_REDIS_URL,))
        self.assertEqual(self.pool_type.from_url.call_args.kwargs, {
            "decode_responses": True, "max_connections": 20,
        })
        self.build_client.assert_called_once_with(connection_pool=self.redis_pool)

    def test_settings_precedence_and_optional_registry(self):
        self.dotenv.return_value = {
            "groq_api_key": "synthetic dotenv fallback",
            "redis_url": "redis://127.0.0.1:1/1",
        }
        del os.environ["REDIS_URL"]
        del os.environ["RESOLVEIQ_API_INTEGRATIONS"]
        session = _load_module("session.py")
        self.assertTrue(session.settings.groq_api_key == _GROQ)
        self.assertEqual(session.settings.redis_url, "redis://127.0.0.1:1/1")
        self.assertIsNone(session.settings.api_integrations)

    def test_blank_groq_key_still_overrides_dotenv(self):
        self.dotenv.return_value = {"groq_api_key": "synthetic dotenv fallback"}
        os.environ["GROQ_API_KEY"] = ""
        self.assertEqual(_load_module("session.py").settings.groq_api_key, "")

    def test_invalid_registry_remains_opaque_to_backend_settings(self):
        os.environ["RESOLVEIQ_API_INTEGRATIONS"] = _REGISTRY
        settings = _load_module("session.py").settings
        self.assertTrue(settings.api_integrations.get_secret_value() == _REGISTRY)

    def test_unexpected_programming_errors_propagate(self):
        for kind in (TypeError, RuntimeError):
            with self.subTest(error=kind.__name__):
                bug = kind("synthetic programming error")
                self.build_engine.side_effect = bug
                with self.assertRaises(kind) as postgres:
                    _load_module("session.py")
                self.assertIs(postgres.exception, bug)

                self.build_engine.side_effect = self._parse_database_url
                session = _load_module("session.py")
                self.pool_type.from_url.side_effect = bug
                with self.assertRaises(kind) as redis:
                    self._load_redis(session)
                self.assertIs(redis.exception, bug)
