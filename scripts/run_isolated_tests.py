"""Create a NEW isolated test database, migrate/test only it, and leave it for review.

No working schema changes, service starts, real Redis/Groq calls or DROP DATABASE.
The runner keeps database URLs out of its setup diagnostics.
"""
import argparse
import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import socket
import sys
import unittest
from unittest.mock import patch
from uuid import uuid4

import asyncpg
from dotenv import dotenv_values
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from sqlalchemy import text
from alembic import command
from alembic.config import Config

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.chdir(ROOT)
sys.dont_write_bytecode = True


async def connect(url):
    return await asyncpg.connect(host=url.host, port=url.port or 5432, user=url.username,
        password=url.password, database=url.database, timeout=5, command_timeout=15)


async def working_snapshot(url):
    connection = await connect(url)
    try:
        async with connection.transaction(readonly=True, isolation="repeatable_read"):
            count = await connection.fetchval("SELECT count(*) FROM tickets")
            fingerprint = await connection.fetchval("SELECT md5(string_agg(md5(row_to_json(t)::text), '' ORDER BY id)) FROM tickets t")
            tables = await connection.fetch("SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY 1")
            return count, fingerprint, [row['table_name'] for row in tables]
    finally:
        await connection.close()


async def prepare(source, *, snapshot_working=True):
    if not snapshot_working and (source.drivername != "postgresql+asyncpg" or source.query
            or source.host not in {"localhost", "127.0.0.1", "::1"}
            or source.database in {None, "", "postgres", "template0", "template1"}):
        raise RuntimeError("Isolated mode requires an unambiguous local PostgreSQL target")
    before = await working_snapshot(source) if snapshot_working else None
    name = "resolveiq_stage31_test_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid4().hex[:8]
    assert re.fullmatch(r"resolveiq_stage31_test_[a-z0-9_]+", name) and name != source.database
    admin = await connect(source.set(database="postgres"))
    try:
        if await admin.fetchval("SELECT current_database()") != "postgres":
            raise RuntimeError("Unexpected administrative database identity")
        await admin.execute(f'CREATE DATABASE "{name}"')
    finally:
        await admin.close()
    target = source.set(database=name)
    os.environ.update(DATABASE_URL=target.render_as_string(hide_password=False),
        RESOLVEIQ_TEST_DATABASE_URL=target.render_as_string(hide_password=False),
        RESOLVEIQ_WORKING_DATABASE_NAME=source.database,
        GROQ_API_KEY="offline-placeholder", REDIS_URL="redis://localhost:6379/0")
    await migrate(target)
    return before, name


async def migrate(target):
    """Use only the injected SQLAlchemy connection for Alembic."""
    engine = create_async_engine(target, poolclass=NullPool, hide_parameters=True)
    try:
        async with engine.begin() as connection:
            if await connection.scalar(text("SELECT current_database()")) != target.database:
                raise RuntimeError("Refusing migration on unexpected database")
            def upgrade(sync):
                config = Config(str(ROOT / "alembic.ini"))
                config.attributes["connection"] = sync
                command.upgrade(config, "head")
            await connection.run_sync(upgrade)
    finally:
        await engine.dispose()


def _load_source():
    url = os.environ.get("DATABASE_URL") or dotenv_values(ROOT / ".env").get("DATABASE_URL")
    if url:
        try:
            return make_url(url)
        except (ArgumentError, ValueError):
            # The parser's diagnostic can contain raw URL components.
            pass
    return None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("test_names", nargs="*", help="Optional unittest modules/classes; otherwise discover all tests")
    parser.add_argument("--no-working-snapshot", action="store_true",
        help="Never connect to the working database; create isolation via the postgres administrative database only")
    args = parser.parse_args()
    source = _load_source()
    if source is None:
        raise SystemExit("Isolated database setup BLOCKED. Check DATABASE_URL.")
    try:
        before, name = asyncio.run(prepare(source, snapshot_working=not args.no_working_snapshot))
    except Exception as exc:
        print(f"Isolated database setup BLOCKED ({type(exc).__name__}); connection details withheld.")
        raise SystemExit(2)
    print(f"Isolated database created/migrated: {name}", flush=True)
    if before is not None:
        print(f"Working ticket count before: {before[0]}", flush=True)
    else:
        print("Working database connection/snapshot explicitly skipped.", flush=True)
    original = socket.socket.connect
    def guard(sock, address):
        if isinstance(address, tuple) and address[0] in {"127.0.0.1", "::1"} and address[1] not in {6379, 8000, 8501, 8502}:
            return original(sock, address)
        raise AssertionError("Integration tests may use isolated local PostgreSQL only")
    try:
        with patch.object(socket.socket, "connect", guard):
            suite = (unittest.defaultTestLoader.loadTestsFromNames(args.test_names) if args.test_names
                else unittest.defaultTestLoader.discover(str(ROOT / "tests")))
            result = unittest.TextTestRunner(verbosity=2).run(suite)
    finally:
        after = asyncio.run(working_snapshot(source)) if before is not None else None
        if before is not None:
            print(f"Working database unchanged (count/content/table names): {before == after}; ticket count after: {after[0]}")
        else:
            print("No working-database connection made; working data was not read or mutated.")
        print(f"Isolated test database retained for inspection: {name}")
        if before != after:
            raise RuntimeError("Working database changed during testing; investigate external/application activity")
    raise SystemExit(not result.wasSuccessful())
