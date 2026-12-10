"""Async Alembic environment. Importing the application never runs migrations."""
import asyncio
import os
from pathlib import Path

from alembic import context
from dotenv import dotenv_values
from sqlalchemy.exc import ArgumentError, InvalidRequestError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from models.ticket import Base
from models.analysis import TicketAnalysis, TicketProcessing  # register metadata
from models.ingestion import TicketIngestion  # register new intake metadata
from models.csv_import import CsvImport, CsvImportRow  # additive CSV metadata

config = context.config
target_metadata = Base.metadata


def database_url():
    return os.environ.get("DATABASE_URL") or dotenv_values(Path(__file__).resolve().parents[1] / ".env").get("DATABASE_URL")


def migrate(connection):
    context.configure(connection=connection, target_metadata=target_metadata, compare_type=True)
    with context.begin_transaction():
        context.run_migrations()


def _create_online_engine():
    url = config.attributes.get("database_url") or database_url()
    if not url:
        raise RuntimeError("DATABASE_URL is required; values must not be logged")
    try:
        return create_async_engine(url, poolclass=NullPool, hide_parameters=True)
    except (ArgumentError, InvalidRequestError, ValueError):
        # Expected URL and driver errors can echo parts of the target.
        pass
    del url
    raise RuntimeError("Invalid Alembic database configuration. Check DATABASE_URL or the injected target.")


async def online():
    engine = _create_online_engine()
    try:
        async with engine.connect() as connection:
            await connection.run_sync(migrate)
    finally:
        await engine.dispose()


if context.is_offline_mode():
    context.configure(url="postgresql+asyncpg://", target_metadata=target_metadata, literal_binds=True, dialect_opts={"paramstyle": "named"})
    with context.begin_transaction():
        context.run_migrations()
elif config.attributes.get("connection") is not None:
    migrate(config.attributes["connection"])
else:
    asyncio.run(online())
