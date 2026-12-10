"""Async SQLAlchemy engine + session factory.

Reads DATABASE_URL from .env. The engine is created once at import time;
session factory hands out short-lived sessions to callers.
"""

from sqlalchemy.exc import ArgumentError, InvalidRequestError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker, # A function that builds a factory for creating sessions.   
    create_async_engine,
)
from pydantic_settings import ( 
    BaseSettings, # Like BaseModel but can read values from environment variables and .env files automatically. 
    SettingsConfigDict, # A configuration dict you assign to model_config to tell BaseSettings how to read those env vars.
)
from pydantic import Field, SecretStr, ValidationError


class Settings(BaseSettings):
    database_url: str   # Loaded from DATABASE_URL env var (or .env file)
    redis_url: str      # Loaded from REDIS_URL env var (or .env file)
    groq_api_key: str   # Loaded from GROQ_API_KEY env var (or .env file)
    # Optional for legacy/demo use; missing or invalid config disables intake.
    api_integrations: SecretStr | None = Field(default=None, validation_alias="RESOLVEIQ_API_INTEGRATIONS")

    model_config = SettingsConfigDict(
        env_file=".env",           # Read .env at project root
        env_file_encoding="utf-8", # Text encoding of the .env file (UTF-8 is universal default).
        extra="ignore",            # Ignore env vars we don't declare here
        hide_input_in_errors=True,
    )


_SETTING_NAMES = {
    ("database_url",): "DATABASE_URL",
    ("redis_url",): "REDIS_URL",
    ("groq_api_key",): "GROQ_API_KEY",
    ("RESOLVEIQ_API_INTEGRATIONS",): "RESOLVEIQ_API_INTEGRATIONS",
}


def _load_settings() -> Settings:
    try:
        return Settings()
    except ValidationError as error:
        names = {
            name
            for item in error.errors(include_input=False, include_context=False, include_url=False)
            if (name := _SETTING_NAMES.get(item["loc"])) is not None
        }

    # Raise after the handler so the validation error is not retained as context.
    if names:
        raise RuntimeError(f"Invalid backend configuration. Check {', '.join(sorted(names))}.")
    raise RuntimeError("Invalid backend configuration.")


settings = _load_settings()


def _create_engine() -> AsyncEngine:
    try:
        return create_async_engine(
            settings.database_url,
            echo=False,
            hide_parameters=True,
            pool_pre_ping=True,
        )
    except (ArgumentError, InvalidRequestError, ValueError):
        # The constructor can echo URL components or driver names in these errors.
        pass
    raise RuntimeError("Invalid PostgreSQL configuration. Check DATABASE_URL.")


engine = _create_engine()


# Session factory. async_sessionmaker returns a callable — when you call SessionLocal(),
# you get a fresh AsyncSession. This pattern is called a factory.
SessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession, # When you create a session, use the async variant.
    expire_on_commit=False,   # After commit, loaded objects stay accessible with their values intact. No surprise refetches.
)
