"""Async Redis client.

Reads REDIS_URL from .env. The client manages its own connection pool
internally; one client serves the entire application.

db/redis_client.py uses:
- db/session.py → settings.redis_url
"""

from redis.asyncio import Redis, ConnectionPool

from db.session import settings


def _create_pool() -> ConnectionPool:
    try:
        return ConnectionPool.from_url(
            settings.redis_url,
            decode_responses=True,
            max_connections=20,
        )
    except ValueError:
        # URL and pool-option errors can retain raw connection values.
        pass
    raise RuntimeError("Invalid Redis configuration. Check REDIS_URL.")


_pool = _create_pool()


# Single shared Redis client. Import this anywhere you need to read/write Redis.
redis_client: Redis = Redis(connection_pool=_pool)
