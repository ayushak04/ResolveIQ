"""A disposable cache must not hold successful SQL reads/writes indefinitely."""
import asyncio

CACHE_TIMEOUT_SECONDS = 1.0


async def cache_call(awaitable):
    return await asyncio.wait_for(awaitable, timeout=CACHE_TIMEOUT_SECONDS)
