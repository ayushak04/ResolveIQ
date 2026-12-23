"""Protect ticket content and credentials on the controller's provider logging paths."""
import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
import logging
import os


UNSAFE_LOGGING_MESSAGE = "Controller requires Groq SDK logging above DEBUG. Disable GROQ_LOG=debug and SDK debug loggers."
# These SDK modules emit request options and response/exception details.
_SDK_LOGGER_NAMES = ("groq._base_client", "groq._response")
_controller_work = ContextVar("controller_provider_logging", default=False)
_debug_guards: dict[asyncio.AbstractEventLoop, int] = {}


class UnsafeProviderLogging(ValueError):
    pass


def require_safe_provider_logging():
    # The SDK sets the groq parent logger on import for GROQ_LOG=debug.
    # isEnabledFor also accounts for explicit child levels and inheritance.
    if os.environ.get("GROQ_LOG") == "debug" or any(
        logging.getLogger(name).isEnabledFor(logging.DEBUG) for name in _SDK_LOGGER_NAMES
    ):
        raise UnsafeProviderLogging(UNSAFE_LOGGING_MESSAGE)


@contextmanager
def protect_provider_logs():
    # A controller already guards the whole run, including shutdown.
    if _controller_work.get():
        yield
        return
    require_safe_provider_logging()
    loggers = [logging.getLogger(name) for name in (*_SDK_LOGGER_NAMES, "httpx")]
    loop = asyncio.get_running_loop()
    guard_debug = loop.get_debug() or loop in _debug_guards

    def safe_record(record):
        if not _controller_work.get():
            return True
        if record.name == "httpx":
            # The installed HTTPX INFO call sites format the full request URL.
            return record.levelno != logging.INFO
        return record.levelno > logging.DEBUG

    # Filter at the originating logger, before any handler sees the record.
    # Keep the filter through provider shutdown and leave other tasks' logs alone.
    token = _controller_work.set(True)
    try:
        # Asyncio debug slow-task warnings can print the repr of a LangChain
        # task carrying a provider exception, including its response body.
        # Concurrent manual requests on the same loop can finish out of order.
        if guard_debug:
            _debug_guards[loop] = _debug_guards.get(loop, 0) + 1
            loop.set_debug(False)
        for logger in loggers:
            logger.addFilter(safe_record)
        yield
    finally:
        for logger in loggers:
            logger.removeFilter(safe_record)
        _controller_work.reset(token)
        if guard_debug:
            _debug_guards[loop] -= 1
            if not _debug_guards[loop]:
                del _debug_guards[loop]
                loop.set_debug(True)
