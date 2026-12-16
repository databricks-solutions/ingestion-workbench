"""The operations app's logging, set up once: ``CONFIG`` is the ``log_config`` main.py gives ``uvicorn.run``.

Databricks Apps shows only what the app writes to stdout and stderr, so every line (the app's, uvicorn's server lines
and uvicorn's access lines) goes to stdout in one format that names the time, level, logger, caller and request.
Other modules only call ``logging.getLogger(__name__)``; none configures logging.

``RequestContext`` is the one place that sets the caller and the request id. They live in context variables so a
line logged from a request's handler, whatever thread it runs in, carries them without passing them around; a line
logged outside a request (the background threads, start-up) carries ``-``. Uvicorn writes its access line as the app
sends the response, so the access line names the caller and request too, provided RequestContext is the outermost
layer (main.served wraps the whole app in it)."""
from __future__ import annotations

import contextvars
import logging
import os
import secrets

from starlette.datastructures import Headers

FORMAT = "%(asctime)s %(levelname)s %(name)s user=%(user)s request=%(request_id)s %(message)s"
NONE = "-"

_user: contextvars.ContextVar[str] = contextvars.ContextVar("log_user", default=NONE)
_request_id: contextvars.ContextVar[str] = contextvars.ContextVar("log_request_id", default=NONE)


def caller(headers: Headers) -> str:
    """Who the Databricks Apps proxy says made the request, "" when it names no one."""
    return (headers.get("X-Forwarded-Email") or headers.get("X-Forwarded-User") or "").strip()


class RequestContext:
    """Set the caller and a short random request id for the life of each HTTP request, for ``ContextFilter``."""

    # The first parameter is named app for the reason given on main.UploadLimit.
    def __init__(self, app):
        self.inner = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.inner(scope, receive, send)
        # Never reset afterwards: uvicorn runs each request in a task with a fresh context, so nothing leaks to
        # another request, and a reset would leave the traceback uvicorn logs after the app raises without its
        # caller and request id.
        _user.set(caller(Headers(scope=scope)) or NONE)
        _request_id.set(secrets.token_hex(4))
        await self.inner(scope, receive, send)


class ContextFilter(logging.Filter):
    """Fill ``user`` and ``request_id`` on every record. It sits on the handler, not on a logger: a logger's filter
    only sees the records logged to that logger, never those of its children."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.user = _user.get()
        record.request_id = _request_id.get()
        return True


def _level() -> str:
    """INFO, or APP_LOG_LEVEL when it names a level (an unknown name is ignored, never a failed start)."""
    wanted = os.environ.get("APP_LOG_LEVEL", "").strip().upper()
    return wanted if wanted in logging.getLevelNamesMapping() else "INFO"


def _config() -> dict:
    level = _level()
    # Not propagating: each uvicorn logger has the handler itself, so a line is written once.
    uvicorn = {"handlers": ["stdout"], "level": level, "propagate": False}
    return {
        "version": 1,
        # Module loggers (main.py's) exist before uvicorn applies this; the default would silence them.
        "disable_existing_loggers": False,
        "filters": {"context": {"()": ContextFilter}},
        "formatters": {"app": {"format": FORMAT}},
        "handlers": {"stdout": {"class": "logging.StreamHandler", "stream": "ext://sys.stdout", "formatter": "app",
                                "filters": ["context"]}},
        "root": {"handlers": ["stdout"], "level": level},
        "loggers": {"uvicorn": uvicorn, "uvicorn.error": dict(uvicorn), "uvicorn.access": dict(uvicorn)},
    }


CONFIG = _config()
