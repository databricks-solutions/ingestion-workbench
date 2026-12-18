"""The engine's one logger: every module logs under ``ingestion_workbench``, every line has one format.

A notebook calls ``setup`` once; a module only asks for its child logger::

    import iw_log
    log = iw_log.get("ct_engine")
    log.info("[seed] dbo.orders: 4 partitions")

The line is ``time LEVEL logger run=<run_id> thread=<thread> [tag] message``. Keep the bracket tag first, so searches
written for the old print lines still match. Named ``iw_log`` and not ``log`` because the notebooks import their
modules by bare name.
"""

from __future__ import annotations

import logging
import re
import sys
import time

ROOT = "ingestion_workbench"
FORMAT = "%(asctime)s %(levelname)s %(name)s run=%(run_id)s thread=%(threadName)s %(message)s"

# One run per notebook process, shared by its worker threads. A contextvar would not do: the thread pools'
# workers start with an empty context and would log run=-.
_run = {"id": "-"}


class _Formatter(logging.Formatter):
    """The time with milliseconds and the zone (2026-12-16T14:54:09.123+0000): strftime has no milliseconds, and
    many tables log in the same second, so seconds alone lose their order."""

    def formatTime(self, record, datefmt=None):
        moment = self.converter(record.created)
        return f"{time.strftime('%Y-%m-%dT%H:%M:%S', moment)}.{int(record.msecs):03d}{time.strftime('%z', moment)}"


class _StdoutNow(logging.StreamHandler):
    """Writes to ``sys.stdout`` as it is when the line is emitted, so a notebook's output cell and pytest's capsys
    both get it, whatever replaced stdout after ``setup``."""

    @property
    def stream(self):
        return sys.stdout

    @stream.setter
    def stream(self, _value):
        pass


class _RunId(logging.Filter):
    def filter(self, record):
        record.run_id = _run["id"]
        return True


def setup(level: str = "INFO", run_id="-") -> logging.Logger:
    """Called once by each notebook, never by a module. Safe to call again: it only changes the level and the run id
    (a notebook that has not opened its run yet logs run=-, and calls it again once it has). The level is a job
    parameter typed by a person: any case is accepted, blank means INFO, and a name that is no level falls back to
    INFO with a WARNING naming it, since a diagnostic knob must never fail a run before its record is opened."""
    _run["id"] = str(run_id or "-")
    root = logging.getLogger(ROOT)
    name = str(level).strip().upper() or "INFO"
    unknown = not isinstance(logging.getLevelName(name), int)
    root.setLevel("INFO" if unknown else name)
    root.propagate = False      # the driver's root logger would print every line a second time
    if not any(isinstance(h, _StdoutNow) for h in root.handlers):
        handler = _StdoutNow()
        handler.addFilter(_RunId())
        handler.setFormatter(_Formatter(FORMAT))
        root.addHandler(handler)
    if unknown:
        get("iw_log").warning("[log_level] %r is not a log level (DEBUG, INFO, WARNING or ERROR); using INFO", str(level))
    return root


def job_run_id(ctx) -> str:
    """The Databricks job run id of the notebook's context: what a notebook with no run record of its own passes to
    ``setup`` as the run id, and what the ingest and check jobs record. Blank outside a job (run by hand, the context
    has none); ``setup`` shows blank as ``-``."""
    try:
        return str(ctx.jobRunId().get())
    except Exception:
        return ""


def get(component: str) -> logging.Logger:
    """The logger of one module, named after it (``ct_engine``): lines show ``ingestion_workbench.ct_engine``."""
    return logging.getLogger(f"{ROOT}.{component}")


# On a job cluster a JDBC or Spark failure is a Py4J error whose first line is generic and whose real message is the
# next one, which starts with ": ".
_PY4J_HEADER = re.compile(r"An error occurred while calling o\d+\.\w+\.")
# table_retry.describe ends the text with the deepest Java cause, which is why it is called: the line keeps it.
_CAUSE = " | caused by "


def _line(text: str, limit: int, fallback: str) -> str:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) > 1 and _PY4J_HEADER.match(lines[0]):
        lines = lines[1:]
        lines[0] = lines[0].removeprefix(":").strip() or lines[0]
    first = lines[0] if lines else fallback
    return first if len(first) <= limit else first[:limit].rstrip() + "..."


def short(error, limit: int = 300) -> str:
    """What a log line says of an error: its first line (past a Py4J header), cut at ``limit`` characters with ``...``,
    then its ``| caused by`` cause, cut the same way. A Spark or JDBC message runs to many lines of stack; the line is
    for reading, the table's recorded error and ``log.exception``'s traceback keep the rest."""
    text = str(error)
    cause_at = text.rfind(_CAUSE)
    if cause_at < 0:
        return _line(text, limit, repr(error))
    main, cause = text[:cause_at], text[cause_at + len(_CAUSE):]
    return f"{_line(main, limit, repr(error))}{_CAUSE}{_line(cause, limit, '')}"
