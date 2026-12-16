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
import sys

ROOT = "ingestion_workbench"
FORMAT = "%(asctime)s %(levelname)s %(name)s run=%(run_id)s thread=%(threadName)s %(message)s"
DATE_FORMAT = "%Y-%m-%dT%H:%M:%S%z"

# One run per notebook process, shared by its worker threads. A contextvar would not do: the thread pools'
# workers start with an empty context and would log run=-.
_run = {"id": "-"}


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
    (a notebook that has not opened its run yet logs run=-, and calls it again once it has)."""
    _run["id"] = str(run_id)
    root = logging.getLogger(ROOT)
    root.setLevel(level)
    root.propagate = False      # the driver's root logger would print every line a second time
    if not any(isinstance(h, _StdoutNow) for h in root.handlers):
        handler = _StdoutNow()
        handler.addFilter(_RunId())
        handler.setFormatter(logging.Formatter(FORMAT, datefmt=DATE_FORMAT))
        root.addHandler(handler)
    return root


def get(component: str) -> logging.Logger:
    """The logger of one module, named after it (``ct_engine``): lines show ``ingestion_workbench.ct_engine``."""
    return logging.getLogger(f"{ROOT}.{component}")


def short(error, limit: int = 300) -> str:
    """The error's first line, cut at ``limit`` characters (with ``...`` when cut): what a log line says of an error.
    A Spark or JDBC message runs to many lines of stack; the line is for reading, the table's recorded error and
    ``log.exception``'s traceback keep the rest."""
    lines = [line.strip() for line in str(error).splitlines() if line.strip()]
    first = lines[0] if lines else repr(error)
    return first if len(first) <= limit else first[:limit].rstrip() + "..."
