"""Stable error codes: one catalog, one classifier, one record per failure.

A failure is identified by a code (``IW_...``) that is never renamed, not by its message text, which changes with
Spark, the drivers and this engine. Each code says who fixes it (``owner``), whether trying the same load again can
succeed with nobody changing anything (``retryable``), a one-line ``title`` for a person, and an ``action``: the
next step, for an agent and a person, with ``{param}`` placeholders. ``params`` names the structured fields a
failure of that code carries: names and identifiers (a host, a table, a secret key's name), never a secret value.

``classify`` runs once per failure: an engine error raised with a code (``CodedError``) keeps it; any other error is
matched by condition, SQLSTATE or vendor error code, and by message text last. The same record goes to
``ingest_event.error_code`` / ``error_params``, the run's error, ``ingest_run.detail.error_codes`` and the app.
``docs/errors.md`` and ``docs/errors.json`` (and the app's copy of the json) are generated from ``CATALOG`` by
``tools/generate_error_docs.py``; tests/error_codes_test.py fails when they differ.

``retryable`` is a fact about the code and is not what ``table_retry`` decides inside a run (that stays
``error_kind``, kept beside the code): a lost lock is retryable, since the next run redoes the table, but never
within the run that lost it. Pure Python; unit-tested in tests/error_codes_test.py.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Tuple

import ct_engine
import table_retry

PREFIX = "IW_"
DOC = "docs/errors.md"
OWNERS = ("source", "target", "state_db", "engine", "config")
# How many characters a param value keeps: a value is a name or an identifier, so a longer one is an error text
# that doesn't belong in a param.
PARAM_CHARS = 200


@dataclass(frozen=True)
class ErrorCode:
    code: str
    owner: str
    retryable: bool
    title: str
    action: str
    params: Tuple[str, ...] = ()

    @property
    def doc(self) -> str:
        """Where the code is explained: its heading in docs/errors.md (GitHub lowercases a heading for its anchor)."""
        return f"{DOC}#{self.code.lower()}"


def _c(code, owner, retryable, title, action, params=()) -> ErrorCode:
    return ErrorCode(code, owner, retryable, title, action, tuple(params))


# Context a caller can give (``context_of``) and values read from the error itself (``_extracted``): the only
# names a code's params may use.
PARAM_NAMES = ("collection", "source", "database", "table", "sink", "login_ref", "src_type", "load_type",
               "sqlstate", "vendor_code", "condition")

CATALOG: Tuple[ErrorCode, ...] = (
    _c("IW_LOCK_LOST", "engine", True,
       "The run lost its collection lock and stopped writing.",
       "Nothing to change: the next run redoes {table}. If it repeats, check that the Lakebase instance is running "
       "and not restarting; the run's detail.lock_lost says why the lock connection dropped.", ["table"]),
    _c("IW_COLLECTION_BUSY", "engine", True,
       "Another run holds this collection.",
       "Wait for the run of {collection} to finish, then start this one again; the check job finds the work again on "
       "its next cycle.", ["collection"]),
    _c("IW_SOURCE_UNREACHABLE", "source", True,
       "The source could not be reached, or dropped the connection.",
       "Check that {source} is running and reachable from the compute (network path, firewall, DNS and the TLS "
       "certificate), then run again; the load resumes from its checkpoint.", ["source", "sqlstate", "vendor_code"]),
    _c("IW_SOURCE_LOGIN_FAILED", "source", False,
       "The source refused the login.",
       "Check the credentials in {login_ref} for {source}: the password may have changed or expired, or the login "
       "may be locked or disabled. Fix it, then run again.", ["source", "login_ref", "sqlstate", "vendor_code"]),
    _c("IW_SOURCE_PERMISSION_DENIED", "source", False,
       "The source login lacks a permission it needs.",
       "Grant the login for {source} the permission the error names (SELECT on {table}, and VIEW CHANGE TRACKING for "
       "a Change Tracking table), then run again.", ["source", "table", "sqlstate", "vendor_code"]),
    _c("IW_SOURCE_OBJECT_MISSING", "source", False,
       "A database, table or column was not found at the source.",
       "Check that {table} exists in {database} at {source} and that the login can see it; correct src_schema, "
       "src_table or select_list on its control row, then run again.",
       ["source", "database", "table", "sqlstate", "vendor_code"]),
    _c("IW_SOURCE_THROTTLED", "source", True,
       "The source is busy, or is limiting connections or requests.",
       "Run again later. If it repeats, lower the job's parallelism or max_queries_per_source, or raise the "
       "connection limit at {source}.", ["source", "sqlstate", "vendor_code"]),
    _c("IW_CT_DISABLED", "source", False,
       "Change Tracking is off at the source.",
       "Enable Change Tracking on {database} and on {table} at {source}; the table then re-seeds.",
       ["source", "database", "table"]),
    _c("IW_CT_RETENTION_LAPSED", "source", True,
       "Change Tracking retention passed the table's checkpoint.",
       "No action needed: {table} is queued for a reseed. To avoid it, run more often than the Change Tracking "
       "retention period, or lengthen the retention at the source.", ["table"]),
    _c("IW_SCHEMA_DRIFT", "target", False,
       "The data or its columns no longer fit the target table.",
       "Compare the columns of {table} at the source with {sink}. Reseed the table after a schema change, or fix "
       "select_list and the target's columns.", ["table", "sink", "condition"]),
    _c("IW_TARGET_PERMISSION_DENIED", "target", False,
       "The identity that runs the job lacks a permission on the target.",
       "Grant that identity USE CATALOG, USE SCHEMA and MODIFY on {sink} in Unity Catalog, then run again.",
       ["sink", "condition"]),
    _c("IW_TARGET_WRITE_CONFLICT", "target", True,
       "Another write changed the target table at the same time.",
       "Run again. If it repeats, check that no other job or user writes {sink}, or lower the number of databases "
       "that write one shared target at once.", ["sink", "condition"]),
    _c("IW_TARGET_TABLE_MISSING", "target", True,
       "The target table, or a staging table the load uses, was not found.",
       "Run again: a missing target makes the next run reseed the table. If it repeats, check that nothing drops or "
       "renames {sink} (or its staging table) while a run is going.", ["sink", "condition"]),
    _c("IW_SOURCE_CONNECTION_CONFIG", "config", False,
       "The source's host name or TLS certificate is wrong, so no connection can be made.",
       "Check src_host on the control row for {source}: the name must resolve from the compute. If the host is right, "
       "its TLS certificate is not trusted: install its certificate chain on the compute, or set the job parameter "
       "trust_server_certificate, then run again.", ["source"]),
    _c("IW_LOGIN_ACCESS_DENIED", "config", False,
       "The identity that runs the job may not read the source's login.",
       "Grant that identity READ on the secret scope that holds {login_ref} (or, for a row that reads through a Unity "
       "Catalog connection, USE CONNECTION on {login_ref}), then run again.", ["login_ref"]),
    _c("IW_STATE_DB_UNAVAILABLE", "state_db", True,
       "The Lakebase state database was not available.",
       "Check that the Lakebase instance is running and that the job's identity can connect to it, then run again. "
       "Checkpoints move only after a commit, so no data is lost or repeated.", ["sqlstate"]),
    _c("IW_STATE_DB_BUSY", "state_db", True,
       "A statement on the Lakebase state database timed out, waited too long for a lock, or lost a deadlock.",
       "Run again. If it repeats, look for a long-running session or a heavy app write that holds locks on the "
       "state database at the same time as the run.", ["sqlstate"]),
    _c("IW_RUN_ABANDONED", "engine", True,
       "The run ended before this table finished.",
       "Nothing in the table failed: its checkpoint did not move, so the next run loads it again. If runs keep "
       "ending this way, read the run's detail and the cluster's events for why it stopped.", []),
    _c("IW_UNSUPPORTED", "config", False,
       "This combination of source type and load type is not supported.",
       "Change load_type or src_type on the control row of {table} to a supported pair (docs/how-it-works.md lists "
       "them), then run again.", ["table", "src_type", "load_type"]),
    _c("IW_CANCELLED", "engine", True,
       "The run or the table's load was cancelled.",
       "Nothing failed. Start the run again when the load should go on.", []),
    _c("IW_DRIVER_OUT_OF_MEMORY", "engine", False,
       "The cluster's driver ran out of memory.",
       "Lower the job's parallelism or its seed budget (max_seeds_per_run), or use a cluster with a larger driver, "
       "then run again.", []),
    _c("IW_UNCLASSIFIED", "engine", False,
       "A failure no rule recognises.",
       "Read the error text on the event. If it repeats, report it with that text so the catalog gets a code for it.",
       ["condition"]),
)
BY_CODE: Dict[str, ErrorCode] = {c.code: c for c in CATALOG}
UNCLASSIFIED = "IW_UNCLASSIFIED"
# What a failure recorded as cancelled is classified from: a run that is stopping cancels the tables it fails, whatever
# their own errors say.
CANCEL_ERROR = table_retry.CANCELLATION_MARKERS[0]


class CodedError(RuntimeError):
    """An error the engine raises itself, with the code it already knows, so nothing re-reads its text."""

    def __init__(self, code: str, message: str, **params):
        if code not in BY_CODE:
            raise ValueError(f"unknown error code {code!r}")
        super().__init__(f"[{code}] {message}")    # a run's error leads with its code, as a Databricks error does
        self.code, self.params = code, params


@dataclass(frozen=True)
class Failure:
    """The record of one failure: its code and the params it carries."""
    code: str
    params: Dict[str, str]

    @property
    def spec(self) -> ErrorCode:
        return BY_CODE[self.code]

    @property
    def retryable(self) -> bool:
        return self.spec.retryable

    @property
    def owner(self) -> str:
        return self.spec.owner

    def action(self, params: Optional[Dict[str, str]] = None) -> str:
        """The code's next step with this failure's params (or the given ones) filled in; a param it doesn't have
        shows as <name>."""
        return self.spec.action.format_map(_Placeholders(self.params if params is None else params))

    def params_json(self) -> Optional[str]:
        """For ``ingest_event.error_params``; None when there are none (the column stays null)."""
        return json.dumps(self.params, sort_keys=True) if self.params else None


def shared_params(failures: List[Failure]) -> Dict[str, str]:
    """The params every one of these failures has, with the same value: all a next step for the whole group may name.
    A secret key or host that only the first failure carries would be wrong for the rest."""
    first, *rest = (f.params for f in failures)
    return {k: v for k, v in first.items() if all(p.get(k) == v for p in rest)}


class _Placeholders(dict):
    def __missing__(self, key):
        return f"<{key}>"


def _source_of(cfg: dict) -> Optional[str]:
    try:
        return ct_engine.source_key(cfg).split(":", 1)[1]    # "host:db1:1433" -> "db1:1433", "connection:c" -> "c"
    except Exception:    # a row with no source named yet: the code simply carries no source
        return None


def context_of(cfg: Optional[dict]) -> Dict[str, str]:
    """The names of a control row that a code's params may carry. Never the secret: ``login_ref`` is the name of the
    secret key (or of the Unity Catalog connection) the login is read from."""
    if not cfg:
        return {}
    schema, table, database = cfg.get("src_schema"), cfg.get("src_table"), cfg.get("src_database")
    values = {
        "collection": cfg.get("task_collection"),
        "source": _source_of(cfg),
        "database": database,
        "table": f"{database}.{schema}.{table}" if table else None,
        "sink": ".".join(str(cfg[k]) for k in ("sink_catalog", "sink_schema", "sink_table") if cfg.get(k)) or None,
        "login_ref": cfg.get("src_connection") if ct_engine.uses_remote_query(cfg) else cfg.get("secret_key"),
        "src_type": cfg.get("src_type"),
        "load_type": cfg.get("load_type"),
    }
    return {k: str(v) for k, v in values.items() if v}


_SQLSTATE = re.compile(r"SQLSTATE:?\s*([0-9A-Z]{5})\b")
_DRIVER_STATE = re.compile(r"\bstate=([0-9A-Z]{5})\b")
_VENDOR_CODE = re.compile(r"\bcode=(\d+)|\bORA-(\d{5})")
_CONDITION = re.compile(r"\[([A-Z][A-Z0-9_]*(?:\.[A-Z0-9_]+)*)\]")
_VENDOR_NUMBER = re.compile(r"\bcode=(\d+)")


def _extracted(text: str) -> Dict[str, str]:
    out = {}
    state = _SQLSTATE.search(text) or _DRIVER_STATE.search(text)
    if state:
        out["sqlstate"] = state.group(1)
    vendor = _VENDOR_CODE.search(text)
    if vendor:
        out["vendor_code"] = vendor.group(1) or f"ORA-{vendor.group(2)}"
    condition = next((m for m in _CONDITION.findall(text) if not m.startswith(PREFIX)), None)
    if condition:
        out["condition"] = condition
    return out


# --- the rules: most specific first; the first that matches names the code ---------------------------------------
_LOGIN_TEXT = ("Login failed for user", "ORA-01017", "ORA-28000", "ORA-01045", "password authentication failed",
               "Access denied for user")
_LOGIN_CODES = {18456}
_PERMISSION_TEXT = ("permission was denied", "VIEW CHANGE TRACKING permission", "ORA-01031", "command denied to user",
                    "permission denied for")
_PERMISSION_CODES = {229, 230, 297, 300}
_TARGET_PERMISSION_TEXT = ("INSUFFICIENT_PERMISSIONS", "PERMISSION_DENIED")
# A denial on the secret scope or the Unity Catalog connection that holds the source's login is the job identity's
# access to the login, whatever the error class says, and granting it MODIFY on the target would fix nothing.
_LOGIN_ACCESS_DENIED = re.compile(r"\b(?:on|secret) scope\b|\bUSE CONNECTION\b|\bon Connection\b", re.IGNORECASE)
# Spark's condition for a table it can't find. Source reads go over JDBC, whose errors carry the driver's text (listed
# above), so this one is the engine's own target or staging table.
_TARGET_MISSING_TEXT = ("TABLE_OR_VIEW_NOT_FOUND",)
_OBJECT_TEXT = ("Invalid object name", "Invalid column name", "Cannot open database", "source table not found",
                "ORA-00942", "Unknown database", "Unknown column")
_OBJECT_CODES = {208, 207, 4060}
_OBJECT_MISSING = re.compile(r"\b(?:relation|column|table|database|schema)\b[^\n]{0,200}(?:does not exist|doesn't exist)",
                             re.IGNORECASE)
_DRIFT_TEXT = ("DELTA_FAILED_TO_MERGE_FIELDS", "DELTA_SCHEMA_CHANGE", "UNRESOLVED_COLUMN", "CAST_INVALID_INPUT",
               "DATATYPE_MISMATCH")
_THROTTLED_TEXT = ("too many clients", "Too many connections", "TEMPORARILY_UNAVAILABLE", "Too many requests",
                   "REQUEST_LIMIT_EXCEEDED")
_THROTTLED_CODES = {40501, 10928, 10929, 49918, 49919, 49920, 1205}
_SQLSTATE_THROTTLED = re.compile(r"(?:SQLSTATE:?\s*|state=)(?:53300|40001|40P01|57014)\b")
# What load_strategies.unsupported_reason and source_adapters.get_adapter say of a pair or a type the engine has no
# implementation of.
_UNSUPPORTED_TEXT = ("is not supported for src_type", "is not implemented yet", "unsupported load_type",
                     "unsupported src_type")
_COLLECTION_BUSY_TEXT = ("is being swept by another run",)
_UNREACHABLE_CODES = {40613, 40197, 233, 10053, 10054, 10060}
# A wrong host name or an untrusted certificate fails every run until someone changes it (table_retry._PERMANENT).
_CONNECTION_CONFIG_TEXT = ("PKIX path building failed", "UnknownHostException")
_SQLSTATE_UNREACHABLE = re.compile(r"(?:SQLSTATE:?\s*|state=)(?:08[0-9A-Z]{3}|57P01|57P03)\b")
_SQLSTATE_LOGIN = re.compile(r"(?:SQLSTATE:?\s*|state=)28[0-9A-Z]{3}\b")
_SQLSTATE_PERMISSION = re.compile(r"(?:SQLSTATE:?\s*|state=)42501\b")
_SQLSTATE_OBJECT = re.compile(r"(?:SQLSTATE:?\s*|state=)(?:42P01|42S02|42703|42S22|3D000)\b")
_SQLSTATE_DRIFT = re.compile(r"(?:SQLSTATE:?\s*|state=)22[0-9A-Z]{3}\b")


def _any(text: str, markers: Iterable[str]) -> bool:
    return any(m in text for m in markers)


# psycopg raises these as OperationalError, whose subclasses also cover a statement that timed out, a lock it could
# not get and a deadlock: the state database is up and busy, not unavailable.
_STATE_DB_BUSY_SQLSTATES = ("57014", "55P03", "40P01", "40001")
# A connection exception (08), the server shutting down or starting (57P01 to 57P03) or out of connections (53300).
_STATE_DB_DOWN_SQLSTATES = ("08", "57P01", "57P02", "57P03", "53300")


def _state_db_code(exc: BaseException) -> Optional[Tuple[str, Dict[str, str]]]:
    """The code and params when the state database's driver (psycopg) says it is unreachable or busy, else None (its
    other errors, a constraint or a missing column, are not the database's availability). A connection failure from
    libpq arrives as an OperationalError with no SQLSTATE; one with a SQLSTATE is read by that."""
    for e in table_retry._chain(exc):
        classes = {c.__name__ for c in type(e).__mro__ if c.__module__.split(".")[0] == "psycopg"}
        if not classes:
            continue
        sqlstate = str(getattr(e, "sqlstate", None) or "")
        params = {"sqlstate": sqlstate} if sqlstate else {}
        if sqlstate in _STATE_DB_BUSY_SQLSTATES:
            return "IW_STATE_DB_BUSY", params
        if "InterfaceError" in classes or (
                "OperationalError" in classes and (not sqlstate or sqlstate.startswith(_STATE_DB_DOWN_SQLSTATES))):
            return "IW_STATE_DB_UNAVAILABLE", params
        if sqlstate.startswith(_STATE_DB_DOWN_SQLSTATES):
            return "IW_STATE_DB_UNAVAILABLE", params
    return None


def _code_for(text: str, codes: set) -> str:
    if table_retry.LOCK_LOST_MARKER in text:
        return "IW_LOCK_LOST"
    if _any(text, table_retry.CANCELLATION_MARKERS):
        return "IW_CANCELLED"
    if _any(text, ("OutOfMemoryError", "DRIVER_OOM")):
        return "IW_DRIVER_OUT_OF_MEMORY"
    if ct_engine.RETENTION_LAPSED_MARKER in text:
        return "IW_CT_RETENTION_LAPSED"
    if _any(text, (ct_engine.CT_NOT_ENABLED_MSG, ct_engine.CT_TABLE_NOT_ENABLED_MSG)):
        return "IW_CT_DISABLED"
    if _any(text, _COLLECTION_BUSY_TEXT):
        return "IW_COLLECTION_BUSY"
    if _any(text, _UNSUPPORTED_TEXT):
        return "IW_UNSUPPORTED"
    if _any(text, _TARGET_PERMISSION_TEXT):
        return "IW_LOGIN_ACCESS_DENIED" if _LOGIN_ACCESS_DENIED.search(text) else "IW_TARGET_PERMISSION_DENIED"
    if _any(text, ct_engine._CONFLICT_MARKERS):
        return "IW_TARGET_WRITE_CONFLICT"
    # A refused login arrives wrapped in the same FAILED_JDBC.CONNECTION error as a dropped connection, so the
    # login rules come before the connection ones.
    if _any(text, _LOGIN_TEXT) or codes & _LOGIN_CODES or _SQLSTATE_LOGIN.search(text):
        return "IW_SOURCE_LOGIN_FAILED"
    if _any(text, _CONNECTION_CONFIG_TEXT):
        return "IW_SOURCE_CONNECTION_CONFIG"
    if _any(text, _PERMISSION_TEXT) or codes & _PERMISSION_CODES or _SQLSTATE_PERMISSION.search(text):
        return "IW_SOURCE_PERMISSION_DENIED"
    # Spark's own conditions come before the SQLSTATE rules of the source: error_text adds the condition's SQLSTATE
    # (TABLE_OR_VIEW_NOT_FOUND and UNRESOLVED_COLUMN both end in a 42xxx state that _SQLSTATE_OBJECT matches).
    if _any(text, _TARGET_MISSING_TEXT):
        return "IW_TARGET_TABLE_MISSING"
    if _any(text, _DRIFT_TEXT) or table_retry._PERMANENT_CLASS.search(text):
        return "IW_SCHEMA_DRIFT"
    if (_any(text, _OBJECT_TEXT) or codes & _OBJECT_CODES or _OBJECT_MISSING.search(text)
            or _SQLSTATE_OBJECT.search(text)):
        return "IW_SOURCE_OBJECT_MISSING"
    if _SQLSTATE_DRIFT.search(text):
        return "IW_SCHEMA_DRIFT"
    if (_any(text, _THROTTLED_TEXT) or codes & _THROTTLED_CODES or _SQLSTATE_THROTTLED.search(text)
            or table_retry._DEADLOCK.search(text)):
        return "IW_SOURCE_THROTTLED"
    if (_any(text, table_retry._TRANSIENT) or codes & _UNREACHABLE_CODES
            or _SQLSTATE_UNREACHABLE.search(text) or table_retry._SQLSERVER_FETCH_ABORTED.search(text)):
        return "IW_SOURCE_UNREACHABLE"
    return UNCLASSIFIED


def tag(exc: BaseException, failure: Failure) -> BaseException:
    """Remember a failure's classification on its exception, so a result built from the exception's text later
    (a worker's result record, a run's error) keeps the code it was given from the exception itself."""
    try:
        exc.iw_failure = failure
    except AttributeError:      # an exception type with no __dict__
        pass
    return exc


def tagged(exc: BaseException) -> Optional[Failure]:
    return getattr(exc, "iw_failure", None)


_CARRIED = re.compile(r"\[(IW_[A-Z0-9_]+)\]")


def classify(error, cfg: Optional[dict] = None) -> Failure:
    """The code and params of a failure. ``error`` is the exception (read with its causes, SQLSTATE and Spark error
    class, as ``table_retry.classify`` reads it) or its recorded text; ``cfg`` is the control row it happened on, the
    source of the params that name things. A failure that already carries its code (a ``CodedError``, a tagged
    exception, or text that starts with ``[IW_...]`` as a run's error does) keeps it."""
    exc = error if isinstance(error, BaseException) else None
    if exc is not None and tagged(exc) is not None:
        return tagged(exc)
    if exc is not None:
        coded = next((e for e in table_retry._chain(exc) if isinstance(e, CodedError)), None)
        text = table_retry.error_text(exc)
        if coded is not None:
            return _failure(coded.code, text, cfg, coded.params)
        state_db = _state_db_code(exc)
        if state_db is not None:
            return _failure(state_db[0], text, cfg, state_db[1])
    else:
        text = str(error or "")
    carried = next((c for c in _CARRIED.findall(text) if c in BY_CODE), None)
    if carried:
        return _failure(carried, text, cfg)
    codes = {int(c) for c in _VENDOR_NUMBER.findall(text)}
    return _failure(_code_for(text, codes), text, cfg)


def _failure(code: str, text: str, cfg: Optional[dict], given: Optional[dict] = None) -> Failure:
    known = {**context_of(cfg), **_extracted(text), **{k: str(v) for k, v in (given or {}).items()}}
    params = {name: known[name][:PARAM_CHARS] for name in BY_CODE[code].params if name in known}
    return Failure(code, params)


def classify_for_record(error, cfg: Optional[dict] = None) -> Tuple[str, Optional[str]]:
    """(code, params JSON) as ``ingest_event`` stores them."""
    failure = classify(error, cfg)
    return failure.code, failure.params_json()


# --- the run's own error and its counts -------------------------------------------------------------------------

def counts(failures: Iterable[Failure]) -> Dict[str, int]:
    """Failed tables per code, most first (``ingest_run.detail.error_codes``)."""
    tally: Dict[str, int] = {}
    for f in failures:
        tally[f.code] = tally.get(f.code, 0) + 1
    return dict(sorted(tally.items(), key=lambda kv: -kv[1]))


def headline(failures: List[Failure], what: str) -> str:
    """How a run's error starts, as a Databricks error message leads with its condition: the code of most of the
    failures in brackets, what failed, the code's title and next step (filled in with the params all such failures
    share, the rest showing as <name>), and where it is explained. With more than one code the others follow with their counts."""
    tally = counts(failures)
    lead = next(iter(tally))
    leading = [f for f in failures if f.code == lead]
    first = leading[0]
    others = "".join(f", {c} {n}" for c, n in list(tally.items())[1:])
    mixed = f" ({lead} {tally[lead]}{others})" if others else ""
    return f"[{lead}] {what}{mixed}: {first.spec.title} {first.action(shared_params(leading))} See {first.spec.doc}"


# --- the generated documents -------------------------------------------------------------------------------------

def catalog_json() -> str:
    """docs/errors.json, for agents (and the app's own copy, which reads the same fields)."""
    rows = [{"code": c.code, "owner": c.owner, "retryable": c.retryable, "title": c.title, "action": c.action,
             "params": list(c.params), "doc": c.doc} for c in CATALOG]
    return json.dumps({"codes": rows}, indent=2) + "\n"


def catalog_markdown() -> str:
    """docs/errors.md, for people: one section per code, its heading the code so the anchor is stable."""
    out = [
        "# Error codes", "",
        "<!-- Generated from src/lakefed_ingest/error_codes.py by tools/generate_error_docs.py. Do not edit. -->", "",
        "Every failure has one stable code. The code is never renamed, so it is safe to search for, to group by and "
        "to act on; the message text is not. The code is written to `ingest_event.error_code` (with its named "
        "values in `error_params`), starts a run's error, is counted per run in `ingest_run.detail.error_codes`, and "
        "is shown by the operations app. [errors.json](errors.json) has the same list for an agent.", "",
        "- **Owner**: who fixes it: `source` (the source database or its network), `target` (the Delta target), "
        "`state_db` (Lakebase), `engine` (the run itself) or `config` (the control row or the job).",
        "- **Retryable**: `yes` when the same load can succeed on a later run with nobody changing anything. "
        "Inside one run the table retry budget decides separately (`error_kind`).",
        "- **Next step**: what to do. `{name}` is filled in from the failure's named values.", "",
        "| Code | Owner | Retryable | What it means |", "|---|---|---|---|",
    ]
    out += [f"| [`{c.code}`](#{c.code.lower()}) | {c.owner} | {'yes' if c.retryable else 'no'} | {c.title} |"
            for c in CATALOG]
    for c in CATALOG:
        out += ["", f"## {c.code}", "", c.title, "",
                f"- Owner: {c.owner}", f"- Retryable: {'yes' if c.retryable else 'no'}",
                f"- Named values: {', '.join(f'`{p}`' for p in c.params) if c.params else 'none'}",
                f"- Next step: {c.action}"]
    return "\n".join(out) + "\n"
