"""SQL statements through a SQL warehouse (the Statement Execution API), for discovery through a Unity Catalog
connection: the connection test, the server's database list and the tables of the chosen databases.

The app can't open a SQL Server connection itself: Unity Catalog keeps the connection's login and lends it only to
Databricks compute, a pro or serverless SQL warehouse or a cluster. The work is plain SQL (remote_query sends a query
in SQL Server's own language through the connection), so a small serverless warehouse, which starts in seconds, does
it without a cluster or a notebook. The app runs the statements as its own service principal, which has CAN_USE on
the warehouse and USE CONNECTION on the connections (the grants job).

The warehouse is the bundle's own (WAREHOUSE_ID, from the app resource), unless the bundle's app_warehouse_id names one
of the customer's own (APP_WAREHOUSE_ID), say one that runs in their network and reaches sources serverless can't. That
one must be Pro or serverless, on version 2025.35 or above, since remote_query doesn't run on a Classic warehouse; the
grants job gives the app CAN_USE on it. Manage shows which is in use (description).

That one is the default. The person testing a source may choose another, as the SQL editor's warehouse picker offers
one (choices): a Pro or serverless warehouse the app's service principal may use, which its owner grants in the
warehouse's Permissions (Can use for the app). The choice is kept with the discovery (discovery.listing: warehouse_id,
and whether that warehouse is serverless), so its checks, its reads and the job's re-discovery all run there, and a
test is known to have run on serverless or not. ``on`` gives a warehouse's calls bound to its id.

A statement waits START_WAIT_S on the warehouse, then carries on there; the page asks again (read) until it ends, so
no request waits long and any app instance can answer."""
import os
import re
import sys
import time
from typing import List, Mapping, Optional, Tuple

import app_product
from lakebase import workspace

BUNDLES_OWN = "the bundle's own"
APP_WAREHOUSE_SETTING = "app_warehouse_id"


def chosen_warehouse(environ: Mapping[str, str]) -> Tuple[str, str]:
    """The warehouse the app's queries run on, and which setting chose it: APP_WAREHOUSE_ID (the bundle's
    app_warehouse_id) when it is set, else WAREHOUSE_ID (the bundle's own warehouse). The bundle sends it as
    "id:<app_warehouse_id>", since Databricks Apps refuses a blank env value, so "id:" alone, blank or missing all
    count as unset."""
    own = (environ.get("APP_WAREHOUSE_ID") or "").strip()
    if own.startswith("id:"):
        own = own[len("id:"):].strip()
    if own:
        return own, APP_WAREHOUSE_SETTING
    return (environ.get("WAREHOUSE_ID") or "").strip(), BUNDLES_OWN


WAREHOUSE_ID, CHOSEN_BY = chosen_warehouse(os.environ)
START_WAIT_S = 10       # the Statement Execution API takes 0, or 5 to 50 seconds
ENDED = ("SUCCEEDED", "FAILED", "CANCELED", "CLOSED")


class NotConfigured(RuntimeError):
    """The app has no SQL warehouse to run discovery on."""


def configured() -> bool:
    return bool(WAREHOUSE_ID)


def remote_query_statement(connection: str, database: str, query: str):
    """The statement that runs ``query`` on one database through a connection, and its parameters. The connection,
    the database and the query go in as parameter markers, so nothing needs escaping."""
    return ("SELECT * FROM remote_query(:conn, database => :db, query => :q)",
            [{"name": "conn", "value": connection}, {"name": "db", "value": database}, {"name": "q", "value": query}])


def start(statement: str, parameters: List[dict], wait_s: int = START_WAIT_S,
          warehouse_id: Optional[str] = None) -> dict:
    """Send a statement to the warehouse (``warehouse_id``, else the default) and wait up to wait_s for it:
    {statement_id, state, rows, error}, rows by column name once it has SUCCEEDED. With wait_s 0 it answers at once,
    and the statement carries on there."""
    from databricks.sdk.service.sql import (Disposition, ExecuteStatementRequestOnWaitTimeout, Format,
                                            StatementParameterListItem)
    if not configured():
        raise NotConfigured("no SQL warehouse is set for discovery (the app's WAREHOUSE_ID)")
    answer = workspace().statement_execution.execute_statement(
        statement=statement, warehouse_id=warehouse_id or WAREHOUSE_ID, wait_timeout=f"{wait_s}s",
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE, disposition=Disposition.INLINE,
        format=Format.JSON_ARRAY,
        parameters=[StatementParameterListItem(name=p["name"], value=p["value"]) for p in parameters],
        query_tags=app_product.query_tags("discovery"))
    return _view(answer)


def read(statement_id: str) -> dict:
    """A statement sent earlier, as start answers it."""
    return _view(workspace().statement_execution.get_statement(statement_id))


def cancel(statement_id: str) -> None:
    """Stop a statement still going (a discarded draft's read). One that has ended already is left as it is."""
    workspace().statement_execution.cancel_execution(statement_id)


def warehouse_state(warehouse_id: Optional[str] = None) -> str:
    """The warehouse's state (STARTING, RUNNING, STOPPED, ...), so the page can say it is starting; blank when it
    can't be read."""
    try:
        state = workspace().warehouses.get(warehouse_id or WAREHOUSE_ID).state
        return getattr(state, "value", state) or ""
    except Exception:
        return ""


class Bound:
    """One warehouse's calls, as this module makes them for the default one: what warehouse_reads and the background
    reader are given for a discovery that runs on its own warehouse."""
    ENDED = ENDED

    def __init__(self, warehouse_id: str):
        self.id = warehouse_id

    def start(self, statement: str, parameters: List[dict], wait_s: int = START_WAIT_S) -> dict:
        return start(statement, parameters, wait_s, self.id)

    def read(self, statement_id: str) -> dict:
        return read(statement_id)

    def cancel(self, statement_id: str) -> None:
        cancel(statement_id)

    def warehouse_state(self) -> str:
        return warehouse_state(self.id)


def on(warehouse_id: Optional[str]):
    """The calls of the warehouse a discovery chose; this module itself (the default) when it chose none or the
    default."""
    return Bound(warehouse_id) if warehouse_id and warehouse_id != WAREHOUSE_ID else sys.modules[__name__]


def calls_of(default, warehouse_id: Optional[str]):
    """The calls a discovery's statements go to: its own warehouse's (``default.on``), else ``default`` itself, the
    default warehouse's calls (this module, or what stands in for it: the app's, the background reader's, a test's)."""
    return default.on(warehouse_id) if warehouse_id else default


def not_usable(warehouse_id: str) -> str:
    """Why the app can't run on a warehouse it may not use, and what its owner does about it."""
    return (f"the app can't use SQL warehouse {warehouse_id}: its owner grants the app's service principal Can use in "
            "the warehouse's Permissions; then choose it again")


# A refusal that names a SQL warehouse, on the same line. A source's own refusal keeps its error: one about a
# connection (USE CONNECTION) or a login, whatever else its text names (_SOURCE_REFUSAL).
_NOT_PERMITTED = re.compile(r"(PERMISSION_DENIED|CAN_USE|does not have [^\n]{0,40}permission)[^\n]{0,160}\bwarehouse\b"
                            r"|\bwarehouse\b[^\n]{0,160}(PERMISSION_DENIED|CAN_USE)", re.IGNORECASE)
_SOURCE_REFUSAL = re.compile(r"\bCONNECTION\b|login failed|password", re.IGNORECASE)


def use_refused(error) -> bool:
    """Whether a statement was refused because the app may not use its warehouse. The Warehouses API lists warehouses
    the app may only view or monitor too, so this is where a warehouse without Can use shows: as the refusal
    (not_usable), not as a failed test."""
    if not error:
        return False
    if isinstance(error, BaseException) and type(error).__name__ == "PermissionDenied":
        return True                        # refused when sent: the statement never reached the source
    text = str(error)
    return bool(_NOT_PERMITTED.search(text)) and not _SOURCE_REFUSAL.search(text)


class NotOffered(ValueError):
    """A warehouse the person may not choose: the app can't use it, or remote_query doesn't run on it."""


def choice_of(found: dict, default_id: str) -> dict:
    """One warehouse (a Warehouses API list entry, as a dict) as the picker shows it: its id, name, type, whether it is
    serverless, its state, whether it is the default, and why it can't be chosen (a Classic warehouse)."""
    kind = found.get("warehouse_type") or None
    serverless = bool(found.get("enable_serverless_compute"))
    problem = None
    if kind == "CLASSIC" and not serverless:
        problem = "a Classic warehouse: remote_query runs only on Pro or serverless warehouses"
    return {"id": found.get("id"), "name": found.get("name") or found.get("id"), "type": kind, "serverless": serverless,
            "state": found.get("state"), "default": found.get("id") == default_id, "problem": problem}


def ordered_choices(found: List[dict], default_id: str) -> List[dict]:
    """The picker's warehouses: the default first, then the others that can be chosen by name, then the rest."""
    choices = [choice_of(w, default_id) for w in found if w.get("id")]
    return sorted(choices, key=lambda c: (not c["default"], c["problem"] is not None, str(c["name"]).lower()))


CHOICES_S = 60.0          # how long the list of warehouses is trusted
_choices: dict = {}


def choices() -> List[dict]:
    """The warehouses the person may run a source's test and discovery on (ordered_choices): those the app's service
    principal can see, as Databricks lists them for it; read once a minute. When a read fails, the last list read is
    kept for another minute, so a passing failure doesn't fail a test going and an outage isn't asked again on every
    call; with none, the failure is raised."""
    now = time.monotonic()
    if not _choices or now - _choices["at"] > CHOICES_S:
        try:
            found = [w.as_dict() for w in workspace().warehouses.list()]
        except Exception:
            if not _choices:
                raise
            _choices["at"] = now
            return _choices["found"]
        _choices.update(at=now, found=ordered_choices(found, WAREHOUSE_ID))
    return _choices["found"]


def chosen(requested: Optional[str]) -> Tuple[str, Optional[bool]]:
    """The warehouse a test or a discovery runs on, blank for the app's default, and whether it is serverless (None when
    that can't be read). One requested must be one the app can use that runs remote_query; raises NotOffered."""
    wanted = (requested or "").strip()
    if not wanted or wanted == WAREHOUSE_ID:
        try:
            default = next((c for c in choices() if c["id"] == WAREHOUSE_ID), None)
        except Exception:      # the list can't be read: the test still runs, its compute just isn't known
            default = None
        return "", default["serverless"] if default else None
    try:
        listed = choices()
    except Exception as e:
        raise NotOffered(f"the app can't list the SQL warehouses now, so it can't check {wanted}: "
                         f"{str(e).strip().splitlines()[0][:200] if str(e).strip() else type(e).__name__}") from e
    found = next((c for c in listed if c["id"] == wanted), None)
    if found is None:
        raise NotOffered(not_usable(wanted))
    if found["problem"]:
        raise NotOffered(f"{found['name']} is {found['problem']}")
    return wanted, found["serverless"]


def description() -> dict:
    """The warehouse the app's queries run on, for Manage to show: its id, name, type (PRO, CLASSIC), whether it is
    serverless, its state, which setting chose it, and a plain problem line when remote_query can't run on it (a
    Classic warehouse) or it can't be read. Read only: the app starts and runs whatever this says."""
    out = {"id": WAREHOUSE_ID or None, "chosen_by": CHOSEN_BY, "name": None, "type": None, "serverless": None,
           "state": None, "problem": None}
    if not WAREHOUSE_ID:
        out["problem"] = "No SQL warehouse is set (WAREHOUSE_ID is empty), so Discover runs the discovery job instead."
        return out
    try:
        found = workspace().warehouses.get(WAREHOUSE_ID)
    except Exception as e:
        reason = str(e).strip().split("\n")[0][:300].rstrip(".")
        grant = (" The grants job (lakefed_ingest_app_grants) gives the app CAN_USE on it."
                 if CHOSEN_BY == APP_WAREHOUSE_SETTING else "")
        out["problem"] = f"The warehouse can't be read: {reason}.{grant}"
        return out
    kind = getattr(found.warehouse_type, "value", found.warehouse_type) or None
    state = getattr(found.state, "value", found.state) or None
    out.update(name=found.name, type=kind, serverless=bool(found.enable_serverless_compute), state=state)
    if kind == "CLASSIC":
        out["problem"] = ("This is a Classic warehouse, and remote_query doesn't run on one: set app_warehouse_id to a "
                          "Pro or serverless warehouse on version 2025.35 or above.")
    return out


def _view(answer) -> dict:
    status = answer.status
    state = getattr(status.state, "value", status.state) if status and status.state else "PENDING"
    error = (status.error.message or "").strip().split("\n")[0] if status and status.error else None
    rows: Optional[List[dict]] = _rows(answer) if state == "SUCCEEDED" else None
    return {"statement_id": answer.statement_id, "state": state, "rows": rows, "error": error}


def _rows(answer) -> List[dict]:
    """Every row of a finished statement, by column name, its later chunks read in turn."""
    columns = [c.name for c in answer.manifest.schema.columns]
    data = answer.result
    rows = list(data.data_array or []) if data else []
    following = data.next_chunk_index if data else None
    while following is not None:
        data = workspace().statement_execution.get_statement_result_chunk_n(answer.statement_id, following)
        rows += data.data_array or []
        following = data.next_chunk_index
    return [dict(zip(columns, row)) for row in rows]
