"""The Lakebase views for Genie (src/lakefed_ingest/lakebase_views.sql) apply the operations app's own rules: their SQL
carries the app's fragments word for word (this file), and against a real Postgres the view table_status gives every
table the state, last success, lag, SLA flag and server the app's pages give it, and ingestion_runs leaves out the
check job's records as the app does.

The Postgres tests are skipped unless LAKEFED_APP_TEST_PG names a Postgres server where the test may create and drop
its own database."""
import os
import sys
import uuid
from pathlib import Path

import pytest
import queries as q

REPO = Path(__file__).resolve().parents[2]
VIEWS_SQL = (REPO / "src" / "lakefed_ingest" / "lakebase_views.sql").read_text()
URI = os.environ.get("LAKEFED_APP_TEST_PG")
needs_pg = pytest.mark.skipif(not URI, reason="LAKEFED_APP_TEST_PG not set")


def _flat(sql: str) -> str:
    return " ".join(sql.split())


@pytest.mark.parametrize("name", ["LAST_SUCCESS", "SLA_BREACHED", "SERVER", "DATABASE_CHECK_JOIN", "TABLE_STATE"])
def test_the_views_carry_the_apps_rules_word_for_word(name):
    assert _flat(getattr(q, name)) in _flat(VIEWS_SQL), f"lakebase_views.sql no longer has queries.{name}"


def test_the_runs_view_leaves_out_the_check_records_as_the_app_does():
    assert _flat(q.not_a_check("r")) in _flat(VIEWS_SQL)


def test_failing_since_looks_back_as_far_as_the_apps_failing_tables_list():
    assert _flat(f"now() - make_interval(days => {q.FAILING_WINDOW_DAYS})") in _flat(VIEWS_SQL)


def test_the_jobs_of_a_group_leave_out_removed_groups_and_deleted_jobs():
    assert _flat("where m.removed_at is null and s.deleted_at is null") in _flat(VIEWS_SQL)


# ---- against Postgres ---------------------------------------------------------------------------------------------

@pytest.fixture
def pg():
    psycopg = pytest.importorskip("psycopg")
    engine = str(REPO / "src" / "lakefed_ingest")
    if engine not in sys.path:
        sys.path.insert(0, engine)
    import state_store
    name = f"lakefed_app_views_{uuid.uuid4().hex[:8]}"
    admin = psycopg.connect(URI, autocommit=True)
    admin.execute(f"create database {name}")
    conn = psycopg.connect(psycopg.conninfo.make_conninfo(URI, dbname=name), autocommit=True)
    try:
        store = state_store.StateStore(conn)
        store.migrate((REPO / "src/lakefed_ingest/lakebase_schema.sql").read_text())
        store.apply_views(VIEWS_SQL)
        yield conn
    finally:
        conn.close()
        admin.execute(f"drop database {name}")
        admin.close()


def _add(conn, table, *, enabled=True, sla=None, host="Host-A", port=1433, connection=None, remote=False,
         src_type="sqlserver", load_type="ct", created_minutes_ago=0):
    return conn.execute(
        "insert into lakefed_ingest.control (task_collection, src_type, src_host, src_port, secret_key, src_connection, "
        "use_remote_query, src_database, src_schema, src_table, sink_catalog, sink_schema, sink_table, primary_key, "
        "select_list, task_enabled, freshness_sla_minutes, load_type, created_at) values ('sales', %s, %s, %s, %s, %s, "
        "%s, 'db1', 'dbo', %s, 'm', 'l', %s, 'id', 'id', %s, %s, %s, now() - make_interval(mins => %s)) returning id",
        (src_type, host, port, None if connection and not host else "k1", connection, remote, table, table, enabled, sla,
         load_type, created_minutes_ago)).fetchone()[0]


def _checkpoint(conn, control_id, *, strategy="ct", phase="incremental", status="ok", position="100",
                success_minutes_ago=None, detail=None):
    conn.execute(
        "insert into lakefed_ingest.checkpoint (control_id, src_database, src_schema, src_table, strategy, position, "
        "phase, status, detail, last_success_at) values (%s, 'db1', 'dbo', 't', %s, %s, %s, %s, %s, "
        "case when %s::int is null then null else now() - make_interval(mins => %s::int) end)",
        (control_id, strategy, position, phase, status, detail, success_minutes_ago, success_minutes_ago))


def _stamp(conn, *, version, minutes_ago, source="host-a|1433|k1"):
    conn.execute("insert into lakefed_ingest.database_check (task_collection, source, src_database, checked_version, "
                 "tables, checked_at) values ('sales', %s, 'db1', %s, 1, now() - make_interval(mins => %s))",
                 (source, version, minutes_ago))


def _mixed(conn):
    """One table in each state, and the stamp cases. The database's stamp is at version 150: it covers a ct table at or
    past it, and not one behind it, a cursor table or a table still seeding. One table is read through a UC connection."""
    _checkpoint(conn, _add(conn, "current_by_stamp", sla=60), position="200", success_minutes_ago=600)
    _checkpoint(conn, _add(conn, "late_behind_stamp", sla=60), position="100", success_minutes_ago=600)
    _checkpoint(conn, _add(conn, "cursor_late", sla=60), strategy="cursor", position='{"c":1}', success_minutes_ago=600)
    _checkpoint(conn, _add(conn, "failing", sla=60), status="failed", detail="Login failed", success_minutes_ago=5)
    _checkpoint(conn, _add(conn, "seeding", sla=60), phase="seeding", position=None)
    _add(conn, "never_run", sla=60, created_minutes_ago=120)
    _checkpoint(conn, _add(conn, "disabled", enabled=False, sla=60), success_minutes_ago=600)
    _checkpoint(conn, _add(conn, "no_sla"), success_minutes_ago=6000)
    _checkpoint(conn, _add(conn, "oracle_default_port", src_type="oracle", load_type="full", port=None, sla=60),
                strategy="full", phase="loaded", position=None, success_minutes_ago=1)
    _checkpoint(conn, _add(conn, "through_uc", host=None, port=None, connection="Conn_A", remote=True, sla=60),
                strategy="full", phase="loaded", position=None, success_minutes_ago=1)
    _stamp(conn, version=150, minutes_ago=1)


def _rows(conn, sql, params=()):
    from psycopg.rows import dict_row
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, params)
        return cur.fetchall()


@needs_pg
def test_table_status_gives_every_table_the_apps_state_last_success_and_lag(pg):
    _mixed(pg)
    view = {r["control_id"]: r for r in _rows(pg, "select * from lakefed_ingest.table_status")}
    app = {}
    for server, database in {(r["source_server"], r["src_database"]) for r in view.values()}:
        for r in _rows(pg, q.database_tables_sql(), ("sales", server, database, None, "%", 1000, 0)):
            app[r["id"]] = r
    assert set(app) == set(view) and len(view) == 10
    for control_id, row in view.items():
        mine = app[control_id]
        assert (row["state"], row["last_success_at"], row["lag_minutes"], row["sla_breached"],
                row["freshness_sla_minutes"], row["phase"]) == \
               (mine["state"], mine["last_success_at"], mine["lag_min"], mine["sla_breached"], mine["sla_min"],
                mine["phase"]), mine["src_table"]
    by_name = {app[i]["src_table"]: r for i, r in view.items()}
    assert {name: r["state"] for name, r in by_name.items()} == {
        "current_by_stamp": "current", "late_behind_stamp": "late", "cursor_late": "late", "failing": "failing",
        "seeding": "first load", "never_run": "first load", "disabled": "disabled", "no_sla": "current",
        "oracle_default_port": "current", "through_uc": "current"}
    assert by_name["failing"]["last_error"] == "Login failed" and by_name["current_by_stamp"]["last_error"] is None
    assert by_name["oracle_default_port"]["source_server"] == "host-a:1521"
    assert by_name["through_uc"]["source_server"] == "conn_a"


@needs_pg
def test_table_status_counts_are_the_apps_state_counts(pg):
    _mixed(pg)
    counts = {r["state"]: r["n"] for r in _rows(
        pg, "select state, count(*) as n from lakefed_ingest.table_status where enabled group by state")}
    app = _rows(pg, q.database_states_sql())
    totals = {key: sum(r[f"state_{key}"] for r in app) for key in ("failing", "first_load", "late", "current")}
    assert totals == {"failing": counts.get("failing", 0), "first_load": counts.get("first load", 0),
                      "late": counts.get("late", 0), "current": counts.get("current", 0)}


@needs_pg
def test_table_status_names_the_jobs_that_run_the_group_now(pg):
    _add(pg, "orders")
    for name, deleted in (("Nightly", False), ("Hourly", False), ("Old", True)):
        job = pg.execute("insert into lakefed_ingest.schedule (name, cadence_minutes, deleted_at) values "
                         "(%s, 60, case when %s then now() end) returning id", (name, deleted)).fetchone()[0]
        pg.execute("insert into lakefed_ingest.schedule_member (schedule_id, task_collection) values (%s, 'sales')",
                   (job,))
    [row] = _rows(pg, "select ingestion_jobs from lakefed_ingest.table_status")
    assert row["ingestion_jobs"] == "Hourly, Nightly"


@needs_pg
def test_ingestion_runs_leaves_out_the_check_records(pg):
    for work_id, detail, status in (
            (None, None, "completed"), ("launch-1:sales", None, "failed"), ("check-77", None, "completed"),
            (None, '{"check": {"groups": 1}}', "completed"), (None, None, "cancelled")):
        pg.execute("insert into lakefed_ingest.ingest_run (task_collection, status, work_id, detail, started_at, "
                   "finished_at) values ('sales', %s, %s, %s, now() - interval '10 minutes', now())",
                   (status, work_id, detail))
    rows = _rows(pg, "select status, work_id, duration_seconds from lakefed_ingest.ingestion_runs order by run_id")
    assert [(r["status"], r["work_id"]) for r in rows] == [
        ("completed", None), ("failed", "launch-1:sales"), ("cancelled", None)]
    assert all(599 <= r["duration_seconds"] <= 601 for r in rows)
    app = _rows(pg, f"select count(*) as n from lakefed_ingest.ingest_run where {q.not_a_check()}")
    assert app[0]["n"] == len(rows)


def _event(conn, control_id, status, days_ago, run_id, error=None):
    conn.execute("insert into lakefed_ingest.ingest_event (run_id, task_collection, control_id, src_database, src_schema, "
                 "src_table, status, started_at, finished_at, error) values (%s, 'sales', %s, 'db1', 'dbo', 't', %s, "
                 "now() - make_interval(days => %s::int), now() - make_interval(days => %s::int), %s)",
                 (run_id, control_id, status, days_ago, days_ago, error))


@needs_pg
def test_failing_since_and_the_failure_counts_are_the_apps_failing_tables_list(pg):
    since_ok = _add(pg, "failing_after_a_success", sla=60)
    _checkpoint(pg, since_ok, status="failed", detail="boom", success_minutes_ago=6000)
    for status, days, run, error in (("failed", 10, 1, "old"), ("ok", 6, 2, None), ("failed", 5, 3, "a"),
                                     ("failed", 4, 3, "b"), ("failed", 2, 4, "x" * 3000 + " latest")):
        _event(pg, since_ok, status, days, run, error)
    never_ok = _add(pg, "never_succeeded", sla=60)
    _checkpoint(pg, never_ok, status="failed", detail="missing", position=None, phase="seeding")
    for days, run in ((40, 5), (20, 6), (1, 7)):                 # the 40-day-old one is outside the window
        _event(pg, never_ok, "failed", days, run)
    off = _add(pg, "disabled_after_failing", enabled=False, sla=60)
    _checkpoint(pg, off, status="failed", detail="an old failure")
    _event(pg, off, "failed", 1, 9, "an old failure")
    healthy = _add(pg, "healthy", sla=60)
    _checkpoint(pg, healthy, success_minutes_ago=1)
    _event(pg, healthy, "failed", 3, 8)                          # an old failure on a table that isn't failing now
    view = {r["control_id"]: r for r in _rows(pg, "select control_id, state, failing_since, failures, failed_runs, "
                                                  "last_error from lakefed_ingest.table_status")}
    raw = _rows(pg, q.failing_tables_sql(), (["sales"],))
    app = {r["control_id"]: r for r in raw}
    shown = {r["control_id"]: r for r in q.failing_table_rows(raw)}
    assert set(app) == {since_ok, never_ok}
    for control_id, row in app.items():
        assert (view[control_id]["failing_since"], view[control_id]["failures"], view[control_id]["failed_runs"]) == \
               (row["failing_since"], row["failures"], row["runs"])
        assert view[control_id]["last_error"] == shown[control_id]["message"]     # what the app's list shows
    assert view[since_ok]["last_error"] == ("x" * 3000 + " latest")[:2000]      # the latest failure, cut as the app cuts it
    assert view[never_ok]["last_error"] == "missing"                           # no error recorded: the checkpoint note
    assert (view[off]["state"], view[off]["last_error"], view[off]["failures"]) == ("disabled", None, None)
    assert (view[since_ok]["failures"], view[since_ok]["failed_runs"]) == (3, 2)
    assert (view[never_ok]["failures"], view[never_ok]["failed_runs"]) == (2, 2)
    assert (view[healthy]["failing_since"], view[healthy]["failures"], view[healthy]["failed_runs"]) == (None, None, None)
