"""Read again on a database whose unreadable table was dropped or renamed, against a real Postgres: the database is
read once and found with a table the login can't read (can_read false), the table is dropped from the source, and
Read again reads the database under the same discovery id without it. The upsert (queries.insert_discovered_tables_sql)
never removes the row the first read wrote and the app has no DELETE, so queries.in_latest_read keeps what the latest
read wrote: the database reads back with no unreadable table, and the dropped table is no longer one of its tables.
Skipped unless LAKEFED_APP_TEST_PG names a Postgres server (see monitoring_pg_test.py)."""
import json
import os
import sys
import uuid
from pathlib import Path

import pytest
import queries as q
import warehouse_reads as wr

URI = os.environ.get("LAKEFED_APP_TEST_PG")
pytestmark = pytest.mark.skipif(not URI, reason="LAKEFED_APP_TEST_PG not set")
REPO = Path(__file__).resolve().parents[2]
JOB = "7"


@pytest.fixture()
def pg():
    psycopg = pytest.importorskip("psycopg")
    sys.path.insert(0, str(REPO / "src" / "lakefed_ingest"))
    import state_store
    name = f"lakefed_app_test_{uuid.uuid4().hex[:8]}"
    admin = psycopg.connect(URI, autocommit=True)
    admin.execute(f"create database {name}")
    conn = psycopg.connect(psycopg.conninfo.make_conninfo(URI, dbname=name), autocommit=True)
    try:
        for statement in state_store.split_sql_statements((REPO / "src/lakefed_ingest/lakebase_schema.sql").read_text()):
            conn.execute(statement)
        yield conn
    finally:
        conn.close()
        admin.execute(f"drop database {name}")
        admin.close()


def _read(conn, database: str, tables) -> None:
    """A database's read ending, as WarehouseReadStore.finish_read saves it: its tables upserted, in one transaction
    (each read its own, so its own discovered_at)."""
    rows = [tuple({"discovery_id": "d1", "src_database": database, "src_schema": "dbo", "src_table": name,
                   "select_list": "id", "primary_key": "id", "load_type": "full", "can_read": can_read}.get(c)
                  for c in wr.TABLE_COLUMNS) for name, can_read in tables]
    with conn.transaction():
        conn.execute(q.insert_discovered_tables_sql(wr.TABLE_COLUMNS, len(rows)), tuple(v for row in rows for v in row))
        conn.execute("update lakefed_ingest.discovery set status = 'ok', tables = %s, finished_at = now() "
                     "where discovery_id = 'd1' and src_database = %s", (len(rows), database))


def _databases(conn) -> list:
    """The database's line on the pages: its tables and how many of them the login can't read."""
    found = conn.execute(q.source_databases_sql("discovery"), (["d1"], "", 10, 0)).fetchall()
    return [(r[1], r[2], r[-1]) for r in found]


def _tables(conn) -> list:
    return [r[3] for r in conn.execute(q.source_rows_sql("discovery"), (["d1"],)).fetchall()]


def _discovered(conn) -> list:
    """What the register page reads of the discovery (discovered_tables_sql)."""
    from psycopg.rows import dict_row
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(q.discovered_tables_sql(), ("d1",))
        return cur.fetchall()


def test_a_database_whose_only_unreadable_table_was_dropped_clears_on_read_again(pg):
    pg.execute("insert into lakefed_ingest.discovery (discovery_id, src_type, src_connection, src_database, status, "
               "listing) values ('d1', 'sqlserver', 'sql_a', 'sales', 'running', %s)",
               (json.dumps({"via": "warehouse", "job_id": JOB}),))
    _read(pg, "sales", [("orders", True), ("secret", False)])
    assert _databases(pg) == [("sales", 2, 1)]
    # The job set the database aside as one that couldn't be read (prepare_unreadable_read_sql), and the table is
    # dropped at the source; Read again starts the same discovery row anew and the new read doesn't return it.
    pg.execute("update lakefed_ingest.discovery set status = 'failed', error = 'a table can not be read' "
               "where discovery_id = 'd1'")
    assert len(pg.execute(q.prepare_read_again_sql(), (["d1"], JOB, True, [], [])).fetchall()) == 1
    _read(pg, "sales", [("orders", True)])
    assert _databases(pg) == [("sales", 1, 0)]
    assert _tables(pg) == ["orders"]
    assert [r["src_table"] for r in _discovered(pg)] == ["orders"]


def test_a_table_the_new_read_returns_takes_its_new_answer_and_other_databases_are_left_alone(pg):
    for database in ("sales", "hr"):
        pg.execute("insert into lakefed_ingest.discovery (discovery_id, src_type, src_connection, src_database, status, "
                   "listing) values ('d1', 'sqlserver', 'sql_a', %s, 'running', %s)",
                   (database, json.dumps({"via": "warehouse", "job_id": JOB})))
        _read(pg, database, [("orders", True), ("secret", False)])
    pg.execute("update lakefed_ingest.discovery set status = 'failed' where discovery_id = 'd1' and src_database = 'sales'")
    pg.execute(q.prepare_read_again_sql(), (["d1"], JOB, False, ["sql_a"], ["sales"]))
    _read(pg, "sales", [("orders", True), ("secret", True)])    # the login was granted SELECT
    assert sorted(_databases(pg)) == [("hr", 2, 1), ("sales", 2, 0)]


def test_while_the_new_read_runs_or_if_it_fails_again_the_earlier_reads_tables_stay_as_they_were(pg):
    pg.execute("insert into lakefed_ingest.discovery (discovery_id, src_type, src_connection, src_database, status, "
               "listing) values ('d1', 'sqlserver', 'sql_a', 'sales', 'running', %s)",
               (json.dumps({"via": "warehouse", "job_id": JOB}),))
    _read(pg, "sales", [("orders", True), ("secret", False)])
    pg.execute("update lakefed_ingest.discovery set status = 'failed' where discovery_id = 'd1'")
    pg.execute(q.prepare_read_again_sql(), (["d1"], JOB, True, [], []))
    assert _databases(pg) == [("sales", 2, 1)]                  # running again, nothing written yet
    pg.execute("update lakefed_ingest.discovery set status = 'failed', error = 'timed out' where discovery_id = 'd1'")
    assert _databases(pg) == [("sales", 2, 1)]                  # the read failed again


def test_the_not_ingested_count_leaves_out_a_table_the_latest_read_no_longer_returns(pg):
    pg.execute("insert into lakefed_ingest.discovery (discovery_id, src_type, src_host, src_database, status, listing) "
               "values ('d1', 'sqlserver', 'host-a', 'sales', 'running', %s)",
               (json.dumps({"via": "warehouse", "job_id": JOB}),))
    _read(pg, "sales", [("orders", True), ("secret", False)])
    pg.execute("update lakefed_ingest.discovery set status = 'failed' where discovery_id = 'd1'")
    pg.execute(q.prepare_read_again_sql(), (["d1"], JOB, True, [], []))
    _read(pg, "sales", [("orders", True)])
    [found] = pg.execute(q.not_ingested_sql()).fetchall()
    assert (found[2], found[4]) == ("sales", 1)                 # src_database, discovered
