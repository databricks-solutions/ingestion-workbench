"""lakebase_views.sql against a real Postgres: the views build on the schema of lakebase_schema.sql and every view and
column has a description; applying them again changes nothing; a view whose columns changed is made anew; and a
migration to a new schema version drops them first, so a column change the views would block goes through, while a
view someone made on top of one is left alone.

Skipped unless LAKEFED_TEST_PG names a Postgres server (see state_store_pg_test.py)."""
import os
import uuid
from pathlib import Path

import pytest
import state_store as ss

URI = os.environ.get("LAKEFED_TEST_PG")
pytestmark = pytest.mark.skipif(not URI, reason="LAKEFED_TEST_PG not set")
HERE = Path(__file__).resolve().parents[1] / "src" / "lakefed_ingest"
VIEWS_SQL = (HERE / "lakebase_views.sql").read_text()


@pytest.fixture
def conn():
    psycopg = pytest.importorskip("psycopg")
    name = f"lakefed_test_{uuid.uuid4().hex[:8]}"
    admin = psycopg.connect(URI, autocommit=True)
    admin.execute(f"create database {name}")
    db = psycopg.connect(psycopg.conninfo.make_conninfo(URI, dbname=name), autocommit=True)
    try:
        ss.StateStore(db).migrate((HERE / "lakebase_schema.sql").read_text())
        yield db
    finally:
        db.close()
        admin.execute(f"drop database {name}")
        admin.close()


def _views(conn):
    return {r[0] for r in conn.execute(
        "select c.relname from pg_class c join pg_namespace n on n.oid = c.relnamespace "
        "where n.nspname = 'lakefed_ingest' and c.relkind = 'v'").fetchall()}


UNDESCRIBED = """
    select c.relname, a.attname
    from pg_class c join pg_namespace n on n.oid = c.relnamespace
    join pg_attribute a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped
    where n.nspname = 'lakefed_ingest' and c.relkind = 'v' and coalesce(col_description(c.oid, a.attnum), '') = ''
    union all
    select c.relname, null from pg_class c join pg_namespace n on n.oid = c.relnamespace
    where n.nspname = 'lakefed_ingest' and c.relkind = 'v' and coalesce(obj_description(c.oid, 'pg_class'), '') = ''
    order by 1, 2"""


def test_the_views_build_and_every_view_and_column_is_described(conn):
    store = ss.StateStore(conn)
    applied = store.apply_views(VIEWS_SQL)
    assert _views(conn) == set(ss.VIEWS)
    assert conn.execute(UNDESCRIBED).fetchall() == []
    columns = conn.execute(
        "select count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace "
        "join pg_attribute a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped "
        "where n.nspname = 'lakefed_ingest' and c.relkind = 'v'").fetchone()[0]
    assert applied == 2 * len(ss.VIEWS) + columns            # a view, its description, one per column
    oids = conn.execute("select 'lakefed_ingest.table_status'::regclass::oid").fetchone()
    assert store.apply_views(VIEWS_SQL) == applied           # re-applying is safe ...
    assert conn.execute("select 'lakefed_ingest.table_status'::regclass::oid").fetchone() == oids   # ... and keeps it
    for view in ss.VIEWS:
        conn.execute(f"select * from lakefed_ingest.{view}").fetchall()


def test_a_view_whose_columns_changed_is_made_anew(conn):
    conn.execute("create view lakefed_ingest.table_status as select 1 as old_column, 'x'::text as control_id")
    ss.StateStore(conn).apply_views(VIEWS_SQL)
    columns = [r[0] for r in conn.execute(
        "select attname from pg_attribute where attrelid = 'lakefed_ingest.table_status'::regclass and attnum > 0 "
        "order by attnum").fetchall()]
    assert columns[0] == "control_id" and "old_column" not in columns and "state" in columns


def test_a_line_break_after_view_still_gets_the_savepoint(conn):
    # Validation reads the statement with its whitespace collapsed; applying it must too, or a 42P16 would fail the
    # whole apply instead of making the view anew.
    conn.execute("create view lakefed_ingest.table_status as select 1 as old_column")
    sql = VIEWS_SQL.replace("create or replace view lakefed_ingest.table_status as",
                            "create or replace view\n    lakefed_ingest.table_status as")
    assert sql != VIEWS_SQL
    ss.StateStore(conn).apply_views(sql)
    assert "state" in [r[0] for r in conn.execute(
        "select attname from pg_attribute where attrelid = 'lakefed_ingest.table_status'::regclass and attnum > 0").fetchall()]


def test_a_bad_view_applies_nothing(conn):
    with pytest.raises(Exception, match="no_such_column"):
        ss.StateStore(conn).apply_views(
            "create or replace view lakefed_ingest.ingestion_runs as select run_id from lakefed_ingest.ingest_run;\n"
            "create or replace view lakefed_ingest.table_status as select no_such_column from lakefed_ingest.control;")
    assert _views(conn) == set()


def test_a_new_schema_version_drops_the_views_so_a_column_change_they_would_block_goes_through(conn):
    store = ss.StateStore(conn)
    store.apply_views(VIEWS_SQL)
    blocked = "alter table lakefed_ingest.control alter column src_port type bigint"
    with pytest.raises(Exception, match="used by a view"):
        with conn.transaction():
            conn.execute(blocked)
    conn.execute("delete from lakefed_ingest.schema_version")
    conn.execute("insert into lakefed_ingest.schema_version (version) values (%s)", (ss.SCHEMA_VERSION - 1,))
    store.migrate((HERE / "lakebase_schema.sql").read_text() + ";\n" + blocked + ";")
    assert _views(conn) == set()
    store.apply_views(VIEWS_SQL)                              # the setup run after it
    assert _views(conn) == set(ss.VIEWS)


def test_the_same_version_keeps_the_views(conn):
    store = ss.StateStore(conn)
    store.apply_views(VIEWS_SQL)
    store.migrate((HERE / "lakebase_schema.sql").read_text(), force=True)    # the setup job, every run
    assert _views(conn) == set(ss.VIEWS)


def test_a_view_someone_built_on_one_is_left_alone(conn):
    store = ss.StateStore(conn)
    store.apply_views(VIEWS_SQL)
    conn.execute("create view lakefed_ingest.my_late_tables as select * from lakefed_ingest.table_status "
                 "where state = 'late'")
    conn.execute("update lakefed_ingest.schema_version set version = %s", (ss.SCHEMA_VERSION - 1,))
    store.migrate((HERE / "lakebase_schema.sql").read_text())
    assert _views(conn) == {"my_late_tables", "table_status"}    # theirs, and the one it stands on
