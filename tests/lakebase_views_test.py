"""The form of lakebase_views.sql, without a database: only CREATE OR REPLACE VIEW and COMMENT ON statements on views
state_store.VIEWS lists (so a migration can drop them first), each view described, every text short enough to read
and split cleanly. That the views build on the schema and every column is described is lakebase_views_pg_test.py, and
that their rules are the operations app's is app/tests/views_follow_app_rules_test.py."""
import re
from pathlib import Path

import pytest
import state_store as ss

SQL = (Path(__file__).resolve().parents[1] / "src" / "lakefed_ingest" / "lakebase_views.sql").read_text()
COMMENT = re.compile(r"^comment on (view|column) lakefed_ingest\.([\w.]+) is '((?:[^']|'')+)'$", re.S)


def _statements():
    return ss.split_sql_statements(SQL)


def test_only_views_and_their_comments_and_every_view_is_listed():
    assert ss.view_statement_problems(_statements()) == []
    created = re.findall(r"^create or replace view lakefed_ingest\.(\w+) as", SQL, re.M)
    assert created and set(created) <= set(ss.VIEWS) and len(created) == len(set(created))


def test_every_view_is_described_once_after_it_is_made():
    statements = _statements()
    made = []
    described = []
    for statement in statements:
        if statement.startswith("create or replace view"):
            made.append(re.match(r"create or replace view lakefed_ingest\.(\w+)", statement).group(1))
            continue
        kind, name, _ = COMMENT.match(statement).groups()
        assert name.split(".")[0] in made, f"{name} is described before its view is made"
        described.append((kind, name))
    assert len(described) == len(set(described))
    assert {name for kind, name in described if kind == "view"} == set(made)


def test_the_texts_split_cleanly_and_stay_readable():
    statements = _statements()
    assert len(statements) == SQL.count("\ncreate or replace view ") + SQL.count("\ncomment on ")
    for statement in statements:
        if statement.startswith("comment on"):
            _, name, text = COMMENT.match(statement).groups()
            assert 10 <= len(text) <= 600, name
            assert ";" not in text and "--" not in text, name


def test_apply_views_refuses_anything_but_views_and_their_comments():
    class _NoDatabase:
        pass
    store = ss.StateStore(_NoDatabase())
    with pytest.raises(ValueError, match="not a CREATE OR REPLACE VIEW"):
        store.apply_views("create or replace view lakefed_ingest.table_status as select 1;\n"
                          "drop table lakefed_ingest.control;")
    with pytest.raises(ValueError, match="not listed in state_store.VIEWS"):
        store.apply_views("create or replace view lakefed_ingest.someone_elses as select 1;")
