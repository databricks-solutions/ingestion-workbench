"""The app shows a failure by its engine error code (docs/errors.md): failures group by code, not by their text, with the
code's title, next step and doc; rows without a code (written before schema 21) keep today's text rules. The app reads its
own copy of the catalog, error_catalog.json."""
import json
from pathlib import Path

import error_catalog
import main
import queries as q

LOGIN = "Login failed for user 'lakefed'. SQLSTATE: 28000"
PARAMS = {"source": "sql1:1433", "login_ref": "sql1-login", "sqlstate": "28000"}


def _failure(control_id, error, code=None, params=None, table="orders", database="db1"):
    return {"control_id": control_id, "error": error, "error_code": code, "error_params": params, "failures": 1,
            "task_collection": "sales", "server": "sql1:1433", "src_database": database, "src_schema": "dbo",
            "src_table": table, "first_at": "2026-12-01T08:00:00+00:00", "last_at": "2026-12-01T09:00:00+00:00"}


def test_failures_with_one_code_are_one_group_whatever_their_text_says():
    rows = [_failure(1, LOGIN, "IW_SOURCE_LOGIN_FAILED", PARAMS),
            _failure(2, "ORA-01017: invalid username/password", "IW_SOURCE_LOGIN_FAILED", PARAMS, database="db2")]
    [group] = q.group_errors(rows)
    assert (group["code"], group["tables"], len(group["databases"])) == ("IW_SOURCE_LOGIN_FAILED", 2, 2)
    assert group["label"] == "The source refused the login."
    assert group["owner"] == "source" and group["retryable"] is False
    assert "sql1-login" in group["action"] and "sql1:1433" in group["action"]
    assert group["doc"] == "docs/errors.md#iw_source_login_failed"


def test_a_login_refusal_is_no_longer_grouped_with_a_network_drop():
    """The text rules read 'Login failed' under the permission cause and a FAILED_JDBC.CONNECTION wrapper as a
    connection failure; the engine's code tells them apart."""
    wrapped = f"[FAILED_JDBC.CONNECTION] Failed to connect. {LOGIN}"
    uncoded = q.group_errors([_failure(1, wrapped)])
    coded = q.group_errors([_failure(1, wrapped, "IW_SOURCE_LOGIN_FAILED", PARAMS),
                            _failure(2, "[FAILED_JDBC.CONNECTION] Failed to connect.", "IW_SOURCE_UNREACHABLE")])
    assert uncoded[0]["error_class"] == "connection" and uncoded[0]["code"] is None
    assert sorted(g["code"] for g in coded) == ["IW_SOURCE_LOGIN_FAILED", "IW_SOURCE_UNREACHABLE"]


def test_unrecognised_failures_stay_apart_by_their_text_while_other_codes_group_by_code():
    rows = [_failure(1, "weird error number 1 on 'a'", "IW_UNCLASSIFIED"),
            _failure(2, "weird error number 9 on 'b'", "IW_UNCLASSIFIED"),
            _failure(3, "a different problem entirely", "IW_UNCLASSIFIED"),
            _failure(4, "x", "IW_SOURCE_LOGIN_FAILED", PARAMS), _failure(5, "y", "IW_SOURCE_LOGIN_FAILED", PARAMS)]
    groups = q.group_errors(rows)
    assert sorted((g["code"], g["tables"]) for g in groups) == [
        ("IW_SOURCE_LOGIN_FAILED", 2), ("IW_UNCLASSIFIED", 1), ("IW_UNCLASSIFIED", 2)]
    unclassified = {g["tables"]: g["example"] for g in groups if g["code"] == "IW_UNCLASSIFIED"}
    assert unclassified[2].startswith("weird error") and unclassified[1] == "a different problem entirely"


def test_a_groups_next_step_names_only_what_every_failure_shares():
    other = {**PARAMS, "login_ref": "sql2-login"}
    rows = [_failure(1, LOGIN, "IW_SOURCE_LOGIN_FAILED", PARAMS),
            _failure(2, LOGIN, "IW_SOURCE_LOGIN_FAILED", other, database="db2")]
    [group] = q.group_errors(rows)
    assert "sql1-login" not in group["action"] and "sql2-login" not in group["action"]
    assert "<login_ref>" in group["action"] and "sql1:1433" in group["action"]


def test_a_failure_with_no_code_keeps_the_text_rules_and_has_no_explanation():
    [group] = q.group_errors([_failure(1, "Query timed out after 600 seconds")])
    assert (group["error_class"], group["label"]) == ("timeout", "Timed out")
    assert group["code"] is None and group["action"] is None and group["doc"] is None


def test_a_code_the_app_does_not_know_falls_back_to_the_text_rules_and_still_shows_the_code():
    [group] = q.group_errors([_failure(1, "Query timed out", "IW_FROM_A_NEWER_ENGINE")])
    assert group["label"] == "Timed out" and group["code"] == "IW_FROM_A_NEWER_ENGINE" and group["action"] is None


def test_a_failing_table_row_carries_its_code_and_next_step():
    [row] = q.failing_table_rows([{"control_id": 7, "task_collection": "sales", "server": "sql1:1433",
                                   "src_database": "db1", "src_schema": "dbo", "src_table": "orders",
                                   "checkpoint_detail": None, "failing_since": None, "runs": 1, "failures": 1,
                                   "error": LOGIN, "error_kind": "permanent", "error_class": "SQLServerException",
                                   "error_code": "IW_SOURCE_LOGIN_FAILED", "error_params": PARAMS}])
    assert row["code"] == "IW_SOURCE_LOGIN_FAILED" and row["owner"] == "source"
    assert row["error_class"] == "SQLServerException" and row["error_kind"] == "permanent"
    assert row["message"] == LOGIN


def test_the_queries_read_the_code_and_params_of_each_failure():
    for sql in (q.failed_tables_sql(), q.failing_tables_sql(), q.run_failures_sql()):
        assert "error_code" in sql and "error_params" in sql


def test_the_api_refusal_for_a_running_group_carries_a_code_in_the_catalog():
    refusal = main._running_refusal("sales")
    assert refusal.detail["code"] == main.RUNNING_CODE and main.RUNNING_CODE in error_catalog.catalog()
    assert refusal.detail["reason"] == main.RUNNING_REASON


def test_the_apps_catalog_is_the_one_in_docs():
    docs = Path(__file__).resolve().parents[2] / "docs" / "errors.json"
    assert json.loads(docs.read_text()) == json.loads(error_catalog.CATALOG_FILE.read_text())
