"""The error catalog and its classifier (src/lakefed_ingest/error_codes.py), from the design in issue #97: every code is
complete, the generated documents match the catalog, known error texts map to their codes, and no param carries a
secret. The texts are the ones the engine, Spark and the drivers produce (see table_retry_test.py for their sources)."""
import importlib.util
import re
from pathlib import Path

import pytest

import ct_engine
import error_codes as ec
import load_strategies
import state_store as ss
import table_retry as tr

ROOT = Path(__file__).resolve().parent.parent
CFG = {"id": 7, "task_collection": "sales", "src_type": "sqlserver", "src_host": "sql1.example.com", "src_port": 1433,
       "src_database": "orders_db", "src_schema": "dbo", "src_table": "orders", "secret_key": "sql1-login",
       "load_type": "ct", "sink_catalog": "main", "sink_schema": "bronze", "sink_table": "orders"}
LOGIN_REFUSED = ("com.microsoft.sqlserver.jdbc.SQLServerException[code=18456,state=S0001]: Login failed for user "
                 "'lakefed'. ClientConnectionId:1f2e SQLSTATE: 28000")
CONNECTION = ("[FAILED_JDBC.CONNECTION] Failed JDBC <redacted> on the operation: Failed to connect to the database. "
              "SQLSTATE: HV000")


def _generator():
    spec = importlib.util.spec_from_file_location("generate_error_docs", ROOT / "tools" / "generate_error_docs.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ---- the catalog ----------------------------------------------------------------------------------------------

def test_every_code_has_a_prefix_owner_title_and_action():
    assert len({c.code for c in ec.CATALOG}) == len(ec.CATALOG)
    for c in ec.CATALOG:
        assert c.code.startswith("IW_") and c.code == c.code.upper(), c.code
        assert c.owner in ec.OWNERS, c.code
        assert c.title.strip() and "\n" not in c.title, c.code
        assert c.action.strip(), c.code


def test_every_placeholder_of_an_action_is_a_declared_param_and_every_param_is_a_known_name():
    for c in ec.CATALOG:
        placeholders = set(re.findall(r"\{(\w+)\}", c.action))
        assert placeholders <= set(c.params), (c.code, placeholders - set(c.params))
        assert set(c.params) <= set(ec.PARAM_NAMES), (c.code, set(c.params) - set(ec.PARAM_NAMES))


def test_the_catalog_has_the_issues_starting_codes_and_one_fallback():
    assert {c.code for c in ec.CATALOG} == {
        "IW_LOCK_LOST", "IW_COLLECTION_BUSY", "IW_SOURCE_UNREACHABLE", "IW_SOURCE_LOGIN_FAILED",
        "IW_SOURCE_PERMISSION_DENIED", "IW_SOURCE_OBJECT_MISSING", "IW_SOURCE_THROTTLED", "IW_CT_DISABLED",
        "IW_CT_RETENTION_LAPSED", "IW_SCHEMA_DRIFT", "IW_TARGET_PERMISSION_DENIED", "IW_TARGET_WRITE_CONFLICT",
        "IW_STATE_DB_UNAVAILABLE", "IW_UNSUPPORTED", "IW_CANCELLED", "IW_DRIVER_OUT_OF_MEMORY", "IW_UNCLASSIFIED",
        # added for review findings: run closes, host and certificate, login access, busy state database, target table
        "IW_RUN_ABANDONED", "IW_SOURCE_CONNECTION_CONFIG", "IW_LOGIN_ACCESS_DENIED", "IW_STATE_DB_BUSY",
        "IW_TARGET_TABLE_MISSING"}
    assert ec.UNCLASSIFIED == "IW_UNCLASSIFIED"


@pytest.mark.parametrize("path", sorted(_generator().outputs(), key=str), ids=lambda p: str(p.relative_to(ROOT)))
def test_each_generated_document_equals_what_the_catalog_generates(path):
    assert path.read_text() == _generator().outputs()[path], "run: python tools/generate_error_docs.py"


def test_the_generator_check_names_a_stale_file(tmp_path, monkeypatch):
    module = _generator()
    stale = tmp_path / "errors.md"
    stale.write_text("old")
    monkeypatch.setattr(module, "outputs", lambda: {stale: "new"})
    assert module.main(["--check"]) == 1 and stale.read_text() == "old"
    assert module.main([]) == 0 and stale.read_text() == "new"
    assert module.main(["--check"]) == 0


# ---- known errors map to their codes --------------------------------------------------------------------------

KNOWN = [
    (LOGIN_REFUSED, "IW_SOURCE_LOGIN_FAILED"),
    (CONNECTION, "IW_SOURCE_UNREACHABLE"),
    # Spark wraps a refused login in the same FAILED_JDBC.CONNECTION error as a dropped connection.
    (f"{CONNECTION}\n{LOGIN_REFUSED}", "IW_SOURCE_LOGIN_FAILED"),
    (ss.lock_lost_message(None), "IW_LOCK_LOST"),
    (ct_engine.CT_NOT_ENABLED_MSG, "IW_CT_DISABLED"),
    (ct_engine.CT_TABLE_NOT_ENABLED_MSG, "IW_CT_DISABLED"),
    (ct_engine.RETENTION_LAPSED_ERROR, "IW_CT_RETENTION_LAPSED"),
    ("The SELECT permission was denied on the object 'orders', database 'orders_db', schema 'dbo'.",
     "IW_SOURCE_PERMISSION_DENIED"),
    ("Invalid object name 'dbo.orders'. [code=208,state=S0002]", "IW_SOURCE_OBJECT_MISSING"),
    ('FATAL: database "orders_db" does not exist', "IW_SOURCE_OBJECT_MISSING"),
    ("Database 'x' is not currently available [code=40613,state=S0001]", "IW_SOURCE_UNREACHABLE"),
    ("Resource ID : 1. The request limit for the database is 30 [code=10928,state=S0001]", "IW_SOURCE_THROTTLED"),
    ("Transaction was deadlocked on lock resources with another process and has been chosen as the deadlock victim",
     "IW_SOURCE_THROTTLED"),
    ("[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge fields 'a' and 'a'", "IW_SCHEMA_DRIFT"),
    ("[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have MODIFY on table main.bronze.orders",
     "IW_TARGET_PERMISSION_DENIED"),
    ("io.delta.exceptions.ConcurrentAppendException: Files were added by a concurrent update",
     "IW_TARGET_WRITE_CONFLICT"),
    ("[SPARK_JOB_CANCELLED] Job 4 cancelled", "IW_CANCELLED"),
    ("java.lang.OutOfMemoryError: Java heap space", "IW_DRIVER_OUT_OF_MEMORY"),
    ("task_collection sales is being swept by another run: work list w1 was not ingested", "IW_COLLECTION_BUSY"),
    (load_strategies.unsupported_reason("mysql", "cdc") or "", "IW_UNSUPPORTED"),
    (load_strategies.unsupported_reason("oracle", "ct") or "", "IW_UNSUPPORTED"),
    (load_strategies.unsupported_reason("db2", "full") or "", "IW_UNSUPPORTED"),
    # Review of #102: a bad host or certificate fails every run, so it is not the retryable "unreachable".
    ("javax.net.ssl.SSLHandshakeException: PKIX path building failed: unable to find valid certification path",
     "IW_SOURCE_CONNECTION_CONFIG"),
    ("java.net.UnknownHostException: sql1.example.com", "IW_SOURCE_CONNECTION_CONFIG"),
    # A denial on the login's own home is not a missing grant on the target.
    ("PERMISSION_DENIED: User does not have READ permission on scope 'lakefed-logins'.", "IW_LOGIN_ACCESS_DENIED"),
    ("[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have USE CONNECTION on Connection 'prod_sql'",
     "IW_LOGIN_ACCESS_DENIED"),
    ("[PERMISSION_DENIED] User does not have USE SCHEMA on Schema 'main.scope'.", "IW_TARGET_PERMISSION_DENIED"),
    # Source reads fail with the driver's text; Spark's own condition is about the engine's target or staging table.
    ("[TABLE_OR_VIEW_NOT_FOUND] The table or view `main`.`bronze`.`orders` cannot be found. SQLSTATE: 42P01",
     "IW_TARGET_TABLE_MISSING"),
    # The same applies to Spark's other conditions that end in a SQLSTATE the source rules also match.
    ("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column `extra` cannot be resolved. SQLSTATE: 42703", "IW_SCHEMA_DRIFT"),
    ("something nobody has seen before", "IW_UNCLASSIFIED"),
    ("", "IW_UNCLASSIFIED"),
]


@pytest.mark.parametrize("text,code", KNOWN, ids=[f"{i}-{c}" for i, (_, c) in enumerate(KNOWN)])
def test_a_known_error_text_maps_to_its_code(text, code):
    assert ec.classify(text, CFG).code == code


def test_an_exception_is_read_with_its_java_cause_and_spark_condition():
    class Java:
        def getClass(self):
            return type("C", (), {"getName": lambda _: "com.microsoft.sqlserver.jdbc.SQLServerException"})()

        def getMessage(self):
            return "Login failed for user 'lakefed'."

        def getErrorCode(self):
            return 18456

        def getSQLState(self):
            return "S0001"

        def getCause(self):
            return None
    exc = RuntimeError("An error occurred while calling o553.load")
    exc._origin = Java()
    failure = ec.classify(exc, CFG)
    assert failure.code == "IW_SOURCE_LOGIN_FAILED"
    assert failure.params["vendor_code"] == "18456"


def test_a_spark_error_for_a_missing_table_is_read_with_its_sqlstate_as_a_target_table():
    """Review of #102: error_text appends getSqlState(), and Spark's TABLE_OR_VIEW_NOT_FOUND answers 42P01."""
    class SparkError(Exception):
        def getCondition(self):
            return "TABLE_OR_VIEW_NOT_FOUND"

        def getSqlState(self):
            return "42P01"
    exc = SparkError("The table or view `main`.`bronze`.`orders` cannot be found.")
    assert ec.classify(exc, CFG).code == "IW_TARGET_TABLE_MISSING"


def test_an_engine_error_raised_with_a_code_keeps_it_whatever_its_text_says():
    error = ec.CodedError("IW_LOCK_LOST", "Connection reset by peer")
    assert ec.classify(error, CFG).code == "IW_LOCK_LOST"
    assert ec.classify(RuntimeError("wrapped"), CFG).code == "IW_UNCLASSIFIED"
    wrapper = RuntimeError("wrapped")
    wrapper.__cause__ = error
    assert ec.classify(wrapper, CFG).code == "IW_LOCK_LOST"


def test_the_runs_next_step_names_only_what_the_leading_failures_share():
    one = ec.Failure("IW_SOURCE_LOGIN_FAILED", {"source": "sql1:1433", "login_ref": "sql1-login", "sqlstate": "28000"})
    two = ec.Failure("IW_SOURCE_LOGIN_FAILED", {"source": "sql1:1433", "login_ref": "sql2-login", "sqlstate": "28000"})
    text = ec.headline([one, two], "2 tables failed")
    assert "sql1:1433" in text and "<login_ref>" in text
    assert "sql1-login" not in text and "sql2-login" not in text


def test_a_coded_errors_text_starts_with_its_code_so_the_runs_error_does_too():
    error = ec.CodedError("IW_COLLECTION_BUSY", "task_collection sales is being swept by another run",
                          collection="sales")
    assert str(error) == "[IW_COLLECTION_BUSY] task_collection sales is being swept by another run"
    assert ec.classify(str(error)).code == "IW_COLLECTION_BUSY"
    assert ec.classify(error).params == {"collection": "sales"}


def test_a_lost_lock_raised_with_its_code_is_still_found_by_the_lock_lost_check_of_the_parts_runner():
    """ct_engine._run_parts raises a lost lock as itself instead of "N parts failed"; the text now leads with the code."""
    error = ec.CodedError("IW_LOCK_LOST", ss.lock_lost_message(None))
    parts = [1, 2]

    def load(part):
        raise error

    with pytest.raises(ec.CodedError) as raised:
        ct_engine._run_parts(parts, load, None, None, lambda first, failed, cancelled: RuntimeError("N parts failed"))
    assert raised.value is error


@pytest.mark.parametrize("name,sqlstate,mapped", [
    ("OperationalError", None, True), ("InterfaceError", None, True),
    ("UniqueViolation", "23505", False), ("UndefinedColumn", "42703", False), ("DataError", "22001", False)])
def test_only_a_state_database_connection_error_is_unavailable(name, sqlstate, mapped):
    psycopg = pytest.importorskip("psycopg")
    if sqlstate is None:
        error = getattr(psycopg, name)("connection is lost")
    else:
        error = getattr(psycopg.errors, name)("constraint")
    assert (ec.classify(error, CFG).code == "IW_STATE_DB_UNAVAILABLE") is mapped


@pytest.mark.parametrize("name,code", [
    ("QueryCanceled", "IW_STATE_DB_BUSY"), ("LockNotAvailable", "IW_STATE_DB_BUSY"),
    ("DeadlockDetected", "IW_STATE_DB_BUSY"), ("SerializationFailure", "IW_STATE_DB_BUSY"),
    ("TooManyConnections", "IW_STATE_DB_UNAVAILABLE"), ("CrashShutdown", "IW_STATE_DB_UNAVAILABLE")])
def test_a_state_database_error_that_is_busy_is_not_reported_as_unavailable(name, code):
    """Review of #102: psycopg raises a lock timeout and a deadlock as OperationalError too, on a healthy Lakebase."""
    psycopg = pytest.importorskip("psycopg")
    failure = ec.classify(getattr(psycopg.errors, name)("statement"), CFG)
    assert failure.code == code
    assert failure.params == {"sqlstate": getattr(psycopg.errors, name).sqlstate}


def test_a_state_database_error_with_a_connection_exception_sqlstate_is_unavailable():
    psycopg = pytest.importorskip("psycopg")
    assert ec.classify(psycopg.errors.ConnectionFailure("gone"), CFG).code == "IW_STATE_DB_UNAVAILABLE"
    assert ec.classify(psycopg.errors.AdminShutdown("restarting"), CFG).code == "IW_STATE_DB_UNAVAILABLE"


def test_a_coded_error_must_name_a_code_in_the_catalog():
    with pytest.raises(ValueError):
        ec.CodedError("IW_MADE_UP", "x")


def test_a_failure_the_worker_tagged_keeps_its_classification_and_a_run_error_keeps_its_leading_code():
    tagged = ec.tag(RuntimeError("text that says nothing"), ec.Failure("IW_SCHEMA_DRIFT", {}))
    assert ec.classify(tagged).code == "IW_SCHEMA_DRIFT"
    assert ec.classify("[IW_SOURCE_LOGIN_FAILED] 3 tables failed in run 4 of x: ...").code == "IW_SOURCE_LOGIN_FAILED"
    assert ec.classify("[IW_NOT_A_CODE] boom").code == "IW_UNCLASSIFIED"


def test_the_state_database_driver_is_recognised_by_its_exception_type_not_its_text():
    psycopg = pytest.importorskip("psycopg")
    assert ec.classify(psycopg.OperationalError("connection is lost"), CFG).code == "IW_STATE_DB_UNAVAILABLE"


def test_a_cancelled_table_is_recorded_with_the_cancel_code_whatever_its_error_says():
    assert ec.classify(ec.CANCEL_ERROR).code == "IW_CANCELLED"


def test_every_transient_error_the_engine_retries_maps_to_a_retryable_code():
    transient = [CONNECTION, "Connection reset", "Read timed out", "ORA-12541: TNS:no listener",
                 "Too many connections", "TEMPORARILY_UNAVAILABLE: Too many requests",
                 "Transaction was deadlocked on lock resources [code=1205,state=40001]",
                 "SQLException [code=40501,state=S0001] The service is currently busy"]
    for text in transient:
        assert tr.classify(RuntimeError(text)) == tr.TRANSIENT, text
        assert ec.classify(text, CFG).retryable, text


def test_an_error_the_engine_never_retries_is_not_a_retryable_connection_failure():
    for text in (LOGIN_REFUSED, ct_engine.CT_NOT_ENABLED_MSG, "Invalid object name 'x'",
                 "PKIX path building failed", "java.net.UnknownHostException: sql1"):
        assert tr.classify(RuntimeError(text)) == tr.PERMANENT
        assert not ec.classify(text, CFG).retryable


# ---- params ---------------------------------------------------------------------------------------------------

def test_params_name_the_source_login_reference_and_error_numbers_never_the_secret():
    failure = ec.classify(f"{LOGIN_REFUSED} password=hunter2 pwd=hunter2", dict(CFG, password="hunter2"))
    assert failure.params == {"source": "sql1.example.com:1433", "login_ref": "sql1-login", "sqlstate": "28000",
                              "vendor_code": "18456"}
    assert "hunter2" not in str(failure.params) and "hunter2" not in failure.params_json()


def test_a_failure_carries_only_the_params_its_code_declares():
    for text, code in KNOWN:
        failure = ec.classify(text, CFG)
        assert set(failure.params) <= set(ec.BY_CODE[code].params), code


def test_a_param_value_is_cut_to_a_name_sized_length():
    failure = ec.classify("x", dict(CFG, src_database="d" * 900, src_table="t"))
    assert all(len(v) <= ec.PARAM_CHARS for v in failure.params.values())


def test_a_unity_catalog_connection_row_names_its_connection_as_source_and_login():
    cfg = dict(CFG, src_host=None, src_port=None, use_remote_query=True, src_connection="Prod_SQL")
    failure = ec.classify(LOGIN_REFUSED, cfg)
    assert failure.params["source"] == "prod_sql" and failure.params["login_ref"] == "Prod_SQL"


def test_the_action_fills_its_placeholders_and_shows_a_missing_one_by_name():
    failure = ec.classify(LOGIN_REFUSED, CFG)
    assert "sql1-login" in failure.action() and "sql1.example.com:1433" in failure.action()
    assert "<login_ref>" in ec.classify(LOGIN_REFUSED, None).action()


def test_params_json_is_none_without_params_so_the_column_stays_null():
    assert ec.Failure("IW_CANCELLED", {}).params_json() is None
    assert ec.classify_for_record(LOGIN_REFUSED, CFG)[0] == "IW_SOURCE_LOGIN_FAILED"


# ---- the run's error and counts -------------------------------------------------------------------------------

def test_a_run_error_starts_with_the_code_of_most_failures_then_title_next_step_and_doc():
    failures = [ec.classify(LOGIN_REFUSED, CFG)] * 3 + [ec.classify("odd", CFG)]
    text = ec.headline(failures, "4 tables failed in run 9 of sales")
    assert text.startswith("[IW_SOURCE_LOGIN_FAILED] 4 tables failed in run 9 of sales "
                           "(IW_SOURCE_LOGIN_FAILED 3, IW_UNCLASSIFIED 1): The source refused the login. Check the credentials")
    assert text.endswith("See docs/errors.md#iw_source_login_failed")


def test_a_run_with_one_code_does_not_list_counts():
    text = ec.headline([ec.classify(CONNECTION, CFG)] * 2, "2 tables failed")
    assert text.startswith("[IW_SOURCE_UNREACHABLE] 2 tables failed: The source could not be reached")


def test_counts_are_per_code_most_first():
    failures = [ec.Failure("IW_CANCELLED", {}), ec.Failure("IW_LOCK_LOST", {}), ec.Failure("IW_LOCK_LOST", {})]
    assert list(ec.counts(failures).items()) == [("IW_LOCK_LOST", 2), ("IW_CANCELLED", 1)]
