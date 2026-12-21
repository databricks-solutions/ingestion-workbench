"""The engine's log line (issue #95): one format, the bracket tag first, the run id on worker threads, the level
filter, the traceback kept by log.exception."""
import logging
import re

import pytest

import iw_log
import parallel

LINE = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}[+-]\d{4} (DEBUG|INFO|WARNING|ERROR|CRITICAL) "
                  r"ingestion_workbench\.[a-z_]+ run=\S+ thread=\S+ \[[a-z_:@]+\] ")


@pytest.fixture(autouse=True)
def _default_setup():
    yield
    iw_log.setup()


def lines(capsys):
    return capsys.readouterr().out.splitlines()


def test_every_line_has_the_time_level_logger_run_thread_and_tag(capsys):
    iw_log.setup("DEBUG", run_id=42)
    log = iw_log.get("ct_engine")
    log.debug("[detect] dbo.orders: chunk of 3")
    log.info("[seed] dbo.orders: 4 partitions")
    log.warning("[retry] write conflict")
    log.error("[failed@merge] dbo.orders: boom")
    out = lines(capsys)
    assert len(out) == 4 and all(LINE.match(line) for line in out), out
    assert "ERROR ingestion_workbench.ct_engine run=42 thread=MainThread [failed@merge] dbo.orders: boom" in out[3]


def test_a_batch_tag_with_its_kind_matches_the_line(capsys):
    iw_log.get("batch_append").info("[batch:changes] c.s.t: 2 tables, 10 rows")
    assert LINE.match(lines(capsys)[0])


def test_debug_is_hidden_at_info_and_shown_when_asked(capsys):
    log = iw_log.get("ct_engine")
    iw_log.setup("INFO")
    log.debug("[detect] hidden")
    log.info("[seed] shown")
    assert [line.split("] ")[1] for line in lines(capsys)] == ["shown"]
    iw_log.setup("DEBUG")
    log.debug("[detect] now shown")
    assert "now shown" in capsys.readouterr().out


def test_worker_threads_carry_the_run_id_and_the_pools_thread_name(capsys):
    iw_log.setup("INFO", run_id=7)
    log = iw_log.get("parallel")
    parallel.run_parallel(list(range(4)), lambda item: log.info("[table] item %s", item) or item, max_parallel=2)
    out = lines(capsys)
    assert len(out) == 4
    assert all(" run=7 " in line and re.search(r"thread=iw-table_\d ", line) for line in out), out


def test_setup_again_changes_the_run_id_and_adds_no_second_handler(capsys):
    iw_log.setup("INFO")
    iw_log.setup("INFO", run_id=9)
    iw_log.get("lock").warning("[lock] gone")
    out = lines(capsys)
    assert len(out) == 1 and " run=9 " in out[0]


@pytest.mark.parametrize("given,debug_shown,info_shown", [
    ("DEBUG", True, True), ("debug", True, True), (" Info ", False, True), ("", False, True),
    ("WARNING", False, False),
])
def test_setup_takes_the_log_level_job_parameter_as_a_person_types_it(capsys, given, debug_shown, info_shown):
    """Issue #96: every job has a log_level parameter, default INFO; a notebook passes its widget value on as it is."""
    iw_log.setup(given)
    log = iw_log.get("ingest")
    log.debug("[table] detail")
    log.info("[ok:incremented] dbo.orders")
    log.warning("[retry] dbo.orders")
    shown = [line.split("] ")[0].rsplit("[", 1)[1] for line in lines(capsys)]
    assert ("table" in shown) is debug_shown
    assert ("ok:incremented" in shown) is info_shown
    assert "retry" in shown


@pytest.mark.parametrize("typed", ["VERBOSE", "trace", "10"])
def test_a_mistyped_level_runs_at_info_and_says_so_instead_of_failing_the_run(capsys, typed):
    """Review of PR 103: setup runs before an ingest run's record is opened, so raising would fail the run unseen."""
    iw_log.setup(typed)
    log = iw_log.get("ingest")
    log.debug("[table] detail")
    log.info("[ok:incremented] dbo.orders")
    out = lines(capsys)
    assert len(out) == 2 and all(LINE.match(line) for line in out), out
    assert f"[log_level] {typed!r} is not a log level" in out[0] and "using INFO" in out[0]
    assert "[ok:incremented]" in out[1]


class _Context:
    def __init__(self, run):
        self._run = run

    def jobRunId(self):
        run = self._run

        class _Option:
            def get(self):
                if run is None:
                    raise RuntimeError("None.get")    # a Scala Option with no value, as Py4J raises it
                return run
        return _Option()


def test_a_notebook_without_a_run_record_logs_the_job_run_id_and_a_dash_by_hand(capsys):
    assert iw_log.job_run_id(_Context(8123)) == "8123"
    assert iw_log.job_run_id(_Context(None)) == ""
    iw_log.setup("INFO", iw_log.job_run_id(_Context(None)))
    iw_log.get("ingest").info("[run] by hand")
    assert " run=- " in lines(capsys)[0]


def test_log_exception_keeps_the_traceback(capsys):
    log = iw_log.get("ct_engine")
    try:
        raise ValueError("source said no")
    except ValueError:
        log.exception("[failed@merge] dbo.orders: unknown error")
    out = capsys.readouterr().out
    assert LINE.match(out.splitlines()[0]) and "Traceback (most recent call last)" in out
    assert "ValueError: source said no" in out


def test_caplog_sees_engine_lines(caplog):
    """pytest attaches its handler to loggers that do not propagate, so conftest's setup() hides nothing from it."""
    iw_log.get("ct_engine").warning("[retry] seen")
    assert [r.getMessage() for r in caplog.records] == ["[retry] seen"]


def test_lines_do_not_reach_the_root_logger():
    """The driver's root logger would print each line a second time."""
    seen = []
    handler = logging.Handler()
    handler.emit = seen.append
    logging.getLogger().addHandler(handler)
    try:
        iw_log.get("ct_engine").info("[seed] once")
    finally:
        logging.getLogger().removeHandler(handler)
    assert seen == []


@pytest.mark.parametrize("error,limit,expected", [
    (RuntimeError("first line\nat org.apache.spark.Foo\nCaused by: x"), 300, "first line"),
    (RuntimeError("x" * 400), 300, "x" * 300 + "..."),
    # Py4J: the generic first line and the ": " of the next are skipped (review of PR #101).
    (RuntimeError("An error occurred while calling o123.load.\n: com.microsoft.sqlserver.jdbc.SQLServerException: "
                  "The TCP/IP connection to the host h failed.\n\tat py4j.Gateway.invoke"),
     300, "com.microsoft.sqlserver.jdbc.SQLServerException: The TCP/IP connection to the host h failed."),
    # table_retry.describe's trailing cause is kept, after the first line.
    ("An error occurred while calling o123.collect.\n: org.apache.spark.SparkException: job aborted"
     " | caused by java.net.SocketTimeoutException: Read timed out",
     300, "org.apache.spark.SparkException: job aborted | caused by java.net.SocketTimeoutException: Read timed out"),
    ("An error occurred while calling o123.collect. | caused by java.net.SocketTimeoutException: Read timed out\nat x",
     300, "An error occurred while calling o123.collect. | caused by java.net.SocketTimeoutException: Read timed out"),
    (RuntimeError("y" * 300), 300, "y" * 300),
    (RuntimeError(""), 300, "RuntimeError('')"),
    ("\n  \nthe real message", 300, "the real message"),
])
def test_short_is_the_errors_first_line_cut_at_the_limit(error, limit, expected):
    assert iw_log.short(error, limit) == expected
