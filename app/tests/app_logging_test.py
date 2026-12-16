"""The app's logging (app_logging.py, issue #94): INFO lines are kept, and every line, the app's and uvicorn's, is
written to stdout as `time level logger user=<caller> request=<id> message`, `-` outside a request."""
import logging
import logging.config
import re
import threading
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")
import httpx  # noqa: E402
import uvicorn  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

import app_logging  # noqa: E402
import main  # noqa: E402

LOGGERS = ("", "uvicorn", "uvicorn.error", "uvicorn.access")
TIME = r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}"
WHO = "op@example.com"


ID = r"[0-9a-f]{8}"


def _format(level, logger, user, request, message):
    """The regular expression one line in the issue's format must match."""
    return re.compile(rf"^{TIME} {level} {re.escape(logger)} user={user} request={request} {message}$")


@pytest.fixture(autouse=True)
def _loggers_put_back():
    """Each test configures the loggers itself (see ``configure``); they are put back as they were afterwards."""
    saved = {name: (list(logging.getLogger(name).handlers), logging.getLogger(name).level,
                    logging.getLogger(name).propagate, logging.getLogger(name).disabled) for name in LOGGERS}
    yield
    for name, (handlers, level, propagate, disabled) in saved.items():
        logger = logging.getLogger(name)
        logger.handlers[:] = handlers
        logger.setLevel(level)
        logger.propagate, logger.disabled = propagate, disabled


def configure(capsys, config=None):
    """Apply the config inside the test body: its handler writes to the sys.stdout of that moment, and pytest swaps
    sys.stdout between a fixture's setup and the test's call, so a fixture's handler would miss capsys."""
    logging.config.dictConfig(config or app_logging.CONFIG)
    return capsys


def _lines(capsys, logger=None):
    """What was written, the lines of one logger when named (httpx logs its own INFO line for each test request)."""
    lines = [line for line in capsys.readouterr().out.splitlines() if line]
    return [line for line in lines if f" {logger} " in line] if logger else lines


def _client():
    api = FastAPI()
    api.add_middleware(app_logging.RequestContext)

    @api.get("/sync")
    def sync():
        logging.getLogger("routes").info("in a sync route")
        return {}

    @api.get("/async")
    async def asynchronous():
        logging.getLogger("routes").info("in an async route")
        return {}
    return TestClient(api)


def test_an_info_line_from_a_module_logger_is_written_outside_a_request_with_dashes(capsys):
    configured = configure(capsys)
    logging.getLogger("main").info("jdbc login saved for scope/key by %s", WHO)
    (line,) = _lines(configured)
    assert _format("INFO", "main", "-", "-", re.escape(f"jdbc login saved for scope/key by {WHO}")).match(line), line


@pytest.mark.parametrize("route", ["sync", "async"])
def test_a_line_in_a_request_names_the_caller_and_a_request_id(capsys, route):
    configured = configure(capsys)
    _client().get(f"/{route}", headers={"X-Forwarded-Email": WHO, "X-Forwarded-User": "1234@5678"})
    (line,) = _lines(configured, "routes")
    assert _format("INFO", "routes", re.escape(WHO), ID, f"in an? {route} route").match(line), line


def test_the_proxys_user_id_names_the_caller_when_it_sends_no_email(capsys):
    configured = configure(capsys)
    _client().get("/sync", headers={"X-Forwarded-User": "1234@5678"})
    assert _format("INFO", "routes", "1234@5678", ID, "in a sync route").match(_lines(configured, "routes")[0])


def test_a_request_with_no_proxy_headers_has_a_dash_for_the_caller(capsys):
    configured = configure(capsys)
    _client().get("/sync")
    assert _format("INFO", "routes", "-", ID, "in a sync route").match(_lines(configured, "routes")[0])


def test_each_request_has_its_own_id_and_none_outlives_it(capsys):
    configured = configure(capsys)
    client = _client()
    client.get("/sync", headers={"X-Forwarded-Email": WHO})
    client.get("/sync", headers={"X-Forwarded-Email": WHO})
    logging.getLogger("routes").info("after")
    first, second, after = _lines(configured, "routes")
    assert re.search(f"request={ID} ", first) and re.search(f"request={ID} ", second)
    assert first.split("request=")[1][:8] != second.split("request=")[1][:8]
    assert _format("INFO", "routes", "-", "-", "after").match(after), after


def test_the_level_is_info_unless_app_log_level_names_one(monkeypatch):
    monkeypatch.delenv("APP_LOG_LEVEL", raising=False)
    assert app_logging._config()["root"]["level"] == "INFO"
    for set_to, level in (("warning", "WARNING"), ("DEBUG", "DEBUG"), ("loud", "INFO"), ("", "INFO")):
        monkeypatch.setenv("APP_LOG_LEVEL", set_to)
        config = app_logging._config()
        assert config["root"]["level"] == level
        assert all(config["loggers"][name]["level"] == level for name in config["loggers"])


def test_a_level_below_the_chosen_one_is_not_written(capsys, monkeypatch):
    configured = configure(capsys)
    monkeypatch.setenv("APP_LOG_LEVEL", "WARNING")
    logging.config.dictConfig(app_logging._config())
    logging.getLogger("main").info("dropped")
    logging.getLogger("main").warning("kept")
    assert [line.split(" ", 4)[2] for line in _lines(configured)] == ["WARNING"]


def test_the_module_loggers_main_made_before_the_config_are_not_silenced(capsys):
    configured = configure(capsys)
    assert not main.log.disabled
    main.log.info("still on")
    assert _format("INFO", "main", "-", "-", "still on").match(_lines(configured)[0])


def _serving(asgi_app):
    """A real uvicorn server over ``asgi_app`` with CONFIG, as a context manager yielding its base URL."""
    server = uvicorn.Server(uvicorn.Config(asgi_app, host="127.0.0.1", port=0, log_config=app_logging.CONFIG,
                                           lifespan="off"))
    thread = threading.Thread(target=server.run)

    class Running:
        def __enter__(self):
            thread.start()
            deadline = time.monotonic() + 10
            while not server.started and time.monotonic() < deadline:
                time.sleep(0.05)
            assert server.started
            return f"http://127.0.0.1:{server.servers[0].sockets[0].getsockname()[1]}"

        def __exit__(self, *exc):
            server.should_exit = True
            thread.join(10)
    return Running()


def test_uvicorns_own_lines_and_access_line_use_the_same_format(capsys):
    """A real uvicorn server started with CONFIG answers one request; uvicorn writes its access line while the app
    sends the response, so that line names the caller and request too."""
    configure(capsys)
    api = FastAPI()
    api.add_middleware(app_logging.RequestContext)

    @api.get("/hello")
    def hello():
        logging.getLogger("routes").info("hello from a route")
        return {}

    with _serving(api) as url:
        assert httpx.get(f"{url}/hello", headers={"X-Forwarded-Email": WHO}).status_code == 200
    lines = _lines(capsys)
    assert all(re.match(rf"^{TIME} (INFO|WARNING|ERROR) [\w.]+ user=\S+ request=\S+ ", line) for line in lines), lines
    assert any(_format("INFO", "routes", re.escape(WHO), ID, "hello from a route").match(line) for line in lines)
    assert any(_format("INFO", "uvicorn.access", re.escape(WHO), ID, r'127\.0\.0\.1:\d+ - "GET /hello HTTP/1\.1" 200')
               .match(line) for line in lines), lines
    assert any(_format("INFO", "uvicorn.error", "-", "-", "Started server process .*").match(line) for line in lines)


def test_main_served_stack_labels_every_access_line_whatever_middleware_answers(capsys, monkeypatch):
    """main.py's stack has its own HTTP middleware and error handler, which send responses from outside the context
    RequestContext sets when it sits inside them: an answered read, a refused write (403) and a failed read (500)
    must each carry the caller and request id, and so must the traceback line uvicorn logs after the 500, which is
    the line to find the failing request by."""
    configure(capsys)

    def fails(sql, params=()):
        raise RuntimeError("the database is down")
    monkeypatch.setattr(main.db, "query", lambda sql, params=(): [])
    with _serving(main.served) as url:
        httpx.get(f"{url}/api/config", headers={"X-Forwarded-Email": WHO})
        httpx.post(f"{url}/api/import")
        monkeypatch.setattr(main.db, "query", fails)
        httpx.get(f"{url}/api/overview", headers={"X-Forwarded-Email": WHO})
    lines = _lines(capsys)   # read after the server has stopped, so the traceback line is certainly written

    def access(path, status):
        return [line for line in lines if re.search(rf'uvicorn\.access .* "\w+ {path} HTTP/1\.1" {status}$', line)]
    assert _format("INFO", "uvicorn.access", re.escape(WHO), ID, r'.* "GET /api/config HTTP/1\.1" 200').match(
        access("/api/config", 200)[0])
    assert _format("INFO", "uvicorn.access", "-", ID, r'.* "POST /api/import HTTP/1\.1" 403').match(
        access("/api/import", 403)[0])
    (failed,) = access("/api/overview", 500)
    assert _format("INFO", "uvicorn.access", re.escape(WHO), ID, r'.* "GET /api/overview HTTP/1\.1" 500').match(failed)
    request = re.search(r"request=(\S+)", failed).group(1)
    assert any(_format("ERROR", "uvicorn.error", re.escape(WHO), request, "Exception in ASGI application").match(line)
               for line in lines), lines
