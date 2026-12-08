"""A write that runs after its request holds to the databases its request confirmed (shared_databases): Create and
Add tables by database, and a prepared Create. A database another live job begins reading after the confirmation is
not written without a new one: before the write's first transaction the write is refused whole, and once it is
writing that database is set aside and the rest are written. The rule's reads are stubbed (Readers) so a test can add
a reader while the write runs; the reads themselves are shared_databases_test.py's and, against Postgres,
shared_sources_pg_test.py's."""
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

import main  # noqa: E402
import preparing as p  # noqa: E402
import queries as q  # noqa: E402
import shared_databases as sb  # noqa: E402
from by_database_test import _big_client, _job_for_a_big_add  # noqa: E402
from new_job_test import FAN_IN  # noqa: E402
from prepare_task_test import Source, _client, _record, _tables  # noqa: E402

UPLOAD = {"upload_id": "u1", "whole_server": True}


@pytest.fixture(autouse=True)
def no_connections(monkeypatch):
    """The workspace's connections, as the rule reads them: none here."""
    monkeypatch.setattr(main, "_connection_endpoints", lambda wanted=(): {})


class Readers:
    """The live jobs that read each source database, {database: (job id, job name)}, as the shared-database rule sees
    them: the request's look (_shared_verdict), a check over planned rows (_shared_clashes) and the check inside each
    transaction (_refuse_shared_written) are stubbed to read this, so a test can add a reader while a write runs."""

    def __init__(self, monkeypatch):
        self.jobs = {}
        monkeypatch.setattr(main, "_shared_verdict", lambda rows, settings=None: sb.Verdict(
            shares=self.shares(sb.server_key(row, {}) for row in rows)))
        monkeypatch.setattr(main, "_shared_clashes", lambda read, job_groups, jobs_, keys, *args, **kwargs: sb.Verdict(
            shares=self.shares(keys)))
        monkeypatch.setattr(main, "_refuse_shared_written", lambda cur, written, *, confirm_shared: main._raise_for_shared(
            sb.Verdict(shares=self.shares(sb.server_key(row, {}) for row, _ in written)), confirm_shared))

    def shares(self, keys):
        found = {}
        for key in keys:
            database = key.split("\x1f")[-1]
            if database in self.jobs:
                job_id, job = self.jobs[database]
                found.setdefault(key, sb.Share(database=database, job_id=job_id, job=job, key=key))
        return list(found.values())

    def after_the_check(self, monkeypatch, database, job):
        """The reader of database starts once the write has checked its planned rows, before its first transaction."""
        check = main._refuse_shared_before

        def then_a_reader(*args, **kwargs):
            confirmed = check(*args, **kwargs)
            self.jobs[database] = job
            return confirmed

        monkeypatch.setattr(main, "_refuse_shared_before", then_a_reader)


DATABASES = [f"eng_{i:03d}" for i in range(30)]       # the big fixture's databases, of 5 tables each, on sql_a


@pytest.fixture
def big(monkeypatch):
    """by_database_test's big client, each of its databases one Create chooses (its upload's database lines)."""
    client = _big_client(monkeypatch)
    monkeypatch.setattr(main, "_chosen_databases", lambda selection, kind, param: [
        {"server": "sql_a", "src_connection": "sql_a", "src_database": database} for database in DATABASES])
    return client


def _create_big(client, confirm=False):
    return client.post("/api/ingestion-jobs", json={"name": "Big job", "settings": FAN_IN, "dry_run": False,
                                                    "request_id": "big-1", "source": UPLOAD, "confirm_shared": confirm})


def _task(client, answer):
    return client.get(f"/api/tasks/{answer.json()['task']['id']}").json()


def _databases(client) -> set:
    return {row["src_database"] for row in client.store.controls}


def test_a_big_create_sets_aside_a_database_another_job_began_reading_after_it_was_confirmed(big, monkeypatch):
    readers = Readers(monkeypatch)
    readers.jobs["eng_004"] = (3, "Sales nightly")
    asked = _create_big(big)
    assert asked.status_code == 409 and asked.json()["detail"]["confirm_shared"] is True
    answer = _create_big(big, confirm=True)
    assert answer.status_code == 202
    readers.after_the_check(monkeypatch, "eng_010", (4, "Other"))
    big.tasks.run()
    done = _task(big, answer)
    assert done["status"] == "succeeded", done.get("error")
    assert "eng_004" in _databases(big) and "eng_010" not in _databases(big) and len(_databases(big)) == 29
    [late] = [w for w in done["result"]["warnings"] if w["kind"] == sb.NOT_CONFIRMED]
    assert "eng_010" in late["message"] and late["jobs"] == [{"id": 4, "name": "Other"}]
    # the job, the chunk refused, the chunk again without eng_010 (one transaction, not one per database), the result
    assert big.store.transactions == 4


def test_a_big_create_is_refused_whole_when_a_database_is_read_by_another_job_before_its_task_writes(big, monkeypatch):
    readers = Readers(monkeypatch)
    readers.jobs["eng_004"] = (3, "Sales nightly")
    answer = _create_big(big, confirm=True)
    readers.jobs["eng_010"] = (4, "Other")             # between the request and the task's check
    big.tasks.run()
    done = _task(big, answer)
    assert done["status"] == "failed" and "eng_010" in done["error"] and "Other" in done["error"]
    assert big.store.schedules == [] and big.store.controls == []


def test_a_big_add_sets_aside_a_database_another_job_began_reading_after_it_was_confirmed(big, monkeypatch):
    _job_for_a_big_add(big, monkeypatch)
    readers = Readers(monkeypatch)
    readers.jobs["eng_004"] = (3, "Sales nightly")
    body = {"source": UPLOAD, "dry_run": False, "request_id": "add-big-1"}
    asked = big.post("/api/ingestion-jobs/7/tables", json=body)
    assert asked.status_code == 409 and asked.json()["detail"]["confirm_shared"] is True
    answer = big.post("/api/ingestion-jobs/7/tables", json={**body, "confirm_shared": True})
    assert answer.status_code == 202
    readers.after_the_check(monkeypatch, "eng_010", (4, "Other"))
    big.tasks.run()
    done = _task(big, answer)
    assert done["status"] == "succeeded", done.get("error")
    assert "eng_004" in _databases(big) and "eng_010" not in _databases(big) and len(_databases(big)) == 29
    [late] = [w for w in done["result"]["warnings"] if w["kind"] == sb.NOT_CONFIRMED]
    assert "eng_010" in late["message"]


@pytest.fixture
def prepared(monkeypatch):
    return _client(monkeypatch, Source({f"eng_{i:03d}": [f"t{t}" for t in range(5)] for i in range(30)}))


def test_a_prepared_create_sets_aside_a_database_another_job_began_reading_after_it_was_confirmed(prepared, monkeypatch):
    readers = Readers(monkeypatch)
    readers.jobs["eng_004"] = (3, "Sales nightly")
    body = {"name": "Big job", "settings": FAN_IN, "dry_run": False, "request_id": "big-1", "source": UPLOAD,
            "run": {"cadence_minutes": 60, "paused": True}}
    assert prepared.post("/api/ingestion-jobs", json=body).status_code == 409
    made = prepared.post("/api/ingestion-jobs", json={**body, "confirm_shared": True})
    assert made.status_code == 200
    readers.jobs["eng_010"] = (4, "Other")             # after Create, before the prepare task writes
    prepared.tasks.run()
    record = _record(prepared)
    assert record["state"] == p.NEEDS_YOU and p.counts_of(record)[p.CLASH] == 1
    [entry] = record["set_aside"].values()
    assert entry["database"] == "eng_010" and "Other" in entry["why"] and "confirm" in entry["why"]
    assert _tables(prepared) == 145 and any(row["src_database"] == "eng_004" for row in prepared.store.controls)


CSV = "src_connection,src_database,src_schema,src_table,select_list,primary_key\n" + "".join(
    f'sql_a,{database},gen,t{t},"id, a",id\n' for database in ("eng_004", "eng_010") for t in range(2))


def test_a_create_written_in_one_transaction_is_refused_whole_for_a_database_it_did_not_confirm(big, monkeypatch):
    readers = Readers(monkeypatch)
    readers.jobs["eng_004"] = (3, "Sales nightly")
    check = main._refuse_job_rows

    def then_a_reader(*args, **kwargs):                          # once the request has checked the rule
        readers.jobs["eng_010"] = (4, "Other")
        return check(*args, **kwargs)

    monkeypatch.setattr(main, "_refuse_job_rows", then_a_reader)
    answer = big.post("/api/ingestion-jobs", json={"name": "Small job", "settings": FAN_IN, "dry_run": False,
                                                   "request_id": "small-1", "csv": CSV, "confirm_shared": True})
    assert answer.status_code == 409, answer.text
    assert answer.json()["detail"]["reason"] == sb.NOT_CONFIRMED
    assert [share["database"] for share in answer.json()["detail"]["shares"]] == ["eng_010"]
    assert big.store.controls == []


def test_an_add_written_in_one_transaction_is_refused_whole_for_a_database_it_did_not_confirm(big, monkeypatch):
    _job_for_a_big_add(big, monkeypatch)
    fetch, locked = main.db.fetch, {q.schedule_sql(): q.schedule_sql(),
                                    q.groups_control_rows_sql(for_update=True): q.groups_control_rows_sql()}
    # The job's own reads inside the add's transaction, answered as the fixture answers them outside it.
    monkeypatch.setattr(main.db, "fetch", lambda cur, sql, params=(): main.db.query(locked[sql], params)
                        if sql in locked else fetch(cur, sql, params))
    readers = Readers(monkeypatch)
    readers.jobs["eng_004"] = (3, "Sales nightly")
    readers.after_the_check(monkeypatch, "eng_010", (4, "Other"))
    answer = big.post("/api/ingestion-jobs/7/tables", json={"csv": CSV, "dry_run": False, "request_id": "add-1",
                                                            "confirm_shared": True})
    assert answer.status_code == 409, answer.text
    assert answer.json()["detail"]["reason"] == sb.NOT_CONFIRMED
    assert big.store.controls == []
