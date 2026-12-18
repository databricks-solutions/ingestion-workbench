"""The ingestion job's parameters line up: every widget the notebook reads is passed by the job task
and declared as a job parameter, and each tuning parameter defaults to the bundle variable of the same
name (the collection, the work list and the Lakebase names have their own defaults)."""
import json
import re
from pathlib import Path

import discovery
import launcher
import table_retry

ROOT = Path(__file__).resolve().parents[1]
OWN_DEFAULTS = {"task_collection", "work_id", "db_instance", "db_name"}


def _code(notebook_path="src/lakefed_ingest/ingest.ipynb"):
    notebook = json.loads((ROOT / notebook_path).read_text())
    return "\n".join(c["source"] if isinstance(c["source"], str) else "".join(c["source"])
                     for c in notebook["cells"] if c["cell_type"] == "code")


def _widgets(notebook_path="src/lakefed_ingest/ingest.ipynb"):
    return set(re.findall(r'widget\("([a-z_]+)"', _code(notebook_path)))


def test_every_notebook_widget_is_a_job_parameter_with_a_bundle_variable():
    job = (ROOT / "resources/lakefed_ingest.yml").read_text()
    bundle = (ROOT / "databricks.yml").read_text()
    passed = set(re.findall(r'^\s+([a-z_]+): "\{\{job\.parameters\.\1\}\}"', job, re.M))
    declared = set(re.findall(r"^\s+- name: ([a-z_]+)$", job, re.M))
    defaults = dict(re.findall(r"^\s+- name: ([a-z_]+)\n\s+default: \$\{var\.([a-z_]+)\}", job, re.M))
    variables = set(re.findall(r"^  ([a-z_]+):\n    description:", bundle, re.M))
    widgets = _widgets()
    assert {"table_retries", "table_retry_budget"} <= widgets
    assert widgets - passed == set()
    assert widgets - declared == set()
    tuning = widgets - OWN_DEFAULTS
    assert {w for w in tuning if defaults.get(w) != w} == set()
    assert tuning - variables == set()


def test_table_retries_default_to_two():
    bundle = (ROOT / "databricks.yml").read_text()
    assert re.search(r'^  table_retries:\n    description: .*\n    default: "2"$', bundle, re.M)


def test_table_retry_budget_defaults_to_zero_in_the_bundle_and_the_engine():
    bundle = (ROOT / "databricks.yml").read_text()
    assert re.search(r'^  table_retry_budget:\n    description: .*\n    default: "0"$', bundle, re.M)
    assert table_retry.DEFAULT_BUDGET == 0
    assert 'widget("table_retry_budget", str(table_retry.DEFAULT_BUDGET))' in _code()


def test_every_discover_widget_is_a_job_parameter_and_the_workers_and_cap_take_bundle_variables():
    job = (ROOT / "resources/lakefed_ingest_discover.yml").read_text()
    bundle = (ROOT / "databricks.yml").read_text()
    passed = set(re.findall(r'^\s+([a-z_]+): "\{\{job\.parameters\.\1\}\}"', job, re.M))
    declared = set(re.findall(r"^\s+- name: ([a-z_]+)$", job, re.M))
    variables = set(re.findall(r"^  ([a-z_]+):\n    description:", bundle, re.M))
    widgets = _widgets("src/lakefed_ingest/discover_tables.ipynb")
    assert {"discover_workers", "max_queries_per_source"} <= widgets
    assert widgets - passed == set()
    assert widgets - declared == set()
    for name in ("discover_workers", "max_queries_per_source"):
        assert re.search(rf"^\s+- name: {name}\n\s+default: \${{var\.{name}}}$", job, re.M)
        assert name in variables


def test_discover_workers_default_to_the_designs_32_and_match_the_discovery_module():
    bundle = (ROOT / "databricks.yml").read_text()
    assert re.search(r'^  discover_workers:\n    description: .*\n    default: "32"$', bundle, re.M)
    assert discovery.DEFAULT_WORKERS == 32
    assert re.search(r'^  max_queries_per_source:\n    description: .*\n    default: "0"$', bundle, re.M)


def test_split_changes_mb_has_one_default_in_the_bundle_and_the_notebook():
    # Every deployed job runs with the bundle variable's default; the notebook's own fallback (a run outside the
    # job) is the same value. Splitting is off by default ("0"): a job turns it on by setting the parameter, and
    # the lab timing (PR 68) found the change-list path slower than one read on small change sets.
    bundle = (ROOT / "databricks.yml").read_text()
    default = re.search(r'^  split_changes_mb:\n    description: .*\n    default: "(\d+)"$', bundle, re.M).group(1)
    assert f'widget("split_changes_mb", "{default}")' in _code()


def test_split_changes_mb_reaches_the_ingestion_run_from_both_jobs():
    # The ingestion job passes its parameter to the notebook; the check job declares it, passes it to its own
    # notebook, and hands it on to each run it starts (launcher.RUN_PARAMETERS), blank = the ingestion job's default.
    for path in ("resources/lakefed_ingest.yml", "resources/lakefed_ingest_check.yml"):
        job = (ROOT / path).read_text()
        assert re.search(r'^\s+split_changes_mb: "\{\{job\.parameters\.split_changes_mb\}\}"$', job, re.M), path
        assert re.search(r"^\s+- name: split_changes_mb$", job, re.M), path
    check = (ROOT / "resources/lakefed_ingest_check.yml").read_text()
    assert re.search(r'^\s+- name: split_changes_mb\n\s+default: ""$', check, re.M)
    assert "split_changes_mb" in launcher.RUN_PARAMETERS
    assert launcher.run_parameters({"split_changes_mb": "0"}) == {"split_changes_mb": "0"}
    assert launcher.run_parameters({"split_changes_mb": " "}) == {}


NOTEBOOK_JOBS = {
    "ingest": "lakefed_ingest", "check_launch": "lakefed_ingest_check", "delete_job": "lakefed_ingest_delete_job",
    "cluster_copies": "lakefed_ingest_cluster_copies", "discover_tables": "lakefed_ingest_discover",
    "apply_lakebase_schema": "lakefed_ingest_setup",
}


def test_every_notebook_has_its_jobs_log_level_parameter_defaulting_to_the_bundle_variable():
    # Issue #96: each job that runs a notebook declares log_level (default INFO, a bundle variable of the same name),
    # passes it to the notebook, and the notebook gives it to iw_log.setup.
    bundle = (ROOT / "databricks.yml").read_text()
    assert re.search(r"^  log_level:\n    description: .*\n    default: INFO$", bundle, re.M)
    for notebook, job_file in NOTEBOOK_JOBS.items():
        job = (ROOT / f"resources/{job_file}.yml").read_text()
        assert re.search(r'^\s+log_level: "\{\{job\.parameters\.log_level\}\}"$', job, re.M), job_file
        # The check's is blank: it forwards a level to the runs it starts only when set, so it never overrides an
        # ingestion job's own (review of PR 103).
        default = '""' if job_file == "lakefed_ingest_check" else r"\$\{var\.log_level\}"
        assert re.search(rf"^\s+- name: log_level\n\s+default: {default}$", job, re.M), job_file
        code = _code(f"src/lakefed_ingest/{notebook}.ipynb")
        assert re.search(r'iw_log\.setup\((?:log_level|widget\("log_level", "INFO"\))', code), notebook
        assert re.search(r'widget\("log_level", "(INFO|)"\)', code), notebook



def test_the_bundles_default_log_level_is_a_level():
    bundle = (ROOT / "databricks.yml").read_text()
    default = re.search(r"^  log_level:\n    description: .*\n    default: (\w+)$", bundle, re.M).group(1)
    assert default in ("DEBUG", "INFO", "WARNING", "ERROR")
