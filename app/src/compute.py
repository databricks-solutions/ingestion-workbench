"""What a job runs on, as the job Edit view shows it: every task's compute, read from the job's settings (the Jobs API
``settings`` as a dict), each value with where it comes from.

The ingestion cluster is set in the bundle (resources/lakefed_ingest.yml, from databricks.yml variables), so a value's
"source" names the bundle variable or file that sets it; an app job with its own cluster runs a copy of the ingestion
job whose types and workers that app job sets (cluster_copies)."""
from typing import List, Optional

BUNDLE_FILE = "resources/lakefed_ingest.yml"
OUTSIDE_BUNDLE = "the job's cluster, set outside the bundle variables"
OWN_CLUSTER = "this job's own cluster (Job cluster, above)"
OWN_CHECK_COMPUTE = "this job's own check compute (Check compute, above)"


def _field(name: str, value: str, source: str) -> dict:
    return {"name": name, "value": value, "source": source}


def _from_variable(name: str, key: str, value: str, cluster: dict, own_cluster: bool = False,
                   own_source: str = OWN_CLUSTER) -> dict:
    """A cluster setting the bundle sets from a variable; once the cluster no longer carries the key (an
    autoscale cluster has no num_workers), its value was set some other way. On a job's own copy of the ingestion
    job, the job's own cluster sets it."""
    if own_cluster:
        return _field(name, value, own_source)
    if key not in cluster:
        return _field(name, value, OUTSIDE_BUNDLE)
    return _field(name, value, f"bundle variable {key} (databricks.yml)")


def _workers(cluster: dict) -> str:
    autoscale = cluster.get("autoscale")
    if autoscale:
        return f"autoscale {autoscale.get('min_workers')} to {autoscale.get('max_workers')}"
    workers = int(cluster.get("num_workers") or 0)
    return f"{workers} (single node)" if workers == 0 else str(workers)


def _settings_text(pairs: Optional[dict]) -> str:
    return ", ".join(f"{k}={v}" for k, v in sorted((pairs or {}).items())) or "none"


def _cluster_fields(cluster: dict, own_cluster: bool = False, own_source: str = OWN_CLUSTER) -> List[dict]:
    workers_node = cluster.get("node_type_id") or "the workspace default"
    driver = cluster.get("driver_node_type_id") or "same as the workers"
    return [
        _field("Runtime", cluster.get("spark_version") or "the workspace default", BUNDLE_FILE),
        _from_variable("Driver node type", "driver_node_type_id", driver, cluster, own_cluster, own_source),
        _from_variable("Worker node type", "node_type_id", workers_node, cluster, own_cluster, own_source),
        _from_variable("Workers", "num_workers", _workers(cluster), cluster, own_cluster, own_source),
        _field("Access mode", cluster.get("data_security_mode") or "the workspace default", BUNDLE_FILE),
        _field("Spark settings", _settings_text(cluster.get("spark_conf")), BUNDLE_FILE),
        _field("Tags", _settings_text(cluster.get("custom_tags")), BUNDLE_FILE),
    ]


# Clusters made in the UI or through the API are all-purpose clusters; a job's own clusters are not offered.
ALL_PURPOSE_SOURCES = ("UI", "API")
# remote_query, which the check uses for sources read through a Unity Catalog connection, needs this runtime or above
# on a cluster (docs/deploy.md, "Compute for the check").
REMOTE_QUERY_RUNTIME = (18, 3)
# The access modes a check runs in on an existing cluster: dedicated (formerly single user), as the ingestion job's own
# cluster is (SINGLE_USER), so it reads Unity Catalog connections and Lakebase as the deployer it runs as. An Auto
# cluster (the simplified compute form's) runs dedicated once it is assigned to a user. The copies job applies the same
# rule (src/lakefed_ingest/cluster_copies.py, runs_dedicated; tests/cluster_copies_test.py pins the two together).
CHECK_ACCESS_MODES = ("SINGLE_USER", "DATA_SECURITY_MODE_DEDICATED")
AUTO_ACCESS_MODE = "DATA_SECURITY_MODE_AUTO"


def runs_dedicated(access_mode: Optional[str], single_user_name: Optional[str]) -> bool:
    return access_mode in CHECK_ACCESS_MODES or (access_mode == AUTO_ACCESS_MODE and bool(single_user_name))
ACCESS_MODE_NAMES = {"NONE": "No isolation shared", "USER_ISOLATION": "Standard", "DATA_SECURITY_MODE_STANDARD": "Standard",
                     "DATA_SECURITY_MODE_AUTO": "Auto", "LEGACY_TABLE_ACL": "Table ACL (legacy)",
                     "LEGACY_PASSTHROUGH": "Credential passthrough (legacy)",
                     "LEGACY_SINGLE_USER": "Single user (legacy passthrough)",
                     "LEGACY_SINGLE_USER_STANDARD": "Single user standard (legacy)"}


def access_problem(access_mode: Optional[str], single_user_name: Optional[str] = None) -> Optional[str]:
    """Why a check can't run on an existing cluster of this access mode (the Databricks compute form's Access mode), or
    None when it can."""
    if runs_dedicated(access_mode, single_user_name):
        return None
    name = ACCESS_MODE_NAMES.get(access_mode or "", access_mode or "no access mode")
    return (f"its access mode is {name}: the check runs on a Dedicated (single user) cluster, as the ingestion job's "
            "cluster is, assigned to the deployer the check runs as")


def runtime_of(spark_version: Optional[str]) -> Optional[tuple]:
    """A cluster's Databricks Runtime as (major, minor) from its spark_version ("18.3.x-scala2.13"), or None when it
    can't be read. "18.x" (the latest 18) counts as 18.99."""
    head = str(spark_version or "").split("-")[0].split(".")
    try:
        return int(head[0]), 99 if len(head) > 1 and head[1] == "x" else int(head[1])
    except (ValueError, IndexError):
        return None


def cluster_choice(cluster: dict) -> Optional[dict]:
    """One all-purpose cluster (a Clusters API list entry, as a dict) as the check compute's choice shows it: its id,
    name, state, runtime, access mode and the user a dedicated cluster is assigned to, whether its runtime runs
    remote_query, and why a check can't run in its access mode (access_problem); None for a job's own cluster."""
    if cluster.get("cluster_source") not in ALL_PURPOSE_SOURCES or not cluster.get("cluster_id"):
        return None
    runtime = runtime_of(cluster.get("spark_version"))
    return {"id": cluster["cluster_id"], "name": cluster.get("cluster_name") or cluster["cluster_id"],
            "state": cluster.get("state"), "spark_version": cluster.get("spark_version"),
            "access_mode": cluster.get("data_security_mode"), "single_user_name": cluster.get("single_user_name"),
            "access_problem": access_problem(cluster.get("data_security_mode"), cluster.get("single_user_name")),
            "runtime_ok": runtime is not None and runtime >= REMOTE_QUERY_RUNTIME}


def describe(settings: dict, own_cluster: bool = False, own_source: str = OWN_CLUSTER) -> List[dict]:
    """One entry per task of a job: its kind of compute (job cluster, serverless or an existing cluster) and the
    fields to show, each {name, value, source}. ``own_cluster``: the job is an app job's copy of the ingestion job
    (or of the check job), whose compute that app job sets, named by ``own_source``."""
    clusters = {c["job_cluster_key"]: c.get("new_cluster") or {} for c in settings.get("job_clusters") or []}
    environments = {e["environment_key"]: e.get("spec") or {} for e in settings.get("environments") or []}
    out = []
    for task in settings.get("tasks") or []:
        entry = {"task": task.get("task_key"), "cluster": None}
        if task.get("job_cluster_key") in clusters:
            entry.update(kind="job cluster", cluster=task["job_cluster_key"],
                         fields=_cluster_fields(clusters[task["job_cluster_key"]], own_cluster, own_source))
        elif task.get("new_cluster"):
            entry.update(kind="job cluster", fields=_cluster_fields(task["new_cluster"], own_cluster, own_source))
        elif task.get("existing_cluster_id"):
            entry.update(kind="existing cluster",
                         fields=[_field("Cluster id", task["existing_cluster_id"],
                                        own_source if own_cluster else BUNDLE_FILE)])
        else:
            key = task.get("environment_key")
            version = (environments.get(key) or {}).get("environment_version")
            label = f"{key}, version {version}" if key and version else (key or "the default environment")
            entry.update(kind="serverless", fields=[_field("Environment", label, "the job's environments")])
        out.append(entry)
    return out
