"""One copy of the ingestion job per app job that sets its own cluster, and one copy of the check job per app job
that sets its own check compute (pure; run by cluster_copies.ipynb).

An app job's runs start the bundle's ``lakefed_ingest`` job, and neither a ``run_job`` task nor run-now can change
a job's cluster. So an app job whose cluster differs (its schedule's ``options.cluster``: driver type, worker type,
worker count) gets its own copy of ``lakefed_ingest``: the same tasks, parameters and libraries, with only those
cluster settings changed. The copy is made by the ``lakefed_ingest_cluster_copies`` job, which runs as the deployer
like ``lakefed_ingest``, so the copy runs with exactly the ingestion job's rights. An app job at the defaults uses
the bundle's job, and its copy, if any, is deleted.

The bundle's job is copied again on every run, so a redeploy reaches the copies the next time the job runs (the app
starts it on every cluster change and every Sync jobs).

A copy is found by its tags before a new one is made (``adoptable``), so a copy whose id was never recorded is
adopted rather than duplicated.

The check job (``lakefed_ingest_check``) runs on serverless. A "Check first" app job whose check compute differs (its
schedule's ``options.check_compute``: a job cluster, or an existing all-purpose cluster) gets its own copy of the check
job in the same way, with only its task's compute changed (``check_copy_settings``); its wrapper starts that copy. The
two kinds of copy carry a kind tag (``TAG_KIND``), so neither is ever taken for the other."""
import copy
import uuid
from typing import Dict, List, Optional

CLUSTER_KEYS = ("driver_node_type_id", "node_type_id", "num_workers")
# Tags on a copy: the schedule it serves, and the app deployment (Lakebase instance/database) it belongs to, so a
# copies job never touches another deployment's copies.
TAG_SCHEDULE = "lakefed_ingest_copy_of_schedule"
TAG_OWNER = "lakefed_ingest_app"
# Parts of the bundle's job a copy leaves out: its own triggers (the app job's wrapper starts it) and the markers
# that make it bundle-managed (a copy is managed by this job instead).
NOT_COPIED = ("schedule", "trigger", "continuous", "deployment", "edit_mode")
# The two kinds of copy, the tag that tells them apart (a copy made before the check kind has none: an ingestion copy),
# and the schedule option each kind's copy is recorded in.
INGEST, CHECK = "ingest", "check"
TAG_KIND = "lakefed_ingest_copy_kind"
RECORDED_IN = {INGEST: "ingest_copy_job_id", CHECK: "check_copy_job_id"}
# A check copy's compute: a job cluster (as the Jobs task compute section's job cluster) or an existing all-purpose
# cluster. Serverless is the check job itself, so it needs no copy.
JOB_CLUSTER, EXISTING_CLUSTER = "job_cluster", "existing_cluster"
CHECK_CLUSTER_KEY = "check_cluster"
# What a check copy's job cluster takes from the ingestion job's cluster: its runtime, access mode and the user it is
# assigned to, cloud settings, instance pools, init scripts, environment variables, policy and tags (what it may need to
# reach a source or Lakebase). Not its Spark settings, which tune the ingestion sweep (FAIR pools).
TEMPLATE_KEYS = ("spark_version", "data_security_mode", "single_user_name", "runtime_engine", "custom_tags",
                 "azure_attributes", "aws_attributes", "gcp_attributes", "instance_pool_id", "driver_instance_pool_id",
                 "init_scripts", "spark_env_vars", "policy_id", "apply_policy_default_values")
# On an instance pool, the pool sets the node types: a cluster that names them as well is refused by the Jobs API.
POOL_KEYS = ("instance_pool_id", "driver_instance_pool_id")
# A job cluster with no workers runs on its driver alone, which Databricks calls a single-node cluster.
SINGLE_NODE_CONF = {"spark.databricks.cluster.profile": "singleNode", "spark.master": "local[*, 4]"}
SINGLE_NODE_TAG = {"ResourceClass": "SingleNode"}


# The access modes a check copy runs in on an existing cluster: Dedicated (formerly single user), as the ingestion
# job's cluster is, or Auto once assigned to a user (it then runs dedicated). The app refuses the others on save with
# the same rule (app/src/compute.py, runs_dedicated; tests/cluster_copies_test.py pins the two together).
CHECK_ACCESS_MODES = ("SINGLE_USER", "DATA_SECURITY_MODE_DEDICATED")
AUTO_ACCESS_MODE = "DATA_SECURITY_MODE_AUTO"


def runs_dedicated(access_mode: Optional[str], single_user_name: Optional[str]) -> bool:
    return access_mode in CHECK_ACCESS_MODES or (access_mode == AUTO_ACCESS_MODE and bool(single_user_name))
# The cluster permission levels that let a user attach a run to a cluster, lowest first.
ATTACH_LEVELS = ("CAN_ATTACH_TO", "CAN_RESTART", "CAN_MANAGE", "IS_OWNER")


def existing_cluster_refusal(cluster: dict, deployer: str, groups: List[str],
                             acl: Optional[List[dict]] = None) -> Optional[str]:
    """Why a check copy can't run on an existing cluster as the deployer, or None. ``cluster`` is the Clusters API's
    cluster, as the deployer reads it; ``groups`` the deployer's groups (with the groups they are in); ``acl`` the
    cluster's access list (Permissions API entries as dicts), None when the deployer can't read it, and then Databricks
    decides at run time. Refused: an access mode the check doesn't run in, a dedicated cluster assigned to someone
    else, and an access list that gives the deployer nothing that attaches."""
    name = cluster.get("cluster_name") or cluster.get("cluster_id")
    mode = cluster.get("data_security_mode")
    if not runs_dedicated(mode, cluster.get("single_user_name")):
        return (f"cluster {name} has access mode {mode or 'none'}: the check runs on a Dedicated (single user) "
                "cluster, as the ingestion job's cluster is")
    member_of = {deployer.lower(), *(g.lower() for g in groups)}
    assigned = cluster.get("single_user_name")
    if assigned and assigned.lower() not in member_of:
        return (f"cluster {name} is dedicated to {assigned}, and the check copy runs as the deployer ({deployer}): "
                "assign it to the deployer, or choose another cluster")
    if acl is None or "admins" in groups:
        return None
    member_of |= {"users"}
    def holder(entry: dict) -> str:
        return (entry.get("user_name") or entry.get("group_name") or entry.get("service_principal_name") or "").lower()
    levels = [p.get("permission_level") for entry in acl if holder(entry) in member_of
              for p in entry.get("all_permissions") or []]
    if any(level in ATTACH_LEVELS for level in levels):
        return None
    return (f"the deployer ({deployer}), who the check copy runs as, can't attach to cluster {name}: its owner gives "
            "the deployer Can Attach To in the cluster's Permissions")


def cluster_of(schedule: dict) -> Optional[dict]:
    """The cluster an app job asks for ({key: value} for CLUSTER_KEYS), or None to use the bundle's job."""
    options = schedule.get("options") or {}
    wanted = options.get("cluster") if isinstance(options, dict) else None
    if not wanted:
        return None
    return {k: wanted[k] for k in CLUSTER_KEYS if wanted.get(k) not in (None, "")}


def check_compute_of(schedule: dict) -> Optional[dict]:
    """The check compute a "Check first" app job asks for ({"kind": job_cluster, CLUSTER_KEYS...} or {"kind":
    existing_cluster, "cluster_id"}), or None to use the check job itself (serverless, or not a check job)."""
    if (schedule.get("job_variant") or "default") != CHECK:
        return None
    options = schedule.get("options") or {}
    wanted = options.get("check_compute") if isinstance(options, dict) else None
    if not isinstance(wanted, dict):
        return None
    if wanted.get("kind") == JOB_CLUSTER:
        return {"kind": JOB_CLUSTER, **{k: wanted[k] for k in CLUSTER_KEYS if wanted.get(k) not in (None, "")}}
    if wanted.get("kind") == EXISTING_CLUSTER and wanted.get("cluster_id"):
        return {"kind": EXISTING_CLUSTER, "cluster_id": str(wanted["cluster_id"])}
    return None


def wanted_of(kind: str, schedule: dict) -> Optional[dict]:
    """What a schedule asks a copy of this kind to run on, or None for no copy."""
    return check_compute_of(schedule) if kind == CHECK else cluster_of(schedule)


def copy_name(schedule_name: str, kind: str = INGEST) -> str:
    return f"lakefed_ingest_check: {schedule_name}" if kind == CHECK else f"lakefed_ingest: {schedule_name}"


def is_ours(tags: dict, schedule_id, owner: str, kind: str = INGEST) -> bool:
    """Whether a job's tags say it is this schedule's copy of this kind for this owner (no kind tag: an ingestion
    copy, as every copy was before check copies)."""
    return (tags.get(TAG_SCHEDULE) == str(schedule_id) and tags.get(TAG_OWNER) == owner[:255]
            and tags.get(TAG_KIND, INGEST) == kind)


def matching_copies(found_jobs: List[dict], schedule_id: int, owner: str, kind: str = INGEST) -> List[int]:
    """The job ids, lowest first, of the found jobs whose tags say they are this schedule's copy of this kind for this
    owner.

    ``found_jobs`` are Jobs API list entries from a lookup by ``copy_name``. The name only narrows that lookup, so the
    tags decide: a job with the same name that belongs to another schedule, another deployment or the other kind of
    copy, or that has no tags of ours, is not a match."""
    return sorted(int(job["job_id"]) for job in found_jobs
                  if is_ours((job.get("settings") or {}).get("tags") or {}, schedule_id, owner, kind))


def adoptable(found_jobs: List[dict], schedule_id: int, owner: str, kind: str = INGEST) -> Optional[int]:
    """The copy to adopt instead of making a new one: the lowest-id match (see matching_copies), or None.

    Adopting it means the plan updates it and records its id, so a copy whose id was never recorded (its run stopped
    before the record was written) is picked up rather than duplicated. A schedule is looked up by name only when it
    has no recorded copy of its own, so a schedule renamed after its copy was made keeps that copy by its recorded
    id."""
    matches = matching_copies(found_jobs, schedule_id, owner, kind)
    return matches[0] if matches else None


def surplus(found_jobs: List[dict], schedule_id: int, owner: str, kind: str = INGEST) -> List[dict]:
    """The matches that are not adopted, each as {"job_id", "name", "tags"}, to be listed for someone to remove by
    hand. Every match is an unrecorded copy (a schedule with a recorded copy is not looked up), and the app starts only
    the recorded copy, so a second one is idle; it is never deleted here, as a job in someone's workspace is theirs to
    remove."""
    extra = set(matching_copies(found_jobs, schedule_id, owner, kind)[1:])
    return sorted(({"job_id": int(job["job_id"]), "name": (job.get("settings") or {}).get("name"),
                    "tags": (job.get("settings") or {}).get("tags") or {}}
                   for job in found_jobs if int(job["job_id"]) in extra), key=lambda e: e["job_id"])


def copy_settings(bundle_job: dict, schedule: dict, cluster: dict, owner: str) -> dict:
    """Jobs API 2.2 settings of a schedule's copy: the bundle job's settings with its job clusters set to
    ``cluster`` (a worker count replaces any autoscale range). A job cluster on an instance pool keeps the pool's node
    types: the Jobs API refuses a pooled cluster that names them too."""
    settings = {k: v for k, v in copy.deepcopy(bundle_job).items() if k not in NOT_COPIED}
    settings["name"] = copy_name(schedule["name"])
    settings["description"] = (f"Managed by lakefed_ingest_cluster_copies for the app job '{schedule['name']}': a copy "
                               "of lakefed_ingest with its own cluster. Change the cluster in the app's Edit view; "
                               "changes made here are undone by the next copy.")
    for job_cluster in settings.get("job_clusters") or []:
        new_cluster = job_cluster.setdefault("new_cluster", {})
        pooled = any(new_cluster.get(k) for k in POOL_KEYS)
        new_cluster.update({k: v for k, v in cluster.items()
                            if not (pooled and k in ("driver_node_type_id", "node_type_id"))})
        if "num_workers" in cluster:
            new_cluster.pop("autoscale", None)
            new_cluster["num_workers"] = int(cluster["num_workers"])
    settings["tags"] = {**(settings.get("tags") or {}), TAG_SCHEDULE: str(schedule["id"]), TAG_OWNER: owner[:255]}
    return settings


def _libraries(packages: List[str]) -> List[dict]:
    return [{"pypi": {"package": p}} for p in packages]


def check_cluster(compute: dict, template: dict) -> dict:
    """A check copy's job cluster: what it takes from the ingestion job's cluster (``template``, its ``new_cluster``;
    TEMPLATE_KEYS), with the driver type, worker type and workers the app job asks for, and otherwise the template's.
    On the template's instance pool the pool sets the node types, so none are named. No workers is a single-node
    cluster."""
    cluster = {k: copy.deepcopy(template[k]) for k in TEMPLATE_KEYS if k in template}
    pooled = any(template.get(k) for k in POOL_KEYS)
    for key in ("driver_node_type_id", "node_type_id"):
        if not pooled and (compute.get(key) or template.get(key)):
            cluster[key] = compute.get(key) or template[key]
    if "num_workers" in compute:
        cluster["num_workers"] = int(compute["num_workers"])
    elif "autoscale" in template:
        cluster["autoscale"] = copy.deepcopy(template["autoscale"])
    else:
        cluster["num_workers"] = int(template.get("num_workers") or 0)
    if cluster.get("num_workers") == 0:
        cluster["spark_conf"] = dict(SINGLE_NODE_CONF)
        cluster["custom_tags"] = {**(cluster.get("custom_tags") or {}), **SINGLE_NODE_TAG}
    return cluster


def check_copy_settings(bundle_check_job: dict, schedule: dict, compute: dict, owner: str,
                        cluster_template: Optional[dict] = None) -> dict:
    """Jobs API 2.2 settings of a schedule's copy of the check job: the bundle's check job with each serverless task
    moved to the compute asked for. A task leaves its serverless environment and installs that environment's packages
    as libraries instead; the copy keeps no environments, since none of its tasks uses one."""
    settings = {k: v for k, v in copy.deepcopy(bundle_check_job).items() if k not in NOT_COPIED + ("environments",)}
    packages = {e.get("environment_key"): list((e.get("spec") or {}).get("dependencies") or [])
                for e in bundle_check_job.get("environments") or []}
    settings["name"] = copy_name(schedule["name"], CHECK)
    settings["description"] = (f"Managed by lakefed_ingest_cluster_copies for the app job '{schedule['name']}': a copy "
                               "of lakefed_ingest_check with its own check compute. Change it in the app's Edit view; "
                               "changes made here are undone by the next copy.")
    for task in settings.get("tasks") or []:
        environment = task.pop("environment_key", None)
        for other in ("job_cluster_key", "existing_cluster_id", "new_cluster"):
            task.pop(other, None)
        if environment:
            have = {(lib.get("pypi") or {}).get("package") for lib in task.get("libraries") or []}
            task["libraries"] = (task.get("libraries") or []) + _libraries(
                [p for p in packages.get(environment, []) if p not in have])
        if compute["kind"] == JOB_CLUSTER:
            task["job_cluster_key"] = CHECK_CLUSTER_KEY
        else:
            task["existing_cluster_id"] = compute["cluster_id"]
    if compute["kind"] == JOB_CLUSTER:
        settings["job_clusters"] = [{"job_cluster_key": CHECK_CLUSTER_KEY,
                                     "new_cluster": check_cluster(compute, cluster_template or {})}]
    else:
        settings.pop("job_clusters", None)
    settings["tags"] = {**(settings.get("tags") or {}), TAG_SCHEDULE: str(schedule["id"]), TAG_OWNER: owner[:255],
                        TAG_KIND: CHECK}
    return settings


def plan(schedules: List[dict], copies: Dict[str, int], bundle_job: dict, owner: str,
         extras: Optional[Dict[str, List[dict]]] = None, kind: str = INGEST,
         cluster_template: Optional[dict] = None) -> List[dict]:
    """What to do: {"action": create | update | delete | extra, "schedule_id", "job_id" (update, delete, extra),
    "settings" (create, update), "name" and "tags" (extra)}, for the copies of one kind (``bundle_job`` is that kind's
    bundle job: the ingestion job, or the check job, whose copies take ``cluster_template``, the ingestion job's
    cluster). ``schedules`` are every schedule to consider (a deleted one has ``deleted_at``); ``copies`` maps a
    schedule id (text) to its copy's job id, as found by its tags; ``extras`` maps a schedule id to its unrecorded
    copies that were not adopted (``surplus``): each is listed as an "extra" action, for removal by hand, and nothing
    is done to it."""
    out = []
    wanted = {str(s["id"]): s for s in schedules if s.get("deleted_at") is None and wanted_of(kind, s)}
    for sid, schedule in sorted(wanted.items()):
        if kind == CHECK:
            compute = check_compute_of(schedule)
            assert compute is not None          # wanted keeps only the schedules that ask for a check compute
            settings = check_copy_settings(bundle_job, schedule, compute, owner, cluster_template)
        else:
            cluster = cluster_of(schedule)
            assert cluster is not None          # wanted keeps only the schedules that ask for a cluster of their own
            settings = copy_settings(bundle_job, schedule, cluster, owner)
        if sid in copies:
            out.append({"action": "update", "schedule_id": int(sid), "job_id": copies[sid], "settings": settings})
        else:
            out.append({"action": "create", "schedule_id": int(sid), "settings": settings})
    considered = {str(s["id"]) for s in schedules}
    for sid, job_id in sorted(copies.items()):
        if sid in considered and sid not in wanted:
            out.append({"action": "delete", "schedule_id": int(sid), "job_id": job_id})
    for sid, found in sorted((extras or {}).items()):
        out += [{"action": "extra", "schedule_id": int(sid), **extra} for extra in found]
    return out


def principal_of(identity: str) -> dict:
    """The access-control entry for a deployer or app identity. A service principal's user name is its application
    id (a UUID), and the permissions API refuses that as a user, so a UUID is named as a service principal."""
    try:
        uuid.UUID(identity)
    except ValueError:
        return {"user_name": identity}
    return {"service_principal_name": identity}


def copy_permissions(bundle_acl: List[dict], app_principal: Optional[str], owner_user: str) -> List[dict]:
    """A copy's access list: the bundle job's own direct grants (so whoever may run or manage the ingestion job may
    run or manage its copies, as the app's checks expect), the deployer as owner, and the app's service principal
    with Can Manage (it starts the copy and reads its access list)."""
    owner = principal_of(owner_user)
    out = [{**owner, "permission_level": "IS_OWNER"}]
    for entry in bundle_acl:
        direct = [p["permission_level"] for p in entry.get("all_permissions") or []
                  if not p.get("inherited") and p["permission_level"] != "IS_OWNER"]
        principal = {k: entry[k] for k in ("user_name", "group_name", "service_principal_name") if entry.get(k)}
        if direct and principal and principal != owner and principal.get("service_principal_name") != app_principal:
            out.append({**principal, "permission_level": direct[0]})
    if app_principal:
        out.append({"service_principal_name": app_principal, "permission_level": "CAN_MANAGE"})
    return out
