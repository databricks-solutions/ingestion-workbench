"""The ingestion job's per-app-job copies (cluster_copies): what a copy is, and when one is made, kept or deleted."""
import json
from pathlib import Path

import cluster_copies as cc

NOTEBOOK = Path(__file__).parent.parent / "src" / "lakefed_ingest" / "cluster_copies.ipynb"

BUNDLE = {
    "name": "[dev someone] lakefed_ingest", "max_concurrent_runs": 100,
    "schedule": {"quartz_cron_expression": "0 0/15 * * * ?", "timezone_id": "UTC", "pause_status": "PAUSED"},
    "deployment": {"kind": "BUNDLE", "metadata_file_path": "/x/metadata.json"}, "edit_mode": "UI_LOCKED",
    "job_clusters": [{"job_cluster_key": "sweep_cluster", "new_cluster": {
        "spark_version": "18.x-scala2.13", "node_type_id": "Standard_D8ds_v5", "driver_node_type_id": "Standard_D16ds_v5",
        "num_workers": 1, "spark_conf": {"spark.scheduler.mode": "FAIR"}}}],
    "tasks": [{"task_key": "ingest", "job_cluster_key": "sweep_cluster", "notebook_task": {"notebook_path": "/x/ingest"}}],
    "parameters": [{"name": "task_collection", "default": ""}], "tags": {"project": "lakefed_ingest"},
}
BIG = {"driver_node_type_id": "Standard_D32ds_v5", "node_type_id": "Standard_D16ds_v5", "num_workers": 4}


def schedule(sid, name="Hourly", cluster=None, deleted=False):
    return {"id": sid, "name": name, "options": {"cluster": cluster} if cluster else {},
            "deleted_at": "2026-10-28" if deleted else None}


def found_copy(job_id, schedule_id="7", owner="inst/db"):
    """A Jobs API list entry, as the lookup by copy_name returns it."""
    return {"job_id": job_id, "settings": {"name": cc.copy_name("Hourly"),
                                           "tags": {cc.TAG_SCHEDULE: schedule_id, cc.TAG_OWNER: owner}}}


def test_a_copy_of_this_schedule_and_owner_is_adopted():
    assert cc.adoptable([found_copy(902)], 7, "inst/db") == 902


def test_a_copy_of_another_schedule_with_the_same_name_is_not_adopted():
    assert cc.adoptable([found_copy(902, schedule_id="8")], 7, "inst/db") is None


def test_a_copy_of_another_deployment_is_not_adopted():
    assert cc.adoptable([found_copy(902, owner="other/db")], 7, "inst/db") is None


def test_with_no_copy_found_nothing_is_adopted_and_a_job_without_our_tags_is_left_alone():
    untagged = {"job_id": 905, "settings": {"name": cc.copy_name("Hourly")}}
    assert cc.adoptable([], 7, "inst/db") is None
    assert cc.adoptable([untagged], 7, "inst/db") is None
    assert cc.surplus([untagged], 7, "inst/db") == []


def test_two_copies_adopt_the_lowest_id_and_the_other_is_listed_for_removal_by_hand():
    found = [found_copy(904), found_copy(902), found_copy(903, schedule_id="8")]
    assert cc.adoptable(found, 7, "inst/db") == 902
    assert cc.surplus(found, 7, "inst/db") == [
        {"job_id": 904, "name": cc.copy_name("Hourly"), "tags": {cc.TAG_SCHEDULE: "7", cc.TAG_OWNER: "inst/db"}}]


def test_the_plan_lists_an_extra_copy_and_never_deletes_it():
    extra = cc.surplus([found_copy(902), found_copy(904)], 7, "inst/db")
    actions = cc.plan([schedule(7, cluster=BIG)], {"7": 902}, BUNDLE, "inst/db", extras={"7": extra})
    assert [a["action"] for a in actions] == ["update", "extra"]
    assert actions[1] == {"action": "extra", "schedule_id": 7, "job_id": 904, "name": cc.copy_name("Hourly"),
                          "tags": {cc.TAG_SCHEDULE: "7", cc.TAG_OWNER: "inst/db"}}


def test_the_notebook_finds_a_copy_by_name_and_tags_before_it_creates_one():
    code = "\n".join(c["source"] for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"]
                     if c["cell_type"] == "code")
    lookup = code.index("w.jobs.list(name=cc.copy_name(")
    assert lookup < code.index("cc.plan(") < code.index('"/api/2.2/jobs/create"')
    assert code.index("cc.adoptable(") < code.index("cc.plan(")


def test_the_notebook_only_lists_extra_copies_and_deletes_only_a_planned_delete():
    code = "\n".join(c["source"] for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"]
                     if c["cell_type"] == "code")
    assert code.count("w.jobs.delete(") == 1 and 'w.jobs.delete(action["job_id"])' in code
    assert '"extra"' in code and "by hand" in code


def test_a_copy_is_the_bundle_job_with_only_its_cluster_changed_and_no_trigger_of_its_own():
    s = cc.copy_settings(BUNDLE, schedule(7, cluster=BIG), BIG, "inst/db")
    cluster = s["job_clusters"][0]["new_cluster"]
    assert (cluster["driver_node_type_id"], cluster["node_type_id"], cluster["num_workers"]) == (
        "Standard_D32ds_v5", "Standard_D16ds_v5", 4)
    assert cluster["spark_conf"] == {"spark.scheduler.mode": "FAIR"} and s["tasks"] == BUNDLE["tasks"]
    assert s["parameters"] == BUNDLE["parameters"] and s["max_concurrent_runs"] == 100
    assert not {"schedule", "deployment", "edit_mode"} & set(s)
    assert s["name"] == "lakefed_ingest: Hourly"
    assert s["tags"] == {"project": "lakefed_ingest", cc.TAG_SCHEDULE: "7", cc.TAG_OWNER: "inst/db"}
    assert BUNDLE["job_clusters"][0]["new_cluster"]["num_workers"] == 1      # the bundle's settings are untouched


def test_a_worker_count_replaces_an_autoscale_range():
    bundle = {**BUNDLE, "job_clusters": [{"job_cluster_key": "c", "new_cluster": {"autoscale": {"min_workers": 1, "max_workers": 8}}}]}
    cluster = cc.copy_settings(bundle, schedule(1), {"num_workers": "2"}, "o")["job_clusters"][0]["new_cluster"]
    assert cluster == {"num_workers": 2}


def test_jobs_with_their_own_cluster_get_a_copy_and_jobs_back_at_the_defaults_lose_theirs():
    schedules = [schedule(1, "New", BIG), schedule(2, "Kept", BIG), schedule(3, "Back to defaults"),
                 schedule(4, "Deleted", BIG, deleted=True)]
    actions = cc.plan(schedules, {"2": 902, "3": 903, "4": 904, "99": 999}, BUNDLE, "o")
    assert [(a["action"], a["schedule_id"], a.get("job_id")) for a in actions] == [
        ("create", 1, None), ("update", 2, 902), ("delete", 3, 903), ("delete", 4, 904)]
    # A copy of a schedule this run wasn't asked about (99) is left alone.


def test_blank_cluster_values_mean_the_bundle_jobs_own():
    assert cc.cluster_of(schedule(1, cluster={"driver_node_type_id": "", "num_workers": 2})) == {"num_workers": 2}
    assert cc.cluster_of(schedule(1)) is None


def test_a_service_principal_deployer_is_named_by_its_application_id_in_the_copy_permissions():
    app_id = "6e1c9b4a-1f2e-4d3c-9a8b-7c6d5e4f3a2b"
    acl = [{"service_principal_name": app_id, "all_permissions": [{"permission_level": "IS_OWNER"}]},
           {"group_name": "operators", "all_permissions": [{"permission_level": "CAN_MANAGE_RUN"}]}]
    assert cc.copy_permissions(acl, "app-sp", app_id) == [
        {"service_principal_name": app_id, "permission_level": "IS_OWNER"},
        {"group_name": "operators", "permission_level": "CAN_MANAGE_RUN"},
        {"service_principal_name": "app-sp", "permission_level": "CAN_MANAGE"}]


def test_the_copy_is_recorded_before_its_permissions_are_set_so_a_failure_there_is_found_next_run():
    cells = [c["source"] for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"] if c["cell_type"] == "code"]
    code = next(cell for cell in cells if "copy_permissions" in cell)
    assert code.rindex("record(kind, sid, job_id)") < code.index('"PUT"')


def test_a_copy_is_shared_as_the_ingestion_job_is_with_the_app_managing_it():
    acl = [{"user_name": "deployer@x.com", "all_permissions": [{"permission_level": "IS_OWNER"}]},
           {"group_name": "admins", "all_permissions": [{"permission_level": "CAN_MANAGE", "inherited": True}]},
           {"group_name": "operators", "all_permissions": [{"permission_level": "CAN_MANAGE_RUN"}]},
           {"service_principal_name": "app-sp", "all_permissions": [{"permission_level": "CAN_MANAGE"}]}]
    assert cc.copy_permissions(acl, "app-sp", "deployer@x.com") == [
        {"user_name": "deployer@x.com", "permission_level": "IS_OWNER"},
        {"group_name": "operators", "permission_level": "CAN_MANAGE_RUN"},
        {"service_principal_name": "app-sp", "permission_level": "CAN_MANAGE"}]


# ---- copies of the check job, for a "Check first" job's own check compute --------------------------------------------

CHECK_BUNDLE = {
    "name": "[dev someone] lakefed_ingest_check", "max_concurrent_runs": 20, "queue": {"enabled": True},
    "schedule": {"quartz_cron_expression": "0 0/15 * * * ?", "timezone_id": "UTC", "pause_status": "PAUSED"},
    "deployment": {"kind": "BUNDLE", "metadata_file_path": "/x/metadata.json"},
    "tasks": [{"task_key": "check", "environment_key": "lakebase_client",
               "notebook_task": {"notebook_path": "/x/check_launch"}}],
    "environments": [{"environment_key": "lakebase_client", "spec": {
        "environment_version": "4", "dependencies": ["psycopg[binary]", "databricks-sdk==0.145.0"]}}],
    "parameters": [{"name": "task_collections", "default": ""}], "tags": {"project": "lakefed_ingest"},
}
TEMPLATE = {"spark_version": "18.x-scala2.13", "data_security_mode": "SINGLE_USER", "node_type_id": "Standard_D8ds_v5",
            "driver_node_type_id": "Standard_D16ds_v5", "num_workers": 2, "spark_conf": {"spark.scheduler.mode": "FAIR"},
            "custom_tags": {"project": "ingestion-workbench"}}
PACKAGES = [{"pypi": {"package": "psycopg[binary]"}}, {"pypi": {"package": "databricks-sdk==0.145.0"}}]


def check_schedule(sid, compute, name="Hourly", variant="check", deleted=False):
    return {"id": sid, "name": name, "job_variant": variant, "options": {"check_compute": compute} if compute else {},
            "deleted_at": "2026-10-28" if deleted else None}


def test_a_check_copy_on_a_job_cluster_installs_the_environment_packages_and_keeps_no_environment():
    compute = {"kind": "job_cluster", "driver_node_type_id": "Standard_D4ds_v5", "num_workers": 1}
    s = cc.check_copy_settings(CHECK_BUNDLE, check_schedule(7, compute), cc.check_compute_of(check_schedule(7, compute)),
                               "inst/db", TEMPLATE)
    task = s["tasks"][0]
    assert task == {"task_key": "check", "notebook_task": {"notebook_path": "/x/check_launch"},
                    "job_cluster_key": cc.CHECK_CLUSTER_KEY, "libraries": PACKAGES}
    assert "environments" not in s and not {"schedule", "deployment"} & set(s)
    assert s["job_clusters"] == [{"job_cluster_key": cc.CHECK_CLUSTER_KEY, "new_cluster": {
        "spark_version": "18.x-scala2.13", "data_security_mode": "SINGLE_USER",
        "custom_tags": {"project": "ingestion-workbench"}, "driver_node_type_id": "Standard_D4ds_v5",
        "node_type_id": "Standard_D8ds_v5", "num_workers": 1}}]
    assert s["name"] == "lakefed_ingest_check: Hourly" and s["queue"] == {"enabled": True}
    assert s["tags"] == {"project": "lakefed_ingest", cc.TAG_SCHEDULE: "7", cc.TAG_OWNER: "inst/db", cc.TAG_KIND: "check"}
    assert CHECK_BUNDLE["tasks"][0]["environment_key"] == "lakebase_client"      # the bundle's settings are untouched


def test_a_check_copy_with_no_workers_is_a_single_node_cluster():
    compute = cc.check_compute_of(check_schedule(7, {"kind": "job_cluster", "num_workers": 0}))
    cluster = cc.check_copy_settings(CHECK_BUNDLE, check_schedule(7, compute), compute, "o", TEMPLATE)["job_clusters"][0]
    new = cluster["new_cluster"]
    assert new["num_workers"] == 0 and new["spark_conf"] == cc.SINGLE_NODE_CONF
    assert new["custom_tags"] == {"project": "ingestion-workbench", "ResourceClass": "SingleNode"}


def test_a_check_copy_on_an_existing_cluster_names_it_and_has_no_job_cluster():
    compute = {"kind": "existing_cluster", "cluster_id": "0123-456789-abcdefgh"}
    s = cc.check_copy_settings(CHECK_BUNDLE, check_schedule(7, compute), compute, "o", TEMPLATE)
    assert s["tasks"][0]["existing_cluster_id"] == "0123-456789-abcdefgh" and "job_cluster_key" not in s["tasks"][0]
    assert s["tasks"][0]["libraries"] == PACKAGES and "job_clusters" not in s and "environments" not in s


def test_only_a_check_first_job_with_a_check_compute_of_its_own_gets_a_check_copy():
    cluster = {"kind": "job_cluster", "num_workers": 1}
    schedules = [check_schedule(1, cluster, "New"), check_schedule(2, {"kind": "serverless"}, "Serverless"),
                 check_schedule(3, cluster, "Default variant", variant="default"),
                 check_schedule(4, {"kind": "existing_cluster", "cluster_id": "c-1"}, "Kept"),
                 check_schedule(5, None, "Back to serverless")]
    actions = cc.plan(schedules, {"4": 904, "5": 905}, CHECK_BUNDLE, "o", kind=cc.CHECK, cluster_template=TEMPLATE)
    assert [(a["action"], a["schedule_id"], a.get("job_id")) for a in actions] == [
        ("create", 1, None), ("update", 4, 904), ("delete", 5, 905)]
    assert actions[0]["settings"]["name"] == "lakefed_ingest_check: New"


def test_an_ingestion_copy_and_a_check_copy_are_never_taken_for_each_other():
    check_copy = {"job_id": 910, "settings": {"tags": {cc.TAG_SCHEDULE: "7", cc.TAG_OWNER: "o", cc.TAG_KIND: "check"}}}
    older_copy = {"job_id": 911, "settings": {"tags": {cc.TAG_SCHEDULE: "7", cc.TAG_OWNER: "o"}}}
    assert cc.adoptable([check_copy, older_copy], 7, "o") == 911
    assert cc.adoptable([check_copy, older_copy], 7, "o", cc.CHECK) == 910
    assert cc.copy_name("Hourly", cc.CHECK) != cc.copy_name("Hourly")


def test_a_check_compute_of_a_job_cluster_ignores_blank_values():
    compute = {"kind": "job_cluster", "driver_node_type_id": "", "node_type_id": "Standard_D4ds_v5", "num_workers": None}
    assert cc.check_compute_of(check_schedule(1, compute)) == {"kind": "job_cluster", "node_type_id": "Standard_D4ds_v5"}
    assert cc.check_compute_of(check_schedule(1, {"kind": "existing_cluster", "cluster_id": ""})) is None


def test_the_notebook_records_each_kind_of_copy_in_its_own_option_and_reads_an_existing_cluster_first():
    code = "\n".join(c["source"] for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"]
                     if c["cell_type"] == "code")
    assert cc.RECORDED_IN == {"ingest": "ingest_copy_job_id", "check": "check_copy_job_id"}
    assert "cc.RECORDED_IN[kind]" in code and "w.clusters.get(" in code
    assert code.index("refuse_unusable_cluster(action)\n") < code.index('"/api/2.2/jobs/create"', code.index("def refuse"))


def test_the_copies_job_is_given_the_check_job():
    bundle = (Path(__file__).parent.parent / "resources" / "lakefed_ingest_cluster_copies.yml").read_text()
    assert "check_job_id: ${resources.jobs.lakefed_ingest_check.id}" in bundle


def test_one_copy_failing_leaves_the_others_to_be_made_and_fails_the_run_at_the_end():
    code = "\n".join(c["source"] for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"]
                     if c["cell_type"] == "code")
    loop = code[code.index("failures = []"):]
    assert loop.index("apply(action)") < loop.index("except Exception") < loop.index("finally:")
    assert loop.index("store.close()") < loop.index("if failures:") < loop.index("raise RuntimeError(")
    assert code.count("store.close()") == 1


def test_the_copies_job_reads_a_check_compute_as_the_app_does():
    # The app (app/src/schedules.py) decides a copy is wanted and the copies job makes it: both read options.check_compute
    # the same way, or the app would wait on a copy the copies job never makes.
    import importlib.util
    import sys
    spec = importlib.util.spec_from_file_location(
        "app_schedules_for_parity", Path(__file__).parent.parent / "app" / "src" / "schedules.py")
    app_schedules = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = app_schedules          # its dataclasses look their module up by name
    try:
        spec.loader.exec_module(app_schedules)
    finally:
        sys.modules.pop(spec.name, None)
    assert app_schedules.CLUSTER_KEYS == cc.CLUSTER_KEYS
    for compute in (None, "text", {"kind": "serverless"}, {"kind": "job_cluster"},
                    {"kind": "job_cluster", "driver_node_type_id": "", "node_type_id": "Standard_D8ds_v5", "num_workers": 0},
                    {"kind": "job_cluster", "num_workers": None, "node_type_id": "a", "driver_node_type_id": "b"},
                    {"kind": "existing_cluster", "cluster_id": ""}, {"kind": "existing_cluster", "cluster_id": "0123-456789-abc"},
                    {"kind": "unknown"}):
        for variant in ("check", "default", None):
            s = {"id": 1, "job_variant": variant, "options": {"check_compute": compute}}
            assert cc.check_compute_of(s) == app_schedules.own_check_compute(s), (compute, variant)


def test_a_check_cluster_carries_the_ingestion_clusters_pool_init_scripts_env_vars_and_assigned_user():
    template = {"spark_version": "18.x-scala2.13", "data_security_mode": "SINGLE_USER",
                "single_user_name": "deployer@x.com", "instance_pool_id": "pool-1", "driver_instance_pool_id": "pool-2",
                "init_scripts": [{"workspace": {"destination": "/Shared/hosts.sh"}}],
                "spark_env_vars": {"PIP_INDEX_URL": "https://mirror.example/simple"}, "num_workers": 2,
                "spark_conf": {"spark.scheduler.mode": "FAIR"}}
    cluster = cc.check_cluster({"kind": "job_cluster", "node_type_id": "Standard_D8ds_v5", "num_workers": 0}, template)
    assert cluster["instance_pool_id"] == "pool-1" and cluster["driver_instance_pool_id"] == "pool-2"
    assert cluster["init_scripts"] == template["init_scripts"] and cluster["spark_env_vars"] == template["spark_env_vars"]
    assert cluster["single_user_name"] == "deployer@x.com"
    # The pool sets the node types: naming them too is refused by jobs/create.
    assert "node_type_id" not in cluster and "driver_node_type_id" not in cluster
    assert cluster["num_workers"] == 0 and cluster["spark_conf"] == cc.SINGLE_NODE_CONF


def test_a_check_cluster_off_a_pool_still_takes_the_node_types_asked_for():
    template = {"spark_version": "18.x-scala2.13", "node_type_id": "Standard_D8ds_v5", "num_workers": 2}
    cluster = cc.check_cluster({"kind": "job_cluster", "node_type_id": "Standard_D4ds_v5", "num_workers": 1}, template)
    assert cluster["node_type_id"] == "Standard_D4ds_v5" and cluster["num_workers"] == 1
    assert "instance_pool_id" not in cluster


DEDICATED = {"cluster_id": "0123-456789-abc", "cluster_name": "mine", "data_security_mode": "SINGLE_USER",
             "single_user_name": "deployer@x.com"}


def test_an_existing_cluster_the_check_copy_can_run_on_is_dedicated_to_the_deployer_who_may_attach():
    acl = [{"user_name": "deployer@x.com", "all_permissions": [{"permission_level": "CAN_ATTACH_TO"}]}]
    assert cc.existing_cluster_refusal(DEDICATED, "deployer@x.com", [], acl) is None
    assert cc.existing_cluster_refusal(DEDICATED, "Deployer@x.com", [], None) is None, "no list to read: Databricks decides"
    by_parent_group = [{"group_name": "data-eng", "all_permissions": [{"permission_level": "CAN_RESTART"}]}]
    assert cc.existing_cluster_refusal(DEDICATED, "deployer@x.com", ["team-x", "data-eng"], by_parent_group) is None
    assert cc.existing_cluster_refusal(DEDICATED, "deployer@x.com", ["admins"], []) is None


def test_an_existing_cluster_the_check_copy_cant_run_on_says_why():
    shared = {**DEDICATED, "data_security_mode": "NONE", "single_user_name": None}
    assert "access mode NONE" in cc.existing_cluster_refusal(shared, "deployer@x.com", [], None)
    someone_elses = {**DEDICATED, "single_user_name": "colleague@x.com"}
    assert "dedicated to colleague@x.com" in cc.existing_cluster_refusal(someone_elses, "deployer@x.com", [], None)
    view_only = [{"user_name": "deployer@x.com", "all_permissions": [{"permission_level": "CAN_VIEW"}]}]
    assert "can't attach to cluster mine" in cc.existing_cluster_refusal(DEDICATED, "deployer@x.com", [], view_only)


def test_the_copies_run_refuses_an_unusable_existing_cluster_before_making_its_check_copy():
    code = "\n".join(c["source"] for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"]
                     if c["cell_type"] == "code")
    assert "cc.existing_cluster_refusal(cluster, deployer, deployer_groups(), acl)" in code
    assert code.index("refuse_unusable_cluster(action)") < code.index('"/api/2.2/jobs/create"', code.index("def apply("))


def test_the_copies_job_and_the_app_agree_on_the_access_modes_a_check_runs_in():
    import importlib.util
    import sys
    spec = importlib.util.spec_from_file_location(
        "app_compute_for_parity", Path(__file__).parent.parent / "app" / "src" / "compute.py")
    app_compute = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = app_compute
    try:
        spec.loader.exec_module(app_compute)
    finally:
        sys.modules.pop(spec.name, None)
    modes = ("SINGLE_USER", "DATA_SECURITY_MODE_DEDICATED", "DATA_SECURITY_MODE_AUTO", "DATA_SECURITY_MODE_STANDARD",
             "USER_ISOLATION", "NONE", "LEGACY_SINGLE_USER", None)
    for mode in modes:
        for user in ("deployer@x.com", None):
            assert cc.runs_dedicated(mode, user) == app_compute.runs_dedicated(mode, user), (mode, user)
            assert (app_compute.access_problem(mode, user) is None) == cc.runs_dedicated(mode, user)
    assert cc.runs_dedicated("DATA_SECURITY_MODE_AUTO", "deployer@x.com") and not cc.runs_dedicated("DATA_SECURITY_MODE_AUTO", None)


def test_the_copies_run_reads_the_deployers_groups_once():
    code = "\n".join(c["source"] for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"]
                     if c["cell_type"] == "code")
    body = code[code.index("def deployer_groups():"):code.index("def refuse_unusable_cluster(")]
    assert body.index("if _deployer_groups:") < body.index("w.current_user.me()")


def test_a_jobs_own_cluster_on_an_instance_pool_keeps_the_pools_node_types():
    pooled = json.loads(json.dumps(BUNDLE))
    new_cluster = pooled["job_clusters"][0]["new_cluster"]
    new_cluster.pop("node_type_id")
    new_cluster.pop("driver_node_type_id")
    new_cluster["instance_pool_id"] = "pool-1"
    s = cc.copy_settings(pooled, schedule(7, cluster=BIG), BIG, "inst/db")
    made = s["job_clusters"][0]["new_cluster"]
    assert made["instance_pool_id"] == "pool-1" and "node_type_id" not in made and "driver_node_type_id" not in made
    assert made["num_workers"] == int(BIG["num_workers"])
