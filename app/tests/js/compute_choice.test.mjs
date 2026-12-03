// Tests for what a job's Check compute saves and what the warehouse picker says (src/frontend/src/computeChoice.ts).
// frontend_compute_choice_test.py runs this file from pytest.
import { test } from "node:test";
import assert from "node:assert/strict";
import { checkComputeChanged, checkComputeForm, checkComputeProblem, newCheckCompute, ownCheckCompute, singleNode, testedOn, warehouseLabel, withNodeType,
  withSingleNode } from "../../src/frontend/src/computeChoice.ts";

test("serverless saves no check compute, so the job keeps the Databricks check job", () => {
  assert.equal(ownCheckCompute({ kind: "serverless" }), null);
  assert.equal(ownCheckCompute(null), null);
  assert.deepEqual(checkComputeForm({ check_compute: null }), { kind: "serverless" });
});

test("a job cluster saves its types and a whole number of workers, blanks as null", () => {
  assert.deepEqual(ownCheckCompute({ kind: "job_cluster", driver_node_type_id: "", node_type_id: "Standard_D4ds_v5", num_workers: "2" }),
    { kind: "job_cluster", driver_node_type_id: null, node_type_id: "Standard_D4ds_v5", num_workers: 2 });
  assert.deepEqual(ownCheckCompute({ kind: "job_cluster", num_workers: "" }).num_workers, null);
});

test("an existing cluster saves only once one is chosen", () => {
  assert.deepEqual(ownCheckCompute({ kind: "existing_cluster", cluster_id: "0123-456789-abc" }),
    { kind: "existing_cluster", cluster_id: "0123-456789-abc" });
  assert.equal(ownCheckCompute({ kind: "existing_cluster", cluster_id: "" }), null);
});

test("a job cluster chosen starts as one small driver, an existing cluster at the first offered", () => {
  const defaults = { driver_node_type_id: "Standard_D16ds_v5", node_type_id: "Standard_D8ds_v5", num_workers: 2 };
  assert.deepEqual(newCheckCompute("job_cluster", defaults, []),
    { kind: "job_cluster", driver_node_type_id: "Standard_D8ds_v5", node_type_id: "Standard_D8ds_v5", num_workers: 0 });
  assert.deepEqual(newCheckCompute("existing_cluster", defaults, [{ id: "c1" }]), { kind: "existing_cluster", cluster_id: "c1" });
  assert.deepEqual(newCheckCompute("serverless", defaults, []), { kind: "serverless" });
});

test("single node is a job cluster with no workers; blank workers (the ingestion cluster's) is not", () => {
  assert.equal(singleNode({ kind: "job_cluster", num_workers: 0 }), true);
  assert.equal(singleNode({ kind: "job_cluster", num_workers: "0" }), true);
  assert.equal(singleNode({ kind: "job_cluster", num_workers: 2 }), false);
  assert.equal(singleNode({ kind: "job_cluster", num_workers: "" }), false);
  assert.equal(singleNode({ kind: "job_cluster" }), false);
  assert.equal(singleNode({ kind: "existing_cluster", num_workers: 0 }), false);
  assert.equal(singleNode(null), false);
});

test("a job cluster chosen starts single node, as the Databricks compute form does", () => {
  assert.equal(singleNode(newCheckCompute("job_cluster", { node_type_id: "Standard_D8ds_v5" }, [])), true);
});

test("unticking Single node gives a driver and 1 worker of its type; ticking it gives one node, no workers", () => {
  const one = { kind: "job_cluster", driver_node_type_id: "Standard_D8ds_v5", node_type_id: "Standard_D8ds_v5", num_workers: 0 };
  const many = withSingleNode(one, false);
  assert.deepEqual(many, { ...one, num_workers: 1 });
  assert.deepEqual(withSingleNode({ ...many, driver_node_type_id: "Standard_D16ds_v5", num_workers: 4 }, true),
    { ...one, num_workers: 0 });
});

test("a single node's one node type is its driver and its worker type", () => {
  assert.deepEqual(withNodeType({ kind: "job_cluster", driver_node_type_id: "a", node_type_id: "a", num_workers: 0 }, "b"),
    { kind: "job_cluster", driver_node_type_id: "b", node_type_id: "b", num_workers: 0 });
});

test("the test says whether it ran on serverless, and nothing when that isn't known", () => {
  assert.equal(testedOn(true), ", on a serverless warehouse");
  assert.equal(testedOn(false), ", on a warehouse that isn't serverless");
  assert.equal(testedOn(null), "");
});

test("a picker entry names the warehouse, the default, its kind and state", () => {
  assert.equal(warehouseLabel({ name: "lakefed_ingest discovery", default: true, serverless: true, type: "PRO", state: "STOPPED" }),
    "lakefed_ingest discovery (default) · Serverless · stopped");
  assert.equal(warehouseLabel({ name: "In our network", serverless: false, type: "PRO", state: "RUNNING" }), "In our network · Pro · running");
});

test("an existing cluster not chosen can't be saved, and says why, rather than staying on serverless", () => {
  assert.equal(checkComputeProblem({ kind: "existing_cluster", cluster_id: "" }, []),
    "No all-purpose cluster is shared with the app: choose another compute, or have a cluster's owner share one");
  assert.equal(checkComputeProblem({ kind: "existing_cluster", cluster_id: "" }, [{ id: "c1" }]),
    "Choose the check's cluster, or another compute");
  assert.equal(checkComputeProblem({ kind: "serverless" }, []), null);
  assert.equal(checkComputeProblem({ kind: "job_cluster", num_workers: 0 }, []), null);
  assert.equal(checkComputeProblem(null), null);
});

test("an existing cluster the check can't run on (its access mode) can't be saved", () => {
  const clusters = [{ id: "c1", name: "team shared", access_problem: "its access mode is No isolation shared" },
                    { id: "c2", name: "mine", access_problem: null }];
  assert.equal(checkComputeProblem({ kind: "existing_cluster", cluster_id: "c1" }, clusters),
    "team shared can't run the check: its access mode is No isolation shared");
  assert.equal(checkComputeProblem({ kind: "existing_cluster", cluster_id: "c2" }, clusters), null);
});

test("a cluster list that can't be read says so, not that nothing is shared", () => {
  assert.equal(checkComputeProblem({ kind: "existing_cluster", cluster_id: "" }, [], "can't list this workspace's clusters: timeout"),
    "The app can't list the clusters now (can't list this workspace's clusters: timeout): choose another compute, or try again");
});

test("only a check compute changed in the form is checked, so one saved before never blocks a rename", () => {
  const stored = { check_compute: { kind: "existing_cluster", cluster_id: "c1" } };
  assert.equal(checkComputeChanged({ kind: "existing_cluster", cluster_id: "c1" }, stored), false);
  assert.equal(checkComputeChanged({ kind: "existing_cluster", cluster_id: "c2" }, stored), true);
  assert.equal(checkComputeChanged({ kind: "existing_cluster", cluster_id: "" }, { check_compute: null }), true);
  assert.equal(checkComputeChanged({ kind: "serverless" }, { check_compute: null }), false);
});
