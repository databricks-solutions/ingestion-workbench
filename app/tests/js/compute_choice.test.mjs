// Tests for what a job's Check compute saves and what the warehouse picker says (src/frontend/src/computeChoice.ts).
// frontend_compute_choice_test.py runs this file from pytest.
import { test } from "node:test";
import assert from "node:assert/strict";
import { checkComputeForm, newCheckCompute, ownCheckCompute, testedOn, warehouseLabel } from "../../src/frontend/src/computeChoice.ts";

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
