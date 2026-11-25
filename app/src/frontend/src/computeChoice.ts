// What a job's check runs on (Check compute) and what a source's test runs on (the SQL warehouse picker), as the
// pages hold and save them. Pure, so the Node tests read it as it is (tests/js/compute_choice.test.mjs).

type Row = Record<string, any>;

/** A check compute as the form holds it: serverless, a job cluster (its types and workers) or an existing cluster. */
export function checkComputeForm(info: Row | undefined): Row {
  const stored = info?.check_compute;
  return stored ? { ...stored } : { kind: "serverless" };
}

/** The check compute to save, or null for serverless (the job's check runs the Databricks check job itself). */
export function ownCheckCompute(compute: Row | null): Row | null {
  if (compute?.kind === "job_cluster")
    return { kind: "job_cluster", driver_node_type_id: compute.driver_node_type_id || null,
      node_type_id: compute.node_type_id || null,
      num_workers: compute.num_workers === "" || compute.num_workers == null ? null : Number(compute.num_workers) };
  if (compute?.kind === "existing_cluster" && compute.cluster_id) return { kind: "existing_cluster", cluster_id: compute.cluster_id };
  return null;
}

/** A check compute newly chosen in the form: a job cluster starts small (one driver of the ingestion cluster's worker
 *  type: the check only reads catalogs and checkpoints), an existing cluster at the first one offered. */
export function newCheckCompute(kind: string, defaults: Row, clusters: Row[]): Row {
  if (kind === "job_cluster") return { kind, driver_node_type_id: defaults.node_type_id, node_type_id: defaults.node_type_id, num_workers: 0 };
  if (kind === "existing_cluster") return { kind, cluster_id: clusters[0]?.id ?? "" };
  return { kind: "serverless" };
}

/** What compute the connection test ran on, after its result: serverless or not, when the warehouse says. */
export function testedOn(serverless: boolean | null | undefined): string {
  return serverless === true ? ", on a serverless warehouse" : serverless === false ? ", on a warehouse that isn't serverless" : "";
}

/** A warehouse picker entry: its name, the default marked, Serverless, Pro or Classic, and its state. */
export function warehouseLabel(w: Row): string {
  const kind = w.serverless ? "Serverless" : w.type === "PRO" ? "Pro" : w.type === "CLASSIC" ? "Classic" : "Not known";
  return `${w.name}${w.default ? " (default)" : ""} · ${kind}${w.state ? ` · ${String(w.state).toLowerCase()}` : ""}`;
}
