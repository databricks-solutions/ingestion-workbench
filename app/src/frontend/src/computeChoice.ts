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

/** Whether the form's check compute differs from the one the job has (Edit refuses only a change, so a check compute
 *  saved before, whatever it is, never blocks a rename or a pause). */
export function checkComputeChanged(compute: Row | null, stored: Row | undefined): boolean {
  return !!compute && JSON.stringify(compute) !== JSON.stringify(checkComputeForm(stored));
}

/** Why a check compute can't be saved as it stands, or null: an existing cluster not chosen (none may be shared with the
 *  app, and saving would leave the check on serverless), or one the check can't run on (its access mode), as the
 *  Databricks compute form refuses a required field left empty. */
export function checkComputeProblem(compute: Row | null, clusters: Row[] = [], clustersError?: string | null): string | null {
  if (compute?.kind !== "existing_cluster") return null;
  if (!compute.cluster_id) return clusters.length ? "Choose the check's cluster, or another compute"
    : clustersError ? `The app can't list the clusters now (${clustersError}): choose another compute, or try again`
    : "No all-purpose cluster is shared with the app: choose another compute, or have a cluster's owner share one";
  const chosen = clusters.find((c) => c.id === compute.cluster_id);
  return chosen?.access_problem ? `${chosen.name} can't run the check: ${chosen.access_problem}` : null;
}

/** A check compute newly chosen in the form: a job cluster starts single node (one driver of the ingestion cluster's
 *  worker type: the check only reads catalogs and checkpoints), an existing cluster at the first one offered. */
export function newCheckCompute(kind: string, defaults: Row, clusters: Row[]): Row {
  if (kind === "job_cluster") return { kind, driver_node_type_id: defaults.node_type_id, node_type_id: defaults.node_type_id, num_workers: 0 };
  if (kind === "existing_cluster") return { kind, cluster_id: clusters[0]?.id ?? "" };
  return { kind: "serverless" };
}

/** Whether a job cluster is single node, as the Databricks compute form's Single node box says: no workers. Blank
 *  workers (the ingestion cluster's) is not. */
export function singleNode(compute: Row | null): boolean {
  return compute?.kind === "job_cluster" && compute.num_workers !== "" && compute.num_workers != null
    && Number(compute.num_workers) === 0;
}

/** The job cluster with Single node ticked (one node: the driver is the node type, no workers) or unticked (a driver
 *  and workers of the same type, 1 worker to start), as the Databricks compute form does. */
export function withSingleNode(compute: Row, on: boolean): Row {
  const type = compute.node_type_id || compute.driver_node_type_id || null;
  return on ? { ...compute, driver_node_type_id: type, node_type_id: type, num_workers: 0 }
    : { ...compute, driver_node_type_id: compute.driver_node_type_id || type, node_type_id: type, num_workers: 1 };
}

/** A single-node job cluster's one node type chosen: it is the driver, and the worker type stored with it. */
export function withNodeType(compute: Row, type: string): Row {
  return { ...compute, driver_node_type_id: type, node_type_id: type };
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
