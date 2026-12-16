import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { api, type Row } from "../api";
import { retryLine } from "../runDialog";
import { ownerName, withCode } from "../cells";
import { Cols, CopyButton, Cut, ErrorBox, Notice, Section, Tip, fmtInt, fmtTime, oneLine, plural, useConfirm, type ConfirmRequest } from "../components";

/** The failing tables as a job's runs list keeps its columns: the table and the source message share the spare width. */
const WIDTHS = [null, 140, 84, null, 160, 64, 255] as const;

// What each kind of failure means for the table, as its title reads on the page.
const KIND_NOTE: Record<string, string> = {
  transient: "A failure that may clear on its own, such as a dropped connection or a timeout. Retried only while the "
    + "job's table retry budget is above 0; at the default, 0, it fails at once.",
  permanent: "A failure that needs a change at the source or in the job, such as bad data or a schema change.",
  unknown: "A failure no rule recognised: retried once in its run while the job's table retry budget is above 0, "
    + "then failed. At 0, the default, it fails at once.",
};

/** The job's failures by cause, as the jobs list groups them (queries.group_errors): each cause in words, how many tables
 * and databases it holds, and the source's own reason first, as a Databricks job run's page puts the error above its
 * output. The full message, with Spark's wrapper and the stack, is on hover and on the copy button. */
export function FailureCauses({ causes }: { causes: Row[] }) {
  return (
    <div className="failure-causes">
      {causes.map((c) => (
        <div key={`${c.error_class}\u001f${c.signature}`} className="attention-row">
          <div className="title">{withCode(c.code, c.label)} <span className="muted">{fmtInt(c.tables)} {plural(c.tables, "table")} in{" "}
            {fmtInt(c.databases.length)} {plural(c.databases.length, "database")}</span></div>
          {c.action && <div className="small">{c.action} <span className="muted">Owner: {ownerName(c.owner)}.
            {c.retryable ? " A later run can succeed on its own." : " A later run fails the same way until it is fixed."}
            {" "}See {c.doc}.</span></div>}
          <div className="reason"><Tip text={c.example} focusable>{c.reason || c.example}</Tip>{" "}
            <CopyButton text={c.example} label="Copy the full message" /></div>
        </div>
      ))}
    </div>
  );
}

/** The job's failing tables: those whose last load failed and that have not loaded since. Shown only when there are some.
 * Retry now starts one ingest run for the table's database alone; Disable turns this table off in this job, in this
 * database; Remove deletes the table's ingestion state from the job (the delete job does it) and keeps its target table.
 * Above them, the job's failures by cause. Each row says what failed: the source's own reason first (queries.
 * source_reason), the full message on hover and copy, its class and kind, when it began failing and how many runs
 * failed it. */
export function FailingTables({ jobId, causes, runRefused, changeRefused, removeRefused }: { jobId: string; causes?: Row[];
  runRefused?: string | null; changeRefused?: string | null; removeRefused?: string | null }) {
  const qc = useQueryClient();
  const confirm = useConfirm();
  const failing = useQuery({
    queryKey: ["ingestion-job-failing", jobId],
    queryFn: () => api.get<Row>(`/ingestion-jobs/${encodeURIComponent(jobId)}/failing-tables`),
    refetchInterval: 15_000,
  });
  const refreshJob = () => {
    qc.invalidateQueries({ queryKey: ["ingestion-job-failing", jobId] });
    ["ingestion-job", "ingestion-job-live", "ingestion-job-runs"].forEach((key) => qc.invalidateQueries({ queryKey: [key, jobId] }));
  };
  const retry = useMutation({
    mutationFn: (row: Row) => api.post<Row>(`/ingestion-jobs/${encodeURIComponent(jobId)}/failing-tables/retry`,
      { task_collection: row.task_collection, server: row.server, database: row.src_database }),
    onSuccess: refreshJob,
  });
  const disable = useMutation({
    mutationFn: (row: Row) => api.post<Row>(`/ingestion-jobs/${encodeURIComponent(jobId)}/enable`,
      { server: row.server, database: row.src_database, schema: row.src_schema, table: row.src_table, enabled: false }),
    onSuccess: refreshJob,
  });
  const remove = useMutation({
    mutationFn: (row: Row) => api.post<Row>(`/ingestion-jobs/${encodeURIComponent(jobId)}/tables/remove`,
      { control_ids: [row.control_id], confirmed: true }),
    onSuccess: refreshJob,
  });
  const tables: Row[] = failing.data?.tables ?? [];
  if (!tables.length) return failing.error ? <ErrorBox error={failing.error} /> : null;
  return (
    <Section title={`Failing tables: ${fmtInt(tables.length)}`}
      note="Tables whose last load failed and that have not loaded since. Retry now starts one run for the table's database alone; Disable turns this table off in this database; Remove deletes its ingestion state from the job and keeps its target table.">
      {retry.isSuccess && <Notice tone="ok">Started a run of {retry.variables?.src_database}: run {retry.data.started.run_id}.</Notice>}
      {disable.isSuccess && <Notice tone="ok">Disabled {disable.variables?.src_table} in {disable.variables?.src_database}. To turn it back on, use Enabled on the job's Edit page.</Notice>}
      {remove.data?.error && <Notice tone="bad">{remove.data.error}</Notice>}
      <ErrorBox error={retry.error} />
      <ErrorBox error={disable.error} />
      <ErrorBox error={remove.error} />
      {(causes ?? []).length > 0 && <FailureCauses causes={causes!} />}
      <div className="table-wrap"><table {...oneLine(WIDTHS, "dense")}>
        <Cols widths={WIDTHS} />
        <thead><tr><th>Table and database</th><th>Error class</th><th>Kind</th><th>Source message</th><th>Failing since</th>
          <th className="num">Runs</th><th></th></tr></thead>
        <tbody>
          {tables.map((row) => {
            const retrying = retry.isPending && retry.variables?.control_id === row.control_id;
            const disabling = disable.isPending && disable.variables?.control_id === row.control_id;
            const removingNow = row.remove?.state === "removing"
              || (remove.isPending && remove.variables?.control_id === row.control_id);
            return (
              <tr key={row.control_id}>
                <td className="name"><Cut
                  text={`${row.table}, ${row.src_database} on ${row.server}, ingestion group ${row.task_collection}`}>
                  <b>{row.table}</b><span className="sub">{row.src_database} on {row.server}</span></Cut></td>
                <td><Cut text={row.error_class} tipOnlyWhenCut /></td>
                <td title={row.error_kind ? KIND_NOTE[row.error_kind] : "Recorded for failures after this version; not known for earlier ones."}>
                  {row.error_kind ?? <span className="muted">not recorded</span>}</td>
                {/* The source's reason is what to act on, so it wraps (at spaces) rather than being cut to one line. */}
                <td className="small reason"><Tip text={row.message} focusable>{withCode(row.code, row.reason || row.message)}</Tip>{" "}
                  <CopyButton text={row.message} label="Copy the full message" /></td>
                <td>{row.failing_since ? fmtTime(row.failing_since)
                  : <span className="muted">before the last 30 days</span>}</td>
                <td className="num"><Cut text={`${fmtInt(row.failures)} ${plural(row.failures, "failure")}`}>
                  {fmtInt(row.runs)} {plural(row.runs, "run")}</Cut></td>
                <td className="actions">
                  <button className="ghost" disabled={!!runRefused || retrying}
                    title={runRefused ?? "Start one ingest run for this table's database alone"}
                    onClick={() => confirm.ask(retryRequest(row)).then((ok) => ok && retry.mutate(row))}>
                    {retrying ? "Starting…" : "Retry now"}</button>{" "}
                  <button className="ghost" disabled={!!changeRefused || disabling}
                    title={changeRefused ?? "Turn this table off in this job, in this database"}
                    onClick={() => disable.mutate(row)}>{disabling ? "Disabling…" : "Disable"}</button>{" "}
                  <button className="danger-text" disabled={!!removeRefused || removingNow}
                    title={removeRefused ?? "Delete this table's ingestion state from the job; its target table is kept"}
                    onClick={() => confirm.ask(removeRequest(row)).then((ok) => ok && remove.mutate(row))}>Remove</button>
                  {removingNow && <span className="sub">Removing</span>}
                  {row.remove?.state === "failed" && <span className="sub danger-text">{row.remove.message}</span>}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table></div>
      {confirm.dialog}
    </Section>
  );
}

// What Remove asks first: the table's ingestion state leaves the job, and its target table is kept.
function removeRequest(row: Row): ConfirmRequest {
  return { title: `Remove ${row.table} from this job?`, action: "Remove", danger: true,
    body: <p>{row.table}'s ingestion state (its control row, checkpoint and queued reseeds) is deleted from this job. Its
      target table is kept. This can't be undone.</p> };
}

// What Retry now loads, for its dialog: the enabled tables of the one database, from their checkpoints.
function retryRequest(row: Row): ConfirmRequest {
  return { title: `Retry ${row.src_database} now?`, action: "Retry now", body: <p>{retryLine(row.src_database, row.server)}</p> };
}
