# Genie and Genie One

Ingestion Workbench keeps its state in Lakebase. The bundle registers the database in Unity Catalog as
`lakefed_ingest_lakebase` (the `lakebase_catalog` variable), so Genie can answer questions about it. None of this is
needed to run ingestion, and nothing in this page changes what the jobs or the app do.

What the deploy already gives you, with no setup:

- **Descriptions** on every table and column (`src/lakefed_ingest/lakebase_comments.sql`). The Unity Catalog API and
  Genie read them as the tables' and columns' comments. Catalog Explorer may not show them for Lakebase tables, though
  the API has them (seen in December 2026).
- **Two views** that apply the operations app's rules (`src/lakefed_ingest/lakebase_views.sql`):
  - `table_status`: one row per table. It has the table's state (`disabled`, `failing`, `first load`, `late` or
    `current`), its last success counting the database check stamps, `lag_minutes`, its freshness SLA, the ingestion
    jobs that run it, and for a failing table `last_error`, `failing_since`, `failures` and `failed_runs`.
  - `ingestion_runs`: the runs of each group, without the check job's own records.

  Their descriptions tell Genie to use them rather than work freshness out from `checkpoint`, which misses the check
  stamps. Tests check that they give the same answers as the app's pages.

Queries on the Lakebase catalog need serverless compute (a serverless SQL warehouse, or Genie). Catalog Explorer lists
the views with the type `FOREIGN`, like the tables. Unity Catalog keys them by name, so a grant or tag on a view stays
when an upgrade drops it and the setup run makes it again.

## What helps, and how much

We asked Genie One 26 monitoring questions with known answers on a test deployment, in December 2026: freshness, SLA,
failures, runs, ingestion jobs, servers, clients of shared targets, retries, rows written, check stamps.

| Context | Correct |
|---|---|
| The descriptions and the two views only | 21 of 26 |
| A curated Genie Agent, asked directly | 26 of 26 |
| Genie One, with the agent and certification, asked in new words | 24 of 26 |
| Genie One with draft Pages, 8 questions about the product's vocabulary | 7 of 8 |

- The views do most of the work: Genie One finds `table_status` and `ingestion_runs` from their descriptions.
- Without more context, the misses were the product's own rules: "failing since", "found unchanged" (the database check
  stamp), the source server (host and port, or connection), a client (a `client_id`), and adding up totals by hand.
- Genie One hands a question to a certified Genie Agent that covers it, and cites Pages by name.
- Genie One reuses its own earlier conversations on a repeated question, and can repeat an earlier wrong approach even
  when a Page says otherwise. Test with new wordings, and expect fixes to show on new questions first.

The steps below are in the order of what they gave. All are optional.

## 1. A Genie Agent (formerly a Genie space)

Add these, no more:

- `table_status`, `ingestion_runs` and `ingest_event` (each table's attempts and errors);
- `database_check`, `schedule`, `schedule_member` and `reseed_queue`;
- `ingest_run`, only for `detail` (the rows of batched appends).

Leave out the app's own tables (`app_task`, `table_upload`, `table_upload_line`, `jdbc_login_write`, `discovery`,
`discovered_table`): they hold nothing a monitoring question needs.

What made the difference:

- **One short text instruction** with the vocabulary and rules (the Pages below, in a few lines), plus: compute totals in
  SQL (`GROUP BY ROLLUP`), never by hand.
- **Example SQL** for the rules Genie can't infer: failing since (`table_status.failing_since`), when a database was last
  found unchanged (`database_check.checked_at`), tables per source server (`table_status.source_server`), clients per
  shared target (`COUNT(DISTINCT client_id)` by `target_table`), rows written (below), and states per ingestion job
  (join `schedule` and `schedule_member`, leaving out `deleted_at` and `removed_at`).
- **Join specs**: `ingest_event.control_id` to `table_status.control_id`, `ingest_event.run_id` to
  `ingestion_runs.run_id`, `schedule_member.schedule_id` to `schedule.id`, `table_status.task_collection` to
  `schedule_member.task_collection`.
- **Value matching and a description on coded columns.** `load_type` holds `ct`, `cursor` or `full`, and `write_mode`
  holds `merge` or `append`. Without that, a question about "Change Tracking" filtered on the words and found nothing.
- **Benchmarks** from your own questions, with ground-truth SQL on the views.

Rows written in a period, the one rule no view has yet. It is the app's (`queries.rows_written_since_sql` and
`run_batch_rows_sql`): `rows_merged` of every attempt that finished in the period (an attempt that didn't write has
none), plus the `batch_rows` of batched appends, which report their rows on the run, for runs that started in the
period. `get_json_object` returns null for a `detail` that isn't JSON:

```sql
SELECT (SELECT COALESCE(SUM(rows_merged), 0) FROM lakefed_ingest_lakebase.lakefed_ingest.ingest_event
         WHERE finished_at >= :start AND finished_at < :end)
     + (SELECT COALESCE(SUM(CAST(get_json_object(detail, '$.batch_rows') AS BIGINT)), 0)
          FROM lakefed_ingest_lakebase.lakefed_ingest.ingest_run
         WHERE detail IS NOT NULL AND started_at >= :start AND started_at < :end) AS rows_written;
```

## 2. Certify

Certify `table_status`, `ingestion_runs`, the agent and the metric view (step 4) with the `system.certification_status`
tag (`certified`). For a view, run `ALTER TABLE ... SET TAGS ('system.certification_status' = 'certified')` on the Lakebase
catalog's view. Leave the raw tables uncertified, so Genie prefers the modeled answers. Genie learns from metric views,
dashboards and queries, and you can't edit what it learns. Fix a wrong answer at its source instead: the view, the
agent, the metric view or the Page.

## 3. Pages: the product's words

Pages need a domain, and a domain needs a governed tag (an "Ingestion operations" domain, say). A draft Page is used
only in its owner's Genie One conversations. Publish once you've reviewed them. Write one Page per term, each with the
definition, the asset or rule that answers it, and synonyms. These are the Pages we tested:

- **Ingestion Workbench.** What it is, and where its data is: start with `table_status`, `ingestion_runs`,
  `ingest_event`, the metric view and the agent, not the raw `control`, `checkpoint` and `ingest_run`.
- **Ingestion group** (collection, `task_collection`). A set of source tables ingested together: one run of the ingestion
  job ingests one group.
- **Ingestion job** (schedule). A schedule in the operations app: one or more groups on a cadence. Not a Databricks job.
  The app makes a Databricks job per group to start it on time (`schedule_member.job_id`). Leave out deleted jobs and
  removed groups. `job_variant` `check` runs the check job first.
- **Table state.** One per table, the first that applies: disabled, failing, first load, late, current. Read
  `table_status.state`, never freshness from `checkpoint`.
- **Late table** (stale, overdue, past SLA). An enabled table whose last success is older than its freshness SLA. A
  table with no SLA is never late.
- **Failing since.** The first failed attempt after the last successful one, looking back 30 days, as in the app's
  failing tables list: `table_status.failing_since`. Not `checkpoint_updated_at`.
- **Ingestion run** (run, sweep). One run of one group: `ingestion_runs`, which leaves out the check job's records. A
  failed run is `status = 'failed'`; a cancelled run is not a failure.
- **Source server.** Host and port, or the Unity Catalog connection's name: `table_status.source_server`. Not
  `control.src_host`, which drops the port. A database is its server and its name together.
- **Client** (tenant, fan-in). A distinct `client_id` writing a shared target table.
- **Load type.** The codes `ct` (SQL Server Change Tracking), `cursor` (a watermark column), `full` (the whole table every
  run).
- **Write mode.** `merge` (the target holds the current rows) or `append` (a change log).
- **Database check stamp** (found unchanged). A whole database found unchanged gets one `database_check` row instead of
  a success on each table; `table_status.last_success_at` counts it.
- **Reload (reseed).** A table loaded in full again, with its reason in `reseed_queue` (`retention_miss`,
  `sink_changed`, ...). Count per source database and table.
- **Rows written.** `rows_merged` of the attempts plus the `batch_rows` of batched appends (the SQL above).

## 4. A metric view for freshness

The Lakebase catalog is read-only, so a metric view can't live there. Creating one there fails with
`UC_LAKEHOUSE_FEDERATION_WRITES_NOT_ALLOWED`. Create it in a schema of your own, with `table_status` as its source.
Metric views need a SQL warehouse or compute on Databricks Runtime 17.3 or above, and YAML version 1.1 for the display
names and synonyms. This one was tried on a serverless SQL warehouse in December 2026:

```sql
CREATE OR REPLACE VIEW <catalog>.<schema>.ingestion_freshness
WITH METRICS
LANGUAGE YAML
COMMENT 'Ingestion Workbench table freshness and state, by the operations app rules (from the Lakebase view table_status).'
AS $$
version: 1.1
source: lakefed_ingest_lakebase.lakefed_ingest.table_status
filter: enabled
fields:
  - name: ingestion_group
    expr: task_collection
    display_name: Ingestion group
    synonyms: [collection, task_collection, group]
    comment: The ingestion group (task_collection). One run of the ingestion job ingests one group.
  - name: ingestion_jobs
    expr: ingestion_jobs
    display_name: Ingestion jobs
    synonyms: [schedule, job]
    comment: The operations app ingestion jobs (schedules, not Databricks jobs) that run the group.
  - name: source_server
    expr: source_server
    display_name: Source server
    synonyms: [server, host, instance]
  - name: source_database
    expr: src_database
    display_name: Source database
    synonyms: [database, tenant database, client database]
  - name: load_type
    expr: load_type
    display_name: Load type
  - name: write_mode
    expr: write_mode
    display_name: Write mode
  - name: state
    expr: state
    display_name: State
    synonyms: [status, health]
    comment: "disabled, failing, first load, late (stale: past its freshness SLA) or current."
measures:
  - name: tables
    expr: COUNT(1)
    display_name: Tables
    synonyms: [table count]
  - name: tables_late
    expr: COUNT(1) FILTER (WHERE state = 'late')
    display_name: Tables late
    synonyms: [stale tables, tables past SLA, SLA breaches]
    comment: Enabled tables past their freshness SLA that are not failing or waiting for a first load.
  - name: tables_failing
    expr: COUNT(1) FILTER (WHERE state = 'failing')
    display_name: Tables failing
    synonyms: [failed tables, errors]
  - name: tables_waiting_first_load
    expr: COUNT(1) FILTER (WHERE state = 'first load')
    display_name: Tables waiting for a first load
    synonyms: [seeding, first load, onboarding]
  - name: pct_within_sla
    expr: 1 - COUNT(1) FILTER (WHERE sla_breached) / NULLIF(COUNT(1) FILTER (WHERE freshness_sla_minutes IS NOT NULL), 0)
    display_name: Share within SLA
    format:
      type: percentage
    comment: Of the enabled tables with a freshness SLA, the share not breaching it.
  - name: p95_lag_minutes
    expr: PERCENTILE(lag_minutes, 0.95)
    display_name: p95 lag (minutes)
    synonyms: [p95 freshness, lag]
  - name: oldest_success_at
    expr: MIN(last_success_at)
    display_name: Oldest last success
$$;
```

Query it with `MEASURE()`:

```sql
SELECT ingestion_group, MEASURE(tables_late) AS late, MEASURE(tables_failing) AS failing,
       MEASURE(p95_lag_minutes) AS p95_lag
FROM <catalog>.<schema>.ingestion_freshness
GROUP BY ALL ORDER BY late DESC;
```

Change `lakefed_ingest_lakebase` in `source:` if your target sets another `lakebase_catalog`.

## Asking Genie One from a script

The Genie One MCP server (`https://<workspace>/ai-gateway/mcp-services/system.ai.genie_one_mcp?o=<workspace-id>`, GA)
takes `genie_ask`, then `genie_poll_response` until the answer is complete. `databricks api post` can call it with the
CLI's own login, so a script needs no token of its own. Callers need `EXECUTE` on `system.ai.genie_one_mcp`. The Genie
One REST API (`/api/2.0/genie/one/responses`) is in Beta and needs its preview turned on.
