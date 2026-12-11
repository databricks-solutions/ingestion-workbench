-- Views over the lakefed_ingest tables that answer the common monitoring questions with the operations app's own
-- rules, for Genie, Genie One and DBSQL. A Lakebase database registered in Unity Catalog shows them in its catalog
-- next to the tables, with these descriptions. Nothing in the product reads them: ingestion and the app never do.
-- Applied by the setup job on every run (state_store.apply_views), apart from the schema migration, so they carry no
-- schema version and a change takes effect on the next deploy. A failure only warns: views never fail setup. A
-- migration to a new schema version drops them first (state_store.VIEWS), so a view never blocks a column change,
-- and the setup run after it makes them again.
-- Their rules are the app's (app/src/queries.py: LAST_SUCCESS, SLA_BREACHED, SERVER, DATABASE_CHECK_JOIN, the table
-- state, not_a_check, and failing since and the error as failing_tables_sql reads them), copied word for word, and
-- app/tests/views_follow_app_rules_test.py keeps them equal.
-- Only CREATE OR REPLACE VIEW and COMMENT ON VIEW or COLUMN statements. Statements are split on semicolons with
-- double-hyphen comments removed first, so the text may contain neither. Every view and column has a description.

create or replace view lakefed_ingest.table_status as
select t.id as control_id,
       t.task_collection,
       j.ingestion_jobs,
       (case when t.src_connection is not null and (t.use_remote_query or t.src_host is null) then lower(t.src_connection) when t.src_host is not null then lower(t.src_host) || ':' || coalesce(nullif(t.src_port, 0)::text, case lower(coalesce(t.src_type, 'sqlserver')) when 'oracle' then '1521' when 'postgresql' then '5432' when 'mysql' then '3306' else '1433' end) else '' end) as source_server,
       coalesce(nullif(lower(trim(t.src_type)), ''), 'sqlserver') as src_type,
       t.src_database,
       t.src_schema,
       t.src_table,
       t.client_id,
       t.sink_catalog || '.' || t.sink_schema || '.' || t.sink_table as target_table,
       t.load_type,
       t.write_mode,
       t.task_enabled as enabled,
       case when not t.task_enabled then 'disabled' when cp.status = 'failed' then 'failing' when (cp.control_id is null or cp.phase = 'seeding') then 'first load'
            when (t.task_enabled and t.freshness_sla_minutes is not null and coalesce(greatest(cp.last_success_at, case when cp.strategy = 'ct' and cp.phase = 'incremental' and cp.position ~ '^[0-9]+$' then case when cp.position::bigint >= dc.checked_version then dc.checked_at end end), t.created_at) < now() - make_interval(mins => t.freshness_sla_minutes)) then 'late' else 'current' end as state,
       greatest(cp.last_success_at, case when cp.strategy = 'ct' and cp.phase = 'incremental' and cp.position ~ '^[0-9]+$' then case when cp.position::bigint >= dc.checked_version then dc.checked_at end end) as last_success_at,
       round(extract(epoch from (now() - greatest(cp.last_success_at, case when cp.strategy = 'ct' and cp.phase = 'incremental' and cp.position ~ '^[0-9]+$' then case when cp.position::bigint >= dc.checked_version then dc.checked_at end end))) / 60)::int as lag_minutes,
       t.freshness_sla_minutes,
       (t.task_enabled and t.freshness_sla_minutes is not null and coalesce(greatest(cp.last_success_at, case when cp.strategy = 'ct' and cp.phase = 'incremental' and cp.position ~ '^[0-9]+$' then case when cp.position::bigint >= dc.checked_version then dc.checked_at end end), t.created_at) < now() - make_interval(mins => t.freshness_sla_minutes)) as sla_breached,
       cp.phase,
       case when t.task_enabled and cp.status = 'failed' then left(coalesce(nullif(le.error, ''), cp.detail), 2000) end as last_error,
       f.failing_since,
       case when t.task_enabled and cp.status = 'failed' then f.failures end as failures,
       case when t.task_enabled and cp.status = 'failed' then f.failed_runs end as failed_runs,
       cp.updated_at as checkpoint_updated_at,
       t.created_at
from lakefed_ingest.control t
left join lakefed_ingest.checkpoint cp on cp.control_id = t.id
left join lakefed_ingest.database_check dc on dc.task_collection = t.task_collection and dc.src_database = t.src_database and dc.source = lower(coalesce(nullif(t.src_host, ''), nullif(t.src_connection, ''), '')) || '|' || coalesce(nullif(t.src_port, 0), case when (nullif(t.src_host, '') is null and nullif(t.src_connection, '') is not null) then 0 else (case coalesce(nullif(lower(trim(t.src_type)), ''), 'sqlserver') when 'sqlserver' then 1433 when 'oracle' then 1521 when 'postgresql' then 5432 when 'mysql' then 3306 else 0 end) end) || '|' || coalesce(nullif(t.secret_key, ''), nullif(t.src_connection, ''), '')
left join (select m.task_collection, string_agg(s.name, ', ' order by s.name) as ingestion_jobs
           from lakefed_ingest.schedule_member m
           join lakefed_ingest.schedule s on s.id = m.schedule_id
           where m.removed_at is null and s.deleted_at is null
           group by m.task_collection) j on j.task_collection = t.task_collection
left join lateral (select coalesce((select max(o.started_at) from lakefed_ingest.ingest_event o
                                     where o.control_id = t.id and o.status = 'ok'
                                       and o.started_at > now() - make_interval(days => 30)),
                                    now() - make_interval(days => 30)) as after
                   where t.task_enabled and cp.status = 'failed') w on true
left join lateral (select min(e.started_at) as failing_since, count(*) as failures, count(distinct e.run_id) as failed_runs
                   from lakefed_ingest.ingest_event e
                   where t.task_enabled and cp.status = 'failed' and e.control_id = t.id and e.status = 'failed'
                     and e.started_at > w.after) f on true
left join lateral (select e.error from lakefed_ingest.ingest_event e
                   where t.task_enabled and cp.status = 'failed' and e.control_id = t.id and e.status = 'failed'
                     and e.started_at > w.after
                   order by e.started_at desc, e.id desc limit 1) le on true;

comment on view lakefed_ingest.table_status is 'Start here for questions about the state, freshness, lag or SLA of ingested tables: one row per source table, with the operations app own rules already applied. Use it rather than computing freshness from checkpoint, which misses the database check stamps (database_check). Filter on task_collection (the ingestion group), ingestion_jobs, source_server or src_database, and on enabled for tables that are switched on.';
comment on column lakefed_ingest.table_status.control_id is 'The table id (control.id). Join ingest_event on control_id for its run by run history.';
comment on column lakefed_ingest.table_status.task_collection is 'The ingestion group the table belongs to (also called the collection). One run of the ingestion job ingests one group.';
comment on column lakefed_ingest.table_status.ingestion_jobs is 'The ingestion jobs (operations app schedules, not Databricks jobs) that run the table group, comma separated. Null when no job runs it, or only a deleted one.';
comment on column lakefed_ingest.table_status.source_server is 'The source server the table is read from: host:port in lower case, or the Unity Catalog connection name for a table read through one.';
comment on column lakefed_ingest.table_status.src_type is 'Source database engine: sqlserver, oracle, postgresql or mysql.';
comment on column lakefed_ingest.table_status.src_database is 'Source database name. With source_server it identifies one database (two servers can each have a database of the same name).';
comment on column lakefed_ingest.table_status.src_schema is 'Source schema name.';
comment on column lakefed_ingest.table_status.src_table is 'Source table name.';
comment on column lakefed_ingest.table_status.client_id is 'Tenant id of a shared target table that many source databases write, each row tagged in the column __client_id__. Null for a target table of its own.';
comment on column lakefed_ingest.table_status.target_table is 'The Delta table the source table lands in, as catalog.schema.table.';
comment on column lakefed_ingest.table_status.load_type is 'How the table is loaded: ct (SQL Server Change Tracking), cursor (a high-watermark column) or full (the whole table every run).';
comment on column lakefed_ingest.table_status.write_mode is 'merge (the target holds the current rows) or append (the target is a change log: every change is a new row).';
comment on column lakefed_ingest.table_status.enabled is 'True when the table is switched on. A disabled table is never ingested and its state is disabled.';
comment on column lakefed_ingest.table_status.state is 'One state per table, the first that applies: disabled (switched off), failing (its last attempt failed, see last_error), first load (waiting for or in its first full load, or a reload), late (older than its freshness SLA) or current. A cancelled run never makes a table failing. Late means stale.';
comment on column lakefed_ingest.table_status.last_success_at is 'When the table last ingested successfully, counting its database check stamp when that covers it (a quiet database found unchanged as a whole). Null if it never has. The basis of freshness and lag.';
comment on column lakefed_ingest.table_status.lag_minutes is 'Minutes since last_success_at: how stale the table is. Null if it never succeeded.';
comment on column lakefed_ingest.table_status.freshness_sla_minutes is 'The freshness target in minutes: the table is late when its last success is older. Null for no target, and such a table is never late.';
comment on column lakefed_ingest.table_status.sla_breached is 'True when an enabled table with a freshness target has not succeeded within it (counting from its creation if it never has). The same rule as the operations app late warnings.';
comment on column lakefed_ingest.table_status.phase is 'Load phase: seeding (needs a full copy), incremental (ct and cursor tables applying changes) or loaded (full tables). Null before its first run.';
comment on column lakefed_ingest.table_status.last_error is 'Why a failing table fails: the error of its latest failed attempt (ingest_event.error, with the deepest Java cause, up to 2,000 characters), else the checkpoint note, as the operations app failing tables list shows it. Null for a table not failing or disabled. ingest_event has every attempt.';
comment on column lakefed_ingest.table_status.failing_since is 'When a failing table started failing: its first failed attempt after its last successful one (ingest_event), looking back 30 days. The operations app failing tables list uses the same rule. Null for a table not failing, or failing longer than the 30 days.';
comment on column lakefed_ingest.table_status.failures is 'Failed attempts of a failing table since it started failing (within the 30 days). Null for a table not failing.';
comment on column lakefed_ingest.table_status.failed_runs is 'Runs in which a failing table failed since it started failing (within the 30 days). Null for a table not failing.';
comment on column lakefed_ingest.table_status.checkpoint_updated_at is 'When the table state last changed.';
comment on column lakefed_ingest.table_status.created_at is 'When the table was registered for ingestion.';

create or replace view lakefed_ingest.ingestion_runs as
select r.run_id,
       r.task_collection,
       j.ingestion_jobs,
       r.status,
       r.started_at,
       r.finished_at,
       round(extract(epoch from (coalesce(r.finished_at, now()) - r.started_at)))::int as duration_seconds,
       r.total as tables,
       r.ok as tables_ok,
       r.failed as tables_failed,
       r.skipped as tables_unchanged,
       r.reseeded as tables_reloaded,
       r.parallelism,
       r.job_run_id as databricks_run_id,
       r.work_id
from lakefed_ingest.ingest_run r
left join (select m.task_collection, string_agg(s.name, ', ' order by s.name) as ingestion_jobs
           from lakefed_ingest.schedule_member m
           join lakefed_ingest.schedule s on s.id = m.schedule_id
           where m.removed_at is null and s.deleted_at is null
           group by m.task_collection) j on j.task_collection = r.task_collection
where left(coalesce(r.work_id, ''), 6) <> 'check-' and left(coalesce(r.detail, ''), 9) <> '{"check":';

comment on view lakefed_ingest.ingestion_runs is 'Start here for questions about ingestion runs (how many failed, how long they took, what the last run of a group did): one row per run of one ingestion group, without the check job own records, which ingest_run also holds. Join ingest_event on run_id for each table of a run.';
comment on column lakefed_ingest.ingestion_runs.run_id is 'The run id (ingest_run.run_id). ingest_event.run_id refers to it.';
comment on column lakefed_ingest.ingestion_runs.task_collection is 'The ingestion group the run ingested.';
comment on column lakefed_ingest.ingestion_runs.ingestion_jobs is 'The ingestion jobs (operations app schedules, not Databricks jobs) that run the group now, comma separated.';
comment on column lakefed_ingest.ingestion_runs.status is 'running, completed, failed (a table failed), cancelled (stopped by a cancel: not a failure) or skipped (another run of the group was already going). Count failures with status = failed only.';
comment on column lakefed_ingest.ingestion_runs.started_at is 'When the run started.';
comment on column lakefed_ingest.ingestion_runs.finished_at is 'When the run ended. Null while it runs.';
comment on column lakefed_ingest.ingestion_runs.duration_seconds is 'How long the run took, in seconds, or has taken so far while it runs.';
comment on column lakefed_ingest.ingestion_runs.tables is 'Tables in the run (while it runs, the tables it planned).';
comment on column lakefed_ingest.ingestion_runs.tables_ok is 'Tables that ingested successfully, including unchanged ones.';
comment on column lakefed_ingest.ingestion_runs.tables_failed is 'Tables that failed. Each has an ingest_event row with status failed, its stage and error.';
comment on column lakefed_ingest.ingestion_runs.tables_unchanged is 'Tables found unchanged, with nothing to read.';
comment on column lakefed_ingest.ingestion_runs.tables_reloaded is 'Tables set to load in full again (a reseed).';
comment on column lakefed_ingest.ingestion_runs.parallelism is 'The run concurrency budget: source queries and writes at once, at most.';
comment on column lakefed_ingest.ingestion_runs.databricks_run_id is 'The Databricks job run id, to find the run in the Jobs UI.';
comment on column lakefed_ingest.ingestion_runs.work_id is 'The check job work list the run was started for. Null for a run started otherwise.';
