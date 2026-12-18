# Deploying Ingestion Workbench

Everything the default version needs is a resource in one bundle (`lakefed_ingest_v2`, at the repo root): the
Lakebase instance and its UC-registered database, the secret scope, the jobs (`resources/lakefed_ingest*.yml`), and
the operations app with its SQL warehouse, login scope and grant job (`app/resources/lakefed_ingest_app.yml`). The
ingestion job runs on job clusters; the setup, check, cluster-copies, delete and grant jobs on serverless; discovery
on the bundle's single-node `lakefed_ingest utility` cluster. One `databricks bundle deploy` creates everything,
applies the Lakebase schema, starts the app and gives it its access, and is idempotent for resources the bundle owns.
This page covers the settings and the steps the bundle can't do. Run all commands from the repo root. (The job
orchestration version, a separate bundle in `job_orchestration/`, is being retired and is removed from the repository
on 15 January 2027; see [Moving off the job orchestration version](#moving-off-the-job-orchestration-version).)

## Before you start

On your machine: Git, Databricks CLI 1.13.0 or above (the bundle refuses an older one), and a profile logged in to
the workspace:

```bash
git clone https://github.com/databricks-solutions/ingestion-workbench.git
cd ingestion-workbench
databricks auth login --host <workspace-url> -p <profile>
```

In the workspace:

| What | How |
|---|---|
| Lakebase instance, database, UC catalog | Bundle resources in `resources/lakefed_ingest_setup.yml`, created on deploy (billable), or adopt existing ones with `bundle deployment bind` (step 1) |
| Schema | The `lakefed_ingest_setup` job, run by every deploy (idempotent): it creates the schema on a new deployment and migrates it after an upgrade ([Upgrading](#upgrading)) |
| Lakebase auth | An SDK-minted OAuth token at runtime: the identity the jobs run as must be a Postgres role on the instance |
| Job clusters to Lakebase (port 5432) | The workspace IP access list must allow the clusters' egress, or use Private Link. Verify first (step 3) |
| Job clusters to each source (SQL Server 1433, Oracle 1521, PostgreSQL 5432, MySQL 3306) | Your network |
| Serverless to each source the check reads | The check job reads the sources from serverless: private endpoints through a network connectivity configuration, or source firewall rules. A job whose sources serverless can't reach sets its own check compute in the app ([Compute for the check](#compute-for-the-check)) |
| A way into each source | A Unity Catalog connection with `USE CONNECTION` and `MANAGE` for the jobs' identity, or one JSON secret `{"user","password"}` per source database in the `secret_scope` (step 3). The app's [JDBC connections](../app/README.md#jdbc-connections-entered-by-hand) keep their logins the same way |
| `ct` source tables | Change Tracking on the database and the table, a primary key, and a `CHANGE_RETENTION` longer than the seed takes |
| Oracle or MySQL sources | Their JDBC driver library on the job cluster (step 3) |
| The operations app | Databricks Apps allowed in the workspace: the deploy creates and starts the app, so it fails where Apps are off. The bundle makes its own serverless Pro SQL warehouse for discovery, or uses one you name ([The app's SQL warehouse](#the-apps-sql-warehouse)) |

The engine itself needs no SQL warehouse; only the app's discovery does.

## 1. Choose a target and its settings

`databricks.yml` has two targets and nothing per workspace in them; the profile you deploy with (`-p <profile>`)
names the workspace:

| Target | What it is |
|---|---|
| `dev` (the default) | A development copy: job, cluster and warehouse names are prefixed with `[dev <your user name>]`, and job schedules are paused |
| `prod` | Production: names as written, schedules as written, one copy in the workspace folder `/Workspace/lakefed_ingest_v2` (production mode needs a fixed folder) |

Change a setting only where its default doesn't suit you, either under the target in `databricks.yml` or with
`--var name=value` on the command line. The common settings, with their defaults (and, last, examples for a large
estate):

```yaml
targets:
  dev:                                        # or prod
    variables:
      # node_type_id: Standard_D8ds_v5          # ingestion workers / the single-node utility cluster
      # driver_node_type_id: Standard_D16ds_v5  # the ingestion job is driver-bound: size this first
      # num_workers: 2
      # trust_server_certificate: "true"      # "false" in production, so the sources' certificates are checked
      # lakebase_instance: lakefed-ingest
      # lakebase_capacity: CU_1
      # lakebase_database: lakefed_ingest
      # lakebase_catalog: lakefed_ingest_lakebase
      # secret_scope: lakefed_ingest
      # The operations app (app/README.md, Deploy):
      # app_name: lakefed-ingest-ops
      # source_connections: ""              # UC connections discovery reads through, comma separated
      # jdbc_login_scope: lakefed_ingest_jdbc_logins
      # Ingestion job parameter examples for a large estate, not the defaults (see how-it-works.md, "Large estates"):
      # append_batch_size: "16"                # default "4"
      # max_seeds_per_run: "10000"             # default "0", no limit
      # max_queries_per_source: "64"         # default "0", no cap; see how-it-works.md, "Concurrency"
      # table_retry_budget: "20"              # retries per run; the default "0" retries no table (how-it-works.md, "Table retries")
      # table_retries: "2"                    # attempts per table; used only while table_retry_budget is above 0
```

The default compute needs ~32 cores; a subscription with a small vCPU quota must use smaller nodes
or raise the quota first.

**A second copy in the same workspace** (`dev` beside `prod`, or a second person's `dev`). Development mode prefixes
job, cluster and warehouse names, but not the app, the secret scopes or the Lakebase names, so the second copy sets
its own `app_name`, `jdbc_login_scope`, `secret_scope`, `lakebase_instance`, `lakebase_database` and
`lakebase_catalog`.

**Already have a Lakebase instance or secret scope?** Adopt it instead of creating a new one:
`bind` works for the instance, its database catalog, and the secret scope:

```bash
databricks bundle deployment bind lakebase <instance-name>        -t dev
databricks bundle deployment bind lakebase_catalog <catalog-name> -t dev
databricks bundle deployment bind secret_scope <scope-name>       -t dev
```

Before binding, set the matching bundle variables (`lakebase_instance`, `lakebase_database`,
`lakebase_catalog`, `secret_scope`) in your target; after binding, the bundle manages them. Existing
jobs can be adopted the same way (`bind lakefed_ingest <job-id>`, `bind lakefed_ingest_setup
<job-id>`). Run `databricks bundle plan -t dev` before the first deploy and confirm it deletes nothing.

Upgrading an earlier preview of this version? Its Lakebase resources sit in another bundle: see
[Upgrading a preview deployment](#upgrading-a-preview-deployment) before you deploy.

**One catalog per Lakebase database.** A Lakebase database can be registered by only one UC
catalog. If the database is already registered (for example by a catalog created by hand), bind that
catalog or set `lakebase_catalog` to its name; creating a second catalog for it fails.

## 2. Deploy

```bash
databricks bundle validate -t dev           # checks the target and its variables before anything is created
databricks bundle deploy -t dev
```

The deploy creates the resources and then, in this order, waiting for each:

1. runs `lakefed_ingest_setup` once the Lakebase database exists, which creates the schema (or migrates it);
2. creates the operations app and starts it with its code;
3. runs `lakefed_ingest_app_grants`, which gives the app's service principal its access (it needs the principal, which
   exists only once the app does).

A run that fails stops the deploy with the failed task's error and its run page; fix the cause and deploy again, and
the next deploy runs it again. Both runs also run on every later deploy. A first deploy takes several minutes longer
than the resources alone: the Lakebase instance, the app's compute and the two serverless runs.

> Deploying creates a **billable** Lakebase instance (unless you bound an existing one).

### Compute for the setup and discovery jobs

The one-time and ad hoc jobs shouldn't wait several minutes for a job cluster to start:

- **Setup** defaults to serverless jobs compute: it only applies DDL to Lakebase. Its libraries
  (`psycopg`, the pinned SDK) come from a job environment. The operations app's grant job defaults to
  serverless too (see [app/README.md](../app/README.md)).
- **Discovery** reads the sources' catalogs, so it needs the source network path. It runs on the
  bundle's `lakefed_ingest utility` cluster: a small single-node all-purpose cluster that stays up
  between runs (onboarding is often several discovery runs in a row) and terminates after an hour
  without use. Deploying creates it, and Databricks starts a new cluster on creation. To use a cluster
  you already have, override the task's `existing_cluster_id` in your target. A source that is paused
  or resuming (Azure SQL serverless) is retried three times, with pauses doubling from 15-30 s.
  With the operations app, Discover on a source runs on the bundle's small serverless SQL warehouse
  instead (`lakefed_ingest discovery`, 2X-Small, up to 2 clusters, stopping after 5 idle minutes: bundle variables
  `discovery_warehouse_size`, `discovery_warehouse_max_clusters`, `discovery_warehouse_auto_stop_mins`), through the
  Unity Catalog connection, so the test, the database list and the table reads answer in seconds; the warehouse
  needs the same network path to the sources (serverless network connectivity), or set `app_warehouse_id` to a Pro
  warehouse of your own that has one, or choose such a warehouse in the app when testing the source (see
  [The app's SQL warehouse](#the-apps-sql-warehouse)). The app checks and
  reads at most 8 databases of one source server at once, one fixed number (bundle variable `reads_cap`, from 4 to
  256), shared by the page's checks and the background reads. The discovery job
  stays for sources read by host and password. See [app/README.md](../app/README.md),
  Discovery through the SQL warehouse.
- **Ingestion** runs on job clusters with the source network path (scheduled, recurring work).
- **The operations app's helper jobs**, `lakefed_ingest_cluster_copies` and `lakefed_ingest_delete_job`, run on
  serverless as the deployer. The delete job purges an app job's groups: a Delete keeps the job for
  `deleted_job_retention_days` (default 7, the same value as the app's `DELETED_JOB_RETENTION_DAYS`, so set both alike),
  then the daily run purges it, or Delete now purges it at once. The purge deletes the job's groups' rows in
  Lakebase (it owns the state database; the app has no `DELETE` privilege) and, when asked, drops the target tables
  only those groups write, so the deployer needs to be able to drop those tables (`MANAGE` or ownership in Unity
  Catalog).
  The same job also removes one table from a live job (the Failing tables list's Remove), with its `control_ids`
  parameter: the table's control row, checkpoint and reseed rows go, its target table stays.
- **The operations app's login scope** (the bundle's `jdbc_login_scope`, default `lakefed_ingest_jdbc_logins`) holds
  the JDBC logins typed into the app. The bundle creates it, and its deployer becomes the scope's creator and holds
  `MANAGE`. The app's service principal gets `WRITE` on that one scope and nothing else: not `MANAGE`, which would let
  it change who reads the scope, and not `READ`. The `lakefed_ingest_app_grants` job sets that grant through the Secrets
  API, as the deployer. The bundle declares no permission on the scope, because one naming the app's service principal
  fails at deploy, before the app exists. The scope has `prevent_destroy`, so destroying the bundle won't delete the
  logins. This assumes the ingestion jobs run as that same deployer, so they can read the logins; deploy the bundle
  as the user who runs the ingestion jobs, and check the jobs' run-as identity on your deployment. The audit log records
  each write with the value redacted (checked 30 Oct 2026). See the app's README, "JDBC connections entered by hand".
- **The check** (`lakefed_ingest_check`) runs on serverless by default and reads every source database it checks,
  so serverless compute needs a network path to the sources, not only to Lakebase: for example private
  endpoints through a network connectivity configuration (NCC), or source firewall rules that allow the
  serverless egress. A source that only a job cluster can reach is checked on a classic job cluster or an
  existing cluster instead: the job's Check compute in the app, or a target override for every job, see
  [Compute for the check](#compute-for-the-check). Without either, its group should use the default variant.

If the workspace doesn't have serverless jobs (or serverless can't reach Lakebase there), run setup
on an all-purpose cluster instead, such as the utility cluster. It's a one-time or ad hoc job, often
run several times during initial setup, so a running cluster beats waiting for a job cluster to start
each time. In your target:

```yaml
targets:
  dev:
    resources:
      jobs:
        lakefed_ingest_setup:
          tasks:
            - task_key: apply_lakebase_schema
              environment_key: ""                 # clears the serverless environment
              existing_cluster_id: ${resources.clusters.lakefed_ingest_utility.id}   # or any all-purpose cluster
              libraries:                          # installed on that cluster
                - pypi:
                    package: "psycopg[binary]"
                - pypi:
                    package: "databricks-sdk==0.145.0"
```

The job keeps its (now unused) environment definition; the task runs on the cluster. The job's run-as
identity needs permission to attach to the cluster, and the cluster must reach Lakebase on port 5432.

### Compute for the check

The check job (`lakefed_ingest_check`) runs on serverless by default. Its one task uses the job
environment `lakebase_client`, which installs `psycopg[binary]` and `databricks-sdk==0.145.0`. The default
needs no setting. There are two ways to run it elsewhere:

- **Per ingestion job, in the app** (no redeploy): a "Check first" job's Edit view (or New, before Create) has
  a **Check compute** choice under Advanced configuration, as a Databricks job task's compute is chosen:
  **Serverless** (the default), a **Job cluster** (as the Databricks compute form: **Single node** ticked first,
  with one node type, the ingestion cluster's worker type, since the check only reads catalogs and checkpoints;
  unticked, a driver type, a worker type and 1 to 8 workers), or
  an **Existing all-purpose cluster**. Anything but serverless gives the job its own copy of the check job,
  made by `lakefed_ingest_cluster_copies` (it runs as the deployer, as for a job's own ingestion cluster), with
  only the task's compute changed: the task leaves its serverless environment and installs the same packages as
  libraries. The job cluster takes the ingestion job's runtime, access mode (`SINGLE_USER`) and the user it is
  assigned to, cloud settings, instance pools, init scripts, environment variables, policy and tags; with 0
  workers it is a single-node cluster. On the ingestion cluster's instance pool, the pool sets the node types,
  and the Edit view says so in place of the type choices. Until the copies run and the job's wrapper sync
  have both finished, the Edit view says the change is being applied. Once a copies run has ended, whatever
  its end, the app's run poller syncs the job's wrappers to start the copies it recorded, whether or not the
  Edit view is open (a job made with its own check compute in New gets its copy the same way). A run can make
  one copy and fail on another: the job then runs the one it made, and the Edit view names the failure and what
  the job runs now, until the next copies run. Back at serverless, the copy is deleted.
  - An existing cluster is offered once its owner shares it with the app's service principal (**Can Attach
    To** in the cluster's Permissions): the app lists only the clusters it can see. The copy runs as the
    deployer, who needs to attach to it too. The check runs only on a **Dedicated** (single user) cluster, as
    the ingestion job's cluster is: Save refuses another access mode (No isolation shared, Standard) with the
    reason, and refuses Existing all-purpose cluster with no cluster chosen (when none is shared with the app),
    rather than leaving the check on serverless. The copies run reads the cluster as the deployer first and
    fails with the reason when it can't read it, when it is dedicated to someone else, or when its access list
    gives the deployer no Can Attach To. The Edit view warns when the cluster's runtime is below 18.3 (see below).
    The check's packages (`psycopg[binary]` and `databricks-sdk==0.145.0`) are installed on that cluster as
    libraries, as the target override below does, so they reach every notebook on it: choose a cluster where
    that suits, or a job cluster.
  - Changing it needs Can Manage on the job's Databricks job, like any change. A job with no check compute of
    its own, and every existing job, runs the bundle's check job exactly as before.
  - With `wait` on (the check job's default), the check watches the ingest runs it starts until they end, up to
    `timeout_s`, so a check on its own job cluster keeps that cluster up for the whole ingest run (in one test,
    about 8 minutes of a 15-minute cycle), and an existing cluster stays busy as long. A job cluster also takes
    a few minutes to start (about 6 in that test, against seconds on serverless). The default stays as it is,
    so `wait` behaves the same for every check.
- **For every job, by a target override**, below: the bundle's check job itself moves, so every job without a
  check compute of its own follows it.

**Why a variable can't switch this.** A task takes one compute reference: `environment_key` (serverless),
`job_cluster_key` (an entry in the job's `job_clusters`), or `existing_cluster_id`. A task can't have two.
Each choice sets one field and clears the others, and YAML has no conditionals. A bundle variable fills one
string, and the schema (`databricks bundle schema`) types these fields as plain strings, so a variable
could only stand in for one field, not clear the rest. How the CLI treats an empty `job_cluster_key` or
`existing_cluster_id` is not confirmed, so each alternative is a target override. The setup job's
override under [Compute for the setup and discovery jobs](#compute-for-the-setup-and-discovery-jobs) uses
the same pattern (`environment_key: ""`).

**Classic job cluster.** The check runs on a job cluster sized by the bundle's own compute variables
(`node_type_id`, `driver_node_type_id`, `num_workers`). Put this in your target in `databricks.yml`:

```yaml
targets:
  dev:                                          # your target
    resources:
      jobs:
        lakefed_ingest_check:
          job_clusters:
            - job_cluster_key: check_cluster
              new_cluster:
                spark_version: 18.x-scala2.13   # the ingestion job's runtime; it is hard-coded there, no variable
                data_security_mode: SINGLE_USER
                node_type_id: ${var.node_type_id}
                driver_node_type_id: ${var.driver_node_type_id}
                num_workers: ${var.num_workers}
                custom_tags:
                  project: ${var.project_tag}
          tasks:
            - task_key: check
              environment_key: ""               # clears the serverless environment
              job_cluster_key: check_cluster
              libraries:                        # the packages the serverless environment installs
                - pypi:
                    package: "psycopg[binary]"
                - pypi:
                    package: "databricks-sdk==0.145.0"
```

- The cluster needs Databricks Runtime 18.3 or later for `remote_query` (per the
  [remote_query docs](https://learn.microsoft.com/en-us/azure/databricks/query-federation/remote-queries)).
  Check the runtime `18.x` resolves to in your workspace.
- `SINGLE_USER` mode: the identity the job runs as needs `MANAGE` as well as `USE CONNECTION` on each
  connection the check reads through (the same `remote_query` page says single-user clusters need `MANAGE`).
- The cluster reaches Lakebase on port 5432 through the workspace IP access list or Private Link (step 3,
  item 1), and it needs a network path to each source, in place of the serverless NCC or firewall rules.
- The job keeps its environment definition, which this task no longer uses.

**Existing cluster.** An all-purpose cluster you already run. Only the cluster ID is set; no variable is needed:

```yaml
targets:
  dev:                                          # your target
    resources:
      jobs:
        lakefed_ingest_check:
          tasks:
            - task_key: check
              environment_key: ""               # clears the serverless environment
              existing_cluster_id: "<cluster-id>"
              libraries:
                - pypi:
                    package: "psycopg[binary]"
                - pypi:
                    package: "databricks-sdk==0.145.0"
```

- It must be a classic cluster on Databricks Runtime 18.3 or later, in the same network position as the
  classic option above (Lakebase on 5432, a path to each source).
- The job's run-as identity needs permission to attach to the cluster, as for the setup job.

The setup job (`lakefed_ingest_setup`) is not a per-job setting: there is one per deployment, it only applies the
state database's schema (it never reads a source), and the deploy runs it from the bundle's own definition. Its compute
is the target override under [Compute for the setup and discovery jobs](#compute-for-the-setup-and-discovery-jobs).

### The app's SQL warehouse

The operations app runs its queries on the sources (the connection test, the database lists, the access checks, and
table reads through `remote_query`) on one SQL warehouse. Only `app/src/warehouse.py` chooses it, from the
environment, so no app code holds a warehouse ID.

By default it is the bundle's own warehouse, `lakefed_ingest discovery`: Pro, serverless, sized by
`discovery_warehouse_size`, `discovery_warehouse_max_clusters` and `discovery_warehouse_auto_stop_mins` in
`databricks.yml`. It auto-stops when idle. The app gets its ID as `WAREHOUSE_ID`, from the app resource
`discovery-warehouse` in `app/resources/lakefed_ingest_app.yml`, which also gives the app `CAN_USE` on it.

To run the app's queries on a warehouse of your own instead, say a Pro warehouse that runs in your network and
reaches sources serverless can't, set the `app_warehouse_id` variable in your target:

```yaml
# databricks.yml
targets:
  dev:                                           # your target
    variables:
      app_warehouse_id: "<warehouse-id>"         # Pro or serverless, version 2025.35 or above
```

or pass `--var app_warehouse_id=<warehouse-id>` to `databricks bundle deploy`. Blank, the default, keeps the bundle's
own warehouse. The app reads the setting as `APP_WAREHOUSE_ID` and uses it in place of `WAREHOUSE_ID` when it is set.

- The warehouse must be Pro or serverless, on version 2025.35 or above. The
  [remote_query docs](https://learn.microsoft.com/en-us/azure/databricks/query-federation/remote-queries) say
  "SQL warehouses must be Pro or Serverless and use version 2025.35 or above" (the AWS page is
  [query-federation/remote-queries](https://docs.databricks.com/aws/en/query-federation/remote-queries)).
  A Classic warehouse doesn't work. (The Runtime 18.3 requirement applies to clusters, not to SQL warehouses.)
- The `lakefed_ingest_app_grants` job gives the app's service principal `CAN_USE` on that warehouse. It adds one
  entry to the warehouse's access list and leaves the others as they are. Whoever runs the job needs `CAN_MANAGE`
  on the warehouse; without it the job fails and says so, and the warehouse's owner or a workspace admin grants
  `CAN_USE` to the app's service principal instead. Every deploy runs the job, so the deploy fails in that case too.
- Settings, Manage the app shows the warehouse in use, read only: its name and ID, Pro or serverless, its state, and which setting
  chose it. It says so plainly when the warehouse is Classic or can't be read. The app still starts either way.
- The bundle's own warehouse is still defined and created, and the app keeps `CAN_USE` on it through its resource
  (a variable can't switch an app resource). It stays idle while nothing uses it.
- The app reads the sources through `remote_query` on whichever warehouse is set, so that warehouse needs a network
  path to each source. For a warehouse of your own, that is its own network setup, not the bundle's serverless
  network connectivity.

**Choosing a warehouse when testing a source.** The warehouse above is the default. Add tables' first step (the
connection) also has a **SQL warehouse** picker, as the SQL editor has: the default first, then every warehouse the
app's service principal may use, each with its kind (Serverless, Pro or Classic) and state. A Classic warehouse is
listed but can't be chosen. A warehouse shows once its owner gives the app's service principal **Can use** in the
warehouse's Permissions; no redeploy is needed. Databricks lists a warehouse the app may only view or monitor too:
choosing one, the test is refused with that same reason (the owner grants Can use), not shown as a failed test. The test, the database list and the table reads of that choice all run
on the chosen warehouse, and so does the job's daily re-discovery later. The app runs them as its service principal,
so it can't check that the person choosing also has Can use on the warehouse: the owner's grant to the app is what
decides which warehouses are offered, as it does for the default warehouse.

Each test records the warehouse it ran on and whether that warehouse is serverless (`discovery.listing`:
`warehouse_id`, `serverless`). The step says so after the test: a test on a warehouse that isn't serverless shows that
warehouse reaches the source, not that serverless compute (the check's default) does.

## 3. Steps outside the bundle

1. **Network: classic compute → Lakebase (Postgres, port 5432).** Verify this first. Classic
   clusters reach Lakebase over its endpoint, so the workspace IP access list must allow the
   clusters' egress, or use Private Link. A blocked connection fails with
   `External authorization failed ... blocked by Databricks IP ACL`.
2. **Postgres role.** The identity the jobs run as must be a Postgres role on the Lakebase instance
   (the deployer is one; add a role for a service principal if jobs run as one).
3. **Source credentials.** One secret per source database: JSON `{"user": "...", "password": "..."}`.
   The scope may be Azure Key Vault-backed; AKV secret names allow only letters, digits, and dashes.
   Each control row names its secret in `secret_key`. A row can instead read through an existing
   Unity Catalog connection, which holds the credentials: set `src_connection` to its name and
   `use_remote_query` to `true`. Then grant the identity the job runs as `USE CONNECTION` and
   `MANAGE` on the connection (`MANAGE` because the job cluster is dedicated), for example
   `GRANT USE CONNECTION, MANAGE ON CONNECTION <name> TO <principal>`. `remote_query` needs
   Databricks Runtime 18.3 or later (the job runs `18.x`).
4. **Control rows.** Register tables in the Lakebase `control` table (see [Control rows](how-it-works.md#control-rows) and
   `notebooks/load_control_example.ipynb`): `src_type`, `load_type`, source
   host/port/database/table, `secret_key`, `primary_key` (not needed for `full`), explicit
   `select_list`, sink, `task_collection`, and optional partitioned-seed settings. `cursor` rows also
   need `cursor_column` (rowversion recommended). To consolidate many source databases into shared
   sink tables, give their rows the same sink and a distinct `client_id` each (see [Consolidated sinks](how-it-works.md#consolidated-sinks-optional)).
   - `ct` tables need Change Tracking enabled on the database and the table, a primary key, and a
     `CHANGE_RETENTION` longer than the expected seed time. Snapshot isolation is not required by
     default; with the job parameter `snapshot_isolation = "true"` change reads run under SNAPSHOT, which needs
     `ALLOW_SNAPSHOT_ISOLATION ON` on every source database.
5. **Oracle / MySQL sources only: JDBC driver.** Databricks Runtime bundles the SQL Server and
   PostgreSQL drivers but not Oracle's or MySQL's. Uncomment the matching Maven library in
   `resources/lakefed_ingest.yml` (pin an approved version) and redeploy. Connection notes:
   - Oracle: `src_database` = service name, `src_schema` = owner (use the stored upper-case names).
     The partitioned seed sizes tables from `ALL_TABLES` statistics (needs only `SELECT` on the
     table; gather statistics for accurate partition counts; a table without statistics gets the 2-partition floor).
     Exact segment sizes (`DBA_SEGMENTS`) would need extra privileges, so the adapter doesn't use them. TLS (TCPS) needs a wallet/truststore
     and a custom URL, not configured by the adapter yet.
   - PostgreSQL: TLS is always on: `sslmode=verify-full` when `trust_server_certificate` is
     `false`, `require` otherwise.
   - MySQL: `src_schema` = the database; `sslMode=VERIFY_IDENTITY` / `REQUIRED` likewise.

6. **The operations app, after the first deploy.** Check the login scope's access list with
   `databricks secrets list-acls lakefed_ingest_jdbc_logins -p <profile>`. It should show the app's service principal
   with `WRITE`, the deployer with `MANAGE`, and no other entry. Then grant `CAN_USE` on the app to your operators.

## 4. First run and verification

```bash
databricks bundle run lakefed_ingest -t dev --params task_collection=<name>
```

The first run seeds; later runs apply Change Tracking increments (`ct` rows), read rows above the
watermark (`cursor` rows), or reload the table (`full` rows). Check progress and results with the telemetry queries in [monitoring.md](monitoring.md)
(`ingest_run`, `ingest_event`, per-table freshness).

**Scheduling:** the ingestion job's schedule (paused by default) can't pass parameters, so it only ingests
the default `task_collection`. For per-collection cadence, use the operations app's schedules (a wrapper
job per collection), or the check job, `lakefed_ingest_check`: it checks a group of collections on
serverless and starts the ingestion job only for those with work. It then waits for the runs it started and
fails if one failed, so its failure email fires; `timeout_s` (default 21600, six hours; 0 = no limit) bounds
that wait, after which the runs still going are cancelled and the check fails. While it waits, its serverless
compute is idle. Its own schedule (paused) checks every
collection; a schedule of the app's `check` variant starts it with that schedule's members. It reads the
sources like the ingest does, so serverless needs the same network path to them (a UC connection, or
serverless network connectivity to the servers; see [Compute](#compute-for-the-setup-and-discovery-jobs)).

## Upgrading

### Moving off the job orchestration version

The job orchestration version (`job_orchestration/`, bundle `lakefed_ingest`: Jobs `for_each` tasks on a SQL
warehouse, a Delta control table, Lakehouse Federation or `remote_query`) is being retired. **It is removed from the
repository on 15 January 2027.**

- **Until then**, every `databricks bundle` command of that bundle (validate, deploy, run, destroy) refuses unless
  you add `--var legacy_migrating=true`, so no new set-up starts on it. Jobs you already deployed keep running on
  their schedules, and a deploy or run with the setting works as before while you move.
- **After that date**, the last copy stays deployable from the tag `job-orchestration-final`
  (`git checkout job-orchestration-final`, then the same commands from `job_orchestration/`, with the setting). It
  gets no further changes.
- **Deploy it from `job_orchestration/`.** It moved there from the repository root, unchanged and with the same
  bundle name and uuid, so a deploy from `job_orchestration/` (with the setting) updates your existing jobs in place.
  A deploy from the root, including CI or scripts written for the old layout, doesn't touch them: the root is a
  different bundle (`lakefed_ingest_v2`) that creates its own resources, including a billable Lakebase instance. So
  deploy automation for the old jobs must `cd job_orchestration` and add the setting until you have moved. If you
  deployed a preview of the root implementation, follow
  [Upgrading a preview deployment](#upgrading-a-preview-deployment) before deploying either version.
- **The check is a bundle script** (`experimental.scripts.postinit` in `job_orchestration/databricks.yml`), which
  the CLI runs with bash, or sh. It runs after the CLI has signed in and resolved the bundle's lookups (the dev
  target's `warehouse` lookup), so an error there shows first. On Windows, run the commands from Git Bash or WSL: the
  CLI falls back to `cmd.exe` when it finds neither bash nor sh, and the check then refuses even with the setting.

To move a workload:

1. **Check that the default version covers it.** It reads SQL Server (Change Tracking, a watermark column, or a full
   reload, each with an optional partitioned first copy) and Oracle, PostgreSQL and MySQL (full reload). It does not
   yet read Redshift, Synapse or IBM Db2, take watermark loads from sources other than SQL Server, run on a SQL
   warehouse alone, or turn on Iceberg reads for its tables. If you need one of these, stay on the job orchestration
   version for now and [open an issue](https://github.com/databricks-solutions/ingestion-workbench/issues/new) so
   it can be planned.
2. **Deploy the default version** from the repository root, as in [2. Deploy](#2-deploy).
3. **Register your tables in the operations app.** New ingestion job > Add tables: discover them through the Unity
   Catalog connection you already use, or import a CSV. To list what can move from your control table (default
   `lakefed_ingest.default.control`):

   ```sql
   select coalesce(src_connection, '<connection of ' || src_catalog || '>') as connection,
          src_database, src_catalog, src_schema, src_table, nullif(select_list, '*') as select_list,
          array_join(primary_key, ',') as primary_key,
          case when load_type = 'incremental' then watermark_col_name end as cursor_column,
          case when load_type = 'incremental' then 'cursor' else 'full' end as load_type
   from lakefed_ingest.default.control
   where task_enabled
     and src_type in ('sqlserver', 'oracle', 'postgresql')
     and not (load_type = 'incremental' and src_type <> 'sqlserver')
   order by connection, src_database, src_schema, src_table
   ```

   The query leaves out the rows the default version can't take yet: Redshift, Synapse and Db2 sources, and
   watermark loads from Oracle or PostgreSQL. Those stay on the job orchestration version (step 1). Then make one
   CSV per connection, one ingestion job each:
   - **The connection.** A row read through `remote_query` names it in `src_connection`. A row read through
     Lakehouse Federation (`use_remote_query` false) reads through its foreign catalog (`src_catalog`): the
     connection is the one that catalog uses (Catalog Explorer shows it under the catalog's details), and the
     database is the one the catalog points at. Fill in `src_database` for those rows.
   - **The file.** Keep `src_database`, `src_schema`, `src_table`, `select_list`, `primary_key`, `cursor_column` and
     `load_type`; drop `connection` and `src_catalog`. The app takes the connection you pick, and the file must not
     have a connection column.
   - **Upload it** after picking that connection, and check the preview. The default version needs named columns, so
     a `select_list` of `*` comes out blank: name the columns, or add those tables through Discover, which lists
     them. A SQL Server table with Change Tracking on can take `ct` instead of `cursor`, which also catches deletes;
     discovery recommends it.
4. **Write to a new schema first.** Set the new job's target catalog and schema (How it writes) to ones the old jobs
   don't write, so the two can be compared. The first run copies each table in full. After that, `ct` and `cursor`
   tables read only their changes, and each `full` table is read again in full on every run, as before.
5. **Switch over.** Once the new tables are current (the job's page shows no late or failing tables) and match the
   old ones, point readers at them, then remove the old jobs from `job_orchestration/`. Check first what a destroy
   would delete:

   ```bash
   cd job_orchestration
   databricks bundle plan -t <target> -p <profile> --var legacy_migrating=true
   databricks bundle summary -t <target> -p <profile> --var legacy_migrating=true   # every resource the state holds
   databricks bundle destroy -t <target> -p <profile> --var legacy_migrating=true
   ```

   The summary should list only the four jobs (`lakefed_ingest_controller`, `lakefed_ingest_copy` and the two
   `lakefed_ingest_copy_partitioned_*`). If it lists anything else, such as a preview build's Lakebase instance,
   catalog, secret scope or `lakefed_ingest_mt_*` jobs, don't destroy: follow
   [Upgrading a preview deployment](#upgrading-a-preview-deployment) first, or those go too, with their data. A
   destroy leaves the control table and the Delta tables the jobs wrote, which you can drop when you no longer
   need them.

### Upgrading an existing deployment

Pull and deploy. (The app's per-server read cap is set only by the `reads_cap` variable, which the bundle passes as
`READS_CAP`; an app setting of the older name `READS_START_CAP` is no longer read.) The deploy's setup run migrates the schema before the new app starts. The database records its
schema version (`schema_version`), and an ingestion run whose code needs a newer one also migrates the schema before it
starts, in one transaction, while runs
of other collections wait for it. If the migration fails (for example, existing rows break a new constraint),
nothing changes and the run fails with the cause; fix it and run again. If it can't get its locks within its
retries, the run ingests nothing and ends `migration_waiting` (see
[Locks and waiting](lakebase_schema.md#locks-and-waiting)); the next run tries again. The app, when it starts and
finds the database behind, starts the setup job once to migrate it. A setup run that fails this way fails the deploy.
Either way the migration needs the schema's owner: the deployer, unless the jobs run as another
identity. From an early deploy, it renames the `ct_checkpoint` / `sweep_run` tables and their
CT-specific columns to the generic `checkpoint` / `ingest_run` names in place (data kept).

It also renames the checkpoint phase `cdc` to `incremental` (history included); a run still going on the older
code then has its checkpoint writes rejected, and the next run picks those tables up. This only reaches the
existing data if the bundle points to the existing instance and database.

**The one-row-per-sink index.** The migration also creates the unique index `control_sink_client_uq`, one row
per sink and `client_id`. If existing control rows already write the same sink with the same `client_id` (or
both with none), it fails with `could not create unique index "control_sink_client_uq"`: those rows were
overwriting each other's data. Find them, point each at its own sink (or give each its own `client_id` to
consolidate), and run again:

```sql
select lower(sink_catalog), lower(sink_schema), lower(sink_table), coalesce(client_id, ''),
       array_agg(id order by id)
from lakefed_ingest.control group by 1, 2, 3, 4
having count(*) > 1;
```

**Large telemetry tables.** The schema-14 upgrade builds `ingest_event_control_started_idx` on `ingest_event`
inside the migration transaction, which holds that table's lock for the whole build (see
[lakebase_schema.md](lakebase_schema.md#locks-and-waiting)). On a deployment with a large `ingest_event`, build
it first, as the schema's owner and outside any transaction, so the migration skips it:

```sql
create index concurrently if not exists ingest_event_control_started_idx
    on lakefed_ingest.ingest_event (control_id, started_at);
```

Check that it is valid: `select indisvalid from pg_index where indexrelid = 'lakefed_ingest.ingest_event_control_started_idx'::regclass;`
must return `true`. A concurrent build that fails leaves an invalid index under the same name, which the migration
would skip, so drop it (`drop index concurrently lakefed_ingest.ingest_event_control_started_idx;`) and build it again.

### Upgrading a deployment with a separate app bundle

Earlier releases deployed the operations app as a second bundle from `app/` (`lakefed_ingest_app`). Its app, SQL
warehouse, login scope and grant job are recorded in that bundle's state, so a deploy of this bundle to the same
workspace would try to create an app of the same name and fail. Move them into this bundle once, before you deploy:

```bash
# 1. Release them from the app bundle's state: from a checkout of the earlier release, in app/, with your app target.
cd app
databricks bundle deployment unbind lakefed_ingest_app        -t <app target>
databricks bundle deployment unbind lakefed_ingest_discovery  -t <app target>
databricks bundle deployment unbind jdbc_logins               -t <app target>
databricks bundle deployment unbind lakefed_ingest_app_grants -t <app target>
cd ..
```

2. In this release's `databricks.yml`, add your app target's variables to your target (`app_name`,
   `source_connections`, `jdbc_login_scope`, `app_warehouse_id` and the others you set). Leave out the six
   `*_job_id` variables, which no longer exist.
3. Bind the same four here, by their names and ids in the workspace, then check the plan:

   ```bash
   databricks bundle deployment bind lakefed_ingest_app        <app name>            -t <target>
   databricks bundle deployment bind lakefed_ingest_discovery  <warehouse id>        -t <target>
   databricks bundle deployment bind jdbc_logins               <login scope name>    -t <target>
   databricks bundle deployment bind lakefed_ingest_app_grants <grant job id>        -t <target>
   databricks bundle plan -t <target>        # must show 0 to delete
   ```

4. Deploy. The app keeps its service principal, grants, logins and database; its code is deployed again from this
   bundle, so it restarts once.

Don't run `bundle destroy` for the old app bundle afterwards. If `unbind` reports that a key isn't in the state, that
resource was never deployed by the app bundle, so skip it and its `bind`.

### Upgrading a preview deployment

Earlier preview builds kept their Lakebase resources in the `lakefed_ingest` bundle. They deployed the Lakebase instance (`lakefed-ingest-mt`), its catalog
(`lakefed_ingest_mt_pg`), the secret scope (`lakefed_ingest_mt`), and jobs `lakefed_ingest_mt_sweep` /
`lakefed_ingest_mt_setup` from the root `lakefed_ingest` bundle. That bundle name now belongs to
`job_orchestration/`, whose config no longer has those resources, so **a deploy from
`job_orchestration/` would delete them** (including all control/checkpoint data and source secrets).
Move them to this bundle before deploying either version:

```bash
# 1. Release them from the old bundle state (run from job_orchestration/; resource keys from the old config).
#    The job orchestration bundle refuses any command without --var legacy_migrating=true (see above).
cd job_orchestration
databricks bundle deployment unbind mt_lakebase             -t <target> --var legacy_migrating=true
databricks bundle deployment unbind mt_lakebase_catalog     -t <target> --var legacy_migrating=true
databricks bundle deployment unbind mt_secret_scope         -t <target> --var legacy_migrating=true
databricks bundle deployment unbind lakefed_ingest_mt_sweep -t <target> --var legacy_migrating=true
databricks bundle deployment unbind lakefed_ingest_mt_setup -t <target> --var legacy_migrating=true
databricks bundle plan -t <target> --var legacy_migrating=true        # must show 0 to delete
cd ..
```

2. In this bundle's target, set the old names, because the defaults point to a *new, empty* instance:
   `lakebase_instance: lakefed-ingest-mt`, `lakebase_database: lakefed_ingest_mt`,
   `lakebase_catalog: lakefed_ingest_mt_pg`, `secret_scope: lakefed_ingest_mt`.
3. Bind them here (`bind lakebase`, `bind lakebase_catalog`, `bind secret_scope`, and optionally the
   two jobs as `lakefed_ingest` / `lakefed_ingest_setup`), run `databricks bundle plan` and confirm it
   deletes nothing, deploy, then run `lakefed_ingest_setup` to migrate the schema in place.

If `unbind` reports that a key isn't in the state, that resource was never deployed by the old
bundle, so skip it.

## Schema changes

Writes use schema evolution (`MERGE WITH SCHEMA EVOLUTION`, `INSERT WITH SCHEMA EVOLUTION OVERWRITE
... BY NAME`): adding a column to a control row's `select_list` adds it to the sink, and the job
reseeds that table so historical rows are backfilled. New sinks are created with type widening on;
for sinks created earlier run
`ALTER TABLE <sink> SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')`. Text columns are always plain `STRING`;
a sink created earlier with `CHAR(n)` or `VARCHAR(n)` columns has them changed to `STRING` on the next run that
writes it, with no rows rewritten.
