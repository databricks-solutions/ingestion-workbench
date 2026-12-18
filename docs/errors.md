# Error codes

<!-- Generated from src/lakefed_ingest/error_codes.py by tools/generate_error_docs.py. Do not edit. -->

Every failure has one stable code. The code is never renamed, so it is safe to search for, to group by and to act on; the message text is not. The code is written to `ingest_event.error_code` (with its named values in `error_params`), starts a run's error, is counted per run in `ingest_run.detail.error_codes`, and is shown by the operations app. [errors.json](errors.json) has the same list for an agent.

- **Owner**: who fixes it: `source` (the source database or its network), `target` (the Delta target), `state_db` (Lakebase), `engine` (the run itself) or `config` (the control row or the job).
- **Retryable**: `yes` when the same load can succeed on a later run with nobody changing anything. Inside one run the table retry budget decides separately (`error_kind`).
- **Next step**: what to do. `{name}` is filled in from the failure's named values.

| Code | Owner | Retryable | What it means |
|---|---|---|---|
| [`IW_LOCK_LOST`](#iw_lock_lost) | engine | yes | The run lost its collection lock and stopped writing. |
| [`IW_COLLECTION_BUSY`](#iw_collection_busy) | engine | yes | Another run holds this collection. |
| [`IW_SOURCE_UNREACHABLE`](#iw_source_unreachable) | source | yes | The source could not be reached, or dropped the connection. |
| [`IW_SOURCE_LOGIN_FAILED`](#iw_source_login_failed) | source | no | The source refused the login. |
| [`IW_SOURCE_PERMISSION_DENIED`](#iw_source_permission_denied) | source | no | The source login lacks a permission it needs. |
| [`IW_SOURCE_OBJECT_MISSING`](#iw_source_object_missing) | source | no | A database, table or column was not found at the source. |
| [`IW_SOURCE_THROTTLED`](#iw_source_throttled) | source | yes | The source is busy, or is limiting connections or requests. |
| [`IW_CT_DISABLED`](#iw_ct_disabled) | source | no | Change Tracking is off at the source. |
| [`IW_CT_RETENTION_LAPSED`](#iw_ct_retention_lapsed) | source | yes | Change Tracking retention passed the table's checkpoint. |
| [`IW_SCHEMA_DRIFT`](#iw_schema_drift) | target | no | The data or its columns no longer fit the target table. |
| [`IW_TARGET_PERMISSION_DENIED`](#iw_target_permission_denied) | target | no | The identity that runs the job lacks a permission on the target. |
| [`IW_TARGET_WRITE_CONFLICT`](#iw_target_write_conflict) | target | yes | Another write changed the target table at the same time. |
| [`IW_TARGET_TABLE_MISSING`](#iw_target_table_missing) | target | yes | The target table, or a staging table the load uses, was not found. |
| [`IW_SOURCE_CONNECTION_CONFIG`](#iw_source_connection_config) | config | no | The source's host name or TLS certificate is wrong, so no connection can be made. |
| [`IW_LOGIN_ACCESS_DENIED`](#iw_login_access_denied) | config | no | The identity that runs the job may not read the source's login. |
| [`IW_STATE_DB_UNAVAILABLE`](#iw_state_db_unavailable) | state_db | yes | The Lakebase state database was not available. |
| [`IW_STATE_DB_BUSY`](#iw_state_db_busy) | state_db | yes | A statement on the Lakebase state database timed out, waited too long for a lock, or lost a deadlock. |
| [`IW_RUN_ABANDONED`](#iw_run_abandoned) | engine | yes | The run ended before this table finished. |
| [`IW_UNSUPPORTED`](#iw_unsupported) | config | no | This combination of source type and load type is not supported. |
| [`IW_CANCELLED`](#iw_cancelled) | engine | yes | The run or the table's load was cancelled. |
| [`IW_DRIVER_OUT_OF_MEMORY`](#iw_driver_out_of_memory) | engine | no | The cluster's driver ran out of memory. |
| [`IW_UNCLASSIFIED`](#iw_unclassified) | engine | no | A failure no rule recognises. |

## IW_LOCK_LOST

The run lost its collection lock and stopped writing.

- Owner: engine
- Retryable: yes
- Named values: `table`
- Next step: Nothing to change: the next run redoes {table}. If it repeats, check that the Lakebase instance is running and not restarting; the run's detail.lock_lost says why the lock connection dropped.

## IW_COLLECTION_BUSY

Another run holds this collection.

- Owner: engine
- Retryable: yes
- Named values: `collection`
- Next step: Wait for the run of {collection} to finish, then start this one again; the check job finds the work again on its next cycle.

## IW_SOURCE_UNREACHABLE

The source could not be reached, or dropped the connection.

- Owner: source
- Retryable: yes
- Named values: `source`, `sqlstate`, `vendor_code`
- Next step: Check that {source} is running and reachable from the compute (network path, firewall, DNS and the TLS certificate), then run again; the load resumes from its checkpoint.

## IW_SOURCE_LOGIN_FAILED

The source refused the login.

- Owner: source
- Retryable: no
- Named values: `source`, `login_ref`, `sqlstate`, `vendor_code`
- Next step: Check the credentials in {login_ref} for {source}: the password may have changed or expired, or the login may be locked or disabled. Fix it, then run again.

## IW_SOURCE_PERMISSION_DENIED

The source login lacks a permission it needs.

- Owner: source
- Retryable: no
- Named values: `source`, `table`, `sqlstate`, `vendor_code`
- Next step: Grant the login for {source} the permission the error names (SELECT on {table}, and VIEW CHANGE TRACKING for a Change Tracking table), then run again.

## IW_SOURCE_OBJECT_MISSING

A database, table or column was not found at the source.

- Owner: source
- Retryable: no
- Named values: `source`, `database`, `table`, `sqlstate`, `vendor_code`
- Next step: Check that {table} exists in {database} at {source} and that the login can see it; correct src_schema, src_table or select_list on its control row, then run again.

## IW_SOURCE_THROTTLED

The source is busy, or is limiting connections or requests.

- Owner: source
- Retryable: yes
- Named values: `source`, `sqlstate`, `vendor_code`
- Next step: Run again later. If it repeats, lower the job's parallelism or max_queries_per_source, or raise the connection limit at {source}.

## IW_CT_DISABLED

Change Tracking is off at the source.

- Owner: source
- Retryable: no
- Named values: `source`, `database`, `table`
- Next step: Enable Change Tracking on {database} and on {table} at {source}; the table then re-seeds.

## IW_CT_RETENTION_LAPSED

Change Tracking retention passed the table's checkpoint.

- Owner: source
- Retryable: yes
- Named values: `table`
- Next step: No action needed: {table} is queued for a reseed. To avoid it, run more often than the Change Tracking retention period, or lengthen the retention at the source.

## IW_SCHEMA_DRIFT

The data or its columns no longer fit the target table.

- Owner: target
- Retryable: no
- Named values: `table`, `sink`, `condition`
- Next step: Compare the columns of {table} at the source with {sink}. Reseed the table after a schema change, or fix select_list and the target's columns.

## IW_TARGET_PERMISSION_DENIED

The identity that runs the job lacks a permission on the target.

- Owner: target
- Retryable: no
- Named values: `sink`, `condition`
- Next step: Grant that identity USE CATALOG, USE SCHEMA and MODIFY on {sink} in Unity Catalog, then run again.

## IW_TARGET_WRITE_CONFLICT

Another write changed the target table at the same time.

- Owner: target
- Retryable: yes
- Named values: `sink`, `condition`
- Next step: Run again. If it repeats, check that no other job or user writes {sink}, or lower the number of databases that write one shared target at once.

## IW_TARGET_TABLE_MISSING

The target table, or a staging table the load uses, was not found.

- Owner: target
- Retryable: yes
- Named values: `sink`, `condition`
- Next step: Run again: a missing target makes the next run reseed the table. If it repeats, check that nothing drops or renames {sink} (or its staging table) while a run is going.

## IW_SOURCE_CONNECTION_CONFIG

The source's host name or TLS certificate is wrong, so no connection can be made.

- Owner: config
- Retryable: no
- Named values: `source`
- Next step: Check src_host on the control row for {source}: the name must resolve from the compute. If the host is right, its TLS certificate is not trusted: install its certificate chain on the compute, or set the job parameter trust_server_certificate, then run again.

## IW_LOGIN_ACCESS_DENIED

The identity that runs the job may not read the source's login.

- Owner: config
- Retryable: no
- Named values: `login_ref`
- Next step: Grant that identity READ on the secret scope that holds {login_ref} (or, for a row that reads through a Unity Catalog connection, USE CONNECTION on {login_ref}), then run again.

## IW_STATE_DB_UNAVAILABLE

The Lakebase state database was not available.

- Owner: state_db
- Retryable: yes
- Named values: `sqlstate`
- Next step: Check that the Lakebase instance is running and that the job's identity can connect to it, then run again. Checkpoints move only after a commit, so no data is lost or repeated.

## IW_STATE_DB_BUSY

A statement on the Lakebase state database timed out, waited too long for a lock, or lost a deadlock.

- Owner: state_db
- Retryable: yes
- Named values: `sqlstate`
- Next step: Run again. If it repeats, look for a long-running session or a heavy app write that holds locks on the state database at the same time as the run.

## IW_RUN_ABANDONED

The run ended before this table finished.

- Owner: engine
- Retryable: yes
- Named values: none
- Next step: Nothing in the table failed: its checkpoint did not move, so the next run loads it again. If runs keep ending this way, read the run's detail and the cluster's events for why it stopped.

## IW_UNSUPPORTED

This combination of source type and load type is not supported.

- Owner: config
- Retryable: no
- Named values: `table`, `src_type`, `load_type`
- Next step: Change load_type or src_type on the control row of {table} to a supported pair (docs/how-it-works.md lists them), then run again.

## IW_CANCELLED

The run or the table's load was cancelled.

- Owner: engine
- Retryable: yes
- Named values: none
- Next step: Nothing failed. Start the run again when the load should go on.

## IW_DRIVER_OUT_OF_MEMORY

The cluster's driver ran out of memory.

- Owner: engine
- Retryable: no
- Named values: none
- Next step: Lower the job's parallelism or its seed budget (max_seeds_per_run), or use a cluster with a larger driver, then run again.

## IW_UNCLASSIFIED

A failure no rule recognises.

- Owner: engine
- Retryable: no
- Named values: `condition`
- Next step: Read the error text on the event. If it repeats, report it with that text so the catalog gets a code for it.
