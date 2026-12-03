# Fivetran Bulk Connection Migration

A Python 3 utility for moving Fivetran connections from one destination group to another within the same account using the [Move a Connection REST API](https://fivetran.com/docs/developer-resources/rest-api/api-reference/connections/connection-moved).

The script discovers connections automatically, performs preliminary eligibility checks, pauses all eligible connections before moving them sequentially, and records the outcome of each migration. Dry-run mode is enabled by default.

## Features

- Automatically retrieve source and target connections with pagination.
- Support `CONTINUE`, `BACKFILL`, and `CONTINUE_WITH_DATA`.
- Skip known ineligible connections and report the reason.
- Pause eligible connections and verify sync termination before moving.
- Require manual approval for force-move retries.
- Restore the original pause state after definitive migration failures.
- Leave successfully moved connections paused by default, with optional unpausing.
- Monitor asynchronous migration jobs sequentially.
- Discover the associated MDLS group for Snowflake Native-to-Iceberg migrations and verify moves against the actual owning group.
- Poll group membership after successful moves and halt on recognized destination-wide incompatibilities.
- Persist migration state for safe recovery after interruption.
- Generate CSV reports and detailed logs.

## Prerequisites

- Python 3.9 or later.
- macOS or Linux (the script uses `fcntl` for file locking; native Windows is not supported).
- A Fivetran API key and secret with access to all involved groups and permissions to read, pause, and move connections.
- Source and target destination group IDs belonging to the same Fivetran account.
- An interactive terminal for execution confirmations.
- For `CONTINUE_WITH_DATA`, a linked Snowflake Iceberg destination and its associated Managed Data Lake Service (MDLS) group. Supply the MDLS ID explicitly if it cannot be discovered.

Install the dependency:

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install requests
```

Set API credentials in your shell:

```bash
export FIVETRAN_API_KEY="your_api_key"
export FIVETRAN_API_SECRET="your_api_secret"
```

Do not commit credentials, migration state, or logs to source control. Logs and reports may contain connection identifiers and API error details.

## Quick start

### 1. Preview the migration

```bash
python3 bulk_fivetran_move.py \
  --source-group-id SOURCE_GROUP_ID \
  --target-group-id TARGET_GROUP_ID \
  --sync-behavior CONTINUE
```

Review `migration_output/dry_run.csv` and `migration_output/dry_run.log`. No connections are paused or moved during a dry run. A `PLANNED` result indicates provisional eligibility, not a guarantee that the move API will accept the connection.

### 2. Execute the migration

```bash
python3 bulk_fivetran_move.py \
  --source-group-id SOURCE_GROUP_ID \
  --target-group-id TARGET_GROUP_ID \
  --sync-behavior CONTINUE \
  --execute
```

Type `MOVE` when prompted. All eligible connections are paused before any new move is submitted. Successfully migrated connections remain paused unless `--unpause-after-migration` is provided.

### 3. Review the results

Review `migration_output/report.csv` and `migration_output/migration.log`. Check every failed or skipped connection and verify its final pause state in Fivetran. Keep `state.json` until the migration and any recovery work are complete.

## Command-line parameters

| Parameter | Default | Description |
|---|---|---|
| `--source-group-id` | Required | Current destination group ID. |
| `--target-group-id` | Required | API request target; for `CONTINUE_WITH_DATA`, the linked Snowflake Iceberg group, not MDLS. |
| `--expected-group-id` | Discovered from `config.mdls_group_id` | Associated MDLS group ID for `CONTINUE_WITH_DATA` only; required if discovery is unavailable. |
| `--verification-timeout` | `120` | Maximum group-membership polling time after a confirmed move, in seconds. |
| `--sync-behavior` | Required | `CONTINUE`, `BACKFILL`, or `CONTINUE_WITH_DATA`. |
| `--force-move` | Disabled | Permit interactive approval of a force retry; never forces the first request. |
| `--unpause-after-migration` | Disabled | Unpause each successfully migrated connection, including connections originally paused. |
| `--execute` | Disabled | Make changes. Without this flag, the script only previews. |
| `--resume` | Disabled | Resume a saved execution; requires `--execute`. |
| `--output-dir` | `migration_output` | Directory for reports, logs, state and lock file. |
| `--poll-seconds` | `10` | Pause, job and group-membership polling interval in seconds. |
| `--pause-timeout` | `300` | Maximum polling time for pause confirmation in seconds. |
| `--job-timeout` | `86400` | Maximum polling time per asynchronous job per monitoring attempt in seconds. |
| `--help` | — | Show command-line help. |

Timeouts must be positive. HTTP request durations and retries can extend actual elapsed time beyond polling timeouts.

## Sync behaviors

| Behavior | Purpose |
|---|---|
| `CONTINUE` | Move the connection and continue from its existing sync state; does not copy existing destination data. |
| `BACKFILL` | Move the connection and perform a historical sync when resumed. Consider backfill duration and applicable usage implications. |
| `CONTINUE_WITH_DATA` | Migrate a supported Snowflake Native-table connection to its linked Iceberg-table destination, including existing data. |

The script never substitutes `BACKFILL` automatically when another behavior is incompatible.

## Additional examples

Unpause successful migrations:

```bash
python3 bulk_fivetran_move.py \
  --source-group-id SOURCE_GROUP_ID \
  --target-group-id TARGET_GROUP_ID \
  --sync-behavior CONTINUE \
  --unpause-after-migration --execute
```

Move using a historical backfill:

```bash
python3 bulk_fivetran_move.py \
  --source-group-id SOURCE_GROUP_ID \
  --target-group-id TARGET_GROUP_ID \
  --sync-behavior BACKFILL --execute
```

Allow manually approved force retries:

```bash
python3 bulk_fivetran_move.py \
  --source-group-id SOURCE_GROUP_ID \
  --target-group-id TARGET_GROUP_ID \
  --sync-behavior CONTINUE --force-move --execute
```

Migrate Snowflake Native tables to Iceberg tables:

```bash
python3 bulk_fivetran_move.py \
  --source-group-id SOURCE_GROUP_ID \
  --target-group-id LINKED_SNOWFLAKE_GROUP_ID \
  --expected-group-id ASSOCIATED_MDLS_GROUP_ID \
  --sync-behavior CONTINUE_WITH_DATA \
  --output-dir migration_iceberg \
  --execute
```

For `CONTINUE_WITH_DATA`, the move API receives the linked Snowflake group ID, but the connection belongs to the associated MDLS group after migration. The script discovers `config.mdls_group_id` when exposed; an explicit ID must agree with the discovered value. Never pass the MDLS group as `--target-group-id`. Run the same command without `--execute` to preview first.

For `CONTINUE_WITH_DATA`, type `VERIFIED` to acknowledge the additional Snowflake requirements, then `MOVE` to authorize execution.

## Migration workflow

1. Validate group IDs and retrieve group and destination details; resolve the expected owning group (MDLS for `CONTINUE_WITH_DATA`, otherwise the API target).
2. Discover source and target connections and available transformation metadata.
3. Evaluate known limitations and report planned and skipped connections.
4. If executing, request confirmation and persist migration state.
5. Pause all eligible connections and verify `paused=true` and `status.sync_state=paused`.
6. Recheck pause state and schema conflicts in the expected owning group immediately before each move.
7. Submit moves sequentially with `force_move=false` on the first attempt.
8. For asynchronous jobs, persist the job ID and poll until `SUCCESS` or `FAILED` before moving another connection.
9. Poll membership in the expected owning group and apply the requested pause state, or restore the original pause state after a definitive failure.
10. Update the CSV report and log throughout execution.

## API limitations and script handling

### General requirements

- Connections must be paused before moving.
- `CONTINUE` and `BACKFILL` do not support connections with transformations.
- The source group must not use Hybrid Deployment.
- Groups must be distinct and belong to the same account.
- The connection schema must not already exist in the target group.
- Webhooks connections cannot be moved.

Known incompatibilities are skipped during preflight where detectable. Restrictions that are only detected by the move API are recorded as failures, with the API error included in the report.

### Database connectors

The following connector families require `BACKFILL` when moving across regions or cloud providers:

| Family | Covered connector variants |
|---|---|
| PostgreSQL | PostgreSQL |
| MySQL | Generic, Amazon Aurora, Amazon RDS, Azure Database, Google Cloud SQL |
| MariaDB | Generic, Amazon RDS |
| Magento | Magento |
| SQL Server | Generic, Amazon RDS, Azure SQL Database, Azure SQL Managed Instance, Google Cloud SQL |
| Oracle | Generic, Amazon RDS, Oracle RAC, Oracle E-Business Suite |

The script uses service-name matching and compares the source and API target destination `region` fields. For `CONTINUE_WITH_DATA`, this is the linked Snowflake target, not its associated MDLS group. It skips matching database connectors if the region differs or is unknown and the requested behavior is not `BACKFILL`. Cloud-provider compatibility is not checked independently; verify it manually. Broad service matching may also conservatively skip variants beyond the documented list.

### CONTINUE_WITH_DATA requirements

Before executing, manually verify all of the following:

- The source uses Snowflake Native tables and the linked target uses Snowflake Iceberg tables. Verify the associated MDLS group ID. The script validates Snowflake services, exposed table types, host/database and group linkage when available; missing metadata requires manual verification.
- Both destinations use the same Snowflake host and database.
- No dbt transformations are associated with the connection. Quickstart transformations are supported only when each project references solely the connection being moved; eligible projects are re-pointed to the target group.
- No incomplete schema migrations exist.
- The connection does not use the Source naming convention.
- No other move job for the connection is `PENDING` or `IN_PROGRESS`, and no other connection is being moved concurrently where the API prohibits it.
- No Snowflake masking policies apply to the Fivetran role on the source tables. Otherwise, masked values may be copied instead of original values. The API cannot reliably detect all masking policies, including tag-based policies.
- Loss of partitioning and Snowflake Time Travel on the migrated Iceberg tables is acceptable.

Do not unpause, sync, or re-sync a connection while its migration job is pending or in progress. The script polls jobs sequentially and halts if a terminal outcome cannot be established.

See the [Snowflake Native-to-Iceberg migration tutorial](https://fivetran.com/docs/developer-resources/rest-api/tutorials/migrate-snowflake-native-to-lakehouse).

### Credential dependencies and force moves

Some connections use credentials tied to their current group, such as AWS IAM External IDs, Fivetran-managed GCP service accounts or other stored group-ID-dependent values. The move API may reject these connections with HTTP 400 and remediation instructions.

With `--force-move` enabled, the script recognizes applicable force-move error messages, displays the error, and prompts for `YES` or `NO` for each affected connection (case-insensitive). Invalid input is re-prompted; end-of-input declines approval. Complete the required credential changes before approving. If the retry is declined or not enabled, the connection is recorded as failed and its original pause state is restored where possible.

`force_move` does not bypass all migration restrictions or automatically remediate credentials.

### Unstructured file replication

If the connector and current destination support unstructured replication but the target does not, the API may reject the move even when unstructured replication is not enabled on that connection. A force retry may permit the move, but existing unstructured files are not migrated and unstructured replication becomes unavailable for the connection. If both credential and unstructured-data restrictions apply, review both before approving the single force retry.

## Error handling and pause states

| Situation | Behavior |
|---|---|
| Known ineligible connection | Skip and log the reason. |
| Active sync | Pause and poll until the paused state is confirmed. |
| Pause timeout or definitive pause failure | Mark failed; attempt to restore original pause state. |
| Target schema conflict | Skip; restore original pause state if already paused. |
| Definitive move rejection or failed job | Log error; attempt restoration and continue, except for recognized destination-wide rejections. |
| Recognized destination-wide rejection | Record the current failure, attempt restoration and halt remaining moves; other connections may remain paused. |
| Confirmed move but group membership not yet verified | Poll expected group until verification timeout; halt without replaying the move if not verified. |
| Successful move | Leave paused, or unpause if requested. |
| Rate limit (HTTP 429) | Retry with bounded backoff. |
| Transient GET/PATCH errors | Retry with bounded backoff. |
| Ambiguous move response or nonterminal job timeout | Halt safely; do not blindly repeat the move request. |
| Final pause-state verification failure | Halt with saved state for reconciliation. |

Bulk migration is not atomic. A partially completed migration can leave connections split across groups, and an interruption may leave eligible connections paused. The script does not automatically roll back successfully moved connections.

### Observed Native-to-Iceberg failures

- `No Tables to Move`: the asynchronous job failed because no eligible tables were identified. Inspect the source tables and replication mode before retrying.
- Iceberg reserved field conflict (e.g. `_FILE` versus `_file`): review source table columns and supported remediation before retrying. Force approval does not override this restriction. Reserved-column checks are not implemented in the script.

Both failures are recorded as terminal failures; the script attempts pause restoration and continues with other connections.

## Reports and state

```text
migration_output/
├── dry_run.csv
├── dry_run.log
├── report.csv
├── migration.log
├── state.json
└── .lock
```

Dry-run files are created during preview; execution files are created during an authorized migration. Logs append to existing files; CSV reports are rewritten as outcomes change. The lock prevents concurrent use of the same output directory on the same host, not concurrent migrations using other directories or hosts.

CSV columns: `id`, `schema`, `service`, `original_paused`, `status`, `reason`, `job_id`, `forced`, `final_paused`, `restore_pending`, `transformation_ids`, `transformation_types`, `target_group_id`, `expected_group_id`, `actual_group_id`. The last field reflects group membership observed during move verification; it may be blank for failed or unattempted moves.

Example results (illustrative):

| Schema | Status | Reason |
|---|---|---|
| salesforce_prod | MOVED | |
| postgres_prod | SKIPPED | Database connector requires BACKFILL across regions/clouds (or region is unknown) |
| mysql_prod | SKIPPED | Schema already exists in target group |
| webhooks_prod | SKIPPED | Webhooks cannot be moved |
| oracle_prod | FAILED | Pause/sync termination not confirmed before timeout |

Intermediate statuses include `PLANNED`, `PAUSING`, `PAUSED`, `SUBMITTING`, `JOB_PENDING`, `MOVE_CONFIRMED`, and `MOVED_PENDING_STATE`. These indicate unfinished work; do not interpret them as successful migrations. Check `restore_pending` and `final_paused` as well as `status`.

## Resume an interrupted migration

Use the same source group, target group, expected group (when applicable), sync behavior, force-move setting, unpause setting and output directory as the original execution. For example:

```bash
python3 bulk_fivetran_move.py \
  --source-group-id SOURCE_GROUP_ID \
  --target-group-id TARGET_GROUP_ID \
  --sync-behavior CONTINUE \
  --execute --resume
```

The script resumes saved jobs, reconciles confirmed moves, attempts pending pause-state restoration, and continues unfinished work. It does not retry terminal failed or skipped connections automatically. If a previous move submission has an unknown outcome and cannot be safely reconciled, the script halts again; investigate with Fivetran before continuing. Do not delete or manually alter state to bypass this protection. Legacy state without an expected group is accepted when the remaining settings match; verify the resolved MDLS association before approving execution.

If `--resume` returns `Use --resume for existing state, or choose a fresh output directory`, check that the selected directory contains `state.json` and that the working directory is correct. A fresh execution records current pause states, not the original states from a lost migration.

For an ambiguous POST (`SUBMITTING` with no job ID), check the connection and investigate the move job with Fivetran. Source membership or a null connection job ID alone does not prove no asynchronous move is outstanding. Recover the job ID or obtain confirmation of the definitive outcome before controlled state reconciliation. Back up state before any operator-assisted recovery; automated guided recovery is not implemented. Never blindly retry an ambiguous POST.

For a separate migration, choose a new output directory with `--output-dir`. Do not start a fresh execution against the same connections while a previous migration remains unresolved.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Dry run completed, or all discovered connections moved successfully. |
| `1` | Confirmation declined, or execution completed with skipped or failed connections. |
| `2` | Argument validation error, or execution halted with unfinished work requiring investigation. |

Unhandled setup or API errors may also produce a nonzero exit code. Always review the logs and report rather than relying solely on the exit code.

## Implementation limitations and testing

- Dry-run checks are best effort. The move API remains the final authority on eligibility.
- Transformation discovery lists all source-group transformations (including paused projects), then retrieves each transformation by ID. Quickstart dependencies and project scope are determined from `transformation_config.connection_ids`. For dbt, known connection dependencies are checked, but complete model lineage may not be exposed. Missing transformation details are logged and final eligibility is deferred to the move API. Reports include `transformation_ids` and `transformation_types`.
- Schema checks cover Fivetran connection schemas, not all physical schemas in the destination.
- Hybrid Deployment, naming convention, group account and Snowflake checks depend on fields exposed by the API. Missing metadata may prevent detection.
- Masking policies, stored credential dependencies, unstructured replication compatibility and incomplete schema migrations require API enforcement or manual review.
- The default pause timeout is five minutes if the API does not confirm that a connection has stopped syncing.
- Avoid parallel migrations and other automation that changes these connections during execution.
- Live non-production testing covered all three migration modes, same-region and cross-cloud moves, force approval/decline, pause handling, transformation discovery, interruption/resume, asynchronous polling and definitive failure handling.
- Native-to-Iceberg testing migrated 9 of 11 connections across multiple executions. Two jobs failed with `No Tables to Move` and an Iceberg reserved-column conflict. An ambiguous network error halted execution safely; recovery required operator-assisted state reconciliation. Both PostgreSQL and both Quickstart-associated connections subsequently moved successfully.
- Successful job and group verification do not independently establish historical data integrity, transformation re-pointing or successful incremental syncs. Test in a non-production group before production use.
- Refreshing HTTP sessions after manual approval, richer network error logging, guided ambiguous-request recovery and reserved-column prechecks are potential enhancements, not current features.

## Post-migration validation

- Verify all moved connections belong to the expected group and have the intended pause state.
- Verify failed/skipped connections and any pending pause restoration in the source group.
- Confirm eligible Quickstart transformations were re-pointed and execute correctly.
- Compare source and target historical row counts and representative data values.
- Confirm source credentials and permissions are valid after the move.
- Unpause when ready and confirm successful incremental syncs without an unexpected historical sync for continue modes.

## References

- [Move a Connection](https://fivetran.com/docs/developer-resources/rest-api/api-reference/connections/connection-moved)
- [Fivetran REST API documentation](https://fivetran.com/docs/developer-resources/rest-api)
- [Snowflake Native-to-Iceberg migration tutorial](https://fivetran.com/docs/developer-resources/rest-api/tutorials/migrate-snowflake-native-to-lakehouse)
