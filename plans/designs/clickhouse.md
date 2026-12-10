# ClickHouse migration backend

Schemalane supports versioned SQL migrations on a single ClickHouse 26.8 LTS server. The target is a provisioned Atomic database. The ChainArgos deployment runs without Keeper. The backend uses the existing migration identity, checksum, ordering and drift rules. PostgreSQL keeps its current execution, ownership, locking and repair behavior.

## URL and HTTP driver

Use `clickhouse+https://[user[:password]@]host[:port]/database` or `clickhouse+http://…`. The prefixes select the backend and transport. The default ports are 8443 for HTTPS and 8123 for HTTP, the ClickHouse HTTP defaults. HTTPS verifies the host name and certificate against the operating system trust store. Plain HTTP serves loopback and isolated test deployments. Reject unsupported schemes, query parameters, fragments, and missing database names before connecting. Use the URL database as the default for user SQL. Exclude credentials from errors and progress output. Keep PostgreSQL URL parsing and TLS behavior in their existing path.

The ClickHouse core adapter uses an async Rust HTTP client over rustls. Send each statement in a separate POST to the selected server. Disable redirects and automatic write retries. Give each request a query ID of the form `schemalane-<run-id>-<n>`.

**Server version.** Before anything else, every command reads `SELECT version()` and requires the 26.8 LTS line (`26.8.x`). Any other line, including a newer non-LTS release, ends the command with exit code 1 and no write. Supporting a later LTS line needs an amendment of this note and the spec, and a test run on that line. The deployed ChainArgos server (the `selene` playbooks in `infrastructure`) defaults to 26.9.23.15, a non-LTS release. Its owner (the C3.23 and C3.34 work) must pin it to 26.8 LTS before Schemalane runs there. That is a follow-up, not a part of this change.

**Pinned request settings.** Every request carries the URL parameters and settings below. A statement-level `SETTINGS` clause overrides URL settings, so the scanner rejects any clause that assigns one of these names (see Statement scanner).

| Name | Value | Purpose |
| --- | --- | --- |
| `wait_end_of_query` | 1 | Buffer the response so a late exception becomes an error status. |
| `run_query_in_background` | 0 | No detached statements. |
| `async_insert` | 0 | Inserts are acknowledged after the write. |
| `mutations_sync` | 1 | `ALTER … UPDATE` and `DELETE` wait for the mutation. |
| `alter_sync` | 1 | Keeps the synchronous contract if a replicated target slips past detection. ClickHouse applies it only to replicated tables. |
| `database_atomic_wait_for_drop_and_detach_synchronously` | 1 | `DROP` and `DETACH` finish before the response. |
| `create_if_not_exists` | 0 | A server profile cannot turn `CREATE` into `CREATE … IF NOT EXISTS`. The marker `CREATE` depends on this. |

A write acknowledgement requires a fully framed HTTP 200 response with the matching query ID and an empty body. A read requires the complete expected JSON envelope. Treat an exception as a failed response even with HTTP 200. ClickHouse may deliberately break framing to report a late exception. Preserve the catalog marker when a timeout, broken stream, or undecodable response leaves a write uncertain. [ClickHouse HTTP interface](https://clickhouse.com/docs/concepts/features/connect-to-clickhouse/protocols/http) · [ClickHouse 26.8 response writer](https://github.com/ClickHouse/ClickHouse/blob/26.8/src/Server/HTTP/WriteBufferFromHTTPServerResponse.cpp#L298-L402)

**Cancel and timeout.** A closed HTTP connection does not stop a running query. On cancellation or a request timeout, Schemalane sends `KILL QUERY WHERE query_id = '<id>' SYNC` in a separate request. It then treats the run as settled only when `system.processes` holds no query whose ID starts with `schemalane-<run-id>-`. This matches the plan 09 rule (R43, C3.27) that every ClickHouse query has an ID and is killed on cancel or timeout. A killed write is still an uncertain write: the marker stays until the settle rules below hold.

## Flyway-compatible history table

Create the following fully qualified table in the selected database. The table name is configurable and defaults to `flyway_schema_history`.

~~~sql
CREATE TABLE analytics.flyway_schema_history (
    installed_rank Int32,
    version Nullable(String),
    description String,
    type String,
    script String,
    checksum Nullable(Int32),
    installed_by String,
    installed_on DateTime64(3, 'UTC') DEFAULT now64(3),
    execution_time Int32,
    success Bool
) ENGINE = MergeTree
ORDER BY installed_rank
SETTINGS
    fsync_after_insert = 1,
    fsync_part_directory = 1,
    min_rows_to_fsync_after_merge = 1,
    number_of_free_entries_in_pool_to_execute_mutation = 0;
~~~

Reuse Flyway's column names, signed CRC-32 and version ordering. The ClickHouse layout is a Schemalane-managed table and is not claimed to be readable by Flyway's own ClickHouse plugin. "Flyway-compatible" means the column names, the checksum algorithm and the version ordering. Reserve the table for the migration writer. Readers may have SELECT. Refuse duplicate ranks or versioned entries. MergeTree's sort key does not enforce uniqueness, so rank allocation and every write are protected by the database lock. Keep one row for a version, including retries.

**Layout validation.** On open, read `system.tables` and `system.columns` and require: engine `MergeTree` (not `Replicated*`, not `Shared*`), sorting key `installed_rank`, the columns and types above, and an `engine_full` whose `SETTINGS` list carries the four settings above with those values. A table that fails any check is refused with its difference named.

**Why these settings.** `fsync_after_insert` and `fsync_part_directory` cover inserted parts only. A mutation writes a new part, and ClickHouse 26.8 decides whether to fsync a mutated or merged part from `min_rows_to_fsync_after_merge` and `min_compressed_bytes_to_fsync_after_merge`, both 0 (off) by default. Setting `min_rows_to_fsync_after_merge = 1` fsyncs every mutated and merged history part, because the check runs on the source part's row count. A mutation is also postponed while the background pool has fewer free entries than `number_of_free_entries_in_pool_to_execute_mutation` (default 20), and a postponed mutation never finishes on a busy server. With the history table set to 0, the success update is not starved by other tables' merges. [26.8 MutateTask](https://github.com/ClickHouse/ClickHouse/blob/26.8/src/Storages/MergeTree/MutateTask.cpp#L4414) · [26.8 mutation selection](https://github.com/ClickHouse/ClickHouse/blob/26.8/src/Storages/StorageMergeTree.cpp#L1879-L1900)

Insert `success = false` with a synchronous single-row INSERT and reread the exact row before running the first migration statement. On successful completion, update only `success` and `execution_time` at that rank with a local synchronous `ALTER TABLE … UPDATE`, then reread the row before reporting success. Read each transition with ordinary SELECT immediately after the corresponding write. Refuse to proceed when the row is absent, duplicated or changed. The server's history storage volume must meet the same persistence requirements as the migrated database. [MergeTree](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/mergetree) · [ClickHouse mutations](https://clickhouse.com/blog/handling-updates-and-deletes-in-clickhouse)

## Single-writer lock

One durable marker table protects the whole database, including runners with different history-table names. Acquire it with a single `CREATE TABLE <database>.__schemalane_lock (marker UInt8) ENGINE = Null COMMENT 'schemalane:v1:<run-id>:<server-uuid>'` without `IF NOT EXISTS` (and with `create_if_not_exists=0` pinned). `<server-uuid>` is `serverUUID()`, which ClickHouse generates at first start and persists.

**Scope detection.** The backend serves one server, and these checks enforce that:

- The target database has `engine = 'Atomic'` in `system.databases`. `Replicated` and other engines are refused.
- The history table and the marker are not `Replicated*` or `Shared*` engines.
- The scanner rejects `ON CLUSTER` in any statement.
- The marker comment records `serverUUID()`. Every marker read, every history readback and the release assert that `serverUUID()` of the answering server equals the recorded value. A mismatch means a load balancer or a failover moved the connection: the run stops, writes nothing more, and leaves the marker. Servers cloned from one disk image share a UUID file; operators must not clone a server that holds a marker.

Proceed only after an unambiguous successful response and a catalog read confirming the run ID, the server UUID and the table UUID. An existing marker means the database is busy. A catalog object with unexpected metadata is a reserved-name collision. After an ambiguous acquisition response, the same process may adopt the marker only when the catalog read shows its own run ID and server UUID. Any other marker, including one from an earlier run of the same host, is busy. An interrupted acquisition authorizes no migration SQL until that read succeeds. Use one server endpoint for the entire run.

Hold the marker through history validation, all statements, any `fresh` cleanup, and the final history readback. Release with `DROP TABLE … SYNC` after checking the marker identity and settling all submitted writes. Preserve it on cancellation or ambiguous acknowledgement of a write. Ownership persists until the owner releases the marker or an operator performs recovery. To remove a stale marker, an operator stops the owning runner and any retries, fences new launches, identifies the recorded run and drains its queries and outstanding mutations, reconciles the history and applied DDL, and drops that verified marker. The migration role and its reviewed SQL reserve the marker and history objects for Schemalane. The deployment excludes concurrent out-of-band DDL while the marker is held. [Atomic database engine](https://clickhouse.com/docs/reference/engines/database-engines/atomic) · [ClickHouse CREATE implementation](https://github.com/ClickHouse/ClickHouse/blob/master/src/Interpreters/InterpreterCreateQuery.cpp)

## Non-transactional execution and restart

A migration starts when its `success = false` row has been confirmed. A confirmed SQL error leaves the row in place and reports the failed statement. Statements from an earlier prefix may remain applied. Preserve the catalog marker on any failed or interrupted history mutation until the server confirms that the queued mutation has settled. With `mutations_sync=1`, the server queues the mutation before waiting, so a canceled or timed-out wait can leave the mutation running. A transport failure also retains the marker. **Settled** means: `system.mutations` has no row with `is_done = 0` in the target database, and `system.processes` holds no query of this run. The history table is reserved and the marker serializes writers, so an unfinished mutation there belongs to the marker holder. A mutation row with a non-empty `latest_fail_reason` is stuck, not settled: keep the marker and report the reason. The operator may `KILL MUTATION` it and then reconcile. Reconcile against the persisted history row once server-side writes have settled. [ClickHouse 26.8 mutation implementation](https://github.com/ClickHouse/ClickHouse/blob/26.8/src/Storages/StorageMergeTree.cpp#L1103-L1186)

**Exits from an unsuccessful row.** An unsuccessful row blocks `up` and `fresh` with exit code 4. Two exits exist.

1. **Replay.** The optional first nonblank line `-- schemalane: repeat-safe` declares an audited versioned file safe to rerun from its start after any applied prefix (syntax in spec §3.4). An ordinary `up` may replay that one outstanding version at its original rank after acquiring the lock, matching script identity and checksum, and confirming there are no later rows. Any uncertain earlier run first requires stale-lock recovery. A changed checksum cannot authorize replay.

2. **`repair`.** `schemalane migrate repair` acquires the marker, requires that the history has exactly one unsuccessful row and that it has the highest rank, deletes that row with a synchronous `ALTER TABLE … DELETE WHERE installed_rank = <rank> AND success = false`, waits until the mutation is settled, rereads the history, and releases the marker. It refuses (exit code 4 or 1) when there is more than one unsuccessful row, the row is not the highest rank, the marker is held, or a later row exists. It never touches objects or successful rows. It does not undo the applied prefix. The next `up` runs the file from its first statement, so an operator must first reverse or accept the prefix, or the rerun fails on objects that already exist. `repair` prints the failed row and the statement ordinal that failed.

   Manual procedure when `repair` cannot run, for example after a lost marker: stop every runner, confirm that no query or mutation of the run remains (`system.processes`, `system.mutations`), reconcile the applied prefix by hand, create the marker as above, run the same `ALTER … DELETE` against the history table, read back, and drop the marker.

The deployment keeps schema statements synchronous and exclusive to the selected database. The statements the backend accepts are in the next section. The role must have no DDL rights outside the selected database. Schemalane reserves the history table and its finalization and repair mutations.

## Statement scanner

**Splitting.** Split at semicolons outside ClickHouse quoting and comments. Track single quotes, double quotes, backticks, their documented escapes, ClickHouse heredocs (`$tag$…$tag$`), and comments. The comment forms are `--`, `#` and `#!` line comments (the space after `--` and `#!` is optional), `//` line comments, and nested `/* … */` block comments. Skip empty and comment-only spans and retain original statement ordinals and byte offsets. Reject unterminated tokens, client directives and inline data payloads such as `INSERT … FORMAT`. `INSERT INTO … VALUES (…)` with the values inside the SQL text, and `INSERT INTO … SELECT`, are allowed. Validate the entire file lexically before its start row. The ClickHouse server handles SQL grammar and execution errors. Use the ClickHouse lexer for dry-run spans and leave PostgreSQL's `pg_query` path as it is. [ClickHouse syntax](https://clickhouse.com/docs/reference/syntax)

**Allow-list.** The scanner classifies each statement by its leading keywords and refuses anything outside this closed list before the file's start row:

- `CREATE TABLE`, `CREATE VIEW`, `CREATE MATERIALIZED VIEW`, `CREATE DICTIONARY`, with or without `IF NOT EXISTS`, including `ENGINE`, projections, indexes and `TTL` inside the statement.
- `DROP TABLE`, `DROP VIEW`, `DROP DICTIONARY`, `RENAME TABLE`, `EXCHANGE TABLES`, `TRUNCATE TABLE`.
- `INSERT INTO … VALUES` and `INSERT INTO … SELECT`.
- `ALTER TABLE` with only these actions: `ADD`, `DROP`, `MODIFY`, `RENAME`, `COMMENT` and `MATERIALIZE` `COLUMN`; `ADD`, `DROP`, `MATERIALIZE` and `CLEAR` `INDEX`; `ADD`, `DROP`, `MATERIALIZE` and `CLEAR` `PROJECTION`; `MODIFY TTL`, `REMOVE TTL`, `MATERIALIZE TTL`; `MODIFY SETTING`, `RESET SETTING`; `MODIFY COMMENT`; `UPDATE`; `DELETE WHERE`.

Everything else is refused, including `CREATE DATABASE`, `DROP DATABASE`, `ALTER … PARTITION` actions, `OPTIMIZE`, `SYSTEM`, `KILL`, `GRANT`, `SET`, `USE`, `ATTACH`, `DETACH`, lightweight `UPDATE` and `DELETE FROM`, `ON CLUSTER` and `CREATE … AS` forms that need another database. The list grows only by amendment of this note.

**Pinned names.** The scanner rejects a `SETTINGS` clause that assigns any name in the pinned table above (compared case-insensitively). It does not reject a column that merely has such a name. `ALTER … UPDATE`, `DELETE` and `MATERIALIZE` actions are mutations. They run with `mutations_sync=1`, and the run continues only when the mutations of that statement are settled. A mutation that does not settle in the request timeout keeps the marker and reports its `system.mutations` row.

## Commands and fresh

- `status` and `validate` read history without creating tables or acquiring the write marker. Missing history is empty. Existing validation exit codes apply. They also read the marker. An unsuccessful trailing row with a marker present is reported as `In progress` with the marker's run ID: a runner may be alive, or the marker may be stale. It is not reported as `Failed`, and `validate` exits 1 with the run ID in the message. The same row with no marker is `Failed`: `validate` exits 4 and prints the recovery options. Acquire the marker separately before running a write.
- `up` acquires the marker before history initialization and validation. It applies pending files in version order and skips already applied files on a second run. `up --dry-run` follows read-only validation and lexing, with no catalog writes.
- `repair` is described under restart above. `--format table|json` applies.
- `fresh` requires the existing destructive confirmation and a dedicated target database. Acquire the same marker, preflight every migration and all target objects, and validate history before dropping objects. Permit plain and materialized views with explicit local target tables, dictionaries and non-replicated MergeTree-family tables. Refuse unsupported or external dependencies and an incomplete history before any destructive SQL. Build the drop order from `system.tables`: an object listed in another object's `dependencies_database`/`dependencies_table` (a view that reads from it) and an object whose `loading_dependencies_*` names another (a dictionary or table that needs it loaded first) must be dropped before what they depend on. Order by that dependency graph topologically. Preflight refuses a cycle, and an edge to an object outside the target database. Drop with fully qualified names and synchronous drops, then the history table last. Exclude the marker. Preserve the database, its identity, settings and grants. Recreate history and run the migrations under the same lock. If any operation fails after cleanup begins, keep the marker for inspection and an explicit fresh recovery. [ClickHouse DROP](https://clickhouse.com/docs/reference/statements/drop) · [system.tables](https://clickhouse.com/docs/operations/system-tables/tables)
- PostgreSQL-only flags and commands, including Rust migrations, embedded migration crates, deferral, and the PostgreSQL meaning of `repair`, fail before any ClickHouse write.

## Implementation and acceptance

Keep ClickHouse transport, history, scanner and lock in `crates/schemalane-core/src/clickhouse/`. Add a ClickHouse migrator facade over shared discovery, validation and reporting. Dispatch typed targets in `crates/schemalane-cli/src/dispatch.rs` before PostgreSQL connection or migration-crate delegation. The ClickHouse branch accepts a SQL directory. The existing PostgreSQL config, pool and public calls stay intact.

1. Prove parsing, flags, TLS, redaction, default ports, the version check and exception handling first. Use simulated truncated or 200-with-error responses as negative controls. Prove that each scanner rule refuses its input: every statement kind outside the allow-list, every pinned name in a `SETTINGS` clause, `ON CLUSTER`, `INSERT … FORMAT`, and each comment form.
2. Prove the lock on the pinned image (`clickhouse/clickhouse-server:26.8.58.3`, the release that the analytics plan measured; record its digest in the C3.34 pull request and bump the pin deliberately). Race independent processes for `up` and `fresh`, including different history names. Kill the holder after its first confirmed DDL statement, and verify the next process cannot take over. Exercise loss of acquisition and finish acknowledgements and verify the marker is retained wherever work could remain. Point a second server's answer at the run and verify the UUID assertion stops it. Verify that `KILL QUERY` ends a long query on cancel.
3. Prove immediate history visibility before executing user SQL and after success while background merges are disabled. Saturate the background pool with another table's merges and verify the history success update still finishes. Verify that a table without the four settings is refused. Apply three migrations twice, verify that the second pass does nothing, alter one file and verify checksum failure, and prove that interruption leaves an unfinished migration. Show that only an unchanged repeat-safe file can replay and that other files remain blocked. Show that `repair` deletes exactly the trailing unsuccessful row and refuses two unsuccessful rows, a non-trailing one, and a held marker. Show that `status` reports `In progress` while a runner holds the marker.
4. Prove fresh keeps the database and its marker until completion. Exercise an unknown object, external dependency, a dependency cycle, a view chain, a dictionary over a table, and an injected mid-drop failure. Run the existing PostgreSQL suite alongside the ClickHouse scripts.

The integration gate must verify catalog serialization and metadata recovery on the pinned 26.8 patch. Verify those guarantees on one actual server. A distributed target needs a separately reviewed coordination mechanism. The required CI job runs the suite on the pinned 26.8 image.

## Decisions and open questions

Each question below has a decision. A decision changes only through an amendment of this note.

| Question | Decision | Why |
| --- | --- | --- |
| History engine: `ReplacingMergeTree` with `FINAL`, or `MergeTree` with an update? | `MergeTree`, one row per rank, completed by a synchronous mutation. | Flyway-compatible readers expect one row per version and the Flyway columns have no version column for replacement. `ReplacingMergeTree` deduplicates only at merge time, so `status` would need `FINAL`, and its answer would depend on merge timing. The table holds a few rows, so the mutation costs nothing. |
| Stalled success mutation: lightweight `UPDATE` (patch parts), or a table setting? | Keep `ALTER … UPDATE` and set `number_of_free_entries_in_pool_to_execute_mutation = 0` on the history table, validated on open. Lightweight `UPDATE` is not used. | The setting removes the one documented stall (§History table) and keeps the mutation path whose settle rules (`system.mutations`) this note relies on. Lightweight updates add patch parts that later merges materialize, and no read-after-write or settled-state guarantee is verified for them. This settles former open question 2. |
| Durability of the success update | `min_rows_to_fsync_after_merge = 1` plus the two insert fsync settings, all validated from `system.tables.engine_full`. | A mutated part is fsynced only when the merge thresholds say so, and they default to off. |
| Lock: lightweight lock row with a TTL, or a Keeper path? | A catalog marker table created with a plain `CREATE TABLE` (§Single-writer lock). No TTL and no Keeper. | A `MergeTree` row does not enforce uniqueness, so a lock row races. The Atomic catalog serializes `CREATE TABLE` by name, which gives a uniqueness check on one server. DDL is not transactional, so an expired lock that another runner takes over could run a migration on top of a half-applied one. The ChainArgos deployment has no Keeper. |
| Single node or `ON CLUSTER`? | Single node and one endpoint per run, enforced by the database engine check, the replicated-engine check, the `ON CLUSTER` rejection and the `serverUUID()` assertion on every marker access. | The marker, the history readback and `mutations_sync=1` are guarantees of one server. A distributed target needs its own reviewed coordination. |
| Mutations are asynchronous. How does a run wait? | `mutations_sync=1` pinned on every request, then `system.mutations` and `system.processes` decide whether a failed or uncertain wait has settled. User mutations (`ALTER … UPDATE`, `DELETE`, `MATERIALIZE`) are allowed and wait the same way. | A mutation can outlive its request. Pinning and the settle check keep the next statement from running over it. |
| Checksum | Unchanged: Flyway signed CRC-32 over the file with the same line-ending normalization. The `-- schemalane: repeat-safe` line is part of the file and so of the checksum. | One algorithm keeps the shared validation, drift and `validate` code. Adding or removing the declaration is a changed file. |
| Exit from a failed non-repeat-safe migration | `repair` under the marker deletes the one trailing unsuccessful row, plus a documented manual procedure. | Without it, a failed file has no way out: `up` and `fresh` refuse, and editing the file changes its checksum. |
| Partial apply | A confirmed `success = false` row precedes the first statement. A rerun is refused (exit code 4) unless the unchanged file declares `repeat-safe`. | Statements before the failure stay applied and ClickHouse cannot roll them back. Writing the row first means no statement runs without a record. |
| `status`, `validate` and `up --dry-run` | Read only. They take no marker and create no table, but read it to tell a running migration from a failed one. | A read has no write to protect. A preview can be stale, as in the PostgreSQL dry-run design. |
| `fresh` | Dedicated database, same marker, closed list of droppable object kinds, topological drop order from `system.tables`, preflight before the first drop. | An open-ended cleanup could drop objects that another system owns, and a wrong order fails halfway. |
| Cancel and timeout | `KILL QUERY` by query ID, then wait for `system.processes` to empty of this run. | An abandoned HTTP request keeps running. Same rule as plan 09 R43 and C3.27. |
| Flyway plugin compatibility | Not claimed. The spec says "Flyway column names". | Flyway's plugin has its own table layout and this backend has not been tested against it. |
| ClickHouse server line | The 26.8 LTS line only, checked on every command. The required CI job runs the pinned 26.8 image. | The plan chose 26.8 LTS. The deployed `selene` default (26.9.23.15, non-LTS) is a deployment defect for its owner to pin, recorded as a follow-up. |
| Test image | `clickhouse/clickhouse-server:26.8.58.3`, pinned by digest in C3.34. | Same patch as the measurements in the analytics plan. |

Open question for C3.34, with no default: verify on the pinned image that a `CREATE TABLE` race between two processes yields exactly one winner under the Atomic engine, that the marker's `COMMENT` reads back from `system.tables` immediately, and that `ALTER … DELETE` and `UPDATE` on the history table settle with the pool saturated. If any check fails, this note needs an amendment before the implementation merges. The C3.34 implementer resolves it and reports the result in the pull request.
