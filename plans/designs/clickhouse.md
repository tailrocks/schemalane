# ClickHouse migration backend

Schemalane supports versioned SQL migrations on a single ClickHouse 26.8 LTS server. The target is a provisioned Atomic database. The ChainArgos deployment runs without Keeper. The backend uses the existing migration identity, checksum, ordering and drift rules. PostgreSQL keeps its current execution, ownership, locking and repair behavior.

## URL and HTTP driver

Use `clickhouse+https://[user[:password]@]host[:port]/database` or `clickhouse+http://…`. The prefixes select the backend and transport. HTTPS verifies the host name and certificate against the operating system trust store. Plain HTTP serves loopback and isolated test deployments. Reject unsupported schemes, query parameters, fragments, and missing database names before connecting. Use the URL database as the default for user SQL. Exclude credentials from errors and progress output. Keep PostgreSQL URL parsing and TLS behavior in their existing path.

The ClickHouse core adapter uses an async Rust HTTP client over rustls. Send each statement in a separate POST to the selected server. Disable redirects and automatic write retries. Give each request a unique query ID tied to its run. Pin `wait_end_of_query=1`, `run_query_in_background=0`, and `async_insert=0` for writes. Keep history-table settings and accepted SQL from overriding synchronous execution.

A write acknowledgement requires a fully framed HTTP 200 response with the matching query ID and an empty body. A read requires the complete expected JSON envelope. Treat an exception as a failed response even with HTTP 200. ClickHouse may deliberately break framing to report a late exception. Preserve the catalog marker when a timeout, broken stream, or undecodable response leaves a write uncertain. [ClickHouse HTTP interface](https://clickhouse.com/docs/concepts/features/connect-to-clickhouse/protocols/http) · [ClickHouse 26.8 response writer](https://github.com/ClickHouse/ClickHouse/blob/26.8/src/Server/HTTP/WriteBufferFromHTTPServerResponse.cpp#L298-L402)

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
SETTINGS fsync_after_insert = 1, fsync_part_directory = 1;
~~~

Reuse Flyway's column names, signed CRC-32 and version ordering. The ClickHouse layout is a Schemalane-managed table. Reserve it for the migration writer. Readers may have SELECT. Validate its engine, columns and ordering on open. Refuse duplicate ranks or versioned entries. MergeTree's sort key does not enforce uniqueness, so rank allocation and every write are protected by the database lock. Keep one row for a version, including retries.

Insert `success = false` with a synchronous single-row INSERT and reread the exact row before running the first migration statement. On successful completion, update only `success` and `execution_time` at that rank with a local synchronous mutation (`mutations_sync=1`), then reread the row before reporting success. Read each transition with ordinary SELECT immediately after the corresponding write. Refuse to proceed when the row is absent, duplicated or changed. The server's history storage volume must meet the same persistence requirements as the migrated database. [MergeTree](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/mergetree) · [ClickHouse mutations](https://clickhouse.com/blog/handling-updates-and-deletes-in-clickhouse)

## Single-writer lock

One durable marker table protects the whole database, including runners with different history-table names. Acquire it with a single `CREATE TABLE <database>.__schemalane_lock (marker UInt8) ENGINE = Null COMMENT '<run-id>'` without `IF NOT EXISTS`. Proceed only after an unambiguous successful response and a catalog read confirming the run ID and table UUID. An existing marker means the database is busy. A catalog object with unexpected metadata is a reserved-name collision. Use one server endpoint for the entire run. Replicated databases, clusters, and endpoints that route across nodes are outside this backend's scope.

Hold the marker through history validation, all statements, any `fresh` cleanup, and the final history readback. Release with `DROP TABLE … SYNC` after checking the marker identity and settling all submitted writes. Preserve it on cancellation or ambiguous acknowledgement of a write. An interrupted acquisition also authorizes no migration SQL. Ownership persists until the owner releases the marker or an operator performs recovery. To remove a stale marker, an operator stops the owning runner and any retries, fences new launches, identifies the recorded run and drains its queries and outstanding mutations, reconciles the history and applied DDL, and drops that verified marker. The migration role and its reviewed SQL reserve the marker and history objects for Schemalane. The deployment excludes concurrent out-of-band DDL while the marker is held. [Atomic database engine](https://clickhouse.com/docs/reference/engines/database-engines/atomic) · [ClickHouse CREATE implementation](https://github.com/ClickHouse/ClickHouse/blob/master/src/Interpreters/InterpreterCreateQuery.cpp)

## Non-transactional execution and restart

A migration starts when its `success = false` row has been confirmed. A confirmed SQL error leaves the row in place and reports the failed statement. Statements from an earlier prefix may remain applied. Preserve the catalog marker on any failed or interrupted history mutation until the server confirms that the queued mutation has settled. With `mutations_sync=1`, the server queues the mutation before waiting, so a canceled or timed-out wait can leave the mutation running. A transport failure also retains the marker. Settled means that `system.mutations` has no row with `is_done = 0` for the history table and the run's query IDs are absent from `system.processes`. The history table is reserved and the marker serializes its writers, so any unfinished mutation there belongs to the marker holder. A row with a non-empty `latest_fail_reason` is stuck rather than settled: keep the marker and report the reason. The operator may `KILL MUTATION` it and then reconcile. Reconcile against the persisted history row once server-side writes have settled. [ClickHouse 26.8 mutation implementation](https://github.com/ClickHouse/ClickHouse/blob/26.8/src/Storages/StorageMergeTree.cpp#L1103-L1186)

An unsuccessful row blocks `up` and `fresh` with exit code 4. The optional first nonblank line `-- schemalane: repeat-safe` declares an audited versioned file safe to rerun from its start after any applied prefix. The marker is part of the checksum. An ordinary `up` may replay that one outstanding version at its original rank after acquiring the lock, matching script identity and checksum, and confirming there are no later rows. Any uncertain earlier run first requires stale-lock recovery. `validate` still reports the unfinished row. A changed checksum cannot authorize replay. Repeatable `R` files remain out of scope.

The deployment keeps schema statements synchronous and exclusive to the selected database. The initial backend supports ordinary local schema DDL needed for the analytics copy, including declared projections. Reject server/database changes, cluster DDL, session control, and statements that submit detached work or background mutations. Reserve the history finalization mutation for Schemalane's own requests. The role must have no DDL rights outside the selected database.

## Statement splitting

Split at semicolons outside ClickHouse quoting and comments. Track single quotes, double quotes, backticks, their documented escapes, ClickHouse heredocs, line comments, and nested block comments. Skip empty and comment-only spans and retain original statement ordinals and byte offsets. Reject unterminated tokens, client directives and inline data payloads such as `INSERT … FORMAT`. Validate the entire file lexically before its start row. Check command restrictions before dispatch. The ClickHouse server handles SQL grammar and execution errors. Use the ClickHouse lexer for dry-run spans and leave PostgreSQL's `pg_query` path as it is. [ClickHouse syntax](https://clickhouse.com/docs/reference/syntax)

## Commands and fresh

- `status` and `validate` read history without creating tables or acquiring the write marker. Missing history is empty. Existing validation exit codes apply. An unfinished ClickHouse row is unsuccessful history and displays a recovery diagnostic. Acquire the marker separately before running a write.
- `up` acquires the marker before history initialization and validation. It applies pending files in version order and skips already applied files on a second run. `up --dry-run` follows read-only validation and lexing, with no catalog writes.
- `fresh` requires the existing destructive confirmation and a dedicated target database. Acquire the same marker, preflight every migration and all target objects, and validate history before dropping objects. Permit plain and materialized views with explicit local target tables, dictionaries and non-replicated MergeTree-family tables. Refuse unsupported or external dependencies and an incomplete history before any destructive SQL. Drop views in dependency order, dictionaries, tables and finally history using fully qualified names and synchronous drops. Exclude the marker. Preserve the database, its identity, settings and grants. Recreate history and run the migrations under the same lock. If any operation fails after cleanup begins, keep the marker for inspection and an explicit fresh recovery. [ClickHouse DROP](https://clickhouse.com/docs/reference/statements/drop)
- PostgreSQL-only flags and commands, including Rust migrations, embedded migration crates, deferral, and automatic `repair`, fail before any ClickHouse write.

## Implementation and acceptance

Keep ClickHouse transport, history, scanner and lock in `crates/schemalane-core/src/clickhouse/`. Add a ClickHouse migrator facade over shared discovery, validation and reporting. Dispatch typed targets in `crates/schemalane-cli/src/dispatch.rs` before PostgreSQL connection or migration-crate delegation. The ClickHouse branch accepts a SQL directory. The existing PostgreSQL config, pool and public calls stay intact.

1. Prove parsing, flags, TLS, redaction, and exception handling first. Use simulated truncated or 200-with-error responses as negative controls.
2. Prove the lock on the pinned image (`clickhouse/clickhouse-server:26.8.58.3`, the release that the analytics plan measured; record its digest in the C3.34 pull request and bump the pin deliberately). Race independent processes for `up` and `fresh`, including different history names. Kill the holder after its first confirmed DDL statement, and verify the next process cannot take over. Exercise loss of acquisition and finish acknowledgements and verify the marker is retained wherever work could remain.
3. Prove immediate history visibility before executing user SQL and after success while background merges are disabled. Apply three migrations twice, verify that the second pass does nothing, alter one file and verify checksum failure, and prove that interruption leaves an unfinished migration. Show that only an unchanged repeat-safe file can replay and that other files remain blocked.
4. Prove fresh keeps the database and its marker until completion. Exercise an unknown object, external dependency, and an injected mid-drop failure. Run the existing PostgreSQL suite alongside the ClickHouse scripts.

The integration gate must verify catalog serialization and metadata recovery on the pinned 26.8 patch. Verify those guarantees on one actual server. A distributed target needs a separately reviewed coordination mechanism.

## Decisions and open questions

Each question below has a decision. A decision changes only through an amendment of this note.

| Question | Decision | Why |
| --- | --- | --- |
| History engine: `ReplacingMergeTree` with `FINAL`, or `MergeTree` with an update? | `MergeTree`, one row per rank, completed by a synchronous mutation. | Flyway-compatible readers expect one row per version and the Flyway columns have no version column for replacement. `ReplacingMergeTree` deduplicates only at merge time, so `status` would need `FINAL`, and its answer would depend on merge timing. The table holds a few rows, so the mutation costs nothing. |
| Lock: lightweight lock row with a TTL, or a Keeper path? | A catalog marker table created with a plain `CREATE TABLE` (§Single-writer lock). No TTL and no Keeper. | A `MergeTree` row does not enforce uniqueness, so a lock row races. The Atomic catalog serializes `CREATE TABLE` by name, which gives a uniqueness check on one server. DDL is not transactional, so an expired lock that another runner takes over could run a migration on top of a half-applied one. The ChainArgos deployment has no Keeper. |
| Single node or `ON CLUSTER`? | Single node and one endpoint per run. `ON CLUSTER`, replicated databases and routing endpoints are rejected before any write. | The marker, the history readback and `mutations_sync=1` are guarantees of one server. A distributed target needs its own reviewed coordination. |
| Mutations are asynchronous. How does a run wait? | `mutations_sync=1` on Schemalane's own history mutation, and `system.mutations` and `system.processes` to decide whether a failed or uncertain wait has settled. User SQL may not submit mutations. | A user mutation can outlive its statement and break the ordering of the next statement. The scanner can reject such statements before dispatch. |
| Checksum | Unchanged: Flyway signed CRC-32 over the file with the same line-ending normalization. The `-- schemalane: repeat-safe` line is part of the file and so of the checksum. | One algorithm keeps the shared validation, drift and `validate` code. Adding or removing the declaration is a changed file. |
| Partial apply | A confirmed `success = false` row precedes the first statement. A rerun is refused (exit code 4) unless the unchanged file declares `repeat-safe`. | Statements before the failure stay applied and ClickHouse cannot roll them back. Writing the row first means no statement runs without a record. |
| `status`, `validate` and `up --dry-run` | Read only. They take no marker and create no table. | A read has no write to protect. A preview can be stale, as in the PostgreSQL dry-run design. |
| `fresh` | Dedicated database, same marker, closed list of droppable object kinds, preflight before the first drop. | An open-ended cleanup could drop objects that another system owns. |
| Test image | `clickhouse/clickhouse-server:26.8.58.3`, pinned by digest in C3.34. | Same patch as the measurements in the analytics plan. |

Open questions for C3.34. Each has a default, so the work does not wait.

1. The selene host package default in `infrastructure` is newer than 26.8. If the deployed version stays above the pin, add a non-required CI job that runs the integration suite on it. Owner: the C3.34 implementer, who reports the result in the pull request. Default: required job on the 26.8 pin only.
2. ClickHouse has a lightweight `UPDATE` statement. Replace the history `ALTER ... UPDATE` only if a test on the pinned image shows the same read-after-write and settled-state guarantees. Default: keep `ALTER ... UPDATE`.
3. Verify on the pinned image that a `CREATE TABLE` race between two processes yields exactly one winner under the Atomic engine, and that `COMMENT` on the marker is readable from `system.tables` immediately. If either fails, this note needs an amendment before the implementation merges. No default.
