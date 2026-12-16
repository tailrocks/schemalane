# Changelog

All notable changes to Schemalane are documented here.

## [Unreleased]

### Added

- `schemalane migrate --clickhouse-server-uuid <uuid>` applies versioned SQL
  files to a single-server ClickHouse 26.8 database named by a
  `clickhouse+https://` `DATABASE_URL` with verified certificates on every
  target. Plaintext HTTP is rejected before connecting. `up`, `status`, `validate`, dry run, `repair` and `fresh`
  bind both sessions to the trusted server UUID, take a catalog marker table as
  the single-writer lock and keep a Flyway-compatible `flyway_schema_history`.
  Unsupported statement shapes are refused before the file is recorded as
  started, and `fresh` refuses them before it drops existing objects. An
  `ALTER TABLE` that would add a column default, alias, materialized, or
  ephemeral expression is refused before it runs. Plain-engine verification
  accepts the quoted engine name ClickHouse 26.8 returns, and system probes use
  the configured request timeout. Persisted-layout checks accept every supported
  ALTER setting, and rename and exchange accept the supported view and
  dictionary object kinds. An explicit `--migration-dir` is preserved, including
  `./migration`; only an omitted option falls back to `./migrations`. A
  `-- schemalane: repeat-safe` file can replay its failed rank once the history
  table comment proves the original file. `ClickHouseMigrator` and
  `ClickHouseStatus` expose the same operations from the library. See
  `plans/designs/clickhouse.md`.
- `--defer-constraints` defers primary keys, unique constraints, and unique
  indexes. Apply builds each key with `CREATE UNIQUE INDEX`, then promotes it
  with `ADD CONSTRAINT ... USING INDEX`. The flag is off unless requested.
  Two primary keys in one statement are not deferred, so PostgreSQL rejects the
  statement inside its migration. So are a key that repeats a column and a column
  `PRIMARY KEY` declared beside `NULL`. Keys that PostgreSQL could merge into one
  constraint (the same columns listed twice, or `LIKE ... INCLUDING INDEXES`)
  stay inline, and a key column is deferred only when its resolved type is one
  of the supported built-in types. A key is recorded before the foreign keys of
  its statement. The deferred set gains the kinds `PRIMARY_KEY`,
  `UNIQUE_CONSTRAINT`, `PK_COMMENT` and `UQ_COMMENT`. A Schemalane release
  that predates them fails on `deferred-status`, `apply-deferred` and
  `verify-deferred` once a sidecar holds such a row, so upgrade every tool that
  reads the sidecar before turning the flag on.

- `SchemalaneMigrator::up_with_hooks` with `MigrationHooks` (`before_migration`,
  and `before_commit` inside the migration transaction after the history row),
  a `CancelToken` that stops the run before every statement and cancels a
  running statement with `pg_cancel_backend` until it ends, and the migration
  session's `BackendInfo` pid. A hook error refuses the migration and rolls it
  back. The run needs a pool of at least two connections; a cancel that cannot
  be sent reaches `MigrationObserver::on_cancel_failed`. Cancelling a
  non-transactional `CREATE INDEX CONCURRENTLY` leaves an invalid index that
  needs a manual `DROP INDEX CONCURRENTLY` (see the design note).
  `MigrationStarted`, `MigrationFinished` and `MigrationFailed` carry
  `backend_pid`. `SchemalaneError` gains `HookRefused` and `Cancelled`. See
  `plans/designs/run-control.md`.
- `SchemalaneConfig::with_lock_wait_timeout` bounds how long a run waits for the
  migration advisory lock and for a history-table lock taken before a migration can
  commit. When the wait expires, `SchemalaneError::LockWaitTimeout` names the lock and
  the blocking backend; a transactional migration rolls back and leaves no history row.
  Before, the advisory-lock wait had no bound. A history write that follows committed
  work still never gives up.


- `--history-lock-timeout` and `SchemalaneConfig::with_history_lock_timeout`
  bound every lock request on the history table (`ACCESS SHARE`,
  `SHARE UPDATE EXCLUSIVE` or `ACCESS EXCLUSIVE`), except the history write
  after a migration's effects have committed. The library setter applies with or
  without delegated history ownership; the CLI flag requires
  `--allow-delegated-history-owner`, so it never applies to `--defer`
  commands, which refuse delegated ownership. Its value checks only the format when the
  arguments are parsed; PostgreSQL itself then rejects values it does not
  accept (for example, fractions before PostgreSQL 12), and that failure is
  reported as a configuration error. The shortest active bound applies. A
  value of `0` sets no additional bound.

#### Behaviour

- An open `SELECT` holds `ACCESS SHARE` and can delay the `ACCESS EXCLUSIVE`
  lock of delegated history ownership; without a timeout the wait has no bound. When the wait expires, the error names the backend pid that still holds
  the lock, or the prepared transaction gid when that transaction holds it. The
  error lists granted holders only; a queued waiter can be the root blocker and
  may not appear.
- A non-transactional SQL migration or a Rust migration records its history row
  after it ran. Schemalane takes and releases the lock before the migration, so a
  holder stops the run before any effect.
- The subsequent history write waits without a lock timeout after it starts a
  transaction and clears the applicable timeouts with `SET LOCAL`.
- After a SQL script commits possible database effects, the final history lock
  wait temporarily disables `lock_timeout` and restores it before the script
  continues. A script that starts with read-only autocommit statements counts
  them as a committed prefix, so its bound is not applied.

#### Recovery

- An expired wait leaves history unchanged, and later statements keep the
  previous `lock_timeout`.
- A failure in the history write supplies the expected row values. Recover only
  after revalidating the original trusted relation under lock. An unconfirmed
  COMMIT also requires checking the expected rank and row on a fresh trusted
  connection.
- If the executor leaves an open transaction or its final state cannot be
  determined, reconcile its effects and history before retrying.
- The new error variants (`HistoryLockTimeout`, `MigrationEffectsUnknown`,
  `AppliedNotRecorded`, `HistoryCommitUnknown`) are the ones to match on.

### Security

- Check the history table in every mode (#61). From the catalog, before any
  history lock is requested, Schemalane refuses an untrusted owner, a relation
  that is not a plain table, and write grants to other roles. Under the lock it
  also refuses user triggers, rules and row security. A runner that owns the
  history table reads it under `ACCESS SHARE` and writes it under
  `SHARE UPDATE EXCLUSIVE`, also when delegation is enabled.

### Breaking changes

- `--allow-delegated-history-owner` no longer accepts any owner. The history
  owner must be a superuser, or a role the runner can `SET ROLE` to (before
  PostgreSQL 16, is a member of). A history table owned by another
  non-superuser role, including a DBA or database-owner role the runner has no
  `SET` membership in, is refused: transfer it to a superuser, or grant `SET`
  membership, which also lets the runner alter and drop the table.
- Change the history owner outside a migration. If a migration transfers
  ownership away from the runner in the same transaction as the history
  write, the write is refused and that transaction rolls back.
- The history trust check follows role membership (#135). A history table is
  refused when another login role, other than the owner, a superuser, or a role that can
  assume the runner or a superuser, inherits or can `SET ROLE` to its owner or
  to a role with table privileges other than `SELECT`, such as
  `pg_write_all_data`. A history table owned by a group with other login
  members, which earlier releases accepted, is refused.

### Changed

- `--defer-constraints` does not change migration version ordering, transaction
  failure recording and repair, future-version rules, or advisory-lock defaults.
  Those remain as documented in the 0.4.0 and 0.3.1 release notes below.
- `up --defer` decides what to flush from the caller's transaction state and
  applies pending deferred work before row writes, function validation, role
  changes, and statements whose catalog effects cannot be established. A
  migration that starts with `LOCK` materializes pending work before its
  transaction opens.
- Deferred indexes and foreign keys whose migrations omit a name are recorded
  and created under the name PostgreSQL would assign, so later comments and
  in-place indexes see the same catalog as a plain migration. The recorded
  name is fixed when the statement is recorded, and a name in the stored
  statement has to be the name written in the migration. Explicit constraint
  names are reserved per table; generated names avoid every constraint name in
  the schema.
- History and deferred catalog SQL that Schemalane sends schema-qualifies its
  operators and functions.
- `up --defer` keeps pending indexes and foreign keys across `CREATE FUNCTION`
  and `CREATE PROCEDURE` in `sql` or `plpgsql` and across `CREATE VIEW` (#49).
  It flushes first only the pending objects such a statement names, and the
  primary and unique keys of tables a view or SQL body reads. `CREATE OR
  REPLACE` keeps pending work only for trigger functions and procedures. An
  `ALTER TABLE` that only adds foreign keys is recorded without flushing
  pending indexes it does not name, while its referenced pending keys always
  flush even if the new constraint falls back to inline execution. Definitions
  with doubled-quote or backslash input escapes flush pending work so quoted
  `%TYPE` and scalar or array `regclass` references resolve. Definitions with
  type casts flush all pending work because domain input and user-defined casts
  can execute code. A heap table with `text` or `timestamptz` columns keeps
  unrelated pending keys when its generated names do not change.

### Fixed

- A new history table and its success index are created in one transaction, and
  the table is validated under its write lock before that transaction commits. An
  untrusted new table, such as one an event trigger gave row-level security or
  moved away from its name, is rolled back before any migration runs. In 0.5.0
  the table and the index committed separately, so a run could stop in between.
  On such a half-created table `status`, `validate`, `plan_up`, `repair` and
  `fresh` refuse until the table owner runs `up`, and the error says so.
- A fired `CancelToken` now interrupts a run that waits for a history-table lock. The
  wait runs as 200 ms `lock_timeout` slices and the token is checked between them, so
  the run ends with `Cancelled` within about that time, without a second connection or
  `pg_cancel_backend`, and a transactional migration leaves no history row. Before, a
  run blocked on that lock ignored the token until the lock was granted.
- Review fixes for `up_with_hooks`:
  - Two runs on a pool of two connections can no longer deadlock: the run takes the
    migration session first and, if the cancel connection is not free within 100 ms,
    gives the session back and starts over instead of holding half of the pair.
  - A `before_commit` hook that handles its own SQL error and returns `Ok` left the
    transaction aborted, and the run reported the rolled-back migration as applied. The
    run now checks the transaction after the hook and refuses with `HookRefused`.
  - A transactional Rust migration that committed its own work and returned `Ok` after
    the token fired was classified as rolled back, so no failed history row was written
    and a retry repeated its work. The run now asks the server first, like the error path.
  - A token fired in `on_migration_start` no longer lets a Rust executor run, and a token
    fired in `on_sql_statement_start` no longer lets that statement be sent; the started
    statement event is closed with a failed event.
  - The history lock check that precedes a non-transactional SQL or Rust migration now also
    runs when `lock_wait_timeout` is set or a cancel token can fire, not only for the
    delegated-owner `history_lock_timeout`, so an already blocked history write stops the
    run before the migration's effects.

- Accept a table or column `SELECT` grant on migration history for another
  role, including `PUBLIC` and a grant created by default privileges.
  Schemalane rejects `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `REFERENCES`,
  `TRIGGER`, `MAINTAIN`, and a grant option on any privilege. Schema `CREATE`
  checks are the same as in 0.5.0. This relaxes the 0.5.0 rule that revoked
  table and column grants from roles other than the history owner and runner.
- Reject a Rust migration whose transaction aborted. Schemalane checks the
  transaction before `COMMIT`. A migration that caught a SQL error and returned
  success now fails, and no success history row is written.

## [0.5.0] - 2026-12-02

### Security

- Validate the ownership, grants, and canonical structure of migration history
  before reading or writing it. Hold a PostgreSQL relation lock through
  validation and use. Delegated history ownership now requires explicit opt-in
  and a schema with restricted `CREATE` grants (#62).
- A migration role with `CREATE` on the target schema can shadow functions
  resolved through that schema in migration SQL. Restrict `CREATE` grants on
  schemas used by migrations.

### Breaking changes

- The history schema must be owned by the effective role, a superuser, or the
  database owner, including through `pg_database_owner`. Every mode checks the
  canonical history table structure. `fresh` checks the existing schema and
  history before dropping the schema. Ordinary migrations with runner-owned
  history support schema `CREATE` grants, including the `PUBLIC` grant on
  `public` in PostgreSQL 14 and earlier and on upgraded databases. Initialize
  runner-owned history with `up` before using `fresh` on those schemas.
- All history reads and writes, including `status`, `info`, and `validate`, check
  the history table against the effective PostgreSQL role. Inherited ownership
  alone no longer qualifies. Existing 0.4.0 connections can `SET ROLE` to the
  history owner on every connection and keep their history rows. Deferred
  commands require that ownership. When a connection URL sets this role,
  `installed_by` defaults to the history owner.
- For ordinary migrations, opt in to delegated history ownership with
  `--allow-delegated-history-owner` or
  `SchemalaneConfig::with_allow_delegated_history_owner(true)`. Revoke schema
  `CREATE` from `PUBLIC` and from roles other than the schema owner and runner,
  including inherited grants. Delegated reads and writes need an `ACCESS
  EXCLUSIVE` lock. A runner with `SELECT` can add `MAINTAIN` on PostgreSQL 17
  and newer. PostgreSQL 16 and earlier require `UPDATE`, `DELETE`, or `TRUNCATE`
  for the lock, so `SELECT` alone cannot support delegated reads. For all history
  modes, revoke table and column grants to roles other than the history owner
  and runner.
- Deferred operations also validate the canonical sidecar structure and its
  identity sequence. On PostgreSQL 14, `up --defer` in `public` requires
  revoking `CREATE` on `public` from `PUBLIC`. Pending SQL migrations that
  import a transaction snapshot with `SET TRANSACTION SNAPSHOT` now fail
  validation.
- Rust callers constructing `SchemalaneConfig` with struct literals must supply
  `allow_delegated_history_owner`. The constructor defaults to `false`.

### Fixed

- Startup no longer requires `CREATE` for an existing target schema,
  history table, or success index. It checks the catalogs first and creates
  missing objects only, matching Flyway's schema existence check. The runner
  still needs the privileges for any objects it creates, its history operations,
  and the SQL in pending migrations (#60).
- Print a migration execution error once on stderr while retaining its causes
  and exit code.

### Upgrade from 0.4.0

- Schemalane 0.4.0 remains available. A Cargo requirement of `^0.4` does not
  select 0.5.0. Change the requirement to `0.5` and run `cargo update` to opt in.
- Existing canonical 0.4.0 migration history can be reused in place. The
  upgrade tests cover PostgreSQL 14, 15, 16, 17, 18, and 19, using a 0.4.0
  history fixture with an applied migration and the release's success index.
  They verify that the migration stays applied and the index is preserved (#65).
- Review the ownership and privilege changes above before upgrading. For a
  separate login, configure `SET ROLE` to the history owner on every connection
  or follow the [delegated ownership setup](README.md#upgrading-from-040-to-050)
  for ordinary migrations. Startup can reuse an existing schema, history table,
  and success index without `CREATE` privileges.

### Tests

- Add generated migration sets on PostgreSQL 18 and 19 to check Flyway-compatible
  migration behavior, including no-op reruns, rejection of checksum drift and
  missing older migrations, and application of a newer local migration (#63).
- Pull PostgreSQL images for integration tests through a public registry mirror
  (#64), with Docker Hub as a fallback if the mirror pull fails.

## [0.4.0] - 2026-12-01

### Added

- `migrate repair` deletes failed history rows. `SchemalaneMigrator::repair`
  returns a `RepairReport` whose `failed_rows_removed` entries are
  `RemovedFailedMigration` values (`installed_rank` and `script`). Repair
  leaves application objects in place and does not realign checksums.
- `StatusSummary.future`, `RunReport.future`, and `UpPlan.future` list
  successful applied migrations newer than the local set.

### Changed

- Out-of-order migrations are refused by default, matching Flyway
  `outOfOrder=false`. A local version below the highest successfully applied
  version is ignored. `validate`, `up`, and `up --dry-run` fail with exit code 2
  and do not apply it. There is no switch that applies that version.
- A rolled-back transactional migration, including a lock timeout, no longer
  writes a failed history row. The next `up` retries it. A non-transactional
  failure still records `success = false`. `migrate repair` deletes failed
  history rows, leaves application objects in place, and does not realign
  checksums. A failed row already stored in history still blocks until repair
  removes it.
- A successful versioned migration newer than every local migration is future.
  `validate` and `migrate` allow it, and warn, only when nothing local is pending.
  `BASELINE`, `SCHEMA`, and `DELETED` rows are never future. Versions at or below
  a baseline are not applied. A pending migration alongside a future row fails
  with exit code 2. A failed future row still fails with exit code 4.

### Fixed

- Deferred secondary indexes and foreign keys stay deferred across `CREATE TYPE
  ... AS ENUM` (#52).

### Upgrade

- A database that already applied `V3` refuses a late `V2`. Renumber the file so
  its version is higher than every version already applied.
- Upgrading from before 0.3.1 crosses the advisory-lock key change. Old and new
  runners do not exclude each other. See the 0.3.1 notes.

## [0.3.1] - 2026-11-29

### Added

- Deferred secondary index and foreign-key creation for bulk loads, with CLI
  and library operations to apply, inspect, and verify the deferred set. Unique
  indexes can be deferred explicitly.

### Fixed

- Deferred indexes and foreign keys whose migrations omit a name are recorded
  and created under the name PostgreSQL would assign, so later comments and
  in-place indexes see the same catalog as a plain migration.

### Changed

- Advisory-lock defaults are now derived from `(schema, history table)` instead of the
  legacy fixed key `7333654209921337`. This removes guaranteed global contention
  between different migration targets in one database; because the target suffix is a
  32-bit CRC, distinct targets can still collide. During a mixed-version rollout, old
  and new runners targeting the same schema do **not** exclude each other because they
  acquire different keys. Keep runners single-version during rollout, or pass
  `--advisory-lock-id 7333654209921337` to new runners until every runner is upgraded.
