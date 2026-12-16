# Schemalane

PostgreSQL-first, forward-only migrations with SQL as default and optional Rust migrations.

## Repository map

| Path | What lives here |
|---|---|
| [`crates/`](crates/) | Rust workspace members |
| [`crates/pg_query_fmt/`](crates/pg_query_fmt/) | PostgreSQL SQL formatter powered by pg_query |
| [`crates/schemalane-cli/`](crates/schemalane-cli/) | CLI for Schemalane PostgreSQL-first, forward-only migrations |
| [`crates/schemalane-core/`](crates/schemalane-core/) | Core migration engine for Schemalane PostgreSQL-first, forward-only migrations |
| [`crates/schemalane-embed-tests/`](crates/schemalane-embed-tests/) | This fixture tests sanitized-name collisions and uppercase `.RS`. |
| [`crates/schemalane-macros/`](crates/schemalane-macros/) | Procedural macros for Schemalane migration embedding |
| [`crates/schemalane-version/`](crates/schemalane-version/) | Flyway-compatible version and migration filename parsing for Schemalane |
| [`docs/`](docs/) | Research and supporting documentation |
| [`plans/`](plans/) | Completed direction-spike decision records |
| [`scripts/`](scripts/) | Repository verification scripts |

Repository layout:

- Cargo workspace root
- workspace members live under `crates/`
- library crate: `schemalane-core`
- CLI crate: `schemalane-cli`
- proc-macro crate: `schemalane-macros`

## Commands

Schemalane CLI supports:

- `schemalane init`
- `schemalane migrate up`
- `schemalane migrate status`
- `schemalane migrate info` (alias for `status`)
- `schemalane migrate validate`
- `schemalane migrate fresh`
- `schemalane migrate repair`
- `schemalane migrate apply-deferred`
- `schemalane migrate deferred-status`
- `schemalane migrate verify-deferred`

Schemalane checks the history relation before reading or writing it, including
in `status`, `info`, and `validate`. Use an ordinary table without inheritance,
partitions, triggers, rules, or enabled row-level security. The schema owner
must be the effective PostgreSQL role (`current_user`), a superuser, or the
database owner, including through `pg_database_owner`. Every history table
must have Schemalane's canonical columns, default, constraints, and indexes.
Another role, including `PUBLIC`, may have table or column `SELECT` on the
history table. Schemalane rejects `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`,
`REFERENCES`, `TRIGGER`, `MAINTAIN`, and a grant option on any privilege.

When the effective role owns the canonical history table, ordinary migrations
allow other roles to have `CREATE` on the schema. This includes the `PUBLIC`
grant on `public` in PostgreSQL 14 and earlier and on upgraded databases.
Schemalane resolves its bookkeeping against PostgreSQL's catalogs. `fresh`
checks the existing schema and history before dropping the schema. If other
roles have `CREATE`, initialize runner-owned history with `up` before using
`fresh`.

**Warning:** Schemalane prepends the target schema to the session `search_path`
for user migration SQL and keeps the connection's original entries after it.
Ordinary migrations check none of those retained schemas. With runner-owned
history they also accept other roles that have `CREATE` on the target schema.
PostgreSQL resolves unqualified names across every schema on the path.
Functions, procedures, aggregates, and operators resolve by argument types, so
a later schema can supply an overload that matches better than an earlier one.
With `search_path = target, public`, an existing `target.f(bigint)` does not
stop `public.f(integer)` from handling `f(1)`. These kinds resolve by name, and
the first schema that has the name wins: relations (tables, views, materialized
views, sequences, indexes, foreign tables), types, collations, conversions,
operator classes, operator families, statistics objects, and text search
configurations, dictionaries, parsers, and templates. Casts have no schema, but
they run functions and use types that do. A role that can create any of these
objects in a schema on the path can make migration SQL run its code with the
migration role's privileges.

Every schema on the migration `search_path`, including the target schema, must
meet all of these requirements:

1. It has an owner you trust.
2. No role you do not trust has `CREATE` on it, including `PUBLIC` where that
   grant exists. Revoking `CREATE` stops new objects only, and the schema owner
   can grant it again.
3. You have audited its existing objects of every kind listed above and dropped
   or recreated each one you do not trust. Audit dependencies of every object
   the migrations use, including dependencies outside the search path, and trust
   their owners and every role that can replace them.
4. No untrusted role has effective `TRIGGER`, `REFERENCES`, or `MAINTAIN`
   privilege on any table or view the migrations affect, even if it has no
   trigger or foreign key now. Check table-level and column-level grants,
   including grants through `PUBLIC` and role membership. Only trusted roles can
   create or change triggers and foreign keys on those tables and views. Audit
   each existing trigger and foreign key and their dependencies, including
   dependencies outside the search path; trust their owners and every role that
   can replace them. Each privilege matters for a different reason:
   - `TRIGGER` lets a role create a trigger whose function runs when the
     migration writes to the table.
   - `REFERENCES` lets a role create a foreign key to the table, so the
     migration's `DELETE`, `UPDATE`, or `TRUNCATE` on that table can fail with a
     foreign key violation or fire the foreign key's referential actions on the
     grantee's rows. Default expressions in those actions run as the grantee.
   - `MAINTAIN` (PostgreSQL 17 and later) lets a role run `VACUUM`,
     `ANALYZE`, `CLUSTER`, `REINDEX`, `REFRESH MATERIALIZED VIEW`, and
     `LOCK TABLE`, which can run index expressions and block the migration.
   - `SELECT`, `INSERT`, `UPDATE`, `DELETE`, and `TRUNCATE` read or change
     the data of the table and do not run a function chosen by the grantee as
     the migration role. Revoke them from untrusted roles to protect the data,
     not to protect the migration.

Inspect the migration connection's configured path with `SHOW search_path` and
remove unresolved and untrusted entries from that setting before running
migrations where possible. Separately inspect the resolved path as the
effective migration role with `SELECT pg_catalog.current_schemas(true)`.
Schema-qualify every function in audit SQL. An unqualified name resolves
through the search path under audit, so a function planted in an earlier schema
can forge the result. Run `current_schemas` first and unchanged, because
`SET LOCAL search_path` would replace the path it reports. Run every other
audit query in a transaction that starts with `SET LOCAL search_path =
pg_catalog`, and still qualify its functions with `pg_catalog`. Account for
that role's `$user` schema and its `USAGE` privilege: a configured entry absent
from the resolved path may name a schema that does not exist or that the role
cannot use. Neither case makes the entry harmless; it may become visible if the
schema is created or effective roles or `USAGE` privileges change.

If a configured entry for a missing schema must remain, ensure no untrusted
role has effective `CREATE` privilege on the database to create that schema.
For a retained entry that is hidden by missing `USAGE`, ensure only trusted
roles can grant `USAGE` or change the effective role so the entry becomes
visible.
In either case, trust every role that can create or expose the schema, and
ensure the schema, its objects, and their dependencies remain trusted throughout
the migration run.

For references that remain, schema-qualify a name only when you trust the
referenced schema, its existing objects, and their owners. Qualification does
not make an untrusted schema safe, and it does not cover triggers or other
dependencies.

Deferred execution checks each recorded search-path schema
separately. Schemalane trusts the database owner as a target schema owner,
including through `pg_database_owner`. Run migrations only in databases whose
owner you trust. That owner can create objects in schemas it owns, and
unqualified migration SQL can resolve and execute them.

### Upgrading from 0.5.0 to 0.5.1

Cargo requirements such as `0.5` and `^0.5.0` select 0.5.1. To stay on 0.5.0,
use `=0.5.0`. Three behaviours differ:

- Another role, including `PUBLIC`, may now hold table or column `SELECT` on the
  history table. 0.5.0 rejected that grant. Such readers can hold `ACCESS SHARE`
  and delay a delegated-owner migration without a bound, so set
  `--history-lock-timeout` there. The flag requires
  `--allow-delegated-history-owner`.
- `up --defer` flushes pending deferred work earlier, before row writes,
  function validation, role changes, and statements it cannot classify, and it
  fixes generated index and key names when it records them.
- The row of a non-transactional or Rust migration, written after it ran,
  waits for the history lock without a timeout once transaction setup succeeds.
  If the write fails, the error supplies the expected row values. Revalidate
  the original history table before recording a missing row. If COMMIT is
  unconfirmed, verify whether the row was recorded on a fresh trusted connection.

### Upgrading from 0.4.0 to 0.5.0

Schemalane 0.4.0 remains available. Cargo requirements such as `^0.4` do not
select 0.5.0. To stay on exactly 0.4.0, use `=0.4.0`. To upgrade, change your
Schemalane dependency requirements to `0.5` and run `cargo update`.

Schemalane 0.5.0 can reuse canonical 0.4.0 migration history in place. Upgrade
tests cover PostgreSQL 14 through 19 with a 0.4.0 history fixture and check that
the applied migration and its success index are preserved.

Startup needs no `CREATE` privilege for a schema, history table, and success
index that already exist. Creating any missing object still requires the
appropriate privilege. The runner also needs privileges for its history
operations and for any pending migration SQL.

Run as the history table owner. If your 0.4.0 deployment uses a separate login,
grant it permission to `SET ROLE` to the history owner and select that role on
every connection before running Schemalane. For the CLI, a connection URL can
set `options=-c%20role%3Dhistory_owner`, substituting your role name. This works
with a `NOINHERIT` login and keeps existing history rows. Deferred commands
require the effective role to own the history table.

For ordinary migrations, opt in to delegated history ownership with
`schemalane migrate --allow-delegated-history-owner up` or
`SchemalaneConfig::with_allow_delegated_history_owner(true)`. The delegated owner
must be a superuser, or a role the runner can `SET ROLE` to (before PostgreSQL
16, is a member of). Any other owner is refused. In every mode, a login role
other than the runner and the owner must not reach the owner, or a role with history
table privileges other than `SELECT` such as `pg_write_all_data`, through role
membership. Roles that can assume the runner or a superuser are trusted like
them. A history table owned by a group whose other members can log in is
refused. For an append-only history, let a
superuser own the table, in a schema the runner does not own, and give the runner
only the grants below: it needs no membership in the owner role, so it cannot
alter or drop the table. Change the owner of the history table outside a
migration, never from migration SQL or a Rust migration. With delegated
history, revoke `CREATE` from `PUBLIC` and from every role other than the schema
owner and the effective role, including grants inherited through membership.
Grant the runner `USAGE` on the schema and `SELECT` on the history table, plus
`INSERT` to migrate or `DELETE` to repair. A delegated role with `SELECT` can add
`MAINTAIN` on PostgreSQL 17 and newer to hold the `ACCESS EXCLUSIVE` lock through
validation and use. On
PostgreSQL 16 and earlier, PostgreSQL accepts `UPDATE`, `DELETE`, or `TRUNCATE`
for that lock, so a role with only read privileges cannot read delegated
history through Schemalane on those versions. `ACCESS EXCLUSIVE` conflicts
with `ACCESS SHARE`. An open `SELECT` on the history table holds the migration
until that reader finishes. Set `--history-lock-timeout 5s` or
`SchemalaneConfig::with_history_lock_timeout(Some("5s".to_owned()))` to bound
the wait. Schemalane reports the backend pid that still holds the lock, or the
prepared transaction gid, and does not record a history row. The bound applies
to waits for locks on the history relation and to nothing else, except the history
write after a migration's effects have committed. A non-transactional SQL migration or a
Rust migration records its row after it ran, so the bound stops it before it runs. The history
write waits without a lock timeout after it starts its own transaction and
clears the applicable timeouts. Existing timeouts can still interrupt that
setup. If a history write fails, stop other migration runners. On a fresh
trusted connection, identify and lock the original history table. Verify
its identity, owner, schema binding, and canonical structure before using
the expected row values from the error. If COMMIT is unconfirmed, record
the expected row only after verifying that its rank, its version, and every
later rank are absent. If the executor left a transaction open or its final
state could not be determined, reconcile the migration's effects and history
before rerunning it or inserting a row.

`SchemalaneConfig::with_lock_wait_timeout(Some(duration))` bounds waits for the
migration advisory lock and for history-table locks needed before a migration can
commit, including the history lock needed to load history and the write lock for
a transactional migration. Its default is `None`, which adds no bound; a zero
duration expires immediately after an initial advisory-lock attempt. Expiry
returns `SchemalaneError::LockWaitTimeout`, naming the lock and the blocking
backend (or prepared transaction gid when available). A timeout while a
transactional migration is still pending rolls back its SQL and history row. For
a non-transactional migration, Schemalane checks the history write lock before
running the file, so a blocked lock prevents its effects; once execution has
committed effects, writing its history row waits without this bound.

On history-table waits, this duration works alongside
`with_history_lock_timeout` and the PostgreSQL session or script `lock_timeout`;
for waits that can still give up, the shortest active bound applies. If a SQL
script has already committed possible database effects, including a prefix of
read-only autocommit statements, its final history write temporarily sets
`lock_timeout` to 0. Neither `with_lock_wait_timeout` nor the history
timeout bounds that final lock wait, so the migration runner can wait
indefinitely for the history lock; operators should account for that when
handling scripts with a committed prefix. The history timeout bounds the waits for
locks on the history relation, except the history write after a migration's effects have
committed, which is unbounded.
`with_lock_wait_timeout` is a core configuration API and has no CLI flag. The
CLI exposes `--history-lock-timeout` (which requires
`--allow-delegated-history-owner`) for the history bound; its value
uses PostgreSQL duration syntax: a number with an optional unit (`us`, `ms`,
`s`, `min`, `h`, or `d`). A bare number means milliseconds, and `0` means no
timeout. For example, `--history-lock-timeout 5s`. In
`up_with_hooks`, a fired `CancelToken` is checked during advisory and bounded
history-lock waits; cancellation ends a watched history wait in lock-timeout
slices and returns `Cancelled` rather than waiting for the configured deadline.

When a SQL script commits possible database effects before its final
transaction, the last transaction temporarily disables `lock_timeout` while
taking the history lock. This occurs when the script has committed a prefix
that may have persisted effects, including read-only autocommit statements;
neither `with_lock_wait_timeout` nor `with_history_lock_timeout` bounds this
final wait. Operators should expect it can wait indefinitely for the history
lock. Later statements keep the script's timeout, and other timeout settings
still apply.

See the [0.5.0 release notes](CHANGELOG.md#050---2026-12-02) for the complete
list of breaking changes.

### Run control for embedding callers

`SchemalaneMigrator::up_with_hooks` runs `up` with caller hooks and a `CancelToken`.
`MigrationHooks::before_migration` runs on the migration session before each pending
migration; `before_commit` runs inside a transactional SQL migration after its history
row, immediately before `COMMIT`, so a caller can prove it still holds a lease in the same
transaction. An error from either hook refuses the migration, rolls it back (history row
included) and returns `SchemalaneError::HookRefused`. Set `MigrationHooks::guards_commit`
to make the run refuse files with no single commit point instead of running them unguarded.
The hooks and the migration events carry the migration session's backend pid. The token is
checked before every statement; a running statement is cancelled with `pg_cancel_backend`,
repeated until it ends, from a second pool connection that the run reserves, so the pool
needs at least two connections (a smaller pool is refused). A refused `guards_commit` hook
stops the run before anything applies. See
[run control](plans/designs/run-control.md).

### Deferred objects

For bulk loads, `schemalane migrate up --defer` postpones eligible secondary indexes and
foreign keys until after data is loaded. Run `schemalane migrate apply-deferred`,
then `schemalane migrate verify-deferred` to check the resulting objects. Use
`deferred-status` to inspect progress. `fresh --defer` offers the same workflow
when recreating a schema. Unique indexes are deferred only with
`--defer-unique-indexes`; doing so postpones uniqueness enforcement during the load.
`--defer-constraints` also postpones primary keys and unique constraints, and unique
indexes with them. Apply builds each deferred key as a unique index, then adds the
constraint with `USING INDEX`. Without these flags, primary keys and unique
constraints run in migration order.
Eligible indexes use plain columns on ordinary tables with default btree operator
classes. All key and included columns must be non-generated `smallint`, `integer`,
`bigint`, `boolean`, `uuid`, or `bytea`. Indexes outside these rules run in migration
order. See [deferred objects](SCHEMALANE_SPEC.md#24-deferred-objects) for details.
Concurrent application requires PostgreSQL 12 or newer and at least two pool
connections. Schemalane records the creating backend's index identity before the
build finishes and checks it before marking the entry applied. An interrupted index
build whose identity could not be captured requires manual inspection before
retrying. A deferred key is recovered by its recorded name instead.
To bound
PostgreSQL lock waits while building objects, set an appropriate timeout for your
workload, for example `schemalane migrate apply-deferred --set lock_timeout=5s`.
The library equivalent is `ApplyDeferredOptions::new().with_session_setting("lock_timeout", "5s")`.
Choose a timeout that allows for expected database activity and retry if it expires.
This setting does not bound connection acquisition or checks performed before the
setting is applied.
Concurrent application checks every pending target first and rejects partitioned
parents or missing tables before starting any index build.
Applying deferred work also checks migration history for failures and drift before
executing the deferred set. Schemalane detects sidecar name collisions and rejects
changed deferred statements or replaced staged foreign keys on retry.
Deferred commands require a trusted schema and metadata tables owned by the
migration role. The specification describes the ownership and grant requirements.
Deferred statements retain their original search path and common PostgreSQL
parsing settings, including `DateStyle`. See the specification for the settings
captured and the limits on session-dependent functions.
See the [specification](SCHEMALANE_SPEC.md) for options and lifecycle details.

## Testing

Fast unit tests (no Docker):

```sh
mise run test
```

Full suite including PostgreSQL integration tests (requires a running Docker daemon;
testcontainers starts a disposable Postgres per test):

```sh
mise run test-integration
```

The trybuild compile-fail test of `schemalane-macros` spawns its own cargo, so it is `#[ignore]`d in
the default run and has its own task:

```sh
mise run test-trybuild
```

## Local CLI Testing

Install `schemalane` locally and test it as a standalone command:

```sh
# from workspace root
cargo install --path crates/schemalane-cli --force

# confirm binary is available
schemalane --help
```

Validate the full flow:

```sh
# scaffold migration crate
schemalane init --path ./migration

# The generated Cargo.toml fetches Schemalane directly from GitHub.
# For local development, use its commented path-dependency alternatives.

# run migration binary directly
DATABASE_URL="$DATABASE_URL" cargo run --manifest-path ./migration/Cargo.toml -- up

# inspect status
DATABASE_URL="$DATABASE_URL" cargo run --manifest-path ./migration/Cargo.toml -- status

# run through installed schemalane CLI (defaults to ./migration + implicit `up`)
DATABASE_URL="$DATABASE_URL" schemalane migrate
```

## Bootstrap A Migration Crate

Generate a migration crate:

```sh
cargo run -p schemalane-cli -- init --path ./migration
```

This creates:

- `migration/Cargo.toml`
- `migration/src/main.rs`
- `migration/src/lib.rs`
- `migration/migrations/V1__create_cake_table.sql`
- `migration/migrations/V2__seed_cake_table.rs`

Run it from your parent project:

```sh
DATABASE_URL="$DATABASE_URL" cargo run --manifest-path ./migration/Cargo.toml -- up
```

## Direct CLI Usage

```sh
DATABASE_URL="$DATABASE_URL" cargo run -p schemalane-cli -- migrate up
```

Use a migration crate path:

```sh
cargo run -p schemalane-cli -- migrate -d ./migration up
```

```sh
DATABASE_URL="$DATABASE_URL" cargo run -p schemalane-cli -- migrate status
```

Validate local migrations against database history without applying anything:

```sh
DATABASE_URL="$DATABASE_URL" cargo run -p schemalane-cli -- migrate validate
```

`validate` rejects failed history with exit code 4 and a missing older migration
or checksum mismatch with exit code 3. A successful versioned migration newer than
every local migration is future. `validate` and `migrate` allow it, and warn, only
when nothing local is pending. `BASELINE`, `SCHEMA`, and `DELETED` rows are never
future. A baseline version covers local versions at or below it, so those files are
not applied. If any applied row is future, a pending local migration fails
`validate`, `up`, and `up --dry-run` with exit code 2 (`resolved migration not applied`),
including `up --defer`. `RunReport.future` and the dry-run plan list those future
scripts. Pending migrations are otherwise valid unless `--fail-on-pending` is set.
A local version below the highest successfully applied version is `Ignored`.
`validate`, `up`, and `up --dry-run` fail with exit code 2
(`resolved migration not applied`) and do not apply it. This matches Flyway's
default `outOfOrder=false`. Schemalane has no switch that applies that version.

Schemalane intentionally records no failed history row when a transactional
migration rolls back, including a lock timeout. It leaves the migration pending,
so the next `up` retries it. Flyway also rolls back failed migrations when the
database supports it. If Flyway cannot roll back a failed migration cleanly,
such as when DDL commits implicitly, it marks that migration as failed.
[Flyway documents this database-dependent behavior](https://documentation.red-gate.com/fd/schema-model-273973399.html).
On PostgreSQL, the [pinned Flyway comparison](crates/schemalane-core/tests/flyway_comparison.rs)
(`failed_out_of_order_and_baseline`, through `compare_failed`) also finds no
failed row for a failed transactional SQL migration. The
[SQL rollback regression test](crates/schemalane-core/tests/postgres_integration.rs)
(`sql_migration_failure_rolls_back_without_failed_row`) checks that the failed
attempt leaves no history row and the next `up` applies the migration.

A non-transactional failure records `success = false` and blocks until
`migrate repair` deletes that row. Repair does not drop objects created before
the failure, does not renumber history, and does not realign checksums or mark
missing migrations deleted. A failed row already present from an older run
still blocks `up` until repair removes it.

`--format table|json` controls output; JSON wraps the status report with
`"validation": { "valid": ... }`.

These cases differ from Flyway OSS 13.13.0:

- `validate` exits 0 while a resolved migration is still pending. Flyway exits 1
  with `Detected resolved migration not applied to database`. Pending migrations
  are otherwise valid unless `--fail-on-pending` is set, so a check before `up`
  stays successful.
- Schemalane has no `baseline` command. It accepts a `BASELINE` history row that
  is already present: versions at or below that version are not applied, and the
  row is not drift. Writing the marker is a separate operation. A database
  baselined by Flyway therefore has one extra history row, and `installed_rank`
  of the later rows is one higher.
- A repeatable filename (`R__…`) is rejected. Flyway applies it and, when the
  checksum changes, appends another successful history row with no version.
  Schemalane's history is forward-only and versioned, so a script that runs
  again has no place in it.
- `CREATE INDEX CONCURRENTLY` runs outside a transaction, and the migration
  holds one session advisory lock. Flyway's default
  `postgresql.transactional.lock=true` holds a transactional lock that cancels
  that statement. History and the index agree when Flyway runs with that lock
  turned off. Matching the default lock would reject a statement this execution
  model accepts.

A failed history row whose version is newer than the local set still fails here
with exit code 4. Flyway OSS 13.13.0 exits 0 and warns for that row: its default
future ignore pattern treats the row as outside the local set. Schemalane keeps
that failed row, so ignoring it would continue past a migration that did not
succeed. A rolled-back transactional migration leaves no such row.

Preview the exact pending `up` plan without applying it:

```sh
DATABASE_URL="$DATABASE_URL" cargo run -p schemalane-cli -- migrate up --dry-run
```

Dry-run performs the same discovery, history, drift, SQL parsing, and transaction-mode
gates as `up`, then prints pending SQL and transaction modes. Rust source is not
previewable. `--format json` emits the structured plan. Dry-run does not acquire the
advisory lock, so its result can become stale if another runner migrates concurrently.

```sh
DATABASE_URL="$DATABASE_URL" cargo run -p schemalane-cli -- migrate fresh --confirm yes
```

## PostgreSQL TLS

Schemalane reads `sslmode` from the PostgreSQL URL:

- `sslmode=disable` uses plaintext.
- `sslmode=prefer` uses TLS when the server offers it, otherwise falls back to plaintext.
- `sslmode=require` requires TLS.

TLS server certificates are verified against the operating system trust store for both
`prefer` and `require`; a server offering TLS with an untrusted certificate is rejected.
Current URL parsing does not support `verify-ca` or `verify-full`. Custom CA files and
client certificates are also not supported yet. Channel binding accepts
`channel_binding=disable|prefer|require`; the rustls connector supplies the
`tls-server-end-point` binding when TLS is active and the certificate supports it.

## Notes

- SQL files: `V<version>__<description>.sql`
- Rust files: `V<version>__<description>.rs`
- Version and description parsing follows Flyway's default versioned migration
  filename approach: underscores in versions are normalized to dots, and the
  raw description is everything after the first `__` separator. As in Flyway,
  the separator and description may be omitted when the description is empty.
- SQL runs in a transaction by default. A rolled-back migration is retried on the next `up`.
- Rust migration transaction mode is controlled by executor registration.
- `src/lib.rs` uses `embed_migrations!("./migrations")` to auto-register Rust migration files by script name.
- generated `src/main.rs` is minimal and uses shared CLI via `embedded::migrations::runner().run().await` (backed by `schemalane-cli`).

### Single-server ClickHouse migrations

Use a dedicated Atomic database on ClickHouse 26.8 and a migration account
whose profile fixes the empty `filter` setting as constant. Obtain the server
UUID over a trusted administrative connection and keep it in deployment
configuration. For example, with `DATABASE_URL` set to a
`clickhouse+https://` URL, run

```sh
schemalane migrate --migration-dir ./sql --clickhouse-server-uuid "$SERVER_UUID" up
schemalane migrate --migration-dir ./sql --clickhouse-server-uuid "$SERVER_UUID" validate
```

Every ClickHouse target requires verified `clickhouse+https://`; plaintext HTTP
is rejected before any connection is attempted. Platform certificate verification
is always enforced. The library also accepts explicit additional trusted roots for
isolated test fixtures without disabling verification. Supply versioned SQL files
directly. The executor supports local table engines, views, local dictionaries,
literal and SELECT inserts, individual ALTER actions, table comments, drops,
truncation, renames and exchanges. It rejects
unsupported statement shapes before recording the file as started.

A failed file keeps its unsuccessful history row. Inspect the database and
recover any retained marker following the [recovery procedure](plans/designs/clickhouse.md#single-writer-lock).
For a file declaring `-- schemalane: repeat-safe`, the migrator reserves the
history table comment for a SHA-256 fingerprint of the file and its history
identity. This needs `ALTER MODIFY COMMENT` on the history table. A retry
requires that evidence and the Flyway checksum. A missing fingerprint blocks
automatic replay. Otherwise reconcile the applied prefix before running
`repair --confirm yes`. Repair removes only the last unsuccessful row.
