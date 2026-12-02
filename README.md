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
Schemalane resolves its bookkeeping against PostgreSQL's catalogs and uses
the target schema on `search_path` for migration SQL. `fresh` checks the
existing schema and history before dropping the schema. If other roles have
`CREATE`, initialize runner-owned history with `up` before using `fresh`.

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
`SchemalaneConfig::with_allow_delegated_history_owner(true)`. With delegated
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
only to that history lock. A non-transactional SQL migration or a Rust migration
records its row after it ran, so the bound stops it before it runs. The history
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

When a SQL script commits possible database effects before its final
transaction, the last transaction temporarily disables `lock_timeout` while
taking the history lock. Later statements keep the script's timeout, and other
timeout settings still apply.

See the [0.5.0 release notes](CHANGELOG.md#050---2026-12-02) for the complete
list of breaking changes.

### Deferred objects

For bulk loads, `schemalane migrate up --defer` postpones eligible secondary indexes and
foreign keys until after data is loaded. Run `schemalane migrate apply-deferred`,
then `schemalane migrate verify-deferred` to check the resulting objects. Use
`deferred-status` to inspect progress. `fresh --defer` offers the same workflow
when recreating a schema. Unique indexes are deferred only with
`--defer-unique-indexes`; doing so postpones uniqueness enforcement during the load.
Eligible indexes use plain columns on ordinary tables with default btree operator
classes. All key and included columns must be non-generated `smallint`, `integer`,
`bigint`, `boolean`, `uuid`, or `bytea`. Indexes outside these rules run in migration
order. See [deferred objects](SCHEMALANE_SPEC.md#24-deferred-objects) for details.
Concurrent application requires PostgreSQL 12 or newer and at least two pool
connections. Schemalane records the creating backend's index identity before the
build finishes and checks it before marking the entry applied. An interrupted build
whose identity could not be captured requires manual inspection before retrying.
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

A transactional migration that rolls back, including a lock timeout, leaves no
failed history row. The next `up` retries it. A non-transactional failure records
`success = false` and blocks until `migrate repair` deletes that row. Repair
does not drop objects created before the failure, does not renumber history,
and does not realign checksums or mark missing migrations deleted. A failed row
already present from an older run still blocks `up` until repair removes it.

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
