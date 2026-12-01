# Changelog

All notable changes to Schemalane are documented here.

## [Unreleased]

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
  commands require that ownership.
- Outside deferred mode, opt out of direct ownership with
  `--allow-delegated-history-owner` or
  `SchemalaneConfig::with_allow_delegated_history_owner(true)`. Revoke schema
  `CREATE` from `PUBLIC` and from roles other than the schema owner and runner,
  including inherited grants. Delegated reads and writes need an `ACCESS
  EXCLUSIVE` lock. A runner with `SELECT` can add `MAINTAIN` on PostgreSQL 17
  and newer. PostgreSQL 16 and earlier require `UPDATE`, `DELETE`, or `TRUNCATE`
  for the lock, so `SELECT` alone cannot support delegated reads. For all history
  modes, revoke table and column grants to roles other than the history owner
  and runner.

### Fixed

- Check history relation kind and ownership under a PostgreSQL lock held
  through each history read or write.
- A runner that can use the target schema and read history no longer needs
  `CREATE` when the schema, history table, and history index already exist.
  PostgreSQL checks that privilege before `IF NOT EXISTS`. Startup reads the
  catalogs and creates an object only when it is missing. A missing object
  still requires `CREATE`, and the error names that privilege. A concurrent
  creator that wins the gap is treated as success (`duplicate_schema`,
  `duplicate_table`, `duplicate_object`, or a catalog `unique_violation` such
  as `pg_namespace_nspname_index`). Flyway does the same existence check
  against `pg_namespace` and runs `CREATE SCHEMA` only when the schema is
  absent.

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
