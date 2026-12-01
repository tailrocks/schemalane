# Changelog

All notable changes to Schemalane are documented here.

## [Unreleased]

### Added

- Deferred secondary index and foreign-key creation for bulk loads, with CLI
  and library operations to apply, inspect, and verify the deferred set. Unique
  indexes can be deferred explicitly.

### Changed

- Advisory-lock defaults are now derived from `(schema, history table)` instead of the
  legacy fixed key `7333654209921337`. This removes guaranteed global contention
  between different migration targets in one database; because the target suffix is a
  32-bit CRC, distinct targets can still collide. During a mixed-version rollout, old
  and new runners targeting the same schema do **not** exclude each other because they
  acquire different keys. Keep runners single-version during rollout, or pass
  `--advisory-lock-id 7333654209921337` to new runners until every runner is upgraded.

## [0.4.0] - 2026-12-01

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

### Upgrade

- A database that already applied `V3` refuses a late `V2`. Renumber the file so
  its version is higher than every version already applied.
