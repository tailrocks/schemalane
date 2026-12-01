# Changelog

All notable changes to Schemalane are documented here.

## [Unreleased]

### Added

- Deferred secondary index and foreign-key creation for bulk loads, with CLI
  and library operations to apply, inspect, and verify the deferred set. Unique
  indexes can be deferred explicitly.
- `--defer-constraints` defers primary keys, unique constraints, and unique
  indexes. Apply builds each key with `CREATE UNIQUE INDEX`, then promotes it
  with `ADD CONSTRAINT ... USING INDEX`. The flag is off unless requested.

### Changed

- A local version below the highest successfully applied version is ignored.
  `validate` and `migrate` fail with exit code 2 and do not apply it.
- A rolled-back transactional migration, including a lock timeout, leaves no
  failed history row. The next `up` retries it. A non-transactional failure
  still records `success = false`. `migrate repair` deletes failed history
  rows, leaves application objects in place, and does not realign checksums.
  A failed row already stored in history still blocks until repair removes it.
- A successful versioned migration newer than every local migration is future.
  `validate` and `migrate` allow it, and warn, only when nothing local is pending.
  `BASELINE`, `SCHEMA`, and `DELETED` rows are never future. Versions at or below
  a baseline are not applied. A pending migration alongside a future row fails
  with exit code 2. A failed future row still fails with exit code 4.
- Advisory-lock defaults are now derived from `(schema, history table)` instead of the
  legacy fixed key `7333654209921337`. This removes guaranteed global contention
  between different migration targets in one database; because the target suffix is a
  32-bit CRC, distinct targets can still collide. During a mixed-version rollout, old
  and new runners targeting the same schema do **not** exclude each other because they
  acquire different keys. Keep runners single-version during rollout, or pass
  `--advisory-lock-id 7333654209921337` to new runners until every runner is upgraded.
