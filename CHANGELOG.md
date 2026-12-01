# Changelog

All notable changes to Schemalane are documented here.

## [Unreleased]

### Added

- Deferred secondary index and foreign-key creation for bulk loads, with CLI
  and library operations to apply, inspect, and verify the deferred set. Unique
  indexes can be deferred explicitly.

### Fixed

- Deferred indexes and foreign keys whose migrations omit a name are recorded
  and created under the name PostgreSQL would assign, so later comments and
  in-place indexes see the same catalog as a plain migration.

### Changed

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
