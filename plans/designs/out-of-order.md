# Out-of-order migration

## Current Schemalane behavior

A local version below the highest successfully applied version is `Ignored`.
`validate`, `up`, and `up --dry-run` fail with exit code 2
(`resolved migration not applied`) and do not apply that file. There is no
switch that applies it. A version an applied baseline already covers stays
`BelowBaseline` and is not this case.

The retained Docker integration characterization performs this sequence:

1. Apply V1 and V3.
2. Add V2 locally.
3. `status` reports V2 as `Ignored`.
4. `up` exits 2 and does not apply V2.
5. `status` still reports V2 as `Ignored`.
6. History order stays `(rank 1, V1)`, `(rank 2, V3)`. `late_table` is absent.

Evidence command:

```text
cargo nextest run -p schemalane-core --locked --test postgres_integration \
  characterize_late_migration_below_the_applied_version_is_ignored \
  --run-ignored all
```

`Ignored` is derived from the local version and the highest successful
versioned history row. `BASELINE`, `SCHEMA`, and `DELETED` rows do not set
that highest version. The state is not stored as its own history type.

## Flyway OSS 13.13.0 comparison

The same V1/V3-then-V2 scenario agrees with Flyway OSS 13.13.0
(`outOfOrder=false`) against PostgreSQL. `info` and `status` report V2 as
`Ignored`. `validate` and `migrate` both refuse V2 and leave history
unchanged. The comparison test is `compare_out_of_order` in
`flyway_comparison`.

## Decision

Match Flyway's default. Reject a resolved version below the highest
successful applied version. Do not add an opt-in that applies it. `validate`
rejects that version as well. Report it as `Ignored`, derived at read time,
not as a distinct history type.

Versions above the highest applied version stay pending and are applied.
A normal pending `validate`, with no ignored version and no other drift,
still exits 0.
