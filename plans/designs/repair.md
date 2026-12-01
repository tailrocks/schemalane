# Repair

`schemalane migrate repair` deletes every history row with `success = false`.
It leaves `installed_rank` numbers as they are, so a gap remains when a later
successful row has a higher rank. It does not change application objects,
successful rows, checksums, or descriptions, and it does not append a
`DELETED` row for a missing migration.

That is the Flyway `repair` action required after a non-transactional failure.
Flyway also realigns checksums, descriptions, and types of applied migrations,
and it can mark a missing migration deleted. Schemalane does neither. A failed
row already stored in history still blocks `up` until repair removes it. A
rolled-back transactional migration never writes that row, so it needs no
repair.

## Command

```text
schemalane migrate repair [OPTIONS]

Options:
  --format <table|json>   Output format [default: table]
```

Repair takes the same advisory lock as `up`. The delete runs in one database
transaction. A missing history table is a no-op. Nothing-to-do is success with
an empty `failed_rows_removed` list. Repair adds no exit code.

## Report

```json
{
  "failed_rows_removed": [
    { "installed_rank": 2, "script": "V2__index.sql" }
  ]
}
```

Rows are ordered by `installed_rank`. Table output prints the count, then
`installed_rank` and `script` on each line.

## What a run does

1. Clean history, or no history table: no changes, empty report, exit 0.
2. One failed script: delete its failed rows. Objects created before the
   failure stay, including an index built by an earlier statement in that file.
3. The failed script is absent locally: still delete the failed rows.
4. A failed row followed by a later success: delete the failed rows and keep
   the success. Do not renumber.
5. The next `up` uses `max(installed_rank) + 1` and retries a removed migration.
   It does not realign a checksum.
