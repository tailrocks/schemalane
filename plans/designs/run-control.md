# Run control design: hooks, backend pid and cancellation

## Decision

`SchemalaneMigrator::up_with_hooks(pool, observer, hooks, cancel)` lets a
programmatic caller take part in each migration without changing what a
migration is. It adds three things to the existing `up` path and nothing else.
The CLI and the deferred mode do not use them.

1. `MigrationHooks::before_migration(migration, backend, client)` runs on the
   migration session after the history is read and before the migration's
   started event and its `BEGIN`. An error stops the run with
   `SchemalaneError::HookRefused`. Nothing of that migration exists yet, so
   there is nothing to undo, and no migration event is emitted for it.
2. `MigrationHooks::before_commit(migration, transaction)` runs inside the
   migration transaction after the last statement and after the history row,
   immediately before `COMMIT`. An error rolls the transaction back, the
   history row with it, and stops the run with `HookRefused`. Locks the hook
   takes are held until the commit, so a caller can prove it still owns the
   right to migrate (a lease or fence check) in the same transaction that
   makes the migration visible. A caller that lost the right builds, fails the
   proof and leaves no object and no row.
3. `BackendInfo { pid }` is the server process id of the migration session.
   The hooks receive it and the started, finished and failed events carry it
   as `backend_pid`, so an external monitor can watch the session.

`CancellationToken` (re-exported from `tokio-util`) is checked before each
pending migration, after `before_migration` returns, and while the run waits
for the history advisory lock. When it fires while a migration runs, the run
calls `pg_cancel_backend(pid)` from a second pool connection, keeps driving the
migration to its own rollback, and returns `SchemalaneError::Cancelled
{ applied }`. A cancel that reaches an idle session does nothing; the check
before the next migration still stops the run.

## Why these shapes

- The hook is inside the migration transaction instead of around it. A check
  made before the migration, or after it commits, leaves a window in which a
  stale caller can still commit. Only a check inside the transaction closes it.
- `before_commit` exists only where a single commit point exists: transactional
  SQL that does not end its own transaction. A hook that is a safety proof must
  not be skipped silently, so `MigrationHooks::guards_commit` makes the run
  refuse (a validation error before the file starts) any non-transactional SQL
  file, Rust migration, or file with its own `COMMIT`, instead of running it
  unguarded. A hook that only paces or observes leaves it `false`.
- `cancel` is not passed to hooks. A hook that waits holds its own clone and
  returns early; the run checks the token again when the hook returns.
- Cancellation uses a second connection from the caller's pool because the
  engine has no TLS connector of its own to build a cancel request. The
  migration session keeps its pool slot for the run, so the pool needs two
  connections; with one, the wait for a slot is bounded and the running
  statement is not cancelled (the next-entry check still applies). The role
  must be the session's role or a member of `pg_signal_backend`.
- A cancelled non-transactional migration records a failed history row like any
  other non-transactional failure; its at-least-once rule is unchanged.

## Out of scope

Running several migrations concurrently, and any change to which versions count
as `Ignored`, are separate decisions. The out-of-order rule in
`out-of-order.md` is untouched.

## Evidence

`crates/schemalane-core/tests/run_control.rs` runs against PostgreSQL 18 and 19:
a refused entry stops the run before the next file and a later run resumes;
a refused commit leaves no object and no row, and the hook saw its own history
row inside the transaction; the pid in the hook and events equals
`pg_backend_pid()` as the migration SQL saw it; a token fired between entries,
before the run, and during a `pg_sleep` statement each stop the run, the last
one with the statement rolled back and no backend left in `pg_stat_activity`;
the commit guard refuses non-transactional and self-committing files.
