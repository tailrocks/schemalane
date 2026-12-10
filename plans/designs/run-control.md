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

`CancelToken` (schemalane's own type; it wraps `tokio-util` privately, so the
API does not depend on a `tokio-util` version) is checked while the run waits
for the history advisory lock and for every history-table lock taken before a migration
can commit, before each pending migration, after
`before_migration` returns, before every statement of a SQL migration and
before the commit. When it fires while a migration statement runs, the run calls
`pg_cancel_backend(pid)`, keeps driving the migration to its own rollback, and
returns `SchemalaneError::Cancelled { applied }`. The request is sent only
while a migration statement (or the `before_commit` hook) is in flight, and
repeats every 250 ms while it is, because the server drops a cancel that
reaches the session before the statement does. Between statements nothing is
sent: the check before each statement stops the run, so a fired token cannot be
lost and a run never reports success for a file it did not finish. The run
never cancels its own bookkeeping (history rows, the rollback probe, `BEGIN`,
`COMMIT`), because a cancel that landed there could turn a rollback into a
failed history row. Two rules keep that true. The in-flight flag is set before a
statement is sent and cleared after it returns, and the clear waits for a
request in progress, so no request outlives its statement. And a stop that the
run's own token caused in a transactional file is recorded from local
knowledge (rolled back, nothing recorded) without asking the server; a probe
that is cancelled anyway runs once more. A cancel that interrupts a statement
of `before_commit` is reported as `Cancelled`, not as `HookRefused`.
A token that fires after the last commit does not change the result: `Ok`
means every pending migration committed.

## Lock waits

A run that waits for a lock another session holds must stay stoppable, and must be
able to give up. The advisory lock is polled with `pg_try_advisory_lock`, so the token
(and `SchemalaneConfig::lock_wait_timeout`) is checked between polls. A history-table
lock (`LOCK TABLE`, or the `ACCESS SHARE` lock that loads history) blocks inside one
server statement, so it is taken as a series of 200 ms waits, each inside a savepoint
with `SET LOCAL lock_timeout`. The token and the deadline are checked between slices.

Chosen over `pg_cancel_backend` because the connection is idle at every check: nothing
is sent from another session, so no cancel can land on the statement that follows, it needs
no extra privilege, and it also serves a run that has no canceller connection (a plain
`up` with a timeout). The cost is up to 200 ms of cancel latency and a lock request that
re-queues each slice. The shortest of the configured timeout, the history lock timeout and
the server's own `lock_timeout` ends the wait, as before.

Before a non-transactional SQL file or a Rust migration runs, the run takes and releases the
history write lock once under the same watch (whenever a timeout is configured or a token
can fire), so a history write that is already blocked stops the run before the migration's
effects instead of after them.

Only waits that may still give up are sliced. A history write after committed work
(non-transactional migrations, a transactional file that committed a prefix) must be
recorded, so it keeps waiting; there the token does not interrupt it. A cancelled
transactional migration rolls back and leaves no row.

## Why these shapes

- The hook is inside the migration transaction instead of around it. A check
  made before the migration, or after it commits, leaves a window in which a
  stale caller can still commit. Only a check inside the transaction closes it.
- `before_commit` exists only where a single commit point exists: transactional
  SQL that does not end its own transaction. A hook that is a safety proof must
  not be skipped silently, so `MigrationHooks::guards_commit` makes the run
  refuse the whole run with a validation error, before any hook runs or any
  migration applies, when a pending file is non-transactional SQL, a Rust
  migration, or has its own `COMMIT`, instead of running it unguarded. A hook that only paces or observes leaves it `false`.
- `cancel` is not passed to hooks. A hook that waits holds its own clone and
  returns early; the run checks the token again when the hook returns.
- Cancellation uses a second connection from the caller's pool because the
  engine has no TLS connector of its own to build a cancel request. The
  migration session keeps its pool slot for the run, so the pool needs two
  connections. The run takes the migration session (with the advisory lock)
  first, then reserves the second connection for its whole length, so the cancel never
  waits for a free slot. It never holds one of the two while waiting for the other: when
  the canceller is not free within 100 ms it unlocks, returns the session and starts
  over after a short random pause, so two runs on a pool of two cannot wait on each
  other. `up_with_hooks` refuses a pool whose
  `max_size` is below two with a validation error. The role must be the
  session's role or a member of `pg_signal_backend`. When a request cannot be
  sent (the connection died, or the server denied it), the observer receives
  `CancelFailed`; the run goes on and the per-statement check still stops it.
- A cancelled non-transactional migration records a failed history row like any
  other non-transactional failure; its at-least-once rule is unchanged.
  Cancelling `CREATE INDEX CONCURRENTLY` leaves an INVALID index next to that
  failed row. Find it with `SELECT indexrelid::regclass FROM pg_index WHERE NOT
  indisvalid`, drop it with `DROP INDEX CONCURRENTLY`, then run `repair` so the
  next `up` can retry the file; without the drop the retry fails because the
  index name exists.
- `MigrationHooks` methods return `impl Future`, so the trait is not
  dyn-compatible; callers pass a concrete type.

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
before the run, between the statements of a file (transactional and not), and
during a `pg_sleep` statement each stop the run, with the statement rolled back,
no history row of any kind, no backend left in `pg_stat_activity`, and a
following plain `up` that succeeds; a token fired at 300 random points of a
multi-statement transactional file (SQL and Rust) upholds that invariant every
time; a cancel that interrupts
`before_commit` returns `Cancelled`; a cancelled `CREATE INDEX CONCURRENTLY`
leaves an invalid index; a cancel that cannot be sent reaches the observer; a
pool of one is refused; the commit guard refuses non-transactional and
self-committing files before the first pending file applies.
