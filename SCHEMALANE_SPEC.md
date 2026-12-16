# Schemalane v1 Specification (Draft)

## 1. Scope

Schemalane v1 is a forward-only migration toolkit for PostgreSQL and single-node ClickHouse, with a Flyway-compatible history surface.

### 1.1 In Scope

- Migration formats:
  - SQL migrations (primary)
  - Rust migrations (for complex logic)
- Usage modes:
  - As a Rust crate (via `schemalane-core`)
  - As an embedded tool in application binaries
  - As a CLI (via `schemalane-cli` crate)
  - As a programmatic migrator API
- Commands:
  - `init`
  - `up`
  - `status`
  - `validate`
  - `fresh`
  - `repair`
  - `apply-deferred`, `deferred-status`, and `verify-deferred`
- PostgreSQL uses tokio-postgres and supports all the formats, modes and commands listed above.
- ClickHouse uses HTTP with rustls. It supports standalone versioned SQL with `up` (including dry run), `status`, `validate`, `repair` and `fresh` on one provisioned single-node server whose target database uses the Atomic engine. Each command checks the server version, server UUID, and current database when opening its work and control HTTP sessions. It requires 26.8 LTS (`26.8.x`), the configured UUID, and the URL database before any write. Every later request requires its verified session. Clusters, replicated databases, and routing across server processes are unsupported. User tables use only local table engines from a closed list. Read the [ClickHouse design](plans/designs/clickhouse.md) for its transport and operational model.

### 1.2 Out of Scope (v1)

- MySQL and SQLite support
- `down`, `undo`, `reset`, or `refresh`
- Repeatable (`R`), baseline (`B`), or undo (`U`) migration types

## 2. Command Surface

Schemalane CLI namespace:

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

`init` lives at the CLI root. Database commands live under `migrate`.

### 2.1 Common Flags (`up`, `status`, `validate`, `fresh`, `repair`)

- `-d, --migration-dir <path>` (env: `MIGRATION_DIR`, default: `./migration`)
- `--database-url <URL>` (backend selected by scheme)
- `--clickhouse-server-uuid <uuid>` (required for ClickHouse, rejected for PostgreSQL)
- `--schema <schema_name>` (PostgreSQL only, default: `public`)
- `--history-table <name>` (default: `flyway_schema_history`)
- `--installed-by <name>` (default: current DB user)
- `--verbosity <minimal|compact|detailed>` (default: `minimal`; affects `up`
  and `fresh` progress output)
- `--advisory-lock-id <i64>` (default: derived from target schema and history table)
- `--allow-delegated-history-owner` (explicit opt-in to use history owned by another role in ordinary migration mode, off by default)

`--database-url` also reads `DATABASE_URL`. Its PostgreSQL `sslmode` supports
`disable` (plaintext), `prefer` (verified TLS when offered, otherwise plaintext), and
`require` (verified TLS required). TLS uses the operating system trust store.
`verify-ca`, `verify-full`, custom CA files, and client certificates are not supported.
`channel_binding=disable|prefer|require` is parsed by tokio-postgres; the rustls
connector supplies the `tls-server-end-point` binding when TLS is active and the
certificate supports it.

ClickHouse URLs use `clickhouse+https://[user[:password]@]host[:port]/database`.
The database path selects the target and fixes the current
database for every statement. ClickHouse SQL cannot override query settings
or select a profile. HTTPS verifies the certificate and host name with the
system trust store. Plain HTTP is rejected before connecting. Every target,
including loopback, requires verified HTTPS. Additional trusted roots may be
configured explicitly for isolated fixtures; they extend trust without disabling
certificate or hostname verification.
When the URL has no port, HTTPS uses 8443.
Take the expected server UUID from deployment configuration established through
a trusted administrative connection. Keep the same UUID across retries and
runners for the target database. Schemalane never learns a new UUID from the
migration endpoint.
The migration role must have an empty, constant `filter` setting. Schemalane
checks both HTTP sessions before writing.
ClickHouse rejects explicit PostgreSQL schema, lock, delegation and deferral
options before writing. It supports the common history name, installed-by
and output options.

### 2.2 Command-Specific Flags

- `schemalane init`
  - `--path <path>` (default: `./migration`)
  - `--force` (overwrite existing scaffold files)
- `schemalane migrate status`
  - `--format table|json` (default: `table`)
  - `--fail-on-pending`
- `schemalane migrate validate`
  - `--format table|json` (default: `table`)
  - `--fail-on-pending`
- `schemalane migrate up`
  - `--dry-run` (build and print the pending execution plan without applying it)
  - `--format table|json` (dry-run output; default: `table`)
  - `--defer` (postpone secondary indexes and foreign keys)
  - `--defer-unique-indexes` (also postpone unique indexes; requires `--defer`)
  - `--defer-constraints` (also postpone primary keys, unique constraints, and unique indexes; requires `--defer`)
- `schemalane migrate fresh`
  - `--confirm yes` (required when non-interactive; interactive terminals prompt)
  - `--defer`, `--defer-unique-indexes`, and `--defer-constraints` (as for `up`)
- `schemalane migrate repair`
  - `--format table|json` (default: `table`)
  - `--confirm yes` (ClickHouse: required, attests that the applied prefix of the unsuccessful migration is reconciled)
- `schemalane migrate apply-deferred`
  - `--concurrently` (build indexes concurrently)
  - `--parallelism <n>` (number of index builds; default: 1)
  - `--fk-mode not-valid-then-validate|direct` (default: `not-valid-then-validate`)
  - `--set <name=value>` (repeatable PostgreSQL session setting)
  - `--format table|json` (default: `table`)
- `schemalane migrate deferred-status` and `verify-deferred`
  - `--format table|json` (default: `table`)

For PostgreSQL, when `--migration-dir` points to a migration crate with
`Cargo.toml`, CLI execution delegates to
`cargo run --manifest-path <migration_dir>/Cargo.toml -- ...`. ClickHouse
reads SQL from a directory and rejects migration crates and Rust files.

### 2.3 Read-only Validation and Planning

`validate` compares discovered migrations with database history without applying
migrations. Failed history is invalid with exit code 4, including a failed row
whose version is newer than the local set. Flyway OSS 13.13.0 exits 0 and warns
for that future failed row. Schemalane does not: a failed row means that migration
did not succeed, and continuing would hide it. A missing older migration or a
checksum mismatch is invalid with exit code 3. A successful versioned migration
(`SQL`, `RUST`, `JDBC`, `SPRING_JDBC`, `CUSTOM`, or an undo type) whose version is
newer than every local migration is future. It is allowed, and output warns, only
when no local migration is pending. `BASELINE`, `SCHEMA`, and `DELETED` rows are
never future and are not drift. The highest successful numeric `BASELINE` version
covers every local version at or below it; those files are not pending and are not
applied. If any applied row is future and any local migration is pending,
`validate`, `plan`, `up`, and `up --defer` fail with exit code 2 and
`resolved migration not applied`. With no local versioned migration, every
successful versioned migration row that has a parseable version is future.
`up --dry-run` and `RunReport.future` name those scripts. A local version below
the highest successfully applied version is `Ignored`. `validate`, `plan`,
`up`, and `up --defer` fail with exit code 2 and `resolved migration not applied`,
and do not apply it. Versions an applied baseline already covers stay
`BelowBaseline` and are not this case. Other pending migrations
are valid unless `--fail-on-pending` is set, which exits 5. Table output is the
status report; JSON output is `{ "report": <status>, "validation": { "valid": <bool> } }`.

`up --dry-run` runs the same discovery, executor-registration, history, drift,
failed-history, SQL parsing, and transaction-mode gates as `up`, then outputs only
pending migrations. Table output contains formatted SQL and each transaction mode;
Rust source is reported as not previewable. JSON output serializes `UpPlan`; for ClickHouse it serializes `ClickHouseDryRun`, `{ "migrations": [{ "script", "sql", "statement_count" }], "future": [...] }`, whose entries count statements instead of listing them. Dry-run
does not acquire the advisory lock and may become stale if another runner migrates
concurrently.

### 2.4 Deferred Objects

`up --defer` and `fresh --defer` record deferred SQL in a sidecar table named
`<history table>_deferred` in the target schema; long names are shortened with a
stable hash to fit PostgreSQL's identifier limit. Migration files, checksums, and
history rows retain their normal meaning. Primary keys and unique constraints
run in migration order unless `--defer-constraints` is set. That flag also defers
unique indexes. Unique indexes alone are opt-in with `--defer-unique-indexes`,
because deferring them postpones uniqueness enforcement. `CHECK` and exclusion
constraints always run in migration order. Later migrations may force an object to be
created before the deferred set is applied when their statements depend on it.
When a transactional migration starts with utility statements that set constraint
mode or change roles, pending objects from earlier completed migrations may be
installed in a separate transaction before the migration starts. That installation remains
committed if the later migration fails. Entries from incomplete migrations are not
installed by this preflight.
A key that repeats a column, and a column `PRIMARY KEY` declared beside `NULL`, run
in migration order so that PostgreSQL judges them.
An index is eligible for deferral only on an ordinary table, with plain column keys
and the default btree access method and operator classes. Every key and included
column must be non-generated, non-collatable, and have the built-in `smallint`,
`integer`, `bigint`, `boolean`, `uuid`, or `bytea` type. Schemalane checks for the
expected default operator class in `pg_catalog`. Expressions, predicates, explicit
collations or operator classes, storage options, tablespaces, and other access
methods run in migration order. Indexes on partitioned tables, materialized views,
or unsupported column types also run in migration order. `IF NOT EXISTS`,
`NULLS NOT DISTINCT`, and constraint-backed indexes are not deferred. A later
statement flushes pending indexes and foreign keys when it can execute SQL or
when Schemalane cannot establish which catalog names it resolves or creates.
Row writes and `ALTER TABLE` flush pending work before execution. An
`ALTER TABLE` that only adds foreign keys is stored in the deferred set and
flushes a pending object when that statement names it or its key supports a
referenced table. With foreign keys left inline, or when deferral falls back to
inline execution, that `ALTER TABLE` still flushes pending work before it runs. A
`CREATE FUNCTION` or `CREATE PROCEDURE` in `sql` or `plpgsql`, whose language
uses the built-in validator, and a `CREATE VIEW` retain pending work. Before
they run, Schemalane flushes each pending object whose name appears anywhere in
the statement or in its parsed SQL body, and each pending primary or unique key
on a table that the view or SQL body names, because PostgreSQL resolves
`regclass` literals, `%TYPE` references, `ON CONFLICT ON CONSTRAINT` names, and
grouping by a primary key when it creates them. `CREATE OR REPLACE` retains
pending work only for trigger functions and procedures. Other replacements,
other languages, a SQL body that cannot be parsed, and a PL/pgSQL body with
Unicode-escaped identifiers flush pending work. A definition containing a type
cast also flushes all pending work because domain input and user-defined casts
can execute code. Doubled-quote or backslash input escapes in a definition flush
pending work because raw text matching cannot decode nested identifier and array
input forms. A basic heap table definition can retain pending work when
its names are independent. For a single unnamed
primary or unique key, Schemalane compares
the PostgreSQL-generated name with and without the pending reservations and
flushes if the result changes. Definitions with defaults, checks, inherited
columns, or aspects of name generation that cannot be established flush first.
An eligible index build, a basic built-in integer BRIN index with an independent
name, a comment on an unrelated object, an enum type, and utilities such as
`SET search_path`, `SHOW`, `LISTEN`, `NOTIFY`, and `CHECKPOINT` can retain pending
work. Role changes flush first. Statements under a different effective role run
immediately.
Standalone unique indexes run in migration order on PostgreSQL 11 through 14.
When any event trigger exists, Schemalane runs new statements in migration order
instead of deferring them. If an event trigger appears while deferred work is
pending, Schemalane refuses to flush or apply that work. Remove the trigger before
continuing. A regular BEFORE UPDATE trigger on an ordinary non-inherited table can
be created without flushing pending work when it has no column list, WHEN clause,
transition relations, or constraint attributes. Other trigger forms flush pending
work.
When a transactional migration executes SQL that may queue deferred triggers,
pending comments and their objects are flushed before commit, even if no trigger
was queued. This preserves what a trigger can observe at commit. For example, a
table with a primary key and a deferred commented index in the same migration
causes that index and its comment to be applied before commit; placing the table
creation in an earlier migration allows the index and comment to remain pending.
Schemalane chooses an omitted index or foreign-key name with PostgreSQL's
naming rules when it records the statement, including names already in the
schema and names reserved by earlier pending objects, and creates the object
under that name. A statement whose name cannot be computed is not deferred.
Schemalane can defer a comment on a deferred index or foreign key when it can
identify the pending object in the same migration. A comment on an object from
an earlier migration or on an ambiguous target runs in migration order.
Schemalane applies attached comments in statement order in the transaction that
finalizes the object.
The sidecar carries an ownership marker; deferred commands report an unrelated
relation at that name as a collision, while plain `up` treats it as absent.
Retried statements must match their recorded definitions.
Deferred commands require a schema owned by the migration role, with no `CREATE`
grant to other roles. The PostgreSQL `pg_database_owner` schema owner is accepted
when the migration role owns the database. History and sidecar tables in every
mode must be ordinary tables with no row security, user triggers, rewrite rules,
or inherited children. The history owner is trusted when it is the current
role. Ordinary operations with `--allow-delegated-history-owner` also trust a
superuser, or a role the current role can `SET ROLE` to
(`pg_has_role(..., 'SET')`; before PostgreSQL 16, any membership). On
PostgreSQL 16 and newer, membership without the `SET` option is insufficient.
No other owner is trusted. In every mode, no other login role may use the owner,
or a role with table privileges other than `SELECT`, through membership; see
§6.2. A superuser owner needs no membership, so the runner
can hold append-only grants. Change the history owner outside a migration. If a
migration transfers ownership away from the effective role in the same
transaction as the history write, the write is refused and that transaction
rolls back.
Deferred operations require the effective role to own both history and
sidecar tables. Another role,
including `PUBLIC`, may have table or column `SELECT` on the history table
without a grant option. Every other history privilege, and every sidecar grant
to another role, is rejected. Roles that can assume the migration
role, database superusers, and roles with `pg_write_all_data` remain trusted;
`pg_write_all_data` bypasses table ACLs. Pending entries must match their
migration statement and contain exactly one SQL statement.
The sidecar must have Schemalane's column definitions, defaults, primary key,
and origin uniqueness constraint. Its `seq` identity sequence must be owned by
the table owner and have no privileges granted to other roles. Sidecar creation
and validation run in a single transaction, so incompatible default privileges
cause creation to roll back.
Migration files and objects in their search paths must also be trusted and stable.
At recording and replay, each search-path schema must be owned by the migration
role or a superuser, or by `pg_database_owner` when the database owner is the
migration role or a superuser. CREATE grants are allowed only to the schema owner,
the migration role, and superusers; other non-superuser roles must not have
effective CREATE privilege, including through membership. Role membership
administrators remain trusted. Existing objects in those schemas and their
owners must also remain trusted; the ACL check does not pin object definitions.
The role's own temporary schema is accepted. Recorded schemas must remain
visible at replay.
On installations where `public` grants CREATE to PUBLIC, revoke that grant or
remove `public` from the migration search path before deferring statements.
Checksums detect migration drift; they are not cryptographic authentication.
Schemalane records the search path and the values of `DateStyle`, `IntervalStyle`,
`TimeZone`, `standard_conforming_strings`, `backslash_quote`,
`default_text_search_config`, and `xmloption` with each deferred statement.
It restores those values when executing the statement. Other session settings and
session-dependent functions are not captured and must be stable across sessions.
Migration parsing and splitting currently use libpg_query default lexical settings
(`standard_conforming_strings = on` and `backslash_quote = safe_encoding`),
and require `client_encoding = UTF8`. Schemalane rejects other session values
before schema or history changes and detects changes between statements.
Deferred entries recorded with other lexical values and replay sessions with a
non-UTF8 client encoding are rejected. Dry-run checks the current session but
cannot predict settings changed during execution.
Sidecars created by earlier builds lack these settings and cannot be replayed by
this version. Apply them with the build that created them before upgrading. Then retire the old
sidecar table before running this version: applying leaves the old table in place,
and this version cannot read its old layout. Retiring it removes the deferred
status and verification record; preserve any needed audit record first.

After loading data, `apply-deferred` builds pending indexes and, when
`--defer-constraints` recorded them, primary keys and unique constraints before
foreign keys. Each deferred key is built with `CREATE UNIQUE INDEX` and then
promoted with `ADD CONSTRAINT ... USING INDEX`, preserving `DEFERRABLE` and
`NULLS NOT DISTINCT` when the server supports that form. Duplicate rows fail
that build with SQLSTATE 23505. A build interrupted after the unique index is
committed resumes at the promotion step. Keys that are not ordinary btree
constraints on plain non-generated `smallint`, `integer`, `bigint`, `boolean`,
`uuid`, or `bytea` columns, including descending keys, expressions, partitions,
and `USING INDEX` forms already present in the statement, stay in migration order.
If any primary key or unique constraint in one statement is ineligible, none of
those keys in that statement are deferred. Foreign keys in the same statement
keep their own rules.
The default foreign-key mode adds constraints without validating existing rows,
then validates them; foreign keys involving a partitioned table execute directly
to preserve PostgreSQL's partition constraint state. `direct` executes the
original statements. Failed work can
be retried. Applying deferred work also checks migration history for failed or
drifted migrations before executing anything. `deferred-status` reports pending and applied entries, and
`verify-deferred` checks the deferred set against PostgreSQL catalogs and exits
with code 2 when verification fails. `--dry-run` and `--defer` cannot be combined.
Verification checks the last attached comment. A later SQL migration can replace
the comment on the same object through `up` or `up --defer`. Schemalane reports the
original comment as superseded and continues to verify the object. Changes made
outside those SQL migrations still fail verification for an active deferred comment.
Plain `up` and `up --dry-run` reject a pending deferred set with exit code 8;
apply it first or continue with `up --defer`.
Concurrent deferred builds require PostgreSQL 12 or newer and at least two pool
connections. Schemalane records the creating backend's index OID while the build is
in progress, then checks that identity under a table lock before marking it applied.
Before starting any concurrent builds, Schemalane rejects missing targets and
partitioned parents; PostgreSQL cannot build an index concurrently on a partitioned
parent. Other execution failures can still leave earlier entries applied.
Concurrent indexes are built one at a time. A retry can resume a captured, valid
index. If a build fails before its identity is captured, or leaves an invalid or
missing index, it stops for manual inspection; it does not adopt or drop an object
based on catalog differences. A deferred primary key or unique constraint differs,
because its name is recorded at deferral: a retry rebuilds a missing leftover and
drops and rebuilds an invalid one. It stops when the captured index was renamed or
another index took its name.

### 2.5 `init` Scaffold Output

`schemalane init` creates a standalone migration crate with:

- a runnable CLI (`src/main.rs`)
- a reusable migrator builder (`src/lib.rs`)
- SQL and Rust sample migrations in one folder (`./migrations`)
- `embed_migrations!("./migrations")` in `src/lib.rs` for auto Rust migration detection

### 2.6 Embedded Registration

Embedded mode uses macro-based registration:

- `embed_migrations!("<dir>")` scans Rust migration files at compile time
- generates `migrations::build_migrator(config)` and `migrations::MIGRATIONS_DIR`
- generates `migrations::runner()` for shared embedded CLI execution via `schemalane-cli`
- avoids manual migration module lists in `src/lib.rs`

## 3. Migration Discovery and Parsing

Schemalane builds one ordered migration stream. PostgreSQL can mix SQL and Rust files in the same directory. ClickHouse accepts versioned SQL files.

### 3.1 SQL Naming Rules

- Required pattern: `V<version>__<description>.sql`; the separator and
  description may be omitted when the description is empty, matching Flyway
- `<version>` uses Flyway numeric dotted notation; underscores are normalized
  to dots, numeric parts may be arbitrarily large, and trailing zero parts do
  not affect ordering
- `<description>` is the raw text after the first separator; Schemalane does
  not apply an additional character whitelist
- Display description: underscores converted to spaces, matching Flyway

Examples:

- `V1__init.sql`
- `V1.sql`
- `V2_1__add_indexes.sql`
- `V2026.02.24.1__price_histories.sql`
- `V10__bitcoin_transaction.import_status.default.sql`
- `V11__My-description.data load.sql`

### 3.2 Rust Migration Identity Rules

Rust migration files follow: `V<version>__<description>.rs`; the separator and
description may be omitted when the description is empty, matching Flyway

- `<version>` follows the same Flyway numeric dotted notation as SQL
  migrations
- `<description>` follows the same raw-description parsing as SQL migrations
- `script` is the filename
- `checksum` is calculated from Rust file content
- `type = RUST`

Rust migrations participate in the same global version ordering as SQL migrations.

### 3.3 Validation Rules

Startup validation errors (hard fail):

- Invalid filename/metadata format
- Duplicate versions across SQL and Rust migrations
- Duplicate script names
- Unsupported database URL scheme or a malformed URL for the selected PostgreSQL or ClickHouse backend
- A ClickHouse file whose first nonblank line starts with `-- schemalane:` but is not exactly the repeat-safe directive of §3.4

### 3.4 Repeat-safe Directive

A ClickHouse versioned SQL file may declare itself safe to rerun from its first statement after any applied prefix. The directive is the first nonblank line of the file, read as UTF-8 after removing one leading byte order mark. The line, ignoring leading and trailing whitespace, must be exactly `-- schemalane: repeat-safe`: lowercase, with one space after each `--` and `:`. Only this `--` form counts. A `#`, `//` or block comment with the same words, and a directive on any later line, is an ordinary comment and declares nothing. A first nonblank line that starts with `-- schemalane:` in any other spelling is a validation error (§3.3), so a near miss never silently fails to declare. The line is part of the file, so the checksum covers it as computed by §6.3, unchanged for ClickHouse. For PostgreSQL the line is an ordinary SQL comment with no effect, and the PostgreSQL checksum and execution are unchanged. A Rust migration cannot carry the directive.

## 4. Execution Model

### 4.1 Forward-Only

- All migrations are forward-only.
- To undo a change, create a new higher-version migration.
- No `down`/`undo` operations exist.

### 4.2 SQL Migration Execution

PostgreSQL SQL migrations are transactional by default and executed via tokio-postgres connection APIs:

```rust
let mut client = pool.get().await?;
let transaction = client.transaction().await?;
for statement in parsed_statements {
    transaction.batch_execute(&statement.sql).await?;
}
transaction.commit().await?;
```

Requirements:

- One SQL file may contain multiple SQL statements.
- On failure, rollback when possible. A rolled-back transactional migration records no failed history row.

Transaction handling: SQL files are parsed with PostgreSQL's parser. Statements
that cannot run in a transaction block (`CREATE INDEX CONCURRENTLY`, `DROP INDEX
CONCURRENTLY`, `VACUUM`, `REINDEX SCHEMA|DATABASE|SYSTEM`, `DISCARD ALL`, `ALTER
SYSTEM`, `CREATE|DROP DATABASE`, `CREATE|DROP TABLESPACE`, and `CREATE|DROP
SUBSCRIPTION`) make the whole file run non-transactionally. Mixing transactional
and non-transactional statements in one file is rejected with exit code 7,
matching Flyway's `mixed=false` default.

ClickHouse SQL migrations are non-transactional. Schemalane splits the file with
a ClickHouse lexer and checks every statement against a closed allow-list of statement, `ALTER` and table-engine kinds before the file starts. The allow-list and the rules for `SETTINGS` clauses are in the design note. Every request pins synchronous execution settings, including `mutations_sync=1` and `alter_sync=1`, and disables drop suppression with `ignore_drop_queries_probability=0`. If the role forbids the pin, bootstrap fails before any write. Any `ALTER` can queue a mutation, so the run waits for every `ALTER` to settle before the next statement. After a successful object `DROP` response, it checks the verified catalog for the absence of every target name before advancing. It
confirms an unsuccessful history row before the first statement and confirms
success after every statement completes. A failed or interrupted file can
leave an applied prefix. A later `up` may replay an unchanged file declared
`-- schemalane: repeat-safe` under the conditions in §6.4.

### 4.3 Rust Migration Execution

- Rust migrations are non-transactional by default.
- Each migration may opt into its own transaction strategy explicitly.

### 4.4 Target Schema Setup

Before running PostgreSQL migrations, Schemalane:

- Checks the PostgreSQL catalog and runs `CREATE SCHEMA "<schema>"` only when the
  configured schema is missing.
- Prepends the configured schema to the existing session `search_path` on every
  connection used to execute a migration.

Both behaviors mirror Flyway's handling of `-schemas=<name>`. They ensure unqualified DDL in user migrations (e.g. `CREATE TABLE foo (...)`) lands in the target schema rather than `public`.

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

Deferred execution already requires each recorded search-path schema to satisfy
§2.4. Schemalane trusts the database owner as a target schema owner, including
through `pg_database_owner` (see §6.2). Run migrations only in databases whose
owner you trust. That owner can create objects in schemas it owns, and
unqualified migration SQL can resolve and execute them.

ClickHouse uses the already provisioned Atomic database from the URL.

## 5. Migration Locking

### 5.1 PostgreSQL

Schemalane acquires a single PostgreSQL advisory lock for the full migration session (`up` and `fresh`) to prevent concurrent runners.

- Acquire lock before reading history and applying migrations.
- Release lock after completion (or on error via cleanup path).

The core configuration `SchemalaneConfig::with_lock_wait_timeout` optionally
bounds waiting for this advisory lock and for history-table locks taken before a
migration can commit, including history loading and the transactional
migration's history write lock. The default `None` adds no bound. A zero duration
is an immediate deadline after an initial advisory-lock attempt. Expiry returns
`SchemalaneError::LockWaitTimeout`, which names the lock and the blocking backend
(or prepared transaction gid when available).

For a transactional migration, expiry before commit rolls back the migration
and its history row. A non-transactional migration checks its history write lock
before running, so a blocked lock prevents the file from running; after
non-transactional effects have committed, recording its history row waits without
this bound. On history-table waits that can still give up,
`with_history_lock_timeout` and PostgreSQL's session or script `lock_timeout`
also apply, and the shortest active bound wins. If a SQL script has committed a
prefix that may have persisted database effects, including a prefix of read-only
autocommit statements, the final history write temporarily sets `lock_timeout`
to 0. Neither `with_lock_wait_timeout` nor `with_history_lock_timeout` bounds
that final lock wait, so an operator should expect the runner can wait
indefinitely for the history lock. `with_history_lock_timeout` bounds the waits
for locks Schemalane takes on the history relation (`ACCESS SHARE`, `SHARE UPDATE
EXCLUSIVE` or `ACCESS EXCLUSIVE`), except the history write after a migration's
effects have committed. The CLI exposes it as `--history-lock-timeout`, which requires
`--allow-delegated-history-owner`, but does not expose `with_lock_wait_timeout`.

The `--history-lock-timeout` value uses PostgreSQL duration syntax: a number
with an optional unit (`us`, `ms`, `s`, `min`, `h`, or `d`). A bare number means
milliseconds, and `0` means no timeout. For example,
`--history-lock-timeout 5s`. The CLI accepts digits with at most one decimal
point; it rejects a missing number, multiple decimal points, and units outside
that list.

`up_with_hooks` checks its `CancelToken` while waiting for the advisory lock and
for history-table locks that can still give up. A cancellation ends a watched
history wait between lock-timeout slices and returns `Cancelled`; it does not
wait for the configured deadline.

### 5.2 ClickHouse

ClickHouse `up`, `fresh` and `repair` require a database-wide, on-disk catalog marker.
Only a runner that successfully creates and verifies the reserved marker may
write. It holds the marker across the entire operation, regardless of the
configured history table. It drops the marker once every submitted write has
a confirmed outcome and the run has settled. Release completes after a successful
response and a verified catalog read showing the runner's marker table UUID is
gone. Another runner may already have acquired the reserved name with a new UUID.
If the original UUID persists or the read is inconclusive, report an unconfirmed
release and stop for reconciliation without retrying the drop. Cancellation or
ambiguous writes before release leave the marker for operator reconciliation.
Every write, including release,
requires the verified work session. The marker records the run ID and
`serverUUID()`. Every marker access checks both the recorded and configured UUID.
Changing the endpoint cannot change the configured UUID. A server replacement
requires fencing and state reconciliation before an operator changes the UUID.
The backend also refuses a
target database that is not Atomic and any replicated history or marker table.
Stale markers are never expired or stolen automatically. After host or storage
failure, reconcile the catalog and history before re-enabling migration jobs. See the [ClickHouse design](plans/designs/clickhouse.md).

## 6. History Table (Flyway-Compatible)

Default PostgreSQL fully-qualified table name:

- `"public"."flyway_schema_history"` (schema configurable)

### 6.1 DDL

```sql
CREATE TABLE "public"."flyway_schema_history" (
    "installed_rank" INTEGER NOT NULL,
    "version" VARCHAR(50),
    "description" VARCHAR(200) NOT NULL,
    "type" VARCHAR(20) NOT NULL,
    "script" VARCHAR(1000) NOT NULL,
    "checksum" INTEGER,
    "installed_by" VARCHAR(100) NOT NULL,
    "installed_on" TIMESTAMP NOT NULL DEFAULT now(),
    "execution_time" INTEGER NOT NULL,
    "success" BOOLEAN NOT NULL,
    CONSTRAINT "flyway_schema_history_pk" PRIMARY KEY ("installed_rank")
);

CREATE INDEX "flyway_schema_history_s_idx"
    ON "public"."flyway_schema_history" ("success");
```

Schemalane checks for the history table and its success index before issuing
DDL. Initialization requires the appropriate creation privileges only when an
object is missing. A new table and its success index are created in one
transaction, and the table is validated before that transaction commits.

### 6.2 Write Semantics

History operations require an ordinary, non-inherited table without partitions.
Every mode checks the canonical column, default, constraint, and index
definitions above. Foreign keys to or from the table, and any trigger, are
rejected for the owner and for a delegated role. The history schema must be
owned by the effective role, a superuser, or the database owner, including
through `pg_database_owner`. Ordinary history operations with the effective
role as table owner allow other roles to have `CREATE` on the schema. With
explicit delegation, only the schema owner and effective role may have
`CREATE`, including through membership. Deferred operations require the
effective role to own the table and impose the schema restrictions in §2.4.
History bookkeeping resolves names against PostgreSQL's catalogs. `up` and
`fresh` add the trusted schema to the migration search path for user SQL.
Another role, including `PUBLIC`, may have table or column `SELECT` on
history. Other table and column privileges, and a grant option on any
privilege, may be granted only to the owner and the effective role. No login
role other than the owner, a superuser, a role that can `SET ROLE` to a superuser, or a
role that inherits or can `SET ROLE` to the effective role may inherit or `SET
ROLE` to the owner or to any non-superuser role holding such privileges
(before PostgreSQL 16, be a member of it). This includes predefined roles such as
`pg_write_all_data` and `pg_maintain`, and roles reached through intermediate
groups. A group owner whose other members can log in is refused. The lock follows the table's owner, not the opt-in flag.
A history table owned by
the effective role is read under `ACCESS SHARE`, so `status`, `validate` and
`plan_up` also work on a hot standby, and is written under `SHARE UPDATE
EXCLUSIVE`. An `up` with nothing to repair takes no history lock; only the
index repair takes `SHARE UPDATE EXCLUSIVE`. Before every history
lock request, a catalog-only check refuses a relation the effective role may not trust,
so a foreign owner or grantee cannot park a conflicting lock first. A superuser owner,
or one the effective role can assume, is rejected before any lock is requested
unless delegation is enabled, and with delegation
its history is read and written under `ACCESS EXCLUSIVE`, held through validation
and use. That lock conflicts with `ACCESS SHARE`, so an open `SELECT` on the
history table delays the migration until the reader finishes unless
`history_lock_timeout` is set. That timeout also bounds the waits for the other
history-lock modes, except the history write after a migration's effects have
committed. The value is a PostgreSQL `lock_timeout`
interval. On expiry Schemalane returns an error naming each backend pid that
still holds the lock, or the prepared transaction gid when that transaction
holds it, rolls the history transaction back, and leaves history unchanged. It
restores the previous `lock_timeout` before later statements in the same
transaction. A non-transactional SQL migration and a Rust migration write their
history row after they ran. Schemalane takes and releases the lock before such a
migration, so a holder stops the run before any effect. After setup succeeds,
the history write waits for the lock without a timeout. During setup,
Schemalane checks the connection's transaction state, starts a transaction,
and sets `lock_timeout`, `statement_timeout`,
`idle_in_transaction_session_timeout`, and `transaction_timeout` when
available, to 0 with `SET LOCAL`. Inherited timeouts can interrupt setup before
the resets take effect.

If a SQL script commits possible database effects before its final
transaction, the final history lock wait ignores both the delegated bound and
the active `lock_timeout`. An empty or session-only prefix keeps the bound.
Schemalane restores `lock_timeout` after acquiring the lock. Other timeouts
still apply, and the final script transaction contains the history row.

If a successful executor leaves an open transaction or the state check fails,
`MigrationEffectsUnknown` identifies the migration and requires reconciliation
of its effects and history before a retry or a history insert. If writing
history fails before COMMIT after the state check succeeds,
`AppliedNotRecorded` reports the expected values for the missing row. The
configured name in that error does not attest to the table's binding. When
Schemalane cannot confirm the outcome of history COMMIT, `HistoryCommitUnknown`
also reports the table identity observed under lock before COMMIT.

Stop other migration runners before recovery. On a fresh trusted connection,
lock the original table and revalidate its identity, owner, schema binding, and
canonical structure. Restore the original trusted relation first if the write
rejected its binding. If you cannot establish the original binding, stop and
reconcile the database. Keep an exact matching successful row at the expected
rank. Record the expected row only when its rank, its version, and every
later rank are absent. Hold the lock through any recording. A conflicting row
or later rank requires reconciliation before the next `up`.

PostgreSQL 17 and newer accept `MAINTAIN` for this
lock, while earlier versions require `UPDATE`, `DELETE`, or `TRUNCATE` for a
delegated role. The role also needs `USAGE` on the schema and the privileges for
its history operation.

These ownership rules take effect in Schemalane 0.5.0. An existing canonical
0.4.0 history table can be reused in place. A separate login can `SET ROLE` to
the history owner on every connection or opt in to delegated ownership for
ordinary migration operations. No `CREATE` privilege is required to reuse an
existing schema, history table, and success index. See the
[0.4.0 to 0.5.0 upgrade guide](README.md#upgrading-from-040-to-050).

A successful migration inserts one row with:

- next `installed_rank`
- migration metadata (`version`, `description`, `type`, `script`)
- `checksum`
- `installed_by`
- `execution_time` in milliseconds
- `success = true`

Transactional SQL, and a Rust migration that runs in a transaction, commit that row with the migration. If PostgreSQL rolls the transaction back, including when `lock_timeout` or `statement_timeout` aborts it, Schemalane leaves no history row for the attempt and returns the error. The next `up` retries that migration.

A non-transactional SQL migration, and a Rust migration that does not use a transaction, inserts `success = false` after the failure. Statements before the failure may already have committed. That failed row blocks a later `up`, `validate`, or `fresh` with exit code 4.

On PostgreSQL, `repair` deletes every history row with `success = false`, leaves `installed_rank` gaps, and does not change application objects or successful rows. It does not realign checksums or mark missing migrations deleted. After `repair`, the next `up` retries a removed migration. A failed row already stored in an older history table still blocks until `repair` removes it.

Failed rows are surfaced in `status`.

### 6.3 Checksum Algorithm

`checksum` is a Flyway-compatible CRC-32 (IEEE polynomial) over the migration content:

- Read content as UTF-8.
- Iterate by line, splitting on `\n` or `\r\n` (matches `BufferedReader.readLine()`).
- Update the CRC-32 with each line's UTF-8 bytes; **do not** include the line terminator.
- Take the resulting `u32` and reinterpret its bit pattern as a signed `i32` (matches Java's `(int) crc32.getValue()`).

This produces byte-identical `checksum` values to Flyway for SQL files that don't contain lone `\r` characters or BOMs.

### 6.4 ClickHouse history

The ClickHouse history lives in a MergeTree table in the target database. It uses
the same default table name, Flyway columns, rank ordering, and checksum
algorithm. Reads and writers validate the table layout. One unsuccessful row
records the start of a version. The runner confirms the synchronous insert
before executing any SQL and confirms the synchronous success update after all
statements. The history table is created with `fsync_after_insert`, `fsync_part_directory`, `min_rows_to_fsync_after_merge = 1` and `number_of_free_entries_in_pool_to_execute_mutation = 0`, so that a mutated part is durable and the success update is not postponed by a busy background pool. Every open validates the engine, columns, sorting key and these settings, and refuses a table or column TTL. The runner pins synchronous execution settings for all writes.
If the success mutation returns an error or its acknowledgement is uncertain,
the runner retains the catalog marker until the mutation has settled on the
server.

`status` reports an unsuccessful row and `validate` fails with exit code 4.
An ordinary `up` can replay a started migration at its original rank only
when its unchanged versioned file declares `-- schemalane: repeat-safe` on
the first nonblank line, the schema and history are reconciled after any
ambiguous execution, and no later rank exists. The declaration is covered
by the checksum and promises safe execution from any applied prefix.
`repair` on ClickHouse acquires the marker and deletes the one trailing unsuccessful row, only when it is the single unsuccessful row and has the highest rank. It synchronously deletes that row, waits for the mutation to settle, rereads the history and releases the marker. It refuses any other history shape, a held marker, or a later rank. It does not change application objects or successful rows and does not undo the applied prefix. After `repair` the version is pending again and the next `up` runs the file from its first statement, so statements that already ran (`INSERT`, `ALTER … UPDATE`, `DELETE`) would apply twice and `CREATE` statements would fail. The operator must reverse the prefix, or edit the file to remove the statements that already ran; the edit gives the file a new checksum, which is allowed because the version is pending. `repair` requires `--confirm yes` to attest that the prefix is reconciled, and prints the failed row and, when the local file matches the row's checksum, each statement with its ordinal and whether it is safe to run twice. The design note gives the manual procedure for when `repair` cannot run. A running migration is not a failed one: while a marker is present, `status` reports the trailing unsuccessful row as `InProgress` with the marker's run ID and `validate` exits 1. With no marker the row is `Failed` and `validate` exits 4.

## 7. Status State Model

`status` evaluates local migrations and history rows into these states:

- `Success`:
  - Applied row exists with `success = true`
  - Checksum matches current local migration
- `Pending`:
  - Local migration not present in successful history rows
  - Its version is above any applied baseline
  - Its version is not below the highest successfully applied version
- `Failed`:
  - History row exists with `success = false`
- `InProgress` (ClickHouse only):
  - Trailing history row with `success = false` while the reserved catalog marker exists
  - Only the trailing row; an unsuccessful row that is not the trailing one is `Failed` even while the marker exists
  - Reports the marker's run ID; a live runner or a stale marker both look like this
- `Missing`:
  - Successful versioned history row has no corresponding local migration
  - Its version is absent, unparseable, or not newer than the highest local version
  - `BASELINE`, `SCHEMA`, and `DELETED` rows are not missing
- `ChecksumMismatch`:
  - Successful history row exists for same migration identity, checksum differs
- `Future`:
  - Successful versioned history row has no corresponding local migration
  - Its type is a versioned migration, not `BASELINE`, `SCHEMA`, or `DELETED`
  - Its version is newer than every local migration
  - With no local versioned migration, every parseable applied version of a versioned migration is future
- `BelowBaseline`:
  - Local version is less than or equal to the highest successful numeric `BASELINE` version
  - No successful history row exists for that script
  - The file is not applied
- `Ignored`:
  - Local version is below the highest successfully applied versioned migration
  - No successful history row exists for that script
  - A baseline does not already cover the version
  - The file is not applied
  - `validate` and `up` fail with exit code 2
- `Baseline`:
  - Successful history row of type `BASELINE`
  - Not drift, and not a migration to apply

### 7.1 Drift Definition

Drift is any migration in:

- `Missing`
- `ChecksumMismatch`

`Future`, `BelowBaseline`, `Baseline`, and `Ignored` are not drift. `Ignored` still
fails `validate` and `up` with exit code 2. A failed history row is still invalid
when its version is newer than the local set, with exit code 4. Flyway OSS 13.13.0
exits 0 and warns for that failed future row. Schemalane refuses it because the
failed row means the migration did not succeed.

## 8. Exit Codes

- `0`: success
- `1`: runtime/config/database error
- `2`: migration validation error
- `3`: drift detected (`Missing` or `ChecksumMismatch`)
- `4`: failed migration present (`success = false`)
- `5`: pending migrations found with `--fail-on-pending`
- `6`: destructive guard violation (`fresh` without `--confirm yes`)
- `7`: migration mixes transactional and non-transactional statements
- `8`: a plain `up` or its dry run found pending deferred statements

## 9. `fresh` Semantics

`fresh` is destructive and requires `--confirm yes` in non-interactive contexts;
interactive terminals prompt for confirmation.

### 9.1 PostgreSQL

Execution sequence:

1. Discover migrations and validate their metadata and Rust executor registration.
2. Acquire the target's advisory lock.
3. Check the existing schema and history against §6.2, and check the deferred
   namespace restrictions in deferred mode. If the schema has no history
   table to lock, only the schema owner and effective role may have `CREATE`.
   A failed check leaves the schema in place. Otherwise drop it with `CASCADE`
   and recreate it empty. Recreating the schema resets ownership and ACLs to
   those established by the migration connection.
4. Recreate `flyway_schema_history`.
5. Apply every migration; SQL parsing and transaction-mode gates run as each migration
   is prepared for execution.
6. Release the advisory lock (or close the detached session on failure/cancellation).

`fresh` never drops the PostgreSQL database itself.

### 9.2 ClickHouse

ClickHouse `fresh` keeps the target database and its catalog marker in place.
Under the same lock as `up`, validate history and preflight every file and
target object. Synchronously drop only supported objects and migration history
inside the dedicated database. Confirm each target is absent in the verified
catalog before proceeding. Recreate history and apply the files only after
all drops, including the history drop, pass this check.
Refuse unsupported or external dependencies, including objects in other
databases that read the target database, and unfinished history before any
drop. If cleanup starts and the command fails, retain the marker for explicit
recovery. Views, dictionaries and tables drop in the topological order of the
dependencies that `system.tables` reports. A cycle or a dependency outside the
database refuses the command before any drop. The [ClickHouse design](plans/designs/clickhouse.md) lists supported
objects.

## 10. Programmatic API

The PostgreSQL programmatic engine is `schemalane_core::SchemalaneMigrator`. Construct a
`SchemalaneConfig`, create the migrator, then pass a
`&deadpool_postgres::Pool` to `up`, `status`, or `fresh`:

```rust
let config = schemalane_core::SchemalaneConfig::new()
    .with_schema("public")
    .with_migrations_dir("./migrations");
let migrator = schemalane_core::SchemalaneMigrator::new(config);
let report = migrator.up(&pool).await?;
```

`up_with_observer` and `fresh_with_observer` accept a `MigrationObserver` for
run, migration, and SQL-statement lifecycle events. Rust migrations are
registered with `register_rust_migration` and a `RustMigrationExecutor`.
`init_migration_project(&Path, force)` scaffolds embedded-crate mode, whose
generated entry point uses `schemalane_macros::embed_migrations!` and
`schemalane_cli::EmbeddedRunner`.

For bulk loading, `up_deferred` and `fresh_deferred` accept a `DeferPolicy`;
`apply_deferred` accepts `ApplyDeferredOptions`, while `deferred_status` and
`verify_deferred` report progress and catalog state. The default policy defers
non-unique indexes and foreign keys.

Transactional SQL migrations commit their successful history row atomically
with their SQL. A rolled-back transactional migration leaves no failed history
row, so the next run retries it. Non-transactional SQL and Rust migrations
record a failed history row after execution and therefore have at-least-once
semantics; those migrations must be idempotent. `repair` removes failed history
rows without changing application objects.

`up_with_hooks` adds caller control to one run: `MigrationHooks::before_migration`
runs before a migration starts and `before_commit` runs inside its transaction
after the history row, immediately before `COMMIT`; an error from either refuses
the migration and rolls it back. The hooks and the migration events carry the
backend pid of the migration session. A `CancelToken` stops the run
before the next statement and, through `pg_cancel_backend` on a second pool
connection reserved for the run, cancels a running statement. See `plans/designs/run-control.md`.

All four PostgreSQL usage modes (crate, embedded, CLI, and programmatic) share
this core engine. The ClickHouse core facade shares discovery and reports,
and owns its HTTP connection and write guard. Rustdoc owns exact signatures.
This specification owns behavior.
