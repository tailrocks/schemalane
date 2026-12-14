use thiserror::Error;

/// Values a successful history row must contain. PostgreSQL assigns its timestamp.
#[derive(Debug)]
pub struct ExpectedHistoryRow {
    /// Rank allocated to the migration.
    pub installed_rank: i32,
    /// Migration version.
    pub version: String,
    /// Migration description.
    pub description: String,
    /// History type, such as `SQL` or `RUST`.
    pub migration_type: String,
    /// Migration filename.
    pub script: String,
    /// Source checksum, if recorded for this type of migration.
    pub checksum: Option<i32>,
    /// Role that ran the migration.
    pub installed_by: String,
    /// Migration execution time in milliseconds.
    pub execution_time: i32,
}

/// History table binding observed while the migration session held its lock.
#[derive(Debug)]
pub struct HistoryRelationIdentity {
    /// Qualified table name.
    pub relation: String,
    /// OID of the table.
    pub oid: u32,
    /// OID of the schema.
    pub namespace: u32,
    /// Owner role name.
    pub owner: String,
}

#[derive(Debug, Error)]
#[non_exhaustive]
/// Errors produced by configuration, validation, execution, and CLI delegation.
pub enum SchemalaneError {
    /// A verified `ClickHouse` request or catalog check failed.
    #[error("ClickHouse migration failed: {0}")]
    ClickHouse(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// A migration source or scaffold file could not be read or written.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    /// `PostgreSQL` rejected a connection, query, transaction, or protocol operation.
    #[error("Database error: {0}")]
    Db(#[from] tokio_postgres::Error),
    /// The role cannot create a missing schema, history table, or history index.
    #[error("missing {privilege} privilege to create {object}: {message}")]
    InsufficientPrivilege {
        /// Privilege `PostgreSQL` required for the missing object.
        privilege: &'static str,
        /// Schema, history table, or index that was absent.
        object: String,
        /// `PostgreSQL` message that reported the denial.
        message: String,
        /// `PostgreSQL` error that reported the denial.
        #[source]
        source: tokio_postgres::Error,
    },
    /// A history relation lock was not granted within the configured history lock timeout.
    #[error("timed out after {timeout} waiting for {mode} on {relation}; blocked by {blocked_by}")]
    HistoryLockTimeout {
        /// History relation that could not be locked.
        relation: String,
        /// Lock mode requested for that relation.
        mode: &'static str,
        /// Configured `lock_timeout` value.
        timeout: String,
        /// Blocking backend pid, or the prepared transaction gid when it has no pid.
        blocked_by: String,
        /// `PostgreSQL` error that reported the timeout.
        #[source]
        source: tokio_postgres::Error,
    },
    /// A lock was not granted within the configured lock-wait timeout.
    #[error("timed out after {timeout:?} waiting for {lock}; blocked by {blocked_by}")]
    LockWaitTimeout {
        /// The lock that stayed ungranted, such as the migration advisory lock or a history relation lock.
        lock: String,
        /// Configured [`SchemalaneConfig::lock_wait_timeout`](crate::SchemalaneConfig::lock_wait_timeout).
        timeout: std::time::Duration,
        /// Blocking backend pid, or the prepared transaction gid when it has no pid.
        blocked_by: String,
    },
    /// A connection could not be acquired from the configured pool.
    #[error("Pool error: {0}")]
    Pool(#[from] deadpool_postgres::PoolError),
    /// Migration input failed validation before execution.
    #[error("Validation error: {0}")]
    Validation(String),
    /// Migrator or database connection configuration is invalid.
    #[error("Configuration error: {0}")]
    Config(String),
    /// An internal invariant or serialization operation failed.
    #[error("Internal error: {0}")]
    Internal(String),
    /// Local migrations disagree with applied schema history.
    #[error("Drift detected: {0}")]
    Drift(String),
    /// The latest history row for at least one migration records failure.
    #[error("Failed migration found in history: {0}")]
    FailedHistory(String),
    /// `PostgreSQL` failed while executing a named migration.
    #[error("Migration execution failed for {script}: {source}")]
    MigrationExecution {
        /// Migration filename being executed.
        script: String,
        /// `PostgreSQL` error that stopped execution.
        #[source]
        source: tokio_postgres::Error,
    },
    /// A successful executor returned without a confirmed final transaction state.
    #[error(
        "migration {script} (version {version}) may have committed changes: {source}. Reconcile its database effects and history on a new connection before rerunning it or recording success."
    )]
    MigrationEffectsUnknown {
        /// Version reported by the migration.
        version: String,
        /// Filename of the migration that ran.
        script: String,
        /// Open transaction diagnosis or transaction-state probe failure.
        #[source]
        source: Box<SchemalaneError>,
    },
    /// A migration ran and committed, but writing its history row failed.
    #[error(
        "migration {script} (version {version}) was applied but its history row was not recorded: {source}. Do not run it again. Stop other migration runners. On a fresh trusted connection, establish and revalidate the original history table {relation} under lock. Record the missing successful row only if its rank, its version, and every later rank are absent. Expected values: {expected:?}",
        script = .expected.script,
        version = .expected.version
    )]
    AppliedNotRecorded {
        /// Configured table name. This does not attest to its current binding or trust.
        relation: String,
        /// Values for the missing successful row.
        expected: Box<ExpectedHistoryRow>,
        /// Why the history write failed.
        #[source]
        source: Box<SchemalaneError>,
    },
    /// The migration ran, but the result of committing its history row is unknown.
    #[error(
        "migration {script} (version {version}) was applied, but its history COMMIT was not confirmed: {source}. Do not run the migration again. Stop other migration runners. On a fresh trusted connection, revalidate the original history table under lock against {relation:?}. Compare its expected rank and version. Keep an exact matching successful row. Record the missing row only if that rank, that version, and every later rank are absent. Reconcile conflicting history before proceeding. Expected values: {expected:?}",
        script = .expected.script,
        version = .expected.version
    )]
    HistoryCommitUnknown {
        /// Table identity observed before the unconfirmed commit.
        relation: HistoryRelationIdentity,
        /// Values for the expected successful row.
        expected: Box<ExpectedHistoryRow>,
        /// Error received while awaiting the history COMMIT result.
        #[source]
        source: tokio_postgres::Error,
    },
    /// A nontransactional migration failed and its failure could not be recorded.
    #[error("{migration} (could not confirm the failed history row: {history})")]
    FailedHistoryWrite {
        /// The error from executing the migration.
        #[source]
        migration: Box<SchemalaneError>,
        /// The error from attempting to record that failure.
        history: Box<SchemalaneError>,
    },
    /// One SQL file mixes statements that require incompatible transaction modes.
    #[error(
        "Detected both transactional and non-transactional statements within the same migration {script} (line {line})"
    )]
    MixedStatements {
        /// Migration filename containing the incompatible statement.
        script: String,
        /// One-based source line of the incompatible statement.
        line: u64,
    },
    /// Destructive `fresh` execution was requested without explicit confirmation.
    #[error("`fresh` requires --confirm yes")]
    FreshRequiresConfirm,
    /// A pending-migration gate was enabled and pending migrations exist.
    #[error("Pending migrations found ({0})")]
    PendingMigrations(usize),
    /// A caller hook refused the migration; its transaction, if any, was rolled back.
    #[error("Migration {script} refused by a hook: {source}")]
    HookRefused {
        /// Migration filename the hook refused.
        script: String,
        /// Error the hook returned.
        #[source]
        source: crate::HookError,
    },
    /// The run's cancellation token fired; the running migration, if any, was rolled back.
    #[error("Cancelled after applying {applied} migration(s)")]
    Cancelled {
        /// Migrations this run had already committed.
        applied: usize,
    },
    /// A plain run was requested while deferred statements are still pending.
    #[error(
        "{0} deferred statement(s) are pending; run `migrate apply-deferred` first or keep using `migrate up --defer`"
    )]
    DeferredPending(usize),
    /// An embedded migration-crate subprocess returned a nonzero exit code.
    #[error("migration crate command exited with code {code}")]
    Delegated {
        /// Exit code returned by the delegated process.
        code: i32,
    },
}

impl SchemalaneError {
    /// Returns the stable process exit code assigned by the specification.
    #[allow(clippy::match_same_arms)]
    pub const fn exit_code(&self) -> i32 {
        match self {
            Self::Validation(_) => 2,
            Self::Config(_)
            | Self::Internal(_)
            | Self::InsufficientPrivilege { .. }
            | Self::HistoryLockTimeout { .. }
            | Self::LockWaitTimeout { .. } => 1,
            Self::Drift(_) => 3,
            Self::FailedHistory(_) => 4,
            Self::PendingMigrations(_) => 5,
            Self::FreshRequiresConfirm => 6,
            Self::MixedStatements { .. } => 7,
            Self::DeferredPending(_) => 8,
            Self::Delegated { code } => *code,
            _ => 1,
        }
    }
}
