use thiserror::Error;

#[derive(Debug, Error)]
#[non_exhaustive]
/// Errors produced by configuration, validation, execution, and CLI delegation.
pub enum SchemalaneError {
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
    /// The delegated history `ACCESS EXCLUSIVE` lock was not granted in time.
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
        "migration {script} (version {version}) was applied but its history row was not recorded: {source}. Do not run it again. Record it with: {recovery}"
    )]
    AppliedNotRecorded {
        /// Version of the migration whose effects are applied.
        version: String,
        /// Migration filename whose effects are applied.
        script: String,
        /// SQL that records the row, to run as the history owner or the migration role.
        recovery: String,
        /// Why the history write failed.
        #[source]
        source: Box<SchemalaneError>,
    },
    /// The migration ran, but the result of committing its history row is unknown.
    #[error(
        "migration {script} (version {version}) was applied, but its history COMMIT was not confirmed: {source}. Do not run the migration again. Stop other migration runners. On a fresh trusted connection, run {verification} and compare the result with the expected values in {recovery}. Keep an exact matching row. If no rows are returned, run the recovery statement. If any row differs or a later rank exists, reconcile history before proceeding."
    )]
    HistoryCommitUnknown {
        /// Version of the applied migration.
        version: String,
        /// Filename of the applied migration.
        script: String,
        /// SQL that reads the expected rank, any later ranks, and rows of this version.
        verification: String,
        /// SQL that writes the expected row only while those rows are absent.
        recovery: String,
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
            | Self::HistoryLockTimeout { .. } => 1,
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
