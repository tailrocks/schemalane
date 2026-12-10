use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Clone)]
#[non_exhaustive]
/// Configuration for one migration target and migration source directory.
pub struct SchemalaneConfig {
    /// `PostgreSQL` schema managed by this migrator.
    pub schema: String,
    /// Unqualified history-table name created inside `schema`.
    pub history_table: String,
    /// Trust an exact Schemalane history table owned by a superuser, or by a role the effective
    /// role can `SET ROLE` to (is a member of, before PostgreSQL 16). Deferred operations still
    /// require the effective role to own the table.
    pub allow_delegated_history_owner: bool,
    /// PostgreSQL `lock_timeout` for the waits a run takes on the history relation, except the
    /// history write after a migration's effects have committed, which is unbounded.
    ///
    /// `None` preserves the server or session `lock_timeout`. A value such as
    /// `500ms` overrides it only during that lock wait. Schemalane restores the
    /// previous `lock_timeout` before later statements in the same transaction.
    pub history_lock_timeout: Option<String>,
    /// Longest a run waits for the migration advisory lock, and for a history-table lock
    /// before its migration commits. `None` waits without a bound.
    pub lock_wait_timeout: Option<Duration>,
    /// Directory containing versioned `.sql` and `.rs` migration files.
    pub migrations_dir: PathBuf,
    /// Optional value stored in history rows; defaults to the database user.
    pub installed_by: Option<String>,
    /// Optional advisory-lock key; derived from schema and table when absent.
    pub advisory_lock_id: Option<i64>,
}

impl Default for SchemalaneConfig {
    fn default() -> Self {
        Self {
            schema: "public".to_owned(),
            history_table: "flyway_schema_history".to_owned(),
            allow_delegated_history_owner: false,
            history_lock_timeout: None,
            lock_wait_timeout: None,
            migrations_dir: PathBuf::from("./migrations"),
            installed_by: None,
            advisory_lock_id: None,
        }
    }
}

impl SchemalaneConfig {
    /// Returns the default configuration.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets the managed `PostgreSQL` schema.
    #[must_use]
    pub fn with_schema(mut self, value: impl Into<String>) -> Self {
        self.schema = value.into();
        self
    }
    /// Sets the schema-history table name.
    #[must_use]
    pub fn with_history_table(mut self, value: impl Into<String>) -> Self {
        self.history_table = value.into();
        self
    }
    /// Opt in, outside deferred mode, to a canonical history table owned by a superuser or by a
    /// role the effective role can `SET ROLE` to.
    #[must_use]
    pub const fn with_allow_delegated_history_owner(mut self, value: bool) -> Self {
        self.allow_delegated_history_owner = value;
        self
    }
    /// Bounds the waits for locks a run takes on the history relation, except the history write
    /// after a migration's effects have committed, which is unbounded.
    ///
    /// `value` is a PostgreSQL `lock_timeout` interval, for example `500ms`.
    /// An empty string clears the bound. PostgreSQL treats `0` as no timeout.
    /// When the wait expires, the error names the backend that still holds the
    /// lock, or the prepared transaction gid when that transaction holds it.
    #[must_use]
    pub fn with_history_lock_timeout(mut self, value: Option<String>) -> Self {
        self.history_lock_timeout = value.and_then(|timeout| {
            let timeout = timeout.trim().to_owned();
            (!timeout.is_empty()).then_some(timeout)
        });
        self
    }
    /// Bounds how long a run waits for a lock another session holds.
    ///
    /// The bound covers the migration advisory lock, and every history-table lock a run
    /// takes before its migration can commit (loading history, and the write lock a
    /// transactional migration takes). A write that follows committed work, such as the
    /// history row of a non-transactional migration, never gives up, because the database
    /// has already changed. When the wait expires the run stops with
    /// [`SchemalaneError::LockWaitTimeout`](crate::SchemalaneError::LockWaitTimeout), which
    /// names the blocking backend. A transactional migration rolls back and leaves no row.
    /// A bound set with [`SchemalaneConfig::with_history_lock_timeout`], or by the
    /// server's own `lock_timeout`, applies as well, and the shortest one wins.
    #[must_use]
    pub const fn with_lock_wait_timeout(mut self, value: Option<Duration>) -> Self {
        self.lock_wait_timeout = value;
        self
    }
    /// Sets the migration source directory.
    #[must_use]
    pub fn with_migrations_dir(mut self, value: impl Into<PathBuf>) -> Self {
        self.migrations_dir = value.into();
        self
    }
    /// Sets the identity recorded for newly applied migrations.
    #[must_use]
    pub fn with_installed_by(mut self, value: Option<String>) -> Self {
        self.installed_by = value;
        self
    }
    /// Overrides the derived `PostgreSQL` advisory-lock key.
    #[must_use]
    pub const fn with_advisory_lock_id(mut self, value: Option<i64>) -> Self {
        self.advisory_lock_id = value;
        self
    }
}
