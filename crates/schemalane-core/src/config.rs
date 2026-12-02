use std::path::PathBuf;

#[derive(Debug, Clone)]
#[non_exhaustive]
/// Configuration for one migration target and migration source directory.
pub struct SchemalaneConfig {
    /// `PostgreSQL` schema managed by this migrator.
    pub schema: String,
    /// Unqualified history-table name created inside `schema`.
    pub history_table: String,
    /// Permit an exact Schemalane history table owned by a different effective role.
    pub allow_delegated_history_owner: bool,
    /// PostgreSQL `lock_timeout` for the delegated history `ACCESS EXCLUSIVE` lock.
    ///
    /// `None` preserves the server or session `lock_timeout`. A value such as
    /// `500ms` overrides it only during that lock wait. Schemalane restores the
    /// previous `lock_timeout` before later statements in the same transaction.
    pub history_lock_timeout: Option<String>,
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
    /// Opt in to using a canonical history table owned by another role outside deferred mode.
    #[must_use]
    pub const fn with_allow_delegated_history_owner(mut self, value: bool) -> Self {
        self.allow_delegated_history_owner = value;
        self
    }
    /// Bounds the delegated history `ACCESS EXCLUSIVE` lock.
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
