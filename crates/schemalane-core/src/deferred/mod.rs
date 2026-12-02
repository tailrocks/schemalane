//! Deferred indexes and foreign keys for bulk-load workflows.
//!
//! [`SchemalaneMigrator::up_deferred`](crate::SchemalaneMigrator::up_deferred) applies the
//! migrations like `up`, except that statements matching a [`DeferPolicy`] (secondary
//! indexes, foreign keys, and, when asked, primary keys, unique constraints, and unique
//! indexes) are recorded in a sidecar table instead of executed. After the bulk load,
//! [`SchemalaneMigrator::apply_deferred`](crate::SchemalaneMigrator::apply_deferred)
//! executes them. Migration files and their Flyway checksums are unchanged, and the
//! `flyway_schema_history` rows are identical to those of a plain `up`.

mod api;
mod classify;
mod comments;
mod names;
mod run;
mod store;

use serde::Serialize;

pub(crate) use classify::{entries_to_flush, set_must_flush};
pub(crate) use comments::supersede_comment;
pub(crate) use run::{CallerTransaction, Deferral, Prepared, has_event_triggers, matches_origin};
pub(crate) use store::DeferredRepository;

use crate::SchemalaneError;

/// Which statements of a migration are deferred.
///
/// A comment on a deferred index, foreign key, primary key, or unique constraint can
/// also be deferred when both statements appear in the same migration. Omitted index and
/// foreign-key names are chosen with PostgreSQL's rules when the statement is recorded.
/// Primary keys and `UNIQUE` constraints run in migration order unless their flags are
/// set. `CHECK` and exclusion constraints always run in migration order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[allow(clippy::struct_excessive_bools)] // Each field is one independent deferral flag.
pub struct DeferPolicy {
    /// Defer `CREATE INDEX` (non-unique).
    pub secondary_indexes: bool,
    /// Defer `CREATE UNIQUE INDEX`. Off by default: a unique index can be load-bearing
    /// (`ON CONFLICT` arbiter) and rejects bad rows during the load.
    pub unique_indexes: bool,
    /// Defer `ALTER TABLE ... ADD FOREIGN KEY` and the inline foreign keys of
    /// `CREATE TABLE` and `ALTER TABLE ... ADD COLUMN`.
    pub foreign_keys: bool,
    /// Defer `PRIMARY KEY` constraints. Off by default. Apply builds a unique index
    /// for the whole table, then adds the constraint with `USING INDEX`.
    pub primary_keys: bool,
    /// Defer `UNIQUE` constraints. Off by default. Applied the same way as primary keys.
    pub unique_constraints: bool,
}

impl DeferPolicy {
    /// Defers non-unique indexes and foreign keys.
    #[must_use]
    pub const fn secondary_indexes_and_foreign_keys() -> Self {
        Self {
            secondary_indexes: true,
            unique_indexes: false,
            foreign_keys: true,
            primary_keys: false,
            unique_constraints: false,
        }
    }

    /// Defers nothing; a deferred run with this policy equals a plain `up`.
    #[must_use]
    pub const fn none() -> Self {
        Self {
            secondary_indexes: false,
            unique_indexes: false,
            foreign_keys: false,
            primary_keys: false,
            unique_constraints: false,
        }
    }

    /// Also defers (or stops deferring) `CREATE UNIQUE INDEX`.
    #[must_use]
    pub const fn with_unique_indexes(mut self, value: bool) -> Self {
        self.unique_indexes = value;
        self
    }

    /// Sets whether non-unique indexes are deferred.
    #[must_use]
    pub const fn with_secondary_indexes(mut self, value: bool) -> Self {
        self.secondary_indexes = value;
        self
    }

    /// Sets whether foreign keys are deferred.
    #[must_use]
    pub const fn with_foreign_keys(mut self, value: bool) -> Self {
        self.foreign_keys = value;
        self
    }

    /// Sets whether `PRIMARY KEY` constraints are deferred.
    #[must_use]
    pub const fn with_primary_keys(mut self, value: bool) -> Self {
        self.primary_keys = value;
        self
    }

    /// Sets whether `UNIQUE` constraints are deferred.
    #[must_use]
    pub const fn with_unique_constraints(mut self, value: bool) -> Self {
        self.unique_constraints = value;
        self
    }
}

impl Default for DeferPolicy {
    fn default() -> Self {
        Self::secondary_indexes_and_foreign_keys()
    }
}

/// What a deferred statement creates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DeferredKind {
    /// A non-unique index.
    Index,
    /// A unique index.
    UniqueIndex,
    /// A foreign-key constraint.
    ForeignKey,
    /// A primary-key constraint, built as a unique index and then promoted.
    PrimaryKey,
    /// A unique constraint, built as a unique index and then promoted.
    UniqueConstraint,
    /// A comment on a deferred index.
    IndexComment,
    /// A comment on a deferred foreign key.
    ForeignKeyComment,
    /// A comment on a deferred primary key.
    PrimaryKeyComment,
    /// A comment on a deferred unique constraint.
    UniqueConstraintComment,
}

impl DeferredKind {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Index => "INDEX",
            Self::UniqueIndex => "UNIQUE_INDEX",
            Self::ForeignKey => "FOREIGN_KEY",
            Self::PrimaryKey => "PRIMARY_KEY",
            Self::UniqueConstraint => "UNIQUE_CONSTRAINT",
            Self::IndexComment => "INDEX_COMMENT",
            Self::ForeignKeyComment => "FK_COMMENT",
            Self::PrimaryKeyComment => "PK_COMMENT",
            Self::UniqueConstraintComment => "UQ_COMMENT",
        }
    }

    pub(crate) fn parse(value: &str) -> Result<Self, SchemalaneError> {
        match value {
            "INDEX" => Ok(Self::Index),
            "UNIQUE_INDEX" => Ok(Self::UniqueIndex),
            "FOREIGN_KEY" => Ok(Self::ForeignKey),
            "PRIMARY_KEY" => Ok(Self::PrimaryKey),
            "UNIQUE_CONSTRAINT" => Ok(Self::UniqueConstraint),
            "INDEX_COMMENT" => Ok(Self::IndexComment),
            "FK_COMMENT" => Ok(Self::ForeignKeyComment),
            "PK_COMMENT" => Ok(Self::PrimaryKeyComment),
            "UQ_COMMENT" => Ok(Self::UniqueConstraintComment),
            other => Err(SchemalaneError::Internal(format!(
                "unknown deferred kind '{other}'"
            ))),
        }
    }

    pub(crate) const fn is_index(self) -> bool {
        matches!(self, Self::Index | Self::UniqueIndex)
    }

    /// Primary key or unique constraint. Apply builds a unique index, then promotes it.
    pub(crate) const fn is_key_constraint(self) -> bool {
        matches!(self, Self::PrimaryKey | Self::UniqueConstraint)
    }

    /// Index or key constraint: both are whole-table builds ordered before foreign keys.
    pub(crate) const fn is_build(self) -> bool {
        self.is_index() || self.is_key_constraint()
    }

    pub(crate) const fn is_comment(self) -> bool {
        matches!(
            self,
            Self::IndexComment
                | Self::ForeignKeyComment
                | Self::PrimaryKeyComment
                | Self::UniqueConstraintComment
        )
    }

    pub(crate) const fn constraint_type(self) -> Option<char> {
        match self {
            Self::PrimaryKey => Some('p'),
            Self::UniqueConstraint => Some('u'),
            Self::ForeignKey => Some('f'),
            _ => None,
        }
    }
}

/// Whether a deferred statement has been executed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DeferredStatus {
    /// Recorded but not executed yet.
    Pending,
    /// Executed.
    Applied,
    /// Executed, then replaced by a comment in a later SQL statement.
    Superseded,
}

impl DeferredStatus {
    pub(crate) fn parse(value: &str) -> Result<Self, SchemalaneError> {
        match value {
            "pending" => Ok(Self::Pending),
            "applied" => Ok(Self::Applied),
            "superseded" => Ok(Self::Superseded),
            other => Err(SchemalaneError::Internal(format!(
                "unknown deferred status '{other}'"
            ))),
        }
    }
}

/// One statement in the deferred set.
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct DeferredEntry {
    /// Execution order across all migrations.
    pub seq: i64,
    /// Version of the migration the statement came from.
    pub version: String,
    /// Filename of the migration the statement came from.
    pub script: String,
    /// One-based position of the statement within the migration file.
    pub statement_ordinal: i32,
    /// Position among entries produced by that statement. For a comment, this is
    /// the one-based position of the statement that creates the commented object.
    pub item_ordinal: i32,
    /// What the statement creates or comments on.
    pub kind: DeferredKind,
    /// Schema written on the table in the migration, if any.
    pub relation_schema: Option<String>,
    /// Table the index or foreign key belongs to.
    pub relation_name: String,
    /// Table a foreign key references.
    pub referenced_relation: Option<String>,
    /// Index or constraint name.
    ///
    /// An explicit name comes from the migration. When the migration omits it,
    /// this is the name PostgreSQL would assign, chosen when the statement is
    /// recorded. `None` means that name was not recorded.
    pub object_name: Option<String>,
    /// Name of the created object, recorded when the entry is applied.
    pub resolved_name: Option<String>,
    /// SQL that creates or comments on the object.
    pub sql: String,
    /// Whether the statement has been executed.
    pub status: DeferredStatus,
    /// Time the statement was executed, rendered as text.
    pub applied_on: Option<String>,
    /// Execution duration in milliseconds.
    pub execution_time_ms: Option<i32>,
    /// A later migration forced the statement to run during `up_deferred`.
    pub flushed: bool,
    /// Every identifier the statement mentions (tables, columns, index and constraint
    /// names); used to decide whether a later statement touches the object.
    pub idents: Vec<String>,
    #[serde(skip)]
    pub(crate) staged_oid: Option<u32>,
    #[serde(skip)]
    pub(crate) created_oid: Option<u32>,
    #[serde(skip)]
    pub(crate) migration_checksum: Option<i32>,
    #[serde(skip)]
    pub(crate) index_started: bool,
    #[serde(skip)]
    pub(crate) index_oid: Option<u32>,
    #[serde(skip)]
    pub(crate) search_path: String,
    #[serde(skip)]
    pub(crate) semantic_settings: Vec<String>,
    #[serde(skip)]
    pub(crate) target_schema: String,
}

impl DeferredEntry {
    /// Name under which the object exists once applied, when known.
    #[must_use]
    pub fn created_name(&self) -> Option<&str> {
        self.resolved_name
            .as_deref()
            .or(self.object_name.as_deref())
    }
}

/// How foreign keys are added when the deferred set is applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum FkMode {
    /// `ADD CONSTRAINT ... NOT VALID`, then `VALIDATE CONSTRAINT`: the second step only
    /// takes a `SHARE UPDATE EXCLUSIVE` lock. A constraint written `NOT VALID` in the
    /// migration is left unvalidated.
    #[default]
    NotValidThenValidate,
    /// Execute the statement as written.
    Direct,
}

/// Options for [`SchemalaneMigrator::apply_deferred`](crate::SchemalaneMigrator::apply_deferred).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ApplyDeferredOptions {
    /// Build indexes concurrently, using two connections and PostgreSQL 12 or newer.
    pub concurrently: bool,
    /// Number of indexes built at the same time (foreign keys always run one by one).
    /// Capped at the pool's maximum size.
    pub parallelism: usize,
    /// How foreign keys are added.
    pub fk_mode: FkMode,
    /// Session settings applied to every connection that builds objects, for example
    /// `("maintenance_work_mem", "2GB")` or `("max_parallel_maintenance_workers", "4")`.
    pub session_settings: Vec<(String, String)>,
}

impl Default for ApplyDeferredOptions {
    fn default() -> Self {
        Self {
            concurrently: false,
            parallelism: 1,
            fk_mode: FkMode::default(),
            session_settings: Vec::new(),
        }
    }
}

impl ApplyDeferredOptions {
    /// Returns the default options.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds indexes with `CREATE INDEX CONCURRENTLY`.
    #[must_use]
    pub const fn with_concurrently(mut self, value: bool) -> Self {
        self.concurrently = value;
        self
    }

    /// Sets how many indexes are built at the same time.
    #[must_use]
    pub const fn with_parallelism(mut self, value: usize) -> Self {
        self.parallelism = value;
        self
    }

    /// Sets how foreign keys are added.
    #[must_use]
    pub const fn with_fk_mode(mut self, value: FkMode) -> Self {
        self.fk_mode = value;
        self
    }

    /// Adds a session setting applied to every connection that builds objects.
    #[must_use]
    pub fn with_session_setting(
        mut self,
        name: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.session_settings.push((name.into(), value.into()));
        self
    }
}

/// The deferred set of one migration target.
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct DeferredReport {
    /// Managed schema.
    pub schema: String,
    /// Name of the sidecar table.
    pub table: String,
    /// Number of entries not executed yet.
    pub pending: usize,
    /// Number of entries already executed, including superseded comments.
    pub applied: usize,
    /// Every entry in execution order.
    pub entries: Vec<DeferredEntry>,
}

/// Result of applying the deferred set.
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct ApplyDeferredReport {
    /// Entries executed by this call, in execution order.
    pub applied: Vec<DeferredEntry>,
    /// Entries that were already applied, including superseded comments.
    pub already_applied: usize,
}

/// Catalog state of one deferred entry.
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct VerifiedEntry {
    /// The entry that was checked.
    pub entry: DeferredEntry,
    /// The object exists in the catalog.
    pub exists: bool,
    /// The object is usable: `indisvalid` and `indisready` for an index, `convalidated`
    /// for a foreign key. For a comment, the catalog text matches the recorded text.
    pub valid: bool,
    /// Whether verification requires a usable index, validated foreign key, or matching comment.
    pub expected_validation: bool,
}

/// Result of checking the deferred set against the catalogs.
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct DeferredVerification {
    /// Every entry with its catalog state.
    pub entries: Vec<VerifiedEntry>,
    /// Every entry is applied and matches its expected catalog state, except entries a
    /// later migration already forced into place and may have removed or changed,
    /// and comments superseded by a later SQL statement.
    pub ok: bool,
}
