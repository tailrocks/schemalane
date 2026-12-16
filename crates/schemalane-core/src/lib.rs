//! Schemalane's forward-only `PostgreSQL` migration engine.
//!
//! The same engine powers standalone migration crates, embedded applications,
//! the `schemalane` CLI, and direct programmatic use. It discovers versioned
//! SQL and Rust migrations, validates history and checksums, serializes runs
//! with a `PostgreSQL` advisory lock, and reports lifecycle events.
//!
//! # Quick start
//!
//! ```no_run
//! # async fn demo(pool: deadpool_postgres::Pool) -> Result<(), schemalane_core::SchemalaneError> {
//! let config = schemalane_core::SchemalaneConfig::default();
//! let migrator = schemalane_core::SchemalaneMigrator::new(config);
//! let _report = migrator.up(&pool).await?;
//! # Ok(())
//! # }
//! ```
//!
//! Transactional SQL migrations commit their history row atomically with the
//! migration. When that transaction rolls back, including after a lock timeout,
//! no failed history row is recorded and the next `up` retries the migration.
//! Non-transactional SQL and Rust migrations record a failed history row after
//! execution and therefore have at-least-once semantics; make them idempotent.
//! `repair` deletes failed history rows and leaves application objects in place.

#![deny(missing_docs)]

mod checksum;
mod clickhouse;
mod config;
mod control;
mod deferred;
mod discovery;
mod error;
mod execute;
mod filename;
mod history;
mod ident;
mod init;
mod migrator;
mod observer;
mod report;
mod rust_migration;
mod sql_analysis;
mod terminal;

pub use clickhouse::{
    ClickHouseDryRun, ClickHouseDryRunFile, ClickHouseMigrator, ClickHouseStatus,
};
pub use clickhouse::{ClickHouseEndpoint, ClickHouseTarget, ClickHouseTargetError};
pub use config::SchemalaneConfig;
pub use control::{BackendInfo, CancelToken, HookError, MigrationHooks, NoopMigrationHooks};
pub use deferred::{
    ApplyDeferredOptions, ApplyDeferredReport, DeferPolicy, DeferredEntry, DeferredKind,
    DeferredReport, DeferredStatus, DeferredVerification, FkMode, VerifiedEntry,
};
pub use error::{ExpectedHistoryRow, HistoryRelationIdentity, SchemalaneError};
pub use init::init_migration_project;
pub use migrator::{SchemalaneMigrator, derive_advisory_lock_id, should_fail_on_pending};
pub use observer::{
    CancelFailed, MigrationFailed, MigrationFinished, MigrationInfo, MigrationObserver,
    MigrationStarted, NoopMigrationObserver, SqlStatementDeferred, SqlStatementFailed,
    SqlStatementFinished, SqlStatementStarted,
};
pub use report::{
    AppliedMigration, InitReport, MigrationState, PlannedMigration, PlannedTransactionMode,
    RemovedFailedMigration, RepairReport, RunReport, StatusEntry, StatusReport, StatusSummary,
    UpPlan,
};
pub use rust_migration::{RustMigrationExecutor, RustMigrationFuture, RustTransactionMode};
pub use schemalane_macros::embed_migrations;
pub use terminal::is_terminal_control;
