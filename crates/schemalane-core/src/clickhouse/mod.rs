mod alter_policy;
mod bootstrap;
mod column_type;
mod create_policy;
mod database_catalog;
mod declared_layout;
mod drop_policy;
mod execution_policy;
mod history_contents;
mod history_definition;
mod insert_policy;
mod key_type;
mod literal_insert_layout;
mod marker_catalog;
mod marker_lock;
mod object_policy;
mod policy;
mod read_only;
mod reconciliation;
mod rename_catalog;
mod rename_policy;
mod response;
mod row_policy_catalog;
mod scanner;
mod sql_name;
mod storage_settings;
mod target;
mod transport;
mod write_policy;

pub use target::{ClickHouseEndpoint, ClickHouseTarget, ClickHouseTargetError};

use crate::{
    CancelToken, SchemalaneConfig, SchemalaneError, SchemalaneMigrator, StatusReport,
    control::unless_cancelled, discovery::DiscoveredMigration,
};
use bootstrap::ProtocolUuid;
use marker_lock::{
    RepairConfirmation, RepairFileAudit, StorageUpError, run_history_repair, run_storage_up,
};
use read_only::{ReadOnlyError, observe_read_only};
use serde_json::{Value, json};
use std::{
    num::NonZeroUsize,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio_rustls::rustls::pki_types::CertificateDer;
use transport::{BoundTransport, HttpTransport};

fn failed(error: impl std::error::Error + Send + Sync + 'static) -> SchemalaneError {
    SchemalaneError::ClickHouse(Box::new(error))
}

fn read_error(error: ReadOnlyError) -> SchemalaneError {
    match error {
        ReadOnlyError::Validation(error) => error,
        other => failed(other),
    }
}

/// A pinned single-server migration target and one immutable set of SQL files.
pub struct ClickHouseMigrator {
    target: ClickHouseTarget,
    server: ProtocolUuid,
    history: String,
    installed_by: String,
    migrations: Vec<DiscoveredMigration>,
    root_certificates: Vec<CertificateDer<'static>>,
}

/// What `up` would apply, without writing anything.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct ClickHouseDryRun {
    /// The pending files in the order they would run.
    pub migrations: Vec<ClickHouseDryRunFile>,
    /// Applied scripts newer than every local file, which a run ignores.
    pub future: Vec<String>,
}

/// One pending file of a dry run.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct ClickHouseDryRunFile {
    /// The script name.
    pub script: String,
    /// The file's SQL text.
    pub sql: String,
    /// How many statements the file holds. The statements themselves are not listed.
    pub statement_count: usize,
}

/// A history snapshot with optional active marker details.
#[derive(serde::Serialize)]
pub struct ClickHouseStatus {
    /// Shared migration states, excluding a potentially active migration.
    #[serde(flatten)]
    pub report: StatusReport,
    /// Owner of the marker when one exists.
    pub marker_run: Option<String>,
    /// Trailing unsuccessful migration observed under a marker.
    pub in_progress: Option<Value>,
}

impl ClickHouseMigrator {
    /// Check configuration and discover versioned SQL without connecting.
    pub fn new(
        target: ClickHouseTarget,
        server: &str,
        config: SchemalaneConfig,
    ) -> Result<Self, SchemalaneError> {
        let server = ProtocolUuid::parse(server).map_err(|_| {
            SchemalaneError::Validation("a non-nil --clickhouse-server-uuid is required".into())
        })?;
        if config.migrations_dir.join("Cargo.toml").exists()
            || config.schema != "public"
            || config.advisory_lock_id.is_some()
            || config.allow_delegated_history_owner
            || config.history_lock_timeout.is_some()
            || config.lock_wait_timeout.is_some()
        {
            return Err(SchemalaneError::Validation(
                "ClickHouse requires standalone SQL without PostgreSQL options".into(),
            ));
        }
        let history = config.history_table.clone();
        if history.is_empty() || history == "__schemalane_lock" || history.contains(['.', '\0']) {
            return Err(SchemalaneError::Validation(
                "invalid ClickHouse history table name".into(),
            ));
        }
        let installed_by = config.installed_by.clone().unwrap_or_else(|| {
            target
                .auth
                .as_ref()
                .map_or("default", |auth| auth.0.as_str())
                .to_owned()
        });
        let migrations = SchemalaneMigrator::new(config).discover_migrations()?;
        for file in reconciliation::local_sql_files(&migrations)? {
            let first = file
                .source
                .trim_start_matches('\u{feff}')
                .lines()
                .map(str::trim)
                .find(|line| !line.is_empty())
                .unwrap_or_default();
            if first.starts_with("-- schemalane:") && first != "-- schemalane: repeat-safe" {
                return Err(SchemalaneError::Validation(format!(
                    "invalid repeat-safe directive in {:?}",
                    file.migration.script
                )));
            }
        }
        Ok(Self {
            target,
            server,
            history,
            installed_by,
            migrations,
            root_certificates: Vec::new(),
        })
    }

    /// Configure additional trusted roots while retaining full certificate and hostname verification.
    pub fn new_with_root_certificates(
        target: ClickHouseTarget,
        server: &str,
        config: SchemalaneConfig,
        root_certificates: Vec<CertificateDer<'static>>,
    ) -> Result<Self, SchemalaneError> {
        let mut migrator = Self::new(target, server, config)?;
        migrator.root_certificates = root_certificates;
        Ok(migrator)
    }

    async fn connect(&self, cancel: &CancelToken) -> Result<BoundTransport<'_>, SchemalaneError> {
        let limit = NonZeroUsize::new(16 * 1024 * 1024)
            .ok_or_else(|| SchemalaneError::Internal("empty response limit".into()))?;
        let transport = if self.root_certificates.is_empty() {
            HttpTransport::new(
                &self.target,
                Duration::from_secs(300),
                Duration::from_secs(30),
                limit,
            )
        } else {
            HttpTransport::new_with_root_certificates(
                &self.target,
                Duration::from_secs(300),
                Duration::from_secs(30),
                limit,
                &self.root_certificates,
            )
        }
        .map_err(failed)?;
        let server = self.server.clone();
        unless_cancelled(cancel, async move {
            transport.bootstrap(server).await.map_err(failed)
        })
        .await
    }

    /// Apply pending SQL files under one catalog marker.
    pub async fn up(&self, cancel: &CancelToken) -> Result<usize, SchemalaneError> {
        let bound = self.connect(cancel).await?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(failed)?
            .as_millis();
        run_storage_up(
            bound,
            &self.migrations,
            &self.history,
            &self.installed_by,
            i64::try_from(now).map_err(failed)?,
            cancel,
        )
        .await
        .map_err(|error| match error {
            StorageUpError::Selection(error) => error,
            other => failed(other),
        })
    }

    /// Inspect history without taking a marker.
    pub async fn status(&self, cancel: &CancelToken) -> Result<ClickHouseStatus, SchemalaneError> {
        let observation = observe_read_only(self.connect(cancel).await?, &self.history, cancel)
            .await
            .map_err(read_error)?;
        let status = observation.status(&self.migrations).map_err(read_error)?;
        Ok(ClickHouseStatus{report:status.report,marker_run:status.marker_run.map(|id|id.as_str().to_owned()),in_progress:status.in_progress.map(|row|json!({"state":"InProgress","installed_rank":row.installed_rank,"version":row.version,"script":row.script}))})
    }

    /// Check local files against one read-only snapshot.
    pub async fn validate(&self, cancel: &CancelToken) -> Result<StatusReport, SchemalaneError> {
        let observation = observe_read_only(self.connect(cancel).await?, &self.history, cancel)
            .await
            .map_err(read_error)?;
        observation.validate(&self.migrations).map_err(read_error)?;
        Ok(observation
            .status(&self.migrations)
            .map_err(read_error)?
            .report)
    }

    /// Preview the pending statement boundaries without writing, and name the applied
    /// scripts newer than every local file, as the shared dry run does.
    pub async fn dry_run(&self, cancel: &CancelToken) -> Result<ClickHouseDryRun, SchemalaneError> {
        let observation = observe_read_only(self.connect(cancel).await?, &self.history, cancel)
            .await
            .map_err(read_error)?;
        let plan = observation.dry_run(&self.migrations).map_err(read_error)?;
        Ok(ClickHouseDryRun {
            migrations: plan
                .files
                .into_iter()
                .map(|file| ClickHouseDryRunFile {
                    script: file.script.to_owned(),
                    sql: file.sql.to_owned(),
                    statement_count: file.statements.len(),
                })
                .collect(),
            future: plan.future,
        })
    }

    /// Remove a reconciled trailing unsuccessful row, preserving all objects.
    pub async fn repair(
        &self,
        confirmation: Option<&str>,
        cancel: &CancelToken,
    ) -> Result<Value, SchemalaneError> {
        let confirmation = RepairConfirmation::parse(confirmation).map_err(failed)?;
        let report = run_history_repair(
            self.connect(cancel).await?,
            &self.history,
            confirmation,
            &self.migrations,
            cancel,
        )
        .await
        .map_err(failed)?;
        let audit=match report.current_file{
            RepairFileAudit::Unavailable=>json!("local file missing or checksum differs"),
            RepairFileAudit::Unparseable(error)=>json!(error.to_string()),
            RepairFileAudit::ChecksumMatch(statements)=>Value::Array(statements.into_iter().map(|statement| json!({"ordinal":statement.ordinal,"kind":format!("{:?}",statement.family),"repeat_risk":format!("{:?}",statement.repeat_risk)})).collect()),
        };
        Ok(
            json!({"removed":{"script":report.removed.script,"version":report.removed.version,"installed_rank":report.removed.installed_rank,"checksum":report.removed.checksum},"statements":audit,"warning":"Applied SQL was not undone. Reconcile the prefix before running up."}),
        )
    }
}

impl ClickHouseMigrator {
    /// Clear objects in the dedicated database and reapply SQL under the same marker.
    pub async fn fresh(
        &self,
        confirmation: &str,
        cancel: &CancelToken,
    ) -> Result<usize, SchemalaneError> {
        if confirmation != "yes" {
            return Err(SchemalaneError::FreshRequiresConfirm);
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(failed)?
            .as_millis();
        marker_lock::run_fresh(self, i64::try_from(now).map_err(failed)?, cancel).await
    }
}
