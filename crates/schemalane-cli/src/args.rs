use std::num::NonZeroUsize;
use std::path::PathBuf;

use clap::builder::styling::{AnsiColor, Effects, Styles};
use clap::{Args, Parser, Subcommand, ValueEnum};
use schemalane_core::{ApplyDeferredOptions, DeferPolicy, FkMode};

use crate::Verbosity;

pub(crate) const DEFAULT_MIGRATION_DIR: &str = "./migration";
pub(crate) const DEFAULT_SQL_DIR: &str = "./migrations";

const HELP_STYLES: Styles = Styles::styled()
    .header(AnsiColor::BrightGreen.on_default().effects(Effects::BOLD))
    .usage(AnsiColor::BrightGreen.on_default().effects(Effects::BOLD))
    .literal(AnsiColor::BrightCyan.on_default().effects(Effects::BOLD))
    .placeholder(AnsiColor::Cyan.on_default())
    .error(AnsiColor::Red.on_default().effects(Effects::BOLD))
    .valid(AnsiColor::BrightCyan.on_default().effects(Effects::BOLD))
    .invalid(AnsiColor::Yellow.on_default());

#[derive(Debug, Parser)]
#[command(name = "schemalane", version, about = "Schemalane migration toolkit", styles = HELP_STYLES)]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) command: RootCommand,
}

#[derive(Debug, Subcommand)]
pub(crate) enum RootCommand {
    /// Initialize a new migration crate.
    Init {
        #[arg(long, default_value = "./migration")]
        path: PathBuf,
        #[arg(long)]
        force: bool,
    },
    /// Run database migrations.
    Migrate(Box<MigrateArgs>),
}

#[derive(Debug, Args)]
#[command(disable_help_subcommand = true, long_about = None)]
pub(crate) struct MigrateArgs {
    /// Migration script directory.
    #[arg(short = 'd', long = "migration-dir", env = "MIGRATION_DIR", default_value = DEFAULT_MIGRATION_DIR)]
    pub(crate) migration_dir: PathBuf,
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub(crate) database_url: Option<String>,
    /// Trusted UUID of the target `ClickHouse` server.
    #[arg(long)]
    pub(crate) clickhouse_server_uuid: Option<String>,
    #[command(flatten)]
    pub(crate) common: CommonDbArgs,
    #[command(subcommand)]
    pub(crate) command: Option<MigrateCommand>,
}

/// Accepts the forms of a PostgreSQL `lock_timeout`: a number with an optional unit.
fn parse_lock_timeout(value: &str) -> Result<String, String> {
    let value = value.trim();
    let split = value
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(split);
    let digits = number.chars().filter(char::is_ascii_digit).count();
    let well_formed = digits > 0
        && number.matches('.').count() <= 1
        && matches!(unit.trim(), "" | "us" | "ms" | "s" | "min" | "h" | "d");
    if well_formed {
        Ok(value.to_owned())
    } else {
        Err(format!(
            "{value:?} is not a PostgreSQL lock_timeout; use a number with an optional unit (us, ms, s, min, h, d), for example 5s"
        ))
    }
}

#[derive(Debug, Args)]
pub(crate) struct CommonDbArgs {
    #[arg(long)]
    pub(crate) schema: Option<String>,
    #[arg(long, default_value = "flyway_schema_history")]
    pub(crate) history_table: String,
    /// Trust an exact Schemalane history table owned by a superuser, or by a role the
    /// connection can SET ROLE to, instead of the effective role.
    #[arg(long)]
    pub(crate) allow_delegated_history_owner: bool,
    /// Bound the waits for locks on the history relation, except the history write after a
    /// migration's effects have committed, which is unbounded.
    ///
    /// The CLI only exposes it with delegated history ownership, so this requires
    /// `--allow-delegated-history-owner`, and `--defer` commands refuse delegated
    /// ownership. A PostgreSQL `lock_timeout` value, for example `5s`. When the
    /// wait expires, the error names the backend that still holds the lock, or the
    /// prepared transaction gid when that transaction holds it.
    #[arg(
        long,
        value_name = "DURATION",
        requires = "allow_delegated_history_owner",
        value_parser = parse_lock_timeout
    )]
    pub(crate) history_lock_timeout: Option<String>,
    #[arg(long)]
    pub(crate) installed_by: Option<String>,
    /// Override the advisory lock key (default: derived from schema and history table).
    #[arg(long)]
    pub(crate) advisory_lock_id: Option<i64>,
    /// Output verbosity level.
    #[arg(long, value_enum)]
    pub(crate) verbosity: Option<Verbosity>,
}

#[derive(Debug, Subcommand)]
pub(crate) enum MigrateCommand {
    /// Apply pending migrations (default).
    Up {
        /// Print the gate-faithful execution plan without applying it.
        #[arg(long, conflicts_with = "defer")]
        dry_run: bool,
        #[arg(long, value_enum, default_value_t = StatusFormat::Table)]
        format: StatusFormat,
        #[command(flatten)]
        deferral: DeferArgs,
    },
    /// Show migration status.
    #[command(visible_alias = "info")]
    Status {
        #[arg(long, value_enum, default_value_t = StatusFormat::Table)]
        format: StatusFormat,
        #[arg(long)]
        fail_on_pending: bool,
    },
    /// Validate migrations against database history without applying them.
    Validate {
        #[arg(long, value_enum, default_value_t = StatusFormat::Table)]
        format: StatusFormat,
        #[arg(long)]
        fail_on_pending: bool,
    },
    /// Drop the target schema and re-apply migrations.
    Fresh {
        /// Pass "yes" to confirm destructive schema drop.
        #[arg(long)]
        confirm: Option<String>,
        #[command(flatten)]
        deferral: DeferArgs,
    },
    /// Apply pending deferred indexes and foreign keys.
    ApplyDeferred(ApplyDeferredArgs),
    /// List pending and applied deferred statements.
    DeferredStatus {
        #[arg(long, value_enum, default_value_t = StatusFormat::Table)]
        format: StatusFormat,
    },
    /// Check the deferred set against the database catalogs.
    VerifyDeferred {
        #[arg(long, value_enum, default_value_t = StatusFormat::Table)]
        format: StatusFormat,
    },
    /// Remove failed history rows so a later migrate can retry them.
    Repair {
        /// Confirm reconciliation of any applied `ClickHouse` prefix.
        #[arg(long)]
        confirm: Option<String>,
        #[arg(long, value_enum, default_value_t = StatusFormat::Table)]
        format: StatusFormat,
    },
}

#[derive(Debug, Default, Args)]
pub(crate) struct DeferArgs {
    /// Defer eligible non-unique indexes and foreign keys for a bulk load.
    #[arg(long)]
    pub(crate) defer: bool,
    /// Also defer eligible standalone unique indexes.
    #[arg(long, requires = "defer")]
    pub(crate) defer_unique_indexes: bool,
    /// Also defer primary keys, unique constraints, and unique indexes.
    #[arg(long, requires = "defer")]
    pub(crate) defer_constraints: bool,
}

impl DeferArgs {
    pub(crate) fn policy(&self) -> Option<DeferPolicy> {
        self.defer.then(|| {
            DeferPolicy::default()
                .with_unique_indexes(self.defer_unique_indexes || self.defer_constraints)
                .with_primary_keys(self.defer_constraints)
                .with_unique_constraints(self.defer_constraints)
        })
    }
}

#[derive(Debug, Args)]
pub(crate) struct ApplyDeferredArgs {
    /// Build indexes concurrently (PostgreSQL 12+; requires at least two connections).
    #[arg(long)]
    pub(crate) concurrently: bool,
    /// Maximum number of index builds to run in parallel.
    #[arg(long, default_value = "1")]
    pub(crate) parallelism: NonZeroUsize,
    /// How to install deferred foreign keys.
    #[arg(long, value_enum, default_value_t = DeferredFkMode::NotValidThenValidate)]
    pub(crate) fk_mode: DeferredFkMode,
    /// Set a PostgreSQL session setting on each connection. May be repeated.
    #[arg(long = "set", value_name = "NAME=VALUE", value_parser = parse_session_setting)]
    pub(crate) session_settings: Vec<(String, String)>,
    #[arg(long, value_enum, default_value_t = StatusFormat::Table)]
    pub(crate) format: StatusFormat,
}

impl ApplyDeferredArgs {
    pub(crate) fn options(self) -> ApplyDeferredOptions {
        let mode = match self.fk_mode {
            DeferredFkMode::NotValidThenValidate => FkMode::NotValidThenValidate,
            DeferredFkMode::Direct => FkMode::Direct,
        };
        self.session_settings.into_iter().fold(
            ApplyDeferredOptions::new()
                .with_concurrently(self.concurrently)
                .with_parallelism(self.parallelism.get())
                .with_fk_mode(mode),
            |options, (name, value)| options.with_session_setting(name, value),
        )
    }
}

fn parse_session_setting(setting: &str) -> Result<(String, String), &'static str> {
    let (name, value) = setting
        .split_once('=')
        .filter(|(name, _)| !name.trim().is_empty())
        .ok_or("expected NAME=VALUE with a non-empty setting name")?;
    Ok((name.to_owned(), value.to_owned()))
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum DeferredFkMode {
    NotValidThenValidate,
    Direct,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum StatusFormat {
    Table,
    Json,
}

#[derive(Debug, Parser)]
#[command(styles = HELP_STYLES)]
pub(crate) struct EmbeddedCli {
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub(crate) database_url: String,
    #[command(flatten)]
    pub(crate) common: CommonDbArgs,
    #[arg(long)]
    pub(crate) dir: Option<PathBuf>,
    #[command(subcommand)]
    pub(crate) command: MigrateCommand,
}

impl MigrateCommand {
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::Up { dry_run: true, .. } => "migrate up (dry run)",
            Self::Up { deferral, .. } if deferral.defer => "migrate up (deferred)",
            Self::Up { .. } => "migrate up",
            Self::Status { .. } => "migrate status",
            Self::Validate { .. } => "migrate validate",
            Self::Fresh { deferral, .. } if deferral.defer => "migrate fresh (deferred)",
            Self::Fresh { .. } => "migrate fresh",
            Self::ApplyDeferred(_) => "migrate apply-deferred",
            Self::DeferredStatus { .. } => "migrate deferred-status",
            Self::VerifyDeferred { .. } => "migrate verify-deferred",
            Self::Repair { .. } => "migrate repair",
        }
    }
}
