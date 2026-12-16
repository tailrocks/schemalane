use std::path::Path;

use schemalane_core::{
    SchemalaneConfig, SchemalaneError, SchemalaneMigrator, init_migration_project,
};

use crate::args::{
    Cli, CommonDbArgs, DEFAULT_MIGRATION_DIR, DEFAULT_SQL_DIR, MigrateArgs, MigrateCommand,
    RootCommand,
};
use crate::commands::{connect_with_feedback, run_db_command};
use crate::delegate::{DelegationOptions, run_via_migration_crate};

pub(crate) async fn run_root_cli(cli: Cli) -> Result<(), SchemalaneError> {
    match cli.command {
        RootCommand::Init { path, force } => {
            let report = init_migration_project(&path, force)?;
            println!("Initialized migration crate at {}", report.root.display());
            println!(
                "Created {} file(s), overwritten {} file(s).",
                report.created.len(),
                report.overwritten.len()
            );
            println!("Run migrations via:");
            println!(
                "DATABASE_URL=\"postgres://…\" cargo run --manifest-path {}/Cargo.toml -- up",
                report.root.display()
            );
            Ok(())
        }
        RootCommand::Migrate(args) => Box::pin(run_migrate_cli(*args)).await,
    }
}

async fn run_migrate_cli(args: MigrateArgs) -> Result<(), SchemalaneError> {
    let migration_dir_explicit = args.migration_dir.is_some();
    let MigrateArgs {
        migration_dir,
        database_url,
        clickhouse_server_uuid,
        common:
            CommonDbArgs {
                schema,
                history_table,
                allow_delegated_history_owner,
                history_lock_timeout,
                installed_by,
                advisory_lock_id,
                verbosity,
            },
        command,
    } = args;
    let migration_dir = migration_dir.unwrap_or_else(|| Path::new(DEFAULT_MIGRATION_DIR).into());
    let command = command.unwrap_or(MigrateCommand::Up {
        dry_run: false,
        format: crate::args::StatusFormat::Table,
        deferral: crate::args::DeferArgs::default(),
    });
    let verbosity = verbosity.unwrap_or_default();
    if let Some(url) = database_url
        .as_deref()
        .filter(|url| url.starts_with("clickhouse+"))
    {
        let dir = if migration_dir_explicit {
            migration_dir
        } else {
            Path::new(DEFAULT_SQL_DIR).to_owned()
        };
        if schema.is_some()
            || allow_delegated_history_owner
            || history_lock_timeout.is_some()
            || advisory_lock_id.is_some()
            || dir.join("Cargo.toml").is_file()
        {
            return Err(SchemalaneError::Validation(
                "ClickHouse requires standalone SQL without PostgreSQL options".into(),
            ));
        }
        let config = SchemalaneConfig::new()
            .with_history_table(history_table)
            .with_migrations_dir(dir)
            .with_installed_by(installed_by);
        let target = schemalane_core::ClickHouseTarget::parse(url)
            .map_err(|error| SchemalaneError::Validation(error.to_string()))?;
        let migrator = schemalane_core::ClickHouseMigrator::new(
            target,
            clickhouse_server_uuid.as_deref().unwrap_or_default(),
            config,
        )?;
        return run_clickhouse(&migrator, command).await;
    }
    if clickhouse_server_uuid.is_some()
        || matches!(
            command,
            MigrateCommand::Repair {
                confirm: Some(_),
                ..
            }
        )
    {
        return Err(SchemalaneError::Validation(
            "ClickHouse-only option supplied for PostgreSQL".into(),
        ));
    }
    let schema = schema.unwrap_or_else(|| "public".into());

    let manifest_path = migration_dir.join("Cargo.toml");
    if manifest_path.is_file() {
        return run_via_migration_crate(
            &manifest_path,
            &DelegationOptions {
                database_url: database_url.as_deref(),
                schema: &schema,
                history_table: &history_table,
                allow_delegated_history_owner,
                history_lock_timeout: history_lock_timeout.as_deref(),
                installed_by: installed_by.as_deref(),
                advisory_lock_id,
                command: &command,
                verbosity,
            },
        );
    }
    if migration_dir != Path::new(DEFAULT_MIGRATION_DIR) {
        return Err(SchemalaneError::Validation(format!(
            "migration crate manifest not found: {}",
            manifest_path.display()
        )));
    }

    let database_url = database_url.ok_or_else(|| {
        SchemalaneError::Validation(
            "--database-url (or DATABASE_URL env var) is required for this command".to_owned(),
        )
    })?;

    let pool = connect_with_feedback(&database_url, command.label()).await?;

    let config = SchemalaneConfig::new()
        .with_schema(schema)
        .with_history_table(history_table)
        .with_allow_delegated_history_owner(allow_delegated_history_owner)
        .with_history_lock_timeout(history_lock_timeout)
        .with_migrations_dir(DEFAULT_SQL_DIR)
        .with_installed_by(installed_by)
        .with_advisory_lock_id(advisory_lock_id);

    let migrator = SchemalaneMigrator::new(config);

    run_db_command(&migrator, &pool, command, verbosity).await
}

async fn run_clickhouse(
    migrator: &schemalane_core::ClickHouseMigrator,
    command: MigrateCommand,
) -> Result<(), SchemalaneError> {
    let cancel = schemalane_core::CancelToken::new();
    let operation = execute_clickhouse(migrator, command, cancel.clone());
    tokio::pin!(operation);
    tokio::select! {
        result=&mut operation=>result,
        signal=tokio::signal::ctrl_c()=>{
            cancel.cancel();
            let result=operation.await;
            signal?;
            result
        }
    }
}

fn render_validation_error(
    report: &schemalane_core::StatusReport,
    format: crate::args::StatusFormat,
    error: SchemalaneError,
) -> Result<(), SchemalaneError> {
    crate::commands::render_validation(report, format, false)?;
    if matches!(format, crate::args::StatusFormat::Table) {
        crate::render::print_error_diagnostics(report, &error);
    }
    Err(error)
}

async fn execute_clickhouse(
    migrator: &schemalane_core::ClickHouseMigrator,
    command: MigrateCommand,
    cancel: schemalane_core::CancelToken,
) -> Result<(), SchemalaneError> {
    use crate::{
        args::StatusFormat,
        render::{print_status_overview, print_status_table, sanitize_terminal},
    };
    use schemalane_core::should_fail_on_pending;
    match command {
        MigrateCommand::Fresh { confirm, deferral } if !deferral.defer => {
            use std::io::IsTerminal;
            let confirmed = match confirm.as_deref() {
                Some("yes") => true,
                None if std::io::stdin().is_terminal() => crate::prompt::prompt_yes_no(
                    "Drop all objects in the dedicated ClickHouse database? [yes/no] ",
                )?,
                _ => false,
            };
            if !confirmed {
                return Err(SchemalaneError::FreshRequiresConfirm);
            }
            println!(
                "Applied {} migration(s)",
                migrator.fresh("yes", &cancel).await?
            );
        }
        MigrateCommand::Up {
            dry_run,
            format,
            deferral,
        } if !deferral.defer => {
            if dry_run {
                let plan = migrator.dry_run(&cancel).await?;
                crate::commands::warn_about_future_scripts(&plan.future);
                match format {
                    StatusFormat::Json => println!("{}", serde_json::json!(plan)),
                    StatusFormat::Table => {
                        for file in &plan.migrations {
                            println!(
                                "{} ({} statements)",
                                sanitize_terminal(&file.script),
                                file.statement_count
                            );
                        }
                    }
                }
            } else {
                println!("Applied {} migration(s)", migrator.up(&cancel).await?);
            }
        }
        MigrateCommand::Status {
            format,
            fail_on_pending,
        } => {
            let status = migrator.status(&cancel).await?;
            match format {
                StatusFormat::Json => println!("{}", serde_json::json!(status)),
                StatusFormat::Table => {
                    print_status_overview(&status.report);
                    print_status_table(&status.report);
                    if let Some(run) = status.marker_run {
                        println!("Marker owner {run}");
                    }
                    if let Some(row) = status.in_progress {
                        println!("InProgress {}", row["script"]);
                    }
                }
            }
            if fail_on_pending {
                should_fail_on_pending(&status.report)?;
            }
        }
        MigrateCommand::Validate {
            format,
            fail_on_pending,
        } => match migrator.validate(&cancel).await {
            Ok(report) => {
                crate::commands::render_validation(&report, format, true)?;
                if fail_on_pending {
                    should_fail_on_pending(&report)?;
                }
            }
            Err(error) => {
                if let Ok(status) = migrator.status(&cancel).await {
                    return render_validation_error(&status.report, format, error);
                }
                return Err(error);
            }
        },
        MigrateCommand::Repair { confirm, format } => {
            let audit = migrator.repair(confirm.as_deref(), &cancel).await?;
            match format {
                StatusFormat::Json => println!("{audit}"),
                StatusFormat::Table => println!("{}", sanitize_terminal(&format!("{audit:#}"))),
            }
        }
        _ => {
            return Err(SchemalaneError::Validation(
                "unsupported ClickHouse command or PostgreSQL deferral option".into(),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod validation_error_tests {
    use schemalane_core::{SchemalaneError, StatusReport, StatusSummary};

    #[test]
    fn invalid_validation_preserves_the_original_error() {
        let report = StatusReport::new(
            "default".into(),
            "flyway_schema_history".into(),
            Vec::new(),
            StatusSummary::new(0, 0, 0, 0, 0, 0),
        );
        let error = super::render_validation_error(
            &report,
            crate::args::StatusFormat::Json,
            SchemalaneError::Validation("checksum drift".into()),
        )
        .expect_err("validation failure");
        assert!(
            matches!(error, SchemalaneError::Validation(message) if message == "checksum drift")
        );
    }
}
