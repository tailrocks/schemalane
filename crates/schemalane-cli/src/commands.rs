use std::io::{IsTerminal, Write};
use std::time::Instant;

use deadpool_postgres::Pool;
use owo_colors::{OwoColorize, Stream, Style};
use schemalane_core::{
    DeferPolicy, RepairReport, SchemalaneError, SchemalaneMigrator, should_fail_on_pending,
};

use crate::args::{MigrateCommand, StatusFormat};
use crate::connect::{create_pool, format_postgres_target};
use crate::observer::CliProgressObserver;
use crate::prompt::prompt_yes_no;
use crate::render::{
    Verbosity, deferred_state, print_branding, print_deferred_table, print_error_diagnostics,
    print_status_overview, print_status_table, sanitize_terminal, verified_deferred_state,
};

pub(crate) async fn connect_with_feedback(
    database_url: &str,
    command_label: &str,
) -> Result<Pool, SchemalaneError> {
    let target = format_postgres_target(database_url);

    print_branding(command_label);

    eprint!(
        "Connecting to PostgreSQL {}... ",
        target.if_supports_color(Stream::Stderr, |text| text.bright_white())
    );
    std::io::stderr().flush().ok();

    let started = Instant::now();
    let pool = create_pool(database_url)?;

    // Verify the connection by acquiring one
    match pool.get().await {
        Ok(_client) => {
            let ms = started.elapsed().as_millis();
            eprintln!(
                "{} {}",
                "SUCCESS".if_supports_color(Stream::Stderr, |text| {
                    text.style(Style::new().green().bold())
                }),
                format!("({ms} ms)").if_supports_color(Stream::Stderr, |text| text.bright_black())
            );
            eprintln!();
            Ok(pool)
        }
        Err(err) => {
            let ms = started.elapsed().as_millis();
            eprintln!(
                "{} {}",
                "FAILED".if_supports_color(Stream::Stderr, |text| {
                    text.style(Style::new().red().bold())
                }),
                format!("({ms} ms)").if_supports_color(Stream::Stderr, |text| text.bright_black())
            );
            Err(SchemalaneError::Pool(err))
        }
    }
}

// ── DB commands ─────────────────────────────────────────────────────────────

pub(crate) async fn run_db_command(
    migrator: &SchemalaneMigrator,
    pool: &Pool,
    command: MigrateCommand,
    verbosity: Verbosity,
) -> Result<(), SchemalaneError> {
    match command {
        MigrateCommand::Up {
            dry_run,
            format,
            deferral,
        } => {
            if dry_run {
                run_dry_run_command(migrator, pool, format).await?;
            } else {
                run_up_command(migrator, pool, verbosity, deferral.policy().as_ref()).await?;
            }
        }
        MigrateCommand::Status {
            format,
            fail_on_pending,
        } => {
            let report = migrator.status(pool).await?;
            match format {
                StatusFormat::Table => {
                    print_status_overview(&report);
                    print_status_table(&report);
                }
                StatusFormat::Json => print_json(serde_json::to_string_pretty(&report))?,
            }
            if fail_on_pending {
                should_fail_on_pending(&report)?;
            }
        }
        MigrateCommand::Validate {
            format,
            fail_on_pending,
        } => match migrator.validate(pool).await {
            Ok(report) => {
                render_validation(&report, format, true)?;
                if fail_on_pending {
                    should_fail_on_pending(&report)?;
                }
            }
            Err(error) => {
                if let Ok(report) = migrator.status(pool).await {
                    render_validation(&report, format, false)?;
                    if matches!(format, StatusFormat::Table) {
                        print_error_diagnostics(&report, &error);
                    }
                }
                return Err(error);
            }
        },
        MigrateCommand::Fresh { confirm, deferral } => {
            run_fresh_command(
                migrator,
                pool,
                confirm.as_deref(),
                verbosity,
                deferral.policy().as_ref(),
            )
            .await?;
        }
        MigrateCommand::ApplyDeferred(args) => {
            let format = args.format;
            let report = migrator.apply_deferred(pool, &args.options()).await?;
            match format {
                StatusFormat::Table => {
                    println!(
                        "Applied: {} (already applied: {})",
                        report.applied.len(),
                        report.already_applied
                    );
                    print_deferred_table(report.applied.iter().map(deferred_state));
                }
                StatusFormat::Json => print_json(serde_json::to_string_pretty(&report))?,
            }
        }
        MigrateCommand::DeferredStatus { format } => {
            let report = migrator.deferred_status(pool).await?;
            match format {
                StatusFormat::Table => {
                    println!(
                        "Deferred set for {}.{} (pending: {}, applied: {})",
                        sanitize_terminal(&report.schema),
                        sanitize_terminal(&report.table),
                        report.pending,
                        report.applied
                    );
                    print_deferred_table(report.entries.iter().map(deferred_state));
                }
                StatusFormat::Json => print_json(serde_json::to_string_pretty(&report))?,
            }
        }
        MigrateCommand::VerifyDeferred { format } => {
            let report = migrator.verify_deferred(pool).await?;
            match format {
                StatusFormat::Table => {
                    println!(
                        "Deferred verification: {}",
                        if report.ok { "passed" } else { "failed" }
                    );
                    print_deferred_table(report.entries.iter().map(verified_deferred_state));
                }
                StatusFormat::Json => print_json(serde_json::to_string_pretty(&report))?,
            }
            if !report.ok {
                return Err(SchemalaneError::Validation(
                    "deferred statements have not all been applied and verified".to_owned(),
                ));
            }
        }
        MigrateCommand::Repair { format, .. } => {
            render_repair(&migrator.repair(pool).await?, format)?;
        }
    }

    Ok(())
}

fn render_repair(report: &RepairReport, format: StatusFormat) -> Result<(), SchemalaneError> {
    match format {
        StatusFormat::Table => {
            println!(
                "Removed {} failed history row(s).",
                report.failed_rows_removed.len()
            );
            for row in &report.failed_rows_removed {
                println!("{} {}", row.installed_rank, sanitize_terminal(&row.script));
            }
        }
        StatusFormat::Json => print_json(serde_json::to_string_pretty(report))?,
    }
    Ok(())
}

fn print_json(encoded: serde_json::Result<String>) -> Result<(), SchemalaneError> {
    println!(
        "{}",
        encoded.map_err(|error| {
            SchemalaneError::Internal(format!("failed to encode JSON: {error}"))
        })?
    );
    Ok(())
}

/// Name the applied scripts newer than every local migration, which a run ignores.
pub(crate) fn warn_about_future_scripts(future: &[String]) {
    if future.is_empty() {
        return;
    }
    eprintln!(
        "{}",
        "Warning: applied migrations newer than the local set were ignored."
            .if_supports_color(Stream::Stderr, |text| text.bright_yellow())
    );
    for script in future {
        eprintln!("  - {}", sanitize_terminal(script));
    }
}

async fn run_dry_run_command(
    migrator: &SchemalaneMigrator,
    pool: &Pool,
    format: StatusFormat,
) -> Result<(), SchemalaneError> {
    let plan = migrator.plan_up(pool).await?;
    warn_about_future_scripts(&plan.future);
    match format {
        StatusFormat::Json => print_json(serde_json::to_string_pretty(&plan))?,
        StatusFormat::Table => {
            for migration in &plan.migrations {
                let mode = match migration.transaction_mode {
                    schemalane_core::PlannedTransactionMode::Transactional => "transaction",
                    schemalane_core::PlannedTransactionMode::NonTransactional => "no transaction",
                    schemalane_core::PlannedTransactionMode::Rust => "source not previewable",
                    _ => "unknown",
                };
                println!(
                    "-- {} (V{}, {}, {mode})",
                    sanitize_terminal(&migration.script),
                    sanitize_terminal(&migration.version),
                    migration.migration_type
                );
                if migration.statements.is_empty() {
                    println!("-- RUST (source not previewable)");
                } else {
                    for statement in &migration.statements {
                        let formatted = pg_query_fmt::format_statement(statement)
                            .unwrap_or_else(|_| statement.clone());
                        println!("{};", sanitize_terminal(&formatted));
                    }
                }
                println!();
            }
        }
    }
    Ok(())
}

fn validation_envelope(report: &schemalane_core::StatusReport, valid: bool) -> serde_json::Value {
    serde_json::json!({
        "report": report,
        "validation": { "valid": valid }
    })
}

pub(crate) fn render_validation(
    report: &schemalane_core::StatusReport,
    format: StatusFormat,
    valid: bool,
) -> Result<(), SchemalaneError> {
    match format {
        StatusFormat::Table => {
            print_status_overview(report);
            print_status_table(report);
        }
        StatusFormat::Json => {
            print_json(serde_json::to_string_pretty(&validation_envelope(
                report, valid,
            )))?;
        }
    }
    Ok(())
}

async fn run_up_command(
    migrator: &SchemalaneMigrator,
    pool: &Pool,
    verbosity: Verbosity,
    policy: Option<&DeferPolicy>,
) -> Result<(), SchemalaneError> {
    let observer = CliProgressObserver::new(verbosity);
    let result = match policy {
        Some(policy) => {
            migrator
                .up_deferred_with_observer(pool, policy, &observer)
                .await
        }
        None => migrator.up_with_observer(pool, &observer).await,
    };
    report_execution_result(&observer, result)
}

pub(crate) fn report_execution_result(
    observer: &CliProgressObserver,
    result: Result<schemalane_core::RunReport, SchemalaneError>,
) -> Result<(), SchemalaneError> {
    let Err(err) = result else {
        return Ok(());
    };
    if let Some(report) = observer.planned_report() {
        print_error_diagnostics(&report, &err);
    }
    Err(err)
}

async fn run_fresh_command(
    migrator: &SchemalaneMigrator,
    pool: &Pool,
    confirm: Option<&str>,
    verbosity: Verbosity,
    policy: Option<&DeferPolicy>,
) -> Result<(), SchemalaneError> {
    // Show DANGEROUS warning
    eprintln!(
        "{}",
        "DANGEROUS: This will drop the target schema (CASCADE), destroying every object in it, then re-apply migrations."
            .if_supports_color(Stream::Stderr, |text| {
                text.style(Style::new().bright_red().bold())
            })
    );
    eprintln!();

    eprintln!(
        "{}",
        "Schema to drop:".if_supports_color(Stream::Stderr, |text| {
            text.style(Style::new().bright_white().bold())
        })
    );
    eprintln!(
        " - {}",
        sanitize_terminal(&migrator.config().schema)
            .if_supports_color(Stream::Stderr, |text| text.bright_yellow())
    );
    eprintln!();

    // Determine confirmation
    let confirmed = match confirm {
        Some(value) if value.eq_ignore_ascii_case("yes") => true,
        Some(_) => {
            eprintln!(
                "{}",
                "Invalid --confirm value. Pass --confirm yes to proceed."
                    .if_supports_color(Stream::Stderr, |text| text.bright_red())
            );
            return Err(SchemalaneError::FreshRequiresConfirm);
        }
        None => {
            // No --confirm flag: try interactive prompt
            let stdin = std::io::stdin();
            if !stdin.is_terminal() {
                eprintln!(
                    "{}",
                    "Non-interactive terminal detected. Use --confirm yes to confirm."
                        .if_supports_color(Stream::Stderr, |text| text.bright_red())
                );
                return Err(SchemalaneError::FreshRequiresConfirm);
            }
            prompt_yes_no("Are you sure you want to continue? (yes/no): ")?
        }
    };

    if !confirmed {
        eprintln!(
            "{}",
            "Aborted.".if_supports_color(Stream::Stderr, |text| text.bright_yellow())
        );
        return Ok(());
    }

    let observer = CliProgressObserver::new(verbosity);
    let result = match policy {
        Some(policy) => {
            migrator
                .fresh_deferred_with_observer(pool, true, policy, &observer)
                .await
        }
        None => migrator.fresh_with_observer(pool, true, &observer).await,
    };
    report_execution_result(&observer, result)
}

// ── Display helpers ─────────────────────────────────────────────────────────

#[cfg(test)]
mod validation_tests {
    use schemalane_core::{StatusReport, StatusSummary};

    #[test]
    fn validation_json_uses_the_shared_envelope() {
        let report = StatusReport::new(
            "default".into(),
            "flyway_schema_history".into(),
            Vec::new(),
            StatusSummary::new(0, 0, 0, 0, 0, 0),
        );
        let expected_report = serde_json::to_value(&report).expect("serialize report");
        for valid in [true, false] {
            let value = super::validation_envelope(&report, valid);
            assert_eq!(value["report"], expected_report);
            assert_eq!(value["validation"], serde_json::json!({ "valid": valid }));
            let keys: Vec<&str> = value
                .as_object()
                .expect("validation envelope")
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(keys, ["report", "validation"]);
        }
    }
}
