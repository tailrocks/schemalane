#![allow(clippy::print_stdout, clippy::print_stderr, clippy::future_not_send)]

use clap::Parser;
use schemalane_core::{SchemalaneConfig, SchemalaneError, SchemalaneMigrator};
use std::ffi::OsString;
use std::path::PathBuf;

use crate::args::{Cli, EmbeddedCli};

#[cfg(test)]
use crate::args::{MigrateArgs, MigrateCommand, RootCommand};

#[cfg(test)]
use crate::connect::{format_postgres_target, parse_postgres_target, wants_tls};

#[cfg(test)]
use crate::args::StatusFormat;

#[cfg(test)]
use crate::render::Verbosity;

#[cfg(test)]
use crate::render::truncate_preview;

use crate::render::format_error_chain;

/// Runs the embedded migration CLI with a generated migrator factory.
pub struct EmbeddedRunner {
    migrations_dir: &'static str,
    build_migrator: fn(SchemalaneConfig) -> SchemalaneMigrator,
}

impl EmbeddedRunner {
    /// Creates a runner for an embedded migration directory and factory.
    pub fn new(
        migrations_dir: &'static str,
        build_migrator: fn(SchemalaneConfig) -> SchemalaneMigrator,
    ) -> Self {
        Self {
            migrations_dir,
            build_migrator,
        }
    }

    /// Runs with process arguments and exits using the specification's error code.
    pub async fn run(self) {
        exit_on_error(self.run_with(std::env::args_os()).await);
    }

    /// Runs with caller-provided arguments and returns errors to the caller.
    pub async fn run_with<I, T>(self, args: I) -> Result<(), SchemalaneError>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString> + Clone,
    {
        let cli = EmbeddedCli::parse_from(args);
        if cli.database_url.starts_with("clickhouse+")
            || matches!(
                cli.command,
                crate::args::MigrateCommand::Repair {
                    confirm: Some(_),
                    ..
                }
            )
        {
            return Err(SchemalaneError::Validation(
                "ClickHouse migrations require the standalone CLI and a SQL directory".into(),
            ));
        }

        let pool = connect_with_feedback(&cli.database_url, cli.command.label()).await?;
        let migrations_dir = cli
            .dir
            .clone()
            .unwrap_or_else(|| PathBuf::from(self.migrations_dir));

        let config = SchemalaneConfig::new()
            .with_schema(cli.common.schema.unwrap_or_else(|| "public".into()))
            .with_history_table(cli.common.history_table)
            .with_allow_delegated_history_owner(cli.common.allow_delegated_history_owner)
            .with_history_lock_timeout(cli.common.history_lock_timeout)
            .with_migrations_dir(migrations_dir)
            .with_installed_by(cli.common.installed_by)
            .with_advisory_lock_id(cli.common.advisory_lock_id);

        let migrator = (self.build_migrator)(config);
        let verbosity = cli.common.verbosity.unwrap_or_default();
        run_db_command(&migrator, &pool, cli.command, verbosity).await
    }
}

/// Runs the standalone CLI and exits using the specification's error code.
pub async fn run_cli() {
    exit_on_error(Box::pin(run_cli_with(std::env::args_os())).await);
}

fn exit_on_error(result: Result<(), SchemalaneError>) {
    if let Err(err) = result {
        eprintln!("{}", format_error_chain(&err));
        std::process::exit(err.exit_code());
    }
}

/// Runs the standalone CLI with caller-provided arguments.
pub async fn run_cli_with<I, T>(args: I) -> Result<(), SchemalaneError>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let cli = Cli::parse_from(args);
    Box::pin(run_root_cli(cli)).await
}

// ── CLI argument definitions ────────────────────────────────────────────────

// ── CLI command dispatch ────────────────────────────────────────────────────

#[cfg(test)]
use crate::delegate::DelegationOptions;
use crate::dispatch::run_root_cli;

#[cfg(test)]
use crate::delegate::delegation_command_parts;

use crate::commands::{connect_with_feedback, run_db_command};
#[cfg(test)]
use crate::render::latest_database_version;

#[cfg(test)]
mod tests {
    use super::{
        Cli, DelegationOptions, MigrateArgs, MigrateCommand, RootCommand, StatusFormat, Verbosity,
        delegation_command_parts, format_postgres_target, latest_database_version,
        parse_postgres_target,
    };
    use crate::args::{DeferArgs, EmbeddedCli};
    use clap::{Parser, error::ErrorKind};
    use schemalane_core::{FkMode, MigrationState, StatusEntry, StatusReport, StatusSummary};
    use std::path::{Path, PathBuf};

    #[test]
    fn migration_error_is_printed_once() {
        const CHILD: &str = "SCHEMALANE_TEST_MIGRATION_ERROR_CHILD";
        let error = schemalane_core::SchemalaneError::FailedHistory("V1__example.sql".into());
        let message = error.to_string();
        if std::env::var_os(CHILD).is_some() {
            let observer = crate::observer::CliProgressObserver::new(Verbosity::Minimal);
            super::exit_on_error(crate::commands::report_execution_result(
                &observer,
                Err(error),
            ));
            panic!("migration error should exit the process");
        }

        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "runner::tests::migration_error_is_printed_once",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .expect("run migration error test in a subprocess");
        let stderr = String::from_utf8(output.stderr).expect("UTF-8 error output");
        assert_eq!(output.status.code(), Some(error.exit_code()), "{stderr}");
        assert_eq!(stderr.trim(), message);
    }

    #[test]
    fn error_rendering_preserves_nested_causes() {
        let certificate =
            std::io::Error::other("\x1b[31minvalid peer certificate: UnknownIssuer\r");
        let handshake = std::io::Error::new(std::io::ErrorKind::ConnectionAborted, certificate);
        let error = schemalane_core::SchemalaneError::Io(handshake);

        let rendered = super::format_error_chain(&error);
        assert!(rendered.contains("IO error"), "got: {rendered}");
        assert!(
            rendered.contains("invalid peer certificate: UnknownIssuer"),
            "got: {rendered}"
        );
        assert!(!rendered.contains('\x1b'), "got: {rendered:?}");
        assert!(!rendered.contains('\r'), "got: {rendered:?}");
    }

    fn unwrap_migrate(cli: Cli) -> MigrateArgs {
        match cli.command {
            RootCommand::Migrate(args) => *args,
            other @ RootCommand::Init { .. } => panic!("expected Migrate, got {other:?}"),
        }
    }

    #[test]
    fn parse_init_command() {
        let cli = Cli::try_parse_from(["schemalane", "init"]).expect("CLI args should parse");
        assert!(matches!(cli.command, RootCommand::Init { .. }));
    }

    #[test]
    fn delegation_never_puts_database_url_in_argv() {
        let options = super::DelegationOptions {
            database_url: Some("postgres://u:pw-classified@h/db"),
            schema: "public",
            history_table: "flyway_schema_history",
            allow_delegated_history_owner: false,
            history_lock_timeout: None,
            installed_by: None,
            advisory_lock_id: None,
            command: &MigrateCommand::Up {
                dry_run: false,
                format: StatusFormat::Table,
                deferral: DeferArgs::default(),
            },
            verbosity: Verbosity::Minimal,
        };
        let (args, envs) = delegation_command_parts(Path::new("./m/Cargo.toml"), &options);
        assert!(
            args.iter()
                .all(|arg| !arg.to_string_lossy().contains("pw-classified"))
        );
        assert!(
            envs.iter()
                .any(|(key, value)| *key == "DATABASE_URL" && value.contains("pw-classified"))
        );
    }

    fn delegated_args(command: &MigrateCommand) -> (Vec<String>, Vec<(&'static str, String)>) {
        let options = DelegationOptions {
            database_url: Some("postgres://u:secret@h/db"),
            schema: "tenant",
            history_table: "history",
            allow_delegated_history_owner: true,
            history_lock_timeout: Some("5s"),
            installed_by: Some("tester"),
            advisory_lock_id: Some(42),
            command,
            verbosity: Verbosity::Minimal,
        };
        let (args, envs) = delegation_command_parts(Path::new("./m/Cargo.toml"), &options);
        (
            args.into_iter()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect(),
            envs,
        )
    }

    #[test]
    fn history_lock_timeout_needs_delegated_ownership_and_a_postgres_interval() {
        let parse = |extra: &[&str]| {
            let mut args = vec!["schemalane", "--database-url", "postgres://h/db"];
            args.extend_from_slice(extra);
            args.push("up");
            EmbeddedCli::try_parse_from(args)
        };
        for valid in ["5s", "500ms", "1min", "250", "1.5s", "2 s"] {
            let cli = parse(&[
                "--allow-delegated-history-owner",
                "--history-lock-timeout",
                valid,
            ])
            .unwrap_or_else(|error| panic!("{valid}: {error}"));
            assert_eq!(cli.common.history_lock_timeout.as_deref(), Some(valid));
        }
        for invalid in ["banana", "", "s", "5 parsecs", "-1s", "1..5s"] {
            assert!(
                parse(&[
                    "--allow-delegated-history-owner",
                    "--history-lock-timeout",
                    invalid,
                ])
                .is_err(),
                "{invalid:?} must be rejected at parse time"
            );
        }
        let error = parse(&["--history-lock-timeout", "5s"])
            .expect_err("the bound applies only to delegated history ownership");
        assert!(
            error
                .to_string()
                .contains("--allow-delegated-history-owner"),
            "{error}"
        );
    }

    #[test]
    fn delegation_up_forwards_all_options_in_order() {
        let (args, envs) = delegated_args(&MigrateCommand::Up {
            dry_run: false,
            format: StatusFormat::Table,
            deferral: DeferArgs::default(),
        });
        assert_eq!(
            args,
            [
                "run",
                "--manifest-path",
                "./m/Cargo.toml",
                "--",
                "--schema",
                "tenant",
                "--history-table",
                "history",
                "--allow-delegated-history-owner",
                "--history-lock-timeout",
                "5s",
                "--installed-by",
                "tester",
                "--advisory-lock-id",
                "42",
                "--verbosity",
                "minimal",
                "up",
            ]
        );
        assert_eq!(
            envs,
            [("DATABASE_URL", "postgres://u:secret@h/db".to_owned())]
        );
        assert!(!args.iter().any(|arg| arg.contains("postgres://")));
    }

    #[test]
    fn delegation_status_forwards_json_and_pending_gate() {
        let command = MigrateCommand::Status {
            format: StatusFormat::Json,
            fail_on_pending: true,
        };
        let (args, _) = delegated_args(&command);
        assert!(args.ends_with(&[
            "status".to_owned(),
            "--format".to_owned(),
            "json".to_owned(),
            "--fail-on-pending".to_owned(),
        ]));
    }

    #[test]
    fn delegation_up_forwards_dry_run_format() {
        let command = MigrateCommand::Up {
            dry_run: true,
            format: StatusFormat::Json,
            deferral: DeferArgs::default(),
        };
        let (args, _) = delegated_args(&command);
        assert!(args.ends_with(&[
            "up".to_owned(),
            "--dry-run".to_owned(),
            "--format".to_owned(),
            "json".to_owned(),
        ]));
    }

    #[test]
    fn delegation_validate_forwards_json_and_pending_gate() {
        let command = MigrateCommand::Validate {
            format: StatusFormat::Json,
            fail_on_pending: true,
        };
        let (args, _) = delegated_args(&command);
        assert!(args.ends_with(&[
            "validate".to_owned(),
            "--format".to_owned(),
            "json".to_owned(),
            "--fail-on-pending".to_owned(),
        ]));
    }

    #[test]
    fn delegation_fresh_forwards_confirmation() {
        let command = MigrateCommand::Fresh {
            confirm: Some("yes".to_owned()),
            deferral: DeferArgs::default(),
        };
        let (args, _) = delegated_args(&command);
        assert!(args.ends_with(&["fresh".to_owned(), "--confirm".to_owned(), "yes".to_owned()]));
    }

    fn delegated_embedded_command(args: &[&str]) -> MigrateCommand {
        let cli = Cli::try_parse_from(
            ["schemalane", "migrate"]
                .into_iter()
                .chain(args.iter().copied()),
        )
        .expect("parse standalone command");
        let command = unwrap_migrate(cli).command.expect("explicit command");
        let (args, _) = delegated_args(&command);
        let embedded = EmbeddedCli::try_parse_from(
            ["migration", "--database-url", "postgres://u@h/db"]
                .into_iter()
                .chain(args[4..].iter().map(String::as_str)),
        )
        .expect("parse forwarded command");
        embedded.command
    }

    #[test]
    fn delegated_up_and_fresh_keep_deferral_policy_and_confirmation() {
        let MigrateCommand::Up { deferral, .. } =
            delegated_embedded_command(&["up", "--defer", "--defer-unique-indexes"])
        else {
            panic!("expected up");
        };
        let policy = deferral.policy().expect("up deferral enabled");
        assert!(policy.secondary_indexes && policy.foreign_keys && policy.unique_indexes);
        assert!(!policy.primary_keys && !policy.unique_constraints);

        let MigrateCommand::Up { deferral, .. } =
            delegated_embedded_command(&["up", "--defer", "--defer-constraints"])
        else {
            panic!("expected up");
        };
        let policy = deferral.policy().expect("constraint deferral enabled");
        assert!(policy.primary_keys && policy.unique_constraints && policy.unique_indexes);

        let MigrateCommand::Fresh { confirm, deferral } =
            delegated_embedded_command(&["fresh", "--confirm", "yes", "--defer"])
        else {
            panic!("expected fresh");
        };
        let policy = deferral.policy().expect("fresh deferral enabled");
        assert!(policy.secondary_indexes && policy.foreign_keys && !policy.unique_indexes);
        assert!(!policy.primary_keys && !policy.unique_constraints);
        assert_eq!(confirm.as_deref(), Some("yes"));
    }

    #[test]
    fn delegated_apply_deferred_keeps_build_options() {
        let MigrateCommand::ApplyDeferred(args) = delegated_embedded_command(&[
            "apply-deferred",
            "--concurrently",
            "--parallelism",
            "3",
            "--fk-mode",
            "direct",
            "--set",
            "maintenance_work_mem=64MB",
            "--set",
            "application_name=load=restore",
            "--format",
            "json",
        ]) else {
            panic!("expected apply-deferred");
        };
        assert!(matches!(args.format, StatusFormat::Json));
        let options = args.options();
        assert!(options.concurrently);
        assert_eq!(options.parallelism, 3);
        assert_eq!(options.fk_mode, FkMode::Direct);
        assert_eq!(
            options.session_settings,
            [
                ("maintenance_work_mem".to_owned(), "64MB".to_owned()),
                ("application_name".to_owned(), "load=restore".to_owned())
            ]
        );
    }

    #[test]
    fn delegated_deferred_reports_keep_json_format() {
        assert!(matches!(
            delegated_embedded_command(&["deferred-status", "--format", "json"]),
            MigrateCommand::DeferredStatus {
                format: StatusFormat::Json
            }
        ));
        assert!(matches!(
            delegated_embedded_command(&["verify-deferred", "--format", "json"]),
            MigrateCommand::VerifyDeferred {
                format: StatusFormat::Json
            }
        ));
    }

    #[test]
    fn deferred_cli_rejects_ambiguous_or_invalid_arguments() {
        for (arguments, kind) in [
            (
                ["up", "--dry-run", "--defer"].as_slice(),
                ErrorKind::ArgumentConflict,
            ),
            (
                ["fresh", "--defer-unique-indexes"].as_slice(),
                ErrorKind::MissingRequiredArgument,
            ),
            (
                ["apply-deferred", "--parallelism", "0"].as_slice(),
                ErrorKind::ValueValidation,
            ),
            (
                ["apply-deferred", "--set", "maintenance_work_mem"].as_slice(),
                ErrorKind::ValueValidation,
            ),
        ] {
            let cli = Cli::try_parse_from(
                ["schemalane", "migrate"]
                    .into_iter()
                    .chain(arguments.iter().copied()),
            );
            assert_eq!(cli.expect_err("invalid deferred arguments").kind(), kind);
        }
    }

    #[test]
    fn status_json_shape_is_stable() {
        let report = StatusReport::new(
            "public".into(),
            "flyway_schema_history".into(),
            vec![StatusEntry::new(
                Some("1".into()),
                "init".into(),
                "SQL".into(),
                "V1__init.sql".into(),
                Some(-559_038_737),
                Some(1),
                Some("2026-01-01 00:00:00".into()),
                Some(12),
                MigrationState::Success,
            )],
            StatusSummary::new(1, 0, 0, 0, 0, 0),
        );
        let value = serde_json::to_value(&report).expect("serialize");
        let entry = &value["migrations"][0];
        assert_eq!(entry["type"], "SQL");
        assert_eq!(entry["state"], "Success");
        assert_eq!(entry["checksum"], -559_038_737);
        assert_eq!(value["summary"]["checksum_mismatch"], 0);
        let keys: Vec<&str> = entry
            .as_object()
            .expect("object")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            [
                "checksum",
                "description",
                "execution_time_ms",
                "installed_on",
                "installed_rank",
                "script",
                "state",
                "type",
                "version"
            ]
        );
    }

    #[test]
    fn migration_state_json_spellings_are_stable() {
        for (state, expected) in [
            (MigrationState::Success, "\"Success\""),
            (MigrationState::Pending, "\"Pending\""),
            (MigrationState::Failed, "\"Failed\""),
            (MigrationState::Missing, "\"Missing\""),
            (MigrationState::ChecksumMismatch, "\"ChecksumMismatch\""),
            (MigrationState::Future, "\"Future\""),
            (MigrationState::BelowBaseline, "\"BelowBaseline\""),
            (MigrationState::Baseline, "\"Baseline\""),
            (MigrationState::Ignored, "\"Ignored\""),
        ] {
            assert_eq!(serde_json::to_string(&state).expect("serialize"), expected);
        }
    }

    #[test]
    fn database_url_flag_beats_env() {
        temp_env::with_var("DATABASE_URL", Some("postgres://env@h/db"), || {
            let args = unwrap_migrate(
                Cli::try_parse_from([
                    "schemalane",
                    "migrate",
                    "--database-url",
                    "postgres://flag@h/db",
                    "up",
                ])
                .expect("parse"),
            );
            assert_eq!(args.database_url.as_deref(), Some("postgres://flag@h/db"));
        });
    }

    #[test]
    fn database_url_env_used_when_flag_absent() {
        temp_env::with_var("DATABASE_URL", Some("postgres://env@h/db"), || {
            let args = unwrap_migrate(
                Cli::try_parse_from(["schemalane", "migrate", "up"]).expect("parse"),
            );
            assert_eq!(args.database_url.as_deref(), Some("postgres://env@h/db"));
        });
    }

    #[test]
    fn migration_dir_env_beats_default() {
        temp_env::with_var("MIGRATION_DIR", Some("/tmp/envdir"), || {
            let args = unwrap_migrate(
                Cli::try_parse_from(["schemalane", "migrate", "up"]).expect("parse"),
            );
            assert_eq!(args.migration_dir, Some(PathBuf::from("/tmp/envdir")));
        });
    }

    #[test]
    fn truncate_preview_is_char_boundary_safe() {
        let short = "é".repeat(30);
        assert_eq!(super::truncate_preview(&short, 60), short);

        let long = "é".repeat(100);
        let out = super::truncate_preview(&long, 60);
        assert!(out.ends_with("..."));
        assert_eq!(out.chars().count(), 60);
    }

    #[test]
    fn tls_mode_selection() {
        let disable: tokio_postgres::Config = "postgres://u@h/db?sslmode=disable"
            .parse()
            .expect("disable config");
        let prefer: tokio_postgres::Config = "postgres://u@h/db".parse().expect("prefer config");
        let require: tokio_postgres::Config = "postgres://u@h/db?sslmode=require"
            .parse()
            .expect("require config");
        assert!(!super::wants_tls(&disable));
        assert!(super::wants_tls(&prefer));
        assert!(super::wants_tls(&require));
    }

    #[test]
    fn parse_short_migration_dir_flag() {
        let cli = Cli::try_parse_from(["schemalane", "migrate", "-d", "test2/migration", "up"])
            .expect("CLI args should parse");
        let args = unwrap_migrate(cli);
        assert_eq!(args.migration_dir, Some(PathBuf::from("test2/migration")));
        assert!(matches!(args.command, Some(MigrateCommand::Up { .. })));
    }

    #[test]
    fn parse_explicit_default_migration_dir() {
        let cli = Cli::try_parse_from(["schemalane", "migrate", "-d", "./migration", "up"])
            .expect("CLI args should parse");
        assert_eq!(
            unwrap_migrate(cli).migration_dir,
            Some(PathBuf::from("./migration"))
        );
    }

    #[test]
    fn parse_default_migration_dir() {
        temp_env::with_var("MIGRATION_DIR", None::<&str>, || {
            let cli = Cli::try_parse_from(["schemalane", "migrate", "status"])
                .expect("CLI args should parse");
            let args = unwrap_migrate(cli);
            assert_eq!(args.migration_dir, None);
            assert!(matches!(args.command, Some(MigrateCommand::Status { .. })));
        });
    }

    #[test]
    fn parse_info_as_status() {
        let cli = Cli::try_parse_from(["schemalane", "migrate", "info", "--fail-on-pending"])
            .expect("info should parse");
        assert!(matches!(
            unwrap_migrate(cli).command,
            Some(MigrateCommand::Status {
                fail_on_pending: true,
                ..
            })
        ));
    }

    #[test]
    fn parse_validate_command() {
        let cli = Cli::try_parse_from([
            "schemalane",
            "migrate",
            "validate",
            "--format",
            "json",
            "--fail-on-pending",
        ])
        .expect("validate args should parse");
        let args = unwrap_migrate(cli);
        assert!(matches!(
            args.command,
            Some(MigrateCommand::Validate {
                format: StatusFormat::Json,
                fail_on_pending: true
            })
        ));
    }

    #[test]
    fn parse_up_dry_run_command() {
        let cli = Cli::try_parse_from([
            "schemalane",
            "migrate",
            "up",
            "--dry-run",
            "--format",
            "json",
        ])
        .expect("dry-run args should parse");
        let args = unwrap_migrate(cli);
        assert!(matches!(
            args.command,
            Some(MigrateCommand::Up {
                dry_run: true,
                format: StatusFormat::Json,
                ..
            })
        ));
    }

    #[test]
    fn parse_migrate_without_subcommand() {
        temp_env::with_var("MIGRATION_DIR", None::<&str>, || {
            let cli =
                Cli::try_parse_from(["schemalane", "migrate"]).expect("CLI args should parse");
            let args = unwrap_migrate(cli);
            assert_eq!(args.migration_dir, None);
            assert!(args.command.is_none(), "no subcommand means implicit up");
        });
    }

    #[test]
    fn parse_verbosity_flag() {
        let cli = Cli::try_parse_from(["schemalane", "migrate", "--verbosity", "detailed", "up"])
            .expect("CLI args should parse");
        let args = unwrap_migrate(cli);
        assert_eq!(args.common.verbosity, Some(Verbosity::Detailed));
    }

    #[test]
    fn latest_database_version_ignores_pending_entries() {
        let report = StatusReport::new(
            "public".to_owned(),
            "flyway_schema_history".to_owned(),
            vec![
                StatusEntry::new(
                    Some("18".to_owned()),
                    "old".to_owned(),
                    "SQL".to_owned(),
                    "V18__old.sql".to_owned(),
                    Some(1),
                    Some(18),
                    None,
                    Some(1),
                    MigrationState::Success,
                ),
                StatusEntry::new(
                    Some("19".to_owned()),
                    "new".to_owned(),
                    "SQL".to_owned(),
                    "V19__new.sql".to_owned(),
                    Some(2),
                    None,
                    None,
                    None,
                    MigrationState::Pending,
                ),
            ],
            StatusSummary::default(),
        );

        assert_eq!(latest_database_version(&report), Some("18".to_owned()));
    }

    #[test]
    fn latest_database_version_supports_arbitrarily_large_parts() {
        let huge = "99999999999999999999999999999999999999";
        let report = StatusReport::new(
            "public".to_owned(),
            "history".to_owned(),
            vec![
                StatusEntry::new(
                    Some("10".to_owned()),
                    "small".to_owned(),
                    "SQL".to_owned(),
                    "V10__small.sql".to_owned(),
                    None,
                    Some(1),
                    None,
                    Some(1),
                    MigrationState::Success,
                ),
                StatusEntry::new(
                    Some(huge.to_owned()),
                    "large".to_owned(),
                    "SQL".to_owned(),
                    format!("V{huge}__large.sql"),
                    None,
                    Some(2),
                    None,
                    Some(1),
                    MigrationState::Success,
                ),
            ],
            StatusSummary::default(),
        );
        assert_eq!(latest_database_version(&report).as_deref(), Some(huge));
    }

    #[test]
    fn parse_postgres_target_from_standard_url() {
        let parsed = parse_postgres_target("postgres://user:secret@localhost:40000/test3")
            .expect("should parse postgres url");

        assert_eq!(parsed.user.as_deref(), Some("user"));
        assert_eq!(parsed.host, "localhost");
        assert_eq!(parsed.port, Some(40000));
        assert_eq!(parsed.database, "test3");
    }

    #[test]
    fn format_postgres_target_hides_password() {
        assert_eq!(
            format_postgres_target("postgres://user:secret@localhost:40000/test3"),
            "user@localhost:40000/test3"
        );
    }
}
