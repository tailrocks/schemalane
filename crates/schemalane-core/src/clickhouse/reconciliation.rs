use std::collections::{HashMap, HashSet};

use crate::{
    SchemalaneError,
    discovery::{DiscoveredMigration, MigrationSource, MigrationType},
    filename::ParsedVersion,
    history::HistoryRow,
    migrator::SchemalaneMigrator,
    report::{baseline_version, version_is_covered_by_baseline},
};

use super::history_contents::{HistoryRecord, MigrationHistoryEntry};

pub(super) struct SelectedFile<'a> {
    pub(super) migration: &'a DiscoveredMigration,
    pub(super) source: &'a str,
    checksum: i32,
}

impl SelectedFile<'_> {
    pub(super) fn history_entry<'a>(
        &'a self,
        installed_by: &'a str,
        installed_on_ms: i64,
    ) -> MigrationHistoryEntry<'a> {
        MigrationHistoryEntry {
            version: &self.migration.version_text,
            description: &self.migration.description_display,
            script: &self.migration.script,
            checksum: self.checksum,
            installed_by,
            installed_on_ms,
        }
    }
}

pub(super) fn local_sql_files(
    migrations: &[DiscoveredMigration],
) -> Result<Vec<SelectedFile<'_>>, SchemalaneError> {
    if migrations
        .windows(2)
        .any(|pair| pair[0].version >= pair[1].version)
    {
        return Err(SchemalaneError::Validation(
            "ClickHouse migrations must have distinct, ordered versions".to_owned(),
        ));
    }
    migrations
        .iter()
        .map(|migration| {
            match (
                &migration.source,
                migration.migration_type,
                migration.checksum,
            ) {
                (MigrationSource::SqlFile { content, .. }, MigrationType::Sql, Some(checksum)) => {
                    Ok(SelectedFile {
                        migration,
                        source: content,
                        checksum,
                    })
                }
                _ => Err(SchemalaneError::Validation(format!(
                    "ClickHouse requires versioned SQL and a checksum for {:?}",
                    migration.script
                ))),
            }
        })
        .collect()
}

pub(super) struct ReplayRank(i32);

impl ReplayRank {
    pub(super) fn installed_rank(&self) -> i32 {
        self.0
    }
}

pub(super) struct UpSelection<'sql> {
    pub(super) files: Vec<SelectedFile<'sql>>,
    pub(super) replay: Option<ReplayRank>,
}

pub(super) fn select_files_for_up<'sql>(
    files: Vec<SelectedFile<'sql>>,
    migrations: &[DiscoveredMigration],
    history: &[HistoryRecord],
) -> Result<UpSelection<'sql>, SchemalaneError> {
    let Some(failed) = history.iter().find(|row| !row.success) else {
        return Ok(UpSelection {
            files: select_pending_files(files, migrations, history)?,
            replay: None,
        });
    };
    let unavailable = || SchemalaneError::FailedHistory(format!("{:?}", failed.script));
    let Some((last, successful_prefix)) = history.split_last() else {
        return Err(unavailable());
    };
    if failed.installed_rank != last.installed_rank
        || failed.migration_type != "SQL"
        || failed.execution_time != 0
    {
        return Err(unavailable());
    }
    validate_history_shape(history)?;

    let selected = select_pending_files(files, migrations, successful_prefix)?;
    let replay = selected.first().filter(|file| {
        let recorded_version = failed
            .version
            .as_deref()
            .and_then(|version| ParsedVersion::parse(version).ok());
        file.migration.script == failed.script
            && recorded_version.as_ref() == Some(&file.migration.version)
            && failed.checksum == Some(file.checksum)
            && declares_repeat_safe(file.source)
    });
    if replay.is_none() {
        return Err(unavailable());
    }
    Ok(UpSelection {
        files: selected,
        replay: Some(ReplayRank(failed.installed_rank)),
    })
}

fn declares_repeat_safe(source: &str) -> bool {
    source
        .strip_prefix('\u{feff}')
        .unwrap_or(source)
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        == Some("-- schemalane: repeat-safe")
}

pub(super) fn select_pending_files<'a>(
    files: Vec<SelectedFile<'a>>,
    migrations: &[DiscoveredMigration],
    history: &[HistoryRecord],
) -> Result<Vec<SelectedFile<'a>>, SchemalaneError> {
    if let Some(row) = history.iter().find(|row| !row.success) {
        return Err(SchemalaneError::FailedHistory(row.script.clone()));
    }
    validate_history_shape(history)?;
    let rows: Vec<_> = history.iter().map(shared_history_row).collect();
    SchemalaneMigrator::ensure_no_blocking_history(migrations, &rows)?;
    validate_applied_versions(migrations, history)?;
    let applied_scripts: HashSet<_> = rows
        .iter()
        .filter(|row| row.migration_type == "SQL")
        .map(|row| row.script.as_str())
        .collect();
    let baseline = baseline_version(&rows);
    Ok(files
        .into_iter()
        .filter(|file| {
            !applied_scripts.contains(file.migration.script.as_str())
                && !version_is_covered_by_baseline(&file.migration.version, baseline.as_ref())
        })
        .collect())
}

pub(super) fn validate_applied_versions(
    migrations: &[DiscoveredMigration],
    history: &[HistoryRecord],
) -> Result<(), SchemalaneError> {
    let local_versions: HashMap<_, _> = migrations
        .iter()
        .map(|migration| (migration.script.as_str(), &migration.version))
        .collect();
    for row in history
        .iter()
        .filter(|row| row.success && row.migration_type == "SQL")
    {
        if let Some(expected) = local_versions.get(row.script.as_str()) {
            let version = row
                .version
                .as_deref()
                .and_then(|version| ParsedVersion::parse(version).ok());
            if version.as_ref() != Some(*expected) {
                return Err(SchemalaneError::Drift(format!(
                    "ClickHouse applied script {:?} has a different version",
                    row.script
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn validate_history_shape(history: &[HistoryRecord]) -> Result<(), SchemalaneError> {
    let mut scripts = HashSet::new();
    for row in history {
        let known_type = match row.migration_type.as_str() {
            "SQL" => row.version.is_some() && row.checksum.is_some(),
            "BASELINE" => row.version.is_some(),
            _ => false,
        };
        if !known_type || !scripts.insert(row.script.as_str()) {
            return Err(SchemalaneError::Drift(format!(
                "ClickHouse history has an unsupported or duplicate entry for {:?}",
                row.script
            )));
        }
    }
    Ok(())
}

pub(super) fn shared_history_row(row: &HistoryRecord) -> HistoryRow {
    HistoryRow {
        installed_rank: row.installed_rank,
        version: row.version.clone(),
        description: row.description.clone(),
        migration_type: row.migration_type.clone(),
        script: row.script.clone(),
        checksum: row.checksum,
        installed_on: row.installed_on_ms.to_string(),
        execution_time: row.execution_time,
        success: row.success,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn migration(version: &str, script: &str, checksum: i32) -> DiscoveredMigration {
        DiscoveredMigration {
            version: ParsedVersion::parse(version).unwrap(),
            version_text: version.to_owned(),
            description_display: script.to_owned(),
            script: script.to_owned(),
            checksum: Some(checksum),
            migration_type: MigrationType::Sql,
            source: MigrationSource::SqlFile {
                path: script.into(),
                content: "DROP TABLE test".to_owned(),
            },
        }
    }

    fn applied(version: &str, script: &str, checksum: i32) -> HistoryRecord {
        HistoryRecord {
            installed_rank: 1,
            version: Some(version.to_owned()),
            description: script.to_owned(),
            migration_type: "SQL".to_owned(),
            script: script.to_owned(),
            checksum: Some(checksum),
            installed_by: "tester".to_owned(),
            installed_on_ms: 0,
            execution_time: 0,
            success: true,
        }
    }

    #[test]
    fn selects_ordered_pending_files_and_skips_exact_applied_versions() {
        let files = [
            migration("1", "V1__first.sql", 10),
            migration("2", "V2__second.sql", 20),
            migration("10", "V10__third.sql", 30),
        ];
        let history = [applied("1.0", "V1__first.sql", 10)];
        let planned =
            select_pending_files(local_sql_files(&files).unwrap(), &files, &history).unwrap();
        assert_eq!(
            planned
                .iter()
                .map(|file| file.migration.version_text.as_str())
                .collect::<Vec<_>>(),
            ["2", "10"]
        );
        let reverse = [files[2].clone(), files[1].clone()];
        assert!(local_sql_files(&reverse).is_err());
    }

    #[test]
    fn blocks_failed_rows_out_of_order_files_and_drift_before_migration_planning() {
        let files = [
            migration("1", "V1__first.sql", 10),
            migration("2", "V2__second.sql", 20),
        ];
        let reconcile = |history: &[HistoryRecord]| {
            select_pending_files(local_sql_files(&files).unwrap(), &files, history)
        };
        assert!(matches!(
            reconcile(&[applied("2", "V2__second.sql", 20)]),
            Err(SchemalaneError::Validation(_))
        ));
        assert!(matches!(
            reconcile(&[applied("1", "V1__first.sql", 11)]),
            Err(SchemalaneError::Drift(_))
        ));
        assert!(matches!(
            reconcile(&[applied("0", "V1__first.sql", 10)]),
            Err(SchemalaneError::Drift(_))
        ));
        let mut row = applied("1", "V1__first.sql", 10);
        row.success = false;
        assert!(matches!(
            reconcile(&[row]),
            Err(SchemalaneError::FailedHistory(_))
        ));
    }

    #[test]
    fn replay_requires_audited_first_pending_file_and_one_trailing_failure() {
        let mut first = migration("1", "V1__first.sql", 10);
        let MigrationSource::SqlFile { content, .. } = &mut first.source else {
            panic!("expected SQL fixture");
        };
        *content = "\u{feff}\n\n-- schemalane: repeat-safe\r\nDROP TABLE IF EXISTS work".to_owned();
        let second = migration("2", "V2__second.sql", 20);
        let mut failed = applied("1", "V1__first.sql", 10);
        failed.success = false;
        failed.installed_rank = 7;
        let migrations = [first.clone(), second];
        let reconcile = |history: &[HistoryRecord]| {
            select_files_for_up(local_sql_files(&migrations).unwrap(), &migrations, history)
        };

        let replay = reconcile(std::slice::from_ref(&failed)).unwrap();
        assert_eq!(replay.replay.unwrap().installed_rank(), 7);
        assert_eq!(replay.files[0].migration.script, "V1__first.sql");
        assert_eq!(replay.files[1].migration.script, "V2__second.sql");

        let mut changed = failed.clone();
        changed.checksum = Some(99);
        assert!(matches!(
            reconcile(&[changed]),
            Err(SchemalaneError::FailedHistory(_))
        ));
        let mut later = applied("2", "V2__second.sql", 20);
        later.installed_rank = 8;
        assert!(matches!(
            reconcile(&[failed.clone(), later.clone()]),
            Err(SchemalaneError::FailedHistory(_))
        ));
        later.success = false;
        assert!(matches!(
            reconcile(&[failed.clone(), later]),
            Err(SchemalaneError::FailedHistory(_))
        ));

        let mut renamed = failed;
        renamed.script = "V1__renamed.sql".to_owned();
        assert!(matches!(
            reconcile(&[renamed]),
            Err(SchemalaneError::FailedHistory(_))
        ));
        assert!(!declares_repeat_safe(
            "-- an earlier note\n-- schemalane: repeat-safe\nDROP TABLE IF EXISTS work"
        ));
    }
}
