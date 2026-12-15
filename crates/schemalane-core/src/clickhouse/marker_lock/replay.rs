use super::{
    DurableHistory, RecordedPendingHistory, RequestClass, backquoted, confirm_idle_history,
    send_marker_write,
};
use crate::{
    CancelToken, SchemalaneError,
    clickhouse::{
        failed,
        history_contents::{HistoryRecord, HistorySnapshot},
        reconciliation::SelectedFile,
    },
};
use std::fmt::Write as _;
use tokio_rustls::rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256;

const PREFIX: &str = "schemalane:repeat-safe:v1:";

fn fingerprint(
    snapshot: &HistorySnapshot,
    row: &HistoryRecord,
    source: &str,
) -> Result<String, SchemalaneError> {
    let algorithm = TLS13_AES_128_GCM_SHA256
        .tls13()
        .ok_or_else(|| SchemalaneError::Internal("SHA-256 unavailable".into()))?;
    let mut digest = algorithm.common.hash_provider.start();
    digest.update(snapshot.table_uuid().as_str().as_bytes());
    digest.update(&row.installed_rank.to_be_bytes());
    digest.update(&row.installed_on_ms.to_be_bytes());
    digest.update(row.script.as_bytes());
    digest.update(&[0]);
    digest.update(source.as_bytes());
    let mut proof = String::from(PREFIX);
    for byte in digest.finish().as_ref() {
        let _ = write!(proof, "{byte:02x}");
    }
    Ok(proof)
}

pub(in crate::clickhouse::marker_lock) fn validate_repeat_safe_comment(
    snapshot: &HistorySnapshot,
) -> Result<(), SchemalaneError> {
    if snapshot
        .comment()
        .is_some_and(|comment| !comment.is_empty() && !comment.starts_with(PREFIX))
    {
        return Err(SchemalaneError::Validation(
            "repeat-safe requires the history table comment to be reserved for replay evidence"
                .into(),
        ));
    }
    Ok(())
}

impl SelectedFile<'_> {
    pub(in crate::clickhouse::marker_lock) fn repeat_safe(&self) -> bool {
        self.source
            .strip_prefix('\u{feff}')
            .unwrap_or(self.source)
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            == Some("-- schemalane: repeat-safe")
    }
    pub(in crate::clickhouse::marker_lock) fn can_replay(
        &self,
        snapshot: &HistorySnapshot,
    ) -> Result<bool, SchemalaneError> {
        let Some(row) = snapshot.sole_trailing_failure() else {
            return Ok(false);
        };
        Ok(self.repeat_safe()
            && row.migration_type == "SQL"
            && row.checksum == self.migration.checksum
            && row.version.as_ref() == Some(&self.migration.version_text)
            && row.script == self.migration.script
            && snapshot.comment() == Some(fingerprint(snapshot, row, self.source)?.as_str()))
    }
}

impl<'target> DurableHistory<'target> {
    pub(in crate::clickhouse::marker_lock) async fn stamp_file(
        &mut self,
        snapshot: &HistorySnapshot,
        file: &SelectedFile<'_>,
        installed_by: &str,
        now: i64,
        cancel: &CancelToken,
    ) -> Result<(), SchemalaneError> {
        if !file.repeat_safe() {
            return Ok(());
        }
        validate_repeat_safe_comment(snapshot)?;
        let row = snapshot
            .next_pending(&file.history_entry(installed_by, now))
            .map_err(failed)?;
        let proof = fingerprint(snapshot, &row, file.source)?;
        self.marker
            .require_storage_write_marker(cancel)
            .await
            .map_err(failed)?;
        confirm_idle_history(&mut self.marker, cancel)
            .await
            .map_err(failed)?;
        let sql = format!(
            "ALTER TABLE {}.{} MODIFY COMMENT '{proof}'",
            backquoted(self.marker.bound.database()),
            backquoted(&self.table)
        );
        let post = self
            .marker
            .bound
            .prepare_checked(RequestClass::Work, 0)
            .map_err(failed)?;
        let work_id = post.query_id().to_owned();
        if let Err(error) = send_marker_write(post, &sql, cancel).await {
            self.marker
                .bound
                .cancel_and_observe_empty_work(&work_id, 0)
                .await
                .map_err(failed)?;
            return Err(failed(error));
        }
        confirm_idle_history(&mut self.marker, cancel)
            .await
            .map_err(failed)?;
        if !self
            .marker
            .bound
            .confirms_table_comment(&self.table, snapshot.table_uuid(), &proof, 0)
            .await
            .map_err(failed)?
        {
            return Err(SchemalaneError::Drift(
                "ClickHouse replay evidence was not persisted".into(),
            ));
        }
        Ok(())
    }

    pub(in crate::clickhouse::marker_lock) async fn resume_file(
        mut self,
        snapshot: &HistorySnapshot,
        file: &SelectedFile<'_>,
        cancel: &CancelToken,
    ) -> Result<RecordedPendingHistory<'target>, SchemalaneError> {
        let before = self
            .marker
            .read_history_snapshot(&self.table, cancel)
            .await
            .map_err(failed)?;
        if !snapshot.same_contents(&before)
            || !file.can_replay(&before)?
            || before.table_uuid() != self.layout.table_uuid()
            || !self
                .marker
                .bound
                .observe_database_migration_work_idle(0)
                .await
                .map_err(failed)?
        {
            return Err(SchemalaneError::FailedHistory(
                file.migration.script.clone(),
            ));
        }
        confirm_idle_history(&mut self.marker, cancel)
            .await
            .map_err(failed)?;
        let row = before
            .sole_trailing_failure()
            .ok_or_else(|| SchemalaneError::FailedHistory(file.migration.script.clone()))?
            .clone();
        Ok(RecordedPendingHistory {
            durable: self,
            row,
            snapshot: before,
        })
    }
}
