use super::{HeldMarker, RequestClass, TransportError};
use serde::Deserialize;

#[derive(Deserialize)]
struct QueryEvidence {
    previous_finished: u8,
    current_events: Vec<String>,
    pool_active: String,
    pool_size: String,
}

pub(super) enum AlterOutcome {
    Complete,
    Uncertain(String),
}

impl HeldMarker<'_> {
    pub(super) async fn alter_outcome(
        &mut self,
        work_id: &str,
        ordinal: u32,
    ) -> Result<AlterOutcome, TransportError> {
        let sessions = self.bound.verified_sessions()?;
        if !sessions.owns_work_query(work_id) {
            return Err(TransportError::UnknownWorkQuery);
        }
        let prefix = sessions.work_prefix();
        let previous = work_id
            .strip_prefix(&prefix)
            .and_then(|number| number.parse::<u64>().ok())
            .and_then(|number| number.checked_sub(1))
            .filter(|number| *number > 0)
            .ok_or(TransportError::UnknownWorkQuery)?;
        self.bound.require_no_system_row_policies(ordinal).await?;
        let (flush, id) = self
            .bound
            .prepare_checked(RequestClass::Control, ordinal)?
            .send("SYSTEM FLUSH LOGS")
            .await?;
        flush.completed().acknowledge_write(&id)?;
        let sql = format!(
            "SELECT toUInt8(countIf(query_id = '{prefix}{previous}' AND type = 'QueryFinish') = 1) AS previous_finished, \
            groupArrayIf(toString(type), query_id = '{work_id}') AS current_events, \
            (SELECT toString(sum(value)) FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolTask') AS pool_active, \
            (SELECT toString(sum(value)) FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolSize') AS pool_size \
            FROM system.query_log WHERE is_initial_query AND query_id IN ('{prefix}{previous}', '{work_id}') FORMAT JSON"
        );
        let (response, id) = self
            .bound
            .prepare_checked(RequestClass::Control, ordinal)?
            .send(&sql)
            .await?;
        let rows = response.completed().read_rows::<QueryEvidence>(
            &id,
            &[
                ("previous_finished", "UInt8"),
                ("current_events", "Array(String)"),
                ("pool_active", "String"),
                ("pool_size", "String"),
            ],
        )?;
        let [row] = rows.as_slice() else {
            return Ok(AlterOutcome::Uncertain(
                "incomplete query log result".into(),
            ));
        };
        let pending = self
            .bound
            .observe_pending_mutations(&self.table_uuid, ordinal)
            .await?;
        let work_idle = self.bound.observe_work_idle(ordinal).await?;
        if row.previous_finished == 1
            && row
                .current_events
                .iter()
                .filter(|event| event.as_str() == "QueryFinish")
                .count()
                == 1
            && row
                .current_events
                .iter()
                .all(|event| matches!(event.as_str(), "QueryStart" | "QueryFinish"))
            && pending.is_empty()
            && work_idle
        {
            return Ok(AlterOutcome::Complete);
        }
        let state = if row.previous_finished == 1 && row.current_events.is_empty() {
            "not run"
        } else {
            "uncertain"
        };
        let details = pending
            .into_iter()
            .map(|mutation| {
                format!(
                    "{:?} {:?}: parts_to_do={}, latest_fail_reason={:?}",
                    mutation.table_name,
                    mutation.mutation_id,
                    mutation.parts_to_do,
                    mutation.latest_fail_reason
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        Ok(AlterOutcome::Uncertain(format!(
            "{state}, pool {}/{}, unfinished mutations [{details}]",
            row.pool_active, row.pool_size
        )))
    }
}
