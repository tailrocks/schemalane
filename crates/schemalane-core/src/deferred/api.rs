//! Public methods of [`SchemalaneMigrator`] for deferred objects.

use deadpool_postgres::Pool;
use futures_util::StreamExt;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tokio_postgres::{Client, Transaction};

use super::comments::{Work, finish_work, verify_comment};
use super::run::{
    choose_constraint_name, create_foreign_key, create_index, fk_not_valid_sql, foreign_key_oid,
    foreign_key_reference, has_event_triggers, has_partitioned_index_target, index_catalog,
    index_sql, index_target_names, key_index_sql, promote_key, use_entry_context,
    validate_foreign_key, validate_index_replay, validate_key_replay,
};
use super::{
    ApplyDeferredOptions, ApplyDeferredReport, DeferPolicy, DeferredEntry, DeferredReport,
    DeferredRepository, DeferredStatus, DeferredVerification, FkMode, VerifiedEntry,
};
use crate::execute::millis_i32;
use crate::{
    MigrationObserver, NoopMigrationObserver, RunReport, SchemalaneError, SchemalaneMigrator,
};

const WORKER_ACQUIRE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);
const APPLY_ACQUIRE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

fn contention_delay() -> std::time::Duration {
    static NEXT_SLOT: AtomicU64 = AtomicU64::new(0);
    let slot = NEXT_SLOT.fetch_add(1, Ordering::Relaxed) % 8;
    std::time::Duration::from_millis(50 + slot * 1_250)
}

fn apply_acquire_timeout() -> SchemalaneError {
    SchemalaneError::Internal(
        "timed out acquiring the deferred apply coordinator, target lock, and worker".to_owned(),
    )
}

impl SchemalaneMigrator {
    pub(crate) fn deferred_repository(&self) -> DeferredRepository {
        DeferredRepository::new(&self.config.schema, &self.config.history_table)
    }

    /// Applies pending migrations like [`up`](Self::up), recording statements that match
    /// `policy` (secondary indexes, foreign keys) instead of executing them.
    ///
    /// The history rows and checksums are exactly those of a plain `up`. Run
    /// [`apply_deferred`](Self::apply_deferred) after the bulk load to create the objects.
    /// A later statement that drops, renames or otherwise depends on a deferred object makes
    /// the migrator execute that object first, so the final schema equals a plain `up`.
    pub async fn up_deferred(
        &self,
        pool: &Pool,
        policy: &DeferPolicy,
    ) -> Result<RunReport, SchemalaneError> {
        self.up_deferred_with_observer(pool, policy, &NoopMigrationObserver)
            .await
    }

    /// [`up_deferred`](Self::up_deferred) with lifecycle events, including
    /// [`MigrationObserver::on_sql_statement_deferred`].
    pub async fn up_deferred_with_observer<O>(
        &self,
        pool: &Pool,
        policy: &DeferPolicy,
        observer: &O,
    ) -> Result<RunReport, SchemalaneError>
    where
        O: MigrationObserver + ?Sized,
    {
        self.run_up(pool, observer, Some(policy)).await
    }

    /// Recreates the schema like [`fresh`](Self::fresh), deferring statements that match
    /// `policy`. Destructive; requires `confirmed == true`.
    pub async fn fresh_deferred(
        &self,
        pool: &Pool,
        confirmed: bool,
        policy: &DeferPolicy,
    ) -> Result<RunReport, SchemalaneError> {
        self.fresh_deferred_with_observer(pool, confirmed, policy, &NoopMigrationObserver)
            .await
    }

    /// [`fresh_deferred`](Self::fresh_deferred) with lifecycle events.
    pub async fn fresh_deferred_with_observer<O>(
        &self,
        pool: &Pool,
        confirmed: bool,
        policy: &DeferPolicy,
        observer: &O,
    ) -> Result<RunReport, SchemalaneError>
    where
        O: MigrationObserver + ?Sized,
    {
        self.run_fresh(pool, confirmed, observer, Some(policy))
            .await
    }

    /// Lists the deferred set without changing the database.
    pub async fn deferred_status(&self, pool: &Pool) -> Result<DeferredReport, SchemalaneError> {
        let client = pool.get().await?;
        let entries = self.deferred_repository().load(&**client).await?;
        let pending = entries
            .iter()
            .filter(|entry| entry.status == DeferredStatus::Pending)
            .count();
        Ok(DeferredReport {
            schema: self.config.schema.clone(),
            table: self.deferred_repository().table_name().to_owned(),
            pending,
            applied: entries.len() - pending,
            entries,
        })
    }

    /// Executes every pending deferred statement: indexes first, then foreign keys.
    ///
    /// Holds the migration advisory lock. Each entry is marked applied as soon as it
    /// succeeds, so a failed call can be repeated and resumes with the remaining entries.
    /// Up to `options.parallelism` tables have indexes built at the same time. Foreign keys
    /// run one by one. Concurrent builds require PostgreSQL 12 and a pool of at least
    /// two connections; their object identity is captured before the build completes.
    pub async fn apply_deferred(
        &self,
        pool: &Pool,
        options: &ApplyDeferredOptions,
    ) -> Result<ApplyDeferredReport, SchemalaneError> {
        let migrator = Self::new(self.config.clone());
        let pool = pool.clone();
        let options = options.clone();
        // The task owns its coordinator session until every worker has completed, even
        // when the caller drops its future with writes still in flight.
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + APPLY_ACQUIRE_TIMEOUT;
            loop {
                if tokio::time::Instant::now() >= deadline {
                    return Err(apply_acquire_timeout());
                }
                let (session, lock_id) =
                    tokio::time::timeout_at(deadline, migrator.acquire_locked_session(&pool))
                        .await
                        .map_err(|_| apply_acquire_timeout())??;
                match migrator
                    .apply_deferred_locked(&pool, &options, session, lock_id, deadline)
                    .await?
                {
                    Some(report) => return Ok(report),
                    None => {
                        // Separate simultaneous retries by more than a worker checkout
                        // attempt so they do not repeatedly take the last pool slots together.
                        tokio::time::sleep_until(
                            (tokio::time::Instant::now() + contention_delay()).min(deadline),
                        )
                        .await;
                    }
                }
            }
        })
        .await
        .map_err(|error| SchemalaneError::Internal(format!("deferred apply task: {error}")))?
    }

    async fn apply_deferred_locked(
        &self,
        pool: &Pool,
        options: &ApplyDeferredOptions,
        mut session: crate::migrator::OwnedSession,
        lock_id: i64,
        deadline: tokio::time::Instant,
    ) -> Result<Option<ApplyDeferredReport>, SchemalaneError> {
        let repository = self.deferred_repository();
        let result = async {
            let client: &mut Client = &mut session;
            crate::sql_analysis::ensure_lexical_settings(client).await?;
            self.set_search_path(client).await?;
            repository.validate_namespace(client).await?;
            repository
                .validate_history(client, &self.config.history_table)
                .await?;
            let history = self.history_repository();
            if history.exists(client).await? {
                let migrations = self.discover_migrations()?;
                Self::ensure_no_blocking_history(&migrations, &history.load(client).await?)?;
            }
            apply_session_settings(client, &options.session_settings).await?;
            crate::sql_analysis::ensure_lexical_settings(client).await?;
            let entries = repository.load(client).await?;
            let migrations = self.discover_migrations()?;
            let history_rows = if history.exists(client).await? {
                history.load(client).await?
            } else {
                Vec::new()
            };
            Self::ensure_pending_origins(&entries, &migrations, &history_rows, false)?;
            if entries
                .iter()
                .any(|entry| entry.status == DeferredStatus::Pending)
                && has_event_triggers(client).await?
            {
                return Err(SchemalaneError::Validation(
                    "cannot apply deferred statements while event triggers exist".to_owned(),
                ));
            }
            let already_applied = entries
                .iter()
                .filter(|entry| entry.status != DeferredStatus::Pending)
                .count();
            let (indexes, foreign_keys): (Vec<_>, Vec<_>) = Work::pending(entries)
                .into_iter()
                .partition(|work| work.entry.kind.is_build());
            let mut worker =
                if options.concurrently && indexes.iter().any(|work| !work.entry.index_started) {
                    if pool.status().max_size < 2 {
                        return Err(SchemalaneError::Validation(
                        "concurrent deferred index builds need a pool of at least two connections"
                            .to_owned(),
                    ));
                    }
                    let worker_deadline =
                        (tokio::time::Instant::now() + WORKER_ACQUIRE_TIMEOUT).min(deadline);
                    match tokio::time::timeout_at(worker_deadline, pool.get()).await {
                        Ok(result) => Some(crate::migrator::OwnedSession::new(result?)),
                        Err(_) => return Ok(None),
                    }
                } else {
                    None
                };
            let mut applied = self
                .apply_indexes(pool, client, &repository, indexes, options, &mut worker)
                .await?;
            drop(worker);
            for work in foreign_keys {
                let result = apply_foreign_key(client, &repository, &work, options.fk_mode).await;
                applied.extend(result.map_err(|error| entry_error(error, &work.entry))?);
            }
            Ok(Some(ApplyDeferredReport {
                applied,
                already_applied,
            }))
        }
        .await;
        if matches!(result, Ok(None)) {
            drop(session);
            return result;
        }
        Self::finish_locked_session(&session, lock_id, result).await
    }

    async fn apply_indexes(
        &self,
        pool: &Pool,
        session: &mut Client,
        repository: &DeferredRepository,
        indexes: Vec<Work>,
        options: &ApplyDeferredOptions,
        worker: &mut Option<crate::migrator::OwnedSession>,
    ) -> Result<Vec<DeferredEntry>, SchemalaneError> {
        if options.concurrently {
            preflight_concurrent_index_targets(session, &indexes).await?;
            let mut applied = Vec::with_capacity(indexes.len());
            for work in indexes {
                let result =
                    apply_concurrent_index(worker, session, repository, &work, options).await;
                applied.extend(result.map_err(|error| entry_error(error, &work.entry))?);
            }
            return Ok(applied);
        }
        let workers = options
            .parallelism
            .min(pool.status().max_size.saturating_sub(1))
            .max(1);
        if workers == 1 || indexes.len() < 2 {
            return apply_index_group(session, repository, indexes, options.concurrently).await;
        }
        // A partitioned build creates child indexes with generated names, potentially
        // in other schemas. Preserve origin order against every other index build.
        let targets = index_target_names(indexes.iter().map(|work| &work.entry));
        if has_partitioned_index_target(session, &targets).await? {
            return apply_index_group(session, repository, indexes, options.concurrently).await;
        }
        // Named indexes on different tables can build in parallel. PostgreSQL chooses
        // unnamed indexes' names from the entire schema's namespace, so any schema
        // with unnamed indexes must preserve origin order across its tables.
        let ordered_schemas = indexes
            .iter()
            .map(|work| &work.entry)
            .filter(|entry| entry.object_name.is_none())
            .map(|entry| entry.target_schema.clone())
            .collect::<BTreeSet<_>>();
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for work in indexes {
            let entry = &work.entry;
            let relation = (!ordered_schemas.contains(&entry.target_schema))
                .then(|| entry.relation_name.clone());
            groups
                .entry((entry.target_schema.clone(), relation))
                .or_default()
                .push(work);
        }
        let results: Vec<Result<Vec<DeferredEntry>, SchemalaneError>> =
            futures_util::stream::iter(groups.into_values())
                .map(|entries| async move {
                    // The connection is detached: it carries session settings and must not
                    // return to the caller's pool.
                    let object = tokio::time::timeout(WORKER_ACQUIRE_TIMEOUT, pool.get())
                        .await
                        .map_err(|_| {
                            SchemalaneError::Internal(
                                "timed out acquiring a deferred apply worker connection".to_owned(),
                            )
                        })??;
                    let mut connection = crate::migrator::OwnedSession::new(object);
                    self.set_search_path(&connection).await?;
                    apply_session_settings(&connection, &options.session_settings).await?;
                    apply_index_group(&mut connection, repository, entries, options.concurrently)
                        .await
                })
                .buffer_unordered(workers)
                .collect()
                .await;
        let mut applied = Vec::new();
        let mut first_error = None;
        for result in results {
            match result {
                Ok(entries) => applied.extend(entries),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        applied.sort_by_key(|entry| entry.seq);
        Ok(applied)
    }

    /// Checks the deferred set against the catalogs. An applied index must exist and be
    /// ready and valid. A foreign key must exist and be validated unless it was written
    /// as `NOT VALID`. The last deferred comment on each object must match until a
    /// later SQL migration supersedes it.
    /// Pending entries make the result not `ok`. Entries a later migration forced into
    /// place, which that migration may have dropped again, are reported but not required.
    pub async fn verify_deferred(
        &self,
        pool: &Pool,
    ) -> Result<DeferredVerification, SchemalaneError> {
        let client = pool.get().await?;
        let entries = self.deferred_repository().load(&**client).await?;
        let mut verified = Vec::with_capacity(entries.len());
        let mut ok = true;
        for entry in &entries {
            let (exists, valid, expected_validation) = if entry.kind.is_comment() {
                verify_comment(&**client, entry, &entries).await?
            } else {
                let (exists, valid) = if entry.status == DeferredStatus::Applied {
                    Self::check_catalog(&client, entry).await?
                } else {
                    (false, false)
                };
                (
                    exists,
                    valid,
                    entry.kind.is_index()
                        || entry.kind.is_key_constraint()
                        || !fk_not_valid_sql(&entry.sql)?.1,
                )
            };
            if entry.status != DeferredStatus::Superseded
                && !entry.flushed
                && !(exists && (valid || !expected_validation))
            {
                ok = false;
            }
            verified.push(VerifiedEntry {
                entry: entry.clone(),
                exists,
                valid,
                expected_validation,
            });
        }
        Ok(DeferredVerification {
            entries: verified,
            ok,
        })
    }

    async fn check_catalog(
        client: &Client,
        entry: &DeferredEntry,
    ) -> Result<(bool, bool), SchemalaneError> {
        let Some(name) = entry.created_name() else {
            return Ok((false, false));
        };
        let schema = &entry.target_schema;
        let row = if entry.kind.is_index() {
            client
                .query_opt(
                    "SELECT (i.indisvalid AND i.indisready) AS valid FROM pg_catalog.pg_index i \
                     JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid \
                     JOIN pg_catalog.pg_class r ON r.oid = i.indrelid \
                     JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace \
                     WHERE n.nspname = $1 AND r.relname = $2 AND c.relname = $3 AND c.oid = $4",
                    &[&schema, &entry.relation_name, &name, &entry.created_oid],
                )
                .await?
        } else if entry.kind.is_key_constraint() {
            let contype = entry.kind.constraint_type().unwrap_or('p').to_string();
            client
                .query_opt(
                    "SELECT k.convalidated AS valid FROM pg_catalog.pg_constraint k \
                     JOIN pg_catalog.pg_class r ON r.oid = k.conrelid \
                     JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace \
                     WHERE n.nspname = $1 AND r.relname = $2 AND k.conname = $3 \
                     AND k.contype::text = $4 AND k.conparentid = 0 AND k.oid = $5",
                    &[
                        &schema,
                        &entry.relation_name,
                        &name,
                        &contype,
                        &entry.created_oid,
                    ],
                )
                .await?
        } else {
            let referenced = foreign_key_reference(&entry.sql)?;
            client
                .query_opt(
                    "SELECT k.convalidated AS valid FROM pg_catalog.pg_constraint k \
                     JOIN pg_catalog.pg_class r ON r.oid = k.conrelid \
                     JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace \
                     WHERE n.nspname = $1 AND r.relname = $2 AND k.conname = $3 \
                     AND k.contype = 'f' AND k.confrelid = pg_catalog.to_regclass($4) AND k.oid = $5",
                    &[
                        &schema,
                        &entry.relation_name,
                        &name,
                        &referenced,
                        &entry.created_oid,
                    ],
                )
                .await?
        };
        Ok(row.map_or((false, false), |row| (true, row.get("valid"))))
    }
}

async fn preflight_concurrent_index_targets(
    client: &impl tokio_postgres::GenericClient,
    indexes: &[Work],
) -> Result<(), SchemalaneError> {
    if indexes.is_empty() {
        return Ok(());
    }
    let targets: Vec<String> = indexes
        .iter()
        .map(|work| &work.entry)
        .map(|entry| crate::ident::qualified_table(&entry.target_schema, &entry.relation_name))
        .collect();
    let rows = client.query(
        "SELECT target.name, c.relkind::text FROM pg_catalog.unnest($1::text[]) WITH ORDINALITY AS target(name, ordinal) LEFT JOIN pg_catalog.pg_class c ON c.oid = pg_catalog.to_regclass(target.name) ORDER BY target.ordinal",
        &[&targets],
    ).await?;
    for row in rows {
        let target: String = row.get(0);
        let kind: Option<String> = row.get(1);
        if kind.as_deref() != Some("r") {
            return Err(SchemalaneError::Validation(format!(
                "cannot build a deferred index concurrently on {target}: target is missing or is not an ordinary table"
            )));
        }
    }
    Ok(())
}

async fn apply_index_group(
    client: &mut Client,
    repository: &DeferredRepository,
    indexes: Vec<Work>,
    concurrently: bool,
) -> Result<Vec<DeferredEntry>, SchemalaneError> {
    let mut applied = Vec::with_capacity(indexes.len());
    for work in indexes {
        let result = apply_index(client, repository, &work, concurrently).await;
        applied.extend(result.map_err(|error| entry_error(error, &work.entry))?);
    }
    Ok(applied)
}

async fn apply_index(
    client: &mut Client,
    repository: &DeferredRepository,
    work: &Work,
    concurrently: bool,
) -> Result<Vec<DeferredEntry>, SchemalaneError> {
    let entry = &work.entry;
    let started = Instant::now();
    use_entry_context(client, entry).await?;
    if entry.kind.is_key_constraint() {
        return apply_key_constraint(client, repository, work).await;
    }
    if entry.index_started {
        return finish_concurrent_index(client, repository, work, entry.index_oid, started).await;
    }
    debug_assert!(!concurrently);
    let transaction = client.transaction().await?;
    let name = create_index(&transaction, entry, false).await?;
    let applied = record_applied(&transaction, repository, work, &name, started, None).await?;
    transaction.commit().await?;
    Ok(applied)
}

async fn apply_concurrent_index(
    worker: &mut Option<crate::migrator::OwnedSession>,
    client: &mut Client,
    repository: &DeferredRepository,
    work: &Work,
    options: &ApplyDeferredOptions,
) -> Result<Vec<DeferredEntry>, SchemalaneError> {
    let entry = &work.entry;
    let started = Instant::now();
    use_entry_context(client, entry).await?;
    if entry.index_started {
        return finish_concurrent_index(client, repository, work, entry.index_oid, started).await;
    }
    let key_name = if entry.kind.is_key_constraint() {
        validate_key_replay(client, entry).await?;
        if let Some(name) = &entry.resolved_name {
            Some(name.clone())
        } else {
            let name = choose_constraint_name(client, entry).await?;
            repository
                .record_resolved_name(client, entry.seq, &name)
                .await?;
            Some(name)
        }
    } else {
        validate_index_replay(client, entry).await?;
        None
    };
    let version: String = client
        .query_one("SHOW server_version_num", &[])
        .await?
        .get(0);
    if version.parse::<u32>().unwrap_or(0) < 120_000 {
        return Err(SchemalaneError::Validation(
            "concurrent deferred index builds require PostgreSQL 12 or newer".to_owned(),
        ));
    }
    let connection = worker.take().ok_or_else(|| {
        SchemalaneError::Internal("concurrent deferred index worker was not acquired".to_owned())
    })?;
    apply_session_settings(&connection, &options.session_settings).await?;
    use_entry_context(&*connection, entry).await?;
    let backend = connection.query_one("SELECT pid, extract(epoch FROM backend_start)::float8 FROM pg_catalog.pg_stat_activity WHERE pid = pg_catalog.pg_backend_pid()", &[]).await?;
    let pid: i32 = backend.get(0);
    let backend_start: f64 = backend.get(1);
    let sql = if let Some(name) = &key_name {
        key_index_sql(&entry.sql, name, true)?
    } else {
        index_sql(&entry.sql, true)?
    };
    let relation = crate::ident::qualified_table(&entry.target_schema, &entry.relation_name);
    let blocker = client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
        .start()
        .await?;
    blocker
        .batch_execute(&format!("LOCK TABLE {relation} IN ROW EXCLUSIVE MODE"))
        .await?;
    let baseline: Vec<u32> = index_catalog(&blocker, entry)
        .await?
        .into_iter()
        .map(|index| index.oid)
        .collect();
    // Prime the statistics snapshot before the worker starts; every later poll must refresh it.
    blocker
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_stat_progress_create_index WHERE pid = $1",
            &[&pid],
        )
        .await?;
    blocker.batch_execute("SAVEPOINT progress_poll").await?;
    repository
        .record_index_start(&*connection, entry.seq)
        .await?;
    let builder = tokio::spawn(async move {
        let result = connection.batch_execute(&sql).await;
        (connection, result)
    });
    let observation: Result<Option<u32>, SchemalaneError> = async {
        for _ in 0..600 {
            if builder.is_finished() { break; }
            blocker.batch_execute("SELECT pg_catalog.pg_stat_clear_snapshot()").await?;
            if let Some(row) = blocker.query_opt(
                "SELECT p.index_relid FROM pg_catalog.pg_stat_progress_create_index p JOIN pg_catalog.pg_stat_activity a ON a.pid = p.pid WHERE p.pid = $1 AND p.relid = pg_catalog.to_regclass($2) AND p.phase = 'waiting for writers before build' AND p.index_relid <> 0 AND extract(epoch FROM a.backend_start)::float8 = $3",
                &[&pid, &relation, &backend_start],
            ).await? {
                let oid: u32 = row.get(0);
                repository.record_index_oid(&blocker, entry.seq, oid).await?;
                return Ok(Some(oid));
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Ok(None)
    }.await;
    let (result, release) = if matches!(&observation, Ok(Some(_))) {
        let release = blocker.commit().await;
        (builder.await, release)
    } else {
        let recovered = blocker
            .batch_execute("ROLLBACK TO SAVEPOINT progress_poll")
            .await
            .is_ok();
        if !builder.is_finished() {
            let cancelled = if recovered {
                blocker
                    .query_opt("SELECT pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_stat_activity WHERE pid = $1 AND extract(epoch FROM backend_start)::float8 = $2", &[&pid, &backend_start])
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.get::<_, bool>(0))
            } else {
                false
            };
            if !cancelled {
                let terminated = if recovered {
                    blocker.query_opt("SELECT pg_catalog.pg_terminate_backend(pid) FROM pg_catalog.pg_stat_activity WHERE pid = $1 AND extract(epoch FROM backend_start)::float8 = $2", &[&pid, &backend_start]).await.ok().flatten().is_some_and(|row| row.get::<_, bool>(0))
                } else {
                    false
                };
                if !terminated {
                    builder.abort();
                }
            }
        }
        // Do not release the writer lock until the build future has stopped.
        let result = builder.await;
        let release = blocker.rollback().await;
        (result, release)
    };
    let (connection, result) = result
        .map_err(|error| SchemalaneError::Internal(format!("concurrent index task: {error}")))?;
    *worker = Some(connection);
    release?;
    if let Err(error) = result {
        if !matches!(&observation, Ok(Some(_))) {
            let cleanup = async {
                // The builder has stopped, so a catalog snapshot can establish
                // whether it left an index without waiting on another DDL lock.
                let after = index_catalog(client, entry).await?;
                if after.iter().all(|index| baseline.contains(&index.oid)) {
                    repository.reset_unstarted_index(client, entry.seq).await?;
                }
                Ok::<(), SchemalaneError>(())
            }
            .await;
            let _ = cleanup;
        }
        return Err(error.into());
    }
    let oid = observation?.ok_or_else(|| SchemalaneError::Validation(format!("could not establish ownership of concurrent index for deferred entry {}; inspect the database before retrying", entry.seq)))?;
    finish_concurrent_index(client, repository, work, Some(oid), started).await
}

async fn finish_concurrent_index(
    client: &mut Client,
    repository: &DeferredRepository,
    work: &Work,
    index_oid: Option<u32>,
    started: Instant,
) -> Result<Vec<DeferredEntry>, SchemalaneError> {
    let entry = &work.entry;
    let oid = index_oid.ok_or_else(|| SchemalaneError::Validation(format!("concurrent index ownership for deferred entry {} was not captured; inspect the database before retrying", entry.seq)))?;
    let relation = crate::ident::qualified_table(&entry.target_schema, &entry.relation_name);
    let transaction = client.transaction().await?;
    transaction
        .batch_execute(&format!(
            "LOCK TABLE {relation} IN SHARE UPDATE EXCLUSIVE MODE"
        ))
        .await?;
    let row = transaction.query_opt(
        "SELECT c.relname::text, (i.indisvalid AND i.indisready) FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid WHERE i.indexrelid = $1 AND i.indrelid = pg_catalog.to_regclass($2)",
        &[&oid, &relation],
    ).await?;
    let Some(row) = row else {
        return Err(SchemalaneError::Validation(format!(
            "concurrent index for deferred entry {} is missing or was replaced",
            entry.seq
        )));
    };
    let name: String = row.get(0);
    let valid: bool = row.get(1);
    if !valid {
        return Err(SchemalaneError::Validation(format!(
            "concurrent index {name} for deferred entry {} is invalid; inspect it before retrying",
            entry.seq
        )));
    }
    let applied = if entry.kind.is_key_constraint() {
        let constraint_name = entry.resolved_name.clone().unwrap_or(name);
        promote_key(&transaction, entry, &constraint_name).await?;
        record_applied(
            &transaction,
            repository,
            work,
            &constraint_name,
            started,
            None,
        )
        .await?
    } else {
        record_applied(&transaction, repository, work, &name, started, index_oid).await?
    };
    transaction.commit().await?;
    Ok(applied)
}

async fn apply_foreign_key(
    client: &mut Client,
    repository: &DeferredRepository,
    work: &Work,
    mode: FkMode,
) -> Result<Vec<DeferredEntry>, SchemalaneError> {
    let entry = &work.entry;
    let started = Instant::now();
    use_entry_context(client, entry).await?;
    let (not_valid_sql, was_not_valid) = fk_not_valid_sql(&entry.sql)?;
    let mut staged = entry.clone();
    let name = if let Some(name) = &entry.resolved_name {
        name.clone()
    } else {
        let transaction = client.transaction().await?;
        let split = mode == FkMode::NotValidThenValidate
            && !was_not_valid
            && !involves_partitioned_table(&transaction, entry).await?;
        let sql = if split { &not_valid_sql } else { &entry.sql };
        let name = create_foreign_key(&transaction, entry, sql).await?;
        if !split {
            let applied =
                record_applied(&transaction, repository, work, &name, started, None).await?;
            transaction.commit().await?;
            return Ok(applied);
        }
        let oid = foreign_key_oid(&transaction, entry, &name).await?;
        repository
            .record_staged_foreign_key(&transaction, entry.seq, &name, oid)
            .await?;
        transaction.commit().await?;
        staged.staged_oid = Some(oid);
        name
    };
    let transaction = client.transaction().await?;
    validate_foreign_key(&transaction, &staged, &name).await?;
    let applied = record_applied(
        &transaction,
        repository,
        work,
        &name,
        started,
        staged.staged_oid,
    )
    .await?;
    transaction.commit().await?;
    Ok(applied)
}

async fn involves_partitioned_table(
    client: &impl tokio_postgres::GenericClient,
    entry: &DeferredEntry,
) -> Result<bool, SchemalaneError> {
    let relation = crate::ident::qualified_table(&entry.target_schema, &entry.relation_name);
    let reference = foreign_key_reference(&entry.sql)?;
    let row = client.query_one(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class WHERE oid IN (pg_catalog.to_regclass($1), pg_catalog.to_regclass($2)) AND relkind = 'p')",
        &[&relation, &reference],
    ).await?;
    Ok(row.get(0))
}

async fn record_applied(
    client: &Transaction<'_>,
    repository: &DeferredRepository,
    work: &Work,
    name: &str,
    started: Instant,
    expected_oid: Option<u32>,
) -> Result<Vec<DeferredEntry>, SchemalaneError> {
    finish_work(
        client,
        repository,
        work,
        name,
        millis_i32(started.elapsed().as_millis()),
        false,
        expected_oid,
    )
    .await
}

fn entry_error(error: SchemalaneError, entry: &DeferredEntry) -> SchemalaneError {
    match error {
        SchemalaneError::Db(source) => {
            let duplicate =
                source.code() == Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION);
            let script = if duplicate {
                format!(
                    "duplicate rows prevent the unique build on {} (deferred statement {})",
                    entry.relation_name, entry.seq
                )
            } else {
                format!("{} (deferred statement {})", entry.script, entry.seq)
            };
            SchemalaneError::MigrationExecution { script, source }
        }
        other => other,
    }
}

async fn apply_key_constraint(
    client: &mut Client,
    repository: &DeferredRepository,
    work: &Work,
) -> Result<Vec<DeferredEntry>, SchemalaneError> {
    let entry = &work.entry;
    let started = Instant::now();
    if entry.index_started {
        let name = entry.resolved_name.clone().ok_or_else(|| {
            SchemalaneError::Validation(format!(
                "deferred constraint {} is missing the index name from its interrupted build",
                entry.seq
            ))
        })?;
        let transaction = client.transaction().await?;
        promote_key(&transaction, entry, &name).await?;
        let applied = record_applied(&transaction, repository, work, &name, started, None).await?;
        transaction.commit().await?;
        return Ok(applied);
    }
    let transaction = client.transaction().await?;
    let name = if let Some(name) = &entry.resolved_name {
        name.clone()
    } else {
        choose_constraint_name(&transaction, entry).await?
    };
    super::run::create_key_index(&transaction, entry, &name, false).await?;
    let index_oid: u32 = transaction
        .query_one(
            "SELECT c.oid FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&entry.target_schema, &name],
        )
        .await?
        .get(0);
    repository
        .record_constraint_build(&transaction, entry.seq, &name, index_oid)
        .await?;
    transaction.commit().await?;
    let transaction = client.transaction().await?;
    promote_key(&transaction, entry, &name).await?;
    let applied = record_applied(&transaction, repository, work, &name, started, None).await?;
    transaction.commit().await?;
    Ok(applied)
}

async fn apply_session_settings(
    client: &Client,
    settings: &[(String, String)],
) -> Result<(), SchemalaneError> {
    for (name, value) in settings {
        client
            .execute(
                "SELECT pg_catalog.set_config($1, $2, false)",
                &[name, value],
            )
            .await?;
    }
    Ok(())
}
