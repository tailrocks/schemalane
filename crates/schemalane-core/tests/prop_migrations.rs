//! Random SQL migration sets checked against Flyway-compatible migrate rules.
//!
//! Each set contains create table, index, constraint, function, trigger, and
//! comment statements. Plain `up` twice is a no-op, checksum drift is refused,
//! a missing older applied file is refused, and a newer file is applied.

use std::collections::BTreeSet;
use std::error::Error;
use std::fs;
use std::path::Path;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{SchemalaneConfig, SchemalaneError, SchemalaneMigrator};
use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{ImageExt, runners::SyncRunner},
};
use tokio_postgres::{Client, NoTls};

const SEEDS: [u64; 8] = [1, 2, 3, 7, 11, 19, 42, 100];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Kind {
    Table,
    Index,
    Constraint,
    Function,
    Trigger,
    Comment,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Expect {
    Table(String),
    Index {
        table: String,
        name: String,
    },
    Constraint {
        table: String,
        name: String,
    },
    Function(String),
    Trigger {
        table: String,
        function: String,
        name: String,
    },
    Comment(CommentExpect),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CommentExpect {
    Relation {
        name: String,
        text: String,
    },
    Constraint {
        table: String,
        name: String,
        text: String,
    },
    Function {
        name: String,
        text: String,
    },
    Trigger {
        table: String,
        name: String,
        text: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MigrationFile {
    version: u32,
    file_name: String,
    sql: String,
    kind: Kind,
    defines: Vec<String>,
    requires: Vec<String>,
    expect: Expect,
}

#[derive(Clone, Debug)]
enum Target {
    Table(String),
    Index(String),
    Constraint { table: String, name: String },
    Function(String),
    Trigger { table: String, name: String },
}

struct Table {
    name: String,
    index: Option<String>,
    check: Option<String>,
    trigger: Option<String>,
}

struct World {
    next_id: u32,
    tables: Vec<Table>,
    functions: Vec<String>,
    commented: BTreeSet<String>,
    files: Vec<MigrationFile>,
}

struct Rng(u64);

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    catalog: String,
    history: String,
}

#[derive(Clone, Copy)]
enum Slot {
    Index,
    Check,
    Trigger,
}

#[test]
fn generated_sets_cover_statement_kinds_in_dependency_order() {
    let mut seen = BTreeSet::new();
    for seed in SEEDS {
        let files = generate(seed);
        assert!(files.len() >= 6, "seed {seed}");
        assert_eq!(generate(seed), files, "seed {seed}");
        let mut defined = BTreeSet::new();
        for (offset, file) in files.iter().enumerate() {
            let version = u32::try_from(offset).expect("offset") + 1;
            assert_eq!(file.version, version, "seed {seed}");
            assert_eq!(
                file.file_name,
                format!("V{version}__{}.sql", description(file.kind)),
                "seed {seed}"
            );
            assert!(
                file.sql.contains(keyword(file.kind)),
                "seed {seed} {:?}",
                file.kind
            );
            for need in &file.requires {
                assert!(defined.contains(need), "seed {seed} missing {need}");
            }
            defined.extend(file.defines.iter().cloned());
            seen.insert(file.kind);
        }
    }
    assert_eq!(seen.len(), 6);
}

#[test]
#[ignore = "requires Docker daemon"]
fn flyway_rules_hold_on_postgresql_18() -> Result<(), Box<dyn Error>> {
    flyway_rules_on("18")
}

#[test]
#[ignore = "requires Docker daemon"]
fn flyway_rules_hold_on_postgresql_19() -> Result<(), Box<dyn Error>> {
    flyway_rules_on("19")
}

fn flyway_rules_on(version: &str) -> Result<(), Box<dyn Error>> {
    let node = Postgres::default()
        .with_tag(version)
        .with_container_name(format!("schemalane-prop-migrations-pg{version}"))
        .start()?;
    let url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    );
    tokio::runtime::Runtime::new()?.block_on(run_seeds(&url, version))?;
    Ok(())
}

async fn run_seeds(url: &str, version: &str) -> Result<(), Box<dyn Error>> {
    let pool = create_pool(url)?;
    let server: String = pool
        .get()
        .await?
        .query_one("SHOW server_version", &[])
        .await?
        .get(0);
    assert_eq!(
        server.split(['.', ' ']).next(),
        Some(version),
        "server version {server}"
    );
    for (index, seed) in SEEDS.iter().copied().enumerate() {
        let schema = format!("c{version}_{index:02}");
        exercise(&pool, &schema, seed, &generate(seed)).await?;
    }
    Ok(())
}

async fn exercise(
    pool: &Pool,
    schema: &str,
    seed: u64,
    files: &[MigrationFile],
) -> Result<(), Box<dyn Error>> {
    let temp = tempfile::TempDir::new()?;
    for file in files {
        fs::write(temp.path().join(&file.file_name), &file.sql)?;
    }
    let migrator = SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_migrations_dir(temp.path()),
    );
    let state = apply_and_require_noop(&migrator, pool, schema, seed, files).await?;
    refuse_checksum_drift(&migrator, pool, schema, seed, files, temp.path(), &state).await?;
    refuse_missing_older(&migrator, pool, schema, seed, files, temp.path(), &state).await?;
    accept_newer(&migrator, pool, schema, seed, files, temp.path()).await?;
    Ok(())
}

async fn apply_and_require_noop(
    migrator: &SchemalaneMigrator,
    pool: &Pool,
    schema: &str,
    seed: u64,
    files: &[MigrationFile],
) -> Result<Snapshot, Box<dyn Error>> {
    let report = migrator.up(pool).await?;
    let applied: Vec<_> = report
        .applied
        .iter()
        .map(|row| row.script.clone())
        .collect();
    let expected: Vec<_> = files.iter().map(|file| file.file_name.clone()).collect();
    assert_eq!(applied, expected, "{schema} seed {seed}");
    assert_eq!(report.skipped, 0, "{schema} seed {seed}");
    assert_effects(pool, schema, files).await?;
    let state = snapshot(pool, schema).await?;
    assert_eq!(
        state.history.lines().count(),
        files.len(),
        "{schema} seed {seed}"
    );
    let again = migrator.up(pool).await?;
    assert!(again.applied.is_empty(), "{schema} seed {seed}");
    assert_eq!(again.skipped, files.len(), "{schema} seed {seed}");
    let current = snapshot(pool, schema).await?;
    assert_eq!(current, state, "{schema} seed {seed}");
    migrator.validate(pool).await?;
    Ok(state)
}

async fn refuse_checksum_drift(
    migrator: &SchemalaneMigrator,
    pool: &Pool,
    schema: &str,
    seed: u64,
    files: &[MigrationFile],
    dir: &Path,
    state: &Snapshot,
) -> Result<(), Box<dyn Error>> {
    let path = dir.join(&files[0].file_name);
    let original = fs::read_to_string(&path)?;
    fs::write(
        &path,
        format!("{original}\nCREATE TABLE drift_marker (id integer);\n"),
    )?;
    assert_refused(migrator, pool, schema, seed).await?;
    let status = migrator.status(pool).await?;
    assert_eq!(status.summary.checksum_mismatch, 1, "{schema} seed {seed}");
    assert_eq!(status.summary.missing, 0, "{schema} seed {seed}");
    assert_eq!(
        status.summary.success,
        files.len() - 1,
        "{schema} seed {seed}"
    );
    assert_eq!(status.summary.pending, 0, "{schema} seed {seed}");
    let current = snapshot(pool, schema).await?;
    assert_eq!(&current, state, "{schema} seed {seed}");
    assert!(
        !relation_present(pool, schema, "drift_marker").await?,
        "{schema}"
    );
    assert_effects(pool, schema, files).await?;
    fs::write(&path, original)?;
    Ok(())
}

async fn refuse_missing_older(
    migrator: &SchemalaneMigrator,
    pool: &Pool,
    schema: &str,
    seed: u64,
    files: &[MigrationFile],
    dir: &Path,
    state: &Snapshot,
) -> Result<(), Box<dyn Error>> {
    let oldest = &files[0];
    let newer = files.last().expect("set");
    assert!(oldest.version < newer.version, "{schema} seed {seed}");
    let path = dir.join(&oldest.file_name);
    let original = fs::read_to_string(&path)?;
    fs::remove_file(&path)?;
    assert_refused(migrator, pool, schema, seed).await?;
    let status = migrator.status(pool).await?;
    assert_eq!(status.summary.missing, 1, "{schema} seed {seed}");
    assert_eq!(status.summary.checksum_mismatch, 0, "{schema} seed {seed}");
    assert_eq!(
        status.summary.success,
        files.len() - 1,
        "{schema} seed {seed}"
    );
    assert_eq!(status.summary.pending, 0, "{schema} seed {seed}");
    let current = snapshot(pool, schema).await?;
    assert_eq!(&current, state, "{schema} seed {seed}");
    assert_effects(pool, schema, files).await?;
    fs::write(&path, original)?;
    Ok(())
}

async fn accept_newer(
    migrator: &SchemalaneMigrator,
    pool: &Pool,
    schema: &str,
    seed: u64,
    files: &[MigrationFile],
    dir: &Path,
) -> Result<(), Box<dyn Error>> {
    let version = files.len() + 1;
    let file_name = format!("V{version}__later_table.sql");
    let table = format!("later_{schema}");
    fs::write(
        dir.join(&file_name),
        format!("CREATE TABLE {table} (\n    id integer PRIMARY KEY\n);\n"),
    )?;
    let report = migrator.up(pool).await?;
    assert_eq!(report.applied.len(), 1, "{schema} seed {seed}");
    assert_eq!(report.applied[0].script, file_name, "{schema} seed {seed}");
    assert_eq!(report.skipped, files.len(), "{schema} seed {seed}");
    assert!(
        relation_present(pool, schema, &table).await?,
        "{schema} seed {seed}"
    );
    migrator.validate(pool).await?;
    let again = migrator.up(pool).await?;
    assert!(again.applied.is_empty(), "{schema} seed {seed}");
    assert_eq!(again.skipped, files.len() + 1, "{schema} seed {seed}");
    Ok(())
}

async fn assert_refused(
    migrator: &SchemalaneMigrator,
    pool: &Pool,
    schema: &str,
    seed: u64,
) -> Result<(), Box<dyn Error>> {
    let up_error = migrator.up(pool).await.expect_err("up must refuse");
    assert!(
        matches!(up_error, SchemalaneError::Drift(_)),
        "{schema} seed {seed}: {up_error}"
    );
    assert_eq!(up_error.exit_code(), 3, "{schema} seed {seed}");
    let validate_error = migrator
        .validate(pool)
        .await
        .expect_err("validate must refuse");
    assert!(
        matches!(validate_error, SchemalaneError::Drift(_)),
        "{schema} seed {seed}: {validate_error}"
    );
    assert_eq!(validate_error.exit_code(), 3, "{schema} seed {seed}");
    Ok(())
}

async fn snapshot(pool: &Pool, schema: &str) -> Result<Snapshot, Box<dyn Error>> {
    Ok(Snapshot {
        catalog: catalog_digest(pool, schema).await?,
        history: history_digest(pool, schema).await?,
    })
}

async fn catalog_digest(pool: &Pool, schema: &str) -> Result<String, Box<dyn Error>> {
    let client = pool.get().await?;
    let row = client.query_one(CATALOG_DIGEST, &[&schema]).await?;
    Ok(row.get(0))
}

async fn history_digest(pool: &Pool, schema: &str) -> Result<String, Box<dyn Error>> {
    assert!(
        schema
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    );
    let client = pool.get().await?;
    let sql = format!(
        "SELECT coalesce(string_agg(installed_rank::text || ':' || script || ':' || \
         coalesce(checksum::text, '') || ':' || success::text, chr(10)::text ORDER BY installed_rank), '') \
         FROM \"{schema}\".\"flyway_schema_history\""
    );
    let row = client.query_one(&sql, &[]).await?;
    Ok(row.get(0))
}

async fn relation_present(pool: &Pool, schema: &str, name: &str) -> Result<bool, Box<dyn Error>> {
    let client = pool.get().await?;
    let regclass = format!("{schema}.{name}");
    let row = client
        .query_one(
            "SELECT pg_catalog.to_regclass($1) IS NOT NULL",
            &[&regclass],
        )
        .await?;
    Ok(row.get(0))
}

async fn assert_effects(
    pool: &Pool,
    schema: &str,
    files: &[MigrationFile],
) -> Result<(), Box<dyn Error>> {
    let client = pool.get().await?;
    for file in files {
        assert_effect(&client, schema, &file.expect).await?;
    }
    Ok(())
}

async fn assert_effect(
    client: &Client,
    schema: &str,
    expect: &Expect,
) -> Result<(), Box<dyn Error>> {
    match expect {
        Expect::Table(name) | Expect::Index { name, .. } => {
            let regclass = format!("{schema}.{name}");
            let present: bool = client
                .query_one(
                    "SELECT pg_catalog.to_regclass($1) IS NOT NULL",
                    &[&regclass],
                )
                .await?
                .get(0);
            assert!(present, "{schema}.{name}");
        }
        Expect::Constraint { name, .. } => {
            let present: bool = client
                .query_one(CONSTRAINT_EXISTS, &[&schema, &name.as_str()])
                .await?
                .get(0);
            assert!(present, "{schema}.{name}");
        }
        Expect::Function(name) => {
            let present: bool = client
                .query_one(FUNCTION_EXISTS, &[&schema, &name.as_str()])
                .await?
                .get(0);
            assert!(present, "{schema}.{name}");
        }
        Expect::Trigger { table, name, .. } => {
            let present: bool = client
                .query_one(TRIGGER_EXISTS, &[&schema, &table.as_str(), &name.as_str()])
                .await?
                .get(0);
            assert!(present, "{schema}.{table}.{name}");
        }
        Expect::Comment(comment) => assert_comment(client, schema, comment).await?,
    }
    Ok(())
}

async fn assert_comment(
    client: &Client,
    schema: &str,
    comment: &CommentExpect,
) -> Result<(), Box<dyn Error>> {
    let (found, expected) = match comment {
        CommentExpect::Relation { name, text } => (
            optional_text(client, RELATION_COMMENT, &[schema, name.as_str()]).await?,
            text.as_str(),
        ),
        CommentExpect::Constraint { table, name, text } => (
            optional_text(
                client,
                CONSTRAINT_COMMENT,
                &[schema, table.as_str(), name.as_str()],
            )
            .await?,
            text.as_str(),
        ),
        CommentExpect::Function { name, text } => (
            optional_text(client, FUNCTION_COMMENT, &[schema, name.as_str()]).await?,
            text.as_str(),
        ),
        CommentExpect::Trigger { table, name, text } => (
            optional_text(
                client,
                TRIGGER_COMMENT,
                &[schema, table.as_str(), name.as_str()],
            )
            .await?,
            text.as_str(),
        ),
    };
    assert_eq!(found.as_deref(), Some(expected), "{schema}");
    Ok(())
}

async fn optional_text(
    client: &Client,
    sql: &str,
    params: &[&str],
) -> Result<Option<String>, Box<dyn Error>> {
    let args: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
        params.iter().map(|value| value as _).collect();
    let row = client.query_opt(sql, &args).await?;
    Ok(row.map(|row| row.get(0)))
}

fn create_pool(url: &str) -> Result<Pool, Box<dyn Error>> {
    let config: tokio_postgres::Config = url.parse()?;
    let manager = deadpool_postgres::Manager::from_config(
        config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    Ok(Pool::builder(manager).max_size(4).build()?)
}

fn generate(seed: u64) -> Vec<MigrationFile> {
    let mut rng = Rng::new(seed);
    let mut world = World::new();
    for _ in 0..=rng.below(2) {
        world.add_table();
    }
    for _ in 0..rng.below(3) {
        world.emit_random(&mut rng);
    }
    for kind in [
        Kind::Index,
        Kind::Constraint,
        Kind::Function,
        Kind::Trigger,
        Kind::Comment,
    ] {
        world.ensure(kind, &mut rng);
    }
    for _ in 0..rng.below(3) {
        world.emit_random(&mut rng);
    }
    world.files
}

fn description(kind: Kind) -> &'static str {
    match kind {
        Kind::Table => "create_table",
        Kind::Index => "create_index",
        Kind::Constraint => "create_constraint",
        Kind::Function => "create_function",
        Kind::Trigger => "create_trigger",
        Kind::Comment => "comment",
    }
}

fn keyword(kind: Kind) -> &'static str {
    match kind {
        Kind::Table => "CREATE TABLE",
        Kind::Index => "CREATE INDEX",
        Kind::Constraint => "ADD CONSTRAINT",
        Kind::Function => "CREATE FUNCTION",
        Kind::Trigger => "CREATE TRIGGER",
        Kind::Comment => "COMMENT ON",
    }
}

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1))
    }

    fn next_u64(&mut self) -> u64 {
        let mut value = self.0;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.0 = value;
        value
    }

    fn below(&mut self, limit: usize) -> usize {
        usize::try_from(self.next_u64() % u64::try_from(limit).expect("limit fits"))
            .expect("below limit")
    }
}

impl World {
    fn new() -> Self {
        Self {
            next_id: 0,
            tables: Vec::new(),
            functions: Vec::new(),
            commented: BTreeSet::new(),
            files: Vec::new(),
        }
    }

    fn ensure(&mut self, kind: Kind, rng: &mut Rng) {
        if !self.files.iter().any(|file| file.kind == kind) {
            self.emit(kind, rng);
        }
    }

    fn emit_random(&mut self, rng: &mut Rng) {
        let kinds = [
            Kind::Table,
            Kind::Index,
            Kind::Constraint,
            Kind::Function,
            Kind::Trigger,
            Kind::Comment,
        ];
        self.emit(kinds[rng.below(kinds.len())], rng);
    }

    fn emit(&mut self, kind: Kind, rng: &mut Rng) {
        match kind {
            Kind::Table => self.add_table(),
            Kind::Index => {
                let table = self.table_slot(rng, Slot::Index);
                self.add_index(table);
            }
            Kind::Constraint => {
                let table = self.table_slot(rng, Slot::Check);
                self.add_constraint(table);
            }
            Kind::Function => self.add_function(),
            Kind::Trigger => {
                if self.functions.is_empty() {
                    self.add_function();
                }
                let function = self.functions[rng.below(self.functions.len())].clone();
                let table = self.table_slot(rng, Slot::Trigger);
                self.add_trigger(table, &function);
            }
            Kind::Comment => {
                if self.comment_targets().is_empty() {
                    self.add_table();
                }
                let targets = self.comment_targets();
                let target = targets[rng.below(targets.len())].clone();
                self.add_comment(target);
            }
        }
    }

    fn table_slot(&mut self, rng: &mut Rng, slot: Slot) -> usize {
        if self.open_tables(slot).is_empty() {
            self.add_table();
        }
        let open = self.open_tables(slot);
        open[rng.below(open.len())]
    }

    fn open_tables(&self, slot: Slot) -> Vec<usize> {
        self.tables
            .iter()
            .enumerate()
            .filter(|(_, table)| match slot {
                Slot::Index => table.index.is_none(),
                Slot::Check => table.check.is_none(),
                Slot::Trigger => table.trigger.is_none(),
            })
            .map(|(index, _)| index)
            .collect()
    }

    fn add_table(&mut self) {
        self.next_id += 1;
        let name = format!("item_{}", self.next_id);
        let sql = format!(
            "CREATE TABLE {name} (\n    id integer PRIMARY KEY,\n    label text NOT NULL\n);\n"
        );
        self.tables.push(Table {
            name: name.clone(),
            index: None,
            check: None,
            trigger: None,
        });
        self.push(
            Kind::Table,
            sql,
            vec![name.clone()],
            vec![],
            Expect::Table(name),
        );
    }

    fn add_index(&mut self, table: usize) {
        let table_name = self.tables[table].name.clone();
        let name = format!("{table_name}_label_idx");
        let sql = format!("CREATE INDEX {name} ON {table_name} (label);\n");
        self.tables[table].index = Some(name.clone());
        self.push(
            Kind::Index,
            sql,
            vec![name.clone()],
            vec![table_name.clone()],
            Expect::Index {
                table: table_name,
                name,
            },
        );
    }

    fn add_constraint(&mut self, table: usize) {
        let table_name = self.tables[table].name.clone();
        let name = format!("{table_name}_label_chk");
        let sql = format!(
            "ALTER TABLE {table_name} ADD CONSTRAINT {name} CHECK (char_length(label) < 200);\n"
        );
        self.tables[table].check = Some(name.clone());
        self.push(
            Kind::Constraint,
            sql,
            vec![name.clone()],
            vec![table_name.clone()],
            Expect::Constraint {
                table: table_name,
                name,
            },
        );
    }

    fn add_function(&mut self) {
        self.next_id += 1;
        let name = format!("touch_{}", self.next_id);
        let sql = format!(
            "CREATE FUNCTION {name}() RETURNS trigger\nLANGUAGE plpgsql\nAS 'BEGIN RETURN NEW; END';\n"
        );
        self.functions.push(name.clone());
        self.push(
            Kind::Function,
            sql,
            vec![name.clone()],
            vec![],
            Expect::Function(name),
        );
    }

    fn add_trigger(&mut self, table: usize, function: &str) {
        let table_name = self.tables[table].name.clone();
        let name = format!("{table_name}_touch");
        let sql = format!(
            "CREATE TRIGGER {name}\nBEFORE UPDATE ON {table_name}\nFOR EACH ROW\nEXECUTE FUNCTION {function}();\n"
        );
        self.tables[table].trigger = Some(name.clone());
        self.push(
            Kind::Trigger,
            sql,
            vec![name.clone()],
            vec![table_name.clone(), function.to_owned()],
            Expect::Trigger {
                table: table_name,
                function: function.to_owned(),
                name,
            },
        );
    }

    fn add_comment(&mut self, target: Target) {
        let (key, sql, requires, expect) = match target {
            Target::Table(name) => {
                let text = format!("table {name}");
                (
                    format!("table:{name}"),
                    format!("COMMENT ON TABLE {name} IS '{text}';\n"),
                    vec![name.clone()],
                    Expect::Comment(CommentExpect::Relation { name, text }),
                )
            }
            Target::Index(name) => {
                let text = format!("index {name}");
                (
                    format!("index:{name}"),
                    format!("COMMENT ON INDEX {name} IS '{text}';\n"),
                    vec![name.clone()],
                    Expect::Comment(CommentExpect::Relation { name, text }),
                )
            }
            Target::Constraint { table, name } => {
                let text = format!("constraint {name}");
                (
                    format!("check:{name}"),
                    format!("COMMENT ON CONSTRAINT {name} ON {table} IS '{text}';\n"),
                    vec![table.clone(), name.clone()],
                    Expect::Comment(CommentExpect::Constraint { table, name, text }),
                )
            }
            Target::Function(name) => {
                let text = format!("function {name}");
                (
                    format!("fn:{name}"),
                    format!("COMMENT ON FUNCTION {name}() IS '{text}';\n"),
                    vec![name.clone()],
                    Expect::Comment(CommentExpect::Function { name, text }),
                )
            }
            Target::Trigger { table, name } => {
                let text = format!("trigger {name}");
                (
                    format!("trigger:{name}"),
                    format!("COMMENT ON TRIGGER {name} ON {table} IS '{text}';\n"),
                    vec![table.clone(), name.clone()],
                    Expect::Comment(CommentExpect::Trigger { table, name, text }),
                )
            }
        };
        self.commented.insert(key);
        self.push(Kind::Comment, sql, vec![], requires, expect);
    }

    fn comment_targets(&self) -> Vec<Target> {
        let mut targets = Vec::new();
        for table in &self.tables {
            self.offer(
                &mut targets,
                &format!("table:{}", table.name),
                Target::Table(table.name.clone()),
            );
            if let Some(name) = &table.index {
                self.offer(
                    &mut targets,
                    &format!("index:{name}"),
                    Target::Index(name.clone()),
                );
            }
            if let Some(name) = &table.check {
                self.offer(
                    &mut targets,
                    &format!("check:{name}"),
                    Target::Constraint {
                        table: table.name.clone(),
                        name: name.clone(),
                    },
                );
            }
            if let Some(name) = &table.trigger {
                self.offer(
                    &mut targets,
                    &format!("trigger:{name}"),
                    Target::Trigger {
                        table: table.name.clone(),
                        name: name.clone(),
                    },
                );
            }
        }
        for name in &self.functions {
            self.offer(
                &mut targets,
                &format!("fn:{name}"),
                Target::Function(name.clone()),
            );
        }
        targets
    }

    fn offer(&self, targets: &mut Vec<Target>, key: &str, target: Target) {
        if !self.commented.contains(key) {
            targets.push(target);
        }
    }

    fn push(
        &mut self,
        kind: Kind,
        sql: String,
        defines: Vec<String>,
        requires: Vec<String>,
        expect: Expect,
    ) {
        let version = u32::try_from(self.files.len()).expect("version") + 1;
        self.files.push(MigrationFile {
            version,
            file_name: format!("V{version}__{}.sql", description(kind)),
            sql,
            kind,
            defines,
            requires,
            expect,
        });
    }
}

const CATALOG_DIGEST: &str = "\
SELECT coalesce(string_agg(line, chr(10)::text ORDER BY line), '')
FROM (
    SELECT 'class ' || c.relkind::text || ' ' || c.relname::text AS line
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = $1
    UNION ALL
    SELECT 'proc ' || p.proname::text || ' ' || pg_catalog.pg_get_function_identity_arguments(p.oid)
    FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = $1
    UNION ALL
    SELECT 'trigger ' || tg.tgname::text || ' ' || c.relname::text
    FROM pg_catalog.pg_trigger tg
    JOIN pg_catalog.pg_class c ON c.oid = tg.tgrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = $1 AND NOT tg.tgisinternal
    UNION ALL
    SELECT 'constraint ' || con.conname::text || ' ' || con.contype::text
    FROM pg_catalog.pg_constraint con
    JOIN pg_catalog.pg_namespace n ON n.oid = con.connamespace
    WHERE n.nspname = $1
    UNION ALL
    SELECT 'comment ' || d.description
    FROM pg_catalog.pg_description d
    WHERE d.description IS NOT NULL
      AND (
        (d.classoid = 'pg_catalog.pg_class'::regclass AND EXISTS (
            SELECT 1 FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE c.oid = d.objoid AND n.nspname = $1))
        OR (d.classoid = 'pg_catalog.pg_proc'::regclass AND EXISTS (
            SELECT 1 FROM pg_catalog.pg_proc p
            JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
            WHERE p.oid = d.objoid AND n.nspname = $1))
        OR (d.classoid = 'pg_catalog.pg_constraint'::regclass AND EXISTS (
            SELECT 1 FROM pg_catalog.pg_constraint con
            JOIN pg_catalog.pg_namespace n ON n.oid = con.connamespace
            WHERE con.oid = d.objoid AND n.nspname = $1))
        OR (d.classoid = 'pg_catalog.pg_trigger'::regclass AND EXISTS (
            SELECT 1 FROM pg_catalog.pg_trigger tg
            JOIN pg_catalog.pg_class c ON c.oid = tg.tgrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE tg.oid = d.objoid AND n.nspname = $1))
      )
) objects";

const CONSTRAINT_EXISTS: &str = "\
SELECT EXISTS (
    SELECT 1 FROM pg_catalog.pg_constraint con
    JOIN pg_catalog.pg_namespace n ON n.oid = con.connamespace
    WHERE n.nspname = $1 AND con.conname = $2
)";

const FUNCTION_EXISTS: &str = "\
SELECT EXISTS (
    SELECT 1 FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = $1 AND p.proname = $2
)";

const TRIGGER_EXISTS: &str = "\
SELECT EXISTS (
    SELECT 1 FROM pg_catalog.pg_trigger tg
    JOIN pg_catalog.pg_class c ON c.oid = tg.tgrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = $1 AND c.relname = $2 AND tg.tgname = $3 AND NOT tg.tgisinternal
)";

const RELATION_COMMENT: &str = "\
SELECT d.description
FROM pg_catalog.pg_description d
JOIN pg_catalog.pg_class c ON c.oid = d.objoid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE d.classoid = 'pg_catalog.pg_class'::regclass
  AND d.objsubid = 0 AND n.nspname = $1 AND c.relname = $2";

const CONSTRAINT_COMMENT: &str = "\
SELECT d.description
FROM pg_catalog.pg_description d
JOIN pg_catalog.pg_constraint con ON con.oid = d.objoid
JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE d.classoid = 'pg_catalog.pg_constraint'::regclass
  AND n.nspname = $1 AND c.relname = $2 AND con.conname = $3";

const FUNCTION_COMMENT: &str = "\
SELECT d.description
FROM pg_catalog.pg_description d
JOIN pg_catalog.pg_proc p ON p.oid = d.objoid
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
WHERE d.classoid = 'pg_catalog.pg_proc'::regclass
  AND n.nspname = $1 AND p.proname = $2";

const TRIGGER_COMMENT: &str = "\
SELECT d.description
FROM pg_catalog.pg_description d
JOIN pg_catalog.pg_trigger tg ON tg.oid = d.objoid
JOIN pg_catalog.pg_class c ON c.oid = tg.tgrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE d.classoid = 'pg_catalog.pg_trigger'::regclass
  AND n.nspname = $1 AND c.relname = $2 AND tg.tgname = $3";
