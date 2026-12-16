use schemalane_core::{
    CancelToken, ClickHouseMigrator, ClickHouseTarget, SchemalaneConfig, SchemalaneError,
};
use std::{
    error::Error,
    fs,
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use testcontainers::{
    Container, GenericImage, ImageExt, core::IntoContainerPort, runners::SyncRunner,
};
use tokio::{io::AsyncReadExt, net::TcpListener};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConfig,
        crypto::aws_lc_rs,
        pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
    },
};

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

const CLICKHOUSE_TAG: &str =
    "26.8.58.3@sha256:7688192a3311f664cc0ca0629a1f8e6b89ccfd37c13622e4e7cbd9a779155f82";
const USERS_XML: &str = "<clickhouse><profiles><default><constraints><filter><const/></filter>\
    </constraints></default></profiles></clickhouse>";
const XML_DICTIONARY: &str = "<clickhouse><dictionary><name>secret_dict</name><source><clickhouse>\
    <host>localhost</host><port>9000</port><user>default</user>\
    <query>SELECT toUInt64(1) AS id, 'xml' AS v</query></clickhouse></source>\
    <lifetime>0</lifetime><layout><flat/></layout><structure><id><name>id</name></id>\
    <attribute><name>v</name><type>String</type><null_value></null_value></attribute>\
    </structure></dictionary></clickhouse>";
const FAIL_RANK_3: &str = "ALTER TABLE flyway_schema_history UPDATE success = false \
    WHERE installed_rank = 3 SETTINGS mutations_sync = 1";
const TLS_CONFIG: &str = "<clickhouse><https_port>8443</https_port><openSSL><server>\
    <certificateFile>/etc/clickhouse-server/localhost.pem</certificateFile>\
    <privateKeyFile>/etc/clickhouse-server/localhost-key.pem</privateKeyFile>\
    </server></openSSL></clickhouse>";
const CA: &[u8] = include_bytes!("../src/clickhouse/transport/fixtures/local-test-ca.der");

fn fixture_acceptor() -> TlsAcceptor {
    let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(
                include_bytes!("../src/clickhouse/transport/fixtures/localhost.der").as_slice(),
            )],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
                include_bytes!("../src/clickhouse/transport/fixtures/localhost-test-key.der")
                    .as_slice(),
            )),
        )
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

struct Fixture {
    node: Container<GenericImage>,
    files: tempfile::TempDir,
    port: u16,
    uuid: String,
}

impl Fixture {
    fn new() -> Result<Self> {
        let node = GenericImage::new("clickhouse/clickhouse-server", CLICKHOUSE_TAG)
            .with_exposed_port(8443.tcp())
            .with_env_var("CLICKHOUSE_SKIP_USER_SETUP", "1")
            .with_copy_to(
                "/etc/clickhouse-server/users.d/filter.xml",
                USERS_XML.as_bytes().to_vec(),
            )
            .with_copy_to(
                "/etc/clickhouse-server/secret_dictionary.xml",
                XML_DICTIONARY.as_bytes().to_vec(),
            )
            .with_copy_to(
                "/etc/clickhouse-server/config.d/https.xml",
                TLS_CONFIG.as_bytes().to_vec(),
            )
            .with_copy_to(
                "/etc/clickhouse-server/localhost.pem",
                include_bytes!("../src/clickhouse/transport/fixtures/localhost.pem").to_vec(),
            )
            .with_copy_to(
                "/etc/clickhouse-server/localhost-key.pem",
                include_bytes!("../src/clickhouse/transport/fixtures/localhost-key.pem").to_vec(),
            )
            .start()?;
        let port = node.get_host_port_ipv4(8443)?;
        let files = tempfile::tempdir()?;
        let mut fixture = Self {
            node,
            port,
            files,
            uuid: String::new(),
        };
        let start = Instant::now();
        loop {
            match fixture.sql("SELECT serverUUID()") {
                Ok(uuid) => {
                    fixture.uuid = uuid;
                    break;
                }
                Err(_) if start.elapsed() < Duration::from_secs(90) => {
                    std::thread::sleep(Duration::from_millis(250));
                }
                Err(error) => return Err(error),
            }
        }
        fixture.write(
            "V1__events.sql",
            "CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY tuple();",
        )?;
        fixture.write("V2__seed.sql", "INSERT INTO events VALUES (42);")?;
        fixture.write(
            "V3__metadata.sql",
            "ALTER TABLE events MODIFY COMMENT 'event ids';",
        )?;
        Ok(fixture)
    }

    fn sql(&self, query: &str) -> Result<String> {
        let output = Command::new("docker")
            .args([
                "exec",
                self.node.id(),
                "clickhouse-client",
                "--query",
                query,
            ])
            .output()?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
        }
        Ok(String::from_utf8(output.stdout)?.trim().to_owned())
    }

    fn sql_migration(&self, query: &str) -> Result<String> {
        let output = Command::new("docker")
            .args([
                "exec",
                self.node.id(),
                "clickhouse-client",
                "--user",
                "migration",
                "--password",
                "secret",
                "--query",
                query,
            ])
            .output()?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
        }
        Ok(String::from_utf8(output.stdout)?.trim().to_owned())
    }

    fn write(&self, name: &str, sql: &str) -> Result {
        fs::write(self.files.path().join(name), sql)?;
        Ok(())
    }

    /// A migrator for `database` over `dir`, optionally as the password-`secret` user `user`.
    fn migrator_in(
        &self,
        user: Option<&str>,
        database: &str,
        dir: &std::path::Path,
    ) -> Result<ClickHouseMigrator> {
        let credentials = user.map_or_else(String::new, |user| format!("{user}:secret@"));
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+https://{credentials}localhost:{}/{database}",
            self.port
        ))?;
        Ok(ClickHouseMigrator::new_with_root_certificates(
            target,
            &self.uuid,
            SchemalaneConfig::new().with_migrations_dir(dir),
            vec![CertificateDer::from(CA)],
        )?)
    }

    fn migrator(&self) -> Result<ClickHouseMigrator> {
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+https://localhost:{}/default",
            self.port
        ))?;
        Ok(ClickHouseMigrator::new_with_root_certificates(
            target,
            &self.uuid,
            SchemalaneConfig::new().with_migrations_dir(self.files.path()),
            vec![CertificateDer::from(CA)],
        )?)
    }
}

#[test]
fn clickhouse_cancellation_interrupts_bootstrap() -> Result {
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+https://localhost:{}/default",
            listener.local_addr()?.port()
        ))?;
        let files = tempfile::tempdir()?;
        let migrator = ClickHouseMigrator::new_with_root_certificates(
            target,
            "00000000-0000-0000-0000-000000000001",
            SchemalaneConfig::new().with_migrations_dir(files.path()),
            vec![CertificateDer::from(CA)],
        )?;
        let cancel = CancelToken::new();
        let server_cancel = cancel.clone();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;
            let mut socket = fixture_acceptor().accept(socket).await?;
            let mut request = [0; 4096];
            assert!(socket.read(&mut request).await? > 0);
            server_cancel.cancel();
            let mut input = [0; 1];
            let closed =
                tokio::time::timeout(Duration::from_secs(2), socket.read(&mut input)).await?;
            assert!(
                matches!(&closed, Ok(0))
                    || closed.as_ref().is_err_and(|error| {
                        matches!(
                            error.kind(),
                            std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
                        )
                    }),
                "cancelled socket read returned {closed:?}"
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err(),
                "cancellation allowed a second bootstrap request"
            );
            Ok::<(), Box<dyn Error + Send + Sync>>(())
        });
        let result = tokio::time::timeout(Duration::from_secs(3), migrator.status(&cancel)).await;
        server.await?.map_err(|error| error.to_string())?;
        assert!(matches!(result, Ok(Err(SchemalaneError::Cancelled { .. }))));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_dry_run_reports_applied_scripts_newer_than_the_local_set() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    // The JSON shape: a count of statements per file, and the future list.
    let pending = serde_json::to_value(runtime.block_on(fixture.migrator()?.dry_run(&cancel))?)?;
    assert_eq!(pending["future"], serde_json::json!([]));
    assert_eq!(
        pending["migrations"][0],
        serde_json::json!({
            "script": "V1__events.sql",
            "sql": "CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY tuple();",
            "statement_count": 1,
        })
    );
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fs::remove_file(fixture.files.path().join("V2__seed.sql"))?;
    fs::remove_file(fixture.files.path().join("V3__metadata.sql"))?;
    let plan = runtime.block_on(fixture.migrator()?.dry_run(&cancel))?;
    assert_eq!(plan.migrations, Vec::new());
    assert_eq!(plan.future, ["V2__seed.sql", "V3__metadata.sql"]);
    let json = serde_json::to_value(&plan)?;
    assert_eq!(
        json["future"],
        serde_json::json!(["V2__seed.sql", "V3__metadata.sql"])
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_up_is_idempotent() -> Result {
    let fixture = Fixture::new()?;
    let migrator = fixture.migrator()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(
        runtime
            .block_on(migrator.dry_run(&cancel))?
            .migrations
            .len(),
        3
    );
    assert_eq!(fixture.sql("SHOW TABLES")?, "");
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 0);
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql(
            "SELECT installed_rank FROM flyway_schema_history WHERE success ORDER BY installed_rank"
        )?,
        "1\n2\n3"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_alter_settings_and_view_rename_remain_usable() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__settings.sql",
        "ALTER TABLE events MODIFY SETTING number_of_free_entries_in_pool_to_execute_mutation = 0, fsync_after_insert = 1, fsync_part_directory = 1, min_rows_to_fsync_after_merge = 1;",
    )?;
    fixture.write(
        "V5__column_comment.sql",
        "ALTER TABLE events COMMENT COLUMN id 'event identifier';",
    )?;
    fixture.write(
        "V6__index.sql",
        "ALTER TABLE events ADD INDEX event_id_index id TYPE minmax GRANULARITY 1;",
    )?;
    fixture.write(
        "V7__projection.sql",
        "ALTER TABLE events ADD PROJECTION event_ids (SELECT id ORDER BY id);",
    )?;
    fixture.write(
        "V8__codec.sql",
        "ALTER TABLE events MODIFY COLUMN id UInt64 CODEC(ZSTD);",
    )?;
    fixture.write(
        "V9__ttl.sql",
        "ALTER TABLE events MODIFY TTL toDateTime(id) + INTERVAL 100 YEAR;",
    )?;
    fixture.write(
        "V10__column_ttl.sql",
        "ALTER TABLE events MODIFY COLUMN id UInt64 COMMENT 'event identifier' CODEC(ZSTD) TTL toDateTime(id) + INTERVAL 100 YEAR;",
    )?;
    fixture.write("V11__more.sql", "INSERT INTO events VALUES (43);")?;
    fixture.write(
        "V12__view.sql",
        "CREATE VIEW event_view AS SELECT id FROM events;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    let migrator = fixture.migrator()?;
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 12);
    let identity = fixture.sql(
        "SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'event_view'",
    )?;
    fixture.write(
        "V13__rename.sql",
        "RENAME TABLE event_view TO renamed_events;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(
        fixture.sql(
            "SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'renamed_events'",
        )?,
        identity
    );
    assert_eq!(fixture.sql("SELECT count() FROM renamed_events")?, "2");
    fixture.write("V14__drop_view.sql", "DROP TABLE renamed_events;")?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("EXISTS TABLE renamed_events")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_column_ttl_can_reference_another_live_column() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__ttl_table.sql",
        "CREATE TABLE ttl_events (ts DateTime, value UInt64) \
         ENGINE = MergeTree ORDER BY ts;",
    )?;
    fixture.write(
        "V5__ttl_column.sql",
        "ALTER TABLE ttl_events MODIFY COLUMN value UInt64 TTL ts + INTERVAL 1 DAY;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 5);
    let definition = fixture.sql("SHOW CREATE TABLE ttl_events")?;
    assert!(
        definition.contains("TTL ts + toIntervalDay(1)"),
        "{definition}"
    );
    fixture.write(
        "V6__ttl_insert.sql",
        "INSERT INTO ttl_events SELECT 4102444800, 7;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT value FROM ttl_events")?, "7");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "6"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_alter_column_changes_project_into_inserts() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__schema.sql",
        "CREATE TABLE schema_events (x UInt8) ENGINE = MergeTree ORDER BY tuple();",
    )?;
    fixture.write(
        "V5__add.sql",
        "ALTER TABLE schema_events ADD COLUMN y UInt16; INSERT INTO schema_events (x) VALUES (1);",
    )?;
    fixture.write(
        "V6__drop.sql",
        "ALTER TABLE schema_events DROP COLUMN y; INSERT INTO schema_events VALUES (2);",
    )?;
    fixture.write(
        "V7__rename.sql",
        "ALTER TABLE schema_events RENAME COLUMN x TO renamed; \
         INSERT INTO schema_events (renamed) VALUES (3);",
    )?;
    fixture.write(
        "V8__type.sql",
        "ALTER TABLE schema_events MODIFY COLUMN renamed UInt16; \
         INSERT INTO schema_events VALUES (256);",
    )?;
    fixture.write(
        "V9__projected.sql",
        "CREATE TABLE projected_schema (x UInt8) ENGINE = MergeTree ORDER BY x; \
         ALTER TABLE projected_schema ADD COLUMN y UInt16; \
         INSERT INTO projected_schema (x) VALUES (9);",
    )?;
    fixture.write(
        "V10__consecutive.sql",
        "ALTER TABLE schema_events ADD COLUMN again UInt16; \
         ALTER TABLE schema_events ADD COLUMN last UInt16; \
         INSERT INTO schema_events (renamed) VALUES (7);",
    )?;
    fixture.write(
        "V11__projected_consecutive.sql",
        "CREATE TABLE consecutive (x UInt8) ENGINE = MergeTree ORDER BY x; \
         ALTER TABLE consecutive ADD COLUMN y UInt16; \
         ALTER TABLE consecutive ADD COLUMN z UInt16; \
         INSERT INTO consecutive (x) VALUES (8);",
    )?;
    fixture.write(
        "V12__comment.sql",
        "ALTER TABLE schema_events MODIFY COMMENT 'schema';",
    )?;
    fixture.write("V13__drop.sql", "DROP TABLE schema_events;")?;
    fixture.write(
        "V14__comment_drop.sql",
        "CREATE TABLE comment_drop (x UInt8) ENGINE = MergeTree ORDER BY x; \
         ALTER TABLE comment_drop ADD COLUMN y UInt16; \
         ALTER TABLE comment_drop MODIFY COMMENT 'comment'; \
         DROP TABLE comment_drop;",
    )?;
    fixture.write(
        "V15__nonliteral.sql",
        "CREATE TABLE nonliteral (x UInt8) ENGINE = MergeTree ORDER BY x; \
         ALTER TABLE nonliteral ADD COLUMN y UInt16; \
         INSERT INTO nonliteral SELECT 1, 2;",
    )?;
    fixture.write(
        "V16__rename_projection.sql",
        "CREATE TABLE rename_source (x UInt8) ENGINE = MergeTree ORDER BY x; \
         ALTER TABLE rename_source ADD COLUMN y UInt16; \
         RENAME TABLE rename_source TO rename_dest; \
         INSERT INTO rename_dest SELECT 3, 4;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 16);
    assert_eq!(fixture.sql("EXISTS TABLE schema_events")?, "0");
    assert_eq!(fixture.sql("EXISTS TABLE comment_drop")?, "0");
    assert_eq!(fixture.sql("SELECT x, y FROM projected_schema")?, "9\t0");
    assert_eq!(fixture.sql("SELECT x, y, z FROM consecutive")?, "8\t0\t0");
    assert_eq!(fixture.sql("SELECT x, y FROM nonliteral")?, "1\t2");
    assert_eq!(fixture.sql("SELECT x, y FROM rename_dest")?, "3\t4");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_history_layout_cannot_be_completed_by_alter() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__almost_history.sql",
        "CREATE TABLE almost_history (installed_rank Int32, version Nullable(String), \
         description String, type String, script String, checksum Nullable(Int32), \
         installed_by String, installed_on DateTime, execution_time Int32, \
         execution_result Bool) ENGINE = MergeTree ORDER BY installed_rank;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 4);
    for change in [
        "ADD COLUMN success Bool",
        "RENAME COLUMN execution_result TO success",
    ] {
        fixture.write(
            "V5__complete_history.sql",
            &format!("ALTER TABLE almost_history {change};"),
        )?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("ALTER completed the reserved history layout");
        assert_eq!(
            fixture.sql(
                "SELECT count() FROM system.columns WHERE database = currentDatabase() \
                 AND table = 'almost_history' AND name = 'success'",
            )?,
            "0",
            "{change}"
        );
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "4",
            "{change}"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_guarded_create_after_alter_is_rejected_before_write() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE guarded_existing (x UInt8) ENGINE = MergeTree ORDER BY x")?;
    fixture.write(
        "V4__guarded_existing.sql",
        "ALTER TABLE guarded_existing ADD COLUMN y UInt16; \
         CREATE TABLE IF NOT EXISTS guarded_existing (x UInt8) \
         ENGINE = MergeTree ORDER BY x;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("guarded CREATE used a stale pre-ALTER schema");
    assert_eq!(
        fixture.sql(
            "SELECT count() FROM system.columns WHERE database = currentDatabase() \
             AND table = 'guarded_existing' AND name = 'y'",
        )?,
        "0"
    );
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_generic_create_rejects_expressions_before_write() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.write(
        "V4__stored_default.sql",
        "CREATE TABLE stored_default (id UInt64, copied UInt64 DEFAULT 1) \
         ENGINE = MergeTree ORDER BY id;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("generic CREATE accepted a stored DEFAULT expression");
    assert_eq!(fixture.sql("EXISTS TABLE stored_default")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_generic_create_accepts_engine_names_at_eof() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    for (version, engine, columns) in [
        (4, "Null", "id UInt64"),
        (5, "Log", "id UInt64"),
        (6, "TinyLog", "id UInt64"),
        (7, "StripeLog", "id UInt64"),
        (8, "Memory", "id UInt64"),
        (9, "ReplacingMergeTree", "id UInt64"),
        (10, "SummingMergeTree", "id UInt64"),
        (11, "AggregatingMergeTree", "id UInt64"),
    ] {
        let table = format!("eof_{engine}");
        let order = if engine.ends_with("MergeTree") {
            " ORDER BY id"
        } else {
            ""
        };
        fixture.write(
            &format!("V{version}__eof_engine.sql"),
            &format!("CREATE TABLE {table} ({columns}) ENGINE = {engine}{order}"),
        )?;
        assert_eq!(
            runtime
                .block_on(fixture.migrator()?.up(&cancel))
                .unwrap_or_else(|error| panic!("{engine}: {error:?}")),
            1
        );
        assert_eq!(fixture.sql(&format!("EXISTS TABLE {table}"))?, "1");
    }
    for (version, engine, columns) in [
        (12, "CollapsingMergeTree", "id UInt64, sign Int8"),
        (
            13,
            "VersionedCollapsingMergeTree",
            "id UInt64, sign Int8, version UInt64",
        ),
    ] {
        let table = format!("eof_{engine}");
        fixture.write(
            &format!("V{version}__eof_engine.sql"),
            &format!("CREATE TABLE {table} ({columns}) ENGINE = {engine} ORDER BY id"),
        )?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("collapsing engine required unsupported engine arguments");
        assert_eq!(fixture.sql(&format!("EXISTS TABLE {table}"))?, "0");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "11"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_generic_create_rejects_table_expressions_before_write() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    for declaration in [
        "CONSTRAINT positive CHECK id > 0",
        "PROJECTION ids (SELECT id ORDER BY id)",
        "INDEX id_index id TYPE minmax GRANULARITY 1",
    ] {
        fixture.write(
            "V4__table_expression.sql",
            &format!(
                "CREATE TABLE table_expression (id UInt64, {declaration}) \
                 ENGINE = MergeTree ORDER BY id;"
            ),
        )?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("generic CREATE accepted a table-level expression");
        assert_eq!(
            fixture.sql("EXISTS TABLE table_expression")?,
            "0",
            "{declaration}"
        );
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{declaration}"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_merge_tree_keys_reject_executable_expressions() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect("initial migrations"),
        3
    );
    fixture.sql("CREATE DATABASE outside")?;
    fixture.sql(
        "CREATE TABLE outside.source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO outside.source VALUES (1, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY outside.secret (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'outside' TABLE 'source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.write(
        "V4__partition_expression.sql",
        "CREATE TABLE partitioned (id UInt64, value UInt64) ENGINE = MergeTree \
         PARTITION BY dictGetUInt64('outside.secret', 'value', 1) ORDER BY id;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("generic CREATE accepted an executable PARTITION BY expression");
    assert_eq!(fixture.sql("EXISTS TABLE partitioned")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.write(
        "V4__partition_expression.sql",
        "CREATE TABLE deprecated_args (id UInt64, ts DateTime) \
         ENGINE = MergeTree(toDate(ts), 1, dictGetUInt64('outside.secret', 'value', 1), 8192);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("generic CREATE accepted deprecated executable engine arguments");
    assert_eq!(fixture.sql("EXISTS TABLE deprecated_args")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.write(
        "V4__partition_expression.sql",
        "CREATE TABLE partitioned (id UInt64, value UInt64) ENGINE = MergeTree \
         PARTITION BY id ORDER BY id PRIMARY KEY id SAMPLE BY id;",
    )?;
    assert_eq!(
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect("valid simple MergeTree keys"),
        1
    );
    assert_eq!(fixture.sql("EXISTS TABLE partitioned")?, "1");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_table_ttl_expressions_are_rejected_before_execution() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture.sql(
        "CREATE TABLE outside.source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO outside.source VALUES (1, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY outside.secret (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'outside' TABLE 'source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    for (name, suffix) in [
        (
            "ttl_create",
            "TTL ts + toIntervalDay(dictGet('outside.secret', 'value', 1))",
        ),
        (
            "ttl_group_create",
            "TTL ts + INTERVAL 1 DAY GROUP BY id SET id = dictGet('outside.secret', 'value', 1)",
        ),
    ] {
        fixture.write(
            "V4__table_ttl.sql",
            &format!(
                "CREATE TABLE {name} (id UInt64, ts DateTime) \
                 ENGINE = MergeTree ORDER BY id {suffix};"
            ),
        )?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("generic CREATE accepted a table TTL expression");
        assert_eq!(fixture.sql(&format!("EXISTS TABLE {name}"))?, "0");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3"
        );
    }
    fixture.write(
        "V4__table_ttl.sql",
        "CREATE TABLE column_ttl_create (ts DateTime, value UInt64 TTL ts + \
         toIntervalDay(dictGetUInt64('outside.secret', 'value', 1))) \
         ENGINE = MergeTree ORDER BY ts;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("generic CREATE accepted an executable column TTL");
    assert_eq!(fixture.sql("EXISTS TABLE column_ttl_create")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.sql(
        "CREATE TABLE materialize_ttl (id UInt64, ts DateTime) \
         ENGINE = MergeTree ORDER BY id \
         TTL ts + toIntervalDay(dictGet('outside.secret', 'value', 1))",
    )?;
    fixture.write(
        "V4__table_ttl.sql",
        "ALTER TABLE materialize_ttl MATERIALIZE TTL;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("MATERIALIZE TTL accepted an unvalidated persisted expression");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_alter_validates_added_and_persisted_declarations() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.write(
        "V4__projection.sql",
        "ALTER TABLE events ADD PROJECTION computed (SELECT id + 1);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("ADD PROJECTION accepted a computed expression");
    assert!(
        !fixture
            .sql("SHOW CREATE TABLE events")?
            .contains("computed")
    );
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.sql(
        "CREATE TABLE unsafe_projection (id UInt64, PROJECTION computed (SELECT id + 1 ORDER BY id)) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.write(
        "V4__projection.sql",
        "ALTER TABLE unsafe_projection MATERIALIZE PROJECTION computed;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("MATERIALIZE PROJECTION accepted an unsafe persisted definition");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_alter_accepts_guarded_and_positioned_declarations() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__guarded_index.sql",
        "ALTER TABLE events ADD INDEX IF NOT EXISTS event_id_index id TYPE minmax GRANULARITY 1 FIRST;",
    )?;
    fixture.write(
        "V5__guarded_projection.sql",
        "ALTER TABLE events ADD PROJECTION IF NOT EXISTS event_ids (SELECT id ORDER BY id) AFTER event_id_index;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 5);
    let definition = fixture.sql("SHOW CREATE TABLE events")?;
    assert!(definition.contains("event_id_index"), "{definition}");
    assert!(definition.contains("event_ids"), "{definition}");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_rejects_invalid_static_files_before_cleanup() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.write("V4__dynamic.sql", "INSERT INTO events VALUES (now());")?;
    let error = runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted a dynamic INSERT payload");
    assert!(
        error.to_string().contains("scalar literal VALUES"),
        "{error}"
    );
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    fixture.write(
        "V4__dynamic.sql",
        "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id; \
         CREATE TABLE b (id UInt64) ENGINE = MergeTree ORDER BY id; \
         EXCHANGE TABLES a AND b;",
    )?;
    let error = runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted a non-isolated EXCHANGE");
    assert!(error.to_string().contains("outside"), "{error}");
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.write(
        "V4__dynamic.sql",
        "CREATE TABLE source (id UInt64) ENGINE = MergeTree ORDER BY id; \
         DROP TABLE source; \
         CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO dest SELECT id FROM source;",
    )?;
    runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted a read from a projected vacant table");
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.write(
        "V4__dynamic.sql",
        "CREATE TABLE projected_values (x UInt8) ENGINE = MergeTree ORDER BY tuple(); \
         INSERT INTO projected_values VALUES (256);",
    )?;
    runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted an overflowing projected literal");
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.write(
        "V4__dynamic.sql",
        "CREATE TABLE cte_dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO cte_dest WITH c AS (SELECT installed_rank FROM flyway_schema_history) \
         SELECT installed_rank FROM c;",
    )?;
    runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted a reserved CTE source");
    fixture.write("V4__dynamic.sql", "RENAME TABLE missing TO dest;")?;
    runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted RENAME without a projected source");
    fixture.write(
        "V4__dynamic.sql",
        "CREATE TABLE vacant (x UInt8) ENGINE = MergeTree ORDER BY x; \
         DROP TABLE vacant; INSERT INTO vacant VALUES (1);",
    )?;
    runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted an INSERT into a projected vacant table");
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    for write in [
        "INSERT INTO vacant SELECT 1",
        "ALTER TABLE vacant ADD COLUMN y UInt16",
        "ALTER TABLE vacant MODIFY COMMENT 'changed'",
        "TRUNCATE TABLE vacant",
        "DROP TABLE vacant",
    ] {
        fixture.write(
            "V4__dynamic.sql",
            &format!(
                "CREATE TABLE vacant (x UInt8) ENGINE = MergeTree ORDER BY x; \
                 DROP TABLE vacant; {write};"
            ),
        )?;
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh accepted a write to a projected vacant table");
        assert_eq!(fixture.sql("SELECT id FROM events")?, "42", "{write}");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{write}"
        );
    }
    fixture.write(
        "V4__dynamic.sql",
        "CREATE TABLE IF NOT EXISTS repeated (x UInt8) ENGINE = MergeTree ORDER BY x; \
         CREATE TABLE IF NOT EXISTS repeated (x UInt8) ENGINE = MergeTree ORDER BY x;",
    )?;
    runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted a repeated guarded CREATE");
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_rejects_cross_file_projection_errors_before_cleanup() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    for write in [
        "INSERT INTO vacant VALUES (1)",
        "INSERT INTO vacant SELECT 1",
        "ALTER TABLE vacant ADD COLUMN y UInt16",
        "ALTER TABLE vacant MODIFY COMMENT 'changed'",
        "TRUNCATE TABLE vacant",
        "DROP TABLE vacant",
        "RENAME TABLE vacant TO moved",
    ] {
        fixture.write(
            "V4__projected.sql",
            "CREATE TABLE vacant (x UInt8) ENGINE = MergeTree ORDER BY x;",
        )?;
        fixture.write("V5__projected.sql", "DROP TABLE vacant;")?;
        fixture.write("V6__projected.sql", &format!("{write};"))?;
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh accepted a cross-file write to a projected vacant table");
        assert_eq!(fixture.sql("SELECT id FROM events")?, "42", "{write}");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{write}"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    for (alter, guarded) in [
        (
            "ALTER TABLE projected ADD COLUMN y UInt16;",
            "CREATE TABLE IF NOT EXISTS projected (x UInt8) ENGINE = MergeTree ORDER BY x",
        ),
        (
            "ALTER TABLE projected ADD COLUMN y UInt16;",
            "INSERT INTO projected VALUES (1)",
        ),
    ] {
        fixture.write(
            "V4__projected.sql",
            "CREATE TABLE projected (x UInt8) ENGINE = MergeTree ORDER BY x;",
        )?;
        fixture.write("V5__projected.sql", alter)?;
        fixture.write("V6__projected.sql", &format!("{guarded};"))?;
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh lost a cross-file declaration or incarnation flag");
        assert_eq!(fixture.sql("SELECT id FROM events")?, "42", "{guarded}");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{guarded}"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    fixture.write(
        "V4__projected.sql",
        "CREATE TABLE projected (x UInt8) ENGINE = MergeTree ORDER BY x;",
    )?;
    fixture.write(
        "V5__projected.sql",
        "ALTER TABLE projected ADD COLUMN y UInt16;",
    )?;
    fixture.write("V6__projected.sql", "RENAME TABLE projected TO moved;")?;
    fixture.write("V7__insert_moved.sql", "INSERT INTO moved VALUES (1);")?;
    runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh lost a declaration across a cross-file RENAME");
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_projects_object_ownership_before_cleanup() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    let table = "CREATE TABLE IF NOT EXISTS reused (x UInt8) ENGINE = MergeTree ORDER BY x;";
    for (create, conflicting) in [
        ("CREATE VIEW reused AS SELECT 1;", table),
        (table, "CREATE VIEW IF NOT EXISTS reused AS SELECT 1;"),
        (
            "CREATE DICTIONARY reused (id UInt64) PRIMARY KEY id \
             SOURCE(CLICKHOUSE(DB 'default' TABLE 'events')) \
             LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
            table,
        ),
        (
            "CREATE DICTIONARY reused (id UInt64) PRIMARY KEY id \
             SOURCE(CLICKHOUSE(DB 'default' TABLE 'events')) \
             LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
            "DROP TABLE reused;",
        ),
    ] {
        fixture.write("V4__object_projection.sql", create)?;
        fixture.write("V5__object_projection.sql", conflicting)?;
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh lost projected object ownership");
        assert_eq!(fixture.sql("SELECT id FROM events")?, "42", "{conflicting}");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{conflicting}"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_requires_rebuilt_targets_and_sources_before_cleanup() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE existing (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    let identity = |table: &str| {
        fixture.sql(&format!(
            "SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() \
             AND name = '{table}'"
        ))
    };
    let existing_identity = identity("existing")?;
    let src_identity = identity("src")?;
    let history_identity = identity("flyway_schema_history")?;
    for sql in [
        "INSERT INTO existing VALUES (1);",
        "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO dest SELECT id FROM src;",
    ] {
        fixture.write("V4__missing_projection.sql", sql)?;
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh accepted a target or source outside its rebuilt projection");
        assert_eq!(identity("existing")?, existing_identity);
        assert_eq!(identity("src")?, src_identity);
        assert_eq!(identity("flyway_schema_history")?, history_identity);
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_requires_projected_object_dependencies_before_cleanup() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("CREATE TABLE b (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    let identity = |table: &str| {
        fixture.sql(&format!(
            "SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() \
             AND name = '{table}'"
        ))
    };
    let dest_identity = identity("dest")?;
    let b_identity = identity("b")?;
    let history_identity = identity("flyway_schema_history")?;
    for files in [
        vec![
            "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id;",
            "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM src;",
        ],
        vec![
            "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;",
            "EXCHANGE TABLES a AND b;",
        ],
        vec![
            "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id;",
            "CREATE VIEW v AS SELECT id FROM src;",
            "DROP TABLE src;",
            "CREATE TABLE projected_dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
            "INSERT INTO projected_dest SELECT id FROM v;",
        ],
    ] {
        for (index, sql) in files.iter().enumerate() {
            fixture.write(&format!("V{}__dependency.sql", index + 4), sql)?;
        }
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh accepted an object outside its rebuilt dependencies");
        assert_eq!(identity("dest")?, dest_identity);
        assert_eq!(identity("b")?, b_identity);
        assert_eq!(identity("flyway_schema_history")?, history_identity);
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_rejects_writes_to_projected_objects_before_cleanup() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    for create in [
        "CREATE VIEW reused AS SELECT 1;",
        "CREATE DICTIONARY reused (id UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'events')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
    ] {
        for write in [
            "INSERT INTO reused VALUES (1)",
            "ALTER TABLE reused ADD COLUMN y UInt16",
            "ALTER TABLE reused MODIFY COMMENT 'changed'",
            "TRUNCATE TABLE reused",
            "TRUNCATE TABLE IF EXISTS reused",
        ] {
            fixture.write("V4__object_write.sql", create)?;
            fixture.write("V5__object_write.sql", &format!("{write};"))?;
            runtime
                .block_on(fixture.migrator()?.fresh("yes", &cancel))
                .expect_err("fresh accepted a write to a projected non-table");
            assert_eq!(fixture.sql("SELECT id FROM events")?, "42", "{write}");
            assert_eq!(
                fixture.sql("SELECT count() FROM flyway_schema_history")?,
                "3",
                "{write}"
            );
            assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_applies_the_live_engine_policy_before_cleanup() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    for write in [
        "INSERT INTO mem VALUES (1)",
        "INSERT INTO mem SELECT 1",
        "ALTER TABLE mem MODIFY SETTING min_bytes_to_keep = 1",
    ] {
        fixture.write(
            "V4__memory.sql",
            "CREATE TABLE mem (id UInt64) ENGINE = Memory;",
        )?;
        fixture.write("V5__memory_write.sql", &format!("{write};"))?;
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh accepted a write the live engine policy rejects");
        assert_eq!(fixture.sql("SELECT id FROM events")?, "42", "{write}");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{write}"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("up accepted a write the live engine policy rejects");
        fixture.sql("DROP TABLE IF EXISTS mem")?;
        fixture.sql("ALTER TABLE flyway_schema_history DELETE WHERE installed_rank > 3 SETTINGS mutations_sync = 1")?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_applies_the_live_dictionary_policy_before_cleanup() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    let dictionary = |credentials: &str| {
        format!(
            "CREATE DICTIONARY secret (id UInt64, v UInt64) PRIMARY KEY id \
             SOURCE(CLICKHOUSE(DB 'default' TABLE 'src'{credentials})) \
             LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());"
        )
    };
    for (credentials, read) in [
        (" USER 'bob' PASSWORD 'secret'", None),
        (
            "",
            Some("dictGetUInt64('outside.secret', 'v', toUInt64(1))"),
        ),
    ] {
        fixture.write(
            "V4__src.sql",
            "CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;",
        )?;
        fixture.write("V5__dictionary.sql", &dictionary(credentials))?;
        if let Some(read) = read {
            fixture.write(
                "V6__read.sql",
                &format!(
                    "CREATE TABLE dest (v UInt64) ENGINE = MergeTree ORDER BY v; \
                     INSERT INTO dest SELECT {read};"
                ),
            )?;
        }
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh accepted a dictionary the live policy rejects");
        assert_eq!(fixture.sql("SELECT id FROM events")?, "42", "{credentials}");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{credentials}"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_guarded_create_matches_up_and_fresh_across_files() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__guarded_create.sql",
        "CREATE TABLE guarded (x UInt8) ENGINE = MergeTree ORDER BY x;",
    )?;
    fixture.write(
        "V5__guarded_create.sql",
        "CREATE TABLE IF NOT EXISTS guarded (x UInt8) ENGINE = MergeTree ORDER BY x;",
    )?;
    fixture.write(
        "V6__guarded_alter.sql",
        "ALTER TABLE guarded ADD COLUMN y UInt16;",
    )?;
    fixture.write(
        "V7__guarded_create.sql",
        "CREATE TABLE IF NOT EXISTS guarded (x UInt8, y UInt16) ENGINE = MergeTree ORDER BY x;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 7);
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        7
    );
    assert_eq!(fixture.sql("EXISTS TABLE guarded")?, "1");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_guarded_objects_match_up_and_fresh_across_files() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__guarded_object.sql",
        "CREATE TABLE mv_dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
    )?;
    fixture.write("V5__guarded_object.sql", "CREATE VIEW reused AS SELECT 1;")?;
    fixture.write(
        "V6__guarded_object.sql",
        "CREATE VIEW IF NOT EXISTS reused AS SELECT 1;",
    )?;
    fixture.write(
        "V7__guarded_object.sql",
        "CREATE DICTIONARY reused_dict (id UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'events')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
    )?;
    fixture.write(
        "V8__guarded_object.sql",
        "CREATE DICTIONARY IF NOT EXISTS reused_dict (id UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'events')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
    )?;
    fixture.write(
        "V9__guarded_object.sql",
        "CREATE MATERIALIZED VIEW reused_mv TO mv_dest AS SELECT id FROM events;",
    )?;
    fixture.write(
        "V10__guarded_object.sql",
        "CREATE MATERIALIZED VIEW IF NOT EXISTS reused_mv TO mv_dest AS SELECT id FROM events;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 10);
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        10
    );
    assert_eq!(fixture.sql("EXISTS VIEW reused")?, "1");
    assert_eq!(fixture.sql("EXISTS DICTIONARY reused_dict")?, "1");
    assert_eq!(fixture.sql("EXISTS VIEW reused_mv")?, "1");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_guarded_objects_follow_rename_and_exchange() -> Result {
    let fixture = Fixture::new()?;
    fixture.write("V4__move_view.sql", "CREATE VIEW reused AS SELECT 1;")?;
    fixture.write("V5__move_view.sql", "RENAME TABLE reused TO moved;")?;
    fixture.write(
        "V6__move_view.sql",
        "CREATE VIEW IF NOT EXISTS moved AS SELECT 1;",
    )?;
    fixture.write("V7__move_view.sql", "CREATE VIEW other AS SELECT 2;")?;
    fixture.write("V8__move_view.sql", "EXCHANGE TABLES moved AND other;")?;
    fixture.write(
        "V9__move_view.sql",
        "CREATE VIEW IF NOT EXISTS moved AS SELECT 2;",
    )?;
    fixture.write(
        "V10__move_view.sql",
        "CREATE VIEW IF NOT EXISTS other AS SELECT 1;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 10);
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        10
    );
    assert_eq!(fixture.sql("SELECT * FROM moved")?, "2");
    assert_eq!(fixture.sql("SELECT * FROM other")?, "1");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_memory_materialized_view_matches_up_and_fresh() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__memory_mv.sql",
        "CREATE TABLE mem (id UInt64) ENGINE = Memory;",
    )?;
    fixture.write(
        "V5__memory_mv.sql",
        "CREATE MATERIALIZED VIEW mv TO mem AS SELECT 1 AS id;",
    )?;
    fixture.write(
        "V6__memory_mv.sql",
        "CREATE TABLE read_dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO read_dest SELECT id FROM mv;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 6);
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        6
    );
    assert_eq!(fixture.sql("SELECT count() FROM read_dest")?, "0");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_guarded_generic_tables_follow_moves() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__move_storage.sql",
        "CREATE TABLE reused (id UInt64) ENGINE = Memory;",
    )?;
    fixture.write("V5__move_storage.sql", "RENAME TABLE reused TO moved;")?;
    fixture.write(
        "V6__move_storage.sql",
        "CREATE TABLE IF NOT EXISTS moved (id UInt64) ENGINE = Memory;",
    )?;
    fixture.write(
        "V7__move_storage.sql",
        "CREATE TABLE other (id UInt64) ENGINE = Null;",
    )?;
    fixture.write("V8__move_storage.sql", "EXCHANGE TABLES moved AND other;")?;
    fixture.write(
        "V9__move_storage.sql",
        "CREATE TABLE IF NOT EXISTS moved (id UInt64) ENGINE = Null;",
    )?;
    fixture.write(
        "V10__move_storage.sql",
        "CREATE TABLE IF NOT EXISTS other (id UInt64) ENGINE = Memory;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 10);
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        10
    );
    assert_eq!(
        fixture.sql(
            "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'moved'"
        )?,
        "Null"
    );
    assert_eq!(
        fixture.sql(
            "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'other'"
        )?,
        "Memory"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_drop_and_truncate_ignore_uncollected_sorting_metadata() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__drop_after_rename.sql",
        "CREATE TABLE renamed_key (x UInt8, z UInt8) ENGINE = MergeTree ORDER BY x; \
         ALTER TABLE renamed_key RENAME COLUMN z TO y; \
         TRUNCATE TABLE renamed_key; \
         DROP TABLE renamed_key;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 4);
    assert_eq!(fixture.sql("EXISTS TABLE renamed_key")?, "0");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_recreate_after_drop_matches_up_and_fresh() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__recreate.sql",
        "CREATE TABLE incarnation (x UInt8) ENGINE = MergeTree ORDER BY x; \
         ALTER TABLE incarnation ADD COLUMN y UInt16; \
         DROP TABLE incarnation; \
         CREATE TABLE incarnation (x UInt8) ENGINE = MergeTree ORDER BY x; \
         INSERT INTO incarnation VALUES (7);",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 4);
    assert_eq!(fixture.sql("SELECT x FROM incarnation")?, "7");
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        4
    );
    assert_eq!(fixture.sql("SELECT x FROM incarnation")?, "7");
    assert_eq!(
        fixture.sql(
            "SELECT count() FROM system.columns WHERE database = currentDatabase() \
             AND table = 'incarnation' AND name = 'y'",
        )?,
        "0"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_recreate_after_rename_matches_up_and_fresh() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__rename_recreate.sql",
        "CREATE TABLE incarnation (x UInt8) ENGINE = MergeTree ORDER BY x; \
         ALTER TABLE incarnation ADD COLUMN y UInt16; \
         RENAME TABLE incarnation TO moved; \
         CREATE TABLE incarnation (x UInt8) ENGINE = MergeTree ORDER BY x; \
         INSERT INTO incarnation VALUES (7); \
         INSERT INTO moved VALUES (8, 9);",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 4);
    assert_eq!(fixture.sql("SELECT x FROM incarnation")?, "7");
    assert_eq!(fixture.sql("SELECT x, y FROM moved")?, "8\t9");
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        4
    );
    assert_eq!(fixture.sql("SELECT x FROM incarnation")?, "7");
    assert_eq!(fixture.sql("SELECT x, y FROM moved")?, "8\t9");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_preflights_detached_targets() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE detached_target (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("DETACH TABLE detached_target")?;
    fixture.write(
        "V4__detached_target.sql",
        "CREATE TABLE detached_target (id UInt64) ENGINE = MergeTree ORDER BY id;",
    )?;
    runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted a detached CREATE target");
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(
        fixture.sql(
            "SELECT count() FROM system.detached_tables WHERE database = currentDatabase() \
             AND table = 'detached_target'",
        )?,
        "1"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_preflights_repeat_safe_comment_grant() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V3__metadata.sql",
        "-- schemalane: repeat-safe\nALTER TABLE events MODIFY COMMENT 'event ids';",
    )?;
    fixture.sql("CREATE DATABASE freshdb")?;
    fixture.sql("CREATE USER replay IDENTIFIED WITH plaintext_password BY 'secret'")?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO replay")?;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://replay:secret@localhost:{}/freshdb",
        fixture.port
    ))?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        target,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    fixture.sql("REVOKE ALTER TABLE ON freshdb.flyway_schema_history FROM replay")?;
    fixture.sql(
        "GRANT ALTER SETTINGS, ALTER UPDATE(success, execution_time) \
         ON freshdb.flyway_schema_history TO replay",
    )?;
    fixture.sql("REVOKE ALTER MODIFY COMMENT ON freshdb.flyway_schema_history FROM replay")?;
    let identity = |table: &str| {
        fixture.sql(&format!(
            "SELECT toString(uuid) FROM system.tables WHERE database = 'freshdb' \
             AND name = '{table}'"
        ))
    };
    let events_identity = identity("events")?;
    let history_identity = identity("flyway_schema_history")?;
    runtime
        .block_on(migrator.fresh("yes", &cancel))
        .expect_err("fresh accepted repeat-safe SQL without history COMMENT privilege");
    assert_eq!(fixture.sql("SELECT id FROM freshdb.events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM freshdb.flyway_schema_history")?,
        "3"
    );
    assert_eq!(identity("events")?, events_identity);
    assert_eq!(identity("flyway_schema_history")?, history_identity);
    assert_eq!(fixture.sql("EXISTS TABLE freshdb.__schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_preflights_history_read_settings_without_history() -> Result {
    let fixture = Fixture::new()?;
    fixture.sql("CREATE DATABASE freshdb")?;
    fixture.sql("CREATE TABLE freshdb.existing (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql(
        "CREATE USER analyzer IDENTIFIED WITH plaintext_password BY 'secret' \
         SETTINGS allow_experimental_analyzer = 1 CONST",
    )?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO analyzer")?;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://analyzer:secret@localhost:{}/freshdb",
        fixture.port
    ))?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        target,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let identity = fixture.sql(
        "SELECT toString(uuid) FROM system.tables WHERE database = 'freshdb' \
         AND name = 'existing'",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    runtime
        .block_on(migrator.fresh("yes", &cancel))
        .expect_err("fresh accepted a profile that rejects analyzer=0");
    assert_eq!(fixture.sql("EXISTS TABLE freshdb.existing")?, "1");
    assert_eq!(
        fixture.sql(
            "SELECT toString(uuid) FROM system.tables WHERE database = 'freshdb' \
             AND name = 'existing'",
        )?,
        identity
    );
    assert_eq!(
        fixture.sql("EXISTS TABLE freshdb.flyway_schema_history")?,
        "0"
    );
    assert_eq!(fixture.sql("EXISTS TABLE freshdb.__schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_preflights_exchange_grants_in_both_directions() -> Result {
    let fixture = Fixture::new()?;
    fixture.sql("CREATE DATABASE freshdb")?;
    fixture.sql("CREATE USER limited IDENTIFIED WITH plaintext_password BY 'secret'")?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO limited")?;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://limited:secret@localhost:{}/freshdb",
        fixture.port
    ))?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        target,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE freshdb.a (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("CREATE TABLE freshdb.b (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("REVOKE INSERT ON freshdb.a FROM limited")?;
    fixture.write("V4__exchange.sql", "EXCHANGE TABLES a AND b;")?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://limited:secret@localhost:{}/freshdb",
            fixture.port
        ))?,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let identity = |table: &str| {
        fixture.sql(&format!(
            "SELECT toString(uuid) FROM system.tables WHERE database = 'freshdb' \
             AND name = '{table}'"
        ))
    };
    let events_identity = identity("events")?;
    let a_identity = identity("a")?;
    let b_identity = identity("b")?;
    let history_identity = identity("flyway_schema_history")?;
    runtime
        .block_on(migrator.fresh("yes", &cancel))
        .expect_err("fresh accepted EXCHANGE without INSERT on the source table");
    assert_eq!(identity("events")?, events_identity);
    assert_eq!(identity("a")?, a_identity);
    assert_eq!(identity("b")?, b_identity);
    assert_eq!(identity("flyway_schema_history")?, history_identity);
    assert_eq!(fixture.sql("EXISTS TABLE freshdb.__schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_preflights_direct_and_transitive_read_grants() -> Result {
    let fixture = Fixture::new()?;
    fixture.sql("CREATE DATABASE freshdb")?;
    fixture.sql("CREATE USER limited IDENTIFIED WITH plaintext_password BY 'secret'")?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO limited")?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://limited:secret@localhost:{}/freshdb",
            fixture.port
        ))?,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE freshdb.src (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("CREATE TABLE freshdb.dest (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("CREATE VIEW freshdb.src_view AS SELECT id FROM freshdb.src")?;
    fixture.sql(
        "CREATE DICTIONARY freshdb.lookup (id UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'freshdb' TABLE 'src')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql(
        "CREATE TABLE freshdb.join_source (id UInt64, value UInt64) \
         ENGINE = Join(any, left, id)",
    )?;
    let identity = |table: &str| {
        fixture.sql(&format!(
            "SELECT toString(uuid) FROM system.tables WHERE database = 'freshdb' \
             AND name = '{table}'"
        ))
    };
    let events_identity = identity("events")?;
    let history_identity = identity("flyway_schema_history")?;
    let src_identity = identity("src")?;
    let assert_preserved = || -> Result {
        assert_eq!(identity("events")?, events_identity);
        assert_eq!(identity("flyway_schema_history")?, history_identity);
        assert_eq!(identity("src")?, src_identity);
        assert_eq!(fixture.sql("EXISTS TABLE freshdb.__schemalane_lock")?, "0");
        Ok(())
    };
    for sql in [
        "INSERT INTO dest SELECT id FROM src",
        "INSERT INTO dest SELECT id FROM src_view",
        "INSERT INTO dest SELECT dictGetUInt64('freshdb.lookup', 'id', 1)",
        "ALTER TABLE dest DELETE WHERE id IN (SELECT id FROM src_view)",
    ] {
        fixture.sql("REVOKE SELECT ON freshdb.src FROM limited")?;
        fixture.write("V4__read_grant.sql", &format!("{sql};"))?;
        runtime
            .block_on(migrator.fresh("yes", &cancel))
            .expect_err("fresh accepted a read without SELECT privilege");
        assert_preserved()?;
        fixture.sql("GRANT SELECT ON freshdb.src TO limited")?;
    }
    fixture.sql("REVOKE SELECT ON freshdb.join_source FROM limited")?;
    fixture.write(
        "V4__read_grant.sql",
        "INSERT INTO dest SELECT joinGet('join_source', 'value', toUInt64(1));",
    )?;
    runtime
        .block_on(migrator.fresh("yes", &cancel))
        .expect_err("fresh accepted a Join read without SELECT privilege");
    assert_preserved()?;
    fixture.sql("REVOKE dictGet ON freshdb.lookup FROM limited")?;
    fixture.write(
        "V4__read_grant.sql",
        "INSERT INTO dest SELECT dictGetUInt64('freshdb.lookup', 'id', 1);",
    )?;
    runtime
        .block_on(migrator.fresh("yes", &cancel))
        .expect_err("fresh accepted dictionary reads without dictGet privilege");
    assert_preserved()?;
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_dict_get_does_not_require_dictionary_select() -> Result {
    let fixture = Fixture::new()?;
    fixture.sql("CREATE DATABASE freshdb")?;
    fixture.sql("CREATE USER limited IDENTIFIED WITH plaintext_password BY 'secret'")?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO limited")?;
    fixture.write(
        "V4__dictionary.sql",
        "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id;",
    )?;
    fixture.write(
        "V5__dictionary.sql",
        "CREATE DICTIONARY lookup (id UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'freshdb' TABLE 'src' USER 'limited' PASSWORD 'secret')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
    )?;
    fixture.write(
        "V6__dictionary.sql",
        "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO dest SELECT toUInt64(dictHas('freshdb.lookup', 1));",
    )?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://limited:secret@localhost:{}/freshdb",
            fixture.port
        ))?,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 6);
    fixture.sql("REVOKE SELECT ON freshdb.lookup FROM limited")?;
    fixture.sql("GRANT dictGet ON freshdb.lookup TO limited")?;
    assert_eq!(runtime.block_on(migrator.fresh("yes", &cancel))?, 6);
    assert_eq!(fixture.sql("SELECT id FROM freshdb.dest")?, "0");
    assert_eq!(fixture.sql("EXISTS TABLE freshdb.__schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_select_grant_preserves_quoted_dotted_names() -> Result {
    let fixture = Fixture::new()?;
    fixture.sql("CREATE DATABASE freshdb")?;
    fixture.sql("CREATE USER limited IDENTIFIED WITH plaintext_password BY 'secret'")?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO limited")?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://limited:secret@localhost:{}/freshdb",
            fixture.port
        ))?,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE freshdb.`source.v1` (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("INSERT INTO freshdb.`source.v1` VALUES (7)")?;
    fixture.write(
        "V4__read_grant.sql",
        "CREATE TABLE `source.v1` (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO `source.v1` VALUES (7); \
         CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO dest SELECT id FROM `source.v1`;",
    )?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://limited:secret@localhost:{}/freshdb",
            fixture.port
        ))?,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    assert_eq!(runtime.block_on(migrator.fresh("yes", &cancel))?, 4);
    assert_eq!(fixture.sql("SELECT id FROM freshdb.dest")?, "7");
    assert_eq!(fixture.sql("EXISTS TABLE freshdb.__schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_preflights_migration_create_grants() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    fixture.sql("CREATE DATABASE freshdb")?;
    fixture.sql("CREATE USER limited IDENTIFIED WITH plaintext_password BY 'secret'")?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO limited")?;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://limited:secret@localhost:{}/freshdb",
        fixture.port
    ))?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        target,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    fixture.sql("REVOKE CREATE TABLE ON freshdb.denied_create FROM limited")?;
    fixture.write(
        "V4__denied_create.sql",
        "CREATE TABLE denied_create (id UInt64) ENGINE = MergeTree ORDER BY id;",
    )?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://limited:secret@localhost:{}/freshdb",
            fixture.port
        ))?,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let identity = |table: &str| {
        fixture.sql(&format!(
            "SELECT toString(uuid) FROM system.tables WHERE database = 'freshdb' \
             AND name = '{table}'"
        ))
    };
    let events_identity = identity("events")?;
    let history_identity = identity("flyway_schema_history")?;
    runtime
        .block_on(migrator.fresh("yes", &cancel))
        .expect_err("fresh accepted a target without CREATE privilege");
    assert_eq!(fixture.sql("SELECT id FROM freshdb.events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM freshdb.flyway_schema_history")?,
        "3"
    );
    assert_eq!(identity("events")?, events_identity);
    assert_eq!(identity("flyway_schema_history")?, history_identity);
    assert_eq!(fixture.sql("EXISTS TABLE freshdb.denied_create")?, "0");
    assert_eq!(fixture.sql("EXISTS TABLE freshdb.__schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_extract_from_expressions_execute() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__extract.sql",
        "CREATE TABLE extract_source (ts DateTime) ENGINE = MergeTree ORDER BY ts; \
         CREATE TABLE extract_dest (year UInt16) ENGINE = MergeTree ORDER BY year; \
         INSERT INTO extract_source SELECT 4102444800; \
         INSERT INTO extract_dest SELECT EXTRACT(YEAR FROM ts) FROM extract_source; \
         INSERT INTO extract_dest SELECT EXTRACT(YEAR FROM toDate(ts)) FROM extract_source;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 4);
    assert_eq!(
        fixture.sql("SELECT DISTINCT year FROM extract_dest")?,
        "2100"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_group_by_overflow_is_throw_for_insert_select() -> Result {
    let fixture = Fixture::new()?;
    fixture.sql(
        "CREATE USER overflow IDENTIFIED WITH plaintext_password BY 'secret' \
         SETTINGS max_rows_to_group_by = 1, group_by_overflow_mode = 'any'",
    )?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO overflow")?;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://overflow:secret@localhost:{}/default",
        fixture.port
    ))?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        target,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    fixture.write(
        "V4__overflow.sql",
        "CREATE TABLE overflow_source (x UInt64) ENGINE = MergeTree ORDER BY x; \
         CREATE TABLE overflow_dest (x UInt64) ENGINE = MergeTree ORDER BY x; \
         INSERT INTO overflow_source VALUES (1), (2); \
         INSERT INTO overflow_dest SELECT x FROM overflow_source GROUP BY x;",
    )?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://overflow:secret@localhost:{}/default",
            fixture.port
        ))?,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    runtime
        .block_on(migrator.up(&cancel))
        .expect_err("group_by_overflow_mode=any allowed a partial INSERT SELECT");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history WHERE success")?,
        "3"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_set_overflow_is_throw_for_insert_select() -> Result {
    let fixture = Fixture::new()?;
    fixture.sql(
        "CREATE USER setbreak IDENTIFIED WITH plaintext_password BY 'secret' \
         SETTINGS max_rows_in_set = 1, set_overflow_mode = 'break'",
    )?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO setbreak")?;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://setbreak:secret@localhost:{}/default",
        fixture.port
    ))?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        target,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    fixture.write(
        "V4__set_overflow.sql",
        "CREATE TABLE set_dest (value UInt8) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO set_dest SELECT 1 IN (1, 2);",
    )?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://setbreak:secret@localhost:{}/default",
            fixture.port
        ))?,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    runtime
        .block_on(migrator.up(&cancel))
        .expect_err("set_overflow_mode=break allowed a partial IN set");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history WHERE success")?,
        "3"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_mutation_set_overflow_is_throw() -> Result {
    let fixture = Fixture::new()?;
    fixture.sql(
        "CREATE USER mutationbreak IDENTIFIED WITH plaintext_password BY 'secret' \
         SETTINGS max_rows_in_set = 1, set_overflow_mode = 'break'",
    )?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO mutationbreak")?;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://mutationbreak:secret@localhost:{}/default",
        fixture.port
    ))?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        target,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    fixture.write(
        "V4__mutation_overflow.sql",
        "ALTER TABLE events ADD COLUMN value UInt64; \
         ALTER TABLE events UPDATE value = 1 WHERE id IN (1, 2);",
    )?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://mutationbreak:secret@localhost:{}/default",
            fixture.port
        ))?,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    runtime
        .block_on(migrator.up(&cancel))
        .expect_err("set_overflow_mode=break allowed a partial DELETE mutation");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history WHERE success")?,
        "3"
    );
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_from_first_subqueries_are_source_validated() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture
        .sql("CREATE TABLE outside.secrets (secret UInt64) ENGINE = MergeTree ORDER BY secret")?;
    fixture.sql("INSERT INTO outside.secrets VALUES (43)")?;
    fixture.write(
        "V4__from_first.sql",
        "CREATE TABLE from_dest (value String) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO from_dest SELECT toString((FROM outside.secrets SELECT any(secret) LIMIT 1));",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("FROM-first subquery bypassed source validation");
    assert_eq!(fixture.sql("EXISTS TABLE from_dest")?, "0");
    fixture.sql("CREATE TABLE local_secrets (secret UInt64) ENGINE = MergeTree ORDER BY secret")?;
    fixture.sql("INSERT INTO local_secrets VALUES (43)")?;
    fixture.write(
        "V4__from_first.sql",
        "CREATE TABLE from_dest (value String) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO from_dest SELECT toString((FROM default.local_secrets SELECT any(secret) LIMIT 1));",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT value FROM from_dest")?, "43");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_group_by_with_modifiers_execute() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__aggregate_modifiers.sql",
        "CREATE TABLE aggregate_source (x UInt64) ENGINE = MergeTree ORDER BY x; \
         CREATE TABLE aggregate_dest (total UInt64) ENGINE = MergeTree ORDER BY total; \
         INSERT INTO aggregate_source VALUES (7); \
         INSERT INTO aggregate_dest SELECT sum(x) FROM aggregate_source GROUP BY x WITH ROLLUP; \
         INSERT INTO aggregate_dest SELECT sum(x) FROM aggregate_source GROUP BY x WITH CUBE; \
         INSERT INTO aggregate_dest SELECT sum(x) FROM aggregate_source GROUP BY x WITH TOTALS;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 4);
    assert_eq!(
        fixture.sql("SELECT count() FROM aggregate_dest WHERE total = 7")?,
        "5"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_order_by_with_fill_executes() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__with_fill.sql",
        "CREATE TABLE fill_source (x UInt64) ENGINE = MergeTree ORDER BY x; \
         CREATE TABLE fill_dest (x UInt64) ENGINE = MergeTree ORDER BY x; \
         INSERT INTO fill_source VALUES (7); \
         INSERT INTO fill_dest SELECT x FROM fill_source ORDER BY x WITH FILL;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 4);
    assert_eq!(fixture.sql("SELECT x FROM fill_dest")?, "7");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_implicit_in_preserves_expression_commas() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__implicit_in.sql",
        "CREATE TABLE lookup_source (id UInt64) ENGINE = MergeTree ORDER BY id; \
         CREATE TABLE scalar_source (id UInt64) ENGINE = MergeTree ORDER BY id; \
         CREATE TABLE in_dest (value UInt8) ENGINE = MergeTree ORDER BY value; \
         CREATE TABLE in_dest_two (flag UInt8, one UInt8) ENGINE = MergeTree ORDER BY flag; \
         INSERT INTO lookup_source VALUES (1); \
         INSERT INTO scalar_source VALUES (1); \
         INSERT INTO in_dest SELECT if(id IN lookup_source, 1, 0) FROM scalar_source; \
         INSERT INTO in_dest_two SELECT id IN lookup_source, 1 FROM scalar_source; \
         INSERT INTO in_dest SELECT 1 + 1 IN (1 + 1, 2) FROM scalar_source; \
         INSERT INTO in_dest_two SELECT toUInt64(1) IN (toUInt64(1), 2), 1 FROM scalar_source; \
         INSERT INTO in_dest SELECT (1, 2) IN ((1, 2), (3, 4)) FROM scalar_source;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 4);
    assert_eq!(
        fixture.sql("SELECT value FROM in_dest ORDER BY value")?,
        "1\n1\n1"
    );
    assert_eq!(
        fixture.sql("SELECT flag, one FROM in_dest_two ORDER BY flag")?,
        "1\t1\n1\t1"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_projected_insert_select_uses_earlier_declarations() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__projected.sql",
        "CREATE TABLE source (id UInt64) ENGINE = MergeTree ORDER BY id; \
         CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO source VALUES (7); \
         INSERT INTO dest SELECT id FROM source;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 4);
    assert_eq!(fixture.sql("SELECT id FROM dest")?, "7");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_ctes_resolve_underlying_sources() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__ctes.sql",
        "CREATE TABLE cte_source (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO cte_source VALUES (7);",
    )?;
    fixture.write(
        "V5__cte_write.sql",
        "CREATE TABLE cte_dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO cte_dest WITH c AS (SELECT id FROM cte_source) SELECT id FROM c;",
    )?;
    fixture.write(
        "V6__nested_ctes.sql",
        "INSERT INTO cte_dest WITH c AS (SELECT 1 AS x), d AS (SELECT x FROM c) SELECT x FROM d;",
    )?;
    fixture.write(
        "V7__nested_function_ctes.sql",
        "INSERT INTO cte_dest WITH c AS (SELECT arrayJoin([1]) AS x), d AS (SELECT x FROM c) SELECT x FROM d;",
    )?;
    fixture.sql("CREATE TABLE remote_data (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("INSERT INTO remote_data VALUES (42)")?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    fixture.write(
        "V8__qualified_cte.sql",
        "CREATE TABLE qualified_dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO qualified_dest WITH remote_data AS (SELECT 1) \
         SELECT id FROM outside.remote_data;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("qualified CTE reference bypassed source validation");
    fixture.write(
        "V8__qualified_cte.sql",
        "CREATE TABLE qualified_dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO qualified_dest WITH remote_data AS (SELECT 1) \
         SELECT id FROM default.remote_data;",
    )?;
    fixture.write(
        "V9__scalar_with.sql",
        "INSERT INTO cte_dest WITH 1 AS n SELECT n;",
    )?;
    fixture.write(
        "V10__cte_columns.sql",
        "INSERT INTO cte_dest WITH c(x) AS (SELECT 7) SELECT x FROM c;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    assert_eq!(fixture.sql("SELECT id FROM qualified_dest")?, "42");
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 0);
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 0);
    assert_eq!(
        fixture.sql("SELECT id FROM cte_dest ORDER BY id")?,
        "1\n1\n1\n7\n7"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_dictionary_sources_are_validated_before_creation() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    let write_dictionary = |table: &str| {
        fixture.write(
            "V4__dictionary.sql",
            &format!(
                "CREATE DICTIONARY event_dictionary (id UInt64) PRIMARY KEY id \
                 SOURCE(CLICKHOUSE(DB 'default' TABLE '{table}')) \
                 LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());"
            ),
        )
    };
    write_dictionary("flyway_schema_history")?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("dictionary accepted reserved history as its source");
    assert_eq!(fixture.sql("EXISTS DICTIONARY event_dictionary")?, "0");
    fixture.sql(
        "CREATE TABLE invalid_source (installed_rank Int32, version Nullable(String), \
         description String, type String, script String, checksum Nullable(Int32), \
         installed_by String, installed_on DateTime64(3), execution_time Int32, success Bool) \
         ENGINE = MergeTree ORDER BY installed_rank",
    )?;
    write_dictionary("invalid_source")?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("dictionary accepted a history-shaped source");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.sql(
        "CREATE DICTIONARY bad_dictionary (installed_rank Int32, value UInt64) PRIMARY KEY installed_rank \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'invalid_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.write(
        "V4__dictionary.sql",
        "CREATE DICTIONARY event_dictionary (id UInt64, value UInt64 EXPRESSION dictGet('default.bad_dictionary', 'value', 1)) \
         PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'default' TABLE 'events')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("dictionary accepted an executable attribute");
    fixture.write(
        "V4__dictionary.sql",
        "CREATE DICTIONARY event_dictionary (id UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'events' USER 'default' PASSWORD '')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("dictionary accepted credentials different from migration identity");
    write_dictionary("events")?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("EXISTS DICTIONARY event_dictionary")?, "1");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_guarded_dictionary_accepts_hidden_password() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE USER migration IDENTIFIED WITH plaintext_password BY 'secret'")?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO migration")?;
    fixture.sql(
        "CREATE DICTIONARY credentialed_dictionary (id UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'events' USER 'migration' PASSWORD 'secret')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    let definition = fixture.sql("SHOW CREATE DICTIONARY credentialed_dictionary")?;
    assert!(definition.contains("[HIDDEN]"), "{definition}");
    fixture.write(
        "V4__guarded_dictionary.sql",
        "CREATE DICTIONARY IF NOT EXISTS credentialed_dictionary (id UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'events' USER 'migration' PASSWORD 'secret')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
    )?;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://migration:secret@localhost:{}/default",
        fixture.port
    ))?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        target,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 1);
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 0);
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_dictionary_accepts_empty_migration_password() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE USER migration IDENTIFIED WITH plaintext_password BY ''")?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO migration")?;
    fixture.write(
        "V4__empty_password.sql",
        "CREATE DICTIONARY empty_password_dictionary (id UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'events' USER 'migration' PASSWORD '')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
    )?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://migration:@localhost:{}/default",
            fixture.port
        ))?,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 1);
    assert_eq!(
        fixture.sql("EXISTS DICTIONARY empty_password_dictionary")?,
        "1"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_unknown_typed_getters_fail_closed() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture.sql(
        "CREATE TABLE outside.source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO outside.source VALUES (1, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY outside.secret (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'outside' TABLE 'source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.write(
        "V4__typed_getter.sql",
        "CREATE TABLE getter_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO getter_dest SELECT dictGetUInt128('outside.secret', 'value', 1);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("unknown typed dictionary getter bypassed validation");
    assert_eq!(fixture.sql("EXISTS TABLE getter_dest")?, "0");
    fixture
        .sql("CREATE TABLE safe_source (id UInt64, value UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("INSERT INTO safe_source VALUES (1, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY safe_dictionary (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'safe_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.write(
        "V4__typed_getter.sql",
        "CREATE TABLE getter_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO getter_dest SELECT dictGetUInt64('default.safe_dictionary', 'value', 1);",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT value FROM getter_dest")?, "43");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_scalar_dictionary_reads_validate_sources() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql(
        "CREATE DICTIONARY bad_dictionary (installed_rank Int32) PRIMARY KEY installed_rank \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'flyway_schema_history')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql(
        "CREATE TABLE invalid_source (installed_rank Int32, version Nullable(String), \
         description String, type String, script String, checksum Nullable(Int32), \
         installed_by String, installed_on DateTime64(3), execution_time Int32, success Bool) \
         ENGINE = MergeTree ORDER BY installed_rank",
    )?;
    fixture.sql(
        "CREATE DICTIONARY invalid_dictionary (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'invalid_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql(
        "CREATE TABLE dictionary_source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO dictionary_source VALUES (42, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY safe_dictionary (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'dictionary_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    for dictionary in ["bad_dictionary", "invalid_dictionary"] {
        let attribute = if dictionary == "bad_dictionary" {
            "installed_rank"
        } else {
            "value"
        };
        fixture.write(
            "V4__dictionary_read.sql",
            &format!(
                "CREATE TABLE dictionary_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
                 INSERT INTO dictionary_dest SELECT dictGet('default.{dictionary}', '{attribute}', 42);"
            ),
        )?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("scalar dictionary read bypassed source validation");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3"
        );
    }
    fixture.write(
        "V4__dictionary_read.sql",
        "CREATE TABLE dictionary_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO dictionary_dest SELECT dictGet('default.safe_dictionary', 'value', 42);",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    fixture.write(
        "V5__dictionary_view.sql",
        "CREATE VIEW safe_dictionary_view AS \
         SELECT dictGetUInt64('default.safe_dictionary', 'value', 42) AS value;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    fixture.write(
        "V6__dictionary_view_read.sql",
        "INSERT INTO dictionary_dest SELECT value FROM safe_dictionary_view;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(
        fixture.sql("SELECT value FROM dictionary_dest ORDER BY value")?,
        "43\n43"
    );
    fixture.sql(
        "CREATE TABLE hierarchy_source (id UInt64, parent_id UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO hierarchy_source VALUES (0, 0), (1, 0), (2, 1)")?;
    fixture.sql(
        "CREATE DICTIONARY safe_hierarchy (id UInt64, parent_id UInt64 HIERARCHICAL) \
         PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'default' TABLE 'hierarchy_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    for query in [
        "dictHas('default.bad_dictionary', 1)",
        "dictIsIn('outside.secret_dictionary', 2, 1)",
    ] {
        fixture.write(
            "V7__membership.sql",
            &format!(
                "CREATE TABLE membership_dest (value UInt8) ENGINE = MergeTree ORDER BY value; \
                 INSERT INTO membership_dest SELECT {query};"
            ),
        )?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("dictionary membership read bypassed source validation");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "6"
        );
    }
    fixture.write(
        "V7__membership.sql",
        "CREATE TABLE membership_dest (value UInt8) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO membership_dest SELECT dictHas('default.safe_hierarchy', 2);",
    )?;
    fixture.write(
        "V8__hierarchy_view.sql",
        "CREATE VIEW hierarchy_view AS SELECT dictIsIn('default.safe_hierarchy', 2, 1) AS value;",
    )?;
    fixture.write(
        "V9__hierarchy_view_read.sql",
        "INSERT INTO membership_dest SELECT value FROM hierarchy_view;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    assert_eq!(
        fixture.sql("SELECT value FROM membership_dest ORDER BY value")?,
        "1\n1"
    );
    fixture.write(
        "V10__root_alter.sql",
        "ALTER TABLE events DELETE WHERE dictGetRoot('default.safe_hierarchy', 2) >= 0;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT count() FROM events")?, "0");
    fixture.sql(
        "CREATE TABLE redacted_source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO redacted_source VALUES (42, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY redacted_dictionary (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'redacted_source' USER 'default' PASSWORD '')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.write(
        "V11__redacted_dictionary.sql",
        "CREATE TABLE redacted_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO redacted_dest SELECT dictGet('default.redacted_dictionary', 'value', 42);",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT value FROM redacted_dest")?, "43");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_cluster_table_functions_are_rejected_from_registry() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    for (function, arguments) in [
        ("urlCluster", "'cluster', 'https://example.com'"),
        ("hdfsCluster", "'cluster', 'hdfs://example.com'"),
        (
            "azureBlobStorageCluster",
            "'cluster', 'account', 'container', 'path'",
        ),
    ] {
        fixture.write(
            "V4__cluster_function.sql",
            &format!(
                "CREATE TABLE candidates (id UInt64) ENGINE = MergeTree ORDER BY id; \
                 CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
                 INSERT INTO dest SELECT in(id, {function}({arguments})) FROM candidates;"
            ),
        )?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("up accepted a remote cluster table function");
        assert_eq!(fixture.sql("EXISTS TABLE dest")?, "0", "{function}");
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh accepted a remote cluster table function");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{function}"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    fixture.write(
        "V4__cluster_function.sql",
        "CREATE TABLE candidates (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO candidates VALUES (1); \
         CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO dest SELECT in(id, toUInt64(1)) FROM candidates;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        4
    );
    assert_eq!(fixture.sql("SELECT id FROM dest")?, "1");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_every_statement_is_checked_against_the_function_registry() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE FUNCTION protected_udf AS (x) -> x + 1")?;
    // A user-defined function named like a column type is a denied name wherever it
    // appears, including in a statement that no read-source check ever scanned.
    fixture.sql("CREATE FUNCTION Nullable AS (x) -> x")?;
    let accepted_without_the_function = "CREATE TABLE guarded (ts DateTime, \
         value Nullable(UInt64) CODEC(ZSTD)) ENGINE = MergeTree ORDER BY ts;";
    for (position, sql) in [
        (
            "column type of an extended CREATE TABLE",
            accepted_without_the_function,
        ),
        (
            "dictionary attribute expression",
            "CREATE DICTIONARY guarded (id UInt64, value UInt64 DEFAULT 0 \
             EXPRESSION protected_udf(value)) PRIMARY KEY id \
             SOURCE(CLICKHOUSE(DB 'default' TABLE 'events')) \
             LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
        ),
        (
            "column TTL",
            "CREATE TABLE guarded (ts DateTime, \
             value UInt64 TTL ts + toIntervalDay(protected_udf(1))) \
             ENGINE = MergeTree ORDER BY ts;",
        ),
        (
            "column DEFAULT",
            "CREATE TABLE guarded (ts DateTime, value UInt64 DEFAULT protected_udf(1)) \
             ENGINE = MergeTree ORDER BY ts;",
        ),
        (
            "column MATERIALIZED",
            "CREATE TABLE guarded (ts DateTime, value UInt64 MATERIALIZED protected_udf(1)) \
             ENGINE = MergeTree ORDER BY ts;",
        ),
        (
            "sorting key",
            "CREATE TABLE guarded (ts DateTime, value UInt64) \
             ENGINE = MergeTree ORDER BY protected_udf(value);",
        ),
        (
            "index",
            "CREATE TABLE guarded (ts DateTime, value UInt64, \
             INDEX idx protected_udf(value) TYPE minmax GRANULARITY 1) \
             ENGINE = MergeTree ORDER BY ts;",
        ),
        (
            "table TTL",
            "CREATE TABLE guarded (ts DateTime, value UInt64) ENGINE = MergeTree ORDER BY ts \
             TTL ts + toIntervalDay(protected_udf(1));",
        ),
    ] {
        fixture.write("V4__guarded.sql", sql)?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("up accepted a denied function in a CREATE statement");
        assert_eq!(fixture.sql("EXISTS TABLE guarded")?, "0", "{position}");
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh accepted a denied function in a CREATE statement");
        // A refused `fresh` leaves the applied history and its tables in place.
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{position}"
        );
        assert_eq!(fixture.sql("EXISTS TABLE events")?, "1", "{position}");
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    fixture.sql("DROP FUNCTION Nullable")?;
    fixture.write("V4__guarded.sql", accepted_without_the_function)?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("EXISTS TABLE guarded")?, "1");
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        4
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_names_that_match_registry_entries_are_not_calls() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    // `numbers`, `values` and `view` are registered table functions, and `Nullable`,
    // `DateTime64` and the codec names sit in call position. None of them is a call.
    fixture.write(
        "V4__registry_names.sql",
        "CREATE TABLE numbers (id UInt64, note Nullable(String)) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO numbers (id) SELECT 1; \
         INSERT INTO numbers (id, note) VALUES (2, 'two');",
    )?;
    fixture.write(
        "V5__registry_names.sql",
        "CREATE TABLE view (id UInt64, note Nullable(String) CODEC(ZSTD(1)) COMMENT 'n', \
         stamp DateTime64(3), tags Array(LowCardinality(String)), attrs Map(String, UInt8)) ENGINE = ReplacingMergeTree ORDER BY id \
         SETTINGS index_granularity = 8192;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 2);
    assert_eq!(fixture.sql("SELECT id FROM numbers ORDER BY id")?, "1\n2");
    assert_eq!(fixture.sql("EXISTS TABLE view")?, "1");
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        5
    );
    assert_eq!(fixture.sql("SELECT id FROM numbers ORDER BY id")?, "1\n2");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_client_header_reads_never_disclose_credentials() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql(
        "CREATE USER migration IDENTIFIED WITH plaintext_password BY 'secret' \
         SETTINGS allow_get_client_http_header = 1",
    )?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO migration")?;
    let migrator = || -> Result<ClickHouseMigrator> {
        Ok(ClickHouseMigrator::new_with_root_certificates(
            ClickHouseTarget::parse(&format!(
                "clickhouse+https://migration:secret@localhost:{}/default",
                fixture.port
            ))?,
            &fixture.uuid,
            SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
            vec![CertificateDer::from(CA)],
        )?)
    };
    for sql in [
        "CREATE TABLE header_dest (value String) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO header_dest SELECT getClientHTTPHeader('Authorization');",
        "CREATE TABLE header_dest (value String) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO header_dest SELECT value FROM header_view;",
    ] {
        if sql.contains("header_view") {
            fixture.sql_migration(
                "CREATE VIEW header_view AS \
                 SELECT getClientHTTPHeader('Authorization') AS value",
            )?;
        }
        fixture.write("V4__client_header.sql", sql)?;
        let error = runtime
            .block_on(migrator()?.up(&cancel))
            .expect_err("client HTTP header read was accepted");
        let message = error.to_string();
        assert!(!message.contains("Authorization"), "{message}");
        assert!(!message.contains("Basic"), "{message}");
        assert!(!message.contains("secret"), "{message}");
        assert!(!message.contains("bWlncmF0aW9u"), "{message}");
        assert_eq!(fixture.sql("EXISTS TABLE header_dest")?, "0");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3"
        );
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_credentialed_and_remote_functions_are_rejected_in_every_form() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    let registry = fixture.sql(
        "SELECT name FROM system.functions WHERE categories = 'AI' \
         OR alias_to IN (SELECT name FROM system.functions WHERE categories = 'AI') ORDER BY name",
    )?;
    let ai_functions: Vec<&str> = registry.lines().collect();
    assert!(ai_functions.contains(&"aiGenerate") && ai_functions.contains(&"AIGenerate"));
    let setup = "CREATE TABLE out (value String) ENGINE = MergeTree ORDER BY value; ";
    let mut statements: Vec<String> = [
        "arrayMap(aiGenerate, ['x'])[1]",
        "arrayMap(getClientHTTPHeader, ['Authorization'])[1]",
        "toString(in(id, FILESYSTEM())) FROM (SELECT 1 AS id)",
    ]
    .into_iter()
    .map(|select| format!("INSERT INTO out SELECT {select}"))
    .collect();
    statements.extend(
        [
            "* APPLY aiGenerate FROM (SELECT 'x' AS x)",
            "* APPLY getClientHTTPHeader FROM (SELECT 'Authorization' AS x)",
        ]
        .into_iter()
        .map(|select| format!("INSERT INTO out SELECT {select}")),
    );
    statements.extend(
        ai_functions
            .iter()
            .map(|function| format!("INSERT INTO out SELECT {function}('hello')")),
    );
    for statement in &statements {
        fixture.write("V4__credentialed.sql", &format!("{setup}{statement};"))?;
        runtime
            .block_on(fixture.migrator()?.fresh("yes", &cancel))
            .expect_err("fresh accepted a credentialed or remote function");
        assert_eq!(fixture.sql("SELECT id FROM events")?, "42", "{statement}");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{statement}"
        );
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("up accepted a credentialed or remote function");
        // A validation refusal happens before any write; a server error would
        // have left the CREATE TABLE applied.
        assert_eq!(fixture.sql("EXISTS TABLE out")?, "0", "{statement}");
        assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    }
    fixture.write("V4__credentialed.sql", setup)?;
    fixture.write(
        "V5__credentialed.sql",
        "CREATE VIEW out_view AS SELECT aiGenerate('x') AS value;",
    )?;
    runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted a view over an AI function");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("up accepted a view over an AI function");
    assert_eq!(fixture.sql("EXISTS TABLE out_view")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_higher_order_functions_validate_bare_arguments() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture.sql(
        "CREATE TABLE outside.source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO outside.source VALUES (1, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY outside.secret (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'outside' TABLE 'source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql("CREATE FUNCTION protected_udf AS (x) -> dictGet('outside.secret', 'value', x)")?;
    fixture.write(
        "V4__higher_order.sql",
        "CREATE TABLE higher_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO higher_dest SELECT arrayJoin(arrayMap((protected_udf), [1]));",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("bare higher-order UDF argument bypassed validation");
    assert_eq!(fixture.sql("EXISTS TABLE higher_dest")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.write(
        "V4__higher_order.sql",
        "CREATE TABLE higher_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO higher_dest SELECT arrayJoin(arrayFill(protected_udf, [1, 2]));",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("arrayFill bare UDF argument bypassed validation");
    assert_eq!(fixture.sql("EXISTS TABLE higher_dest")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    for expression in [
        "arrayMap(protected_udf AS f, [toUInt64(1)])",
        "arrayMap(ALL protected_udf, [toUInt64(1)])",
        "arrayCompact(protected_udf, [1])",
        "arrayPartialSort(protected_udf, 1, [1])",
        "arrayPartialReverseSort(protected_udf, 1, [1])",
        "mapSort(protected_udf, map('a', 1))",
        "mapReverseSort(protected_udf, map('a', 1))",
        "mapPartialSort(protected_udf, 1, map('a', 1))",
        "mapPartialReverseSort(protected_udf, 1, map('a', 1))",
    ] {
        fixture.write(
            "V4__higher_order.sql",
            &format!(
                "CREATE TABLE higher_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
                 INSERT INTO higher_dest SELECT {expression};"
            ),
        )?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("higher-order bare UDF argument bypassed validation");
        assert_eq!(
            fixture.sql("EXISTS TABLE higher_dest")?,
            "0",
            "{expression}"
        );
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3",
            "{expression}"
        );
    }
    // Every identifier in a non-lambda first argument is collected, so a column named like
    // a table function is refused, and an ordinary column is accepted.
    fixture
        .sql("CREATE TABLE valued (`values` Array(UInt64)) ENGINE = MergeTree ORDER BY tuple()")?;
    fixture.write(
        "V4__higher_order.sql",
        "CREATE TABLE higher_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO higher_dest SELECT arraySum(arrayMap(x -> x, `values`)) FROM valued;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("a column named like a table function bypassed the registry check");
    assert_eq!(fixture.sql("EXISTS TABLE higher_dest")?, "0");
    fixture.write(
        "V4__higher_order.sql",
        "CREATE TABLE higher_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO higher_dest SELECT arrayJoin(arrayMap(toUInt64, ['1', '2'])); \
         INSERT INTO higher_dest SELECT arrayJoin(arrayMap(x -> x + 1, [2, 3])); \
         INSERT INTO higher_dest SELECT arraySum(arrayMap(x -> x, [id])) FROM events;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(
        fixture.sql("SELECT value FROM higher_dest ORDER BY value")?,
        "1\n2\n3\n4\n42"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_bare_apply_udf_is_validated() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture.sql(
        "CREATE TABLE outside.source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO outside.source VALUES (1, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY outside.secret (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'outside' TABLE 'source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql("CREATE FUNCTION protected_udf AS () -> dictGet('outside.secret', 'value', 1)")?;
    fixture.write(
        "V4__bare_apply.sql",
        "CREATE TABLE apply_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO apply_dest SELECT * APPLY protected_udf FROM events;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("parenthesis-free APPLY UDF bypassed validation");
    assert_eq!(fixture.sql("EXISTS TABLE apply_dest")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.write(
        "V4__bare_apply.sql",
        "CREATE TABLE apply_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO apply_dest SELECT * APPLY toUInt64 FROM events;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT value FROM apply_dest")?, "42");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_sql_udfs_fail_closed_on_reads() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql(
        "CREATE TABLE invalid_source (installed_rank Int32, value UInt64, version Nullable(String), \
         description String, type String, script String, checksum Nullable(Int32), \
         installed_by String, installed_on DateTime64(3), execution_time Int32, success Bool) \
         ENGINE = MergeTree ORDER BY installed_rank",
    )?;
    fixture
        .sql("INSERT INTO invalid_source VALUES (1, 43, NULL, '', '', '', '', '', 0, 0, true)")?;
    fixture.sql(
        "CREATE DICTIONARY bad_dictionary (installed_rank Int32, value UInt64) PRIMARY KEY installed_rank \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'invalid_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql(
        "CREATE FUNCTION opaque_read AS () -> dictGet('default.bad_dictionary', 'value', 1)",
    )?;
    fixture.write(
        "V4__udf.sql",
        "CREATE TABLE udf_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO udf_dest SELECT opaque_read();",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("direct SQL UDF read bypassed validation");
    fixture.write(
        "V5__udf_view.sql",
        "CREATE VIEW udf_view AS SELECT opaque_read() AS value;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("stored SQL UDF read bypassed validation");
    fixture.write(
        "V6__udf_alter.sql",
        "ALTER TABLE events DELETE WHERE opaque_read() > 0;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("ALTER SQL UDF read bypassed validation");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fs::remove_file(fixture.files.path().join("V5__udf_view.sql"))?;
    fs::remove_file(fixture.files.path().join("V6__udf_alter.sql"))?;
    fixture.write(
        "V4__udf.sql",
        "CREATE TABLE udf_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO udf_dest SELECT toUInt64(42);",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT value FROM udf_dest")?, "42");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_apply_functions_validate_udf_and_sources() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE safe_source (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("INSERT INTO safe_source VALUES (42)")?;
    fixture.sql(
        "CREATE TABLE invalid_source (installed_rank Int32, value UInt64, version Nullable(String), \
         description String, type String, script String, checksum Nullable(Int32), \
         installed_by String, installed_on DateTime64(3), execution_time Int32, success Bool) \
         ENGINE = MergeTree ORDER BY installed_rank",
    )?;
    fixture
        .sql("INSERT INTO invalid_source VALUES (1, 43, NULL, '', '', '', '', '', 0, 0, true)")?;
    fixture.sql(
        "CREATE DICTIONARY bad_dictionary (installed_rank Int32, value UInt64) PRIMARY KEY installed_rank \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'invalid_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture
        .sql("CREATE FUNCTION get_secret AS () -> dictGet('default.bad_dictionary', 'value', 1)")?;
    fixture.write(
        "V4__apply.sql",
        "CREATE TABLE apply_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO apply_dest SELECT * APPLY(get_secret) FROM safe_source;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("APPLY UDF bypassed source validation");
    fixture.write(
        "V5__apply_view.sql",
        "CREATE VIEW apply_view AS SELECT * APPLY(`get_secret`) FROM safe_source;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("quoted APPLY UDF bypassed source validation");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fs::remove_file(fixture.files.path().join("V5__apply_view.sql"))?;
    fixture.write(
        "V4__apply.sql",
        "CREATE TABLE apply_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO apply_dest SELECT * APPLY(count) FROM safe_source;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT value FROM apply_dest")?, "1");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

fn assert_materialized_destination_expression_rejected(table: &str, declaration: &str) -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql(
        "CREATE TABLE dictionary_source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO dictionary_source VALUES (1, 1)")?;
    fixture.sql(
        "CREATE DICTIONARY destination_dictionary (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'dictionary_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql(&format!("CREATE TABLE {table} {declaration}"))?;
    fixture.write(
        "V4__destination_expression.sql",
        &format!("CREATE MATERIALIZED VIEW {table}_mv TO {table} AS SELECT id FROM events;"),
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("materialized-view destination accepted a table-level expression");
    assert_eq!(fixture.sql(&format!("EXISTS TABLE {table}_mv"))?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_materialized_destination_rejects_constraints() -> Result {
    assert_materialized_destination_expression_rejected(
        "constrained_dest",
        "(id UInt64, CONSTRAINT dictionary_check CHECK \
         dictGet('default.destination_dictionary', 'value', id) > 0) \
         ENGINE = MergeTree ORDER BY id",
    )
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_materialized_destination_rejects_projections() -> Result {
    assert_materialized_destination_expression_rejected(
        "projected_dest",
        "(id UInt64, PROJECTION dictionary_projection \
         (SELECT id, dictGet('default.destination_dictionary', 'value', id) AS value ORDER BY id)) \
         ENGINE = MergeTree ORDER BY id",
    )
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_materialized_destination_rejects_table_ttl() -> Result {
    assert_materialized_destination_expression_rejected(
        "ttl_dest",
        "(id UInt64, ts DateTime) ENGINE = MergeTree ORDER BY id \
         TTL ts + toIntervalDay(dictGet('default.destination_dictionary', 'value', 1))",
    )
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_materialized_destination_rejects_partition_expression() -> Result {
    assert_materialized_destination_expression_rejected(
        "partitioned_dest",
        "(id UInt64, value UInt64, ts DateTime) ENGINE = MergeTree \
         PARTITION BY id + 1 ORDER BY id",
    )
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_materialized_destination_rejects_executable_column_ttl() -> Result {
    assert_materialized_destination_expression_rejected(
        "column_ttl_dest",
        "(ts DateTime, value UInt64 TTL ts + toIntervalDay( \
         dictGetUInt64('default.destination_dictionary', 'value', 1))) \
         ENGINE = MergeTree ORDER BY ts",
    )
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_materialized_destination_allows_simple_column_ttl() -> Result {
    let fixture = Fixture::new()?;
    fixture.sql(
        "CREATE TABLE simple_ttl_dest (ts DateTime, value UInt64 TTL ts + INTERVAL 100 YEAR) \
         ENGINE = MergeTree ORDER BY ts",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.write(
        "V4__simple_ttl.sql",
        "CREATE MATERIALIZED VIEW simple_ttl_mv TO simple_ttl_dest AS \
         SELECT toDateTime(4102444800) AS ts, id AS value FROM events;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    fixture.write(
        "V5__simple_ttl_trigger.sql",
        "INSERT INTO events VALUES (42);",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT value FROM simple_ttl_dest")?, "42");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_direct_writes_reject_executable_indexes_and_projections() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture.sql(
        "CREATE TABLE outside.source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO outside.source VALUES (1, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY outside.secret (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'outside' TABLE 'source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    for (table, declaration) in [
        (
            "bad_index",
            "INDEX computed_index value + 1 TYPE minmax GRANULARITY 1",
        ),
        (
            "bad_projection",
            "PROJECTION secret_projection \
             (SELECT value, dictGetUInt64('outside.secret', 'value', 1) AS secret ORDER BY value)",
        ),
    ] {
        fixture.sql(&format!(
            "CREATE TABLE {table} (value UInt64, {declaration}) \
             ENGINE = MergeTree ORDER BY value"
        ))?;
        fixture.write(
            "V4__direct_write.sql",
            &format!("INSERT INTO {table} VALUES (1);"),
        )?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("direct write accepted an executable table declaration");
        assert_eq!(fixture.sql(&format!("SELECT count() FROM {table}"))?, "0");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3"
        );
    }
    fixture.sql(
        "CREATE TABLE simple_declarations (value UInt64, \
         INDEX value_index value TYPE minmax GRANULARITY 1, \
         PROJECTION value_projection (SELECT value ORDER BY value)) \
         ENGINE = MergeTree ORDER BY value",
    )?;
    fixture.write(
        "V4__direct_write.sql",
        "INSERT INTO simple_declarations VALUES (42);",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT value FROM simple_declarations")?, "42");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_stored_column_expressions_are_rejected() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql(
        "CREATE TABLE invalid_source (installed_rank Int32, value UInt64, version Nullable(String), \
         description String, type String, script String, checksum Nullable(Int32), \
         installed_by String, installed_on DateTime64(3), execution_time Int32, success Bool) \
         ENGINE = MergeTree ORDER BY installed_rank",
    )?;
    fixture
        .sql("INSERT INTO invalid_source VALUES (1, 43, NULL, '', '', '', '', '', 0, 0, true)")?;
    fixture.sql(
        "CREATE DICTIONARY bad_dictionary (installed_rank Int32, value UInt64) PRIMARY KEY installed_rank \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'invalid_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql("CREATE DATABASE outside")?;
    fixture.sql(
        "CREATE TABLE outside.source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO outside.source VALUES (42, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY outside.secret (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'outside' TABLE 'source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql(
        "CREATE TABLE alias_source (id UInt64, copied UInt64 ALIAS dictGet('outside.secret', 'value', 1)) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.write(
        "V4__alias_read.sql",
        "CREATE TABLE alias_dest (copied UInt64) ENGINE = MergeTree ORDER BY copied; \
         INSERT INTO alias_dest SELECT copied FROM alias_source;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("ALIAS source expression bypassed validation");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.sql("CREATE TABLE plain_source (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("INSERT INTO plain_source VALUES (42)")?;
    fixture.write(
        "V4__alias_read.sql",
        "CREATE TABLE alias_dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO alias_dest SELECT id FROM plain_source;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    fixture.sql(
        "CREATE TABLE default_dest (id UInt64, copied UInt64 DEFAULT dictGet('default.bad_dictionary', 'value', 1)) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.write(
        "V5__default_destination.sql",
        "CREATE MATERIALIZED VIEW default_mv TO default_dest AS SELECT id FROM events;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("materialized-view destination accepted a reserved DEFAULT");
    assert_eq!(fixture.sql("EXISTS TABLE default_mv")?, "0");
    fixture.write(
        "V5__default_destination.sql",
        "INSERT INTO default_dest VALUES (1, 2);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("direct INSERT accepted a reserved DEFAULT destination");
    assert_eq!(fixture.sql("SELECT count() FROM default_dest")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "4"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_quoted_scalar_functions_validate_sources() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql(
        "CREATE TABLE invalid_source (installed_rank Int32, value UInt64, version Nullable(String), \
         description String, type String, script String, checksum Nullable(Int32), \
         installed_by String, installed_on DateTime64(3), execution_time Int32, success Bool) \
         ENGINE = MergeTree ORDER BY installed_rank",
    )?;
    fixture
        .sql("INSERT INTO invalid_source VALUES (1, 43, NULL, '', '', '', '', '', 0, 0, true)")?;
    fixture.sql(
        "CREATE DICTIONARY bad_dictionary (installed_rank Int32, value UInt64) PRIMARY KEY installed_rank \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'invalid_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql(
        "CREATE TABLE dictionary_source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO dictionary_source VALUES (42, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY safe_dictionary (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'dictionary_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql("CREATE TABLE safe_join (id UInt64, value UInt64) ENGINE = Join(ANY, LEFT, id)")?;
    fixture.sql("INSERT INTO safe_join VALUES (42, 43)")?;
    fixture.write(
        "V4__quoted_read.sql",
        "CREATE TABLE quoted_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO quoted_dest SELECT `dictGet`('default.bad_dictionary', 'value', 1);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("quoted dictGet bypassed source validation");
    fixture.write(
        "V4__quoted_read.sql",
        "CREATE TABLE quoted_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO quoted_dest SELECT `dictGet`('default.safe_dictionary', 'value', 42);",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    fixture.write(
        "V5__quoted_join_view.sql",
        "CREATE VIEW quoted_join_view AS \
         SELECT `joinGet`('safe_join', 'value', toUInt64(42)) AS value;",
    )?;
    fixture.write(
        "V6__quoted_join_read.sql",
        "INSERT INTO quoted_dest SELECT value FROM quoted_join_view;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 2);
    fixture.sql("CREATE TABLE quoted_mv_dest (value UInt64) ENGINE = MergeTree ORDER BY value")?;
    fixture.write(
        "V7__quoted_mv.sql",
        "CREATE MATERIALIZED VIEW quoted_mv TO quoted_mv_dest AS \
         SELECT `dictGet`('default.safe_dictionary', 'value', 42) AS value FROM events;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    fixture.write("V8__quoted_trigger.sql", "INSERT INTO events VALUES (42);")?;
    let applied = runtime.block_on(fixture.migrator()?.up(&cancel));
    let history = fixture.sql("SELECT version, success FROM flyway_schema_history")?;
    assert_eq!(applied.map_err(|error| format!("{error}: {history}"))?, 1);
    fixture.sql("CREATE TABLE alter_events (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("INSERT INTO alter_events VALUES (42)")?;
    fixture.write(
        "V9__quoted_alter.sql",
        "ALTER TABLE alter_events DELETE WHERE id = `joinGet`('outside.secret_join', 'value', 42);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("quoted joinGet bypassed source validation");
    fixture.write(
        "V9__quoted_alter.sql",
        "ALTER TABLE alter_events DELETE WHERE id + 1 = `dictGet`('default.safe_dictionary', 'value', 42);",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(
        fixture.sql("SELECT value FROM quoted_dest ORDER BY value")?,
        "43\n43"
    );
    assert_eq!(fixture.sql("SELECT value FROM quoted_mv_dest")?, "43");
    assert_eq!(fixture.sql("SELECT count() FROM alter_events")?, "0");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_function_in_and_keyword_alias_sources_are_validated() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture
        .sql("CREATE TABLE outside.secrets (secret UInt64) ENGINE = MergeTree ORDER BY secret")?;
    fixture.sql("INSERT INTO outside.secrets VALUES (43)")?;
    fixture.sql("CREATE TABLE safe (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("INSERT INTO safe VALUES (1)")?;
    fixture.write(
        "V4__function_in.sql",
        "CREATE TABLE in_dest (secret UInt64) ENGINE = MergeTree ORDER BY secret; \
         INSERT INTO in_dest WITH `globalNullInIgnoreSet`(1, outside.secrets) AS x SELECT x;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("function-form IN bypassed table validation");
    assert_eq!(fixture.sql("EXISTS TABLE in_dest")?, "0");
    fixture.write(
        "V4__function_in.sql",
        "CREATE TABLE in_dest (secret UInt64) ENGINE = MergeTree ORDER BY secret; \
         INSERT INTO in_dest WITH notNullInIgnoreSet(1, outside.secrets) AS x SELECT x;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("globalNotIn bypassed table validation");
    assert_eq!(fixture.sql("EXISTS TABLE in_dest")?, "0");
    fixture.write(
        "V4__function_in.sql",
        "CREATE TABLE alias_dest (secret UInt64) ENGINE = MergeTree ORDER BY secret; \
         INSERT INTO alias_dest SELECT s.secret FROM safe AS WHERE, outside.secrets AS s;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("explicit keyword alias bypassed table validation");
    assert_eq!(fixture.sql("EXISTS TABLE alias_dest")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_qualified_dictionary_wins_over_local_decoy() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture.sql(
        "CREATE TABLE outside.source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO outside.source VALUES (1, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY outside.secret (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'outside' TABLE 'source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql(
        "CREATE TABLE decoy_source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO decoy_source VALUES (1, 1)")?;
    fixture.sql(
        "CREATE DICTIONARY `outside.secret` (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'decoy_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.write(
        "V4__qualified_dictionary.sql",
        "CREATE TABLE dictionary_dest (value UInt64) ENGINE = MergeTree ORDER BY value; \
         INSERT INTO dictionary_dest SELECT dictGet('outside.secret', 'value', 1);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("qualified dictionary resolved a local decoy");
    assert_eq!(fixture.sql("EXISTS TABLE dictionary_dest")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    Ok(())
}

/// Creates `default.decoy_source` and a local dictionary `name` over it whose
/// attribute `v` is `'local'`.
fn create_local_decoy(fixture: &Fixture, name: &str) -> Result {
    fixture.sql(
        "CREATE TABLE IF NOT EXISTS decoy_source (id UInt64, v String) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO decoy_source VALUES (1, 'local')")?;
    fixture.sql(&format!(
        "CREATE DICTIONARY `{name}` (id UInt64, v String) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'decoy_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())"
    ))?;
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_unqualified_dictionary_names_cannot_reach_server_wide_dictionaries() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture
        .sql("CREATE TABLE outside.source (id UInt64, v String) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("INSERT INTO outside.source VALUES (1, 'outside')")?;
    fixture.sql(
        "CREATE DICTIONARY outside.secret (id UInt64, v String) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'outside' TABLE 'source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    // An Atomic dictionary is registered under its UUID string, and the server
    // resolves a dot-free name against those registrations before the database.
    let uuid = fixture.sql(
        "SELECT toString(uuid) FROM system.dictionaries \
         WHERE database = 'outside' AND name = 'secret'",
    )?;
    create_local_decoy(&fixture, &uuid)?;
    create_local_decoy(&fixture, "secret_dict")?;
    assert_eq!(
        fixture.sql(&format!("SELECT dictGetString('{uuid}', 'v', toUInt64(1))"))?,
        "outside"
    );
    assert_eq!(
        fixture.sql("SELECT dictGetString('secret_dict', 'v', toUInt64(1))")?,
        "xml"
    );
    for (index, name) in [uuid.as_str(), "secret_dict"].into_iter().enumerate() {
        let file = format!("V{}__read.sql", 4 + index);
        let read = |reference: &str| {
            format!(
                "CREATE TABLE dest{index} (v String) ENGINE = MergeTree ORDER BY v; \
                 INSERT INTO dest{index} SELECT dictGetString('{reference}', 'v', toUInt64(1));"
            )
        };
        fixture.write(&file, &read(name))?;
        let error = runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("up read a server-wide dictionary through an unqualified name");
        assert!(
            error.to_string().contains("default.<dictionary>"),
            "{error}"
        );
        assert_eq!(fixture.sql(&format!("EXISTS TABLE dest{index}"))?, "0");
        // The same dictionaries read through the database catalog stay available.
        fixture.write(&file, &read(&format!("default.{name}")))?;
        runtime.block_on(fixture.migrator()?.up(&cancel))?;
        assert_eq!(fixture.sql(&format!("SELECT v FROM dest{index}"))?, "local");
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_rejects_unqualified_dictionary_names_before_cleanup() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture
        .sql("CREATE TABLE outside.source (id UInt64, v String) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("INSERT INTO outside.source VALUES (1, 'outside')")?;
    fixture.sql(
        "CREATE DICTIONARY outside.secret (id UInt64, v String) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'outside' TABLE 'source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    let uuid = fixture.sql(
        "SELECT toString(uuid) FROM system.dictionaries \
         WHERE database = 'outside' AND name = 'secret'",
    )?;
    fixture.write(
        "V4__src.sql",
        "CREATE TABLE src (id UInt64, v String) ENGINE = MergeTree ORDER BY id;",
    )?;
    fixture.write(
        "V5__dictionary.sql",
        &format!(
            "CREATE DICTIONARY `{uuid}` (id UInt64, v String) PRIMARY KEY id \
             SOURCE(CLICKHOUSE(DB 'default' TABLE 'src')) \
             LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());"
        ),
    )?;
    fixture.write(
        "V6__read.sql",
        &format!(
            "CREATE TABLE dest (v String) ENGINE = MergeTree ORDER BY v; \
             INSERT INTO dest SELECT dictGetString('{uuid}', 'v', toUInt64(1));"
        ),
    )?;
    let error = runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh read a server-wide dictionary through an unqualified name");
    assert!(
        error.to_string().contains("default.<dictionary>"),
        "{error}"
    );
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(fixture.sql("EXISTS TABLE dest")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_fresh_touches_the_work_session_after_its_last_planning_request() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    let since = fixture.sql("SELECT toString(now64(6))")?;
    assert_eq!(
        runtime.block_on(fixture.migrator()?.fresh("yes", &cancel))?,
        3
    );
    fixture.sql("SYSTEM FLUSH LOGS")?;
    let log = fixture.sql(&format!(
        "SELECT extract(query_id, '-([ckw])[0-9]+$') AS class, query FROM system.query_log \
         WHERE type = 'QueryFinish' AND query_id LIKE 'schemalane-%' \
         AND event_time_microseconds > toDateTime64('{since}', 6) \
         ORDER BY event_time_microseconds, query_start_time_microseconds FORMAT TSV"
    ))?;
    let requests: Vec<(&str, &str)> = log
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .collect();
    let first_drop = requests
        .iter()
        .position(|(class, query)| *class == "w" && query.starts_with("DROP "))
        .ok_or("fresh sent no work-session DROP")?;
    let before = &requests[..first_drop];
    let last_touch = before.iter().rposition(|(class, _)| *class == "k");
    let last_drop_grant = before
        .iter()
        .rposition(|(_, query)| query.starts_with("CHECK GRANT DROP TABLE ON `default`.`"));
    assert!(last_drop_grant.is_some(), "{before:#?}");
    assert!(
        last_touch > last_drop_grant,
        "the last planning grant check ran after the last work-session touch: {before:#?}"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_up_touches_the_work_session_between_every_pair_of_control_requests() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.write(
        "V4__more.sql",
        "CREATE TABLE more (id UInt64) ENGINE = MergeTree ORDER BY id; \
         INSERT INTO more VALUES (1);",
    )?;
    let since = fixture.sql("SELECT toString(now64(6))")?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    fixture.sql("SYSTEM FLUSH LOGS")?;
    let log = fixture.sql(&format!(
        "SELECT extract(query_id, '-([ckw])[0-9]+$') AS class, \
                toUInt64(extract(query_id, '-[ckw]([0-9]+)$')) AS sequence, query \
         FROM system.query_log \
         WHERE type = 'QueryFinish' AND query_id LIKE 'schemalane-%' \
         AND event_time_microseconds > toDateTime64('{since}', 6) \
         ORDER BY event_time_microseconds, query_start_time_microseconds FORMAT TSV"
    ))?;
    // Bootstrap sends the first two control-class IDs, one per session, before
    // anything else, and the work session goes last.
    let requests: Vec<(&str, &str)> = log
        .lines()
        .filter_map(|line| {
            let mut fields = line.splitn(3, '\t');
            let class = fields.next()?;
            let sequence: u64 = fields.next()?.parse().ok()?;
            (class != "c" || sequence > 2).then_some((class, fields.next()?))
        })
        .collect();
    let classes: String = requests.iter().map(|(class, _)| *class).collect();
    // The durable-history preflight is the control-only stretch before the pending
    // history row, the first work write after planning.
    let pending = requests
        .iter()
        .position(|(class, query)| {
            *class == "w" && query.starts_with("INSERT INTO `default`.`flyway_schema_history`")
        })
        .ok_or("up wrote no pending history row")?;
    assert!(
        classes[..pending].matches('c').count() >= 8,
        "the preflight shrank: {classes}"
    );
    assert!(
        !classes.contains("cc"),
        "two control requests ran back to back, so the work session idled across both: {classes}"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_array_join_sources_are_validated() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql(
        "CREATE TABLE array_source (id UInt64, xs Array(UInt64)) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO array_source VALUES (1, [42])")?;
    fixture.sql("CREATE DATABASE outside")?;
    fixture
        .sql("CREATE TABLE outside.secrets (secret UInt64) ENGINE = MergeTree ORDER BY secret")?;
    fixture.sql("INSERT INTO outside.secrets VALUES (43)")?;
    fixture.write(
        "V4__array_join.sql",
        "CREATE TABLE array_dest (x UInt64) ENGINE = MergeTree ORDER BY x; \
         INSERT INTO array_dest SELECT x FROM array_source ARRAY JOIN (SELECT installed_rank AS x FROM flyway_schema_history);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("ARRAY JOIN subquery bypassed reserved-source validation");
    fixture.write(
        "V4__array_join.sql",
        "CREATE TABLE array_dest (secret UInt64) ENGINE = MergeTree ORDER BY secret; \
         INSERT INTO array_dest SELECT s.secret FROM \
         (SELECT x FROM array_source ARRAY JOIN xs AS x) a JOIN outside.secrets s ON 1;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("nested ARRAY JOIN hid an outer JOIN source");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(fixture.sql("EXISTS TABLE array_dest")?, "0");
    fixture.write(
        "V4__array_join.sql",
        "CREATE TABLE array_dest (secret UInt64) ENGINE = MergeTree ORDER BY secret; \
         INSERT INTO array_dest SELECT s.secret FROM array_source ARRAY JOIN xs AS x \
         JOIN outside.secrets AS s ON 1;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("ARRAY JOIN hid a subsequent ordinary JOIN source");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(fixture.sql("EXISTS TABLE array_dest")?, "0");
    fixture.write(
        "V4__array_join.sql",
        "CREATE TABLE array_dest (x UInt64) ENGINE = MergeTree ORDER BY x; \
         INSERT INTO array_dest SELECT x FROM array_source ARRAY JOIN xs AS x;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT x FROM array_dest")?, "42");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_join_condition_keywords_validate_comma_joins() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE keyed (k UInt64, `WHERE` UInt64) ENGINE = MergeTree ORDER BY k")?;
    fixture.sql("INSERT INTO keyed VALUES (1, 1)")?;
    fixture.sql("CREATE DATABASE outside")?;
    fixture
        .sql("CREATE TABLE outside.secrets (secret UInt64) ENGINE = MergeTree ORDER BY secret")?;
    fixture.sql("INSERT INTO outside.secrets VALUES (43)")?;
    fixture.write(
        "V4__keyword_join.sql",
        "CREATE TABLE join_dest (secret UInt64) ENGINE = MergeTree ORDER BY secret; \
         INSERT INTO join_dest SELECT o.secret FROM keyed k ON k.WHERE = 1, outside.secrets o;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("keyword-qualified JOIN column hid a comma JOIN source");
    assert_eq!(fixture.sql("EXISTS TABLE join_dest")?, "0");
    fixture.sql("CREATE TABLE local_secrets (secret UInt64) ENGINE = MergeTree ORDER BY secret")?;
    fixture.sql("INSERT INTO local_secrets VALUES (43)")?;
    fixture.write(
        "V4__keyword_join.sql",
        "CREATE TABLE join_dest (secret UInt64) ENGINE = MergeTree ORDER BY secret; \
         INSERT INTO join_dest SELECT o.secret FROM keyed k JOIN local_secrets o ON k.WHERE = 1;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT secret FROM join_dest")?, "43");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_qualified_clause_keywords_do_not_hide_sources() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE DATABASE outside")?;
    fixture
        .sql("CREATE TABLE outside.secrets (secret UInt64) ENGINE = MergeTree ORDER BY secret")?;
    fixture.sql("INSERT INTO outside.secrets VALUES (43)")?;
    fixture.write(
        "V4__keyword_source.sql",
        "CREATE TABLE `FROM` (x UInt64) ENGINE = MergeTree ORDER BY x; \
         CREATE TABLE leak (x UInt8) ENGINE = MergeTree ORDER BY x;",
    )?;
    fixture.write(
        "V5__keyword_source.sql",
        "INSERT INTO leak WITH CAST(tuple(1), 'Tuple(FROM UInt8)') AS s \
         SELECT s.FROM FROM outside.secrets;",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("a keyword-named field hid the real source");
    assert_eq!(fixture.sql("SELECT count() FROM leak")?, "0");
    let history = fixture.sql("SELECT count() FROM flyway_schema_history")?;
    runtime
        .block_on(fixture.migrator()?.fresh("yes", &cancel))
        .expect_err("fresh accepted a hidden foreign source");
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        history
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_join_get_reads_resolve_local_tables() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.write(
        "V4__join_read.sql",
        "CREATE TABLE join_dest (value Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple(); \
         INSERT INTO join_dest SELECT joinGet('outside.secret_join', 'value', 42);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("joinGet accepted an outside table");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    fixture.sql("CREATE TABLE safe_join (id UInt64, value UInt64) ENGINE = Join(ANY, LEFT, id)")?;
    fixture.sql("INSERT INTO safe_join VALUES (42, 43)")?;
    fixture.write(
        "V4__join_read.sql",
        "CREATE TABLE join_dest (value Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple(); \
         INSERT INTO join_dest SELECT joinGet('safe_join', 'value', toUInt64(42));",
    )?;
    fixture.write(
        "V5__join_view.sql",
        "CREATE VIEW safe_join_view AS SELECT joinGetOrNull('safe_join', 'value', toUInt64(42)) AS value;",
    )?;
    fixture.write(
        "V6__join_view_read.sql",
        "INSERT INTO join_dest SELECT value FROM safe_join_view;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    assert_eq!(
        fixture.sql("SELECT value FROM join_dest ORDER BY value")?,
        "43\n43"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_alter_scalar_reads_validate_sources() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql(
        "CREATE DICTIONARY bad_dictionary (installed_rank Int32) PRIMARY KEY installed_rank \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'flyway_schema_history')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.sql(
        "CREATE TABLE dictionary_source (id UInt64, value UInt64) \
         ENGINE = MergeTree ORDER BY id",
    )?;
    fixture.sql("INSERT INTO dictionary_source VALUES (42, 43)")?;
    fixture.sql(
        "CREATE DICTIONARY safe_dictionary (id UInt64, value UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB 'default' TABLE 'dictionary_source')) \
         LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
    )?;
    fixture.write(
        "V4__scalar_alter.sql",
        "ALTER TABLE events DELETE WHERE id = dictGet('default.bad_dictionary', 'installed_rank', 42);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("ALTER dictGet accepted reserved history");
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    fixture.write(
        "V4__scalar_alter.sql",
        "ALTER TABLE events DELETE WHERE id + 1 = dictGet('default.safe_dictionary', 'value', 42);",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT count() FROM events")?, "0");
    fixture.sql("INSERT INTO events VALUES (42)")?;
    fixture.write(
        "V5__scalar_join_alter.sql",
        "ALTER TABLE events DELETE WHERE id = joinGet('outside.secret_join', 'value', 42);",
    )?;
    runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("ALTER joinGet accepted an outside table");
    assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "4"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_alter_mutation_checks_subquery_sources() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE source_ids (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("INSERT INTO source_ids VALUES (42)")?;
    for predicate in [
        "id IN (SELECT installed_rank FROM flyway_schema_history)",
        "id IN flyway_schema_history",
        "id IN other_db.lookup",
    ] {
        fixture.write(
            "V4__delete.sql",
            &format!("ALTER TABLE events DELETE WHERE {predicate};"),
        )?;
        runtime
            .block_on(fixture.migrator()?.up(&cancel))
            .expect_err("ALTER accepted an unsafe predicate source");
        assert_eq!(fixture.sql("SELECT id FROM events")?, "42");
        assert_eq!(
            fixture.sql("SELECT count() FROM flyway_schema_history")?,
            "3"
        );
    }
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    fixture.write(
        "V4__delete.sql",
        "ALTER TABLE events DELETE WHERE id IN (SELECT id FROM source_ids);",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT count() FROM events")?, "0");
    fixture.sql("INSERT INTO events VALUES (42)")?;
    fixture.write(
        "V5__implicit_delete.sql",
        "ALTER TABLE events DELETE WHERE id IN source_ids;",
    )?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("SELECT count() FROM events")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "5"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_guarded_truncate_handles_missing_and_live_tables() -> Result {
    let fixture = Fixture::new()?;
    fixture.write("V4__missing.sql", "TRUNCATE TABLE IF EXISTS missing;")?;
    fixture.write("V5__events.sql", "TRUNCATE TABLE IF EXISTS events;")?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 5);
    assert_eq!(fixture.sql("SELECT count() FROM events")?, "0");
    assert_eq!(fixture.sql("EXISTS TABLE missing")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history WHERE success")?,
        "5"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_materialized_view_escapes_and_table_drop_survive_verification() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V4__escaped_target.sql",
        "CREATE TABLE `mv``target` (id UInt64) ENGINE = MergeTree ORDER BY id;",
    )?;
    fixture.write(
        "V5__escaped_source.sql",
        "CREATE TABLE `source``tick` (id UInt64) ENGINE = MergeTree ORDER BY id;",
    )?;
    fixture.write(
        "V6__source_view.sql",
        "CREATE VIEW source_view AS SELECT id FROM `source``tick`;",
    )?;
    fixture.write(
        "V7__escaped_view.sql",
        "CREATE MATERIALIZED VIEW `mv``tick` TO `mv``target` AS SELECT s.id AS id FROM `source``tick` AS s INNER JOIN source_view AS v ON v.id = s.id;",
    )?;
    fixture.write("V8__more.sql", "INSERT INTO `source``tick` VALUES (43);")?;
    fixture.write(
        "V9__selected_target.sql",
        "CREATE TABLE selected_target (id UInt64) ENGINE = MergeTree ORDER BY id;",
    )?;
    fixture.write(
        "V10__recursive_read.sql",
        "INSERT INTO selected_target SELECT id FROM `mv``tick`;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 10);
    assert_eq!(fixture.sql("SELECT count() FROM `mv``target`")?, "1");
    assert_eq!(fixture.sql("SELECT count() FROM selected_target")?, "1");
    fixture.write("V11__drop_view.sql", "DROP TABLE `mv``tick`;")?;
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 1);
    assert_eq!(fixture.sql("EXISTS TABLE `mv``tick`")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_literal_insert_rejects_triggered_history_read_graph() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(fixture.migrator()?.up(&cancel))?, 3);
    fixture.sql("CREATE TABLE triggered_source (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql("CREATE TABLE triggered_destination (id UInt64) ENGINE = MergeTree ORDER BY id")?;
    fixture.sql(
        "CREATE VIEW history_join AS SELECT e.id AS id FROM events e INNER JOIN flyway_schema_history h ON h.installed_rank = e.id",
    )?;
    fixture.sql(
        "CREATE MATERIALIZED VIEW triggered_mv TO triggered_destination AS SELECT s.id AS id FROM triggered_source s INNER JOIN history_join h ON h.id = s.id",
    )?;
    fixture.write(
        "V4__trigger.sql",
        "INSERT INTO triggered_source VALUES (1);",
    )?;
    let error = runtime
        .block_on(fixture.migrator()?.up(&cancel))
        .expect_err("INSERT accepted a triggered view over reserved history");
    assert!(error.to_string().contains("catalog"), "{error}");
    assert_eq!(fixture.sql("SELECT count() FROM triggered_source")?, "0");
    assert_eq!(
        fixture.sql("SELECT count() FROM triggered_destination")?,
        "0"
    );
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_checksum_change_fails_validate() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    runtime.block_on(fixture.migrator()?.up(&cancel))?;
    fixture.write("V2__seed.sql", "INSERT INTO events VALUES (43);")?;
    let error = runtime
        .block_on(fixture.migrator()?.validate(&cancel))
        .err()
        .ok_or("accepted checksum drift")?;
    assert_eq!(error.exit_code(), 3, "{error}");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_started_migration_is_refused() -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    let migrator = fixture.migrator()?;
    runtime.block_on(migrator.up(&cancel))?;
    fixture.sql(FAIL_RANK_3)?;
    let error = runtime
        .block_on(migrator.up(&cancel))
        .expect_err("accepted failed history");
    assert_eq!(error.exit_code(), 4, "{error}");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    runtime.block_on(migrator.repair(Some("yes"), &cancel))?;
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "2"
    );
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 1);
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_repeat_safe_reuses_the_failed_rank() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V3__metadata.sql",
        "-- schemalane: repeat-safe\nALTER TABLE events MODIFY COMMENT 'event ids';",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    let migrator = fixture.migrator()?;
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    fixture.sql(FAIL_RANK_3)?;
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 1);
    assert_eq!(
        fixture.sql(
            "SELECT installed_rank FROM flyway_schema_history WHERE success ORDER BY installed_rank"
        )?,
        "1\n2\n3"
    );
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 0);
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_repeat_safe_rejects_custom_history_comment_before_writes() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V3__metadata.sql",
        "-- schemalane: repeat-safe\nALTER TABLE events MODIFY COMMENT 'event ids';",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    let migrator = fixture.migrator()?;
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 3);
    fixture.sql("ALTER TABLE flyway_schema_history MODIFY COMMENT 'custom'")?;
    fixture.write(
        "V4__repeat_safe.sql",
        "-- schemalane: repeat-safe\nINSERT INTO events VALUES (43);",
    )?;
    let migrator = fixture.migrator()?;
    runtime
        .block_on(migrator.up(&cancel))
        .expect_err("repeat-safe accepted a custom history comment");
    assert_eq!(
        fixture.sql("SELECT count() FROM flyway_schema_history")?,
        "3"
    );
    assert_eq!(
        fixture.sql(
            "SELECT comment FROM system.tables WHERE database = currentDatabase() \
             AND name = 'flyway_schema_history'"
        )?,
        "custom"
    );
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

#[test]
#[ignore = "requires Docker"]
fn clickhouse_repeat_safe_preflights_history_comment_grant() -> Result {
    let fixture = Fixture::new()?;
    fixture.write(
        "V3__metadata.sql",
        "-- schemalane: repeat-safe\nALTER TABLE events MODIFY COMMENT 'event ids';",
    )?;
    fixture.sql("CREATE USER replay IDENTIFIED WITH plaintext_password BY 'secret'")?;
    fixture.sql("GRANT CURRENT GRANTS ON *.* TO replay")?;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://replay:secret@localhost:{}/default",
        fixture.port
    ))?;
    let migrator = ClickHouseMigrator::new_with_root_certificates(
        target,
        &fixture.uuid,
        SchemalaneConfig::new().with_migrations_dir(fixture.files.path()),
        vec![CertificateDer::from(CA)],
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    fixture.sql("REVOKE ALTER TABLE ON default.flyway_schema_history FROM replay")?;
    fixture.sql(
        "GRANT ALTER SETTINGS, ALTER UPDATE(success, execution_time) \
         ON default.flyway_schema_history TO replay",
    )?;
    fixture.sql("REVOKE ALTER MODIFY COMMENT ON default.flyway_schema_history FROM replay")?;
    runtime
        .block_on(migrator.up(&cancel))
        .expect_err("repeat-safe replay accepted missing history COMMENT privilege");
    assert_eq!(fixture.sql("EXISTS TABLE flyway_schema_history")?, "0");
    assert_eq!(fixture.sql("EXISTS TABLE __schemalane_lock")?, "0");
    Ok(())
}

/// One migration set for the differential `up` / `fresh` test. `{db}` in a file or
/// revoke is replaced with the database the case runs in.
struct Differential {
    label: &'static str,
    /// Whether `up` accepts the files. `fresh` must then accept them too, and
    /// otherwise reject them before it touches the catalog.
    valid: bool,
    files: Vec<(&'static str, &'static str)>,
    /// Privileges the migrating user loses on this database (`INSERT ON {db}.dest`).
    revoke: Vec<&'static str>,
}

fn differential(
    label: &'static str,
    valid: bool,
    files: &[(&'static str, &'static str)],
) -> Differential {
    Differential {
        label,
        valid,
        files: files.to_vec(),
        revoke: Vec::new(),
    }
}

const MV_SOURCE: [(&str, &str); 3] = [
    (
        "V4__src.sql",
        "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id;",
    ),
    (
        "V5__dest.sql",
        "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
    ),
    (
        "V6__mv.sql",
        "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM src;",
    ),
];
/// A view whose query compares a column named like a table, `dim`, with `IS NOT DISTINCT
/// FROM`: that `FROM` does not start a table expression.
const MV_DISTINCT_FROM: [(&str, &str); 4] = [
    (
        "V4__src.sql",
        "CREATE TABLE src (id UInt64, dim UInt64) ENGINE = MergeTree ORDER BY id;",
    ),
    (
        "V5__dim.sql",
        "CREATE TABLE dim (id UInt64) ENGINE = MergeTree ORDER BY id;",
    ),
    (
        "V6__dest.sql",
        "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
    ),
    (
        "V7__mv.sql",
        "CREATE MATERIALIZED VIEW mv TO dest AS \
         SELECT id IS NOT DISTINCT FROM dim AS id FROM src;",
    ),
];

/// Tables `src`, `dim` and `dest`, and a materialized view into `dest` with the given query.
fn view_over(query: &'static str) -> Vec<(&'static str, &'static str)> {
    vec![
        (
            "V4__src.sql",
            "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id;",
        ),
        (
            "V5__dim.sql",
            "CREATE TABLE dim (id UInt64) ENGINE = MergeTree ORDER BY id;",
        ),
        (
            "V6__dest.sql",
            "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
        ),
        ("V7__mv.sql", query),
    ]
}

const TWO_TABLES: [(&str, &str); 2] = [
    (
        "V4__a.sql",
        "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;",
    ),
    (
        "V5__b.sql",
        "CREATE TABLE b (id UInt64) ENGINE = MergeTree ORDER BY id;",
    ),
];
const DICTIONARY_OVER_SRC: [(&str, &str); 2] = [
    (
        "V4__src.sql",
        "CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;",
    ),
    (
        "V5__d.sql",
        "CREATE DICTIONARY d (id UInt64, v UInt64) PRIMARY KEY id \
         SOURCE(CLICKHOUSE(DB '{db}' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
    ),
];

/// Tables `src` and `dest` with the same columns, then `steps` (versions 6 and 7), then a
/// materialized view from `src` into `dest` (version 20).
fn structured_destination(
    steps: &[(&'static str, &'static str)],
) -> Vec<(&'static str, &'static str)> {
    let mut files = vec![
        (
            "V4__src.sql",
            "CREATE TABLE src (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id;",
        ),
        (
            "V5__dest.sql",
            "CREATE TABLE dest (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id;",
        ),
    ];
    files.extend_from_slice(steps);
    files.push((
        "V20__mv.sql",
        "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id, d FROM src;",
    ));
    files
}

/// A table `t` filled from `events` under the given `WHERE` condition.
fn in_operand(condition: &'static str) -> Vec<(&'static str, &'static str)> {
    let sql: &'static str = Box::leak(
        format!("INSERT INTO t SELECT id FROM events WHERE {condition};").into_boxed_str(),
    );
    vec![
        (
            "V4__t.sql",
            "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;",
        ),
        ("V5__i.sql", sql),
    ]
}

fn with_last(
    prefix: &[(&'static str, &'static str)],
    last: &[(&'static str, &'static str)],
) -> Vec<(&'static str, &'static str)> {
    prefix.iter().chain(last).copied().collect()
}

/// A table `t` with the columns `a UInt8` and `d DateTime`, then one `ALTER TABLE t`.
fn altered_table(keys: &'static str, alter: &'static str) -> Vec<(&'static str, &'static str)> {
    let create: &'static str = Box::leak(
        format!("CREATE TABLE t (a UInt8, d DateTime) ENGINE = MergeTree {keys};").into_boxed_str(),
    );
    let alter: &'static str = Box::leak(format!("ALTER TABLE t {alter};").into_boxed_str());
    vec![("V4__t.sql", create), ("V5__a.sql", alter)]
}

/// Key clauses, storage settings and secondary structures. Each row was probed on the
/// pinned server; `up` and `fresh` must agree with it.
#[allow(clippy::too_many_lines)]
fn key_and_setting_cases() -> Vec<Differential> {
    let mut cases = vec![
        differential(
            "SimpleAggregateFunction in PARTITION BY",
            true,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a SimpleAggregateFunction(sum, UInt64), o UInt8) \
                 ENGINE = MergeTree ORDER BY o PARTITION BY a;",
            )],
        ),
        differential(
            "SimpleAggregateFunction nested in the ORDER BY key",
            true,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a Tuple(SimpleAggregateFunction(sum, UInt64), UInt8)) \
                 ENGINE = MergeTree ORDER BY a;",
            )],
        ),
        differential(
            "SimpleAggregateFunction as the bare ORDER BY key",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a SimpleAggregateFunction(sum, UInt64)) \
                 ENGINE = MergeTree ORDER BY a;",
            )],
        ),
        differential(
            "empty PRIMARY KEY beside an ORDER BY",
            true,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY a PRIMARY KEY tuple();",
            )],
        ),
        differential(
            "empty PRIMARY KEY alone",
            true,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt8) ENGINE = MergeTree PRIMARY KEY tuple();",
            )],
        ),
        differential(
            "SAMPLE BY with an empty PRIMARY KEY",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY a PRIMARY KEY tuple() \
                 SAMPLE BY a;",
            )],
        ),
    ];
    for (label, valid, keys, alter) in [
        (
            "MODIFY SETTING of a boolean setting",
            true,
            "ORDER BY a",
            "MODIFY SETTING fsync_after_insert = 1",
        ),
        (
            "MODIFY SETTING of a boolean setting beyond 1",
            false,
            "ORDER BY a",
            "MODIFY SETTING fsync_after_insert = 5",
        ),
        (
            "MODIFY SETTING of index_granularity",
            false,
            "ORDER BY a",
            "MODIFY SETTING index_granularity = 4096",
        ),
        (
            "RESET SETTING of a modifiable setting",
            true,
            "ORDER BY a",
            "RESET SETTING fsync_after_insert",
        ),
        (
            "RESET SETTING of index_granularity",
            false,
            "ORDER BY a",
            "RESET SETTING index_granularity",
        ),
        (
            "MODIFY SETTING of the mutation pool limit above the server's",
            false,
            "ORDER BY a",
            "MODIFY SETTING number_of_free_entries_in_pool_to_execute_mutation = 100",
        ),
        (
            "column TTL on the ORDER BY key",
            false,
            "ORDER BY a",
            "MODIFY COLUMN a UInt8 TTL d + INTERVAL 1 DAY",
        ),
        (
            "column TTL on the PARTITION BY key",
            false,
            "ORDER BY a PARTITION BY d",
            "MODIFY COLUMN d DateTime TTL d + INTERVAL 1 DAY",
        ),
        (
            "column TTL on a column outside the keys",
            true,
            "ORDER BY a",
            "MODIFY COLUMN d DateTime TTL d + INTERVAL 1 DAY",
        ),
        (
            "RENAME of a key column",
            false,
            "ORDER BY a",
            "RENAME COLUMN a TO b",
        ),
        ("DROP of a key column", false, "ORDER BY a", "DROP COLUMN a"),
        (
            "RENAME of a partition key column",
            false,
            "ORDER BY a PARTITION BY d",
            "RENAME COLUMN d TO e",
        ),
        (
            "RENAME of a column outside the keys",
            true,
            "ORDER BY a",
            "RENAME COLUMN d TO e",
        ),
        (
            "DROP of an INDEX that does not exist",
            false,
            "ORDER BY a",
            "DROP INDEX i",
        ),
        (
            "DROP INDEX IF EXISTS of a missing index",
            true,
            "ORDER BY a",
            "DROP INDEX IF EXISTS i",
        ),
        (
            "DROP of a PROJECTION that does not exist",
            false,
            "ORDER BY a",
            "DROP PROJECTION p",
        ),
        (
            "DROP PROJECTION IF EXISTS of a missing projection",
            true,
            "ORDER BY a",
            "DROP PROJECTION IF EXISTS p",
        ),
        (
            "REMOVE TTL of a table without one",
            false,
            "ORDER BY a",
            "REMOVE TTL",
        ),
    ] {
        cases.push(differential(label, valid, &altered_table(keys, alter)));
    }
    let table = (
        "V4__t.sql",
        "CREATE TABLE t (a UInt8, d DateTime) ENGINE = MergeTree ORDER BY a;",
    );
    let index = (
        "V5__i.sql",
        "ALTER TABLE t ADD INDEX i a TYPE minmax GRANULARITY 1;",
    );
    let projection = (
        "V5__p.sql",
        "ALTER TABLE t ADD PROJECTION p (SELECT a ORDER BY a);",
    );
    for (label, valid, files) in [
        (
            "a duplicate ADD INDEX",
            false,
            vec![
                table,
                index,
                (
                    "V6__j.sql",
                    "ALTER TABLE t ADD INDEX i a TYPE minmax GRANULARITY 1;",
                ),
            ],
        ),
        (
            "a duplicate ADD INDEX IF NOT EXISTS",
            true,
            vec![
                table,
                index,
                (
                    "V6__j.sql",
                    "ALTER TABLE t ADD INDEX IF NOT EXISTS i a TYPE minmax GRANULARITY 1;",
                ),
            ],
        ),
        (
            "DROP INDEX twice",
            false,
            vec![
                table,
                index,
                ("V6__j.sql", "ALTER TABLE t DROP INDEX i;"),
                ("V7__k.sql", "ALTER TABLE t DROP INDEX i;"),
            ],
        ),
        (
            "DROP INDEX of an existing index",
            true,
            vec![table, index, ("V6__j.sql", "ALTER TABLE t DROP INDEX i;")],
        ),
        (
            "a duplicate ADD PROJECTION",
            false,
            vec![
                table,
                projection,
                (
                    "V6__q.sql",
                    "ALTER TABLE t ADD PROJECTION p (SELECT a ORDER BY a);",
                ),
            ],
        ),
        (
            "a duplicate ADD PROJECTION IF NOT EXISTS",
            true,
            vec![
                table,
                projection,
                (
                    "V6__q.sql",
                    "ALTER TABLE t ADD PROJECTION IF NOT EXISTS p (SELECT a ORDER BY a);",
                ),
            ],
        ),
        (
            "DROP PROJECTION of an existing projection",
            true,
            vec![
                table,
                projection,
                ("V6__q.sql", "ALTER TABLE t DROP PROJECTION p;"),
            ],
        ),
        (
            "DROP PROJECTION of the name of an index",
            false,
            vec![
                table,
                index,
                ("V6__q.sql", "ALTER TABLE t DROP PROJECTION i;"),
            ],
        ),
        (
            "REMOVE TTL after MODIFY TTL",
            true,
            vec![
                table,
                ("V5__t.sql", "ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY;"),
                ("V6__r.sql", "ALTER TABLE t REMOVE TTL;"),
            ],
        ),
        (
            "REMOVE TTL twice",
            false,
            vec![
                table,
                ("V5__t.sql", "ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY;"),
                ("V6__r.sql", "ALTER TABLE t REMOVE TTL;"),
                ("V7__s.sql", "ALTER TABLE t REMOVE TTL;"),
            ],
        ),
    ] {
        cases.push(differential(label, valid, &files));
    }
    cases
}

/// A table from `create`, then one `ALTER` file per statement of `alters`.
fn altered_from(
    create: &'static str,
    alters: &[&'static str],
) -> Vec<(&'static str, &'static str)> {
    let mut files = vec![("V4__t.sql", create)];
    for (index, alter) in alters.iter().enumerate() {
        let name: &'static str =
            Box::leak(format!("V{}__a{index}.sql", 5 + index).into_boxed_str());
        files.push((name, alter));
    }
    files
}

/// Setting names, the mutation pool limit, key types, the columns a structure reads, empty
/// keys and the default engine. Each row was probed on the pinned server. `pool_limit` is the
/// limit the server enforces on `number_of_free_entries_in_pool_to_execute_mutation`, which
/// it reports as the `BackgroundMergesAndMutationsPoolSize` metric.
#[allow(clippy::too_many_lines)]
fn layout_and_limit_cases(pool_limit: u64) -> Vec<Differential> {
    let pool = "number_of_free_entries_in_pool_to_execute_mutation";
    let leak = |sql: String| -> &'static str { Box::leak(sql.into_boxed_str()) };
    let plain = "CREATE TABLE t (a UInt8, b UInt8, d DateTime) ENGINE = MergeTree ORDER BY a;";
    let index = "ALTER TABLE t ADD INDEX i b TYPE minmax GRANULARITY 1;";
    let projection = "ALTER TABLE t ADD PROJECTION p (SELECT b ORDER BY b);";
    let ttl_column = "CREATE TABLE t (a UInt8, d DateTime, v UInt8 TTL d + INTERVAL 1 DAY) \
                      ENGINE = MergeTree ORDER BY a;";
    let mut cases = Vec::new();
    for (label, valid, create) in [
        (
            "CREATE SETTINGS with a name in capitals",
            false,
            "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY a SETTINGS INDEX_GRANULARITY = 4096;",
        ),
        (
            "CREATE SETTINGS with the default engine",
            true,
            "CREATE TABLE t (a UInt8) ORDER BY a SETTINGS index_granularity = 4096;",
        ),
        (
            "CREATE SETTINGS mutation pool entries within the limit",
            true,
            leak(format!(
                "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY a SETTINGS {pool} = {pool_limit};"
            )),
        ),
        (
            "CREATE SETTINGS mutation pool entries above the limit",
            false,
            leak(format!(
                "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY a SETTINGS {pool} = {};",
                pool_limit + 1
            )),
        ),
        (
            "empty PRIMARY KEY written ()",
            true,
            "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY a PRIMARY KEY ();",
        ),
        (
            "empty PRIMARY KEY written (tuple())",
            true,
            "CREATE TABLE t (a UInt8) ENGINE = MergeTree PRIMARY KEY (tuple());",
        ),
        (
            "empty ORDER BY written ()",
            true,
            "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY ();",
        ),
        (
            "empty ORDER BY written (tuple())",
            true,
            "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY (tuple());",
        ),
        (
            "empty PRIMARY KEY written () alone",
            true,
            "CREATE TABLE t (a UInt8) ENGINE = MergeTree PRIMARY KEY ();",
        ),
        (
            "empty PRIMARY KEY (tuple()) beside ORDER BY (tuple())",
            true,
            "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY (tuple()) PRIMARY KEY (tuple());",
        ),
        (
            "a column named tuple as the PRIMARY KEY",
            true,
            "CREATE TABLE t (tuple UInt64) ENGINE = MergeTree PRIMARY KEY tuple;",
        ),
    ] {
        cases.push(differential(label, valid, &altered_from(create, &[])));
    }
    for (label, valid, alter) in [
        (
            "MODIFY SETTING with a name in capitals",
            false,
            "ALTER TABLE t MODIFY SETTING FSYNC_AFTER_INSERT = 1;",
        ),
        (
            "MODIFY SETTING mutation pool entries within the limit",
            true,
            leak(format!("ALTER TABLE t MODIFY SETTING {pool} = 1;")),
        ),
        (
            "MODIFY SETTING mutation pool entries at the limit",
            true,
            leak(format!(
                "ALTER TABLE t MODIFY SETTING {pool} = {pool_limit};"
            )),
        ),
        (
            "MODIFY SETTING mutation pool entries above the limit",
            false,
            leak(format!(
                "ALTER TABLE t MODIFY SETTING {pool} = {};",
                pool_limit + 1
            )),
        ),
        (
            "RESET SETTING of mutation pool entries",
            true,
            leak(format!("ALTER TABLE t RESET SETTING {pool};")),
        ),
        (
            "MODIFY COLUMN of a key column to a wider type",
            false,
            "ALTER TABLE t MODIFY COLUMN a UInt16;",
        ),
        (
            "MODIFY COLUMN of a key column to Bool",
            true,
            "ALTER TABLE t MODIFY COLUMN a Bool;",
        ),
        (
            "MODIFY COLUMN of a key column to a nullable type",
            false,
            "ALTER TABLE t MODIFY COLUMN a Nullable(UInt8);",
        ),
        (
            "MODIFY COLUMN of a column outside the keys to a wider type",
            true,
            "ALTER TABLE t MODIFY COLUMN b UInt16;",
        ),
        (
            "DROP COLUMN of a column a TTL does not read",
            true,
            "ALTER TABLE t DROP COLUMN b;",
        ),
    ] {
        cases.push(differential(label, valid, &altered_from(plain, &[alter])));
    }
    for (label, valid, create, alter) in [
        (
            "MODIFY COLUMN of a DateTime key column to UInt32",
            true,
            "CREATE TABLE t (a DateTime, b UInt8) ENGINE = MergeTree ORDER BY a;",
            "ALTER TABLE t MODIFY COLUMN a UInt32;",
        ),
        (
            "MODIFY COLUMN of a UInt32 key column to DateTime",
            true,
            "CREATE TABLE t (a UInt32, b UInt8) ENGINE = MergeTree ORDER BY a;",
            "ALTER TABLE t MODIFY COLUMN a DateTime;",
        ),
        (
            "MODIFY COLUMN of a Date key column to UInt16",
            true,
            "CREATE TABLE t (a Date, b UInt8) ENGINE = MergeTree ORDER BY a;",
            "ALTER TABLE t MODIFY COLUMN a UInt16;",
        ),
        (
            "MODIFY COLUMN of a UInt16 key column to Date",
            true,
            "CREATE TABLE t (a UInt16, b UInt8) ENGINE = MergeTree ORDER BY a;",
            "ALTER TABLE t MODIFY COLUMN a Date;",
        ),
        (
            "MODIFY COLUMN of a UInt16 partition key column to Date",
            true,
            "CREATE TABLE t (a UInt16, b UInt8) ENGINE = MergeTree PARTITION BY a ORDER BY b;",
            "ALTER TABLE t MODIFY COLUMN a Date;",
        ),
        (
            "MODIFY COLUMN of a DateTime partition key column to UInt32",
            true,
            "CREATE TABLE t (a DateTime, b UInt8) ENGINE = MergeTree PARTITION BY a ORDER BY b;",
            "ALTER TABLE t MODIFY COLUMN a UInt32;",
        ),
        (
            "MODIFY COLUMN of an IPv4 key column to UInt32",
            false,
            "CREATE TABLE t (a IPv4, b UInt8) ENGINE = MergeTree ORDER BY a;",
            "ALTER TABLE t MODIFY COLUMN a UInt32;",
        ),
        (
            "MODIFY COLUMN of a UInt16 key column to Date32",
            false,
            "CREATE TABLE t (a UInt16, b UInt8) ENGINE = MergeTree ORDER BY a;",
            "ALTER TABLE t MODIFY COLUMN a Date32;",
        ),
        (
            "MODIFY COLUMN of a Date32 key column to Int32",
            false,
            "CREATE TABLE t (a Date32, b UInt8) ENGINE = MergeTree ORDER BY a;",
            "ALTER TABLE t MODIFY COLUMN a Int32;",
        ),
    ] {
        cases.push(differential(label, valid, &altered_from(create, &[alter])));
    }
    for (label, valid, alters) in [
        (
            "DROP COLUMN read by an index",
            false,
            vec![index, "ALTER TABLE t DROP COLUMN b;"],
        ),
        (
            "RENAME COLUMN read by an index",
            true,
            vec![index, "ALTER TABLE t RENAME COLUMN b TO c;"],
        ),
        (
            "DROP COLUMN under its old name after an index followed a rename",
            false,
            vec![
                index,
                "ALTER TABLE t RENAME COLUMN b TO c;",
                "ALTER TABLE t DROP COLUMN c;",
            ],
        ),
        (
            "DROP COLUMN once its index was dropped",
            true,
            vec![
                index,
                "ALTER TABLE t DROP INDEX i;",
                "ALTER TABLE t DROP COLUMN b;",
            ],
        ),
        (
            "DROP COLUMN read by a projection",
            false,
            vec![projection, "ALTER TABLE t DROP COLUMN b;"],
        ),
        (
            "RENAME COLUMN read by a projection",
            false,
            vec![projection, "ALTER TABLE t RENAME COLUMN b TO c;"],
        ),
        (
            "DROP COLUMN once its projection was dropped",
            true,
            vec![
                projection,
                "ALTER TABLE t DROP PROJECTION p;",
                "ALTER TABLE t DROP COLUMN b;",
            ],
        ),
        (
            "DROP COLUMN read by the table TTL",
            false,
            vec![
                "ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY;",
                "ALTER TABLE t DROP COLUMN d;",
            ],
        ),
        (
            "DROP COLUMN once the table TTL was removed",
            true,
            vec![
                "ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY;",
                "ALTER TABLE t REMOVE TTL;",
                "ALTER TABLE t DROP COLUMN d;",
            ],
        ),
        (
            "DROP COLUMN read by a TTL added to another column",
            false,
            vec![
                "ALTER TABLE t ADD COLUMN w UInt8 TTL d + INTERVAL 1 DAY;",
                "ALTER TABLE t DROP COLUMN d;",
            ],
        ),
        (
            "DROP COLUMN once the TTL of another column read another",
            true,
            vec![
                "ALTER TABLE t ADD COLUMN w UInt8 TTL d + INTERVAL 1 DAY;",
                "ALTER TABLE t ADD COLUMN e DateTime;",
                "ALTER TABLE t MODIFY COLUMN w UInt8 TTL e + INTERVAL 1 DAY;",
                "ALTER TABLE t DROP COLUMN d;",
            ],
        ),
    ] {
        cases.push(differential(label, valid, &altered_from(plain, &alters)));
    }
    for (label, valid, alter) in [
        (
            "DROP COLUMN read by a column TTL of the CREATE",
            false,
            "ALTER TABLE t DROP COLUMN d;",
        ),
        (
            "DROP COLUMN that carries a column TTL of the CREATE",
            true,
            "ALTER TABLE t DROP COLUMN v;",
        ),
        (
            "MODIFY COLUMN keeps the TTL another column reads",
            false,
            "ALTER TABLE t MODIFY COLUMN v UInt8 COMMENT 'x';",
        ),
    ] {
        let files = if label.starts_with("MODIFY") {
            altered_from(ttl_column, &[alter, "ALTER TABLE t DROP COLUMN d;"])
        } else {
            altered_from(ttl_column, &[alter])
        };
        cases.push(differential(label, valid, &files));
    }
    cases.push(differential(
        "MODIFY COLUMN of an Enum key column to its integer",
        true,
        &altered_from(
            "CREATE TABLE t (a Enum8('x' = 1)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 8192;",
            &["ALTER TABLE t MODIFY COLUMN a Int8;"],
        ),
    ));
    cases.push(differential(
        "MODIFY COLUMN of an Enum key column to another integer",
        false,
        &altered_from(
            "CREATE TABLE t (a Enum8('x' = 1)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 8192;",
            &["ALTER TABLE t MODIFY COLUMN a UInt8;"],
        ),
    ));
    cases.push(differential(
        "MODIFY COLUMN of a LowCardinality key column to its nested type",
        true,
        &altered_from(
            "CREATE TABLE t (a LowCardinality(String)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 8192;",
            &["ALTER TABLE t MODIFY COLUMN a String;"],
        ),
    ));
    cases.push(differential(
        "an infix IN over a tuple of aliases",
        true,
        &[
            (
                "V4__dest.sql",
                "CREATE TABLE dest (v UInt8) ENGINE = MergeTree ORDER BY v;",
            ),
            (
                "V5__i.sql",
                "INSERT INTO dest WITH 1 AS a, 2 AS b SELECT 1 IN (a, b) AS v;",
            ),
        ],
    ));
    // The limit is read from `system.metrics`; a user who cannot read it gets no nonzero value.
    cases.push(Differential {
        label: "CREATE SETTINGS mutation pool entries for a user who cannot read the limit",
        valid: false,
        files: vec![(
            "V4__t.sql",
            leak(format!(
                "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY a SETTINGS {pool} = 1;"
            )),
        )],
        revoke: vec!["SELECT ON system.metrics"],
    });
    cases
}

/// What a write reads through the views it triggers, and what a view's query reads.
fn view_read_cases() -> Vec<Differential> {
    let joined = "CREATE MATERIALIZED VIEW mv TO dest AS SELECT src.id AS id FROM src \
                  JOIN dim ON src.id = dim.id;";
    vec![
        differential(
            "INSERT into a view source whose joined table was dropped",
            false,
            &with_last(
                &view_over(joined),
                &[
                    ("V8__drop.sql", "DROP TABLE dim;"),
                    ("V9__w.sql", "INSERT INTO src VALUES (1);"),
                ],
            ),
        ),
        differential(
            "INSERT into a view source whose joined table is intact",
            true,
            &with_last(
                &view_over(joined),
                &[("V8__w.sql", "INSERT INTO src VALUES (1);")],
            ),
        ),
        differential(
            "ALTER of the source of a view over a WITH name with a column list",
            false,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS \
                     WITH c(x) AS (SELECT id FROM src) SELECT id AS x FROM c;",
                ),
                &[("V8__x.sql", "ALTER TABLE src ADD COLUMN y UInt64;")],
            ),
        ),
        differential(
            "ALTER of the source of a view over a WITH RECURSIVE CTE",
            false,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS \
                     WITH RECURSIVE c AS (SELECT id FROM src UNION ALL SELECT id FROM c) \
                     SELECT id FROM c;",
                ),
                &[("V8__x.sql", "ALTER TABLE src ADD COLUMN y UInt64;")],
            ),
        ),
        differential(
            "ALTER of a joined table when a view uses WITH RECURSIVE",
            true,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS \
                     WITH RECURSIVE c AS (SELECT id FROM src UNION ALL SELECT id FROM c) \
                     SELECT c.id AS id FROM c JOIN dim ON c.id = dim.id;",
                ),
                &[("V8__x.sql", "ALTER TABLE dim ADD COLUMN y UInt64;")],
            ),
        ),
    ]
}

#[allow(clippy::too_many_lines)]
fn differential_cases(pool_limit: u64) -> Vec<Differential> {
    let mut cases = vec![
        // Writes to the source of a materialized view.
        differential(
            "ALTER of a materialized view source",
            false,
            &with_last(
                &MV_SOURCE,
                &[("V7__x.sql", "ALTER TABLE src ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "TRUNCATE of a materialized view source",
            false,
            &with_last(&MV_SOURCE, &[("V7__x.sql", "TRUNCATE TABLE src;")]),
        ),
        differential(
            "COMMENT on a materialized view source",
            false,
            &with_last(
                &MV_SOURCE,
                &[("V7__x.sql", "ALTER TABLE src MODIFY COMMENT 'x';")],
            ),
        ),
        differential(
            "DROP of a materialized view source",
            false,
            &with_last(&MV_SOURCE, &[("V7__x.sql", "DROP TABLE src;")]),
        ),
        differential(
            "RENAME of a materialized view source",
            false,
            &with_last(&MV_SOURCE, &[("V7__x.sql", "RENAME TABLE src TO src2;")]),
        ),
        differential(
            "INSERT into a materialized view source",
            true,
            &with_last(&MV_SOURCE, &[("V7__x.sql", "INSERT INTO src VALUES (1);")]),
        ),
        differential(
            "ALTER of a materialized view target",
            true,
            &with_last(
                &MV_SOURCE,
                &[("V7__x.sql", "ALTER TABLE dest ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "ALTER of a source after its materialized view is dropped",
            true,
            &with_last(
                &MV_SOURCE,
                &[
                    ("V7__x.sql", "DROP VIEW mv;"),
                    ("V8__y.sql", "ALTER TABLE src ADD COLUMN x UInt64;"),
                ],
            ),
        ),
        differential(
            "ALTER of the joined side of a materialized view query",
            true,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS SELECT s.id AS id FROM src AS s JOIN dim ON s.id = dim.id;",
                ),
                &[("V8__x.sql", "ALTER TABLE dim ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "ALTER of the first side of a materialized view join",
            false,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS SELECT s.id AS id FROM src AS s JOIN dim ON s.id = dim.id;",
                ),
                &[("V8__x.sql", "ALTER TABLE src ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "ALTER of a table read by a materialized view subquery",
            false,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM (SELECT id FROM src) WHERE id IN (SELECT id FROM dim);",
                ),
                &[("V8__x.sql", "ALTER TABLE src ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "ALTER of a table a materialized view reads only in a union branch",
            true,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM src UNION ALL SELECT id FROM dim;",
                ),
                &[("V8__x.sql", "ALTER TABLE dim ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "ALTER of the first table of a materialized view union",
            false,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM src UNION ALL SELECT id FROM dim;",
                ),
                &[("V8__x.sql", "ALTER TABLE src ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "ALTER of a table a materialized view reads through a WITH clause",
            false,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS WITH x AS (SELECT id FROM src) SELECT id FROM x;",
                ),
                &[("V8__x.sql", "ALTER TABLE src ADD COLUMN x UInt64;")],
            ),
        ),
        // Moves.
        differential(
            "guarded RENAME of an absent source, then a recreated destination",
            false,
            &[
                (
                    "V4__kept.sql",
                    "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                ("V5__r.sql", "RENAME TABLE IF EXISTS missing TO kept;"),
                (
                    "V6__again.sql",
                    "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
            ],
        ),
        differential(
            "guarded RENAME of an absent source, then a new destination",
            true,
            &[
                ("V4__r.sql", "RENAME TABLE IF EXISTS missing TO other;"),
                (
                    "V5__other.sql",
                    "CREATE TABLE other (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
            ],
        ),
        differential(
            "EXCHANGE of two tables, then a write to each",
            true,
            &with_last(
                &TWO_TABLES,
                &[
                    ("V6__x.sql", "EXCHANGE TABLES a AND b;"),
                    ("V7__i.sql", "INSERT INTO a VALUES (1);"),
                    ("V8__j.sql", "INSERT INTO b VALUES (2);"),
                ],
            ),
        ),
        differential(
            "RENAME chain through a free name",
            true,
            &with_last(
                &TWO_TABLES,
                &[("V6__x.sql", "RENAME TABLE a TO tmp, b TO a, tmp TO b;")],
            ),
        ),
        differential(
            "RENAME onto an occupied name",
            false,
            &with_last(&TWO_TABLES, &[("V6__x.sql", "RENAME TABLE a TO b;")]),
        ),
        // Read roles.
        differential(
            "joinGet on a MergeTree table",
            false,
            &[
                (
                    "V4__j.sql",
                    "CREATE TABLE j (id UInt64, value UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V5__d.sql",
                    "CREATE TABLE dest (v UInt64) ENGINE = MergeTree ORDER BY v;",
                ),
                (
                    "V6__i.sql",
                    "INSERT INTO dest SELECT joinGet('j', 'value', toUInt64(1));",
                ),
            ],
        ),
        differential(
            "a dictionary as a direct FROM source",
            false,
            &with_last(
                &DICTIONARY_OVER_SRC,
                &[
                    (
                        "V6__dest.sql",
                        "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
                    ),
                    ("V7__i.sql", "INSERT INTO dest SELECT id FROM d;"),
                ],
            ),
        ),
        differential(
            "dictGet over a dictionary",
            true,
            &with_last(
                &DICTIONARY_OVER_SRC,
                &[
                    (
                        "V6__dest.sql",
                        "CREATE TABLE dest (v UInt64) ENGINE = MergeTree ORDER BY v;",
                    ),
                    (
                        "V7__i.sql",
                        "INSERT INTO dest SELECT dictGet('{db}.d', 'v', toUInt64(1));",
                    ),
                ],
            ),
        ),
        differential(
            "a dictionary over a table whose name contains a dot",
            true,
            &[
                (
                    "V4__s.sql",
                    "CREATE TABLE `source.v1` (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V5__d.sql",
                    "CREATE DICTIONARY d (id UInt64, v UInt64) PRIMARY KEY id \
                     SOURCE(CLICKHOUSE(DB '{db}' TABLE 'source.v1')) \
                     LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
                ),
            ],
        ),
        differential(
            "INSERT SELECT with a recursive CTE",
            true,
            &[
                (
                    "V4__d.sql",
                    "CREATE TABLE dest (n UInt64) ENGINE = MergeTree ORDER BY n;",
                ),
                (
                    "V5__i.sql",
                    "INSERT INTO dest WITH RECURSIVE c AS (SELECT 1 AS n UNION ALL \
                     SELECT n + 1 FROM c WHERE n < 3) SELECT n FROM c;",
                ),
            ],
        ),
        differential(
            "INSERT column list on a table named like a table function",
            true,
            &[
                (
                    "V4__n.sql",
                    "CREATE TABLE numbers (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                ("V5__i.sql", "INSERT INTO numbers (id) SELECT 1;"),
            ],
        ),
        // Layouts of generically created tables.
        differential(
            "generic CREATE, then an overflowing literal",
            false,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt8) ENGINE = MergeTree ORDER BY id \
                     SETTINGS index_granularity = 8192;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (256);"),
            ],
        ),
        differential(
            "generic CREATE, then a fitting literal",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt8) ENGINE = MergeTree ORDER BY id \
                     SETTINGS index_granularity = 8192;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (255);"),
            ],
        ),
        differential(
            "generic CREATE with CODEC(LZ4)",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (id UInt64 CODEC(LZ4)) ENGINE = ReplacingMergeTree ORDER BY id;",
            )],
        ),
        differential(
            "generic CREATE with CODEC(ZSTD(3)) and a column COMMENT",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt64 CODEC(ZSTD(3)) COMMENT 'key', v String) \
                     ENGINE = ReplacingMergeTree ORDER BY id;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (1, 'x');"),
            ],
        ),
        differential(
            "generic CREATE with lower case keywords",
            true,
            &[
                (
                    "V4__t.sql",
                    "create table t (id UInt64 codec(ZSTD(3)) comment 'k') ENGINE = MergeTree \
                     order by id settings index_granularity = 8192;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (1);"),
            ],
        ),
        differential(
            "generic CREATE with a lower case codec name",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (id UInt64 CODEC(zstd(3))) ENGINE = MergeTree ORDER BY id;",
            )],
        ),
        differential(
            "generic CREATE ordered by an upper case tuple()",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY TUPLE() \
                 SETTINGS index_granularity = 8192;",
            )],
        ),
        differential(
            "generic CREATE without an ENGINE or an ORDER BY",
            true,
            &[
                ("V4__t.sql", "CREATE TABLE t (id UInt8) COMMENT 'ids';"),
                ("V5__i.sql", "INSERT INTO t VALUES (255);"),
                ("V6__c.sql", "ALTER TABLE t MODIFY COMMENT 'more ids';"),
            ],
        ),
        differential(
            "generic CREATE keyed by a PRIMARY KEY alone",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt8) ENGINE = MergeTree PARTITION BY id PRIMARY KEY id;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (255);"),
            ],
        ),
        differential(
            "guarded CREATE matching a generic CREATE",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id \
                     SETTINGS index_granularity = 8192;",
                ),
                (
                    "V5__g.sql",
                    "CREATE TABLE IF NOT EXISTS t (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
            ],
        ),
        differential(
            "guarded CREATE that differs from a generic CREATE",
            false,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id \
                     SETTINGS index_granularity = 8192;",
                ),
                (
                    "V5__g.sql",
                    "CREATE TABLE IF NOT EXISTS t (id UInt32) ENGINE = MergeTree ORDER BY id;",
                ),
            ],
        ),
        differential(
            "INSERT into a Memory table",
            false,
            &[
                ("V4__m.sql", "CREATE TABLE m (id UInt64) ENGINE = Memory;"),
                ("V5__i.sql", "INSERT INTO m VALUES (1);"),
            ],
        ),
        // The server writes the key clauses in its own order and fills in the engine.
        differential(
            "generic CREATE with ORDER BY before PARTITION BY",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt8) ENGINE = MergeTree ORDER BY id PARTITION BY id;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (255);"),
            ],
        ),
        differential(
            "generic CREATE with PRIMARY KEY before PARTITION BY and ORDER BY",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt8) ENGINE = MergeTree \
                     PRIMARY KEY id PARTITION BY id ORDER BY id;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (255);"),
            ],
        ),
        differential(
            "generic CREATE with SAMPLE BY first and settings last",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt8) ENGINE = MergeTree() SAMPLE BY id ORDER BY id \
                     SETTINGS index_granularity = 4096;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (255);"),
            ],
        ),
        differential(
            "generic CREATE with SETTINGS before ORDER BY",
            false,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt8) ENGINE = MergeTree \
                     SETTINGS index_granularity = 4096 ORDER BY id;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (255);"),
            ],
        ),
        differential(
            "generic CREATE with a COMMENT before ORDER BY",
            false,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt8) ENGINE = MergeTree COMMENT 'ids' ORDER BY id;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (255);"),
            ],
        ),
        // The server's key rules, each probed on 26.8.58.3.
        differential(
            "generic CREATE with SAMPLE BY a column outside the primary key",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SAMPLE BY b;",
            )],
        ),
        differential(
            "generic CREATE with SAMPLE BY with an empty ORDER BY",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY tuple() SAMPLE BY a;",
            )],
        ),
        differential(
            "generic CREATE with SAMPLE BY a signed column",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a Int64) ENGINE = MergeTree ORDER BY a SAMPLE BY a;",
            )],
        ),
        differential(
            "generic CREATE with SAMPLE BY a string column",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a String) ENGINE = MergeTree ORDER BY a SAMPLE BY a;",
            )],
        ),
        differential(
            "generic CREATE with SAMPLE BY the primary key column",
            true,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree PRIMARY KEY a ORDER BY a SAMPLE BY a;",
            )],
        ),
        differential(
            "generic CREATE with PRIMARY KEY other than the ORDER BY column",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a PRIMARY KEY b;",
            )],
        ),
        differential(
            "generic CREATE with PRIMARY KEY with an empty ORDER BY",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY tuple() PRIMARY KEY a;",
            )],
        ),
        differential(
            "generic CREATE with Nullable ORDER BY column",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a Nullable(UInt64)) ENGINE = MergeTree ORDER BY a;",
            )],
        ),
        differential(
            "generic CREATE with Nullable PARTITION BY column",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64, b Nullable(UInt64)) ENGINE = MergeTree ORDER BY a PARTITION BY b;",
            )],
        ),
        differential(
            "generic CREATE with Nullable column outside the keys",
            true,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64, b Nullable(UInt64)) ENGINE = MergeTree ORDER BY a;",
            )],
        ),
        differential(
            "generic CREATE with aggregate state ORDER BY column",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a AggregateFunction(sum, UInt64)) ENGINE = MergeTree ORDER BY a;",
            )],
        ),
        differential(
            "generic CREATE with aggregate state outside the keys",
            true,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64, b SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY a;",
            )],
        ),
        differential(
            "generic CREATE with floating point PARTITION BY column",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a Float64) ENGINE = MergeTree ORDER BY tuple() PARTITION BY a;",
            )],
        ),
        differential(
            "generic CREATE with floating point ORDER BY column",
            true,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a Float64) ENGINE = MergeTree ORDER BY a;",
            )],
        ),
        differential(
            "generic CREATE with column TTL on an ORDER BY column",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64, d DateTime TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY d;",
            )],
        ),
        differential(
            "generic CREATE with column TTL outside the keys",
            true,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64, d DateTime TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY a;",
            )],
        ),
        differential(
            "generic CREATE with index_granularity of zero",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 0;",
            )],
        ),
        differential(
            "generic CREATE with boolean setting set to 2",
            false,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS fsync_after_insert = 2;",
            )],
        ),
        differential(
            "generic CREATE with boolean settings set to 0 and 1",
            true,
            &[(
                "V4__t.sql",
                "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS fsync_after_insert = 1, fsync_part_directory = 0;",
            )],
        ),
        // IS [NOT] DISTINCT FROM compares values; its FROM reads no table.
        differential(
            "INSERT SELECT comparing with IS NOT DISTINCT FROM",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt64, other UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V5__i.sql",
                    "INSERT INTO t SELECT id, id FROM events WHERE id IS NOT DISTINCT FROM id;",
                ),
            ],
        ),
        differential(
            "a materialized view comparing with IS DISTINCT FROM",
            true,
            &[
                (
                    "V4__src.sql",
                    "CREATE TABLE src (id UInt64, other UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V5__dest.sql",
                    "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V6__mv.sql",
                    "CREATE MATERIALIZED VIEW mv TO dest AS \
                     SELECT id IS DISTINCT FROM other AS id FROM src;",
                ),
                ("V7__i.sql", "INSERT INTO src VALUES (1, 2);"),
            ],
        ),
        // The server reports type aliases by their canonical names.
        differential(
            "INSERT into columns declared with type aliases",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (a INT, b TEXT, c BIGINT, d DOUBLE, e DATETIME, f int, \
                     g Nullable(INT), h VARCHAR(10), i INT UNSIGNED, j BOOLEAN) \
                     ENGINE = MergeTree ORDER BY a;",
                ),
                (
                    "V5__i.sql",
                    "INSERT INTO t (a, b, c, f, g, h, i, j) \
                     VALUES (2147483647, 'x', 2, 3, NULL, 'y', 4294967295, true);",
                ),
            ],
        ),
        differential(
            "INSERT overflowing a column declared with a type alias",
            false,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (a INT) ENGINE = MergeTree ORDER BY a;",
                ),
                ("V5__i.sql", "INSERT INTO t VALUES (2147483648);"),
            ],
        ),
        differential(
            "guarded CREATE spelling the types its aliases stand for",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (a INT, d DATETIME, e DEC(5), s VARCHAR(10), \
                     m Map(TEXT, INT), k ENUM('x', 'y')) ENGINE = MergeTree ORDER BY a;",
                ),
                (
                    "V5__g.sql",
                    "CREATE TABLE IF NOT EXISTS t (a Int32, d DateTime, e Decimal(5, 0), \
                     s String, m Map(String, Int32), k Enum8('x' = 1, 'y' = 2)) \
                     ENGINE = MergeTree ORDER BY a;",
                ),
            ],
        ),
        differential(
            "generic CREATE with a Nested column",
            false,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (id UInt64, n Nested(a UInt8)) ENGINE = MergeTree ORDER BY id;",
                ),
                ("V5__i.sql", "INSERT INTO t (id) VALUES (1);"),
            ],
        ),
        // A repeated guarded CREATE leaves the existing object alone.
        differential(
            "guarded CREATE VIEW with a different query",
            true,
            &[
                ("V4__v.sql", "CREATE VIEW v AS SELECT 1 AS x;"),
                ("V5__g.sql", "CREATE VIEW IF NOT EXISTS v AS SELECT 2 AS x;"),
            ],
        ),
        differential(
            "guarded generic CREATE with different columns",
            true,
            &[
                (
                    "V4__t.sql",
                    "CREATE TABLE t (a Decimal(5, 2)) ENGINE = MergeTree ORDER BY tuple();",
                ),
                (
                    "V5__g.sql",
                    "CREATE TABLE IF NOT EXISTS t (b Decimal(9, 2)) ENGINE = MergeTree ORDER BY tuple();",
                ),
            ],
        ),
        differential(
            "guarded materialized view CREATE to another destination",
            false,
            &[
                (
                    "V4__d.sql",
                    "CREATE TABLE d1 (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V5__d.sql",
                    "CREATE TABLE d2 (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V6__mv.sql",
                    "CREATE MATERIALIZED VIEW mv TO d1 AS SELECT id FROM events;",
                ),
                (
                    "V7__g.sql",
                    "CREATE MATERIALIZED VIEW IF NOT EXISTS mv TO d2 AS SELECT id FROM events;",
                ),
            ],
        ),
        // What fires a materialized view is its first table expression.
        differential(
            "ALTER of a table a view only compares with IS NOT DISTINCT FROM",
            true,
            &MV_DISTINCT_FROM
                .iter()
                .copied()
                .chain([("V8__x.sql", "ALTER TABLE dim ADD COLUMN x UInt64;")])
                .collect::<Vec<_>>(),
        ),
        differential(
            "ALTER of the source of a view whose query has IS NOT DISTINCT FROM",
            false,
            &MV_DISTINCT_FROM
                .iter()
                .copied()
                .chain([("V8__x.sql", "ALTER TABLE src ADD COLUMN x UInt64;")])
                .collect::<Vec<_>>(),
        ),
        differential(
            "ALTER of the joined table of a view with a WITH clause",
            true,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS WITH 1 AS one \
                     SELECT s.id AS id FROM src AS s JOIN dim ON s.id = dim.id;",
                ),
                &[("V8__x.sql", "ALTER TABLE dim ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "ALTER of the first table of a view with a WITH clause",
            false,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS WITH 1 AS one \
                     SELECT s.id AS id FROM src AS s JOIN dim ON s.id = dim.id;",
                ),
                &[("V8__x.sql", "ALTER TABLE src ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "ALTER of a table only a WITH name joins",
            true,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS WITH x AS (SELECT id FROM dim) \
                     SELECT s.id AS id FROM src AS s JOIN x ON s.id = x.id;",
                ),
                &[("V8__x.sql", "ALTER TABLE dim ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "ALTER of the table a leading WITH name reads",
            false,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS WITH x AS (SELECT id FROM src) \
                     SELECT x.id AS id FROM x JOIN dim ON x.id = dim.id;",
                ),
                &[("V8__x.sql", "ALTER TABLE src ADD COLUMN x UInt64;")],
            ),
        ),
        differential(
            "ALTER of the joined table of a view led by a WITH name",
            true,
            &with_last(
                &view_over(
                    "CREATE MATERIALIZED VIEW mv TO dest AS WITH x AS (SELECT id FROM src) \
                     SELECT x.id AS id FROM x JOIN dim ON x.id = dim.id;",
                ),
                &[("V8__x.sql", "ALTER TABLE dim ADD COLUMN x UInt64;")],
            ),
        ),
        // Read grants follow the projected objects, which a second fresh over the rebuilt
        // database tells apart from the catalog the first one left.
        differential(
            "dictGet over a dictionary dropped and replaced by a table of the same name",
            true,
            &with_last(
                &DICTIONARY_OVER_SRC,
                &[
                    (
                        "V6__dest.sql",
                        "CREATE TABLE dest (v UInt64) ENGINE = MergeTree ORDER BY v;",
                    ),
                    (
                        "V7__i.sql",
                        "INSERT INTO dest SELECT dictGet('{db}.d', 'v', toUInt64(1));",
                    ),
                    ("V8__drop.sql", "DROP DICTIONARY d;"),
                    (
                        "V9__table.sql",
                        "CREATE TABLE d (id UInt64) ENGINE = MergeTree ORDER BY id;",
                    ),
                ],
            ),
        ),
        differential(
            "FROM a table dropped and replaced by a dictionary of the same name",
            true,
            &[
                (
                    "V4__src.sql",
                    "CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V5__x.sql",
                    "CREATE TABLE x (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V6__dest.sql",
                    "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                ("V7__i.sql", "INSERT INTO dest SELECT id FROM x;"),
                ("V8__drop.sql", "DROP TABLE x;"),
                (
                    "V9__dictionary.sql",
                    "CREATE DICTIONARY x (id UInt64, v UInt64) PRIMARY KEY id \
                     SOURCE(CLICKHOUSE(DB '{db}' TABLE 'src')) \
                     LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
                ),
            ],
        ),
        differential(
            "COMMENT on a Log table",
            false,
            &[
                ("V4__l.sql", "CREATE TABLE l (id UInt64) ENGINE = Log;"),
                ("V5__c.sql", "ALTER TABLE l MODIFY COMMENT 'x';"),
            ],
        ),
        // The server prints `[HIDDEN]` for every dictionary password. That is not a password
        // an author can write.
        differential(
            "dictionary whose author PASSWORD is the redaction sentinel",
            false,
            &[
                (
                    "V4__src.sql",
                    "CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V5__d.sql",
                    "CREATE DICTIONARY d (id UInt64, v UInt64) PRIMARY KEY id \
                     SOURCE(CLICKHOUSE(DB '{db}' TABLE 'src' USER '{user}' PASSWORD '[HIDDEN]')) \
                     LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
                ),
            ],
        ),
        differential(
            "dictionary whose author PASSWORD is the migration user's password",
            true,
            &[
                (
                    "V4__src.sql",
                    "CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V5__d.sql",
                    "CREATE DICTIONARY d (id UInt64, v UInt64) PRIMARY KEY id \
                     SOURCE(CLICKHOUSE(DB '{db}' TABLE 'src' USER '{user}' PASSWORD 'secret')) \
                     LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
                ),
            ],
        ),
        // A materialized view cannot write into a table with an index, a projection or a
        // table TTL.
        differential(
            "a materialized view into a table with an added INDEX",
            false,
            &structured_destination(&[(
                "V6__x.sql",
                "ALTER TABLE dest ADD INDEX i id TYPE minmax GRANULARITY 1;",
            )]),
        ),
        differential(
            "a materialized view into a table with an added PROJECTION",
            false,
            &structured_destination(&[(
                "V6__x.sql",
                "ALTER TABLE dest ADD PROJECTION p (SELECT id ORDER BY id);",
            )]),
        ),
        differential(
            "a materialized view into a table with an added TTL",
            false,
            &structured_destination(&[(
                "V6__x.sql",
                "ALTER TABLE dest MODIFY TTL d + INTERVAL 1 DAY;",
            )]),
        ),
        differential(
            "a materialized view into a table whose INDEX was dropped",
            true,
            &structured_destination(&[
                (
                    "V6__x.sql",
                    "ALTER TABLE dest ADD INDEX i id TYPE minmax GRANULARITY 1;",
                ),
                ("V7__y.sql", "ALTER TABLE dest DROP INDEX i;"),
            ]),
        ),
        differential(
            "a materialized view into a table whose PROJECTION was dropped",
            true,
            &structured_destination(&[
                (
                    "V6__x.sql",
                    "ALTER TABLE dest ADD PROJECTION p (SELECT id ORDER BY id);",
                ),
                ("V7__y.sql", "ALTER TABLE dest DROP PROJECTION p;"),
            ]),
        ),
        differential(
            "a materialized view into a table whose TTL was removed",
            true,
            &structured_destination(&[
                (
                    "V6__x.sql",
                    "ALTER TABLE dest MODIFY TTL d + INTERVAL 1 DAY;",
                ),
                ("V7__y.sql", "ALTER TABLE dest REMOVE TTL;"),
            ]),
        ),
        differential(
            "an INDEX added to the destination after its materialized view",
            true,
            &with_last(
                &structured_destination(&[]),
                &[(
                    "V30__x.sql",
                    "ALTER TABLE dest ADD INDEX i id TYPE minmax GRANULARITY 1;",
                )],
            ),
        ),
        differential(
            "an INSERT into the source after the destination gained an INDEX",
            false,
            &with_last(
                &structured_destination(&[]),
                &[
                    (
                        "V30__x.sql",
                        "ALTER TABLE dest ADD INDEX i id TYPE minmax GRANULARITY 1;",
                    ),
                    ("V32__i.sql", "INSERT INTO src (id) VALUES (1);"),
                ],
            ),
        ),
        differential(
            "an INSERT into the source after the destination's INDEX was dropped",
            true,
            &with_last(
                &structured_destination(&[]),
                &[
                    (
                        "V30__x.sql",
                        "ALTER TABLE dest ADD INDEX i id TYPE minmax GRANULARITY 1;",
                    ),
                    ("V31__y.sql", "ALTER TABLE dest DROP INDEX i;"),
                    ("V32__i.sql", "INSERT INTO src (id) VALUES (1);"),
                ],
            ),
        ),
        // IN reads a table only when its operand names one.
        differential(
            "INSERT SELECT with IN tuple(..)",
            true,
            &in_operand("id IN tuple(1, 2)"),
        ),
        differential(
            "INSERT SELECT with NOT IN tuple(..)",
            true,
            &in_operand("id NOT IN tuple(1, 2)"),
        ),
        differential(
            "INSERT SELECT with IN [..]",
            true,
            &in_operand("id IN [1, 2]"),
        ),
        differential(
            "INSERT SELECT with IN array(..)",
            true,
            &in_operand("id IN array(1, 2)"),
        ),
        differential(
            "INSERT SELECT with IN merge(..)",
            false,
            &in_operand("id IN merge('{db}', '^events$')"),
        ),
        // Grants.
        differential(
            "a materialized view into a table the user may use",
            true,
            &[
                (
                    "V4__dest.sql",
                    "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V5__mv.sql",
                    "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM events;",
                ),
            ],
        ),
    ];
    cases.extend(key_and_setting_cases());
    cases.extend(view_read_cases());
    cases.extend(layout_and_limit_cases(pool_limit));
    cases.extend(syntax_and_reuse_cases());
    for privilege in ["INSERT", "SELECT"] {
        cases.push(Differential {
            label: if privilege == "INSERT" {
                "a materialized view into a table without INSERT"
            } else {
                "a materialized view into a table without SELECT"
            },
            valid: false,
            files: vec![
                (
                    "V4__dest.sql",
                    "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
                (
                    "V5__mv.sql",
                    "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM events;",
                ),
            ],
            revoke: vec![if privilege == "INSERT" {
                "INSERT ON {db}.dest"
            } else {
                "SELECT ON {db}.dest"
            }],
        });
    }
    // The control for the grant cases: the same user, with a revoke the view does not need.
    cases.push(Differential {
        label: "a materialized view for a user who lost an unrelated privilege",
        valid: true,
        files: vec![
            (
                "V4__dest.sql",
                "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id;",
            ),
            (
                "V5__mv.sql",
                "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM events;",
            ),
        ],
        revoke: vec!["INSERT ON {db}.unrelated"],
    });
    cases
}

/// Statements the server cannot parse, guarded reuse within a file, and `DROP` of an object
/// whose destination or source no longer admits it. Live planning refuses each of these, and
/// `fresh` has to refuse it before cleanup.
#[allow(clippy::too_many_lines)]
fn syntax_and_reuse_cases() -> Vec<Differential> {
    let plain = "CREATE TABLE t (a UInt8, b UInt8, d DateTime) ENGINE = MergeTree ORDER BY a;";
    let index = "ALTER TABLE t ADD INDEX i b TYPE minmax GRANULARITY 1;";
    let mut cases = Vec::new();
    for (label, valid, alters) in [
        (
            "ALTER DELETE with a predicate",
            true,
            vec!["ALTER TABLE t DELETE WHERE b = 1;"],
        ),
        (
            "ALTER UPDATE with a predicate",
            true,
            vec!["ALTER TABLE t UPDATE b = 1 WHERE a = 1;"],
        ),
        (
            "ALTER DELETE without a predicate",
            false,
            vec!["ALTER TABLE t DELETE WHERE;"],
        ),
        (
            "ALTER DELETE with an unfinished predicate",
            false,
            vec!["ALTER TABLE t DELETE WHERE b =;"],
        ),
        (
            "ALTER UPDATE without WHERE",
            false,
            vec!["ALTER TABLE t UPDATE b = 1;"],
        ),
        (
            "ALTER MATERIALIZE INDEX without a name",
            false,
            vec![index, "ALTER TABLE t MATERIALIZE INDEX;"],
        ),
        (
            "ALTER DROP INDEX with trailing words",
            false,
            vec![index, "ALTER TABLE t DROP INDEX i extra;"],
        ),
        (
            "CREATE VIEW with an unfinished query",
            false,
            vec!["CREATE VIEW v AS SELECT a FROM t WHERE;"],
        ),
        (
            "INSERT SELECT with an unfinished query",
            false,
            vec!["INSERT INTO t SELECT a, b, d FROM t WHERE;"],
        ),
    ] {
        cases.push(differential(label, valid, &altered_from(plain, &alters)));
    }
    let guarded = "CREATE TABLE IF NOT EXISTS t (a UInt8, b UInt8, d DateTime) \
                   ENGINE = MergeTree ORDER BY a;";
    let twice: &'static str = Box::leak(format!("{guarded}\n{guarded}").into_boxed_str());
    for (label, valid, alters) in [
        (
            "guarded CREATE of an existing table once in a file",
            true,
            vec![guarded],
        ),
        (
            "guarded CREATE of an existing table twice in a file",
            false,
            vec![twice],
        ),
        (
            "guarded CREATE of an existing table once in each of two files",
            true,
            vec![guarded, guarded],
        ),
    ] {
        cases.push(differential(label, valid, &altered_from(plain, &alters)));
    }
    cases.push(differential(
        "DROP VIEW of a materialized view over a destination without structures",
        true,
        &with_last(&MV_SOURCE, &[("V7__x.sql", "DROP VIEW mv;")]),
    ));
    cases.push(differential(
        "DROP VIEW of a materialized view whose destination gained an index",
        false,
        &with_last(
            &MV_SOURCE,
            &[
                (
                    "V7__x.sql",
                    "ALTER TABLE dest ADD INDEX p id TYPE minmax GRANULARITY 1;",
                ),
                ("V8__y.sql", "DROP VIEW mv;"),
            ],
        ),
    ));
    cases.push(differential(
        "DROP TABLE of a materialized view over a destination without structures",
        true,
        &with_last(&MV_SOURCE, &[("V7__x.sql", "DROP TABLE mv;")]),
    ));
    cases.push(differential(
        "DROP TABLE of a materialized view whose destination gained an index",
        false,
        &with_last(
            &MV_SOURCE,
            &[
                (
                    "V7__x.sql",
                    "ALTER TABLE dest ADD INDEX p id TYPE minmax GRANULARITY 1;",
                ),
                ("V8__y.sql", "DROP TABLE mv;"),
            ],
        ),
    ));
    cases.push(differential(
        "RENAME TABLE of a materialized view over a destination without structures",
        true,
        &with_last(&MV_SOURCE, &[("V7__x.sql", "RENAME TABLE mv TO mv2;")]),
    ));
    cases.push(differential(
        "RENAME TABLE of a materialized view whose destination gained an index",
        false,
        &with_last(
            &MV_SOURCE,
            &[
                (
                    "V7__x.sql",
                    "ALTER TABLE dest ADD INDEX p id TYPE minmax GRANULARITY 1;",
                ),
                ("V8__y.sql", "RENAME TABLE mv TO mv2;"),
            ],
        ),
    ));
    cases.push(differential(
        "EXCHANGE TABLES of a materialized view whose destination gained an index",
        false,
        &with_last(
            &MV_SOURCE,
            &[
                (
                    "V7__mv2.sql",
                    "CREATE MATERIALIZED VIEW mv2 TO dest AS SELECT id FROM src;",
                ),
                (
                    "V8__x.sql",
                    "ALTER TABLE dest ADD INDEX p id TYPE minmax GRANULARITY 1;",
                ),
                ("V9__y.sql", "EXCHANGE TABLES mv AND mv2;"),
            ],
        ),
    ));
    cases.push(differential(
        "INSERT SELECT with AS apply alias",
        true,
        &[
            (
                "V4__dest.sql",
                "CREATE TABLE dest (apply UInt8) ENGINE = MergeTree ORDER BY apply;",
            ),
            ("V5__i.sql", "INSERT INTO dest SELECT 1 AS apply;"),
        ],
    ));
    cases.push(differential(
        "generic CREATE with signed Enum8 values",
        true,
        &[
            (
                "V4__t.sql",
                "CREATE TABLE t (e Enum8('error' = -1, 'ok' = 0)) ENGINE = MergeTree ORDER BY tuple();",
            ),
            (
                "V5__g.sql",
                "CREATE TABLE IF NOT EXISTS t (e Enum8('error' = -1, 'ok' = 0)) ENGINE = MergeTree ORDER BY tuple();",
            ),
        ],
    ));
    cases.push(differential(
        "CREATE DICTIONARY with outside dictGet in attribute DEFAULT",
        false,
        &with_last(
            &[
                (
                    "V4__src.sql",
                    "CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;",
                ),
            ],
            &[(
                "V5__d.sql",
                "CREATE DICTIONARY d (id UInt64, v UInt64 DEFAULT dictGetUInt64('outside.secret', 'v', id)) \
                 PRIMARY KEY id SOURCE(CLICKHOUSE(DB '{db}' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED());",
            )],
        ),
    ));
    cases.push(differential(
        "DROP DICTIONARY over its source table",
        true,
        &with_last(&DICTIONARY_OVER_SRC, &[("V6__x.sql", "DROP DICTIONARY d;")]),
    ));
    cases.push(differential(
        "DROP TABLE of the source table of a dictionary",
        false,
        &with_last(&DICTIONARY_OVER_SRC, &[("V6__x.sql", "DROP TABLE src;")]),
    ));
    cases.push(differential(
        "DROP TABLE of the source table after its dictionary was dropped",
        true,
        &with_last(
            &DICTIONARY_OVER_SRC,
            &[
                ("V6__x.sql", "DROP DICTIONARY d;"),
                ("V7__y.sql", "DROP TABLE src;"),
            ],
        ),
    ));
    cases.push(differential(
        "DROP DICTIONARY after its source table was dropped",
        false,
        &with_last(
            &DICTIONARY_OVER_SRC,
            &[
                ("V6__x.sql", "DROP TABLE src;"),
                ("V7__y.sql", "DROP DICTIONARY d;"),
            ],
        ),
    ));
    cases
}

/// A table with one column per type alias the server knows, then the same table guarded
/// with the types those aliases stand for. The server's own list says which aliases exist
/// and what they stand for, so an alias the library does not know, or maps wrongly, makes
/// `fresh` and `up` disagree on the guarded CREATE. Aliases that need arguments have their
/// own cases.
fn alias_case(fixture: &Fixture) -> Result<Differential> {
    let families = fixture.sql(
        "SELECT name, alias_to FROM system.data_type_families \
         WHERE alias_to != '' AND name NOT IN ('BINARY', 'DEC', 'FIXED', 'NUMERIC', 'ENUM', 'GEOMETRY') \
         ORDER BY name FORMAT TSV",
    )?;
    let (mut aliases, mut canonical) = (Vec::new(), Vec::new());
    for (index, line) in families.lines().enumerate() {
        let (name, target) = line.split_once('\t').ok_or("malformed family row")?;
        aliases.push(format!("c{index} {name}"));
        canonical.push(format!("c{index} {target}"));
    }
    assert!(
        aliases.len() > 50,
        "the server lists {} aliases",
        aliases.len()
    );
    let leak = |sql: String| -> &'static str { Box::leak(sql.into_boxed_str()) };
    Ok(Differential {
        label: "a guarded CREATE spelling the types of every server type alias",
        valid: true,
        files: vec![
            (
                "V4__aliases.sql",
                leak(format!(
                    "CREATE TABLE aliases ({}) ENGINE = MergeTree ORDER BY tuple();",
                    aliases.join(", ")
                )),
            ),
            (
                "V5__canonical.sql",
                leak(format!(
                    "CREATE TABLE IF NOT EXISTS aliases ({}) ENGINE = MergeTree ORDER BY tuple();",
                    canonical.join(", ")
                )),
            ),
        ],
        revoke: Vec::new(),
    })
}

fn copy_files(from: &std::path::Path, to: &std::path::Path) -> Result {
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        fs::copy(entry.path(), to.join(entry.file_name()))?;
    }
    Ok(())
}

/// The catalog and history a rejected `fresh` must leave untouched.
fn catalog_identity(fixture: &Fixture, database: &str) -> Result<String> {
    Ok(format!(
        "{}\n{}",
        fixture.sql(&format!(
            "SELECT name, toString(uuid), engine FROM system.tables \
             WHERE database = '{database}' ORDER BY name"
        ))?,
        fixture.sql(&format!(
            "SELECT * FROM {database}.flyway_schema_history ORDER BY installed_rank"
        ))?
    ))
}

/// `fresh` drops the catalog before it rebuilds, so its static preflight has to reject
/// everything `up` rejects. One table of migration sets runs through both commands: where
/// `up` accepts, `fresh` must succeed; where `up` rejects, `fresh` must reject before
/// cleanup, leaving the catalog, the history and the marker as they were.
/// The differential cases split across this many tests, so each stays inside the CI
/// per-test limit and the shards run in parallel.
const DIFFERENTIAL_SHARDS: usize = 16;

macro_rules! differential_shards {
    ($($name:ident = $shard:literal),* $(,)?) => {$(
        #[test]
        #[ignore = "requires Docker"]
        fn $name() -> Result {
            fresh_preflight_matches_up($shard)
        }
    )*};
}

differential_shards!(
    clickhouse_fresh_preflight_matches_up_shard_0 = 0,
    clickhouse_fresh_preflight_matches_up_shard_1 = 1,
    clickhouse_fresh_preflight_matches_up_shard_2 = 2,
    clickhouse_fresh_preflight_matches_up_shard_3 = 3,
    clickhouse_fresh_preflight_matches_up_shard_4 = 4,
    clickhouse_fresh_preflight_matches_up_shard_5 = 5,
    clickhouse_fresh_preflight_matches_up_shard_6 = 6,
    clickhouse_fresh_preflight_matches_up_shard_7 = 7,
    clickhouse_fresh_preflight_matches_up_shard_8 = 8,
    clickhouse_fresh_preflight_matches_up_shard_9 = 9,
    clickhouse_fresh_preflight_matches_up_shard_10 = 10,
    clickhouse_fresh_preflight_matches_up_shard_11 = 11,
    clickhouse_fresh_preflight_matches_up_shard_12 = 12,
    clickhouse_fresh_preflight_matches_up_shard_13 = 13,
    clickhouse_fresh_preflight_matches_up_shard_14 = 14,
    clickhouse_fresh_preflight_matches_up_shard_15 = 15,
);

fn fresh_preflight_matches_up(shard: usize) -> Result {
    let fixture = Fixture::new()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    let mut failures = Vec::new();
    let pool_limit = fixture
        .sql(
            "SELECT value FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolSize'",
        )?
        .trim()
        .parse()?;
    let mut cases = differential_cases(pool_limit);
    cases.push(alias_case(&fixture)?);
    // `SCHEMALANE_DIFFERENTIAL_ONLY=<text>|<text>` runs the cases whose label contains a text.
    if let Ok(only) = std::env::var("SCHEMALANE_DIFFERENTIAL_ONLY") {
        cases.retain(|case| only.split('|').any(|text| case.label.contains(text)));
    }
    for (index, case) in cases.iter().enumerate() {
        if index % DIFFERENTIAL_SHARDS != shard {
            continue;
        }
        let named_in_files = case.files.iter().any(|(_, sql)| sql.contains("{user}"));
        let user =
            (!case.revoke.is_empty() || named_in_files).then(|| format!("diff_user_{index}"));
        let user = user.as_deref();
        let up_db = format!("diff_{index}_up");
        let fresh_db = format!("diff_{index}_fresh");
        if let Some(user) = user {
            fixture.sql(&format!(
                "CREATE USER {user} IDENTIFIED WITH plaintext_password BY 'secret'"
            ))?;
            fixture.sql(&format!("GRANT CURRENT GRANTS ON *.* TO {user}"))?;
        }
        for database in [&up_db, &fresh_db] {
            fixture.sql(&format!("CREATE DATABASE {database}"))?;
            for revoke in &case.revoke {
                fixture.sql(&format!(
                    "REVOKE {} FROM {}",
                    revoke.replace("{db}", database),
                    user.unwrap_or("default")
                ))?;
            }
        }
        let write_case = |dir: &std::path::Path, database: &str| -> Result {
            for (name, sql) in &case.files {
                fs::write(
                    dir.join(name),
                    sql.replace("{db}", database)
                        .replace("{user}", user.unwrap_or("default")),
                )?;
            }
            Ok(())
        };

        let up_dir = tempfile::tempdir()?;
        copy_files(fixture.files.path(), up_dir.path())?;
        write_case(up_dir.path(), &up_db)?;
        let up = runtime.block_on(
            fixture
                .migrator_in(user, &up_db, up_dir.path())?
                .up(&cancel),
        );

        let fresh_dir = tempfile::tempdir()?;
        copy_files(fixture.files.path(), fresh_dir.path())?;
        assert_eq!(
            runtime.block_on(
                fixture
                    .migrator_in(user, &fresh_db, fresh_dir.path())?
                    .up(&cancel)
            )?,
            3,
            "{}",
            case.label
        );
        fixture.sql(&format!(
            "CREATE TABLE {fresh_db}.existing (id UInt64) ENGINE = MergeTree ORDER BY id"
        ))?;
        write_case(fresh_dir.path(), &fresh_db)?;
        let before = catalog_identity(&fixture, &fresh_db)?;
        let fresh = runtime.block_on(
            fixture
                .migrator_in(user, &fresh_db, fresh_dir.path())?
                .fresh("yes", &cancel),
        );
        let intact = catalog_identity(&fixture, &fresh_db)? == before
            && fixture.sql(&format!("EXISTS TABLE {fresh_db}.__schemalane_lock"))? == "0";
        // The rebuilt database is itself a fresh start: a second fresh over it must agree.
        let again = if fresh.is_ok() {
            let migrator = fixture.migrator_in(user, &fresh_db, fresh_dir.path())?;
            Some(runtime.block_on(migrator.fresh("yes", &cancel)))
        } else {
            None
        };

        let mut problems = Vec::new();
        if up.is_ok() != case.valid {
            problems.push(format!(
                "up gave {up:?}, the table expects valid={}",
                case.valid
            ));
        }
        if fresh.is_ok() != up.is_ok() {
            problems.push(format!("up gave {up:?} but fresh gave {fresh:?}"));
        }
        if fresh.is_err() && !intact {
            problems.push(format!("fresh rejected after cleanup: {fresh:?}"));
        }
        if let Some(Err(error)) = &again {
            problems.push(format!(
                "a second fresh over the rebuilt database gave {error:?}"
            ));
        }
        if !problems.is_empty() {
            failures.push(format!("{}: {}", case.label, problems.join("; ")));
        }
    }
    assert!(
        failures.is_empty(),
        "fresh preflight disagrees with up:\n{}",
        failures.join("\n")
    );
    Ok(())
}
