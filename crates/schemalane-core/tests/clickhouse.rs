use schemalane_core::{
    CancelToken, ClickHouseMigrator, ClickHouseTarget, SchemalaneConfig, SchemalaneError,
};
use std::{
    error::Error,
    fs,
    process::Command,
    time::{Duration, Instant},
};
use testcontainers::{
    Container, GenericImage, ImageExt, core::IntoContainerPort, runners::SyncRunner,
};
use tokio::{io::AsyncReadExt, net::TcpListener};

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

const CLICKHOUSE_TAG: &str =
    "26.8.58.3@sha256:7688192a3311f664cc0ca0629a1f8e6b89ccfd37c13622e4e7cbd9a779155f82";
const USERS_XML: &str = "<clickhouse><profiles><default><constraints><filter><const/></filter>\
    </constraints></default></profiles><users><default>\
    <password replace='replace'>fixture</password></default></users></clickhouse>";
const FAIL_RANK_3: &str = "ALTER TABLE flyway_schema_history UPDATE success = false \
    WHERE installed_rank = 3 SETTINGS mutations_sync = 1";

struct Fixture {
    node: Container<GenericImage>,
    files: tempfile::TempDir,
    port: u16,
    uuid: String,
}

impl Fixture {
    fn new() -> Result<Self> {
        let node = GenericImage::new("clickhouse/clickhouse-server", CLICKHOUSE_TAG)
            .with_exposed_port(8123.tcp())
            .with_env_var("CLICKHOUSE_SKIP_USER_SETUP", "1")
            .with_copy_to(
                "/etc/clickhouse-server/users.d/filter.xml",
                USERS_XML.as_bytes().to_vec(),
            )
            .start()?;
        let port = node.get_host_port_ipv4(8123)?;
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
            "CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id;",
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
                "--password",
                "fixture",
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

    fn migrator(&self) -> Result<ClickHouseMigrator> {
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+http://default:fixture@127.0.0.1:{}/default",
            self.port
        ))?;
        Ok(ClickHouseMigrator::new(
            target,
            &self.uuid,
            SchemalaneConfig::new().with_migrations_dir(self.files.path()),
        )?)
    }
}

#[test]
fn clickhouse_cancellation_interrupts_bootstrap() -> Result {
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+http://{}/default",
            listener.local_addr()?
        ))?;
        let files = tempfile::tempdir()?;
        let migrator = ClickHouseMigrator::new(
            target,
            "00000000-0000-0000-0000-000000000001",
            SchemalaneConfig::new().with_migrations_dir(files.path()),
        )?;
        let cancel = CancelToken::new();
        let server_cancel = cancel.clone();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut request = [0; 4096];
            assert!(socket.read(&mut request).await? > 0);
            server_cancel.cancel();
            let mut input = [0; 1];
            let closed =
                tokio::time::timeout(Duration::from_secs(2), socket.read(&mut input)).await??;
            assert_eq!(closed, 0);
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
fn clickhouse_up_is_idempotent() -> Result {
    let fixture = Fixture::new()?;
    let migrator = fixture.migrator()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    assert_eq!(runtime.block_on(migrator.dry_run(&cancel))?.len(), 3);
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
    fixture.write("V6__more.sql", "INSERT INTO events VALUES (43);")?;
    fixture.write(
        "V7__view.sql",
        "CREATE VIEW event_view AS SELECT id FROM events;",
    )?;
    let runtime = tokio::runtime::Runtime::new()?;
    let cancel = CancelToken::new();
    let migrator = fixture.migrator()?;
    assert_eq!(runtime.block_on(migrator.up(&cancel))?, 7);
    let identity = fixture.sql(
        "SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'event_view'",
    )?;
    fixture.write(
        "V8__rename.sql",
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
