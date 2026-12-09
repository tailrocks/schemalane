use testcontainers::{
    Container, ContainerRequest, GenericImage, ImageExt,
    core::{
        Mount, WaitFor,
        error::{ClientError, TestcontainersError},
    },
    runners::SyncRunner,
};

pub struct Postgres<'a> {
    tag: &'a str,
    pub container_name: Option<String>,
    pub server_args: Vec<String>,
    /// Test-owned host directory bound at `PGDATA`, so a second container can reuse the data.
    pub data_dir: Option<std::path::PathBuf>,
    /// Start as a hot standby of `data_dir`, which a cleanly stopped primary left behind.
    pub standby: bool,
}

pub fn postgres(tag: &str) -> Postgres<'_> {
    let tag = match tag {
        "11" => "11@sha256:5d2aa4a7b5f9bdadeddcf87cf7f90a176737a02a30d917de4ab2e6a329bd2d45",
        "12" => "12@sha256:2f2a8c2a7d10862e7fba2602e304523554f9df8244c632dafe2628ccb398fb5c",
        "19" => "19@sha256:4ea94de574c17f0372722806c949757050fbb1cd7648410fe45d6bba275cc00e",
        tag => tag,
    };

    Postgres {
        tag,
        container_name: None,
        server_args: Vec::new(),
        data_dir: None,
        standby: false,
    }
}

impl Postgres<'_> {
    pub fn start(self) -> Result<Container<GenericImage>, TestcontainersError> {
        match self.request("mirror.gcr.io/library/postgres").start() {
            // A cold runner can exhaust the mirror quota. Keep the same tag and
            // digest on the upstream registry, and propagate any startup failure.
            Err(mirror @ TestcontainersError::Client(ClientError::PullImage { .. })) => self
                .request("docker.io/library/postgres")
                .start()
                .map_err(|upstream| {
                    TestcontainersError::other(format!(
                        "PostgreSQL mirror pull failed: {mirror}; upstream attempt failed: {upstream}"
                    ))
                }),
            result => result,
        }
    }

    fn request(&self, repository: &str) -> ContainerRequest<GenericImage> {
        let image = GenericImage::new(repository, self.tag);
        // A standby never prints the primary message, only the read-only one.
        let image = if self.standby {
            image.with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept read-only connections",
            ))
        } else {
            image
                .with_wait_for(WaitFor::message_on_stderr(
                    "database system is ready to accept connections",
                ))
                .with_wait_for(WaitFor::message_on_stdout(
                    "database system is ready to accept connections",
                ))
        };
        let request = image
            .with_env_var("POSTGRES_DB", "postgres")
            .with_env_var("POSTGRES_USER", "postgres")
            .with_env_var("POSTGRES_PASSWORD", "postgres");
        let request = if self.standby {
            request.with_cmd([
                "bash".to_owned(),
                "-c".to_owned(),
                "touch \"$PGDATA/standby.signal\"; chown postgres \"$PGDATA/standby.signal\"; exec docker-entrypoint.sh postgres -c fsync=off".to_owned(),
            ])
        } else {
            request.with_cmd(
                ["-c".to_owned(), "fsync=off".to_owned()]
                    .into_iter()
                    .chain(self.server_args.iter().cloned()),
            )
        };
        let request = match &self.data_dir {
            Some(dir) => request
                .with_env_var("PGDATA", "/var/lib/postgresql/data")
                .with_mount(Mount::bind_mount(
                    dir.to_string_lossy().into_owned(),
                    "/var/lib/postgresql/data",
                )),
            None => request,
        };
        match &self.container_name {
            Some(name) => request.with_container_name(name),
            None => request,
        }
    }
}
