use testcontainers::{
    Container, ContainerRequest, GenericImage, ImageExt,
    core::{
        WaitFor,
        error::{ClientError, TestcontainersError},
    },
    runners::SyncRunner,
};

pub struct Postgres<'a> {
    tag: &'a str,
    pub container_name: Option<String>,
    server_args: Vec<String>,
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
    }
}

impl Postgres<'_> {
    pub fn with_server_args(mut self, args: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.server_args.extend(args.into_iter().map(Into::into));
        self
    }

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
        let request = GenericImage::new(repository, self.tag)
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept connections",
            ))
            .with_wait_for(WaitFor::message_on_stdout(
                "database system is ready to accept connections",
            ))
            .with_env_var("POSTGRES_DB", "postgres")
            .with_env_var("POSTGRES_USER", "postgres")
            .with_env_var("POSTGRES_PASSWORD", "postgres")
            .with_cmd(
                ["-c".to_owned(), "fsync=off".to_owned()]
                    .into_iter()
                    .chain(self.server_args.iter().cloned()),
            );
        match &self.container_name {
            Some(name) => request.with_container_name(name),
            None => request,
        }
    }
}
