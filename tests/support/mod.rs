#![allow(
    dead_code,
    unused_macros,
    unused_imports,
    reason = "each test file uses what it needs"
)]

use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use laravel::Application;

#[derive(Debug)]
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);

        let path = std::env::temp_dir().join(format!(
            "laravel-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("the directory should be created");

        Self(path)
    }

    pub fn with_files(name: &str, files: &[(&str, &str)]) -> Self {
        let directory = Self::new(name);
        for (path, contents) in files {
            directory.write(path, contents);
        }
        directory
    }

    pub fn write(&self, path: &str, contents: &str) {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().expect("a file's directory")).expect("the directory should be created");
        std::fs::write(path, contents).expect("the file should be written");
    }
}

impl Deref for TempDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for TempDir {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub struct WithDir {
    app: Application,
    _directory: TempDir,
}

impl WithDir {
    pub fn new(app: Application, directory: TempDir) -> Self {
        Self {
            app,
            _directory: directory,
        }
    }
}

impl Deref for WithDir {
    type Target = Application;

    fn deref(&self) -> &Application {
        &self.app
    }
}

pub trait Invalid {
    fn invalid(&self) -> &laravel::validation::InvalidInput;
}

impl Invalid for laravel::validation::ValidationError {
    fn invalid(&self) -> &laravel::validation::InvalidInput {
        match self {
            Self::Invalid(errors) => errors,
            Self::Failed(error) => panic!("validation failed operationally: {error}"),
        }
    }
}

pub fn received_cookie(response: &laravel::testing::TestResponse, name: &str) -> Option<String> {
    response
        .headers()
        .get_all(laravel::http::header::SET_COOKIE)
        .iter()
        .filter_map(|value| cookie::Cookie::parse_encoded(value.to_str().ok()?).ok())
        .find(|cookie| cookie.name() == name)
        .map(|cookie| cookie.value().to_owned())
}

/// The outcome of each `queue:work` line in a command's stderr: `done`, or the word after the
/// job's name, such as `failed`.
pub fn outcomes(stderr: &str) -> Vec<&str> {
    stderr
        .lines()
        .filter_map(|line| {
            let (job, duration) = line.rsplit_once("  ")?;
            duration.starts_with(|c: char| c.is_ascii_digit()).then_some(())?;
            Some(job.split_once(' ').map_or("done", |(_, outcome)| outcome))
        })
        .collect()
}

/// `LARAVEL_TEST_MYSQL_URL` with the scheme of the server it points at. The variable may name a MySQL
/// or a MariaDB server, and the scheme tells the query and schema builders which one they write for.
#[cfg(feature = "database-mysql")]
pub async fn mysql_or_mariadb_url() -> laravel::Result<String> {
    use laravel::config::database::{ConnectionConfig, Database};

    let url = std::env::var("LARAVEL_TEST_MYSQL_URL")?;
    let connection =
        laravel::db::DatabaseManager::new(&Database::default(), "/tmp").connect(ConnectionConfig::new(url.clone()))?;
    let version = connection.server_version().await?;
    connection.close().await;

    Ok(match url.split_once("://") {
        Some((_, rest)) if version.contains("MariaDB") => format!("mariadb://{rest}"),
        _ => url,
    })
}

/// A connection to a new, empty database named `name` on the server that `url` points at.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub async fn fresh_database(url: &str, name: &str) -> laravel::Result<laravel::config::database::ConnectionConfig> {
    use laravel::config::database::{ConnectionConfig, Database};
    use laravel::db::DatabaseManager;
    use laravel::db::sqlx::AssertSqlSafe;

    let (server, _) = url.rsplit_once('/').expect("the URL names a database");
    let force = if url.starts_with("postgres") {
        " WITH (FORCE)"
    } else {
        ""
    };
    let connection = DatabaseManager::new(&Database::default(), "/tmp").connect(ConnectionConfig::new(url))?;
    for sql in [
        format!("DROP DATABASE IF EXISTS {name}{force}"),
        format!("CREATE DATABASE {name}"),
    ] {
        connection.query(AssertSqlSafe(sql)).statement().await?;
    }
    connection.close().await;

    Ok(ConnectionConfig::new(format!("{server}/{name}")))
}

/// The message of the panic that `assertion` fails with.
#[track_caller]
pub fn failure(assertion: impl FnOnce()) -> String {
    let panic =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(assertion)).expect_err("the assertion should fail");

    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(ToString::to_string))
        .unwrap_or_default()
}

/// One test per scenario and database: SQLite in memory, and a fresh database named `$database`
/// on the PostgreSQL and MySQL servers the environment names. Each scenario is a function in the
/// calling module that takes the `Application` its `app(connection)` function builds.
#[cfg(feature = "database-sqlite")]
macro_rules! on_each_database {
    ($($scenario:ident => $database:literal,)*) => {
        mod sqlite {
            $(
                #[tokio::test]
                async fn $scenario() -> laravel::Result<()> {
                    let mut connection = laravel::config::database::ConnectionConfig::new("sqlite::memory:");
                    connection.max_connections = 1;
                    super::$scenario(super::app(connection)).await
                }
            )*
        }

        #[cfg(feature = "database-postgres")]
        mod postgres {
            $(
                #[tokio::test]
                #[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable database"]
                async fn $scenario() -> laravel::Result<()> {
                    let url = std::env::var("LARAVEL_TEST_POSTGRES_URL")?;
                    let connection = crate::support::fresh_database(&url, $database).await?;
                    super::$scenario(super::app(connection)).await
                }
            )*
        }

        #[cfg(feature = "database-mysql")]
        mod mysql {
            $(
                #[tokio::test]
                #[ignore = "requires LARAVEL_TEST_MYSQL_URL pointing to a disposable MySQL or MariaDB database"]
                async fn $scenario() -> laravel::Result<()> {
                    let url = crate::support::mysql_or_mariadb_url().await?;
                    let connection = crate::support::fresh_database(&url, $database).await?;
                    super::$scenario(super::app(connection)).await
                }
            )*
        }
    };
}
#[cfg(feature = "database-sqlite")]
pub(crate) use on_each_database;

#[derive(Clone, Default)]
pub struct Lines(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl Lines {
    pub fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        // With one live thread-local subscriber, tracing decides whether a log line is enabled on whichever thread...
        // reaches it first, so a test thread without one caches the kernel's request line as disabled...
        // A second subscriber, registered for the whole run, prevents that caching...
        static REGISTERED: std::sync::LazyLock<tracing::Dispatch> = std::sync::LazyLock::new(|| {
            let dispatch = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
            drop(tracing::dispatcher::set_default(&dispatch));
            dispatch
        });
        std::sync::LazyLock::force(&REGISTERED);

        let lines = Self::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .json()
            .with_current_span(true)
            .with_writer(lines.clone())
            .finish();

        (lines, tracing::subscriber::set_default(subscriber))
    }

    pub fn json(&self) -> Vec<serde_json::Value> {
        let bytes = self.0.lock().unwrap();
        String::from_utf8_lossy(&bytes)
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    pub fn find(&self, message: &str) -> serde_json::Value {
        self.json()
            .into_iter()
            .find(|line| {
                line["fields"]["message"]
                    .as_str()
                    .is_some_and(|line| line.starts_with(message))
            })
            .unwrap_or_else(|| panic!("no line says `{message}`: {:#?}", self.json()))
    }

    /// The line of the first reported error.
    pub fn report(&self) -> serde_json::Value {
        self.json()
            .into_iter()
            .find(|line| line["target"] == "laravel::errors")
            .unwrap_or_else(|| panic!("no error was reported: {:#?}", self.json()))
    }
}

impl std::io::Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Lines {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[cfg(feature = "redis")]
pub mod redis {
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// The server for tests marked `#[ignore]`, such as `redis://127.0.0.1:6379`. They use databases 13 to 15.
    pub fn server() -> String {
        std::env::var("LARAVEL_TEST_REDIS_URL").expect("LARAVEL_TEST_REDIS_URL points to a disposable Redis server")
    }

    pub fn key(name: &str) -> String {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let nanos = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos();

        format!("laravel-test:{name}:{nanos}:{}", NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

#[cfg(feature = "database")]
pub mod queue {
    use laravel::db::Driver;

    pub fn create_table(driver: Driver) -> &'static str {
        match driver {
            Driver::Postgres => {
                "CREATE TABLE jobs (
                    id BIGSERIAL PRIMARY KEY,
                    queue VARCHAR(255) NOT NULL,
                    payload TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    reserved_at TIMESTAMP(6),
                    available_at TIMESTAMP(6) NOT NULL,
                    created_at TIMESTAMP(6) NOT NULL
                )"
            }
            Driver::MySql | Driver::MariaDb => {
                "CREATE TABLE jobs (
                    id BIGINT AUTO_INCREMENT PRIMARY KEY,
                    queue VARCHAR(255) NOT NULL,
                    payload LONGTEXT NOT NULL,
                    attempts INT NOT NULL DEFAULT 0,
                    reserved_at DATETIME(6) NULL,
                    available_at DATETIME(6) NOT NULL,
                    created_at DATETIME(6) NOT NULL,
                    INDEX jobs_queue_index (queue)
                )"
            }
            _ => {
                "CREATE TABLE jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    queue VARCHAR(255) NOT NULL,
                    payload TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    reserved_at TIMESTAMP(6),
                    available_at TIMESTAMP(6) NOT NULL,
                    created_at TIMESTAMP(6) NOT NULL
                )"
            }
        }
    }

    pub fn create_failed_table(driver: Driver) -> &'static str {
        match driver {
            Driver::Postgres => {
                "CREATE TABLE failed_jobs (
                    id BIGSERIAL PRIMARY KEY,
                    job_id VARCHAR(36) NOT NULL UNIQUE,
                    connection VARCHAR(255) NOT NULL,
                    queue VARCHAR(255) NOT NULL,
                    payload TEXT NOT NULL,
                    error TEXT NOT NULL,
                    failed_at TIMESTAMP(6) NOT NULL
                )"
            }
            Driver::MySql | Driver::MariaDb => {
                "CREATE TABLE failed_jobs (
                    id BIGINT AUTO_INCREMENT PRIMARY KEY,
                    job_id VARCHAR(36) NOT NULL UNIQUE,
                    connection VARCHAR(255) NOT NULL,
                    queue VARCHAR(255) NOT NULL,
                    payload LONGTEXT NOT NULL,
                    error LONGTEXT NOT NULL,
                    failed_at DATETIME(6) NOT NULL
                )"
            }
            _ => {
                "CREATE TABLE failed_jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id VARCHAR(36) NOT NULL UNIQUE,
                    connection VARCHAR(255) NOT NULL,
                    queue VARCHAR(255) NOT NULL,
                    payload TEXT NOT NULL,
                    error TEXT NOT NULL,
                    failed_at TIMESTAMP(6) NOT NULL
                )"
            }
        }
    }
}

/// A queue driver that keeps its jobs in memory, for tests of custom drivers.
pub mod memory {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use laravel::queue::{Driver, Reservation, ReservedJob};

    #[derive(Default)]
    pub struct Memory {
        pub jobs: Mutex<VecDeque<(String, String, u32)>>,
        fail_push_of: Mutex<Option<String>>,
        failed: AtomicBool,
    }

    impl Memory {
        /// Memory whose first push of a job whose data has `name` as its `name` fails.
        pub fn failing_push_of(name: &str) -> Self {
            Self {
                fail_push_of: Mutex::new(Some(name.into())),
                ..Self::default()
            }
        }

        pub fn failed_a_push(&self) -> bool {
            self.failed.load(Ordering::SeqCst)
        }

        fn fails(&self, payload: &str) -> laravel::Result<bool> {
            let mut fail = self.fail_push_of.lock().unwrap();
            let Some(name) = fail.as_deref() else {
                return Ok(false);
            };
            let value: serde_json::Value = serde_json::from_str(payload)?;
            if value["data"]["name"] != name {
                return Ok(false);
            }
            *fail = None;
            self.failed.store(true, Ordering::SeqCst);

            Ok(true)
        }
    }

    pub struct MemoryDriver(pub Arc<Memory>);

    pub struct MemoryJob {
        memory: Arc<Memory>,
        queue: String,
        payload: String,
        attempts: u32,
    }

    impl Driver for MemoryDriver {
        type Job = MemoryJob;

        async fn push(&self, queue: &str, payload: String, _delay: Duration) -> laravel::Result<()> {
            if self.0.fails(&payload)? {
                return Err(laravel::abort_with(503, "the queue is unavailable"));
            }
            self.0.jobs.lock().unwrap().push_back((queue.into(), payload, 0));
            Ok(())
        }

        async fn reserve(&self, queues: &[String]) -> laravel::Result<Option<MemoryJob>> {
            let mut jobs = self.0.jobs.lock().unwrap();
            for queue in queues {
                if let Some(index) = jobs.iter().position(|(name, ..)| name == queue) {
                    let (queue, payload, attempts) = jobs.remove(index).unwrap();
                    return Ok(Some(MemoryJob {
                        memory: Arc::clone(&self.0),
                        queue,
                        payload,
                        attempts: attempts + 1,
                    }));
                }
            }

            Ok(None)
        }

        async fn clear(&self, queue: &str) -> laravel::Result<u64> {
            let mut jobs = self.0.jobs.lock().unwrap();
            let before = jobs.len();
            jobs.retain(|(name, ..)| name != queue);
            Ok((before - jobs.len()) as u64)
        }
    }

    impl ReservedJob for MemoryJob {
        fn queue(&self) -> &str {
            &self.queue
        }

        fn payload(&self) -> &str {
            &self.payload
        }

        fn attempts(&self) -> u32 {
            self.attempts
        }

        async fn renew(&self) -> laravel::Result<Reservation> {
            Ok(Reservation::Held)
        }

        async fn delete(&self) -> laravel::Result<Reservation> {
            Ok(Reservation::Held)
        }

        async fn release(&self, _delay: Duration) -> laravel::Result<Reservation> {
            self.memory
                .jobs
                .lock()
                .unwrap()
                .push_back((self.queue.clone(), self.payload.clone(), self.attempts));
            Ok(Reservation::Held)
        }
    }
}
