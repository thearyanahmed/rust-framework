use std::ffi::OsString;
use std::process::ExitCode;
use std::sync::Arc;

use futures_util::{FutureExt, future::FusedFuture};
use tracing::Instrument;

use super::connections::{self, LimitedListener};
use super::{Application, LoggingError, telemetry};
use crate::config::dotenv;
use crate::console::markup::clean;
use crate::console::signals::stopping_signals;
use crate::console::{CommandsInternals as _, Console, ConsoleInternals as _};
use crate::context::{App, Context, Internals};
use crate::errors::panic;

impl Application {
    /// Run the console command given on the command line, or serve the application when there's
    /// no command.
    ///
    /// Besides the commands that the application and its providers register, the framework's own
    /// commands are built in, such as `serve`, `route:list`, and `key:generate`. The `list` command
    /// shows them all. Commands run in the application's own binary, so they see its routes, as in
    /// `cargo run -- route:list`.
    ///
    /// `run` starts its own async runtime, so call it from a synchronous `main`, outside any
    /// runtime. Inside a runtime, `run` fails with exit status `1`, so use [`serve`](Self::serve)
    /// there instead.
    ///
    /// `run` first loads `.env` into the process's environment, for libraries that read the
    /// environment directly. Call it from `main` before you start threads of your own.
    ///
    /// `run` also installs the application's [logger](Self::init_logging). If a log channel can't
    /// be written, such as a `daily` channel whose directory isn't writable, `run` stops with exit
    /// status `1` rather than run without logs. If a `tracing` subscriber was installed before
    /// `run`, `run` keeps that subscriber.
    ///
    /// Once a command finishes, admitted [background work](crate::task::background) gets up to the
    /// `server` section's `shutdown_timeout` to finish before the process exits. `run` cuts the
    /// work off at that deadline, or on Ctrl+C or `SIGTERM`, and keeps the command's exit code
    /// either way. A second after that, the process exits without waiting for blocking work that's
    /// still running.
    pub fn run(self) -> ExitCode {
        let mut arguments = std::env::args_os();
        let program = arguments.next().unwrap_or_else(|| OsString::from("app"));

        self.run_with(program, arguments.collect())
    }

    fn run_with(self, program: OsString, arguments: Vec<OsString>) -> ExitCode {
        // Fail before exporting `.env`, which is only safe before any runtime thread starts...
        if tokio::runtime::Handle::try_current().is_ok() {
            Console::terminal().error(
                "`Application::run` starts its own async runtime, so call it from a synchronous `fn main`; \
                 inside a runtime, use `Application::serve`",
            );
            return ExitCode::FAILURE;
        }

        // Export `.env` for external libraries before the runtime and logging threads can read it...
        // SAFETY: the check above returned inside a runtime; the runtime and logging threads start later...
        unsafe { dotenv::export(&self.dotenv) };

        let _logs = match self.init_logging() {
            Ok(logs) => Some(logs),
            Err(LoggingError::AlreadyInstalled) => None,
            Err(error) => {
                let error: &(dyn std::error::Error + 'static) = &error;
                let causes = std::iter::successors(Some(error), |cause| cause.source());
                Console::terminal().error(clean(&crate::error::join_causes(causes)));
                return ExitCode::FAILURE;
            }
        };

        let runtime = match tokio::runtime::Runtime::new() {
            Ok(runtime) => runtime,
            Err(error) => {
                Console::terminal().error(format!("failed to start the async runtime: {error}"));
                return ExitCode::FAILURE;
            }
        };

        let mut console = Console::terminal();
        let (interrupted, _) = stopping_signals();
        let code = runtime.block_on(self.run_and_finish(program, arguments, &mut console, interrupted));

        // Blocking work can't be cancelled, so stop waiting for it once its deadline has passed...
        runtime.shutdown_timeout(CLOSING);

        ExitCode::from(code)
    }

    async fn run_and_finish(
        &self,
        program: OsString,
        arguments: Vec<OsString>,
        console: &mut Console,
        interrupted: impl Future<Output = ()>,
    ) -> u8 {
        let code = self.run_command(program, arguments, console).await;
        finish(&self.shared, interrupted).await;
        code
    }

    pub(crate) async fn run_command(
        &self,
        program: OsString,
        mut arguments: Vec<OsString>,
        console: &mut Console,
    ) -> u8 {
        let started = std::time::Instant::now();
        let context = Context::new(Arc::clone(&self.shared), None);
        context
            .clone()
            .run_work(async {
                let result = panic::catch(async {
                    default_to_serve(&mut arguments);
                    let commands = self.shared.part::<crate::console::Commands>();
                    if let Err(error) = self.boot().await {
                        commands.record(program, arguments);
                        return Err(error);
                    }
                    let _ = context.local::<CommandApplication>().0.set(self.clone());
                    let _ = context.local::<crate::console::Invoker>().0.set(self.invoke());
                    let code = commands.run(program, arguments, console).await?;
                    console.ensure_written()?;
                    Ok(code)
                })
                .await;

                let span = crate::console::command_span(&context);
                let code = span.in_scope(|| match result {
                    Ok(code) => {
                        if code != 0 {
                            telemetry::fail(&span, &telemetry::Summary::exit_code(i64::from(code)));
                        }
                        code
                    }
                    Err(error) => {
                        let code = self.command_failed(&error, console);
                        if code != 0 {
                            telemetry::fail(&span, &error);
                        }
                        code
                    }
                });
                if let Some(finish) = context.finish() {
                    finish.instrument(span.clone()).await;
                }
                span.in_scope(|| {
                    span.record("process.exit.code", i64::from(code));
                    tracing::debug!(
                        target: telemetry::COMMAND_TARGET,
                        exit_code = code,
                        duration_ms = telemetry::duration_ms(started.elapsed()),
                        "Command finished",
                    );
                });

                code
            })
            .await
    }

    fn command_failed(&self, error: &crate::Error, console: &mut Console) -> u8 {
        if matches!(
            error.downcast_ref::<crate::console::PromptError>(),
            Some(crate::console::PromptError::Cancelled)
        ) {
            return 130;
        }

        // A console reader that stopped reading, such as `head`, isn't a failure. 141 is SIGPIPE's status...
        if crate::console::OutputClosed::is(error) {
            return 141;
        }

        self.shared.reporter.report_for_console(error);
        console.error(clean(&format!("{error:#}")));
        1
    }

    /// Boot the application, then serve it until Ctrl+C or `SIGTERM` tells it to stop.
    ///
    /// Process managers and containers stop the application with `SIGTERM`. Stopping is graceful.
    /// The server stops accepting connections, and requests in progress get up to the `server`
    /// section's `shutdown_timeout` to finish, so a deploy doesn't cut them off. After that, the
    /// server answers requests that are still running with a `503`, even if the runtime keeps
    /// running other work. A second Ctrl+C or `SIGTERM` cuts the wait short, rather than ending the
    /// process before it stops.
    ///
    /// # Errors
    ///
    /// Returns an error when the application fails to boot, or when the server can't bind its address.
    pub async fn serve(self, address: impl tokio::net::ToSocketAddrs) -> std::io::Result<()> {
        self.serve_with_output(address, &mut Console::terminal()).await
    }

    pub(super) async fn serve_with_output(
        self,
        address: impl tokio::net::ToSocketAddrs,
        console: &mut Console,
    ) -> std::io::Result<()> {
        let shared = Arc::clone(&self.shared);
        let result = async {
            self.check_auth_pages().map_err(std::io::Error::other)?;
            self.boot().await.map_err(std::io::Error::other)?;

            let listener = tokio::net::TcpListener::bind(address).await?;
            let (shutdown, interrupted) = stopping_signals();
            self.serve_on(listener, console, shutdown, interrupted).await
        }
        .await;
        finish(&shared, stopping_signals().0).await;
        result
    }

    async fn serve_on(
        self,
        listener: tokio::net::TcpListener,
        console: &mut Console,
        shutdown: impl Future<Output = ()> + Send + 'static,
        interrupted: impl Future<Output = ()>,
    ) -> std::io::Result<()> {
        let address = listener.local_addr()?;
        let grace = self.config().server.shutdown_timeout;
        let max_connections = self.config().server.max_connections;
        let idle_timeout = self.config().server.idle_timeout;
        let body_timeout = self.config().server.body_timeout;
        let shared = Arc::clone(&self.shared);
        crate::task::ticks::start(
            &Context::new(Arc::clone(&self.shared), None),
            crate::foundation::Host::Server,
        );

        console.info(format!("Server running at `http://{address}`. Press Ctrl+C to stop."));

        let (stopping, stopped) = tokio::sync::oneshot::channel();
        let listener = LimitedListener::new(listener, max_connections);
        let idle = (!idle_timeout.is_zero()).then_some(*idle_timeout);
        let body_timeout = (!body_timeout.is_zero()).then_some(*body_timeout);
        let server = connections::serve(listener, self.router, idle, body_timeout, async move {
            shutdown.await;
            shared.shutdown.begin();
            let _ = stopping.send(());
        });

        let deadline = async {
            if stopped.await.is_ok() {
                console.info(format!("Stopping. Waiting up to {grace} for the work in progress."));
                tokio::select! {
                    () = tokio::time::sleep(*grace) => false,
                    () = interrupted => true,
                }
            } else {
                std::future::pending::<bool>().await
            }
        };

        let mut server = std::pin::pin!(server.fuse());
        tokio::select! {
            result = async {
                let result = server.as_mut().await;
                if result.is_err() { self.shared.shutdown.cut_off(); }
                // Background work and ticks in progress may buffer what the shutdown ticks flush...
                self.shared.shutdown.background_finished().await;
                self.shared.part::<crate::task::ticks::Ticking>().finish(&self.shared).await;
                close_database(&self.shared).await;
                result
            } => result,
            interrupted = deadline => {
                if interrupted {
                    console.warn("Interrupted: stopped with work still in progress.");
                } else {
                    console.warn(format!("Stopped with work still in progress after {grace}."));
                }

                // Connections outlive the server future, so cut off requests before allowing connections to close...
                self.shared.shutdown.cut_off();
                let database = close_database(&self.shared);
                let _ = tokio::time::timeout(CLOSING, async {
                    let connections = async {
                        if !server.is_terminated() { let _ = server.await; }
                    };
                    let _ = tokio::join!(connections, self.shared.shutdown.background_finished(), database);
                }).await;
                Ok(())
            }
        }
    }
}

fn close_database(shared: &App) -> impl Future<Output = ()> + Send + use<> {
    #[cfg(feature = "database")]
    let closing = shared
        .services
        .built::<crate::db::DatabaseManager>()
        .map(|manager| manager.shutdown());
    #[cfg(not(feature = "database"))]
    let _ = shared;
    async move {
        #[cfg(feature = "database")]
        if let Some(closing) = closing {
            closing.await;
        }
    }
}

async fn finish(shared: &Arc<App>, interrupted: impl Future<Output = ()>) {
    if shared.shutdown.is_stopping() {
        return;
    }
    shared.shutdown.begin();

    let grace = shared.config.server.shutdown_timeout;
    let mut deadline = tokio::time::Instant::now() + *grace;
    let finished = tokio::select! {
        biased;
        () = shared.shutdown.background_finished() => true,
        () = tokio::time::sleep_until(deadline) => {
            tracing::warn!(target: telemetry::COMMAND_TARGET, "Cutting off background work still in progress after {grace}");
            false
        }
        () = interrupted => {
            tracing::warn!(target: telemetry::COMMAND_TARGET, "Interrupted: cutting off background work still in progress");
            false
        }
    };

    // A worker's or command's shutdown ticks flush what its jobs and background work buffered...
    let finished = finished
        && tokio::time::timeout_at(deadline, shared.part::<crate::task::ticks::Ticking>().finish(shared))
            .await
            .inspect_err(|_| {
                tracing::warn!(target: telemetry::COMMAND_TARGET, "Cutting off shutdown ticks still running after {grace}");
            })
            .is_ok();

    // Cut-off work ends at its next poll, so let it release connections before the pools close...
    if !finished {
        shared.shutdown.cut_off();
        deadline = tokio::time::Instant::now() + CLOSING;
        let _ = tokio::time::timeout_at(deadline, shared.shutdown.background_finished()).await;
    }

    if tokio::time::timeout_at(deadline, close_database(shared)).await.is_err() {
        tracing::warn!(target: "laravel::db", "Database shutdown deadline expired with connections still checked out");
    }
}

fn default_to_serve(arguments: &mut Vec<OsString>) {
    let input = arguments
        .iter()
        .position(|argument| !crate::console::is_global_option(argument));
    if input.is_none_or(|index| {
        arguments[index].to_str().is_some_and(|argument| {
            argument.starts_with('-') && !matches!(argument, "-h" | "--help" | "-V" | "--version")
        })
    }) {
        arguments.insert(input.unwrap_or(arguments.len()), OsString::from("serve"));
    }
}

const CLOSING: std::time::Duration = std::time::Duration::from_secs(1);

/// The application a command runs in, for a command that takes `&Application`.
#[derive(Default)]
struct CommandApplication(std::sync::OnceLock<Application>);

impl Application {
    /// How a command runs another command in this application, as the scheduler does.
    fn invoke(&self) -> crate::console::Invoke {
        let app = self.clone();

        crate::console::Invoke(Arc::new(move |arguments, console| {
            let app = app.clone();
            Box::pin(async move { app.run_command(OsString::from("app"), arguments, console).await })
        }))
    }

    /// The application of the running command.
    ///
    /// `#[command]` passes this application to a handler that takes `&Application`.
    ///
    /// # Panics
    ///
    /// Panics outside a console command.
    #[doc(hidden)]
    #[must_use]
    #[track_caller]
    pub fn __of_command() -> Self {
        Context::expect("a command's `&Application` argument")
            .local::<CommandApplication>()
            .0
            .get()
            .cloned()
            .expect("a command takes `&Application` only when the application runs it")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::logging::LogChannel;
    use crate::event::{self, Event};
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};
    use tokio::sync::Notify;

    use crate::console::clap;
    use crate::container::Inject;
    use futures_util::future::BoxFuture;

    struct Work(std::sync::Mutex<Option<BoxFuture<'static, crate::Result<()>>>>);

    #[derive(clap::Parser)]
    #[command(name = "work")]
    struct WorkCommand;

    #[crate::console::command]
    impl WorkCommand {
        async fn handle(self, work: Inject<Work>) -> crate::Result<()> {
            let work = work.0.lock().unwrap().take().expect("each test starts its work once");
            crate::task::background(work)?;
            Ok(())
        }
    }

    fn working(
        work: impl Future<Output = crate::Result<()>> + Send + 'static,
    ) -> crate::foundation::ApplicationBuilder {
        let work = Work(std::sync::Mutex::new(Some(Box::pin(work))));
        Application::configure()
            .replace_env(crate::config::Env::default())
            .with_services(|services| {
                services.instance(work);
            })
            .with_commands(|commands, _| {
                commands.add::<WorkCommand>();
            })
    }

    async fn run_and_finish(
        app: &Application,
        command: &str,
        interrupted: impl Future<Output = ()> + Send + 'static,
    ) -> (u8, Duration) {
        let app = app.clone();
        let command = OsString::from(command);
        let started = Instant::now();
        let mut run = tokio::spawn(async move {
            app.run_and_finish("app".into(), vec![command], &mut Console::captured(), interrupted)
                .await
        });
        let result = tokio::time::timeout(Duration::from_secs(5), &mut run).await;
        if result.is_err() {
            run.abort();
        }
        let code = result
            .expect("finishing a command is bounded")
            .expect("finishing did not panic");
        (code, started.elapsed())
    }

    struct Dropped(Arc<AtomicUsize>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_command_waits_for_its_background_work_before_finishing() {
        let finished = Arc::new(AtomicUsize::new(0));
        let app = working({
            let finished = Arc::clone(&finished);
            async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(crate::config().app.name, "Laravel");
                finished.store(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .create();

        let (code, _) = run_and_finish(&app, "work", std::future::pending()).await;

        assert_eq!(code, 0);
        assert_eq!(finished.load(Ordering::SeqCst), 1);
        let error = app
            .scope(async || crate::task::background(async { Ok(()) }))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("shutting down"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn background_failures_are_reported_without_changing_the_exit_code() {
        let reported = Arc::new(std::sync::Mutex::new(Vec::new()));
        let app = working(async {
            tokio::task::yield_now().await;
            Err(anyhow::anyhow!("metrics are down").into())
        })
        .with_errors({
            let reported = Arc::clone(&reported);
            move |errors, _| {
                errors.report_all(move |error| reported.lock().unwrap().push(error.to_string()));
            }
        })
        .create();

        let (code, _) = run_and_finish(&app, "work", std::future::pending()).await;

        assert_eq!(code, 0);
        assert_eq!(*reported.lock().unwrap(), ["metrics are down"]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn hung_background_work_is_cut_off_at_the_deadline_or_when_interrupted() {
        for interrupt in [false, true] {
            let dropped = Arc::new(AtomicUsize::new(0));
            let payload = Dropped(Arc::clone(&dropped));
            let app = working(async move {
                let _payload = payload;
                std::future::pending::<crate::Result<()>>().await
            })
            .with_config(move |config, _| {
                config.server.shutdown_timeout = if interrupt {
                    Duration::from_secs(60).into()
                } else {
                    Duration::from_millis(200).into()
                };
            })
            .create();
            let interrupted = async move {
                if interrupt {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };

            let (code, elapsed) = run_and_finish(&app, "work", interrupted).await;

            assert_eq!(code, 0);
            assert_eq!(dropped.load(Ordering::SeqCst), 1, "cut-off work is dropped");
            assert!(
                elapsed >= Duration::from_millis(100),
                "waits until cut off: {elapsed:?}"
            );
            assert!(elapsed < Duration::from_secs(2), "cuts off promptly: {elapsed:?}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn commands_without_background_work_finish_immediately() {
        let app = Application::configure()
            .replace_env(crate::config::Env::default())
            .with_config(|config, _| config.server.shutdown_timeout = Duration::from_secs(60).into())
            .with_routing(|routing, _| {
                routing.web(|route| {
                    route.get("/", || async { "Home" });
                });
            })
            .create();

        let (code, elapsed) = run_and_finish(&app, "route:list", std::future::pending()).await;

        assert_eq!(code, 0);
        assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
    }

    #[tokio::test]
    async fn commands_end_quietly_once_nothing_reads_their_output() {
        let app = Application::configure()
            .replace_env(crate::config::Env::default())
            .create();

        let mut console = Console::with_closed_stdout();
        let code = app
            .run_command("app".into(), vec!["route:list".into(), "--json".into()], &mut console)
            .await;

        assert_eq!(code, 141);
        assert_eq!(console.into_output().1, "", "nothing is written to stderr");
    }

    #[test]
    fn failures_after_stdout_closes_still_print_their_message() {
        let app = Application::configure()
            .replace_env(crate::config::Env::default())
            .create();
        let mut console = Console::with_closed_stdout();
        console.line("a row nobody reads");

        let failure = crate::Error::from(std::io::Error::other("The import failed."));
        assert_eq!(app.command_failed(&failure, &mut console), 1);
        assert_eq!(console.into_output().1, "The import failed.\n");
    }

    #[test]
    fn other_broken_pipes_are_failures() {
        let app = Application::configure()
            .replace_env(crate::config::Env::default())
            .create();
        let mut console = Console::captured();
        let child = std::io::Error::from(std::io::ErrorKind::BrokenPipe);

        assert_eq!(app.command_failed(&crate::Error::from(child), &mut console), 1);
        assert!(console.into_output().1.to_lowercase().contains("broken pipe"));
    }

    #[test]
    fn a_builder_whose_application_cant_start_exits_with_a_failure() {
        let code = Application::configure()
            .replace_env(crate::config::Env::from_iter([("APP_DEBUG", "maybe")]))
            .run();

        assert_eq!(code, ExitCode::FAILURE);
    }

    #[test]
    fn the_process_stops_when_its_log_files_cant_be_written() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("base");
        std::fs::write(&file, "").unwrap();
        let app = Application::configure()
            .replace_env(crate::config::Env::default())
            .with_config(move |config, _| {
                config.app.base_path = file;
                config.logging.channels = vec![LogChannel::stderr(), LogChannel::daily()];
            })
            .create();

        let code = app.run_with("app".into(), vec!["route:list".into()]);

        assert_eq!(code, ExitCode::FAILURE);
    }

    #[derive(clap::Parser)]
    #[command(name = "block")]
    struct BlockCommand;

    #[crate::console::command]
    impl BlockCommand {
        async fn handle(self) {
            drop(tokio::task::spawn_blocking(|| {
                loop {
                    std::thread::park();
                }
            }));
        }
    }

    #[test]
    fn the_process_exits_without_waiting_for_blocking_work_that_never_returns() {
        if std::env::var_os("LARAVEL_TEST_BLOCKING_EXIT").is_some() {
            std::thread::spawn(|| {
                std::thread::sleep(Duration::from_secs(30));
                std::process::exit(101);
            });
            let app = Application::configure()
                .replace_env(crate::config::Env::default())
                .with_config(|config, _| config.logging.channels = Vec::new())
                .with_commands(|commands, _| {
                    commands.add::<BlockCommand>();
                })
                .create();
            assert_eq!(app.run_with("app".into(), vec!["block".into()]), ExitCode::SUCCESS);
            return;
        }

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "foundation::console::tests::the_process_exits_without_waiting_for_blocking_work_that_never_returns",
            ])
            .env("LARAVEL_TEST_BLOCKING_EXIT", "1")
            .output()
            .unwrap();

        assert!(output.status.success(), "{output:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn nested_and_test_commands_leave_background_work_running() {
        let release = Arc::new(Notify::new());
        let finished = Arc::new(AtomicUsize::new(0));
        let app = working({
            let release = Arc::clone(&release);
            let finished = Arc::clone(&finished);
            async move {
                release.notified().await;
                finished.store(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .create();

        let code = tokio::time::timeout(
            Duration::from_secs(5),
            app.run_command("app".into(), vec!["work".into()], &mut Console::captured()),
        )
        .await
        .expect("nested commands do not wait for background work");

        assert_eq!(code, 0);
        assert_eq!(finished.load(Ordering::SeqCst), 0);
        assert!(!app.shared.shutdown.is_stopping());
        release.notify_one();
    }

    #[cfg(feature = "database-sqlite")]
    #[tokio::test]
    async fn server_drains_database_work_before_closing_pools_and_bounds_external_leases() -> crate::Result<()> {
        use crate::config::database::ConnectionConfig;
        use crate::db::{DatabaseError, DatabaseManager};

        for held_lease in [false, true] {
            let app = Application::configure()
                .replace_env(crate::config::Env::default())
                .with_config(|config, _| {
                    config.server.shutdown_timeout = Duration::from_millis(200).into();
                    config
                        .database
                        .connections
                        .insert("sqlite".into(), ConnectionConfig::new("sqlite::memory:"));
                    config.database.default = "sqlite".into();
                })
                .create();
            let manager = app.resolve::<DatabaseManager>().await;
            let connection = manager.default_connection()?;
            let lease = if held_lease {
                Some(connection.begin().await?)
            } else {
                None
            };
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let finished = Arc::new(AtomicUsize::new(0));
            app.scope({
                let connection = connection.clone();
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                let finished = Arc::clone(&finished);
                async move || {
                    crate::task::background(async move {
                        let mut tx = connection.begin().await?;
                        entered.notify_one();
                        release.notified().await;
                        assert_eq!(tx.query("SELECT 42").scalar::<i64>().await?, Some(42));
                        tx.commit().await?;
                        assert_eq!(connection.query("SELECT 17").scalar::<i64>().await?, Some(17));
                        finished.store(1, Ordering::SeqCst);
                        Ok(())
                    })
                }
            })
            .await?;
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .unwrap();
            let observer = app.clone();
            let (_, stop, server) = serving(app).await;
            stop.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(5), observer.shared.shutdown.begun())
                .await
                .unwrap();
            assert_eq!(
                connection.query("SELECT 1").scalar::<i64>().await?,
                Some(1),
                "in-flight work may still acquire database connections"
            );
            release.notify_one();
            stopped(server).await?;
            assert_eq!(finished.load(Ordering::SeqCst), 1);
            let after_stop = connection.query("SELECT 1").scalar::<i64>().await.unwrap_err();
            assert!(matches!(
                after_stop.downcast_ref::<DatabaseError>(),
                Some(DatabaseError::PoolClosed)
            ));
            drop(lease);
            tokio::time::timeout(Duration::from_secs(5), manager.shutdown())
                .await
                .unwrap();
        }
        Ok(())
    }

    #[cfg(feature = "database-sqlite")]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_command_closes_database_pools_after_its_background_work() -> crate::Result<()> {
        use crate::config::database::ConnectionConfig;
        use crate::db::{DatabaseError, DatabaseManager};

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let finished = Arc::new(AtomicUsize::new(0));
        let app = working({
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            let finished = Arc::clone(&finished);
            async move {
                let connection = crate::resolve::<DatabaseManager>().await?.default_connection()?;
                let mut tx = connection.begin().await?;
                entered.notify_one();
                release.notified().await;
                assert_eq!(tx.query("SELECT 42").scalar::<i64>().await?, Some(42));
                tx.commit().await?;
                assert_eq!(connection.query("SELECT 17").scalar::<i64>().await?, Some(17));
                finished.store(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .with_config(|config, _| {
            config
                .database
                .connections
                .insert("sqlite".into(), ConnectionConfig::new("sqlite::memory:"));
            config.database.default = "sqlite".into();
        })
        .create();
        let connection = app.resolve::<DatabaseManager>().await.default_connection()?;

        let finishing = run_and_finish(&app, "work", std::future::pending());
        let ((code, _), ()) = tokio::join!(finishing, async {
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), app.shared.shutdown.begun())
                .await
                .unwrap();
            assert_eq!(
                connection.query("SELECT 1").scalar::<i64>().await.unwrap(),
                Some(1),
                "background work may still acquire database connections"
            );
            release.notify_one();
        });

        assert_eq!(code, 0);
        assert_eq!(finished.load(Ordering::SeqCst), 1);
        let after_stop = connection.query("SELECT 1").scalar::<i64>().await.unwrap_err();
        assert!(matches!(
            after_stop.downcast_ref::<DatabaseError>(),
            Some(DatabaseError::PoolClosed)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn an_idle_server_waits_for_background_work_then_enforces_its_deadline() {
        for (complete, event) in [(true, true), (false, true), (true, false), (false, false)] {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let dropped = Arc::new(AtomicUsize::new(0));
            let app = Application::configure()
                .replace_env(crate::config::Env::default())
                .with_config(|config, _| {
                    config.server.shutdown_timeout = Duration::from_millis(200).into();
                })
                .with_events({
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    move |events, _| {
                        events.listen(move |event: Event<Dropped>| {
                            let entered = Arc::clone(&entered);
                            let release = Arc::clone(&release);
                            async move {
                                entered.notify_one();
                                release.notified().await;
                                drop(event);
                            }
                        });
                    }
                })
                .create();
            app.scope(async || {
                let payload = Dropped(Arc::clone(&dropped));
                if event {
                    event::dispatch_background(payload).unwrap();
                } else {
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    crate::task::background(async move {
                        entered.notify_one();
                        release.notified().await;
                        drop(payload);
                        Ok(())
                    })
                    .unwrap();
                }
            })
            .await;
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .unwrap();
            let observer = app.clone();
            let (_, stop, server) = serving(app).await;
            stop.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(5), observer.shared.shutdown.begun())
                .await
                .unwrap();
            let error = observer
                .scope(async || crate::task::background(async { Ok(()) }))
                .await
                .unwrap_err();
            assert!(error.to_string().contains("shutting down"));
            assert!(!server.is_finished(), "background work holds the idle server open");
            if complete {
                release.notify_one();
            }
            stopped(server).await.unwrap();
            assert_eq!(dropped.load(Ordering::SeqCst), 1);
        }
    }

    async fn serving(
        app: Application,
    ) -> (
        SocketAddr,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<std::io::Result<()>>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            app.serve_on(
                listener,
                &mut Console::captured(),
                async {
                    let _ = stopped.await;
                },
                std::future::pending(),
            )
            .await
        });
        (address, stop, server)
    }

    async fn stopped(mut server: tokio::task::JoinHandle<std::io::Result<()>>) -> std::io::Result<()> {
        let result = tokio::time::timeout(Duration::from_secs(5), &mut server).await;
        if result.is_err() {
            server.abort();
        }
        result.expect("shutdown is bounded").expect("server did not panic")
    }

    #[tokio::test]
    async fn connections_past_the_limit_wait_until_an_open_one_closes() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        async fn request(address: SocketAddr) -> tokio::net::TcpStream {
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream
                .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            stream
        }

        async fn status_line(stream: &mut tokio::net::TcpStream, wait: Duration) -> Option<String> {
            let mut buffer = [0; 12];
            tokio::time::timeout(wait, stream.read_exact(&mut buffer))
                .await
                .ok()?
                .unwrap();
            Some(String::from_utf8_lossy(&buffer).into_owned())
        }

        for (max, waits) in [(1, true), (0, false)] {
            let app = Application::configure()
                .replace_env(crate::config::Env::default())
                .with_config(move |config, _| config.server.max_connections = max)
                .create();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (stop, shutdown) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                app.serve_on(
                    listener,
                    &mut Console::captured(),
                    async {
                        let _ = shutdown.await;
                    },
                    std::future::pending(),
                )
                .await
            });

            // The first connection stays open after its response, as a keep-alive connection does...
            let mut first = request(address).await;
            let status = status_line(&mut first, Duration::from_secs(5)).await;
            assert_eq!(status.as_deref(), Some("HTTP/1.1 404"));

            let mut second = request(address).await;
            let early = status_line(&mut second, Duration::from_millis(300)).await;
            assert_eq!(early.is_none(), waits, "max_connections = {max}");

            if waits {
                drop(first);
                let status = status_line(&mut second, Duration::from_secs(5)).await;
                assert_eq!(status.as_deref(), Some("HTTP/1.1 404"));
            }

            drop(second);
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }
    }

    mod idle_timeout {
        use super::*;
        use crate::http::Request;
        use crate::http::sse::EventStream;
        use hyper_util::rt::TokioIo;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use tokio::net::TcpStream;

        const IDLE: Duration = Duration::from_millis(200);
        const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";

        fn app(idle: Duration, max_connections: usize) -> Application {
            app_noting(idle, max_connections, Arc::default())
        }

        fn app_noting(idle: Duration, max_connections: usize, entered: Arc<Notify>) -> Application {
            Application::configure()
                .replace_env(crate::config::Env::from_iter([("APP_KEY", "")]))
                .with_config(move |config, _| {
                    config.server.idle_timeout = idle.into();
                    config.server.max_connections = max_connections;
                })
                .with_routing(|routing, _| {
                    routing.api_prefix("");
                    routing.api(|route| {
                        route.get("/", || async { "Home" });
                        route.get("/slow", move || {
                            let entered = Arc::clone(&entered);
                            async move {
                                entered.notify_one();
                                tokio::time::sleep(Duration::from_millis(600)).await;
                                "Slow"
                            }
                        });
                        route.get("/ip", |request: Request| async move { request.ip().to_string() });
                        route.get("/stream", || async {
                            EventStream::channel(async |events| {
                                events.send("ping").await?;
                                tokio::time::sleep(Duration::from_secs(30)).await;
                                Ok(())
                            })
                        });
                        route.get("/upgrade", |mut request: Request| async move {
                            let upgrade = request
                                .extensions_mut()
                                .remove::<hyper::upgrade::OnUpgrade>()
                                .expect("the request can be upgraded");
                            tokio::spawn(async move {
                                let (mut reader, mut writer) = tokio::io::split(TokioIo::new(upgrade.await.unwrap()));
                                let _ = tokio::io::copy(&mut reader, &mut writer).await;
                            });
                            http::Response::builder()
                                .status(101)
                                .header("connection", "upgrade")
                                .header("upgrade", "test")
                                .body(axum::body::Body::empty())
                                .unwrap()
                        });
                    });
                })
                .create()
        }

        async fn connect(address: SocketAddr, request: &[u8]) -> TcpStream {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream.write_all(request).await.unwrap();
            stream
        }

        async fn until_closed(stream: &mut TcpStream) -> Vec<u8> {
            let mut received = Vec::new();
            let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut received))
                .await
                .expect("the server closes the connection");
            received
        }

        async fn closed_after(address: SocketAddr, request: &[u8]) -> (Duration, Vec<u8>) {
            let started = Instant::now();
            let received = until_closed(&mut connect(address, request).await).await;
            (started.elapsed(), received)
        }

        async fn until_received(stream: &mut TcpStream, text: &str) -> String {
            let mut received = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), async {
                while !String::from_utf8_lossy(&received).contains(text) {
                    let mut chunk = [0; 512];
                    let read = stream.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0, "the connection closed before `{text}` arrived");
                    received.extend_from_slice(&chunk[..read]);
                }
            })
            .await
            .unwrap_or_else(|_| panic!("`{text}` did not arrive"));
            String::from_utf8_lossy(&received).into_owned()
        }

        async fn stays_open(stream: &mut TcpStream) -> bool {
            tokio::time::timeout(Duration::from_millis(600), async {
                let mut chunk = [0; 512];
                while matches!(stream.read(&mut chunk).await, Ok(read) if read > 0) {}
            })
            .await
            .is_err()
        }

        fn around_the_timeout(elapsed: Duration) {
            assert!(elapsed >= Duration::from_millis(150), "{elapsed:?}");
            assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
        }

        async fn stop(stop: tokio::sync::oneshot::Sender<()>, server: tokio::task::JoinHandle<std::io::Result<()>>) {
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn a_connection_that_never_finishes_its_request_head_is_closed() {
            let (address, stopper, server) = serving(app(IDLE, 0)).await;

            for sent in [&b""[..], b"GET / HTTP/1.1\r\nHost: localhost\r\n"] {
                let (elapsed, received) = closed_after(address, sent).await;

                around_the_timeout(elapsed);
                assert!(received.is_empty());
            }
            stop(stopper, server).await;
        }

        #[tokio::test]
        async fn headers_that_trickle_in_are_cut_off_at_the_timeout_in_total() {
            let (address, stopper, server) = serving(app(IDLE, 0)).await;

            let started = Instant::now();
            let mut stream = connect(address, b"").await;
            for byte in REQUEST.iter().take(REQUEST.len() - 4) {
                if stream.write_all(&[*byte]).await.is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let received = until_closed(&mut stream).await;
            let elapsed = started.elapsed();

            around_the_timeout(elapsed);
            assert!(elapsed < Duration::from_millis(1200), "{elapsed:?}");
            assert!(received.is_empty());
            stop(stopper, server).await;
        }

        #[tokio::test]
        async fn a_keep_alive_connection_is_closed_once_it_sits_idle() {
            let (address, stopper, server) = serving(app(IDLE, 0)).await;

            let (elapsed, received) = closed_after(address, REQUEST).await;

            around_the_timeout(elapsed);
            assert!(received.starts_with(b"HTTP/1.1 200"), "{received:?}");
            stop(stopper, server).await;
        }

        #[tokio::test]
        async fn a_handler_may_take_longer_than_the_timeout() {
            let (address, stopper, server) = serving(app(IDLE, 0)).await;

            let mut stream = connect(address, b"GET /slow HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
            let started = Instant::now();
            let response = until_received(&mut stream, "Slow").await;

            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            assert!(started.elapsed() >= Duration::from_millis(600));
            stop(stopper, server).await;
        }

        #[tokio::test]
        async fn event_streams_and_upgraded_connections_outlive_the_timeout() {
            let (address, stopper, server) = serving(app(IDLE, 0)).await;

            let mut events = connect(address, b"GET /stream HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
            until_received(&mut events, "ping").await;
            assert!(stays_open(&mut events).await, "the event stream stays open");

            let mut upgraded = connect(
                address,
                b"GET /upgrade HTTP/1.1\r\nHost: localhost\r\nConnection: upgrade\r\nUpgrade: test\r\n\r\n",
            )
            .await;
            until_received(&mut upgraded, "\r\n\r\n").await;
            tokio::time::sleep(Duration::from_millis(600)).await;
            upgraded.write_all(b"x").await.unwrap();
            let echoed = tokio::time::timeout(Duration::from_secs(5), upgraded.read_u8())
                .await
                .expect("the upgraded connection answers");
            assert_eq!(echoed.unwrap(), b'x');

            drop((events, upgraded));
            stop(stopper, server).await;
        }

        #[tokio::test]
        async fn a_silent_connection_no_longer_holds_the_only_place_under_the_limit() {
            let (address, stopper, server) = serving(app(IDLE, 1)).await;

            let started = Instant::now();
            let _silent = connect(address, b"").await;
            let response = until_received(&mut connect(address, REQUEST).await, "Home").await;

            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            around_the_timeout(started.elapsed());
            stop(stopper, server).await;
        }

        #[tokio::test]
        async fn a_timeout_of_zero_waits_for_silent_connections_forever() {
            let (address, stopper, server) = serving(app(Duration::ZERO, 1)).await;

            let mut silent = connect(address, b"").await;
            assert!(stays_open(&mut silent).await, "the silent connection stays open");

            let mut waiting = connect(address, REQUEST).await;
            assert!(
                stays_open(&mut waiting).await,
                "the silent connection holds the only place"
            );

            drop(silent);
            until_received(&mut waiting, "Home").await;
            drop(waiting);
            stop(stopper, server).await;
        }

        #[tokio::test]
        async fn requests_served_by_the_server_know_their_peer() {
            let (address, stopper, server) = serving(app(IDLE, 0)).await;

            let mut stream = connect(
                address,
                b"GET /ip HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            .await;
            let received = until_closed(&mut stream).await;

            let response = String::from_utf8_lossy(&received);
            assert!(response.ends_with("127.0.0.1"), "{response}");
            stop(stopper, server).await;
        }

        #[tokio::test]
        async fn a_timeout_too_long_to_count_does_not_stop_the_server_answering() {
            let (address, stopper, server) = serving(app(Duration::from_secs(u64::MAX), 0)).await;

            let response = until_received(&mut connect(address, REQUEST).await, "Home").await;

            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            stop(stopper, server).await;
        }

        #[tokio::test]
        async fn stopping_finishes_requests_in_flight_and_ignores_silent_connections() {
            let entered = Arc::new(Notify::new());
            let (address, stopper, server) =
                serving(app_noting(Duration::from_secs(75), 0, Arc::clone(&entered))).await;

            let _silent = connect(address, b"").await;
            let mut running = connect(address, b"GET /slow HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .expect("the request reaches its handler");
            let stopping = Instant::now();
            stopper.send(()).unwrap();

            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!server.is_finished(), "the server waits for the request in flight");
            let response = until_received(&mut running, "Slow").await;
            stopped(server).await.unwrap();

            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            assert!(stopping.elapsed() < Duration::from_secs(2), "{:?}", stopping.elapsed());
        }
    }

    mod body_timeout {
        use super::*;
        use crate::http::Request;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use tokio::net::TcpStream;

        fn app(timeout: Duration) -> Application {
            Application::configure()
                .replace_env(crate::config::Env::from_iter([("APP_KEY", "")]))
                .with_config(move |config, _| config.server.body_timeout = timeout.into())
                .with_routing(|routing, _| {
                    routing.api_prefix("");
                    routing.api(|route| {
                        route.post("/ignore", || async { "ignored" });
                        route.post("/read", |mut request: Request| async move {
                            request.load_input().await?;
                            tokio::time::sleep(Duration::from_millis(300)).await;
                            Ok::<_, crate::Error>("read")
                        });
                        route
                            .post("/hurried", |_request: Request| async { "read" })
                            .middleware(crate::http::middleware::Timeout::after(Duration::from_millis(300)));
                        route.post("/late", |body: axum::body::Body| async move {
                            tokio::time::sleep(Duration::from_millis(300)).await;
                            axum::body::to_bytes(body, usize::MAX)
                                .await
                                .map(|_| "read")
                                .map_err(|_| crate::abort(400))
                        });
                    });
                })
                .create()
        }

        async fn connect(address: SocketAddr, request: &[u8]) -> TcpStream {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream.write_all(request).await.unwrap();
            stream
        }

        async fn status_line(stream: &mut TcpStream, wait: Duration) -> Option<String> {
            let mut buffer = [0; 12];
            tokio::time::timeout(wait, stream.read_exact(&mut buffer))
                .await
                .ok()?
                .ok()?;
            Some(String::from_utf8_lossy(&buffer).into_owned())
        }

        async fn until_closed(stream: &mut TcpStream, wait: Duration) -> String {
            let mut received = Vec::new();
            let _ = tokio::time::timeout(wait, stream.read_to_end(&mut received))
                .await
                .expect("the server closes the connection");
            String::from_utf8_lossy(&received).into_owned()
        }

        #[tokio::test]
        async fn a_response_doesnt_wait_for_a_body_that_never_arrives() {
            let (address, stop, server) = serving(app(Duration::from_secs(60))).await;

            let mut stream = connect(
                address,
                b"POST /ignore HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n",
            )
            .await;
            let response = until_closed(&mut stream, Duration::from_secs(5)).await;

            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            assert!(response.ends_with("ignored"), "{response}");
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn a_body_that_stops_arriving_fails_with_408() {
            let (address, stop, server) = serving(app(Duration::from_millis(200))).await;

            let started = Instant::now();
            let mut stream = connect(
                address,
                b"POST /read HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n{\"a\"",
            )
            .await;
            let response = until_closed(&mut stream, Duration::from_secs(5)).await;

            assert!(response.starts_with("HTTP/1.1 408"), "{response}");
            assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn the_wait_starts_when_the_handler_reads_the_body() {
            let (address, stop, server) = serving(app(Duration::from_millis(200))).await;

            let mut stream = connect(
                address,
                b"POST /late HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 8\r\n\r\n",
            )
            .await;
            tokio::time::sleep(Duration::from_millis(350)).await;
            stream.write_all(b"{\"a\":1}\n").await.unwrap();
            let status = status_line(&mut stream, Duration::from_secs(5)).await;

            assert_eq!(status.as_deref(), Some("HTTP/1.1 200"));
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn an_upload_that_stops_arriving_fails_with_408() {
            let (address, stop, server) = serving(app(Duration::from_millis(200))).await;

            let mut stream = connect(
                address,
                b"POST /read HTTP/1.1\r\nHost: localhost\r\nContent-Type: multipart/form-data; boundary=b\r\nContent-Length: 1000\r\n\r\n--b\r\nContent-Disposition: form-data; name=\"photo\"; filename=\"a.jpg\"\r\n\r\nabc",
            )
            .await;
            let response = until_closed(&mut stream, Duration::from_secs(5)).await;

            assert!(response.starts_with("HTTP/1.1 408"), "{response}");
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn an_upload_that_trickles_in_fails_with_408() {
            let (address, stop, server) = serving(app(Duration::from_millis(300))).await;

            let stream = connect(
                address,
                b"POST /read HTTP/1.1\r\nHost: localhost\r\nContent-Type: multipart/form-data; boundary=b\r\nContent-Length: 1000\r\n\r\n--b\r\nContent-Disposition: form-data; name=\"photo\"; filename=\"a.jpg\"\r\n\r\n",
            )
            .await;
            let (mut reader, mut writer) = stream.into_split();
            let trickle = tokio::spawn(async move {
                for _ in 0..1000 {
                    if writer.write_all(b"a").await.is_err() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
            let mut buffer = [0; 12];
            tokio::time::timeout(Duration::from_secs(5), reader.read_exact(&mut buffer))
                .await
                .expect("the server answers a trickling upload")
                .unwrap();

            assert_eq!(&buffer, b"HTTP/1.1 408");
            trickle.abort();
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn a_slow_body_that_keeps_arriving_is_read() {
            let (address, stop, server) = serving(app(Duration::from_millis(300))).await;

            let body = format!("{{\"a\":\"{}\"}}", "a".repeat(48 * 1024));
            let (first, rest) = body.as_bytes().split_at(24 * 1024);
            let request = format!(
                "POST /read HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            let mut stream = connect(address, request.as_bytes()).await;
            for chunk in [first, rest] {
                tokio::time::sleep(Duration::from_millis(200)).await;
                stream.write_all(chunk).await.unwrap();
            }
            let status = status_line(&mut stream, Duration::from_secs(5)).await;

            assert_eq!(status.as_deref(), Some("HTTP/1.1 200"));
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn spoofing_methods_waits_for_a_form_only_so_long_in_all() {
            let (address, stop, server) = serving(app(Duration::from_millis(300))).await;

            let stream = connect(
                address,
                b"POST /ignore HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: 1048576\r\n\r\n",
            )
            .await;
            let (mut reader, mut writer) = stream.into_split();
            let trickle = tokio::spawn(async move {
                for _ in 0..128 {
                    if writer.write_all(&[b'a'; 8192]).await.is_err() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
            let mut buffer = [0; 12];
            tokio::time::timeout(Duration::from_secs(5), reader.read_exact(&mut buffer))
                .await
                .expect("the server answers a trickling form")
                .unwrap();

            assert_eq!(&buffer, b"HTTP/1.1 408");
            trickle.abort();
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn a_client_waiting_to_send_its_body_is_answered_at_once() {
            let (address, stop, server) = serving(app(Duration::from_secs(60))).await;

            let mut stream = connect(
                address,
                b"POST /ignore HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\nContent-Length: 10\r\n\r\n",
            )
            .await;
            let status = status_line(&mut stream, Duration::from_secs(2)).await;

            assert_eq!(status.as_deref(), Some("HTTP/1.1 200"));
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn bodies_that_arrive_keep_the_connection_open() {
            let (address, stop, server) = serving(app(Duration::from_millis(100))).await;

            let mut stream = TcpStream::connect(address).await.unwrap();
            for path in ["/read", "/ignore", "/read"] {
                let request = format!(
                    "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 8\r\n\r\n{{\"a\":1}}\n"
                );
                stream.write_all(request.as_bytes()).await.unwrap();
                let mut received = Vec::new();
                let expected = if path == "/read" { "read" } else { "ignored" };
                tokio::time::timeout(Duration::from_secs(5), async {
                    while !String::from_utf8_lossy(&received).ends_with(expected) {
                        let mut chunk = [0; 512];
                        let read = stream.read(&mut chunk).await.unwrap();
                        assert_ne!(read, 0, "the connection closed after POST {path}");
                        received.extend_from_slice(&chunk[..read]);
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("POST {path} wasn't answered"));

                let response = String::from_utf8_lossy(&received);
                assert!(response.starts_with("HTTP/1.1 200"), "POST {path}: {response}");
            }

            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn without_a_body_timeout_the_routes_timeout_still_ends_a_stalled_body() {
            let (address, stop, server) = serving(app(Duration::ZERO)).await;

            let mut stream = connect(
                address,
                b"POST /hurried HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n{\"a\"",
            )
            .await;
            let status = status_line(&mut stream, Duration::from_secs(5)).await;

            assert_eq!(status.as_deref(), Some("HTTP/1.1 503"));
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn a_zero_body_timeout_waits_for_the_body() {
            let (address, stop, server) = serving(app(Duration::ZERO)).await;

            let mut stream = connect(
                address,
                b"POST /read HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n{\"a\"",
            )
            .await;
            let early = status_line(&mut stream, Duration::from_millis(500)).await;

            assert_eq!(early, None);
            stream.write_all(b":1}\n\n\n").await.unwrap();
            let status = status_line(&mut stream, Duration::from_secs(5)).await;
            assert_eq!(status.as_deref(), Some("HTTP/1.1 200"));
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn a_huge_body_timeout_still_reads_the_body() {
            let (address, stop, server) = serving(app(Duration::MAX)).await;

            let mut stream = connect(
                address,
                b"POST /read HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n{\"a\"",
            )
            .await;
            stream.write_all(b":1}\n\n\n").await.unwrap();

            let status = status_line(&mut stream, Duration::from_secs(5)).await;
            assert_eq!(status.as_deref(), Some("HTTP/1.1 200"));
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn a_stalled_multipart_post_fails_with_408_before_routing() {
            let (address, stop, server) = serving(app(Duration::from_millis(200))).await;

            for path in ["/ignore", "/nonexistent"] {
                let request = format!(
                    "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: multipart/form-data; boundary=b\r\nContent-Length: 1000\r\n\r\n"
                );
                let mut stream = connect(address, request.as_bytes()).await;
                let response = until_closed(&mut stream, Duration::from_secs(5)).await;

                assert!(response.starts_with("HTTP/1.1 408"), "POST {path}: {response}");
            }

            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        fn web_app(timeout: Duration) -> Application {
            Application::configure()
                .replace_env(crate::config::Env::from_iter([("APP_KEY", "")]))
                .with_config(move |config, _| {
                    config.app.key = Some(crate::crypt::Encrypter::generate_key(crate::crypt::Cipher::Aes256Cbc));
                    config.session.driver = crate::config::session::Driver::Memory;
                    config.server.body_timeout = timeout.into();
                })
                .with_routing(|routing, _| {
                    routing.web(|route| {
                        route.post("/submit", || async { "ok" });
                        route
                            .put("/upload", || async { "ok" })
                            .middleware(crate::http::middleware::LimitUploads::none());
                    });
                })
                .create()
        }

        #[tokio::test]
        async fn csrf_peeking_a_stalled_multipart_body_fails_with_408() {
            let (address, stop, server) = serving(web_app(Duration::from_millis(200))).await;

            let mut stream = connect(
                address,
                b"PUT /upload HTTP/1.1\r\nHost: localhost\r\nContent-Type: multipart/form-data; boundary=b\r\nContent-Length: 1000\r\n\r\n--b\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\n",
            )
            .await;
            let response = until_closed(&mut stream, Duration::from_secs(5)).await;

            assert!(response.starts_with("HTTP/1.1 408"), "{response}");
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn csrf_waits_for_a_trickled_body_only_so_long_in_all() {
            let (address, stop, server) = serving(web_app(Duration::from_millis(300))).await;

            let stream = connect(
                address,
                b"POST /submit HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 1048576\r\n\r\n",
            )
            .await;
            let (mut reader, mut writer) = stream.into_split();
            let trickle = tokio::spawn(async move {
                for _ in 0..128 {
                    if writer.write_all(&[b' '; 8192]).await.is_err() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
            let mut buffer = [0; 12];
            tokio::time::timeout(Duration::from_secs(5), reader.read_exact(&mut buffer))
                .await
                .expect("the server answers a trickling body")
                .unwrap();

            assert_eq!(&buffer, b"HTTP/1.1 408");
            trickle.abort();
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }

        #[tokio::test]
        async fn a_stalled_signed_upload_fails_with_408_and_stores_nothing() {
            let root = tempfile::tempdir().unwrap();
            let root_path = root.path().to_owned();
            let app = Application::configure()
                .replace_env(crate::config::Env::from_iter([("APP_KEY", "")]))
                .with_config(move |config, _| {
                    config.app.key = Some(crate::crypt::Encrypter::generate_key(crate::crypt::Cipher::Aes256Cbc));
                    config.app.url = "http://localhost".into();
                    config.server.body_timeout = Duration::from_millis(200).into();
                    config.filesystems.add_disk(
                        "local",
                        crate::config::filesystems::LocalDisk::new(root_path.to_str().unwrap()).mount("/media/private"),
                    );
                })
                .create();
            let upload = app
                .scope(async || {
                    crate::storage::disk("local")
                        .unwrap()
                        .temporary_upload_url("stalled.txt", Duration::from_secs(60))
                        .await
                        .unwrap()
                })
                .await;
            let path = upload.url.strip_prefix("http://localhost").unwrap().to_owned();
            let (address, stop, server) = serving(app).await;

            let request = format!("PUT {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\nabc");
            let mut stream = connect(address, request.as_bytes()).await;
            let response = until_closed(&mut stream, Duration::from_secs(5)).await;

            assert!(response.starts_with("HTTP/1.1 408"), "{response}");
            assert!(!root.path().join("stalled.txt").exists());
            stop.send(()).unwrap();
            stopped(server).await.unwrap();
        }
    }

    #[tokio::test]
    async fn serving_repeats_ticks_through_failures_then_runs_shutdown_ticks_once() {
        use crate::time::ToSpan;

        struct Ticked(AtomicUsize);
        let reported = Arc::new(AtomicUsize::new(0));
        let flushed = Arc::new(AtomicUsize::new(0));
        let app = Application::configure()
            .replace_env(crate::config::Env::default())
            .with_services(|services| {
                services.instance(Ticked(AtomicUsize::new(0)));
            })
            .with_errors({
                let reported = Arc::clone(&reported);
                move |errors, _| {
                    errors.report_all(move |error| {
                        assert!(error.to_string().contains("tick error"));
                        assert_eq!(
                            crate::context::get::<String>("job").as_deref(),
                            Some("count"),
                            "reported in the tick's context"
                        );
                        reported.fetch_add(1, Ordering::SeqCst);
                    });
                }
            })
            .with_ticks({
                let flushed = Arc::clone(&flushed);
                move |ticks, _| {
                    ticks
                        .every(20.milliseconds(), |ticked: Inject<Ticked>| async move {
                            crate::context::add("job", "count");
                            ticked.0.fetch_add(1, Ordering::SeqCst);
                            Err::<(), _>(crate::error::fail("tick error"))
                        })
                        .immediately();
                    ticks
                        .every(1.hour(), move || {
                            let flushed = Arc::clone(&flushed);
                            async move {
                                flushed.fetch_add(1, Ordering::SeqCst);
                            }
                        })
                        .run_on_shutdown();
                }
            })
            .create();
        let ticked = app.resolve::<Ticked>().await;
        let (_, stop, server) = serving(app).await;

        tokio::time::timeout(Duration::from_secs(5), async {
            while reported.load(Ordering::SeqCst) < 3 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("failing ticks keep repeating");
        assert_eq!(flushed.load(Ordering::SeqCst), 0);
        stop.send(()).unwrap();
        stopped(server).await.unwrap();
        assert_eq!(flushed.load(Ordering::SeqCst), 1);

        let total = ticked.0.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(ticked.0.load(Ordering::SeqCst), total, "ticks stop with the server");
    }

    #[tokio::test]
    async fn only_the_isolated_command_that_takes_the_lock_starts_ticks() {
        #[derive(clap::Parser)]
        #[command(name = "watch")]
        struct Watch {
            #[arg(long)]
            probe: bool,
        }

        #[crate::console::command(isolated, isolated_exit_code = 8, with_ticks)]
        impl Watch {
            async fn handle(self, app: &Application) -> u8 {
                if self.probe {
                    return app
                        .run_command(
                            "app".into(),
                            vec!["watch".into(), "-q".into()],
                            &mut Console::terminal(),
                        )
                        .await;
                }
                0
            }
        }

        let app = Application::configure()
            .replace_env(crate::config::Env::default())
            .with_commands(|commands, _| {
                commands.add::<Watch>();
            })
            .create();
        let code = app
            .run_command(
                "app".into(),
                vec!["watch".into(), "--probe".into()],
                &mut Console::captured(),
            )
            .await;
        assert_eq!(code, 8);
        assert!(app.host().is_none());

        let code = app
            .run_and_finish(
                "app".into(),
                vec!["watch".into()],
                &mut Console::terminal(),
                std::future::pending(),
            )
            .await;
        assert_eq!(code, 0);
        assert!(matches!(app.host(), Some(crate::foundation::Host::Command(name)) if name == "watch"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_worker_runs_the_ticks_its_host_allows_then_their_shutdown_ticks() {
        use crate::foundation::Host;
        use crate::time::ToSpan;

        #[derive(clap::Parser)]
        #[command(name = "hosting")]
        struct Hosting;

        #[crate::console::command]
        impl Hosting {
            async fn handle(self, events: Inject<Events>) {
                crate::task::ticks::start(
                    &Context::expect("hosting"),
                    Host::Worker {
                        connection: "redis".to_owned(),
                        queues: vec!["high".to_owned()],
                    },
                );
                while events.0.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }

        #[derive(Default)]
        struct Events(std::sync::Mutex<Vec<String>>);
        impl Events {
            fn push(&self, event: impl Into<String>) {
                self.0.lock().unwrap().push(event.into());
            }
        }

        let app = Application::configure()
            .replace_env(crate::config::Env::default())
            .with_services(|services| {
                services.instance(Events::default());
            })
            .with_commands(|commands, _| {
                commands.add::<Hosting>();
            })
            .with_ticks(|ticks, _| {
                ticks
                    .every(1.hour(), |events: Inject<Events>| async move { events.push("server") })
                    .immediately()
                    .when(Host::is_server)
                    .run_on_shutdown();
                ticks
                    .every(1.hour(), |events: Inject<Events>| async move {
                        events.push(format!("{:?}", crate::foundation::host()))
                    })
                    .immediately()
                    .when(Host::is_worker);
                ticks
                    .every(1.hour(), |events: Inject<Events>| async move {
                        events.push("high worker stopping")
                    })
                    .when(|host| matches!(host, Host::Worker { queues, .. } if queues == &["high"]))
                    .run_on_shutdown();
            })
            .create();

        let (code, _) = run_and_finish(&app, "hosting", std::future::pending()).await;

        assert_eq!(code, 0);
        let events = app.resolve::<Events>().await;
        assert_eq!(
            *events.0.lock().unwrap(),
            [
                r#"Some(Worker { connection: "redis", queues: ["high"] })"#,
                "high worker stopping"
            ],
        );
        assert!(app.host().is_some_and(|host| host.is_worker()));
    }

    #[tokio::test]
    async fn a_commands_ticks_report_to_laravel_cloud_as_the_command() {
        use crate::time::ToSpan;
        use std::io::BufRead as _;

        #[derive(clap::Parser)]
        #[command(name = "orders:watch")]
        struct WatchOrders;

        #[crate::console::command]
        impl WatchOrders {
            async fn handle(self) -> crate::Result<()> {
                let host = crate::foundation::Host::Command("orders:watch".to_owned());
                crate::task::ticks::start(&Context::expect("orders:watch"), host);
                Ok(())
            }
        }

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = format!("tcp://{}", listener.local_addr().unwrap());
        let app = Application::configure()
            .replace_env(crate::config::Env::from_iter([
                ("LARAVEL_CLOUD_LOG_SOCKET", socket.as_str()),
                ("LARAVEL_CLOUD_ERROR_MONITORING", "{}"),
            ]))
            .with_commands(|commands, _| {
                commands.add::<WatchOrders>();
            })
            .with_ticks(|ticks, _| {
                ticks
                    .every(1.hour(), || async { Err::<(), _>(crate::error::fail("no metrics")) })
                    .run_on_shutdown();
            })
            .create();

        run_and_finish(&app, "orders:watch", std::future::pending()).await;

        let (stream, _) = listener.accept().unwrap();
        let line = std::io::BufReader::new(stream).lines().next().unwrap().unwrap();
        let event: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(event["message"], "no metrics");
        assert_eq!(event["execution_type"], "command");
        assert_eq!(event["execution_context"]["command"], "app orders:watch");
    }

    #[tokio::test]
    async fn shutdown_ticks_flush_what_background_work_from_requests_buffered() {
        use crate::time::ToSpan;

        struct Buffer(AtomicUsize);
        let flushed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let app = Application::configure()
            .replace_env(crate::config::Env::default())
            .with_services(|services| {
                services.instance(Buffer(AtomicUsize::new(0)));
            })
            .with_ticks({
                let flushed = Arc::clone(&flushed);
                move |ticks, _| {
                    ticks
                        .every(1.hour(), move |buffer: Inject<Buffer>| {
                            let flushed = Arc::clone(&flushed);
                            async move { flushed.lock().unwrap().push(buffer.0.swap(0, Ordering::SeqCst)) }
                        })
                        .run_on_shutdown();
                }
            })
            .create();
        let buffer = app.resolve::<Buffer>().await;
        app.scope(async || {
            crate::task::background(async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                crate::resolve::<Buffer>().await?.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .unwrap();
        })
        .await;
        let (_, stop, server) = serving(app).await;

        tokio::time::sleep(Duration::from_millis(20)).await;
        stop.send(()).unwrap();
        stopped(server).await.unwrap();
        assert_eq!(
            *flushed.lock().unwrap(),
            [1],
            "the shutdown tick flushed the background work's count"
        );
        assert_eq!(buffer.0.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn shutdown_waits_for_a_tick_in_progress_within_its_deadline() {
        use crate::time::ToSpan;

        for complete in [true, false] {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let events = Arc::new(std::sync::Mutex::new(Vec::new()));
            let app = Application::configure()
                .replace_env(crate::config::Env::default())
                .with_config(|config, _| {
                    config.server.shutdown_timeout = Duration::from_millis(200).into();
                })
                .with_ticks({
                    let (entered, release, events) = (Arc::clone(&entered), Arc::clone(&release), Arc::clone(&events));
                    move |ticks, _| {
                        let held = Arc::clone(&events);
                        ticks
                            .every(1.hour(), move || {
                                let (entered, release, events) =
                                    (Arc::clone(&entered), Arc::clone(&release), Arc::clone(&held));
                                async move {
                                    entered.notify_one();
                                    release.notified().await;
                                    events.lock().unwrap().push("held");
                                }
                            })
                            .immediately();
                        ticks
                            .every(1.hour(), move || {
                                let events = Arc::clone(&events);
                                async move { events.lock().unwrap().push("final") }
                            })
                            .run_on_shutdown();
                    }
                })
                .create();
            let (_, stop, server) = serving(app).await;
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .unwrap();

            stop.send(()).unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!server.is_finished(), "a tick in progress holds the server open");
            if complete {
                release.notify_one();
            }
            stopped(server).await.unwrap();
            let expected: &[&str] = if complete { &["held", "final"] } else { &[] };
            assert_eq!(*events.lock().unwrap(), expected);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_second_signal_cuts_the_wait_for_work_in_progress_short() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let entered = Arc::new(Notify::new());
        let app = Application::configure()
            .replace_env(crate::config::Env::from_iter([("APP_KEY", "")]))
            .with_config(|config, _| config.server.shutdown_timeout = Duration::from_secs(60).into())
            .with_routing({
                let entered = Arc::clone(&entered);
                move |routing, _| {
                    routing.api_prefix("");
                    routing.api(|route| {
                        route.get("/hung", move || {
                            let entered = Arc::clone(&entered);
                            async move {
                                entered.notify_one();
                                std::future::pending::<&'static str>().await
                            }
                        });
                    });
                }
            })
            .create();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopping) = tokio::sync::oneshot::channel::<()>();
        let (interrupt, interrupted) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            app.serve_on(
                listener,
                &mut Console::captured(),
                async {
                    let _ = stopping.await;
                },
                async {
                    let _ = interrupted.await;
                },
            )
            .await
        });

        let mut hung = tokio::net::TcpStream::connect(address).await.unwrap();
        hung.write_all(b"GET /hung HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("the request reaches its handler");
        stop.send(()).unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!server.is_finished(), "the server waits for the request in flight");

        let interrupting = Instant::now();
        interrupt.send(()).unwrap();
        stopped(server).await.unwrap();
        let mut response = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(5), hung.read_to_end(&mut response)).await;

        assert!(
            interrupting.elapsed() < Duration::from_secs(3),
            "{:?}",
            interrupting.elapsed()
        );
        let response = String::from_utf8_lossy(&response);
        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    }
}
