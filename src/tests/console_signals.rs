//! Tests of `console::signals` that need an application.

use std::ffi::OsString;
use std::io;
use std::os::unix::process::ExitStatusExt;
use std::process::{Command as Process, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::Application;
use crate::config::Env;
use crate::console::signals::{Listener, Signal};
use crate::console::{Console, ConsoleInternals as _, clap};
use crate::container::Inject;

#[derive(Default)]
struct Events {
    seen: Mutex<Vec<Signal>>,
    ready: tokio::sync::Notify,
}

#[derive(clap::Parser)]
#[command(name = "signals")]
struct SignalCommand {
    #[arg(long)]
    wait: bool,
    #[arg(long)]
    fail: bool,
}

#[crate::console::command]
impl SignalCommand {
    async fn handle(self, events: Inject<Events>, console: &mut Console) -> crate::Result<()> {
        let observed = events.clone();
        console.trap(
            [Signal::Hangup, Signal::Unix(signal_hook::consts::SIGUSR1)],
            move |signal| {
                assert_eq!(crate::config().app.name, "Signal child");
                assert!(crate::console::commands().find_subcommand("signals").is_some());
                observed.seen.lock().unwrap().push(signal);
                observed.ready.notify_one();
            },
        )?;
        if self.fail {
            return Err(io::Error::other("command failed").into());
        }
        if self.wait {
            events.ready.notify_one();
            std::future::pending::<()>().await;
        }
        signal_hook::low_level::raise(signal_hook::consts::SIGHUP)?;
        signal_hook::low_level::raise(signal_hook::consts::SIGUSR1)?;
        while events.seen.lock().unwrap().len() < 2 {
            events.ready.notified().await;
        }
        Ok(())
    }
}

fn app() -> Application {
    Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| config.app.name = "Signal child".into())
        .with_services(|services| {
            services.instance(Events::default());
        })
        .with_commands(|commands, _| {
            commands.add::<SignalCommand>();
        })
        .create()
}

// Real signals are confined to child processes, never the test runner...
#[test]
fn os_signal_child() {
    let Ok(case) = std::env::var("LARAVEL_SIGNAL_CHILD") else {
        return;
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let app = app();
        if case == "cancelled" {
            let events = app.resolve::<Events>().await;
            let task = tokio::spawn(async move {
                app.run_command(
                    "child".into(),
                    vec!["signals".into(), "--wait".into()],
                    &mut Console::terminal(),
                )
                .await
            });
            events.ready.notified().await;
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        } else {
            let existing = if case == "shared" {
                Some(Listener::new(Signal::User1).unwrap())
            } else {
                None
            };
            let mut arguments = vec![OsString::from("signals")];
            if case == "failed" {
                arguments.push("--fail".into());
            }
            let code = app
                .run_command("child".into(), arguments, &mut Console::terminal())
                .await;
            assert_eq!(code, u8::from(case == "failed"));
            if case != "failed" {
                let events = app.resolve::<Events>().await;
                let seen = events.seen.lock().unwrap();
                assert!(seen.contains(&Signal::Hangup));
                assert!(seen.contains(&Signal::User1));
            }
            if case == "shared" {
                signal_hook::low_level::raise(signal_hook::consts::SIGUSR1).unwrap();
                let (signal, _listener) = existing.unwrap().receive().await.unwrap();
                assert_eq!(signal, Signal::User1);
            }
        }
    });
    drop(runtime);
    if case != "handled" && case != "shared" {
        signal_hook::low_level::raise(signal_hook::consts::SIGUSR1).unwrap();
        panic!("An untrapped signal must retain its default action");
    }
}

#[test]
fn real_signals_dispatch_and_untrapped_signals_keep_their_default_action() {
    for case in ["handled", "shared", "finished", "failed", "cancelled"] {
        let mut child = Process::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::console_signals::os_signal_child", "--nocapture"])
            .env("LARAVEL_SIGNAL_CHILD", case)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= deadline {
                child.kill().unwrap();
                let output = child.wait_with_output().unwrap();
                panic!("Signal child {case} timed out: {output:?}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        if case == "handled" || case == "shared" {
            assert!(output.status.success(), "{case}: {output:?}");
        } else {
            assert_eq!(
                output.status.signal(),
                Some(signal_hook::consts::SIGUSR1),
                "{case}: {output:?}"
            );
        }
    }
}

fn raise_terminate() {
    signal_hook::low_level::raise(signal_hook::consts::SIGTERM).unwrap();
}

/// Serve until a SIGTERM, with a request that never finishes, and stop on a second SIGTERM.
async fn serve_through_two_signals() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let app = Application::configure()
        .replace_env(Env::from_iter([("APP_KEY", "")]))
        .with_config(|config, _| config.server.shutdown_timeout = Duration::from_secs(60).into())
        .with_routing({
            let entered = std::sync::Arc::clone(&entered);
            move |routing, _| {
                routing.api_prefix("");
                routing.api(|route| {
                    route.get("/hung", move || {
                        let entered = std::sync::Arc::clone(&entered);
                        async move {
                            entered.notify_one();
                            std::future::pending::<&'static str>().await
                        }
                    });
                });
            }
        })
        .create();
    let address = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let server = tokio::spawn(app.serve(address));

    let mut hung = loop {
        match tokio::net::TcpStream::connect(address).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };
    hung.write_all(b"GET /hung HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    entered.notified().await;
    raise_terminate();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!server.is_finished(), "the server waits for the request in flight");
    raise_terminate();

    server.await.unwrap().unwrap();
    let mut response = Vec::new();
    hung.read_to_end(&mut response).await.unwrap();
    let response = String::from_utf8_lossy(&response);
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
}

#[test]
fn os_stop_child() {
    let Ok(case) = std::env::var("LARAVEL_STOP_CHILD") else {
        return;
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        if case == "serve" {
            serve_through_two_signals().await;
        } else {
            let (first, next) = crate::console::signals::stopping_signals();
            let waiting = tokio::spawn(first);
            tokio::time::sleep(Duration::from_millis(50)).await;
            raise_terminate();
            waiting.await.unwrap();
            raise_terminate();
            next.await;
        }
    });
    drop(runtime);
    // Signals stay caught after stopping, until the process exits...
    raise_terminate();
    std::thread::sleep(Duration::from_millis(100));
}

#[test]
fn repeated_signals_while_stopping_dont_end_the_process() {
    for case in ["signals", "serve"] {
        let mut child = Process::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::console_signals::os_stop_child", "--nocapture"])
            .env("LARAVEL_STOP_CHILD", case)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= deadline {
                child.kill().unwrap();
                let output = child.wait_with_output().unwrap();
                panic!("Stop child {case} timed out: {output:?}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "{case}: {output:?}");
    }
}
