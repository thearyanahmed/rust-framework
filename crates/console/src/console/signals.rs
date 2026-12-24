use std::collections::{HashSet, VecDeque};
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::mpsc;

use super::{Console, ConsoleInternals as _};

/// An operating-system signal a command can trap.
///
/// `Interrupt` is Ctrl+C on Unix and Windows. The other named signals exist only on Unix.
///
/// ```
/// use laravel::console::Signal;
///
/// let signal = Signal::Interrupt;
/// # assert_eq!(signal, Signal::Interrupt);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Signal {
    /// Ctrl+C, which is `SIGINT` on Unix.
    Interrupt,
    /// A termination request, `SIGTERM`, which process managers send to stop a process.
    #[cfg(unix)]
    Terminate,
    /// A terminal hangup, `SIGHUP`, which some process managers also send to request a reload.
    #[cfg(unix)]
    Hangup,
    /// A quit request, `SIGQUIT`.
    #[cfg(unix)]
    Quit,
    /// The first application-defined signal, `SIGUSR1`.
    #[cfg(unix)]
    User1,
    /// The second application-defined signal, `SIGUSR2`.
    #[cfg(unix)]
    User2,
    /// Another Unix signal, by number. Trapping an unsupported or uncatchable signal fails. A
    /// number that matches a named signal arrives as that named variant.
    #[cfg(unix)]
    Unix(i32),
}

impl Signal {
    #[cfg(unix)]
    #[doc(hidden)]
    pub const fn number(self) -> i32 {
        use signal_hook::consts::signal::{SIGHUP, SIGINT, SIGQUIT, SIGTERM, SIGUSR1, SIGUSR2};
        match self {
            Self::Interrupt => SIGINT,
            Self::Terminate => SIGTERM,
            Self::Hangup => SIGHUP,
            Self::Quit => SIGQUIT,
            Self::User1 => SIGUSR1,
            Self::User2 => SIGUSR2,
            Self::Unix(number) => number,
        }
    }

    const fn canonical(self) -> Self {
        #[cfg(unix)]
        {
            use signal_hook::consts::signal::{SIGHUP, SIGINT, SIGQUIT, SIGTERM, SIGUSR1, SIGUSR2};
            match self.number() {
                SIGINT => Self::Interrupt,
                SIGTERM => Self::Terminate,
                SIGHUP => Self::Hangup,
                SIGQUIT => Self::Quit,
                SIGUSR1 => Self::User1,
                SIGUSR2 => Self::User2,
                number => Self::Unix(number),
            }
        }
        #[cfg(not(unix))]
        self
    }

    fn validate(self) -> io::Result<()> {
        #[cfg(unix)]
        {
            let number = self.number();
            if signal_hook::consts::FORBIDDEN.contains(&number) || signal_hook::low_level::signal_name(number).is_none()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("can't trap signal {number}"),
                ));
            }
        }
        Ok(())
    }
}

/// One or more signals accepted by [`Console::trap`].
///
/// `trap` accepts a single signal, an array, a vector, or a slice, and converts it into this type.
///
/// ```
/// use laravel::console::{Signal, Signals};
///
/// let signals: Signals = [Signal::Interrupt].into();
/// # let _ = signals;
/// ```
#[derive(Debug)]
pub struct Signals(Vec<Signal>);

impl From<Signal> for Signals {
    fn from(signal: Signal) -> Self {
        Self(vec![signal])
    }
}

impl<const N: usize> From<[Signal; N]> for Signals {
    fn from(signals: [Signal; N]) -> Self {
        Self(signals.into())
    }
}

impl From<Vec<Signal>> for Signals {
    fn from(signals: Vec<Signal>) -> Self {
        Self(signals)
    }
}

impl From<&[Signal]> for Signals {
    fn from(signals: &[Signal]) -> Self {
        Self(signals.into())
    }
}

impl<const N: usize> From<&[Signal; N]> for Signals {
    fn from(signals: &[Signal; N]) -> Self {
        Self(signals.to_vec())
    }
}

type Callback = Box<dyn FnMut(Signal) + Send>;

struct Trap {
    signals: Vec<Signal>,
    callback: Callback,
}

struct Registration {
    trap: Trap,
    listeners: Vec<Listener>,
}

/// Send a console's registrations to its command's signal scope.
#[derive(Debug)]
pub(crate) struct Callbacks(mpsc::UnboundedSender<Registration>);

impl Default for Callbacks {
    /// A console's callbacks before its command runs, which no scope receives.
    fn default() -> Self {
        Self(mpsc::unbounded_channel().0)
    }
}

impl Callbacks {
    fn register(
        &self,
        captured: bool,
        signals: Signals,
        callback: impl FnMut(Signal) + Send + 'static,
    ) -> io::Result<()> {
        let mut unique = HashSet::new();
        let signals: Vec<_> = signals
            .0
            .into_iter()
            .map(Signal::canonical)
            .filter(|signal| unique.insert(*signal))
            .collect();
        if signals.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a trap requires at least one signal",
            ));
        }

        for signal in &signals {
            signal.validate()?;
        }

        let listeners = if captured {
            Vec::new()
        } else {
            signals.iter().copied().map(Listener::new).collect::<io::Result<_>>()?
        };

        self.0
            .send(Registration {
                trap: Trap {
                    signals,
                    callback: Box::new(callback),
                },
                listeners,
            })
            .map_err(|_| finished())
    }
}

fn finished() -> io::Error {
    io::Error::other("can't register a trap after the command has finished")
}

type Received = io::Result<(Signal, Listener)>;

#[derive(Clone, Debug, Default)]
pub struct ScriptedSignals(Arc<Mutex<VecDeque<Signal>>>);

impl ScriptedSignals {
    pub fn expect(&self, signals: Vec<Signal>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = signals.into_iter().map(Signal::canonical).collect();
    }

    pub fn unmet(&self) -> Option<String> {
        let remaining = self.0.lock().unwrap_or_else(PoisonError::into_inner).clone();

        (!remaining.is_empty()).then(|| format!("the command didn't trap these scripted signals: {remaining:?}"))
    }

    fn queued(&self) -> Vec<Signal> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .copied()
            .collect()
    }

    fn pop(&self) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).pop_front();
    }
}

pub(crate) struct SignalScope {
    receiver: mpsc::UnboundedReceiver<Registration>,
    callbacks: Vec<Trap>,
    listening: HashSet<Signal>,
    listeners: FuturesUnordered<BoxFuture<'static, Received>>,
    scripted: ScriptedSignals,
}

impl SignalScope {
    /// Start receiving the console's registrations, replacing those of any earlier command.
    pub(crate) fn new(console: &mut Console) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        console.traps = Callbacks(sender);
        Self {
            receiver,
            callbacks: Vec::new(),
            listening: HashSet::new(),
            listeners: FuturesUnordered::new(),
            scripted: console.signals.clone(),
        }
    }

    pub(crate) async fn run<F: Future>(mut self, future: F) -> crate::Result<F::Output> {
        tokio::select! {
            biased;
            output = future => Ok(output),
            error = self.dispatch() => Err(error.into()),
        }
    }

    async fn dispatch(&mut self) -> io::Error {
        loop {
            while let Ok(registration) = self.receiver.try_recv() {
                self.add(registration);
            }

            if let Some((&signal, later)) = self.scripted.queued().split_first() {
                if self.traps(signal) {
                    self.scripted.pop();
                    self.call(signal);
                    tokio::task::yield_now().await;
                    continue;
                }
                // Scripted signals arrive in order, so the trapped one would wait forever...
                if let Some(trapped) = later.iter().find(|later| self.traps(**later)) {
                    return io::Error::other(format!(
                        "the command doesn't trap the scripted signal {signal:?}, which is sent before {trapped:?}"
                    ));
                }
            }

            tokio::select! {
                registration = self.receiver.recv() => {
                    let Some(registration) = registration else {
                        return io::Error::other("the command's signal registration channel closed");
                    };
                    self.add(registration);
                }
                received = self.listeners.next(), if !self.listeners.is_empty() => {
                    match received.expect("a listener is present") {
                        Ok((signal, listener)) => {
                            self.call(signal);
                            self.listeners.push(Box::pin(listener.receive()));
                        }
                        Err(error) => return error,
                    }
                }
            }
        }
    }

    fn add(&mut self, registration: Registration) {
        for listener in registration.listeners {
            if self.listening.insert(listener.signal) {
                self.listeners.push(Box::pin(listener.receive()));
            }
        }
        self.callbacks.push(registration.trap);
    }

    fn traps(&self, signal: Signal) -> bool {
        self.callbacks
            .iter()
            .any(|registration| registration.signals.contains(&signal))
    }

    fn call(&mut self, signal: Signal) {
        for registration in &mut self.callbacks {
            if registration.signals.contains(&signal) {
                (registration.callback)(signal);
            }
        }
    }
}

/// A Tokio receiver whose lifetime also controls the untrapped signal fallback.
pub struct Listener {
    signal: Signal,
    #[cfg(unix)]
    receiver: tokio::signal::unix::Signal,
    #[cfg(unix)]
    _lease: unix::Lease,
    #[cfg(windows)]
    receiver: tokio::signal::windows::CtrlC,
}

impl std::fmt::Debug for Listener {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Listener").finish_non_exhaustive()
    }
}

impl Listener {
    pub fn new(signal: Signal) -> io::Result<Self> {
        #[cfg(unix)]
        {
            let lease = unix::Lease::acquire(signal.number())?;
            let receiver = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::from_raw(signal.number()))?;
            Ok(Self {
                signal,
                receiver,
                _lease: lease,
            })
        }
        #[cfg(windows)]
        {
            Ok(Self {
                signal,
                receiver: tokio::signal::windows::ctrl_c()?,
            })
        }
        #[cfg(not(any(unix, windows)))]
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "signal traps aren't supported on this platform",
        ))
    }

    pub async fn receive(mut self) -> Received {
        self.recv().await?;
        Ok((self.signal, self))
    }

    /// Wait for the next delivery of this listener's signal.
    async fn recv(&mut self) -> io::Result<()> {
        #[cfg(any(unix, windows))]
        if self.receiver.recv().await.is_none() {
            return Err(io::Error::other("the operating-system signal listener closed"));
        }
        #[cfg(not(any(unix, windows)))]
        std::future::pending::<()>().await;
        Ok(())
    }
}

#[cfg(unix)]
mod unix {
    use std::collections::HashMap;
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, OnceLock, PoisonError};

    struct Entry {
        subscribers: usize,
        default: Arc<AtomicBool>,
    }

    fn entries() -> &'static Mutex<HashMap<i32, Entry>> {
        static ENTRIES: OnceLock<Mutex<HashMap<i32, Entry>>> = OnceLock::new();
        ENTRIES.get_or_init(Mutex::default)
    }

    pub(super) struct Lease(i32);

    impl Lease {
        pub(super) fn acquire(number: i32) -> io::Result<Self> {
            let mut entries = entries().lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(entry) = entries.get_mut(&number) {
                entry.subscribers += 1;
                entry.default.store(false, Ordering::SeqCst);
            } else {
                let default = Arc::new(AtomicBool::new(false));
                // Tokio retains OS handlers, so restore untrapped signals between commands and runtimes...
                signal_hook::flag::register_conditional_default(number, Arc::clone(&default))?;
                entries.insert(
                    number,
                    Entry {
                        subscribers: 1,
                        default,
                    },
                );
            }
            Ok(Self(number))
        }
    }

    impl Drop for Lease {
        fn drop(&mut self) {
            let mut entries = entries().lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(entry) = entries.get_mut(&self.0) {
                entry.subscribers -= 1;
                entry.default.store(entry.subscribers == 0, Ordering::SeqCst);
            }
        }
    }
}

impl Console {
    /// Register a synchronous callback for one or more signals during this command.
    ///
    /// Callbacks run on the command's task, in its application context, whenever the command
    /// yields, so a slow callback delays the command. Keep the callback short: have it request a
    /// stop, and let the command finish the work.
    ///
    /// Each call adds to the earlier traps, and every matching callback receives the signal, in
    /// the order the traps were registered. A trapped signal doesn't stop the command or change
    /// its exit status, and the operating system may merge repeated signals into one. A callback
    /// that panics fails the command, as a panic in the command itself would. The traps end when
    /// the command returns, fails, panics, or is cancelled.
    ///
    /// A prompt still cancels on Ctrl+C when a trap handles [`Signal::Interrupt`], so register
    /// traps after your prompts. Tests deliver only the signals that
    /// [`TestCommand::sends_signal`](crate::testing::TestCommand::sends_signal) sends.
    ///
    /// ```no_run
    /// use std::sync::Arc;
    /// use std::sync::atomic::{AtomicBool, Ordering};
    /// use laravel::console::{Console, Signal, command};
    ///
    /// /// Process pending jobs until stopped.
    /// #[command("work")]
    /// async fn work(console: &mut Console) -> laravel::Result<()> {
    ///     let stopping = Arc::new(AtomicBool::new(false));
    ///     let stop = Arc::clone(&stopping);
    ///
    ///     console.trap([Signal::Interrupt, Signal::Terminate], move |_| stop.store(true, Ordering::Relaxed))?;
    ///
    ///     while !stopping.load(Ordering::Relaxed) {
    ///         tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    ///     }
    ///
    ///     Ok(())
    /// }
    /// # fn main() {}
    /// ```
    ///
    /// # Errors
    ///
    /// Fails when no signals are given, when a signal is unsupported or can't be caught, or when
    /// the operating system can't register the handler.
    pub fn trap(
        &self,
        signals: impl Into<Signals>,
        callback: impl FnMut(Signal) + Send + 'static,
    ) -> std::io::Result<()> {
        self.traps.register(self.is_captured(), signals.into(), callback)
    }

    /// Trap Ctrl+C and, on Unix, `SIGTERM`, returning a [`Shutdown`] handle you can poll or await
    /// to stop a long-running command cleanly.
    ///
    /// Unlike [`shutdown`](Self::shutdown), `trap_shutdown` registers a signal trap on the command,
    /// so it works in tests with
    /// [`TestCommand::sends_signal`](crate::testing::TestCommand::sends_signal) as well.
    ///
    /// ```no_run
    /// use laravel::console::{Console, command};
    ///
    /// /// Process pending items until stopped.
    /// #[command("work")]
    /// async fn work(console: &mut Console) -> laravel::Result<u8> {
    ///     let shutdown = console.trap_shutdown()?;
    ///
    ///     while !shutdown.is_requested() {
    ///         tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    ///     }
    ///
    ///     Ok(130)
    /// }
    /// # fn main() {}
    /// ```
    ///
    /// # Errors
    ///
    /// Fails when the operating system can't register the signal handler or the command has
    /// already finished.
    pub fn trap_shutdown(&self) -> std::io::Result<Shutdown> {
        trap_stop(self).map(Shutdown)
    }

    /// Return a future that completes on Ctrl+C or, on Unix, `SIGTERM`.
    ///
    /// The future doesn't borrow the console, so you may create it before you start a spinner or
    /// progress bar and await it alongside async work after your prompts. Tests install no signal
    /// handlers, so in a test the future never completes. To run a callback on a signal instead,
    /// use [`trap`](Self::trap).
    ///
    /// ```no_run
    /// # async fn example(console: &mut laravel::console::Console) -> laravel::Result<u8> {
    /// let shutdown = console.shutdown();
    /// let spinner = console.spinner("Syncing invoices...")?;
    ///
    /// tokio::select! {
    ///     () = shutdown => {
    ///         spinner.cancel("Sync cancelled.")?;
    ///         return Ok(130);
    ///     }
    ///     () = async { /* Sync the invoices here... */ } => spinner.finish("Invoices synced.")?,
    /// }
    /// # Ok(0) }
    /// ```
    pub fn shutdown(&self) -> impl Future<Output = ()> + Send + 'static {
        let captured = self.is_captured();
        async move {
            if captured {
                std::future::pending::<()>().await;
            } else {
                shutdown_signal().await;
            }
        }
    }
}

/// A handle returned by [`Console::trap_shutdown`] that reports when Ctrl+C or `SIGTERM` has been
/// received.
#[derive(Clone, Debug)]
pub struct Shutdown(tokio::sync::watch::Receiver<bool>);

impl Shutdown {
    /// Return whether a shutdown signal has been received.
    #[must_use]
    pub fn is_requested(&self) -> bool {
        *self.0.borrow()
    }

    /// Wait until a shutdown signal is received.
    pub async fn wait(&self) {
        let mut receiver = self.0.clone();
        let _ = receiver.wait_for(|stopped| *stopped).await;
    }
}

pub fn trap_stop(console: &Console) -> std::io::Result<tokio::sync::watch::Receiver<bool>> {
    let mut signals = vec![Signal::Interrupt];
    #[cfg(unix)]
    signals.push(Signal::Terminate);

    let (stop, stopping) = tokio::sync::watch::channel(false);
    console.trap(signals, move |_| {
        stop.send_replace(true);
    })?;
    Ok(stopping)
}

/// Wait for Ctrl+C, or for `SIGTERM` on platforms with signals.
pub async fn shutdown_signal() {
    ShutdownSignals::listen().recv().await;
}

/// Wait for the first Ctrl+C or `SIGTERM`, then for the next one.
///
/// The first future completes on the first signal. From then on, the signals stay caught until the
/// process exits, so a repeated signal can't end the process with its default action while it
/// stops. The second future completes on the next signal after the first, to cut the stop short,
/// and never completes if the first future is dropped before a signal arrives.
pub fn stopping_signals() -> (
    impl Future<Output = ()> + Send + 'static,
    impl Future<Output = ()> + Send + 'static,
) {
    let (sender, receiver) = tokio::sync::oneshot::channel::<Stopping>();
    let first = async move {
        let mut signals = ShutdownSignals::listen();
        signals.recv().await;
        // Unsent, or never received, the signals are retained when dropped...
        let _ = sender.send(Stopping(Some(signals)));
    };
    let next = async move {
        match receiver.await {
            Ok(mut stopping) => {
                if let Some(signals) = &mut stopping.0 {
                    signals.recv().await;
                }
            }
            Err(_) => std::future::pending().await,
        }
    };
    (first, next)
}

/// Listeners for Ctrl+C and, on Unix, `SIGTERM`.
struct ShutdownSignals {
    interrupt: Option<Listener>,
    #[cfg(unix)]
    terminate: Option<Listener>,
}

impl ShutdownSignals {
    fn listen() -> Self {
        Self {
            interrupt: Listener::new(Signal::Interrupt).ok(),
            #[cfg(unix)]
            terminate: Listener::new(Signal::Terminate).ok(),
        }
    }

    /// Wait for the next signal. A signal that couldn't be listened to never arrives.
    async fn recv(&mut self) {
        async fn next(listener: Option<&mut Listener>) {
            let received = match listener {
                Some(listener) => listener.recv().await.is_ok(),
                None => false,
            };
            if !received {
                std::future::pending::<()>().await;
            }
        }

        #[cfg(unix)]
        tokio::select! {
            () = next(self.interrupt.as_mut()) => {}
            () = next(self.terminate.as_mut()) => {}
        }
        #[cfg(not(unix))]
        next(self.interrupt.as_mut()).await;
    }
}

/// Shutdown signals received once, which keep listening until the process exits.
struct Stopping(Option<ShutdownSignals>);

impl Drop for Stopping {
    fn drop(&mut self) {
        static RETAINED: Mutex<Vec<ShutdownSignals>> = Mutex::new(Vec::new());

        if let Some(signals) = self.0.take() {
            RETAINED.lock().unwrap_or_else(PoisonError::into_inner).push(signals);
        }
    }
}
