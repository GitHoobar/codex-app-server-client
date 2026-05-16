//! Transport abstraction and the default stdio implementation.
//!
//! A transport is a duplex stream of JSON-RPC messages between the client and
//! the Codex app-server. The stdio transport spawns `codex app-server` as a
//! child process and frames messages as newline-delimited JSON (JSONL).
//!
//! No async runtime is used — the reader runs on a dedicated `std::thread`
//! and forwards parsed messages over an [`mpsc::Sender`].

use std::ffi::OsString;
use std::io::{self, BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use crate::error::{CodexError, Result};
use crate::protocol::{IncomingNotification, JsonRpcResponse, ServerMessage};

/// Abstraction over how JSON-RPC messages move between the client and the
/// server. Implementations must be safe to use from a single thread (the
/// client serializes sends internally).
pub trait Transport: Send {
    /// Send one JSON-RPC message (request, response, or notification),
    /// serialized as a single line of JSON.
    fn send(&mut self, message: &serde_json::Value) -> Result<()>;

    /// Receiver of `ServerMessage`s parsed from the underlying stream. The
    /// receiver is owned by the transport and handed out exactly once via
    /// [`Transport::take_receiver`] when wiring up the client.
    fn take_receiver(&mut self) -> Option<Receiver<TransportMessage>>;

    /// Shutdown the transport. After this returns, further sends fail.
    fn close(&mut self) -> Result<()>;
}

/// Wraps a server message with a "stream closed" sentinel so the client
/// dispatcher can react to a dead transport.
#[derive(Debug)]
pub enum TransportMessage {
    /// A successfully parsed server message.
    Message(ServerMessage),
    /// The underlying stream returned a parse error. The connection is still
    /// open; the bytes were just malformed.
    ParseError(CodexError),
    /// The underlying stream closed cleanly (EOF). No further messages will
    /// arrive.
    Closed { exit_code: Option<i32> },
}

// ---------- stdio transport ----------

/// Options for the stdio transport.
#[derive(Default)]
pub struct StdioOptions {
    /// Path to the `codex` binary. Defaults to `codex` (resolved on PATH).
    pub command: Option<PathBuf>,
    /// Extra args to pass after `app-server`.
    pub args: Vec<OsString>,
    /// Working directory for the spawned process.
    pub cwd: Option<PathBuf>,
    /// If `None`, the child's stderr is inherited (printed to the parent's
    /// stderr). If `Some(sink)`, each line is delivered to the sink instead.
    pub stderr_sink: Option<Box<dyn FnMut(String) + Send>>,
}

impl std::fmt::Debug for StdioOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StdioOptions")
            .field("command", &self.command)
            .field("args", &self.args)
            .field("cwd", &self.cwd)
            .field("stderr_sink", &self.stderr_sink.as_ref().map(|_| "<closure>"))
            .finish()
    }
}

/// Spawns `codex app-server` and frames JSON-RPC messages as JSONL on its
/// stdin/stdout.
pub struct StdioTransport {
    child: Arc<Mutex<Option<Child>>>,
    stdin: Option<ChildStdin>,
    receiver: Option<Receiver<TransportMessage>>,
    reader_handle: Option<JoinHandle<()>>,
    stderr_handle: Option<JoinHandle<()>>,
}

impl StdioTransport {
    /// Spawn `codex app-server` with default options.
    pub fn spawn() -> Result<Self> {
        Self::with_options(StdioOptions::default())
    }

    /// Spawn `codex app-server` with the given options.
    pub fn with_options(mut options: StdioOptions) -> Result<Self> {
        let cmd_path = options.command.clone().unwrap_or_else(|| PathBuf::from("codex"));
        let mut cmd = Command::new(&cmd_path);
        cmd.arg("app-server");
        for arg in &options.args {
            cmd.arg(arg);
        }
        if let Some(cwd) = &options.cwd {
            cmd.current_dir(cwd);
        }
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(if options.stderr_sink.is_some() {
                Stdio::piped()
            } else {
                Stdio::inherit()
            });

        let mut child = cmd.spawn().map_err(|e| {
            CodexError::Io(io::Error::new(
                e.kind(),
                format!("failed to spawn {}: {e}", cmd_path.display()),
            ))
        })?;

        let stdin = child.stdin.take().ok_or_else(|| {
            CodexError::Protocol("child has no stdin handle".into())
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            CodexError::Protocol("child has no stdout handle".into())
        })?;
        let stderr = child.stderr.take();

        let (tx, rx) = mpsc::channel::<TransportMessage>();
        let shared_child: Arc<Mutex<Option<Child>>> = Arc::new(Mutex::new(Some(child)));
        let reader_child = Arc::clone(&shared_child);

        let reader_handle = thread::Builder::new()
            .name("codex-app-server-reader".into())
            .spawn(move || run_reader(stdout, tx.clone(), reader_child))
            .map_err(|e| CodexError::Io(io::Error::other(format!("spawn reader thread: {e}"))))?;

        let stderr_handle = match (stderr, options.stderr_sink.take()) {
            (Some(stderr), Some(mut sink)) => {
                let handle = thread::Builder::new()
                    .name("codex-app-server-stderr".into())
                    .spawn(move || run_stderr_sink(stderr, &mut sink))
                    .map_err(|e| {
                        CodexError::Io(io::Error::other(format!("spawn stderr thread: {e}")))
                    })?;
                Some(handle)
            }
            _ => None,
        };

        Ok(Self {
            child: shared_child,
            stdin: Some(stdin),
            receiver: Some(rx),
            reader_handle: Some(reader_handle),
            stderr_handle,
        })
    }
}

impl Transport for StdioTransport {
    fn send(&mut self, message: &serde_json::Value) -> Result<()> {
        let stdin = self
            .stdin
            .as_mut()
            .ok_or(CodexError::TransportClosed(None))?;
        let mut line = serde_json::to_vec(message)?;
        line.push(b'\n');
        stdin.write_all(&line)?;
        stdin.flush()?;
        Ok(())
    }

    fn take_receiver(&mut self) -> Option<Receiver<TransportMessage>> {
        self.receiver.take()
    }

    fn close(&mut self) -> Result<()> {
        // Drop stdin so the child sees EOF and shuts down cleanly.
        drop(self.stdin.take());
        if let Some(mut child) = self.child.lock().unwrap().take() {
            // Give the child a moment to exit on its own; otherwise kill it.
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(h) = self.reader_handle.take() {
            let _ = h.join();
        }
        if let Some(h) = self.stderr_handle.take() {
            let _ = h.join();
        }
        Ok(())
    }
}

impl Drop for StdioTransport {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

// tx and child are owned by the reader thread for its entire lifetime; they
// must outlive any borrow.
#[allow(clippy::needless_pass_by_value)]
fn run_reader(
    stdout: ChildStdout,
    tx: Sender<TransportMessage>,
    child: Arc<Mutex<Option<Child>>>,
) {
    let reader = BufReader::new(stdout);
    for line in reader.lines() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                let _ = tx.send(TransportMessage::ParseError(CodexError::Io(e)));
                break;
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match parse_server_line(trimmed) {
            Ok(msg) => {
                if tx.send(TransportMessage::Message(msg)).is_err() {
                    // Receiver dropped — client is gone.
                    break;
                }
            }
            Err(e) => {
                if tx.send(TransportMessage::ParseError(e)).is_err() {
                    break;
                }
            }
        }
    }
    // Reader exited; reap the child to learn the exit status.
    let exit_code = child
        .lock()
        .ok()
        .and_then(|mut guard| guard.as_mut().and_then(|c| c.try_wait().ok().flatten()))
        .and_then(|status| status.code());
    let _ = tx.send(TransportMessage::Closed { exit_code });
}

fn parse_server_line(line: &str) -> Result<ServerMessage> {
    let value: serde_json::Value = serde_json::from_str(line)?;
    let has_id = value.get("id").is_some_and(|v| !v.is_null());
    let has_method = value
        .get("method")
        .and_then(serde_json::Value::as_str)
        .is_some();

    match (has_id, has_method) {
        // Response to one of our outbound requests.
        (true, false) => {
            let resp: JsonRpcResponse = serde_json::from_value(value)?;
            Ok(ServerMessage::Response(resp))
        }
        // Notification (or server->client request, treated the same here).
        (_, true) => {
            let notif: IncomingNotification = serde_json::from_value(value)?;
            Ok(ServerMessage::Notification(notif))
        }
        _ => Err(CodexError::Protocol(format!(
            "message has neither id+result nor method: {line}"
        ))),
    }
}

fn run_stderr_sink<R, F>(stderr: R, sink: &mut F)
where
    R: io::Read,
    F: FnMut(String) + Send,
{
    let reader = BufReader::new(stderr);
    for line in reader.lines().map_while(std::result::Result::ok) {
        sink(line);
    }
}

// ---------- in-memory transport used by tests ----------

/// In-memory transport for unit-testing the client without spawning a real
/// `codex` process. Build/test with `--features _mock` to access this.
#[cfg(any(test, feature = "_mock"))]
pub struct MockTransport {
    sender: Sender<TransportMessage>,
    receiver: Option<Receiver<TransportMessage>>,
    outbox: Arc<Mutex<Vec<serde_json::Value>>>,
    closed: bool,
}

/// Handle obtained from a [`MockTransport`] *before* it's consumed by
/// [`Client::connect`]. Use this to inject server messages and inspect the
/// client's outbox during a test.
#[cfg(any(test, feature = "_mock"))]
#[derive(Clone)]
pub struct MockHandle {
    sender: Sender<TransportMessage>,
    outbox: Arc<Mutex<Vec<serde_json::Value>>>,
}

#[cfg(any(test, feature = "_mock"))]
impl MockTransport {
    /// Create a fresh mock transport.
    #[must_use]
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel();
        Self {
            sender: tx,
            receiver: Some(rx),
            outbox: Arc::new(Mutex::new(Vec::new())),
            closed: false,
        }
    }

    /// Build a [`MockHandle`] for the test to use after passing this
    /// transport to [`Client::connect`].
    #[must_use]
    pub fn handle(&self) -> MockHandle {
        MockHandle {
            sender: self.sender.clone(),
            outbox: Arc::clone(&self.outbox),
        }
    }
}

#[cfg(any(test, feature = "_mock"))]
impl MockHandle {
    /// Inject a server message (response or notification).
    pub fn inject(&self, msg: ServerMessage) {
        let _ = self.sender.send(TransportMessage::Message(msg));
    }

    /// Inject a transport-closed signal.
    pub fn inject_closed(&self, exit_code: Option<i32>) {
        let _ = self.sender.send(TransportMessage::Closed { exit_code });
    }

    /// Snapshot of messages the client has sent so far.
    pub fn outbox(&self) -> Vec<serde_json::Value> {
        self.outbox.lock().unwrap().clone()
    }

    /// Spin-wait until the client has sent at least `n` messages, or fail.
    pub fn wait_outbox(&self, n: usize, timeout: std::time::Duration) -> Result<()> {
        let start = std::time::Instant::now();
        loop {
            if self.outbox.lock().unwrap().len() >= n {
                return Ok(());
            }
            if start.elapsed() > timeout {
                return Err(CodexError::Protocol(format!(
                    "outbox did not reach {n} messages in {timeout:?}"
                )));
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }
}

#[cfg(any(test, feature = "_mock"))]
impl Default for MockTransport {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(any(test, feature = "_mock"))]
impl Transport for MockTransport {
    fn send(&mut self, message: &serde_json::Value) -> Result<()> {
        if self.closed {
            return Err(CodexError::TransportClosed(None));
        }
        self.outbox.lock().unwrap().push(message.clone());
        Ok(())
    }

    fn take_receiver(&mut self) -> Option<Receiver<TransportMessage>> {
        self.receiver.take()
    }

    fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let _ = self.sender.send(TransportMessage::Closed { exit_code: Some(0) });
        Ok(())
    }
}

