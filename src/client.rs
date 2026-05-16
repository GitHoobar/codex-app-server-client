//! [`Client`] — the synchronous JSON-RPC client used by applications.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;

use crate::error::{CodexError, Result, SERVER_OVERLOADED_CODE};
use crate::protocol::{
    AccountLoginCompletedNotification, ClientInfo, GetAccountParams, GetAccountResponse,
    InitializeCapabilities, InitializeParams, InitializeResponse, JsonRpcResponse,
    LoginAccountParams, LoginAccountResponse, ModelListParams, ModelListResponse, ServerMessage,
    ThreadResumeParams, ThreadStartParams, ThreadStartResponse, Turn, TurnInterruptParams,
    TurnStartParams, TurnStartResponse, UserInput,
};
use crate::stream::TurnStream;
use crate::transport::{StdioOptions, StdioTransport, Transport, TransportMessage};

/// Per-method listener callback. Receives the raw `params` payload.
pub type NotificationListener = Arc<dyn Fn(&Value) + Send + Sync + 'static>;

/// Wildcard listener: invoked for every notification with `(method, params)`.
pub type WildcardListener = Arc<dyn Fn(&str, &Value) + Send + Sync + 'static>;

/// Configuration for [`Client::connect`].
pub struct ClientOptions {
    /// Client metadata sent in the `initialize` handshake.
    pub client_info: ClientInfo,
    /// Capabilities advertised to the server.
    pub capabilities: InitializeCapabilities,
    /// Per-method listeners can be registered after construction with
    /// [`Client::on`]; this lets you preload some up front.
    pub initial_listeners: Vec<(String, NotificationListener)>,
    /// Maximum time to wait for the `initialize` response.
    pub handshake_timeout: Duration,
    /// Default per-request timeout. `None` disables.
    pub default_request_timeout: Option<Duration>,
}

impl ClientOptions {
    /// Create options with a minimal `clientInfo`. Sets sane defaults for
    /// everything else.
    pub fn new(name: impl Into<String>, version: impl Into<String>) -> Self {
        Self {
            client_info: ClientInfo {
                name: name.into(),
                title: None,
                version: version.into(),
            },
            capabilities: InitializeCapabilities::default(),
            initial_listeners: Vec::new(),
            handshake_timeout: Duration::from_secs(15),
            default_request_timeout: Some(Duration::from_secs(120)),
        }
    }

    /// Set `clientInfo.title`.
    #[must_use]
    pub fn with_title(mut self, title: impl Into<String>) -> Self {
        self.client_info.title = Some(title.into());
        self
    }

    /// Enable experimental APIs.
    #[must_use]
    pub fn with_experimental_api(mut self, on: bool) -> Self {
        self.capabilities.experimental_api = on;
        self
    }

    /// Opt out of specific notification methods.
    #[must_use]
    pub fn opt_out_notifications<I, S>(mut self, methods: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.capabilities.opt_out_notification_methods =
            Some(methods.into_iter().map(Into::into).collect());
        self
    }
}

/// Synchronous client for the Codex app-server.
///
/// Cheap to clone — the inner state is reference-counted. Cloning gives you
/// another handle that can issue requests against the same connection.
///
/// # Example
///
/// ```no_run
/// use codex_app_server_client::{Client, ClientOptions, ThreadStartParams};
///
/// let client = Client::connect_stdio(ClientOptions::new("my-app", "0.1.0"))?;
/// let resp = client.start_thread(&ThreadStartParams::default())?;
/// for ev in client.stream_turn(&resp.thread.id, "hello") {
///     println!("{ev:?}");
/// }
/// # Ok::<(), codex_app_server_client::CodexError>(())
/// ```
pub struct Client {
    inner: Arc<ClientInner>,
}

impl Clone for Client {
    fn clone(&self) -> Self {
        Self { inner: Arc::clone(&self.inner) }
    }
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("user_agent", &self.inner.initialize_response.user_agent)
            .field("closed", &self.inner.closed.load(Ordering::Relaxed))
            .finish()
    }
}

struct ClientInner {
    transport: Mutex<Box<dyn Transport>>,
    next_id: AtomicU64,
    pending: Mutex<HashMap<u64, Sender<Result<Value>>>>,
    method_listeners: Mutex<HashMap<String, Vec<NotificationListener>>>,
    wildcard_listeners: Mutex<Vec<WildcardListener>>,
    closed: AtomicBool,
    dispatcher: Mutex<Option<JoinHandle<()>>>,
    default_timeout: Option<Duration>,
    initialize_response: InitializeResponse,
}

impl Client {
    /// Spawn `codex app-server` over stdio with default options and complete
    /// the handshake.
    pub fn connect_stdio(options: ClientOptions) -> Result<Self> {
        Self::connect_stdio_with(options, StdioOptions::default())
    }

    /// Spawn `codex app-server` with custom stdio options.
    pub fn connect_stdio_with(options: ClientOptions, stdio: StdioOptions) -> Result<Self> {
        let transport = StdioTransport::with_options(stdio)?;
        Self::connect(options, Box::new(transport))
    }

    /// Construct a client over a caller-supplied transport. Use this for
    /// custom plumbing (alternate spawners, testing transports, etc.).
    pub fn connect(options: ClientOptions, mut transport: Box<dyn Transport>) -> Result<Self> {
        let ClientOptions {
            client_info,
            capabilities,
            initial_listeners,
            handshake_timeout,
            default_request_timeout,
        } = options;
        if client_info.name.is_empty() || client_info.version.is_empty() {
            return Err(CodexError::InvalidArgument(
                "client_info.name and client_info.version are required".into(),
            ));
        }

        let receiver = transport.take_receiver().ok_or_else(|| {
            CodexError::Protocol("transport did not yield a receiver".into())
        })?;

        // Send the initialize request (id 0).
        let init_params = InitializeParams { client_info, capabilities };
        let init_request = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 0u64,
            "method": "initialize",
            "params": init_params,
        });
        transport.send(&init_request)?;

        // Block-read messages until the initialize response arrives. Buffer
        // any notifications that come in during the handshake so the
        // dispatcher can replay them.
        let mut buffered: Vec<ServerMessage> = Vec::new();
        let deadline = Instant::now() + handshake_timeout;
        let init_response = loop {
            let remaining = deadline.checked_duration_since(Instant::now()).ok_or(
                CodexError::Timeout(handshake_timeout),
            )?;
            match receiver.recv_timeout(remaining) {
                Ok(TransportMessage::Message(ServerMessage::Response(resp))) if id_is_zero(&resp.id) => {
                    if let Some(err) = resp.error {
                        return Err(CodexError::Rpc {
                            code: err.code,
                            message: err.message,
                            data: err.data,
                        });
                    }
                    let result = resp.result.unwrap_or(Value::Null);
                    let parsed: InitializeResponse = serde_json::from_value(result)?;
                    break parsed;
                }
                Ok(TransportMessage::Message(other)) => buffered.push(other),
                Ok(TransportMessage::ParseError(err)) => {
                    // A bad line shouldn't kill the handshake — keep going.
                    eprintln!("[codex-app-server-client] parse error during handshake: {err}");
                }
                Ok(TransportMessage::Closed { exit_code }) => {
                    return Err(CodexError::TransportClosed(
                        exit_code.map(|c| format!("exit code {c}")),
                    ));
                }
                Err(RecvTimeoutError::Timeout) => return Err(CodexError::Timeout(handshake_timeout)),
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(CodexError::TransportClosed(None));
                }
            }
        };

        // Send the `initialized` notification.
        transport.send(&serde_json::json!({
            "jsonrpc": "2.0",
            "method": "initialized",
            "params": {},
        }))?;

        let inner = Arc::new(ClientInner {
            transport: Mutex::new(transport),
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
            method_listeners: Mutex::new(
                initial_listeners
                    .into_iter()
                    .fold(HashMap::<String, Vec<_>>::new(), |mut acc, (m, l)| {
                        acc.entry(m).or_default().push(l);
                        acc
                    }),
            ),
            wildcard_listeners: Mutex::new(Vec::new()),
            closed: AtomicBool::new(false),
            dispatcher: Mutex::new(None),
            default_timeout: default_request_timeout,
            initialize_response: init_response,
        });

        // Replay handshake-buffered notifications and start the dispatcher.
        let dispatcher_inner = Arc::clone(&inner);
        let dispatcher = thread::Builder::new()
            .name("codex-app-server-dispatcher".into())
            .spawn(move || run_dispatcher(receiver, dispatcher_inner, buffered))
            .map_err(|e| {
                CodexError::Io(std::io::Error::other(format!("spawn dispatcher: {e}")))
            })?;
        *inner.dispatcher.lock().unwrap() = Some(dispatcher);

        Ok(Self { inner })
    }

    /// Result of the `initialize` handshake (userAgent, codexHome, etc.).
    #[must_use]
    pub fn initialize_response(&self) -> &InitializeResponse {
        &self.inner.initialize_response
    }

    /// Whether the client has been closed (explicitly or because the
    /// transport died).
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::SeqCst)
    }

    /// Send a typed JSON-RPC request and decode the response.
    pub fn request<P, R>(&self, method: &str, params: &P) -> Result<R>
    where
        P: Serialize,
        R: DeserializeOwned,
    {
        let value = self.request_value(method, &serde_json::to_value(params)?)?;
        Ok(serde_json::from_value(value)?)
    }

    /// Send a JSON-RPC request returning the raw `serde_json::Value` result.
    pub fn request_value(&self, method: &str, params: &Value) -> Result<Value> {
        self.request_value_with_timeout(method, params, self.inner.default_timeout)
    }

    /// Send a JSON-RPC request with an explicit timeout.
    pub fn request_value_with_timeout(
        &self,
        method: &str,
        params: &Value,
        timeout: Option<Duration>,
    ) -> Result<Value> {
        if self.is_closed() {
            return Err(CodexError::ClientClosed);
        }
        let id = self.inner.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = mpsc::channel::<Result<Value>>();
        self.inner.pending.lock().unwrap().insert(id, tx);

        let envelope = serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });

        if let Err(err) = self.inner.transport.lock().unwrap().send(&envelope) {
            self.inner.pending.lock().unwrap().remove(&id);
            return Err(err);
        }

        let result = match timeout {
            Some(d) => match rx.recv_timeout(d) {
                Ok(r) => r,
                Err(RecvTimeoutError::Timeout) => {
                    self.inner.pending.lock().unwrap().remove(&id);
                    Err(CodexError::Timeout(d))
                }
                Err(RecvTimeoutError::Disconnected) => {
                    self.inner.pending.lock().unwrap().remove(&id);
                    Err(CodexError::TransportClosed(None))
                }
            },
            None => rx.recv().map_err(|_| CodexError::TransportClosed(None))?,
        };
        result
    }

    /// Send a JSON-RPC notification (no response expected).
    pub fn notify<P: Serialize>(&self, method: &str, params: &P) -> Result<()> {
        if self.is_closed() {
            return Err(CodexError::ClientClosed);
        }
        let envelope = serde_json::json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        self.inner.transport.lock().unwrap().send(&envelope)
    }

    /// Subscribe to a specific notification method. The returned guard
    /// unsubscribes on drop.
    pub fn on<F>(&self, method: impl Into<String>, listener: F) -> Subscription
    where
        F: Fn(&Value) + Send + Sync + 'static,
    {
        let arc: NotificationListener = Arc::new(listener);
        let key = method.into();
        let id = Arc::as_ptr(&arc).cast::<()>() as usize;
        let mut map = self.inner.method_listeners.lock().unwrap();
        map.entry(key.clone()).or_default().push(Arc::clone(&arc));
        drop(map);
        Subscription {
            inner: Arc::clone(&self.inner),
            kind: SubscriptionKind::Method { method: key, id },
            _keepalive: Some(arc),
            _keepalive_wild: None,
        }
    }

    /// Subscribe to every notification.
    pub fn on_any<F>(&self, listener: F) -> Subscription
    where
        F: Fn(&str, &Value) + Send + Sync + 'static,
    {
        let arc: WildcardListener = Arc::new(listener);
        let id = Arc::as_ptr(&arc).cast::<()>() as usize;
        self.inner
            .wildcard_listeners
            .lock()
            .unwrap()
            .push(Arc::clone(&arc));
        Subscription {
            inner: Arc::clone(&self.inner),
            kind: SubscriptionKind::Wildcard { id },
            _keepalive: None,
            _keepalive_wild: Some(arc),
        }
    }

    // ---------- typed conveniences ----------

    /// `thread/start`
    pub fn start_thread(&self, params: &ThreadStartParams) -> Result<ThreadStartResponse> {
        self.request("thread/start", params)
    }

    /// `thread/resume`
    pub fn resume_thread(&self, thread_id: impl Into<String>) -> Result<ThreadStartResponse> {
        self.request(
            "thread/resume",
            &ThreadResumeParams { thread_id: thread_id.into(), exclude_turns: None },
        )
    }

    /// `turn/start`
    pub fn start_turn(&self, params: &TurnStartParams) -> Result<TurnStartResponse> {
        self.request("turn/start", params)
    }

    /// `turn/interrupt`
    pub fn interrupt_turn(&self, params: &TurnInterruptParams) -> Result<()> {
        let _: Value = self.request("turn/interrupt", params)?;
        Ok(())
    }

    /// `account/read`
    pub fn read_account(&self) -> Result<GetAccountResponse> {
        self.request("account/read", &GetAccountParams { refresh_token: false })
    }

    /// `account/login/start`
    pub fn start_login(&self, params: &LoginAccountParams) -> Result<LoginAccountResponse> {
        self.request("account/login/start", params)
    }

    /// `account/login/cancel`
    pub fn cancel_login(&self, login_id: impl Into<String>) -> Result<()> {
        let _: Value = self.request(
            "account/login/cancel",
            &serde_json::json!({ "loginId": login_id.into() }),
        )?;
        Ok(())
    }

    /// `account/logout`
    pub fn logout(&self) -> Result<()> {
        let _: Value = self
            .request_value("account/logout", &Value::Object(serde_json::Map::default()))?;
        Ok(())
    }

    /// `model/list`
    pub fn list_models(&self, params: &ModelListParams) -> Result<ModelListResponse> {
        self.request("model/list", params)
    }

    /// Wait for an `account/login/completed` notification, optionally
    /// filtered by `loginId`. Blocks the current thread.
    pub fn await_login_completed(
        &self,
        login_id: Option<&str>,
        timeout: Duration,
    ) -> Result<AccountLoginCompletedNotification> {
        let (tx, rx) = mpsc::channel();
        let login_id = login_id.map(ToOwned::to_owned);
        let sub = self.on("account/login/completed", move |params| {
            // Try parsing; ignore if it doesn't match the expected shape.
            if let Ok(notif) =
                serde_json::from_value::<AccountLoginCompletedNotification>(params.clone())
            {
                if let Some(filter) = &login_id {
                    if notif.login_id.as_deref() != Some(filter.as_str()) {
                        return;
                    }
                }
                let _ = tx.send(notif);
            }
        });
        let result = rx.recv_timeout(timeout).map_err(|err| match err {
            RecvTimeoutError::Timeout => CodexError::Timeout(timeout),
            RecvTimeoutError::Disconnected => CodexError::TransportClosed(None),
        });
        drop(sub);
        result
    }

    /// Stream a turn as an iterator of [`crate::TurnEvent`]s.
    pub fn stream_turn(
        &self,
        thread_id: impl Into<String>,
        input: impl Into<TurnInput>,
    ) -> TurnStream {
        TurnStream::start(self.clone(), thread_id.into(), input.into(), serde_json::Map::new())
    }

    /// Run a turn to completion, calling `on_event` for each event and
    /// returning the final [`Turn`]. Errors if the turn ends with status
    /// `failed`.
    pub fn run_turn<F>(
        &self,
        thread_id: impl Into<String>,
        input: impl Into<TurnInput>,
        mut on_event: F,
    ) -> Result<Turn>
    where
        F: FnMut(&crate::protocol::TurnEvent),
    {
        let mut final_turn: Option<Turn> = None;
        let stream = self.stream_turn(thread_id, input);
        for ev in stream {
            on_event(&ev);
            if let crate::protocol::TurnEvent::TurnCompleted { turn } = &ev {
                final_turn = Some(turn.clone());
            }
        }
        let turn = final_turn.ok_or_else(|| {
            CodexError::Protocol("turn ended without turn/completed event".into())
        })?;
        if turn.status == crate::protocol::TurnStatus::Failed {
            return Err(CodexError::TurnFailed {
                message: turn
                    .error
                    .as_ref()
                    .map_or_else(|| "unknown".into(), |e| e.message.clone()),
                details: turn.error.and_then(|e| e.codex_error_info),
            });
        }
        Ok(turn)
    }

    /// Close the client, shutting down the transport and joining background
    /// threads. Subsequent calls are no-ops.
    pub fn close(&self) -> Result<()> {
        if self.inner.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        // Close the transport so the dispatcher thread sees the channel
        // disconnect and exits.
        let _ = self.inner.transport.lock().unwrap().close();
        // Cancel any in-flight requests.
        let mut pending = self.inner.pending.lock().unwrap();
        for (_, sender) in pending.drain() {
            let _ = sender.send(Err(CodexError::ClientClosed));
        }
        drop(pending);
        if let Some(handle) = self.inner.dispatcher.lock().unwrap().take() {
            let _ = handle.join();
        }
        Ok(())
    }
}

impl Drop for ClientInner {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
        // Best-effort: close the transport and join the dispatcher. Errors
        // here are swallowed because Drop can't propagate them.
        let _ = self.transport.lock().unwrap().close();
        let mut pending = self.pending.lock().unwrap();
        for (_, sender) in pending.drain() {
            let _ = sender.send(Err(CodexError::ClientClosed));
        }
        drop(pending);
        if let Some(handle) = self.dispatcher.lock().unwrap().take() {
            let _ = handle.join();
        }
    }
}

// ---------- subscription handle ----------

enum SubscriptionKind {
    /// Per-method subscription. `id` is the address-as-usize of the Arc data
    /// pointer, used for identity comparison only (never dereferenced).
    Method { method: String, id: usize },
    /// Wildcard subscription.
    Wildcard { id: usize },
}

/// RAII guard returned by [`Client::on`] / [`Client::on_any`]. Drop to
/// unsubscribe.
///
/// Cloning isn't supported because unsubscribing twice should be a no-op,
/// not silently sticky.
pub struct Subscription {
    inner: Arc<ClientInner>,
    kind: SubscriptionKind,
    _keepalive: Option<NotificationListener>,
    _keepalive_wild: Option<WildcardListener>,
}

impl Subscription {
    /// Explicitly unsubscribe. Equivalent to dropping the [`Subscription`].
    pub fn unsubscribe(self) {
        drop(self);
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        match &self.kind {
            SubscriptionKind::Method { method, id } => {
                if let Ok(mut map) = self.inner.method_listeners.lock() {
                    if let Some(list) = map.get_mut(method) {
                        list.retain(|cb| Arc::as_ptr(cb).cast::<()>() as usize != *id);
                        if list.is_empty() {
                            map.remove(method);
                        }
                    }
                }
            }
            SubscriptionKind::Wildcard { id } => {
                if let Ok(mut list) = self.inner.wildcard_listeners.lock() {
                    list.retain(|cb| Arc::as_ptr(cb).cast::<()>() as usize != *id);
                }
            }
        }
    }
}

// ---------- dispatcher ----------

// rx and inner are consumed: they're owned by the dispatcher thread for its
// entire lifetime.
#[allow(clippy::needless_pass_by_value)]
fn run_dispatcher(
    rx: Receiver<TransportMessage>,
    inner: Arc<ClientInner>,
    buffered: Vec<ServerMessage>,
) {
    for msg in buffered {
        dispatch(&inner, msg);
    }
    while let Ok(msg) = rx.recv() {
        match msg {
            TransportMessage::Message(server_msg) => dispatch(&inner, server_msg),
            TransportMessage::ParseError(err) => {
                eprintln!("[codex-app-server-client] parse error: {err}");
            }
            TransportMessage::Closed { exit_code } => {
                inner.closed.store(true, Ordering::SeqCst);
                let mut pending = inner.pending.lock().unwrap();
                for (_, sender) in pending.drain() {
                    let _ = sender.send(Err(CodexError::TransportClosed(
                        exit_code.map(|c| format!("exit code {c}")),
                    )));
                }
                return;
            }
        }
    }
    // Channel disconnected without an explicit Closed.
    inner.closed.store(true, Ordering::SeqCst);
    let mut pending = inner.pending.lock().unwrap();
    for (_, sender) in pending.drain() {
        let _ = sender.send(Err(CodexError::TransportClosed(None)));
    }
}

fn dispatch(inner: &ClientInner, msg: ServerMessage) {
    match msg {
        ServerMessage::Response(JsonRpcResponse { id, result, error, .. }) => {
            let Some(id) = id.as_u64() else {
                // We never send string ids.
                eprintln!("[codex-app-server-client] response with non-numeric id: {id}");
                return;
            };
            let sender = inner.pending.lock().unwrap().remove(&id);
            if let Some(sender) = sender {
                let result = if let Some(err) = error {
                    Err(CodexError::Rpc {
                        code: err.code,
                        message: err.message,
                        data: err.data,
                    })
                } else {
                    Ok(result.unwrap_or(Value::Null))
                };
                let _ = sender.send(result);
            }
        }
        ServerMessage::Notification(notif) => {
            let listeners = {
                let map = inner.method_listeners.lock().unwrap();
                map.get(&notif.method).cloned().unwrap_or_default()
            };
            for cb in listeners {
                cb(&notif.params);
            }
            let wildcards = inner.wildcard_listeners.lock().unwrap().clone();
            for cb in wildcards {
                cb(&notif.method, &notif.params);
            }
        }
    }
}

fn id_is_zero(v: &Value) -> bool {
    v.as_u64() == Some(0) || v.as_i64() == Some(0)
}

// ---------- ergonomic input helper ----------

/// Either a plain string or a pre-built `Vec<UserInput>`. Lets callers write
/// `client.stream_turn(id, "hello")` or pass structured inputs.
pub enum TurnInput {
    Text(String),
    Items(Vec<UserInput>),
}

impl From<&str> for TurnInput {
    fn from(s: &str) -> Self {
        TurnInput::Text(s.to_owned())
    }
}
impl From<String> for TurnInput {
    fn from(s: String) -> Self {
        TurnInput::Text(s)
    }
}
impl From<Vec<UserInput>> for TurnInput {
    fn from(v: Vec<UserInput>) -> Self {
        TurnInput::Items(v)
    }
}

impl TurnInput {
    pub(crate) fn into_items(self) -> Vec<UserInput> {
        match self {
            TurnInput::Text(s) => vec![UserInput::text(s)],
            TurnInput::Items(v) => v,
        }
    }
}

// Helper for SERVER_OVERLOADED_CODE used by the Subscription guards.
const _: i32 = SERVER_OVERLOADED_CODE;
