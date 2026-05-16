//! JSON-RPC envelopes and Codex app-server protocol types.
//!
//! Hand-rolled to match the schema produced by
//! `codex app-server generate-ts` (this crate was developed against codex
//! 0.130). For an exact, version-matched schema, run that command and import
//! its types — but for typical app integration the surface here is enough.
//!
//! Anything not modeled below can still be reached via [`Client::request`]
//! with `serde_json::Value` as the result type and `client.on(...)` for
//! notifications.

use serde::{Deserialize, Serialize};

// ---------- JSON-RPC envelopes ----------

/// JSON-RPC request envelope.
#[derive(Debug, Clone, Serialize)]
pub struct JsonRpcRequest<P> {
    pub jsonrpc: &'static str,
    pub id: u64,
    pub method: String,
    pub params: P,
}

/// JSON-RPC notification envelope (no `id`).
#[derive(Debug, Clone, Serialize)]
pub struct JsonRpcNotification<P> {
    pub jsonrpc: &'static str,
    pub method: String,
    pub params: P,
}

/// JSON-RPC response envelope, as we parse it off the wire. Either `result`
/// or `error` is set.
#[derive(Debug, Clone, Deserialize)]
pub struct JsonRpcResponse {
    #[allow(dead_code)]
    pub jsonrpc: Option<String>,
    pub id: serde_json::Value,
    #[serde(default)]
    pub result: Option<serde_json::Value>,
    #[serde(default)]
    pub error: Option<JsonRpcError>,
}

/// A JSON-RPC error payload.
#[derive(Debug, Clone, Deserialize)]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
    #[serde(default)]
    pub data: Option<serde_json::Value>,
}

/// An incoming notification from the server.
#[derive(Debug, Clone, Deserialize)]
pub struct IncomingNotification {
    #[allow(dead_code)]
    pub jsonrpc: Option<String>,
    pub method: String,
    #[serde(default)]
    pub params: serde_json::Value,
}

/// All messages the server can send: either a response to an outbound
/// request, or a notification.
#[derive(Debug, Clone)]
pub enum ServerMessage {
    /// JSON-RPC response keyed by request id.
    Response(JsonRpcResponse),
    /// JSON-RPC notification (no id).
    Notification(IncomingNotification),
}

// ---------- initialize ----------

/// Client metadata sent in the `initialize` handshake.
#[derive(Debug, Clone, Serialize)]
pub struct ClientInfo {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub version: String,
}

/// Capabilities negotiated during `initialize`.
#[derive(Debug, Clone, Serialize, Default)]
pub struct InitializeCapabilities {
    /// Opt into experimental API methods and fields.
    #[serde(rename = "experimentalApi")]
    pub experimental_api: bool,
    /// Exact notification method names to suppress for this connection.
    #[serde(rename = "optOutNotificationMethods", skip_serializing_if = "Option::is_none")]
    pub opt_out_notification_methods: Option<Vec<String>>,
}

/// Parameters sent with `initialize`.
#[derive(Debug, Clone, Serialize)]
pub struct InitializeParams {
    #[serde(rename = "clientInfo")]
    pub client_info: ClientInfo,
    pub capabilities: InitializeCapabilities,
}

/// Result of the `initialize` request.
#[derive(Debug, Clone, Deserialize)]
pub struct InitializeResponse {
    #[serde(rename = "userAgent")]
    pub user_agent: String,
    #[serde(rename = "codexHome")]
    pub codex_home: String,
    #[serde(rename = "platformFamily")]
    pub platform_family: String,
    #[serde(rename = "platformOs")]
    pub platform_os: String,
}

// ---------- shared enums ----------

/// Approval policy. Kebab-case strings as the server emits them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", untagged)]
pub enum AskForApproval {
    /// One of the simple presets.
    Preset(ApprovalPreset),
    /// Granular toggles.
    Granular {
        granular: GranularApproval,
    },
}

/// Built-in approval presets.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ApprovalPreset {
    Untrusted,
    OnFailure,
    OnRequest,
    Never,
}

/// Granular approval toggles. Mirrors the protocol shape; the high bool
/// count is intentional.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GranularApproval {
    pub sandbox_approval: bool,
    pub rules: bool,
    pub skill_approval: bool,
    pub request_permissions: bool,
    pub mcp_elicitations: bool,
}

/// Sandbox mode. Kebab-case strings as the server emits them.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SandboxMode {
    ReadOnly,
    WorkspaceWrite,
    DangerFullAccess,
}

/// Sandbox policy used at the turn level.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum SandboxPolicy {
    #[serde(rename = "dangerFullAccess")]
    DangerFullAccess,
    #[serde(rename = "readOnly")]
    ReadOnly {
        #[serde(rename = "networkAccess")]
        network_access: bool,
    },
    #[serde(rename = "workspaceWrite")]
    WorkspaceWrite {
        #[serde(rename = "writableRoots")]
        writable_roots: Vec<String>,
        #[serde(rename = "networkAccess")]
        network_access: bool,
        #[serde(rename = "excludeTmpdirEnvVar")]
        exclude_tmpdir_env_var: bool,
        #[serde(rename = "excludeSlashTmp")]
        exclude_slash_tmp: bool,
    },
}

// ---------- thread ----------

/// Parameters for `thread/start`. All fields are optional; the server applies
/// its own defaults.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ThreadStartParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(rename = "modelProvider", skip_serializing_if = "Option::is_none")]
    pub model_provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(rename = "approvalPolicy", skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<AskForApproval>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<SandboxMode>,
    #[serde(rename = "serviceName", skip_serializing_if = "Option::is_none")]
    pub service_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ephemeral: Option<bool>,
    /// Catch-all for fields not modeled here. Merged into the params object
    /// before sending.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Response from `thread/start`. We model only the universally-present
/// `thread` field; the rest can be decoded via `serde_json::Value` in the
/// `extra` map if you need it.
#[derive(Debug, Clone, Deserialize)]
pub struct ThreadStartResponse {
    pub thread: Thread,
    /// Raw response payload for fields we don't model.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// A Codex thread. Only the load-bearing fields are typed; the rest live in
/// `extra`.
#[derive(Debug, Clone, Deserialize)]
pub struct Thread {
    pub id: String,
    #[serde(default)]
    pub preview: String,
    #[serde(default)]
    pub ephemeral: bool,
    /// Everything else.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Parameters for `thread/resume`.
#[derive(Debug, Clone, Serialize)]
pub struct ThreadResumeParams {
    #[serde(rename = "threadId")]
    pub thread_id: String,
    #[serde(rename = "excludeTurns", skip_serializing_if = "Option::is_none")]
    pub exclude_turns: Option<bool>,
}

// ---------- turn ----------

/// Status of a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TurnStatus {
    Completed,
    Interrupted,
    Failed,
    InProgress,
}

/// Error attached to a failed turn.
#[derive(Debug, Clone, Deserialize)]
pub struct TurnError {
    pub message: String,
    #[serde(rename = "codexErrorInfo", default)]
    pub codex_error_info: Option<serde_json::Value>,
    #[serde(rename = "additionalDetails", default)]
    pub additional_details: Option<String>,
}

/// A turn. Only the universally-useful fields are typed; the items list lives
/// in `extra` (its shape is large and version-dependent).
#[derive(Debug, Clone, Deserialize)]
pub struct Turn {
    pub id: String,
    pub status: TurnStatus,
    #[serde(default)]
    pub error: Option<TurnError>,
    #[serde(rename = "durationMs", default)]
    pub duration_ms: Option<u64>,
    /// Everything else (items, itemsView, timestamps, etc.).
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// User input item attached to a turn.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum UserInput {
    #[serde(rename = "text")]
    Text {
        text: String,
        #[serde(rename = "text_elements", default)]
        text_elements: Vec<serde_json::Value>,
    },
    #[serde(rename = "image")]
    Image { url: String },
    #[serde(rename = "localImage")]
    LocalImage { path: String },
    #[serde(rename = "skill")]
    Skill { name: String, path: String },
    #[serde(rename = "mention")]
    Mention { name: String, path: String },
}

impl UserInput {
    /// Convenience constructor for a plain text input with no element spans.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        UserInput::Text {
            text: text.into(),
            text_elements: Vec::new(),
        }
    }
}

/// Parameters for `turn/start`.
#[derive(Debug, Clone, Serialize)]
pub struct TurnStartParams {
    #[serde(rename = "threadId")]
    pub thread_id: String,
    pub input: Vec<UserInput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(rename = "approvalPolicy", skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<AskForApproval>,
    #[serde(rename = "sandboxPolicy", skip_serializing_if = "Option::is_none")]
    pub sandbox_policy: Option<SandboxPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Anything not modeled (effort, summary, etc.).
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

impl TurnStartParams {
    /// Shorthand for a plain-text turn.
    #[must_use]
    pub fn new(thread_id: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            thread_id: thread_id.into(),
            input: vec![UserInput::text(text)],
            cwd: None,
            approval_policy: None,
            sandbox_policy: None,
            model: None,
            extra: serde_json::Map::new(),
        }
    }
}

/// Response from `turn/start`.
#[derive(Debug, Clone, Deserialize)]
pub struct TurnStartResponse {
    pub turn: Turn,
}

/// Parameters for `turn/interrupt`.
#[derive(Debug, Clone, Serialize)]
pub struct TurnInterruptParams {
    #[serde(rename = "threadId")]
    pub thread_id: String,
    #[serde(rename = "turnId")]
    pub turn_id: String,
}

// ---------- account / auth ----------

/// Parameters for `account/read`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct GetAccountParams {
    /// Force a token refresh if applicable.
    #[serde(rename = "refreshToken")]
    pub refresh_token: bool,
}

/// Result of `account/read`.
#[derive(Debug, Clone, Deserialize)]
pub struct GetAccountResponse {
    #[serde(default)]
    pub account: Option<serde_json::Value>,
    #[serde(rename = "requiresOpenaiAuth", default)]
    pub requires_openai_auth: bool,
}

/// Parameters for `account/login/start`.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type")]
pub enum LoginAccountParams {
    #[serde(rename = "apiKey")]
    ApiKey {
        #[serde(rename = "apiKey")]
        api_key: String,
    },
    #[serde(rename = "chatgpt")]
    ChatGpt {
        #[serde(rename = "codexStreamlinedLogin", skip_serializing_if = "Option::is_none")]
        codex_streamlined_login: Option<bool>,
    },
    #[serde(rename = "chatgptDeviceCode")]
    ChatGptDeviceCode,
    #[serde(rename = "chatgptAuthTokens")]
    ChatGptAuthTokens {
        #[serde(rename = "accessToken")]
        access_token: String,
        #[serde(rename = "chatgptAccountId")]
        chatgpt_account_id: String,
        #[serde(rename = "chatgptPlanType", skip_serializing_if = "Option::is_none")]
        chatgpt_plan_type: Option<String>,
    },
}

/// Result of `account/login/start`.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type")]
pub enum LoginAccountResponse {
    #[serde(rename = "apiKey")]
    ApiKey,
    #[serde(rename = "chatgpt")]
    ChatGpt {
        #[serde(rename = "loginId")]
        login_id: String,
        #[serde(rename = "authUrl")]
        auth_url: String,
    },
    #[serde(rename = "chatgptDeviceCode")]
    ChatGptDeviceCode {
        #[serde(rename = "loginId")]
        login_id: String,
        #[serde(rename = "verificationUrl")]
        verification_url: String,
        #[serde(rename = "userCode")]
        user_code: String,
    },
    #[serde(rename = "chatgptAuthTokens")]
    ChatGptAuthTokens,
}

/// Notification body for `account/login/completed`.
#[derive(Debug, Clone, Deserialize)]
pub struct AccountLoginCompletedNotification {
    #[serde(rename = "loginId")]
    pub login_id: Option<String>,
    pub success: bool,
    #[serde(default)]
    pub error: Option<String>,
}

// ---------- model ----------

/// Parameters for `model/list`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ModelListParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(rename = "includeHidden", skip_serializing_if = "Option::is_none")]
    pub include_hidden: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// One entry in `model/list`'s response.
#[derive(Debug, Clone, Deserialize)]
pub struct ModelInfo {
    pub id: String,
    pub model: String,
    #[serde(rename = "displayName")]
    pub display_name: String,
    /// Everything else (hidden flag, reasoning efforts, etc.).
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Result of `model/list`.
#[derive(Debug, Clone, Deserialize)]
pub struct ModelListResponse {
    pub data: Vec<ModelInfo>,
    #[serde(rename = "nextCursor", default)]
    pub next_cursor: Option<String>,
}

// ---------- streamed events ----------

/// Events surfaced by [`crate::TurnStream`]. Each variant corresponds to a
/// notification method. Unknown methods fall through to [`TurnEvent::Other`].
#[derive(Debug, Clone)]
pub enum TurnEvent {
    /// `turn/started`
    TurnStarted { turn: Turn },
    /// `turn/completed`
    TurnCompleted { turn: Turn },
    /// `turn/diff/updated`
    DiffUpdated { unified_diff: String },
    /// `turn/plan/updated`
    PlanUpdated { params: serde_json::Value },
    /// `item/started`
    ItemStarted { item: serde_json::Value },
    /// `item/completed`
    ItemCompleted { item: serde_json::Value },
    /// `item/agentMessage/delta`
    AgentMessageDelta { item_id: String, delta: String },
    /// `item/plan/delta`
    PlanDelta { item_id: String, delta: String },
    /// `item/reasoning/textDelta`
    ReasoningTextDelta { item_id: String, delta: String },
    /// `item/reasoning/summaryTextDelta`
    ReasoningSummaryDelta { item_id: String, delta: String },
    /// `item/commandExecution/outputDelta`
    CommandOutputDelta { item_id: String, chunk: String, stream: String },
    /// Forward-compat: an event we don't yet model.
    Other { method: String, params: serde_json::Value },
}
