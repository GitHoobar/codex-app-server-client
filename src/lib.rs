//! Typed client for the `OpenAI` Codex app-server JSON-RPC protocol.
//!
//! Spawns (or attaches to) `codex app-server` and exposes a synchronous,
//! thread-safe [`Client`] for sending requests, subscribing to notifications,
//! and streaming turns as iterators.
//!
//! # Design
//!
//! - **No async runtime.** Inspired by the Bun-in-Rust migration, the client
//!   uses `std::thread` and `std::sync::mpsc` instead of an async executor.
//!   This keeps dependencies minimal (serde + thiserror) and avoids forcing
//!   an async runtime on the embedding application.
//! - **Cheap clones.** `Client` is `Arc`-internal — clone it as much as you
//!   like; all clones talk to the same connection.
//! - **Typed surface where it matters; escape hatches everywhere else.**
//!   `start_thread`, `start_turn`, `read_account`, `list_models`, etc. are
//!   typed. For methods we don't model, use [`Client::request_value`].
//!
//! # Quickstart
//!
//! ```no_run
//! use codex_app_server_client::{Client, ClientOptions, ThreadStartParams, AskForApproval, ApprovalPreset, SandboxMode};
//!
//! let client = Client::connect_stdio(ClientOptions::new("my-app", "0.1.0"))?;
//! let resp = client.start_thread(&ThreadStartParams {
//!     cwd: Some(std::env::current_dir()?.display().to_string()),
//!     approval_policy: Some(AskForApproval::Preset(ApprovalPreset::Never)),
//!     sandbox: Some(SandboxMode::ReadOnly),
//!     ..Default::default()
//! })?;
//!
//! let turn = client.run_turn(&resp.thread.id, "summarize this repo", |ev| {
//!     if let codex_app_server_client::TurnEvent::AgentMessageDelta { delta, .. } = ev {
//!         print!("{delta}");
//!     }
//! })?;
//! println!("\nturn status: {:?}", turn.status);
//! # Ok::<(), codex_app_server_client::CodexError>(())
//! ```

#![deny(unsafe_op_in_unsafe_fn)]
#![warn(rust_2018_idioms)]

pub mod client;
pub mod error;
pub mod protocol;
pub mod stream;
pub mod transport;

pub use client::{Client, ClientOptions, Subscription, TurnInput};
pub use error::{CodexError, Result, SERVER_OVERLOADED_CODE};
pub use protocol::{
    AccountLoginCompletedNotification, ApprovalPreset, AskForApproval, ClientInfo,
    GetAccountParams, GetAccountResponse, GranularApproval, InitializeCapabilities,
    InitializeParams, InitializeResponse, JsonRpcError, JsonRpcNotification, JsonRpcRequest,
    JsonRpcResponse, LoginAccountParams, LoginAccountResponse, ModelInfo, ModelListParams,
    ModelListResponse, SandboxMode, SandboxPolicy, Thread, ThreadResumeParams, ThreadStartParams,
    ThreadStartResponse, Turn, TurnError, TurnEvent, TurnInterruptParams, TurnStartParams,
    TurnStartResponse, TurnStatus, UserInput,
};
pub use stream::TurnStream;
pub use transport::{StdioOptions, StdioTransport, Transport};
