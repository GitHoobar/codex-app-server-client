# codex-app-server-client

A typed Rust client for the [OpenAI Codex app-server](https://developers.openai.com/codex/app-server) JSON-RPC protocol.

The Codex app-server is the long-lived JSON-RPC interface that powers the official Codex VS Code extension, the Codex web app, and third-party IDE plugins. This crate makes it easy to embed Codex in your own Rust app:

- Spawns `codex app-server` over stdio and frames JSON-RPC 2.0 messages as JSONL
- Performs the `initialize` / `initialized` handshake
- Provides typed helpers for the common surface (`thread/start`, `turn/start`, `account/read`, `model/list`, …)
- Streams turns as a blocking `Iterator<Item = TurnEvent>`
- Offers a low-level `request` / `notify` / `on` escape hatch for anything not yet typed

## Design

Inspired by [the Bun-in-Rust migration](https://github.com/oven-sh/bun/pull/30412), the crate uses **no async runtime** and **only `serde`, `serde_json`, and `thiserror` as dependencies**. Concurrency is handled with `std::thread` and `std::sync::mpsc` — the dispatcher runs on its own thread and your application stays runtime-agnostic.

`Client` is internally `Arc`-backed, so cloning is cheap. All clones share the same connection.

## Install

Requires Rust 1.75+ and the `codex` CLI on `PATH` (default stdio transport).

```toml
[dependencies]
codex-app-server-client = "0.1"
```

## Quickstart

```rust
use codex_app_server_client::{
    ApprovalPreset, AskForApproval, Client, ClientOptions, SandboxMode,
    ThreadStartParams, TurnEvent,
};

fn main() -> codex_app_server_client::Result<()> {
    let client = Client::connect_stdio(
        ClientOptions::new("my-app", env!("CARGO_PKG_VERSION")),
    )?;

    let resp = client.start_thread(&ThreadStartParams {
        cwd: std::env::current_dir().ok().map(|p| p.display().to_string()),
        approval_policy: Some(AskForApproval::Preset(ApprovalPreset::Never)),
        sandbox: Some(SandboxMode::ReadOnly),
        ..Default::default()
    })?;

    for ev in client.stream_turn(&resp.thread.id, "summarize this repo") {
        if let TurnEvent::AgentMessageDelta { delta, .. } = ev {
            print!("{delta}");
        }
    }

    client.close()
}
```

## Authentication

```rust
use codex_app_server_client::{LoginAccountParams, LoginAccountResponse};
use std::time::Duration;

let auth = client.read_account()?;
if auth.account.is_none() {
    // API key
    client.start_login(LoginAccountParams::ApiKey {
        api_key: std::env::var("OPENAI_API_KEY").unwrap(),
    })?;

    // Or device code
    let resp = client.start_login(LoginAccountParams::ChatGptDeviceCode)?;
    if let LoginAccountResponse::ChatGptDeviceCode {
        login_id, verification_url, user_code,
    } = resp {
        println!("Open {verification_url} and enter {user_code}");
        client.await_login_completed(Some(&login_id), Duration::from_secs(300))?;
    }
}
```

## Low-level escape hatches

```rust
// Call any method, accepting a generic deserializable result.
let plugins: serde_json::Value = client.request("plugin/list", &serde_json::json!({ "limit": 20 }))?;

// Subscribe to any notification.
let _sub = client.on("item/fileChange/outputDelta", |params| {
    println!("file change: {params}");
});

// Subscribe to every notification.
let _all = client.on_any(|method, params| {
    println!("[event] {method} {params}");
});
```

Subscriptions are RAII guards — drop the `Subscription` to unsubscribe.

## Custom transports

```rust
use codex_app_server_client::{StdioOptions, Client, ClientOptions};
use std::path::PathBuf;

let stdio = StdioOptions {
    command: Some(PathBuf::from("/usr/local/bin/codex")),
    args: vec!["-c".into(), "model=\"o3\"".into()],
    ..Default::default()
};
let client = Client::connect_stdio_with(ClientOptions::new("my-app", "0.1.0"), stdio)?;
```

You can also implement the [`Transport`] trait yourself for custom plumbing (alternate spawners, in-process bridges, etc.).

## Schema fidelity

The protocol evolves between Codex versions. For an exact, version-matched schema, run:

```bash
codex app-server generate-ts --out ./schemas      # TypeScript
codex app-server generate-json-schema --out ./schemas  # JSON Schema
```

The hand-rolled types in this crate cover what most integrations need. Anything not modeled is reachable via `client.request_value(method, &params)`.

## Testing

```bash
cargo test                            # integration test (skips if codex isn't on PATH)
cargo test --features _mock           # mock-transport unit tests
cargo clippy --all-targets -- -D warnings
```

## License

MIT
