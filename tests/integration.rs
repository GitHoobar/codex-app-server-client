//! Integration tests against the real `codex app-server` binary. The test is
//! skipped (passes vacuously) when `codex` is not on PATH.

use std::process::Command;

use codex_app_server_client::{Client, ClientOptions};

fn codex_available() -> bool {
    Command::new("codex")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
}

#[test]
fn handshake_and_low_pressure_calls() {
    if !codex_available() {
        eprintln!("[skip] `codex` binary not on PATH");
        return;
    }

    let client = Client::connect_stdio(
        ClientOptions::new("codex-app-server-client-tests", "0.0.0").with_title("Tests"),
    )
    .expect("connect");

    let init = client.initialize_response();
    assert!(!init.user_agent.is_empty(), "userAgent should be non-empty");
    assert!(!init.platform_os.is_empty(), "platformOs should be non-empty");

    // Account read: shape only — we don't assume the user is logged in.
    let acct = client.read_account().expect("account/read");
    // requires_openai_auth is just a bool; assert we got a response shape.
    let _ = acct.requires_openai_auth;

    // Model list: don't assume any particular model is present.
    let models = client
        .list_models(&codex_app_server_client::ModelListParams {
            limit: Some(1),
            ..Default::default()
        })
        .expect("model/list");
    assert!(models.data.len() <= 1);

    client.close().expect("close");
}
