//! Runnable example. Requires `codex` on PATH and (for actually getting an
//! agent response) a logged-in account.
//!
//! ```text
//! cargo run --example basic -- "summarize the files in this directory"
//! ```

use std::io::Write;

use codex_app_server_client::{
    ApprovalPreset, AskForApproval, Client, ClientOptions, SandboxMode, ThreadStartParams,
    TurnEvent,
};

fn main() -> codex_app_server_client::Result<()> {
    let prompt = std::env::args().skip(1).collect::<Vec<_>>().join(" ");
    let prompt = if prompt.is_empty() {
        "say hello in five words".to_string()
    } else {
        prompt
    };

    let client = Client::connect_stdio(
        ClientOptions::new("codex-app-server-client-example", "0.1.0").with_title("Example"),
    )?;
    eprintln!("connected: {:?}", client.initialize_response());

    let auth = client.read_account()?;
    if auth.account.is_none() {
        eprintln!(
            "Not logged in. Run `codex login` first, or call client.start_login(...) from code."
        );
        client.close()?;
        std::process::exit(2);
    }
    eprintln!("account: {:?}", auth.account);

    let resp = client.start_thread(&ThreadStartParams {
        cwd: std::env::current_dir().ok().map(|p| p.display().to_string()),
        approval_policy: Some(AskForApproval::Preset(ApprovalPreset::Never)),
        sandbox: Some(SandboxMode::ReadOnly),
        ..Default::default()
    })?;
    eprintln!("thread: {}", resp.thread.id);

    let stdout = std::io::stdout();
    let final_turn = client.run_turn(&resp.thread.id, prompt.as_str(), |ev| match ev {
        TurnEvent::AgentMessageDelta { delta, .. } => {
            let mut h = stdout.lock();
            let _ = h.write_all(delta.as_bytes());
            let _ = h.flush();
        }
        TurnEvent::ItemCompleted { .. } => {
            let _ = writeln!(stdout.lock());
        }
        _ => {}
    })?;
    eprintln!(
        "\nfinal status: {:?}, durationMs: {:?}",
        final_turn.status, final_turn.duration_ms
    );
    client.close()?;
    Ok(())
}
