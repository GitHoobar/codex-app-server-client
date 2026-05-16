//! Tests that drive the client through an in-memory mock transport. Build
//! with `cargo test --features _mock`.

#![cfg(feature = "_mock")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use codex_app_server_client::protocol::{IncomingNotification, JsonRpcResponse, ServerMessage};
use codex_app_server_client::transport::{MockHandle, MockTransport};
use codex_app_server_client::{
    Client, ClientOptions, CodexError, JsonRpcError, ModelListParams, ModelListResponse,
    SERVER_OVERLOADED_CODE, TurnEvent,
};

fn init_response() -> serde_json::Value {
    serde_json::json!({
        "userAgent": "codex/test",
        "codexHome": "/tmp/codex-home",
        "platformFamily": "unix",
        "platformOs": "darwin",
    })
}

/// Build a client + handle pair with the initialize response queued up. The
/// dispatcher will pick it up as soon as `connect` calls `send(initialize)`.
fn ready() -> (Client, MockHandle) {
    let transport = MockTransport::new();
    let handle = transport.handle();
    handle.inject(ServerMessage::Response(JsonRpcResponse {
        jsonrpc: Some("2.0".into()),
        id: serde_json::json!(0),
        result: Some(init_response()),
        error: None,
    }));
    let client = Client::connect(ClientOptions::new("test", "0.0.0"), Box::new(transport))
        .expect("connect");
    (client, handle)
}

#[test]
fn initialize_handshake_succeeds() {
    let (client, handle) = ready();
    let init = client.initialize_response();
    assert_eq!(init.user_agent, "codex/test");
    assert_eq!(init.platform_os, "darwin");
    // outbox: [0]=initialize, [1]=initialized
    handle
        .wait_outbox(2, Duration::from_millis(200))
        .expect("outbox");
    let out = handle.outbox();
    assert_eq!(out[0].get("method").unwrap(), "initialize");
    assert_eq!(out[1].get("method").unwrap(), "initialized");
    assert!(out[1].get("id").is_none(), "notifications must not have an id");
    client.close().unwrap();
}

#[test]
fn request_round_trip() {
    let (client, handle) = ready();

    // Fire the request from a thread; reply from this thread.
    let client2 = client.clone();
    let task = std::thread::spawn(move || -> ModelListResponse {
        client2
            .request::<_, ModelListResponse>("model/list", &ModelListParams::default())
            .expect("model/list")
    });

    // Wait until the client has sent the request (outbox length 3).
    handle
        .wait_outbox(3, Duration::from_millis(500))
        .expect("outbox");
    let sent = handle.outbox();
    assert_eq!(sent[2].get("method").unwrap(), "model/list");
    let req_id = sent[2].get("id").and_then(serde_json::Value::as_u64).unwrap();

    handle.inject(ServerMessage::Response(JsonRpcResponse {
        jsonrpc: Some("2.0".into()),
        id: serde_json::json!(req_id),
        result: Some(serde_json::json!({"data": [], "nextCursor": null})),
        error: None,
    }));
    let result = task.join().unwrap();
    assert!(result.data.is_empty());
    client.close().unwrap();
}

#[test]
fn rpc_error_propagates_from_request() {
    let (client, handle) = ready();
    let client2 = client.clone();
    let task = std::thread::spawn(move || {
        client2.request_value("model/list", &serde_json::json!({}))
    });
    handle
        .wait_outbox(3, Duration::from_millis(500))
        .expect("outbox");
    let req_id = handle.outbox()[2]
        .get("id")
        .and_then(serde_json::Value::as_u64)
        .unwrap();
    handle.inject(ServerMessage::Response(JsonRpcResponse {
        jsonrpc: Some("2.0".into()),
        id: serde_json::json!(req_id),
        result: None,
        error: Some(JsonRpcError {
            code: -32601,
            message: "method not found".into(),
            data: None,
        }),
    }));
    let err = task.join().unwrap().unwrap_err();
    assert!(matches!(err, CodexError::Rpc { code: -32601, .. }));
    client.close().unwrap();
}

#[test]
fn notifications_route_to_listeners() {
    let (client, handle) = ready();
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured_clone = captured.clone();
    let _sub = client.on("item/agentMessage/delta", move |params| {
        if let Some(delta) = params.get("delta").and_then(serde_json::Value::as_str) {
            captured_clone.lock().unwrap().push(delta.to_owned());
        }
    });
    for chunk in ["hello ", "world"] {
        handle.inject(ServerMessage::Notification(IncomingNotification {
            jsonrpc: Some("2.0".into()),
            method: "item/agentMessage/delta".into(),
            params: serde_json::json!({
                "threadId": "t",
                "turnId": "u",
                "itemId": "i",
                "delta": chunk
            }),
        }));
    }
    // Let the dispatcher thread drain.
    let deadline = std::time::Instant::now() + Duration::from_millis(500);
    loop {
        if captured.lock().unwrap().len() >= 2 {
            break;
        }
        assert!(
            std::time::Instant::now() <= deadline,
            "listener never fired"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(captured.lock().unwrap().concat(), "hello world");
    client.close().unwrap();
}

#[test]
fn unsubscribe_stops_notifications() {
    let (client, handle) = ready();
    let counter = Arc::new(Mutex::new(0_u32));
    let c2 = counter.clone();
    let sub = client.on("thread/closed", move |_| {
        *c2.lock().unwrap() += 1;
    });
    handle.inject(ServerMessage::Notification(IncomingNotification {
        jsonrpc: Some("2.0".into()),
        method: "thread/closed".into(),
        params: serde_json::json!({"threadId": "a"}),
    }));
    std::thread::sleep(Duration::from_millis(30));
    drop(sub);
    handle.inject(ServerMessage::Notification(IncomingNotification {
        jsonrpc: Some("2.0".into()),
        method: "thread/closed".into(),
        params: serde_json::json!({"threadId": "b"}),
    }));
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(*counter.lock().unwrap(), 1);
    client.close().unwrap();
}

#[test]
fn transport_close_during_handshake_errors() {
    let transport = MockTransport::new();
    let handle = transport.handle();
    handle.inject_closed(Some(1));
    let err = Client::connect(ClientOptions::new("t", "0.0.0"), Box::new(transport))
        .expect_err("expected error");
    assert!(matches!(err, CodexError::TransportClosed(_)), "{err:?}");
}

#[test]
fn rpc_error_during_initialize_propagates() {
    let transport = MockTransport::new();
    let handle = transport.handle();
    handle.inject(ServerMessage::Response(JsonRpcResponse {
        jsonrpc: Some("2.0".into()),
        id: serde_json::json!(0),
        result: None,
        error: Some(JsonRpcError {
            code: -32000,
            message: "bad init".into(),
            data: None,
        }),
    }));
    let err = Client::connect(ClientOptions::new("t", "0.0.0"), Box::new(transport))
        .expect_err("expected init error");
    assert!(matches!(err, CodexError::Rpc { code: -32000, .. }), "{err:?}");
}

#[test]
fn server_overloaded_classifies_correctly() {
    let err = CodexError::Rpc {
        code: SERVER_OVERLOADED_CODE,
        message: "busy".into(),
        data: None,
    };
    assert!(err.is_server_overloaded());
}

#[test]
fn request_after_close_errors() {
    let (client, _handle) = ready();
    client.close().unwrap();
    let err = client
        .request_value("model/list", &serde_json::json!({}))
        .unwrap_err();
    assert!(matches!(err, CodexError::ClientClosed));
}

#[test]
fn stream_turn_yields_events_until_completed() {
    let (client, handle) = ready();

    // Driver thread feeds the turn lifecycle as soon as it sees turn/start
    // in the outbox.
    let driver_handle = handle.clone();
    let _driver = std::thread::spawn(move || {
        // Wait for the turn/start request (outbox >= 3).
        let _ = driver_handle.wait_outbox(3, Duration::from_secs(1));
        let outbox = driver_handle.outbox();
        let req_id = outbox[2]
            .get("id")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        driver_handle.inject(ServerMessage::Response(JsonRpcResponse {
            jsonrpc: Some("2.0".into()),
            id: serde_json::json!(req_id),
            result: Some(serde_json::json!({
                "turn": {"id": "turn1", "status": "inProgress"}
            })),
            error: None,
        }));
        for chunk in ["a", "b"] {
            driver_handle.inject(ServerMessage::Notification(IncomingNotification {
                jsonrpc: Some("2.0".into()),
                method: "item/agentMessage/delta".into(),
                params: serde_json::json!({
                    "threadId": "thread1",
                    "turnId": "turn1",
                    "itemId": "i1",
                    "delta": chunk
                }),
            }));
        }
        driver_handle.inject(ServerMessage::Notification(IncomingNotification {
            jsonrpc: Some("2.0".into()),
            method: "turn/completed".into(),
            params: serde_json::json!({
                "threadId": "thread1",
                "turn": {"id": "turn1", "status": "completed"}
            }),
        }));
    });

    let mut collected = String::new();
    let mut completed = false;
    for ev in client.stream_turn("thread1", "hi") {
        match ev {
            TurnEvent::AgentMessageDelta { delta, .. } => collected.push_str(&delta),
            TurnEvent::TurnCompleted { .. } => {
                completed = true;
                break;
            }
            _ => {}
        }
    }
    assert!(completed);
    assert_eq!(collected, "ab");
    client.close().unwrap();
}
