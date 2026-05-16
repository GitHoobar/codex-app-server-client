//! [`TurnStream`] — a blocking iterator over a turn's notifications.

use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::client::{Client, Subscription};
use crate::error::CodexError;
use crate::protocol::{Turn, TurnEvent, TurnStartParams, UserInput};

/// Iterator that yields [`TurnEvent`]s for a single turn. Iteration ends when
/// `turn/completed` arrives (or the client closes).
pub struct TurnStream {
    rx: Receiver<TurnEvent>,
    // Subscriptions are kept alive for the lifetime of the stream. When the
    // stream drops, the subs drop and the listeners detach.
    _subs: Vec<Subscription>,
    /// Holds the error raised by `turn/start`, if any. Surfaced on the first
    /// call to `next()`.
    startup_error: Option<CodexError>,
    finished: bool,
}

impl TurnStream {
    // `client` is cloned once per stream and stored in the closure for the
    // lifetime of the subscriptions; passing by value avoids an extra clone
    // at every call site.
    #[allow(clippy::needless_pass_by_value)]
    pub(crate) fn start(
        client: Client,
        thread_id: String,
        input: crate::client::TurnInput,
        extra: Map<String, Value>,
    ) -> Self {
        let (tx, rx) = mpsc::channel::<TurnEvent>();
        let tx = Arc::new(tx);

        // Subscribe to every relevant notification *before* sending the
        // turn/start request, so we don't drop events that arrive between
        // the response and our subscription.
        let mut subs = Vec::new();
        let thread_id_for_filter = thread_id.clone();

        for method in TURN_STREAM_METHODS {
            let tx = Arc::clone(&tx);
            let tid = thread_id_for_filter.clone();
            subs.push(client.on(*method, move |params| {
                // Filter by threadId when the notification includes one.
                if let Some(thread_id_field) = params.get("threadId").and_then(Value::as_str) {
                    if thread_id_field != tid {
                        return;
                    }
                }
                if let Some(event) = parse_event(method, params) {
                    let _ = tx.send(event);
                }
            }));
        }

        let params = TurnStartParams {
            thread_id,
            input: input.into_items(),
            cwd: None,
            approval_policy: None,
            sandbox_policy: None,
            model: None,
            extra,
        };

        let startup_error = client.start_turn(&params).err();

        Self {
            rx,
            _subs: subs,
            startup_error,
            finished: false,
        }
    }

    /// Build a `TurnStream` from raw inputs and extra params. Lets callers
    /// pass arbitrary turn options that aren't in the typed shorthand.
    pub fn new(
        client: &Client,
        thread_id: impl Into<String>,
        input: Vec<UserInput>,
        extra: Map<String, Value>,
    ) -> Self {
        Self::start(
            client.clone(),
            thread_id.into(),
            crate::client::TurnInput::Items(input),
            extra,
        )
    }
}

impl Iterator for TurnStream {
    type Item = TurnEvent;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        if let Some(err) = self.startup_error.take() {
            // Surface startup failure as a synthetic event so callers can
            // observe it. After this the iterator is done.
            self.finished = true;
            return Some(TurnEvent::Other {
                method: "error".into(),
                params: serde_json::json!({
                    "error": { "message": err.to_string() },
                    "source": "turn/start"
                }),
            });
        }
        if let Ok(event) = self.rx.recv() {
            if matches!(event, TurnEvent::TurnCompleted { .. }) {
                self.finished = true;
            }
            Some(event)
        } else {
            self.finished = true;
            None
        }
    }
}

const TURN_STREAM_METHODS: &[&str] = &[
    "turn/started",
    "turn/completed",
    "turn/diff/updated",
    "turn/plan/updated",
    "item/started",
    "item/completed",
    "item/agentMessage/delta",
    "item/plan/delta",
    "item/reasoning/textDelta",
    "item/reasoning/summaryTextDelta",
    "item/commandExecution/outputDelta",
];

fn parse_event(method: &str, params: &Value) -> Option<TurnEvent> {
    match method {
        "turn/started" => {
            let turn = params.get("turn")?;
            serde_json::from_value::<Turn>(turn.clone()).ok().map(|t| TurnEvent::TurnStarted { turn: t })
        }
        "turn/completed" => {
            let turn = params.get("turn")?;
            serde_json::from_value::<Turn>(turn.clone()).ok().map(|t| TurnEvent::TurnCompleted { turn: t })
        }
        "turn/diff/updated" => Some(TurnEvent::DiffUpdated {
            unified_diff: params
                .get("unifiedDiff")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned(),
        }),
        "turn/plan/updated" => Some(TurnEvent::PlanUpdated { params: params.clone() }),
        "item/started" => Some(TurnEvent::ItemStarted {
            item: params.get("item").cloned().unwrap_or(Value::Null),
        }),
        "item/completed" => Some(TurnEvent::ItemCompleted {
            item: params.get("item").cloned().unwrap_or(Value::Null),
        }),
        "item/agentMessage/delta" => Some(TurnEvent::AgentMessageDelta {
            item_id: str_field(params, "itemId"),
            delta: str_field(params, "delta"),
        }),
        "item/plan/delta" => Some(TurnEvent::PlanDelta {
            item_id: str_field(params, "itemId"),
            delta: str_field(params, "delta"),
        }),
        "item/reasoning/textDelta" => Some(TurnEvent::ReasoningTextDelta {
            item_id: str_field(params, "itemId"),
            delta: str_field(params, "delta"),
        }),
        "item/reasoning/summaryTextDelta" => Some(TurnEvent::ReasoningSummaryDelta {
            item_id: str_field(params, "itemId"),
            delta: str_field(params, "delta"),
        }),
        "item/commandExecution/outputDelta" => Some(TurnEvent::CommandOutputDelta {
            item_id: str_field(params, "itemId"),
            stream: str_field(params, "stream"),
            chunk: str_field(params, "chunk"),
        }),
        other => Some(TurnEvent::Other {
            method: other.to_owned(),
            params: params.clone(),
        }),
    }
}

fn str_field(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

