use serde_json::{Map, Value, json};

/// Track the last committed DSH model attempt without inventing a phase for
/// tool-bound commentary, abandoned attempts, or empty completions.
#[derive(Default)]
pub(crate) struct FinalReply {
    candidate: Option<String>,
    settled: bool,
    reliable: bool,
}

impl FinalReply {
    pub(crate) fn new() -> Self {
        Self {
            reliable: true,
            ..Self::default()
        }
    }

    pub(crate) fn lost_events(&mut self) {
        self.reliable = false;
        self.candidate = None;
    }

    pub(crate) fn observe(&mut self, notification: &Value, session: &str) {
        if notification
            .pointer("/params/sessionId")
            .and_then(Value::as_str)
            .is_some_and(|id| id != session)
        {
            return;
        }
        match notification.get("method").and_then(Value::as_str) {
            Some("dsh/assistant-stream") => {
                let frame = &notification["params"]["frame"];
                let id = frame["attemptId"].as_str();
                match frame["type"].as_str() {
                    Some("start") => {
                        self.candidate = None;
                        self.settled = false;
                    }
                    Some("chunk")
                        if frame["chunk"]["type"] == "text-delta"
                            && frame["chunk"]["text"]
                                .as_str()
                                .is_some_and(|s| !s.is_empty()) =>
                    {
                        if let Some(id) = id {
                            self.candidate = Some(id.to_owned());
                            self.settled = false;
                        }
                    }
                    Some("end") if id == self.candidate.as_deref() => {
                        self.settled = frame["outcome"]["kind"] == "committed"
                            && frame["outcome"]["eventType"] == "assistant/message";
                    }
                    _ => {}
                }
            }
            Some("session.event")
                if notification
                    .pointer("/params/event/type")
                    .and_then(Value::as_str)
                    == Some("tool/call") =>
            {
                self.candidate = None;
                self.settled = false;
            }
            _ => {}
        }
    }

    pub(crate) fn message_id(&self) -> Option<&str> {
        if self.reliable && self.settled {
            self.candidate.as_deref()
        } else {
            None
        }
    }
}

pub(crate) fn final_meta() -> Map<String, Value> {
    Map::from_iter([(
        "jetbrains".to_string(),
        json!({"air": {"phase": "final_answer"}}),
    )])
}
