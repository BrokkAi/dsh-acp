use serde_json::{Map, Value, json};

#[derive(Default)]
enum Recovery {
    #[default]
    Initial,
    AwaitingStart,
    Tracking(String),
}

/// Track the last committed DSH model attempt without inventing a phase for
/// tool-bound commentary, abandoned attempts, or empty completions.
#[derive(Default)]
pub(crate) struct FinalReply {
    candidate: Option<String>,
    settled: bool,
    recovery: Recovery,
}

impl FinalReply {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn lost_events(&mut self) {
        self.candidate = None;
        self.settled = false;
        self.recovery = Recovery::AwaitingStart;
    }

    pub(crate) fn observe(&mut self, notification: &Value, session: &str) {
        let incoming_session = notification
            .pointer("/params/sessionId")
            .and_then(Value::as_str);
        if incoming_session.is_some_and(|id| id != session) {
            return;
        }
        match notification.get("method").and_then(Value::as_str) {
            Some("dsh/assistant-stream") => {
                let frame = &notification["params"]["frame"];
                let id = frame["attemptId"].as_str();
                let eligible = match &self.recovery {
                    Recovery::Initial => true,
                    Recovery::AwaitingStart => false,
                    Recovery::Tracking(attempt) => id == Some(attempt.as_str()),
                };
                match frame["type"].as_str() {
                    Some("start") => {
                        self.candidate = None;
                        self.settled = false;
                        if !matches!(self.recovery, Recovery::Initial) {
                            self.recovery = match id
                                .filter(|id| !id.is_empty() && incoming_session == Some(session))
                            {
                                Some(id) => Recovery::Tracking(id.to_owned()),
                                None => Recovery::AwaitingStart,
                            };
                        }
                    }
                    Some("chunk")
                        if eligible
                            && frame["chunk"]["type"] == "text-delta"
                            && frame["chunk"]["text"]
                                .as_str()
                                .is_some_and(|s| !s.is_empty()) =>
                    {
                        if let Some(id) = id {
                            self.candidate = Some(id.to_owned());
                            self.settled = false;
                        }
                    }
                    Some("end") if eligible => {
                        if id == self.candidate.as_deref() {
                            self.settled = frame["outcome"]["kind"] == "committed"
                                && frame["outcome"]["eventType"] == "assistant/message";
                        }
                        if matches!(self.recovery, Recovery::Tracking(_)) {
                            self.recovery = Recovery::AwaitingStart;
                        }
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
                if matches!(self.recovery, Recovery::Tracking(_)) {
                    self.recovery = Recovery::AwaitingStart;
                }
            }
            _ => {}
        }
    }

    pub(crate) fn message_id(&self) -> Option<&str> {
        if self.settled {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(session: Option<&str>, frame: Value) -> Value {
        json!({"method": "dsh/assistant-stream", "params": {"sessionId": session, "frame": frame}})
    }

    fn start(id: &str) -> Value {
        json!({"type": "start", "attemptId": id})
    }

    fn chunk(id: &str) -> Value {
        json!({"type": "chunk", "attemptId": id, "chunk": {"type": "text-delta", "text": "answer"}})
    }

    fn end(id: &str, kind: &str) -> Value {
        json!({"type": "end", "attemptId": id, "outcome": {"kind": kind, "eventType": "assistant/message"}})
    }

    #[test]
    fn lag_requires_a_fresh_matching_attempt() {
        let mut reply = FinalReply::new();
        reply.observe(&stream(Some("own"), start("old")), "own");
        reply.lost_events();
        for frame in [chunk("old"), end("old", "committed")] {
            reply.observe(&stream(Some("own"), frame), "own");
        }
        assert_eq!(reply.message_id(), None);

        for session in [None, Some("foreign")] {
            reply.observe(&stream(session, start("tail")), "own");
            reply.observe(&stream(Some("own"), chunk("tail")), "own");
            reply.observe(&stream(Some("own"), end("tail", "committed")), "own");
            assert_eq!(reply.message_id(), None);
        }

        reply.observe(&stream(Some("own"), start("canceled")), "own");
        reply.observe(&stream(Some("own"), chunk("canceled")), "own");
        reply.observe(&stream(Some("own"), end("canceled", "canceled")), "own");
        reply.observe(&stream(Some("own"), chunk("canceled")), "own");
        reply.observe(&stream(Some("own"), end("canceled", "committed")), "own");
        assert_eq!(reply.message_id(), None);

        reply.observe(&stream(Some("own"), start("fresh")), "own");
        reply.observe(&stream(Some("own"), chunk("other")), "own");
        reply.observe(&stream(Some("own"), end("other", "committed")), "own");
        assert_eq!(reply.message_id(), None);
        reply.observe(&stream(Some("own"), chunk("fresh")), "own");
        reply.observe(&stream(Some("own"), end("fresh", "committed")), "own");
        assert_eq!(reply.message_id(), Some("fresh"));
    }
}
