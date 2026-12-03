//! # AG-UI wire protocol types
//!
//! The [AG-UI](https://docs.ag-ui.com) protocol surface (there is no official
//! Rust SDK): the request bodies a frontend posts ([`RunAgentInput`] and its
//! resume items) and the canonical message-part builders.
//!
//! The server-to-client event stream is the protocol-neutral
//! [`AgentEvent`](crate::agui::event::AgentEvent), whose JSON form is the AG-UI
//! event shape. [`AguiEvent`] is kept as an alias for it.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub use crate::agui::event::{AgentEvent, Interrupt, RunOutcome};

/// The AG-UI name for [`AgentEvent`]. Kept so existing code keeps compiling;
/// new code should name [`AgentEvent`].
pub type AguiEvent = AgentEvent;

/// Input body posted by the frontend to start (or resume) a run.
///
/// `Serialize` is derived so the input can ride on a durable
/// [worker job](crate::agui::worker) payload when a run is handed off to the
/// background queue.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunAgentInput {
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub resume: Vec<ResumeItem>,
}

/// A single resume instruction, answering a prior [`Interrupt`].
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResumeItem {
    pub interrupt_id: String,
    pub payload: ResumePayload,
}

/// Payload for a [`ResumeItem`]: an approve/deny gate, plus optional `input` for
/// an `ask_user` interrupt (the user's answer to a clarifying question).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ResumePayload {
    pub approved: bool,
    /// The user's answer when resuming an `ask_user` interrupt.
    #[serde(default)]
    pub input: Option<Value>,
}

/// Canonical "text" message part.
#[must_use]
pub fn part_text(text: &str) -> Value {
    json!({ "type": "text", "text": text })
}

/// Canonical "tool_use" message part.
#[must_use]
pub fn part_tool_use(tool_call_id: &str, name: &str, input: &Value) -> Value {
    json!({
        "type": "tool_use",
        "toolCallId": tool_call_id,
        "name": name,
        "input": input,
    })
}

/// Canonical "tool_result" message part.
#[must_use]
pub fn part_tool_result(tool_call_id: &str, status: &str, content: &Value) -> Value {
    json!({
        "type": "tool_result",
        "toolCallId": tool_call_id,
        "status": status,
        "content": content,
    })
}

/// A "thinking" message part (the model's persisted reasoning).
#[must_use]
pub fn part_thinking(text: &str) -> Value {
    json!({ "type": "thinking", "text": text })
}

/// An "image" message part (a URL or data URL) — for multimodal/vision turns.
#[must_use]
pub fn part_image(url: &str) -> Value {
    json!({ "type": "image", "url": url })
}

/// A "citation" message part linking an answer to a source (a memory/artifact id
/// or URL) — provenance the UI can render inline.
#[must_use]
pub fn part_citation(text: &str, source: &str, url: Option<&str>) -> Value {
    json!({
        "type": "citation",
        "text": text,
        "source": source,
        "url": url,
    })
}

#[cfg(all(test, feature = "agui"))]
mod tests {
    use super::*;

    fn ser(ev: &AgentEvent) -> Value {
        serde_json::to_value(ev).unwrap()
    }

    #[test]
    fn run_started_wire_shape() {
        let v = ser(&AgentEvent::RunStarted {
            thread_id: "t1".into(),
            run_id: "r1".into(),
        });
        assert_eq!(v["type"], "RUN_STARTED");
        assert_eq!(v["threadId"], "t1");
        assert_eq!(v["runId"], "r1");
    }

    #[test]
    fn text_message_events_wire_shape() {
        assert_eq!(
            ser(&AgentEvent::TextMessageStart {
                message_id: "m1".into(),
                role: "assistant".into()
            })["type"],
            "TEXT_MESSAGE_START"
        );
        let c = ser(&AgentEvent::TextMessageContent {
            message_id: "m1".into(),
            delta: "hi".into(),
        });
        assert_eq!(c["type"], "TEXT_MESSAGE_CONTENT");
        assert_eq!(c["messageId"], "m1");
        assert_eq!(c["delta"], "hi");
        assert_eq!(
            ser(&AgentEvent::TextMessageEnd {
                message_id: "m1".into()
            })["type"],
            "TEXT_MESSAGE_END"
        );
    }

    #[test]
    fn tool_call_events_wire_shape() {
        let s = ser(&AgentEvent::ToolCallStart {
            tool_call_id: "c1".into(),
            tool_call_name: "search".into(),
            parent_message_id: "m1".into(),
        });
        assert_eq!(s["type"], "TOOL_CALL_START");
        assert_eq!(s["toolCallId"], "c1");
        assert_eq!(s["toolCallName"], "search");
        assert_eq!(s["parentMessageId"], "m1");

        let a = ser(&AgentEvent::ToolCallArgs {
            tool_call_id: "c1".into(),
            delta: "{}".into(),
        });
        assert_eq!(a["type"], "TOOL_CALL_ARGS");
        assert_eq!(a["toolCallId"], "c1");

        let r = ser(&AgentEvent::ToolCallResult {
            message_id: "m1".into(),
            tool_call_id: "c1".into(),
            content: json!({"ok": true}),
        });
        assert_eq!(r["type"], "TOOL_CALL_RESULT");
        assert_eq!(r["content"]["ok"], true);
    }

    #[test]
    fn run_finished_success_omits_interrupt() {
        let v = ser(&AgentEvent::RunFinished {
            thread_id: "t1".into(),
            run_id: "r1".into(),
            outcome: RunOutcome::Success,
            interrupt: None,
        });
        assert_eq!(v["type"], "RUN_FINISHED");
        assert_eq!(v["outcome"], "success");
        assert!(v.get("interrupt").is_none());
    }

    #[test]
    fn run_finished_interrupt_shape() {
        let v = ser(&AgentEvent::RunFinished {
            thread_id: "t1".into(),
            run_id: "r1".into(),
            outcome: RunOutcome::Interrupt,
            interrupt: Some(Interrupt {
                id: "c1".into(),
                reason: "human_approval".into(),
                payload: json!({"name": "write_file"}),
            }),
        });
        assert_eq!(v["outcome"], "interrupt");
        assert_eq!(v["interrupt"]["id"], "c1");
        assert_eq!(v["interrupt"]["reason"], "human_approval");
    }

    #[test]
    fn run_error_shape_and_event_names() {
        let v = ser(&AgentEvent::RunError {
            message: "boom".into(),
            code: None,
        });
        assert_eq!(v["type"], "RUN_ERROR");
        assert!(v.get("code").is_none());

        let ev = AgentEvent::RunStarted {
            thread_id: "t".into(),
            run_id: "r".into(),
        };
        assert_eq!(ev.event_name(), "RUN_STARTED");
    }

    #[test]
    fn deserialize_run_agent_input() {
        let input: RunAgentInput = serde_json::from_value(json!({
            "runId": "r1",
            "message": "hello",
        }))
        .unwrap();
        assert_eq!(input.run_id.as_deref(), Some("r1"));
        assert_eq!(input.message.as_deref(), Some("hello"));
        assert!(input.resume.is_empty());
    }

    #[test]
    fn deserialize_resume() {
        let input: RunAgentInput = serde_json::from_value(json!({
            "resume": [{"interruptId": "c1", "payload": {"approved": true}}],
        }))
        .unwrap();
        assert_eq!(input.resume.len(), 1);
        assert_eq!(input.resume[0].interrupt_id, "c1");
        assert!(input.resume[0].payload.approved);
    }

    #[test]
    fn part_builders() {
        assert_eq!(part_text("hi")["type"], "text");
        let tu = part_tool_use("c1", "search", &json!({"q": "x"}));
        assert_eq!(tu["type"], "tool_use");
        assert_eq!(tu["toolCallId"], "c1");
        assert_eq!(tu["name"], "search");
        let tr = part_tool_result("c1", "success", &json!({"n": 1}));
        assert_eq!(tr["type"], "tool_result");
        assert_eq!(tr["status"], "success");
    }
}
