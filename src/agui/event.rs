//! # Agent run events — the protocol-neutral vocabulary
//!
//! [`AgentEvent`] is what the run-loop, tools, and subagents emit and what the
//! [run hub](crate::agui::hub) logs. It is **not** tied to one wire protocol:
//! each transport projects it. The AG-UI SSE transport
//! ([`crate::agui::transport`]) serializes it as-is — its JSON form (an
//! internally-tagged `type` discriminator, camelCase fields) is exactly the
//! AG-UI event shape, which is also the canonical form stored in the event log.
//! Other projections (e.g. a task-state view, see [`crate::agui::task`]) read
//! the same events.
//!
//! The type round-trips through JSON (`Serialize` + `Deserialize`), so a logged
//! [`HubEvent`](crate::agui::hub::HubEvent) can be decoded back with
//! [`HubEvent::to_event`](crate::agui::hub::HubEvent::to_event) and re-projected.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A single run event, emitted by the run-loop and projected by each transport.
///
/// Serialized with `#[serde(tag = "type")]`; each variant renders its `type`
/// as the SCREAMING_SNAKE_CASE name below and its payload fields as camelCase.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum AgentEvent {
    /// A run has begun for `thread_id` / `run_id`.
    #[serde(rename = "RUN_STARTED", rename_all = "camelCase")]
    RunStarted { thread_id: String, run_id: String },

    /// A new assistant (or other role) message has started streaming.
    #[serde(rename = "TEXT_MESSAGE_START", rename_all = "camelCase")]
    TextMessageStart { message_id: String, role: String },

    /// An incremental text delta for an in-flight message.
    #[serde(rename = "TEXT_MESSAGE_CONTENT", rename_all = "camelCase")]
    TextMessageContent { message_id: String, delta: String },

    /// The in-flight message is complete.
    #[serde(rename = "TEXT_MESSAGE_END", rename_all = "camelCase")]
    TextMessageEnd { message_id: String },

    /// A tool call has started; `parent_message_id` links it to the assistant
    /// message that produced it.
    #[serde(rename = "TOOL_CALL_START", rename_all = "camelCase")]
    ToolCallStart {
        tool_call_id: String,
        tool_call_name: String,
        parent_message_id: String,
    },

    /// Incremental (JSON) argument delta for an in-flight tool call.
    #[serde(rename = "TOOL_CALL_ARGS", rename_all = "camelCase")]
    ToolCallArgs { tool_call_id: String, delta: String },

    /// The tool call's arguments are complete.
    #[serde(rename = "TOOL_CALL_END", rename_all = "camelCase")]
    ToolCallEnd { tool_call_id: String },

    /// The result of executing a tool call.
    #[serde(rename = "TOOL_CALL_RESULT", rename_all = "camelCase")]
    ToolCallResult {
        message_id: String,
        tool_call_id: String,
        content: Value,
    },

    /// The run finished. `outcome` distinguishes a normal completion from an
    /// interrupt (e.g. a human-approval gate), in which case `interrupt`
    /// carries the details the frontend needs to resume.
    #[serde(rename = "RUN_FINISHED", rename_all = "camelCase")]
    RunFinished {
        thread_id: String,
        run_id: String,
        outcome: RunOutcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        interrupt: Option<Interrupt>,
    },

    /// The run errored. `message` is human-readable; `code` is optional.
    #[serde(rename = "RUN_ERROR", rename_all = "camelCase")]
    RunError {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
    },

    /// A generic, application-defined event. `name` identifies the kind (e.g.
    /// `"artifact"`) and `value` carries its payload. This keeps the protocol
    /// free of specific app concepts while letting the framework and apps stream
    /// structured side-channel updates through the same (persisted, replayable)
    /// event log. Mirrors AG-UI's custom-event convention.
    #[serde(rename = "CUSTOM", rename_all = "camelCase")]
    Custom { name: String, value: Value },

    /// The full shared-state object for the run (AG-UI `STATE_SNAPSHOT`). Emitted
    /// at run start so a (re)connecting client can render the current state.
    #[serde(rename = "STATE_SNAPSHOT", rename_all = "camelCase")]
    StateSnapshot { snapshot: Value },

    /// An incremental shared-state update (AG-UI `STATE_DELTA`). `delta` is a
    /// shallow merge-patch object applied over the current state.
    #[serde(rename = "STATE_DELTA", rename_all = "camelCase")]
    StateDelta { delta: Value },

    /// A chunk of the model's reasoning ("thinking"), streamed distinctly from
    /// the assistant answer so the UI can show the agent's plan/work.
    #[serde(rename = "THINKING_CONTENT", rename_all = "camelCase")]
    ThinkingContent { message_id: String, delta: String },
}

/// Terminal outcome of a run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunOutcome {
    /// The run completed normally.
    Success,
    /// The run paused awaiting external input (e.g. approval).
    Interrupt,
    /// The run was explicitly cancelled by the user (a "stop" request). Any
    /// text produced before the cancel is persisted; the assistant message is
    /// finalized as `"cancelled"`.
    Cancelled,
}

/// Details of an interrupt that paused a run. The frontend echoes `id` back in
/// a [`ResumeItem`] to resume.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Interrupt {
    pub id: String,
    pub reason: String,
    pub payload: Value,
}

impl AgentEvent {
    /// The SSE `event:` name for this event (matches the serialized `type`).
    #[must_use]
    pub fn event_name(&self) -> &'static str {
        match self {
            Self::RunStarted { .. } => "RUN_STARTED",
            Self::TextMessageStart { .. } => "TEXT_MESSAGE_START",
            Self::TextMessageContent { .. } => "TEXT_MESSAGE_CONTENT",
            Self::TextMessageEnd { .. } => "TEXT_MESSAGE_END",
            Self::ToolCallStart { .. } => "TOOL_CALL_START",
            Self::ToolCallArgs { .. } => "TOOL_CALL_ARGS",
            Self::ToolCallEnd { .. } => "TOOL_CALL_END",
            Self::ToolCallResult { .. } => "TOOL_CALL_RESULT",
            Self::RunFinished { .. } => "RUN_FINISHED",
            Self::RunError { .. } => "RUN_ERROR",
            Self::Custom { .. } => "CUSTOM",
            Self::StateSnapshot { .. } => "STATE_SNAPSHOT",
            Self::StateDelta { .. } => "STATE_DELTA",
            Self::ThinkingContent { .. } => "THINKING_CONTENT",
        }
    }
}

#[cfg(all(test, feature = "agui"))]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn events_round_trip_through_their_json_form() {
        let events = [
            AgentEvent::RunStarted {
                thread_id: "t".into(),
                run_id: "r".into(),
            },
            AgentEvent::TextMessageContent {
                message_id: "m".into(),
                delta: "hi".into(),
            },
            AgentEvent::ToolCallResult {
                message_id: "m".into(),
                tool_call_id: "c".into(),
                content: json!({ "ok": true }),
            },
            AgentEvent::RunFinished {
                thread_id: "t".into(),
                run_id: "r".into(),
                outcome: RunOutcome::Success,
                interrupt: None,
            },
            AgentEvent::RunFinished {
                thread_id: "t".into(),
                run_id: "r".into(),
                outcome: RunOutcome::Interrupt,
                interrupt: Some(Interrupt {
                    id: "c".into(),
                    reason: "approval".into(),
                    payload: json!({ "name": "write" }),
                }),
            },
            AgentEvent::RunError {
                message: "boom".into(),
                code: None,
            },
            AgentEvent::Custom {
                name: "artifact".into(),
                value: json!([1, 2]),
            },
        ];
        for ev in events {
            let wire = serde_json::to_value(&ev).unwrap();
            assert_eq!(wire["type"], ev.event_name());
            assert_eq!(serde_json::from_value::<AgentEvent>(wire).unwrap(), ev);
        }
    }
}
