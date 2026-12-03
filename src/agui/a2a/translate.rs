//! Translating a run's [`AgentEvent`]s into A2A stream responses.

use std::collections::HashMap;

use a2a::{
    Message, Part, Role, StreamResponse, TaskArtifactUpdateEvent, TaskState as A2aState,
    TaskStatus, TaskStatusUpdateEvent,
};
use serde_json::{json, Value};

use super::view::{artifact_from_json, error_message, input_required_message, response_artifact};
use crate::agui::event::{AgentEvent, RunOutcome};

/// Turns the events of one run into the A2A events of its task.
///
/// The agent's answer is delivered as chunks of one artifact (`response`),
/// appended as the text streams. Each text delta is held until the next
/// arrives, so the last one can be marked as the final chunk.
pub(crate) struct Translator {
    task_id: String,
    context_id: String,
    run_id: String,
    /// The task already has a `response` artifact (from an earlier run of it).
    response_exists: bool,
    /// Nothing of this run's text has been sent yet.
    first_chunk: bool,
    held: Option<String>,
    /// Report each tool call as a status message (see
    /// [`A2aOptions::show_tool_activity`](super::A2aOptions::show_tool_activity)).
    tool_activity: bool,
    /// A `RUN_FINISHED` / `RUN_ERROR` has been translated.
    pub settled: bool,
}

impl Translator {
    pub fn new(task_id: &str, context_id: &str, run_id: &str, response_exists: bool) -> Self {
        Self {
            task_id: task_id.to_string(),
            context_id: context_id.to_string(),
            run_id: run_id.to_string(),
            response_exists,
            first_chunk: true,
            held: None,
            tool_activity: false,
            settled: false,
        }
    }

    /// Report tool calls to the caller (off by default: an agent is opaque).
    #[must_use]
    pub const fn with_tool_activity(mut self, on: bool) -> Self {
        self.tool_activity = on;
        self
    }

    fn status(&self, state: A2aState, message: Option<Message>) -> StreamResponse {
        self.status_with(state, message, None)
    }

    fn status_with(
        &self,
        state: A2aState,
        message: Option<Message>,
        metadata: Option<HashMap<String, Value>>,
    ) -> StreamResponse {
        StreamResponse::StatusUpdate(TaskStatusUpdateEvent {
            task_id: self.task_id.clone(),
            context_id: self.context_id.clone(),
            status: TaskStatus {
                state,
                message,
                timestamp: Some(chrono::Utc::now()),
            },
            metadata,
        })
    }

    fn chunk(&mut self, mut text: String, last: bool) -> StreamResponse {
        // Keep a resumed run's text apart from what the task said before.
        if self.first_chunk && self.response_exists {
            text.insert_str(0, "\n\n");
        }
        self.first_chunk = false;
        let append = self.response_exists;
        self.response_exists = true;
        StreamResponse::ArtifactUpdate(TaskArtifactUpdateEvent {
            task_id: self.task_id.clone(),
            context_id: self.context_id.clone(),
            artifact: response_artifact(text),
            append: Some(append),
            last_chunk: Some(last),
            metadata: None,
        })
    }

    fn flush(&mut self, last: bool, out: &mut Vec<StreamResponse>) {
        if let Some(text) = self.held.take() {
            out.push(self.chunk(text, last));
        }
    }

    /// The A2A events `ev` gives rise to (often none).
    pub fn push(&mut self, ev: &AgentEvent) -> Vec<StreamResponse> {
        let mut out = Vec::new();
        match ev {
            AgentEvent::RunStarted { .. } => out.push(self.status(A2aState::Working, None)),
            AgentEvent::TextMessageContent { delta, .. } => {
                if delta.is_empty() {
                    return out;
                }
                if let Some(previous) = self.held.replace(delta.clone()) {
                    out.push(self.chunk(previous, false));
                }
            }
            AgentEvent::TextMessageEnd { .. } => self.flush(true, &mut out),
            AgentEvent::ToolCallStart {
                tool_call_id,
                tool_call_name,
                ..
            } => {
                self.flush(false, &mut out);
                if !self.tool_activity {
                    return out;
                }
                let message = Message {
                    context_id: Some(self.context_id.clone()),
                    task_id: Some(self.task_id.clone()),
                    ..Message::new(
                        Role::Agent,
                        vec![Part::text(format!("Using tool `{tool_call_name}`"))],
                    )
                };
                let metadata = HashMap::from([(
                    "toolCall".to_string(),
                    json!({ "id": tool_call_id, "name": tool_call_name }),
                )]);
                out.push(self.status_with(A2aState::Working, Some(message), Some(metadata)));
            }
            // The hub is resending the run from its start: what follows replaces
            // this run's text, so the next chunk must not be appended to it.
            AgentEvent::Custom { name, .. } if name == crate::agui::hub::STREAM_RESET => {
                self.held = None;
                self.response_exists = false;
                self.first_chunk = true;
            }
            AgentEvent::Custom { name, value } if name == "artifact" => {
                if let Some(artifact) = value.get("artifact").and_then(artifact_from_json) {
                    out.push(StreamResponse::ArtifactUpdate(TaskArtifactUpdateEvent {
                        task_id: self.task_id.clone(),
                        context_id: self.context_id.clone(),
                        artifact,
                        append: Some(false),
                        last_chunk: Some(true),
                        metadata: None,
                    }));
                }
            }
            AgentEvent::RunFinished {
                outcome, interrupt, ..
            } => {
                self.flush(true, &mut out);
                self.settled = true;
                out.push(match outcome {
                    RunOutcome::Success => self.status(A2aState::Completed, None),
                    RunOutcome::Cancelled => self.status(A2aState::Canceled, None),
                    RunOutcome::Interrupt => {
                        let interrupt = interrupt
                            .as_ref()
                            .and_then(|i| serde_json::to_value(i).ok());
                        let message = input_required_message(
                            &self.task_id,
                            &self.context_id,
                            &self.run_id,
                            interrupt.as_ref(),
                        );
                        self.status(A2aState::InputRequired, Some(message))
                    }
                });
            }
            AgentEvent::RunError { message, .. } => {
                self.flush(true, &mut out);
                self.settled = true;
                let message = error_message(&self.task_id, &self.context_id, &self.run_id, message);
                out.push(self.status(A2aState::Failed, Some(message)));
            }
            _ => {}
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(delta: &str) -> AgentEvent {
        AgentEvent::TextMessageContent {
            message_id: "m".into(),
            delta: delta.into(),
        }
    }

    fn chunks(events: &[StreamResponse]) -> Vec<(String, bool, bool)> {
        events
            .iter()
            .filter_map(|e| match e {
                StreamResponse::ArtifactUpdate(u) => Some((
                    u.artifact.parts[0].as_text().unwrap().to_string(),
                    u.append.unwrap(),
                    u.last_chunk.unwrap(),
                )),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn answer_streams_as_appended_chunks_with_a_final_marker() {
        let mut t = Translator::new("t", "c", "r", false);
        let mut out = Vec::new();
        for ev in [
            text("Hel"),
            text("lo "),
            text("there"),
            AgentEvent::TextMessageEnd {
                message_id: "m".into(),
            },
            AgentEvent::RunFinished {
                thread_id: "c".into(),
                run_id: "r".into(),
                outcome: RunOutcome::Success,
                interrupt: None,
            },
        ] {
            out.extend(t.push(&ev));
        }
        assert_eq!(
            chunks(&out),
            [
                ("Hel".to_string(), false, false),
                ("lo ".to_string(), true, false),
                ("there".to_string(), true, true),
            ]
        );
        assert!(t.settled);
        assert!(matches!(
            out.last(),
            Some(StreamResponse::StatusUpdate(u)) if u.status.state == A2aState::Completed
        ));
    }

    #[test]
    fn a_resumed_run_appends_to_the_tasks_existing_answer() {
        let mut t = Translator::new("t", "c", "r2", true);
        let mut out = t.push(&text("more"));
        out.extend(t.push(&AgentEvent::RunError {
            message: "boom".into(),
            code: None,
        }));
        assert_eq!(chunks(&out), [("\n\nmore".to_string(), true, true)]);
        match out.last() {
            Some(StreamResponse::StatusUpdate(u)) => {
                assert_eq!(u.status.state, A2aState::Failed);
                assert_eq!(u.status.message.as_ref().unwrap().text(), Some("boom"));
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn an_interrupt_becomes_input_required_with_the_interrupt_as_data() {
        let mut t = Translator::new("t", "c", "r", false);
        let out = t.push(&AgentEvent::RunFinished {
            thread_id: "c".into(),
            run_id: "r".into(),
            outcome: RunOutcome::Interrupt,
            interrupt: Some(crate::agui::event::Interrupt {
                id: "call_1".into(),
                reason: "approval".into(),
                payload: json!({ "name": "delete_thing", "arguments": {} }),
            }),
        });
        let StreamResponse::StatusUpdate(update) = &out[0] else {
            panic!("expected a status update");
        };
        assert_eq!(update.status.state, A2aState::InputRequired);
        let message = update.status.message.as_ref().unwrap();
        assert!(message.text().unwrap().contains("delete_thing"));
        assert_eq!(message.message_id, "r-input");
        assert!(matches!(
            &message.parts[1].content,
            a2a::PartContent::Data(d) if d["interrupt"]["id"] == "call_1"
        ));
    }
}
