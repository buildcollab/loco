//! The A2A [`AgentExecutor`]: runs a message as a framework agent run.
//!
//! a2a-rs's request handler calls [`execute`](AgentExecutor::execute) and
//! consumes the stream it returns. This executor does not run the agent
//! itself. It [dispatches](crate::agui::worker::dispatch_run) an ordinary run
//! — inline or onto the worker queue, exactly as the AG-UI controller would —
//! and returns the run's events, read from the [run hub](crate::agui::hub) and
//! [translated](super::translate) to A2A. The run is therefore durable and
//! cancellable like any other, and may execute on a different node from the
//! one serving the request.

use std::sync::Arc;

use a2a::{
    A2AError, Message, Part, PartContent, StreamResponse, TaskState as A2aState, TaskStatus,
    TaskStatusUpdateEvent,
};
use a2a_server::{AgentExecutor, ExecutorContext};
use futures_util::stream::BoxStream;
use futures_util::StreamExt;
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::auth::principal_from_params;
use super::store::internal;
use super::translate::Translator;
use super::view::{self, error_message, RESPONSE_ARTIFACT};
use crate::agui::agent::AgentRegistry;
use crate::agui::entities::conversations;
use crate::agui::hub::run_hub;
use crate::agui::protocol::{ResumeItem, ResumePayload, RunAgentInput};
use crate::agui::provider::multimodal_content;
use crate::agui::runtime::ASK_USER_TOOL;
use crate::agui::task::{self, Claim, CANCELLING};
use crate::agui::worker::{dispatch_run, RunArgs};
use crate::app::AppContext;

type Events = mpsc::Sender<Result<StreamResponse, A2AError>>;

/// Runs A2A messages for one agent.
pub struct A2aExecutor {
    ctx: AppContext,
    registry: Arc<AgentRegistry>,
    tool_activity: bool,
}

impl A2aExecutor {
    /// An executor dispatching runs through `registry`.
    #[must_use]
    pub fn new(ctx: &AppContext, registry: Arc<AgentRegistry>) -> Self {
        Self {
            ctx: ctx.clone(),
            registry,
            tool_activity: false,
        }
    }

    /// Report tool calls to callers as status messages.
    #[must_use]
    pub const fn with_tool_activity(mut self, on: bool) -> Self {
        self.tool_activity = on;
        self
    }
}

/// The run input a message carries: its text parts, structured data rendered
/// as JSON, and image URLs handed to the model as images.
///
/// # Errors
/// `ContentTypeNotSupported` for a part the agent cannot take; `InvalidParams`
/// for a message with nothing in it.
pub(crate) fn render_parts(parts: &[Part]) -> Result<String, A2AError> {
    let mut text = Vec::new();
    let mut images = Vec::new();
    for part in parts {
        let media = part.media_type.as_deref().unwrap_or_default();
        match &part.content {
            PartContent::Text(t) => text.push(t.clone()),
            PartContent::Data(d) => text.push(format!("```json\n{d}\n```")),
            PartContent::Url(url) if media.starts_with("image/") => images.push(url.clone()),
            PartContent::Url(url) => {
                let name = part.filename.as_deref().unwrap_or("file");
                text.push(format!("[{name}]({url})"));
            }
            PartContent::Raw(bytes)
                if media.is_empty()
                    || media.starts_with("text/")
                    || media == "application/json" =>
            {
                let decoded = String::from_utf8(bytes.clone())
                    .map_err(|_| A2AError::content_type_not_supported())?;
                text.push(decoded);
            }
            PartContent::Raw(_) => return Err(A2AError::content_type_not_supported()),
        }
    }
    let text = text.join("\n\n");
    if text.trim().is_empty() && images.is_empty() {
        return Err(A2AError::invalid_params("message has no content"));
    }
    Ok(if images.is_empty() {
        text
    } else {
        multimodal_content(&text, &images)
    })
}

/// Read a message as the answer to a pending interrupt.
///
/// A data part with a boolean `approved` decides it (and may carry `input`).
/// Otherwise the text is the answer to an `ask_user` question, or — for an
/// approval gate — an approval only if it plainly says so; anything else
/// denies, so a tool never runs on an ambiguous reply.
pub(crate) fn parse_answer(message: &Message, asks_user: bool) -> ResumePayload {
    let text = message
        .parts
        .iter()
        .filter_map(Part::as_text)
        .collect::<Vec<_>>()
        .join("\n");
    for part in &message.parts {
        if let PartContent::Data(data) = &part.content {
            if let Some(approved) = data.get("approved").and_then(Value::as_bool) {
                let input = data
                    .get("input")
                    .cloned()
                    .or_else(|| (!text.is_empty()).then(|| json!(text)));
                return ResumePayload { approved, input };
            }
        }
    }
    if asks_user {
        return ResumePayload {
            approved: true,
            input: Some(json!(text)),
        };
    }
    let reply = text.trim().trim_end_matches(['.', '!']).to_lowercase();
    ResumePayload {
        approved: matches!(
            reply.as_str(),
            "approve" | "approved" | "yes" | "y" | "ok" | "okay" | "allow" | "go ahead" | "true"
        ),
        input: None,
    }
}

impl A2aExecutor {
    async fn run(&self, ec: ExecutorContext, tx: &Events) -> Result<(), A2AError> {
        let db = &self.ctx.db;
        let task_id = ec.task_id.clone();
        let context_id = ec.context_id.clone();
        let message = ec
            .message
            .as_ref()
            .ok_or_else(|| A2AError::invalid_params("no message to execute"))?;
        let pid = Uuid::parse_str(&context_id)
            .map_err(|_| A2AError::invalid_params("contextId must be a UUID"))?;
        let conversation = conversations::Entity::find()
            .filter(conversations::Column::Pid.eq(pid))
            .one(db)
            .await
            .map_err(internal)?
            .ok_or_else(|| internal("task has no conversation"))?;
        let head = view::head(db, &task_id)
            .await
            .map_err(internal)?
            .ok_or_else(|| A2AError::task_not_found(&task_id))?;

        // A fresh task runs under its own id; a task waiting on input is
        // continued by a new run that answers its interrupt.
        let (run_id, input, fresh) = match head.status.as_str() {
            "submitted" => {
                let text = match render_parts(&message.parts) {
                    Ok(text) => text,
                    Err(err) => return self.refuse(&ec, &err.message, tx).await,
                };
                let input = RunAgentInput {
                    run_id: None,
                    message: Some(text),
                    resume: Vec::new(),
                };
                (task_id.clone(), input, true)
            }
            "input_required" => {
                let interrupt = head.interrupt.as_ref();
                let interrupt_id = interrupt
                    .and_then(|i| i.get("id"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| internal("task is waiting on input but has no interrupt"))?;
                let asks_user = interrupt
                    .and_then(|i| i.get("payload"))
                    .and_then(|p| p.get("name"))
                    .and_then(Value::as_str)
                    == Some(ASK_USER_TOOL);
                let input = RunAgentInput {
                    run_id: None,
                    message: None,
                    resume: vec![ResumeItem {
                        interrupt_id: interrupt_id.to_string(),
                        payload: parse_answer(message, asks_user),
                    }],
                };
                (Uuid::new_v4().to_string(), input, false)
            }
            // Cancelled between being accepted and being started.
            CANCELLING => {
                if task::claim(db, &head.run_id).await.map_err(internal)? == Claim::Cancelled {
                    let _ = tx.send(Ok(status(&ec, A2aState::Canceled, None))).await;
                }
                return Ok(());
            }
            _ => {
                return Err(A2AError::unsupported_operation(format!(
                    "task {task_id} is still working and cannot take another message"
                )))
            }
        };

        let args = RunArgs {
            conversation_pid: conversation.pid.to_string(),
            run_id: run_id.clone(),
            input,
            principal: principal_from_params(&self.ctx, &ec.service_params),
            ..Default::default()
        };
        if let Err(err) = dispatch_run(&self.ctx, &self.registry, conversation.id, args).await {
            let reason = match &err {
                crate::Error::CustomError(_, detail) => detail
                    .description
                    .clone()
                    .unwrap_or_else(|| "the run could not be started".to_string()),
                other => {
                    tracing::error!(target: "loco_rs::agui::a2a", error = %other, "dispatch failed");
                    "the run could not be started".to_string()
                }
            };
            if fresh {
                return self.refuse(&ec, &reason, tx).await;
            }
            return Err(A2AError::unsupported_operation(reason));
        }

        // The stream opens with the task as it now stands.
        let task = view::head(db, &task_id).await.map_err(internal)?;
        let task = view::build(db, task.into_iter().collect())
            .await
            .map_err(internal)?
            .pop()
            .ok_or_else(|| internal("dispatched task is missing"))?;
        let has_response = task
            .artifacts
            .iter()
            .flatten()
            .any(|a| a.artifact_id == RESPONSE_ARTIFACT);
        // A fast run may have settled already. The snapshot then says everything
        // (its state, and the run's answer): there is nothing left to stream.
        let settled = !matches!(task.status.state, A2aState::Submitted | A2aState::Working);
        if tx.send(Ok(StreamResponse::Task(task))).await.is_err() || settled {
            return Ok(());
        }

        let mut translator = Translator::new(&task_id, &context_id, &run_id, has_response)
            .with_tool_activity(self.tool_activity);
        let mut events = run_hub(&self.ctx)
            .subscribe(&run_id, 0)
            .await
            .map_err(internal)?;
        while let Some(event) = events.next().await {
            let Some(event) = event.to_event() else {
                continue;
            };
            let items = translator.push(&event);
            if translator.settled {
                view::await_recorded(db, &run_id).await;
            }
            for item in items {
                if tx.send(Ok(item)).await.is_err() {
                    return Ok(());
                }
            }
            if translator.settled {
                return Ok(());
            }
        }
        // The run's stream ended without it reporting an outcome (e.g. it was
        // abandoned and failed by another node): report where the task stands.
        if let Some(row) = view::head(db, &task_id).await.map_err(internal)? {
            let state = view::a2a_state(&row.status);
            let message = row
                .error
                .as_deref()
                .map(|e| error_message(&task_id, &context_id, &row.run_id, e));
            let _ = tx.send(Ok(status(&ec, state, message))).await;
        }
        Ok(())
    }

    /// End a task that will not run as `Rejected`, on its record and to the
    /// caller.
    async fn refuse(
        &self,
        ec: &ExecutorContext,
        reason: &str,
        tx: &Events,
    ) -> Result<(), A2AError> {
        task::reject(&self.ctx.db, &ec.task_id, reason)
            .await
            .map_err(internal)?;
        super::push::notify(&self.ctx.db, &ec.task_id, super::push::Moment::Settled).await;
        let message = error_message(&ec.task_id, &ec.context_id, &ec.task_id, reason);
        let _ = tx
            .send(Ok(status(ec, A2aState::Rejected, Some(message))))
            .await;
        Ok(())
    }
}

fn status(ec: &ExecutorContext, state: A2aState, message: Option<Message>) -> StreamResponse {
    StreamResponse::StatusUpdate(TaskStatusUpdateEvent {
        task_id: ec.task_id.clone(),
        context_id: ec.context_id.clone(),
        status: TaskStatus {
            state,
            message,
            timestamp: Some(chrono::Utc::now()),
        },
        metadata: None,
    })
}

#[async_trait::async_trait]
impl AgentExecutor for A2aExecutor {
    fn execute(
        &self,
        ctx: ExecutorContext,
    ) -> BoxStream<'static, Result<StreamResponse, A2AError>> {
        let (tx, rx) = mpsc::channel(64);
        let this = Self {
            ctx: self.ctx.clone(),
            registry: self.registry.clone(),
            tool_activity: self.tool_activity,
        };
        tokio::spawn(async move {
            if let Err(err) = this.run(ctx, &tx).await {
                let _ = tx.send(Err(err)).await;
            }
        });
        futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })
        .boxed()
    }

    /// Cancellation is committed by the task store (`begin_cancel`), which
    /// flags the run; the run then stops on its own. Nothing more to emit.
    fn cancel(
        &self,
        _ctx: ExecutorContext,
    ) -> BoxStream<'static, Result<StreamResponse, A2AError>> {
        futures_util::stream::empty().boxed()
    }
}

#[cfg(test)]
mod tests {
    use a2a::Role;

    use super::*;

    #[test]
    fn parts_render_to_run_input() {
        let text = render_parts(&[
            Part::text("Summarise this"),
            Part::data(json!({ "id": 7 })),
            Part::url("https://example.com/spec.pdf").with_filename("spec.pdf"),
        ])
        .unwrap();
        assert!(text.starts_with("Summarise this"));
        assert!(text.contains("\"id\":7"));
        assert!(text.contains("[spec.pdf](https://example.com/spec.pdf)"));

        // An image URL goes to the model as an image.
        let vision = render_parts(&[
            Part::text("What is this?"),
            Part::url("https://example.com/a.png").with_media_type("image/png"),
        ])
        .unwrap();
        let parts: Value = serde_json::from_str(&vision).unwrap();
        assert_eq!(parts[1]["image_url"]["url"], "https://example.com/a.png");

        assert!(
            render_parts(&[Part::raw(vec![0, 159]).with_media_type("application/pdf")]).is_err()
        );
        assert!(render_parts(&[Part::text("  ")]).is_err());
    }

    #[test]
    fn answers_are_read_conservatively() {
        let msg = |parts| Message::new(Role::User, parts);
        // A question's answer is the text.
        let answer = parse_answer(&msg(vec![Part::text("Tuesday")]), true);
        assert!(answer.approved);
        assert_eq!(answer.input, Some(json!("Tuesday")));
        // An approval gate needs a plain yes...
        assert!(parse_answer(&msg(vec![Part::text("Approve.")]), false).approved);
        // ...and anything else denies.
        assert!(!parse_answer(&msg(vec![Part::text("sure, but rename it")]), false).approved);
        // Structured answers are taken as given.
        let structured = parse_answer(&msg(vec![Part::data(json!({ "approved": false }))]), true);
        assert!(!structured.approved);
    }
}
