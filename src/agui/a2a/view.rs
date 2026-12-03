//! The A2A view of a task: an [`a2a::Task`] assembled from the framework's own
//! records. Nothing A2A-specific is stored — the task record (`agent_runs`),
//! the conversation's `messages`, and its `artifacts` are the source of truth,
//! whichever node executed the run and whichever protocol started it.

use std::collections::HashMap;

use a2a::{Artifact, Message, Part, Role, Task, TaskState as A2aState, TaskStatus};
use sea_orm::{ColumnTrait, Condition, DatabaseConnection, EntityTrait, QueryFilter, QueryOrder};
use serde_json::{json, Value};

use crate::agui::entities::{agent_runs, artifacts, conversations, messages};
use crate::agui::runtime::ASK_USER_TOOL;
use crate::agui::task::CANCELLING;
use crate::Result;

/// Id of the artifact carrying the agent's streamed answer.
pub(crate) const RESPONSE_ARTIFACT: &str = "response";

/// Task metadata key holding the id of the run currently behind the task.
pub(crate) const RUN_ID_KEY: &str = "runId";

/// The task id of a run row (its own id for rows from before task ids).
pub(crate) fn task_id_of(row: &agent_runs::Model) -> String {
    row.task_id.clone().unwrap_or_else(|| row.run_id.clone())
}

/// Map a stored run status to the A2A state. A cancel in flight already reads
/// as canceled: it is committed (the run cannot end any other way) and a
/// caller that was told "canceled" must keep seeing that.
pub(crate) fn a2a_state(status: &str) -> A2aState {
    match status {
        "submitted" => A2aState::Submitted,
        "input_required" => A2aState::InputRequired,
        "complete" => A2aState::Completed,
        "errored" => A2aState::Failed,
        "cancelled" | CANCELLING => A2aState::Canceled,
        "rejected" => A2aState::Rejected,
        _ => A2aState::Working,
    }
}

/// The stored statuses an A2A state filter selects. Empty = matches nothing.
pub(crate) fn stored_statuses(state: &A2aState) -> Vec<&'static str> {
    match state {
        A2aState::Submitted => vec!["submitted"],
        A2aState::Working => vec!["running"],
        A2aState::InputRequired => vec!["input_required"],
        A2aState::Completed => vec!["complete"],
        A2aState::Failed => vec!["errored"],
        A2aState::Canceled => vec!["cancelled", CANCELLING],
        A2aState::Rejected => vec!["rejected"],
        A2aState::AuthRequired | A2aState::Unspecified => Vec::new(),
    }
}

fn agent_message(task_id: &str, context_id: &str, message_id: String, parts: Vec<Part>) -> Message {
    Message {
        message_id,
        context_id: Some(context_id.to_string()),
        task_id: Some(task_id.to_string()),
        ..Message::new(Role::Agent, parts)
    }
}

/// The agent's message for a task that is waiting on input: what it needs, in
/// words, plus the interrupt itself as data so a client can act on it
/// programmatically. `run_id` keys the message id, so the same pause always
/// yields the same message.
pub(crate) fn input_required_message(
    task_id: &str,
    context_id: &str,
    run_id: &str,
    interrupt: Option<&Value>,
) -> Message {
    let payload = interrupt.and_then(|i| i.get("payload"));
    let tool = payload
        .and_then(|p| p.get("name"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let text = if tool == ASK_USER_TOOL {
        payload
            .and_then(|p| p.get("arguments"))
            .and_then(|a| a.get("question"))
            .and_then(Value::as_str)
            .unwrap_or("The agent needs more information to continue.")
            .to_string()
    } else {
        format!(
            "Approval is required to run `{tool}`. Reply \"approve\" or \"deny\", or send a data \
             part {{\"approved\": true|false}}."
        )
    };
    let mut parts = vec![Part::text(text)];
    if let Some(interrupt) = interrupt {
        parts.push(Part::data(json!({ "interrupt": interrupt })));
    }
    agent_message(task_id, context_id, format!("{run_id}-input"), parts)
}

/// The agent's message for a task that failed or was rejected.
pub(crate) fn error_message(task_id: &str, context_id: &str, run_id: &str, error: &str) -> Message {
    agent_message(
        task_id,
        context_id,
        format!("{run_id}-error"),
        vec![Part::text(error)],
    )
}

/// The streamed-answer artifact holding `text`.
pub(crate) fn response_artifact(text: impl Into<String>) -> Artifact {
    Artifact {
        artifact_id: RESPONSE_ARTIFACT.to_string(),
        name: Some(RESPONSE_ARTIFACT.to_string()),
        description: None,
        parts: vec![Part::text(text)],
        metadata: None,
        extensions: None,
    }
}

/// An A2A artifact for a framework artifact given as its JSON form (the shape
/// of [`Artifact`](crate::agui::context::Artifact), which is also what the
/// `artifact` custom event carries). `None` if it has nothing to deliver.
pub(crate) fn artifact_from_json(a: &Value) -> Option<Artifact> {
    let pid = a.get("pid")?.as_str()?;
    let kind = a.get("kind").and_then(Value::as_str);
    let mut parts = Vec::new();
    if let Some(content) = a.get("content").and_then(Value::as_str) {
        let mut part = Part::text(content);
        // A `kind` that is a media type (`text/markdown`) describes the content.
        if let Some(kind) = kind.filter(|k| k.contains('/')) {
            part = part.with_media_type(kind);
        }
        parts.push(part);
    }
    if let Some(reference) = a.get("reference").and_then(Value::as_str) {
        parts.push(Part::url(reference));
    }
    if parts.is_empty() {
        return None;
    }
    let mut metadata = HashMap::new();
    for key in ["version", "tags", "kind"] {
        if let Some(v) = a.get(key).filter(|v| !v.is_null()) {
            metadata.insert(key.to_string(), v.clone());
        }
    }
    Some(Artifact {
        artifact_id: pid.to_string(),
        name: a.get("name").and_then(Value::as_str).map(String::from),
        description: None,
        parts,
        metadata: Some(metadata),
        extensions: None,
    })
}

fn artifact_from_row(m: artifacts::Model) -> Option<Artifact> {
    artifact_from_json(&json!({
        "pid": m.pid.to_string(),
        "name": m.name,
        "kind": m.kind,
        "content": m.content,
        "reference": m.reference,
        "tags": m.tags,
        "version": m.version,
    }))
}

/// Build the A2A tasks for `heads` — each the current run of its task (the one
/// with no `resumed_by`). Rows whose conversation is missing are dropped.
/// Queries are batched across the whole page.
pub(crate) async fn build(
    db: &DatabaseConnection,
    heads: Vec<agent_runs::Model>,
) -> Result<Vec<Task>> {
    if heads.is_empty() {
        return Ok(Vec::new());
    }
    let task_ids: Vec<String> = heads.iter().map(task_id_of).collect();

    // Every run of these tasks, oldest first: a task that paused for input and
    // was resumed spans several.
    let mut runs: HashMap<String, Vec<agent_runs::Model>> = HashMap::new();
    for row in agent_runs::Entity::find()
        .filter(
            Condition::any()
                .add(agent_runs::Column::TaskId.is_in(task_ids.clone()))
                .add(agent_runs::Column::RunId.is_in(task_ids.clone())),
        )
        .order_by_asc(agent_runs::Column::Id)
        .all(db)
        .await?
    {
        runs.entry(task_id_of(&row)).or_default().push(row);
    }
    let run_task: HashMap<String, String> = runs
        .iter()
        .flat_map(|(task, rows)| rows.iter().map(move |r| (r.run_id.clone(), task.clone())))
        .collect();

    let conversation_ids: Vec<i64> = heads.iter().filter_map(|h| h.conversation_id).collect();
    let contexts: HashMap<i64, String> = conversations::Entity::find()
        .filter(conversations::Column::Id.is_in(conversation_ids))
        .all(db)
        .await?
        .into_iter()
        .map(|c| (c.id, c.pid.to_string()))
        .collect();

    let mut history: HashMap<String, Vec<messages::Model>> = HashMap::new();
    for m in messages::Entity::find()
        .filter(messages::Column::RunId.is_in(run_task.keys().cloned().collect::<Vec<_>>()))
        .order_by_asc(messages::Column::Id)
        .all(db)
        .await?
    {
        if let Some(task) = m.run_id.as_ref().and_then(|r| run_task.get(r)) {
            history.entry(task.clone()).or_default().push(m);
        }
    }

    let mut produced: HashMap<String, Vec<artifacts::Model>> = HashMap::new();
    for a in artifacts::Entity::find()
        .filter(artifacts::Column::TaskId.is_in(task_ids))
        .order_by_asc(artifacts::Column::Id)
        .all(db)
        .await?
    {
        if let Some(task) = a.task_id.clone() {
            produced.entry(task).or_default().push(a);
        }
    }

    let mut tasks = Vec::with_capacity(heads.len());
    for head in heads {
        let task_id = task_id_of(&head);
        let Some(context_id) = head
            .conversation_id
            .and_then(|id| contexts.get(&id))
            .cloned()
        else {
            continue;
        };
        let state = a2a_state(&head.status);
        let message = match state {
            A2aState::InputRequired => Some(input_required_message(
                &task_id,
                &context_id,
                &head.run_id,
                head.interrupt.as_ref(),
            )),
            A2aState::Failed | A2aState::Rejected => head
                .error
                .as_deref()
                .map(|e| error_message(&task_id, &context_id, &head.run_id, e)),
            _ => None,
        };
        let timestamp = head
            .status_at
            .or(head.finished_at)
            .unwrap_or(head.created_at)
            .with_timezone(&chrono::Utc);

        // The answer so far: the text of every run of the task, in order. The
        // current run's text is taken from `head` — the same row its state was
        // read from — not from the later read of the task's runs: a run records
        // its text in the update that settles it, so a task shown as still
        // working never already contains that run's answer. (Callers that
        // stream the run's events after this snapshot rely on that.)
        let text = runs
            .get(&task_id)
            .into_iter()
            .flatten()
            .filter(|r| r.id != head.id)
            .filter_map(|r| r.result.as_deref())
            .chain(head.result.as_deref())
            .filter(|t| !t.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n");
        let mut artifacts = Vec::new();
        if !text.is_empty() {
            artifacts.push(response_artifact(text));
        }
        artifacts.extend(
            produced
                .remove(&task_id)
                .unwrap_or_default()
                .into_iter()
                .filter_map(artifact_from_row),
        );

        let messages = history
            .remove(&task_id)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|m| {
                let role = match m.role.as_str() {
                    "user" => Role::User,
                    "assistant" => Role::Agent,
                    _ => return None,
                };
                // A user message keeps its text in `content`; an assistant
                // message keeps it in its `parts`.
                let content = m.content.filter(|c| !c.is_empty()).or_else(|| {
                    let text = m
                        .parts
                        .as_ref()
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter(|p| p.get("type").and_then(Value::as_str) == Some("text"))
                        .filter_map(|p| p.get("text").and_then(Value::as_str))
                        .collect::<Vec<_>>()
                        .join("");
                    (!text.is_empty()).then_some(text)
                })?;
                Some(Message {
                    message_id: m.pid.to_string(),
                    context_id: Some(context_id.clone()),
                    task_id: Some(task_id.clone()),
                    ..Message::new(role, vec![Part::text(content)])
                })
            })
            .collect::<Vec<_>>();

        let mut metadata = HashMap::new();
        metadata.insert(RUN_ID_KEY.to_string(), json!(head.run_id));
        if let Some(agent) = &head.agent_id {
            metadata.insert("agent".to_string(), json!(agent));
        }

        tasks.push(Task {
            id: task_id,
            context_id,
            status: TaskStatus {
                state,
                message,
                timestamp: Some(timestamp),
            },
            artifacts: (!artifacts.is_empty()).then_some(artifacts),
            history: (!messages.is_empty()).then_some(messages),
            metadata: Some(metadata),
        });
    }
    Ok(tasks)
}

/// Wait (briefly) until `run_id`'s task record shows the run has settled.
///
/// A run's final event reaches the run hub just before its task record is
/// updated. A caller told "completed" will often read the task straight away,
/// so the final state is only reported once the record agrees with it.
pub(crate) async fn await_recorded(db: &DatabaseConnection, run_id: &str) {
    for _ in 0..200 {
        match crate::agui::task::get(db, run_id).await {
            Ok(Some(task)) if !task.state.is_settled() => {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            _ => return,
        }
    }
}

/// The current run of `task_id`: the run of that task nothing has resumed.
pub(crate) async fn head(
    db: &DatabaseConnection,
    task_id: &str,
) -> Result<Option<agent_runs::Model>> {
    Ok(agent_runs::Entity::find()
        .filter(
            Condition::any()
                .add(agent_runs::Column::TaskId.eq(task_id))
                .add(
                    Condition::all()
                        .add(agent_runs::Column::TaskId.is_null())
                        .add(agent_runs::Column::RunId.eq(task_id)),
                ),
        )
        .filter(agent_runs::Column::ResumedBy.is_null())
        .order_by_desc(agent_runs::Column::Id)
        .one(db)
        .await?)
}
