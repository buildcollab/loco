//! # LLM provider abstraction
//!
//! [`Provider`] is the seam between the reusable run-loop
//! ([`crate::agui::runtime`]) and a concrete LLM backend. A turn is either
//! *non-streaming* ([`Provider::run_turn`], for one-shot callers like title /
//! summary generation) or *streaming* ([`Provider::stream_turn`], which emits
//! [`AgentDelta`]s into a channel while assembling the same [`TurnOutcome`]).
//!
//! Two implementations ship:
//! - [`RigProvider`] — an OpenAI-compatible client aimed at
//!   [OpenRouter](https://openrouter.ai) (direct `reqwest` SSE; no rig
//!   dependency is exposed on the public surface).
//! - [`StubProvider`] — deterministic, network-free, for tests and local dev.

use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;
use tracing::{debug, warn};

use crate::agui::content::{
    openai_content, split_tool_result, summary_text, Citation, ContentPart,
};
use crate::config::ProviderConfig;
use crate::{Error, Result};

/// Default base URL for the OpenAI API (used by [`ProviderConfig::Openai`]).
pub const OPENAI_BASE_URL: &str = "https://api.openai.com/v1";

/// A single incremental item produced while streaming a turn.
#[derive(Debug, Clone)]
pub enum AgentDelta {
    /// A chunk of assistant text.
    TextDelta(String),
    /// A chunk of the model's out-of-band reasoning ("thinking") text.
    ReasoningDelta(String),
    /// A tool call has started at stream position `index`.
    ToolCallStart {
        index: usize,
        id: String,
        name: String,
    },
    /// A chunk of the JSON arguments for the tool call at `index`.
    ToolCallArgsDelta { index: usize, delta: String },
    /// The tool call at `index` is complete.
    ToolCallEnd { index: usize },
    /// A citation the model attached to its answer (Anthropic only), with the
    /// `reference` of the cited document when the request carried one.
    Citation(Citation),
    /// Token usage for the turn.
    Usage(Usage),
    /// The turn is finished (with the provider's finish reason).
    Done { finish_reason: String },
}

/// Token accounting for a turn.
///
/// What `input_tokens` covers depends on the provider. The OpenAI-compatible
/// provider reports `prompt_tokens`, which already includes `cached_tokens`.
/// The Anthropic provider reports `input_tokens` as the Messages API does: only
/// the input that was neither read from nor written to the prompt cache, so
/// the whole prompt is `input_tokens + cached_tokens + cache_write_tokens`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Usage {
    pub input_tokens: i64,
    pub output_tokens: i64,
    /// Input tokens read from the prompt cache.
    pub cached_tokens: i64,
    /// Input tokens written to the prompt cache (Anthropic
    /// `cache_creation_input_tokens`). Always 0 for OpenAI-compatible
    /// providers. Defaults to 0 when reading JSON stored before this field.
    #[serde(default)]
    pub cache_write_tokens: i64,
}

impl Usage {
    /// Accumulate another usage into this one.
    pub fn add(&mut self, other: &Usage) {
        self.input_tokens += other.input_tokens;
        self.output_tokens += other.output_tokens;
        self.cached_tokens += other.cached_tokens;
        self.cache_write_tokens += other.cache_write_tokens;
    }
}

/// Whether a tool only reads (safe to auto-run) or writes (may require
/// human approval before execution).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolKind {
    Read,
    Write,
}

/// A tool the model may call, in JSON-schema form.
#[derive(Debug, Clone)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub parameters: Value,
    pub kind: ToolKind,
}

/// A concrete tool invocation requested by the model.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ToolCallReq {
    pub id: String,
    pub name: String,
    pub arguments: Value,
}

/// A single message in the conversation history sent to the provider.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChatMessage {
    pub role: String,
    pub content: String,
    pub tool_calls: Vec<ToolCallReq>,
    pub tool_call_id: Option<String>,
    /// For a `tool` message: the tool failed or was denied. Used by providers
    /// that mark failed results (Anthropic `is_error`); ignored by others.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_error: bool,
    /// The provider's own content blocks for an assistant message, kept so they
    /// can be sent back exactly as received (Anthropic thinking blocks must
    /// round-trip unchanged within a run). Opaque to the runtime; providers
    /// that do not use it ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_content: Option<Value>,
    /// For a `tool` message: the rich content (documents, images, search
    /// results) the tool returned next to its text `content`
    /// ([`tool_output`](crate::agui::content::tool_output)). The Anthropic
    /// provider sends them as `tool_result` content blocks; others append their
    /// [`fallback_text`](ContentPart::fallback_text) to `content`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub content_parts: Vec<ContentPart>,
}

impl ChatMessage {
    /// Convenience constructor for a plain-text message.
    #[must_use]
    pub fn text(role: &str, content: &str) -> Self {
        Self {
            role: role.to_string(),
            content: content.to_string(),
            tool_calls: Vec::new(),
            tool_call_id: None,
            is_error: false,
            raw_content: None,
            content_parts: Vec::new(),
        }
    }

    /// Convenience constructor for a `tool` result message.
    #[must_use]
    pub fn tool_result(tool_call_id: &str, content: &str) -> Self {
        Self {
            role: "tool".to_string(),
            content: content.to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some(tool_call_id.to_string()),
            is_error: false,
            raw_content: None,
            content_parts: Vec::new(),
        }
    }

    /// A `tool` result message for a tool's JSON `result` (which may carry rich
    /// content, see [`split_tool_result`]) that ended with `status`.
    #[must_use]
    pub fn tool_result_value(tool_call_id: &str, result: &Value, status: &str) -> Self {
        let (summary, parts) = split_tool_result(result);
        let content = if parts.is_empty() {
            result.to_string()
        } else {
            summary_text(&summary)
        };
        Self {
            content_parts: parts,
            ..Self::tool_result_with_status(tool_call_id, &content, status)
        }
    }

    /// A `tool` result message for a call that ended with `status` (the status
    /// recorded for the tool call: `success`, `error`, `denied`, ...).
    #[must_use]
    pub fn tool_result_with_status(tool_call_id: &str, content: &str, status: &str) -> Self {
        Self {
            is_error: status_is_error(status),
            ..Self::tool_result(tool_call_id, content)
        }
    }
}

/// Whether a tool-call status (`success`, `error`, `denied`, ...) is a failure.
#[must_use]
pub fn status_is_error(status: &str) -> bool {
    !matches!(status, "success" | "ok")
}

/// Rebuild the provider-facing history from persisted AG-UI message `parts`.
///
/// This is the inverse of the [`crate::agui::protocol`] part builders
/// (`part_text` / `part_tool_use` / `part_tool_result`) and is **lossless across
/// multi-turn tool use**: an assistant message that called tools replays with its
/// `tool_calls`, followed by the `tool` result messages the model needs to see.
///
/// Each input row is `(role, parts, fallback_content)`:
/// - `parts` is the persisted JSON array (the `messages.parts` column). `text`
///   parts concatenate into the message content; `tool_use` parts become
///   `tool_calls`; each `tool_result` part becomes a trailing `role: "tool"`
///   message (OpenAI ordering: the assistant tool-call message precedes its
///   results).
/// - When `parts` is `None`/not an array (rows written before parts existed),
///   the row falls back to `fallback_content` as plain text.
#[must_use]
pub fn history_from_parts(
    rows: impl IntoIterator<Item = (String, Option<Value>, Option<String>)>,
) -> Vec<ChatMessage> {
    let mut out = Vec::new();
    for (role, parts, fallback) in rows {
        let Some(Value::Array(parts)) = parts else {
            // No structured parts — replay the plain text we have.
            out.push(ChatMessage::text(&role, &fallback.unwrap_or_default()));
            continue;
        };

        let mut text = String::new();
        let mut tool_calls = Vec::new();
        let mut tool_results = Vec::new();
        for part in &parts {
            match part.get("type").and_then(Value::as_str) {
                Some("text") => {
                    if let Some(t) = part.get("text").and_then(Value::as_str) {
                        text.push_str(t);
                    }
                }
                Some("tool_use") => {
                    let id = part
                        .get("toolCallId")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let name = part.get("name").and_then(Value::as_str).unwrap_or_default();
                    let arguments = part.get("input").cloned().unwrap_or_else(|| json!({}));
                    tool_calls.push(ToolCallReq {
                        id: id.to_string(),
                        name: name.to_string(),
                        arguments,
                    });
                }
                Some("tool_result") => {
                    let id = part
                        .get("toolCallId")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let status = part
                        .get("status")
                        .and_then(Value::as_str)
                        .unwrap_or("success");
                    tool_results.push(match part.get("content") {
                        Some(Value::String(s)) => {
                            ChatMessage::tool_result_with_status(id, s, status)
                        }
                        Some(c) => ChatMessage::tool_result_value(id, c, status),
                        None => ChatMessage::tool_result_with_status(id, "", status),
                    });
                }
                _ => {}
            }
        }

        // The assistant (or user) message first, then any tool results it carries.
        out.push(ChatMessage {
            role,
            content: text,
            tool_calls,
            tool_call_id: None,
            is_error: false,
            raw_content: None,
            content_parts: Vec::new(),
        });
        out.append(&mut tool_results);
    }
    out
}

/// The assembled result of a turn.
#[derive(Debug, Clone)]
pub enum TurnOutcome {
    /// The model produced a final text answer.
    Final { text: String, usage: Usage },
    /// The model requested one or more tool calls (with any text produced
    /// before them in `partial_text`).
    Tools {
        calls: Vec<ToolCallReq>,
        usage: Usage,
        partial_text: String,
        /// The provider's own content blocks for this turn, to be stored on the
        /// assistant history message as [`ChatMessage::raw_content`]. `None`
        /// for providers that rebuild the message from `partial_text` and
        /// `calls`.
        raw_content: Option<Value>,
    },
}

/// Abstraction over an LLM backend.
#[async_trait::async_trait]
pub trait Provider: Send + Sync {
    /// The model identifier this provider talks to.
    fn model_id(&self) -> String;

    /// A short label for the provider (persisted alongside messages). Defaults
    /// to `"llm"`; implementations should override with something meaningful.
    fn provider_name(&self) -> String {
        "llm".to_string()
    }

    /// Non-streaming one-shot turn.
    ///
    /// # Errors
    /// Provider/transport failures map to [`Error::Message`].
    async fn run_turn(
        &self,
        system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
    ) -> Result<TurnOutcome>;

    /// Streaming turn: emit deltas into `tx` **and** return the assembled
    /// outcome. A `tx.send().await` error means the receiver was dropped
    /// (client gone) — return `Err` immediately; that is the abort signal.
    ///
    /// # Errors
    /// Provider/transport failures (and a dropped `tx`) map to [`Error::Message`].
    async fn stream_turn(
        &self,
        system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
        tx: &tokio::sync::mpsc::Sender<AgentDelta>,
    ) -> Result<TurnOutcome>;

    /// Constrain this run's answer to a JSON schema (structured output), if the
    /// backend supports it. Called by the run-loop when the agent declares a
    /// [`response_schema`](crate::agui::agent::Agent::response_schema). The
    /// default is a no-op so providers without structured output (e.g. the
    /// [`StubProvider`]) simply ignore it — the `&mut self`/object-safe
    /// counterpart to [`RigProvider::with_response_format`], usable through a
    /// `Box<dyn Provider>`.
    fn set_response_format(&mut self, _schema: Value) {}

    /// [`set_response_format`](Provider::set_response_format) with the schema as
    /// JSON text, sent as written so its properties keep their order (a
    /// [`Value`] sorts its keys; models tend to write fields in the order the
    /// schema lists them). The default parses the text and calls
    /// `set_response_format`; text that is not JSON is ignored.
    fn set_response_format_text(&mut self, schema: &str) {
        match serde_json::from_str(schema) {
            Ok(value) => self.set_response_format(value),
            Err(e) => {
                warn!(target: "loco_rs::agui", error = %e, "response schema is not JSON; ignored")
            }
        }
    }

    /// Extra top-level fields to send with every request — sampling
    /// (`temperature`) or provider options (OpenRouter `plugins`). `extra` is a
    /// JSON object; fields the provider sets itself (`model`, `messages`,
    /// `tools`, `stream`, `stream_options`, `response_format`) are not
    /// overridden. A no-op on providers that do not send JSON requests (the
    /// [`StubProvider`]).
    fn set_extra_body(&mut self, _extra: Value) {}
}

// ---------------------------------------------------------------------------
// OpenAI-compatible request/response mapping (shared by RigProvider)
// ---------------------------------------------------------------------------

/// Default OpenRouter base URL.
pub const OPENROUTER_BASE_URL: &str = "https://openrouter.ai/api/v1";

fn tools_to_json(tools: &[ToolSpec]) -> Vec<Value> {
    tools
        .iter()
        .map(|t| {
            json!({
                "type": "function",
                "function": {
                    "name": t.name,
                    "description": t.description,
                    "parameters": t.parameters,
                }
            })
        })
        .collect()
}

fn messages_to_json(system: &str, history: &[ChatMessage], cache_system: bool) -> Vec<Value> {
    let mut out = Vec::with_capacity(history.len() + 1);
    if !system.is_empty() {
        // With `cache_system`, mark the (large, stable) system prompt as a cache
        // breakpoint so Anthropic models via OpenRouter reuse it across turns.
        // OpenAI-family models cache automatically and ignore the annotation.
        if cache_system {
            out.push(json!({
                "role": "system",
                "content": [{
                    "type": "text",
                    "text": system,
                    "cache_control": { "type": "ephemeral" },
                }],
            }));
        } else {
            out.push(json!({ "role": "system", "content": system }));
        }
    }
    for m in history {
        if m.role == "tool" {
            // A tool message is text-only here: documents and search results the
            // tool returned degrade to their fallback text.
            let mut content = m.content.clone();
            for part in &m.content_parts {
                if !content.is_empty() {
                    content.push_str("\n\n");
                }
                content.push_str(&part.fallback_text());
            }
            out.push(json!({
                "role": "tool",
                "tool_call_id": m.tool_call_id.clone().unwrap_or_default(),
                "content": content,
            }));
        } else if !m.tool_calls.is_empty() {
            let calls: Vec<Value> = m
                .tool_calls
                .iter()
                .map(|c| {
                    json!({
                        "id": c.id,
                        "type": "function",
                        "function": {
                            "name": c.name,
                            "arguments": c.arguments.to_string(),
                        }
                    })
                })
                .collect();
            out.push(json!({
                "role": m.role,
                "content": m.content,
                "tool_calls": calls,
            }));
        } else {
            // Multimodal pass-through: if the content is a JSON array (built by
            // [`multimodal_content`]), forward it as structured content (text +
            // image_url parts) for vision models; otherwise send plain text.
            out.push(json!({
                "role": m.role,
                "content": openai_content(content_value(&m.content)),
            }));
        }
    }
    out
}

/// Interpret a message's stored `content`: a JSON array (a multimodal payload)
/// is forwarded as structured content; anything else is plain text.
pub(crate) fn content_value(content: &str) -> Value {
    if content.trim_start().starts_with('[')
        && let Ok(v @ Value::Array(_)) = serde_json::from_str::<Value>(content)
    {
        return v;
    }
    Value::String(content.to_string())
}

/// Build an OpenAI-compatible multimodal user-message content payload (text plus
/// one or more image URLs / data URLs), serialized as a JSON string. Store it as
/// a user message's content and vision-capable models will see the images.
///
/// ```ignore
/// let content = multimodal_content("What's in this chart?", &[data_url]);
/// store.append_user_message(&content).await?; // vision turn
/// ```
#[must_use]
pub fn multimodal_content(text: &str, image_urls: &[String]) -> String {
    content_parts(
        text,
        image_urls
            .iter()
            .map(|url| json!({ "type": "image_url", "image_url": { "url": url } })),
    )
}

/// Like [`multimodal_content`], with any OpenAI-compatible content parts after
/// the text: `image_url` parts, or a `file` part for providers that read files
/// (OpenRouter takes a PDF as
/// `{"type": "file", "file": {"filename": "plan.pdf", "file_data": "data:application/pdf;base64,…"}}`).
/// The parts are forwarded to the provider as written; a model that cannot take
/// a part refuses the request.
#[must_use]
pub fn content_parts(text: &str, parts: impl IntoIterator<Item = Value>) -> String {
    let mut all = vec![json!({ "type": "text", "text": text })];
    all.extend(parts);
    Value::Array(all).to_string()
}

/// Incrementally assembles OpenAI-style streaming chunks into deltas + a final
/// [`TurnOutcome`]. Extracted so it can be unit-tested against captured
/// fixtures without a network.
#[derive(Default)]
pub struct StreamAssembler {
    text: String,
    reasoning: String,
    tool_calls: BTreeMap<usize, PartialToolCall>,
    usage: Usage,
    finish_reason: Option<String>,
}

#[derive(Default)]
struct PartialToolCall {
    id: String,
    name: String,
    args: String,
    started: bool,
    ended: bool,
}

impl StreamAssembler {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Ingest one parsed chunk object, returning any deltas it produced.
    pub fn ingest(&mut self, chunk: &Value) -> Vec<AgentDelta> {
        let mut deltas = Vec::new();

        if let Some(choice) = chunk.get("choices").and_then(|c| c.get(0)) {
            let delta = choice.get("delta").cloned().unwrap_or(Value::Null);

            if let Some(content) = delta.get("content").and_then(Value::as_str)
                && !content.is_empty()
            {
                self.text.push_str(content);
                deltas.push(AgentDelta::TextDelta(content.to_string()));
            }

            // Some models (e.g. `nvidia/nemotron` behind `openrouter/free`) place
            // their prose in an out-of-band `reasoning` field and leave `content`
            // empty. Accumulate it so it isn't dropped; it is only used as the
            // assistant text if `content` ends up empty (see `into_outcome`). It is
            // deliberately not forwarded as a live `TextDelta` so genuine
            // reasoning models that also fill `content` don't double-emit.
            let reasoning = extract_reasoning(&delta);
            if !reasoning.is_empty() {
                self.reasoning.push_str(reasoning);
                // Forward as a live "thinking" delta (distinct from TextDelta) so
                // the UI can render the model's reasoning without it polluting the
                // assistant answer.
                deltas.push(AgentDelta::ReasoningDelta(reasoning.to_string()));
            }

            if let Some(tcs) = delta.get("tool_calls").and_then(Value::as_array) {
                for tc in tcs {
                    let index =
                        usize::try_from(tc.get("index").and_then(Value::as_u64).unwrap_or(0))
                            .unwrap_or(0);
                    let entry = self.tool_calls.entry(index).or_default();

                    if let Some(id) = tc.get("id").and_then(Value::as_str)
                        && !id.is_empty()
                    {
                        entry.id = id.to_string();
                    }
                    let func = tc.get("function");
                    if let Some(name) = func.and_then(|f| f.get("name")).and_then(Value::as_str)
                        && !name.is_empty()
                    {
                        entry.name = name.to_string();
                    }
                    if !entry.started && !entry.id.is_empty() {
                        entry.started = true;
                        deltas.push(AgentDelta::ToolCallStart {
                            index,
                            id: entry.id.clone(),
                            name: entry.name.clone(),
                        });
                    }
                    if let Some(args) = func
                        .and_then(|f| f.get("arguments"))
                        .and_then(Value::as_str)
                        && !args.is_empty()
                    {
                        entry.args.push_str(args);
                        deltas.push(AgentDelta::ToolCallArgsDelta {
                            index,
                            delta: args.to_string(),
                        });
                    }
                }
            }

            if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
                self.finish_reason = Some(fr.to_string());
                // Close any tool calls that were opened.
                for (index, entry) in &mut self.tool_calls {
                    if entry.started && !entry.ended {
                        entry.ended = true;
                        deltas.push(AgentDelta::ToolCallEnd { index: *index });
                    }
                }
            }
        }

        if let Some(usage) = chunk.get("usage").filter(|u| !u.is_null()) {
            self.usage = parse_usage(usage);
            deltas.push(AgentDelta::Usage(self.usage.clone()));
        }

        deltas
    }

    /// Emit the terminal `Done` delta (call once the stream reports `[DONE]`).
    pub fn done_delta(&self) -> AgentDelta {
        AgentDelta::Done {
            finish_reason: self
                .finish_reason
                .clone()
                .unwrap_or_else(|| "stop".to_string()),
        }
    }

    /// Consume the assembler into a [`TurnOutcome`].
    #[must_use]
    pub fn into_outcome(self) -> TurnOutcome {
        let Self {
            text,
            reasoning,
            tool_calls,
            usage,
            ..
        } = self;
        // Fall back to `reasoning` when the visible `content` was empty so the
        // assistant message isn't blank for reasoning-in-`reasoning` models.
        let text = if text.is_empty() { reasoning } else { text };
        if tool_calls.is_empty() {
            TurnOutcome::Final { text, usage }
        } else {
            let calls = tool_calls
                .into_values()
                .map(|p| ToolCallReq {
                    id: p.id,
                    name: p.name,
                    arguments: parse_args(&p.args),
                })
                .collect();
            TurnOutcome::Tools {
                calls,
                usage,
                partial_text: text,
                raw_content: None,
            }
        }
    }
}

/// Extract a model's out-of-band reasoning text from a streaming `delta` or a
/// non-streaming `message` object. OpenRouter surfaces it as `reasoning`; some
/// OpenAI-compatible providers (e.g. DeepSeek) use `reasoning_content`. Returns
/// `""` when neither is present.
fn extract_reasoning(v: &Value) -> &str {
    v.get("reasoning")
        .and_then(Value::as_str)
        .or_else(|| v.get("reasoning_content").and_then(Value::as_str))
        .unwrap_or_default()
}

pub(crate) fn parse_args(raw: &str) -> Value {
    if raw.trim().is_empty() {
        return json!({});
    }
    serde_json::from_str(raw).unwrap_or_else(|_| json!({ "_raw": raw }))
}

fn parse_usage(v: &Value) -> Usage {
    let cached = v
        .get("prompt_tokens_details")
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    Usage {
        input_tokens: v.get("prompt_tokens").and_then(Value::as_i64).unwrap_or(0),
        output_tokens: v
            .get("completion_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        cached_tokens: cached,
        cache_write_tokens: 0,
    }
}

/// Forwarding impl so `Box<dyn Provider>` is itself a `Sized` [`Provider`],
/// letting a heterogeneous registry (e.g. subagents) hold boxed providers and
/// still satisfy `run_turn`'s `Sized` generic bounds.
#[async_trait::async_trait]
impl<T: ?Sized + Provider> Provider for Box<T> {
    fn model_id(&self) -> String {
        (**self).model_id()
    }
    fn provider_name(&self) -> String {
        (**self).provider_name()
    }
    async fn run_turn(
        &self,
        system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
    ) -> Result<TurnOutcome> {
        (**self).run_turn(system, history, tools).await
    }
    async fn stream_turn(
        &self,
        system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
        tx: &tokio::sync::mpsc::Sender<AgentDelta>,
    ) -> Result<TurnOutcome> {
        (**self).stream_turn(system, history, tools, tx).await
    }
    fn set_response_format(&mut self, schema: Value) {
        (**self).set_response_format(schema);
    }
    fn set_response_format_text(&mut self, schema: &str) {
        (**self).set_response_format_text(schema);
    }
    fn set_extra_body(&mut self, extra: Value) {
        (**self).set_extra_body(extra);
    }
}

// ---------------------------------------------------------------------------
// RigProvider — OpenAI-compatible client (OpenRouter by default)
// ---------------------------------------------------------------------------

/// OpenAI-compatible provider, aimed at OpenRouter by default.
///
/// Despite the name (kept stable for consumers), this is implemented as a
/// direct `reqwest` client against `{base_url}/chat/completions` — streaming
/// via SSE with `stream_options.include_usage`. This gives full control over
/// streaming tool-call and usage handling.
///
/// Note: the `rig` (`rig-core`) crate is **not** used or depended upon anywhere
/// in this project; the `Rig` in the name is purely historical. This is a
/// self-contained `reqwest`-based client with no external agent framework.
pub struct RigProvider {
    api_key: String,
    base_url: String,
    model: String,
    client: reqwest013::Client,
    /// Tunables (headers, sampling params, caching, resiliency).
    config: RigConfig,
    /// The `response_format` as JSON text, sent as written (see
    /// [`Provider::set_response_format_text`]). Takes precedence over
    /// `config.response_format`.
    response_format_text: Option<String>,
    /// Extra top-level request fields (see [`Provider::set_extra_body`]).
    extra_body: serde_json::Map<String, Value>,
}

/// Request fields [`RigProvider`] sets itself, which an extra body may not
/// override.
const RESERVED_BODY_FIELDS: [&str; 6] = [
    "model",
    "messages",
    "tools",
    "stream",
    "stream_options",
    "response_format",
];

/// Optional tunables for [`RigProvider`]. Defaults leave the request body and
/// headers exactly as before this struct existed.
#[derive(Debug, Clone)]
pub struct RigConfig {
    /// OpenRouter `HTTP-Referer` attribution header.
    pub referer: Option<String>,
    /// OpenRouter `X-Title` attribution header.
    pub title: Option<String>,
    /// Sampling temperature (omitted when `None`).
    pub temperature: Option<f64>,
    /// Max output tokens (omitted when `None`).
    pub max_tokens: Option<i64>,
    /// Nucleus sampling `top_p` (omitted when `None`).
    pub top_p: Option<f64>,
    /// Mark the system prompt as a cache breakpoint (Anthropic via OpenRouter).
    pub cache_system: bool,
    /// OpenAI-compatible `response_format` (structured output). When set, sent on
    /// every request so the model's answer conforms to the schema.
    pub response_format: Option<Value>,
    /// Max retry attempts for transient failures (429 / 5xx / connect).
    pub max_retries: usize,
    /// Idle timeout between streamed chunks before aborting a stalled stream.
    pub idle_timeout: Duration,
    /// Overall timeout for a non-streaming request.
    pub request_timeout: Duration,
    /// TCP connect timeout.
    pub connect_timeout: Duration,
}

impl Default for RigConfig {
    fn default() -> Self {
        Self {
            referer: None,
            title: None,
            temperature: None,
            max_tokens: None,
            top_p: None,
            cache_system: false,
            response_format: None,
            max_retries: 2,
            idle_timeout: Duration::from_secs(60),
            request_timeout: Duration::from_secs(120),
            connect_timeout: Duration::from_secs(10),
        }
    }
}

impl RigProvider {
    /// Build a provider with default tunables. `base_url` defaults to
    /// [`OPENROUTER_BASE_URL`] when `None`.
    #[must_use]
    pub fn new(
        api_key: impl Into<String>,
        base_url: Option<String>,
        model: impl Into<String>,
    ) -> Self {
        Self::with_config(api_key, base_url, model, RigConfig::default())
    }

    /// Build a provider from an [`AguiConfig`](crate::config::AguiConfig)'s
    /// provider section — the config-driven path used by generated controllers
    /// (no `std::env` reads). `model` is the resolved model for this run.
    ///
    /// The base URL comes from the provider `kind` (OpenRouter / OpenAI) unless
    /// the config overrides it; `openai_compatible` requires an explicit
    /// `base_url`.
    #[must_use]
    pub fn from_config(cfg: &ProviderConfig, model: impl Into<String>) -> Self {
        let settings = cfg.settings();
        let base_url = match cfg {
            // `None` lets `new` fall back to the OpenRouter default.
            ProviderConfig::Openrouter(_) => settings.base_url.clone(),
            ProviderConfig::Openai(_) => Some(
                settings
                    .base_url
                    .clone()
                    .unwrap_or_else(|| OPENAI_BASE_URL.to_string()),
            ),
            ProviderConfig::OpenaiCompatible(_) => settings.base_url.clone(),
            // `Stub` never reaches here — `service::provider` builds a
            // `StubProvider` for it before constructing a `RigProvider`.
            ProviderConfig::Stub(_) => settings.base_url.clone(),
            // `Anthropic` builds an `AnthropicProvider` (see `service::provider`).
            ProviderConfig::Anthropic(_) => settings.base_url.clone(),
        };
        Self::new(settings.api_key.clone(), base_url, model)
    }

    /// Build a provider with explicit [`RigConfig`] tunables.
    #[must_use]
    pub fn with_config(
        api_key: impl Into<String>,
        base_url: Option<String>,
        model: impl Into<String>,
        config: RigConfig,
    ) -> Self {
        // buildcollab: reqwest 0.13 is built `rustls-no-provider`; make sure
        // rustls has Loco's ring provider as its default (see `tls_provider`).
        crate::tls_provider::ensure_ring_provider();
        let client = reqwest013::Client::builder()
            .connect_timeout(config.connect_timeout)
            .build()
            .unwrap_or_default();
        Self {
            api_key: api_key.into(),
            base_url: base_url.unwrap_or_else(|| OPENROUTER_BASE_URL.to_string()),
            model: model.into(),
            client,
            config,
            response_format_text: None,
            extra_body: serde_json::Map::new(),
        }
    }

    /// Set OpenRouter attribution headers (builder style).
    #[must_use]
    pub fn with_headers(mut self, referer: impl Into<String>, title: impl Into<String>) -> Self {
        self.config.referer = Some(referer.into());
        self.config.title = Some(title.into());
        self
    }

    /// Set sampling parameters (builder style); pass `None` to leave a param off.
    #[must_use]
    pub fn with_sampling(
        mut self,
        temperature: Option<f64>,
        max_tokens: Option<i64>,
        top_p: Option<f64>,
    ) -> Self {
        self.config.temperature = temperature;
        self.config.max_tokens = max_tokens;
        self.config.top_p = top_p;
        self
    }

    /// Enable a system-prompt cache breakpoint (builder style).
    #[must_use]
    pub fn with_cache_system(mut self, cache_system: bool) -> Self {
        self.config.cache_system = cache_system;
        self
    }

    /// Constrain the model's answer to a JSON schema (OpenAI-compatible
    /// structured output). `schema` is a JSON Schema object; it is wrapped in the
    /// `json_schema` response-format envelope. Builder style.
    #[must_use]
    pub fn with_response_format(mut self, schema: Value) -> Self {
        Provider::set_response_format(&mut self, schema);
        self
    }

    fn endpoint(&self) -> String {
        format!("{}/chat/completions", self.base_url.trim_end_matches('/'))
    }

    /// Base request body shared by streaming and non-streaming turns.
    fn build_body(&self, system: &str, history: &[ChatMessage], tools: &[ToolSpec]) -> Value {
        let mut body = json!({
            "model": self.model,
            "messages": messages_to_json(system, history, self.config.cache_system),
        });
        if !tools.is_empty() {
            body["tools"] = Value::Array(tools_to_json(tools));
        }
        if let Some(t) = self.config.temperature {
            body["temperature"] = json!(t);
        }
        if let Some(m) = self.config.max_tokens {
            body["max_tokens"] = json!(m);
        }
        if let Some(p) = self.config.top_p {
            body["top_p"] = json!(p);
        }
        for (key, value) in &self.extra_body {
            if !RESERVED_BODY_FIELDS.contains(&key.as_str()) {
                body[key.as_str()] = value.clone();
            }
        }
        if self.response_format_text.is_none()
            && let Some(rf) = &self.config.response_format
        {
            body["response_format"] = rf.clone();
        }
        body
    }

    /// The request body as sent: `body` serialized, with a `response_format`
    /// given as text spliced in as written.
    fn encode(&self, body: &Value) -> String {
        let text = body.to_string();
        match (&self.response_format_text, text.strip_suffix('}')) {
            (Some(rf), Some(head)) => format!("{head},\"response_format\":{rf}}}"),
            _ => text,
        }
    }

    /// Attach auth + optional OpenRouter attribution headers.
    fn prepare(&self, body: &Value, timeout: Option<Duration>) -> reqwest013::RequestBuilder {
        let mut req = self
            .client
            .post(self.endpoint())
            .bearer_auth(&self.api_key)
            .header(reqwest013::header::CONTENT_TYPE, "application/json")
            .body(self.encode(body));
        if let Some(referer) = &self.config.referer {
            req = req.header("HTTP-Referer", referer);
        }
        if let Some(title) = &self.config.title {
            req = req.header("X-Title", title);
        }
        if let Some(t) = timeout {
            req = req.timeout(t);
        }
        req
    }

    /// Send the request, retrying transient failures (see [`send_with_retry`]).
    async fn send_with_retry(
        &self,
        body: &Value,
        timeout: Option<Duration>,
        streaming: bool,
    ) -> Result<reqwest013::Response> {
        send_with_retry(&self.model, streaming, self.config.max_retries, || {
            self.prepare(body, timeout)
        })
        .await
    }
}

/// Send a request, retrying transient failures (429 / 5xx including 529 /
/// connect / timeout) with exponential backoff, or the server's `Retry-After`
/// when it sends one. `build` makes a fresh request for each attempt. Returns
/// the successful (2xx) response; safe for streaming because retries happen
/// before any body is read. Shared by every HTTP provider.
pub(crate) async fn send_with_retry(
    model: &str,
    streaming: bool,
    max_retries: usize,
    build: impl Fn() -> reqwest013::RequestBuilder,
) -> Result<reqwest013::Response> {
    let mut attempt: u32 = 0;
    loop {
        debug!(
            target: "loco_rs::agui",
            model = %model, streaming, attempt, "provider request"
        );
        match build().send().await {
            Ok(resp) if resp.status().is_success() => return Ok(resp),
            Ok(resp) => {
                let status = resp.status();
                let retry_after = parse_retry_after(&resp);
                let text = resp.text().await.unwrap_or_default();
                if is_retryable_status(status) && attempt < max_retries as u32 {
                    let delay = retry_after.unwrap_or_else(|| backoff_delay(attempt));
                    warn!(
                        target: "loco_rs::agui",
                        %status, attempt, backoff_ms = delay.as_millis() as u64,
                        "provider retry (status)"
                    );
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                    continue;
                }
                return Err(Error::Message(format!(
                    "provider returned {status}: {text}"
                )));
            }
            Err(e) => {
                if is_retryable_err(&e) && attempt < max_retries as u32 {
                    let delay = backoff_delay(attempt);
                    warn!(
                        target: "loco_rs::agui",
                        error = %e, attempt, backoff_ms = delay.as_millis() as u64,
                        "provider retry (transport)"
                    );
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                    continue;
                }
                return Err(Error::Message(format!("provider request failed: {e}")));
            }
        }
    }
}

#[async_trait::async_trait]
impl Provider for RigProvider {
    fn model_id(&self) -> String {
        self.model.clone()
    }

    fn set_response_format(&mut self, schema: Value) {
        self.response_format_text = None;
        self.config.response_format = Some(json!({
            "type": "json_schema",
            "json_schema": { "name": "response", "schema": schema, "strict": true }
        }));
    }

    fn set_response_format_text(&mut self, schema: &str) {
        if let Err(e) = serde_json::from_str::<serde::de::IgnoredAny>(schema) {
            warn!(target: "loco_rs::agui", error = %e, "response schema is not JSON; ignored");
            return;
        }
        self.config.response_format = None;
        self.response_format_text = Some(format!(
            "{{\"type\":\"json_schema\",\"json_schema\":{{\"name\":\"response\",\"strict\":true,\"schema\":{}}}}}",
            schema.trim()
        ));
    }

    fn set_extra_body(&mut self, extra: Value) {
        match extra {
            Value::Object(map) => self.extra_body = map,
            other => {
                warn!(target: "loco_rs::agui", body = %other, "extra request body is not an object; ignored")
            }
        }
    }

    fn provider_name(&self) -> String {
        "openrouter".to_string()
    }

    async fn run_turn(
        &self,
        system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
    ) -> Result<TurnOutcome> {
        let body = self.build_body(system, history, tools);
        let resp = self
            .send_with_retry(&body, Some(self.config.request_timeout), false)
            .await?;

        let v: Value = resp
            .json()
            .await
            .map_err(|e| Error::Message(format!("provider response decode failed: {e}")))?;
        let outcome = parse_non_streaming(&v)?;
        debug!(target: "loco_rs::agui", usage = ?outcome_usage(&outcome), "provider turn done");
        Ok(outcome)
    }

    async fn stream_turn(
        &self,
        system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
        tx: &tokio::sync::mpsc::Sender<AgentDelta>,
    ) -> Result<TurnOutcome> {
        use futures_util::StreamExt;

        let mut body = self.build_body(system, history, tools);
        body["stream"] = json!(true);
        body["stream_options"] = json!({ "include_usage": true });

        // No overall timeout on a stream; the connect timeout + per-chunk idle
        // timeout below bound it. Retries happen before the first byte is read.
        let resp = self.send_with_retry(&body, None, true).await?;

        let mut assembler = StreamAssembler::new();
        let mut stream = resp.bytes_stream();
        // Buffer raw bytes (not lossy-decoded strings) so a multi-byte codepoint
        // split across two chunks is never corrupted; decode on line boundaries.
        let mut buf: Vec<u8> = Vec::new();

        loop {
            let next = tokio::time::timeout(self.config.idle_timeout, stream.next()).await;
            let chunk = match next {
                Ok(Some(chunk)) => {
                    chunk.map_err(|e| Error::Message(format!("provider stream error: {e}")))?
                }
                Ok(None) => break, // stream ended
                Err(_) => {
                    return Err(Error::Message(format!(
                        "provider stream idle for {}s",
                        self.config.idle_timeout.as_secs()
                    )))
                }
            };
            buf.extend_from_slice(&chunk);

            // Process complete lines; keep any trailing partial line in `buf`.
            for line in drain_lines(&mut buf) {
                let Some(data) = line.strip_prefix("data:") else {
                    continue;
                };
                let data = data.trim();
                if data == "[DONE]" {
                    let _ = tx.send(assembler.done_delta()).await;
                    let outcome = assembler.into_outcome();
                    debug!(target: "loco_rs::agui", usage = ?outcome_usage(&outcome), "provider stream done");
                    return Ok(outcome);
                }
                let Ok(json) = serde_json::from_str::<Value>(data) else {
                    continue;
                };
                for delta in assembler.ingest(&json) {
                    // A send error means the receiver was dropped — abort.
                    tx.send(delta).await.map_err(|_| {
                        Error::string("event receiver dropped (client disconnected)")
                    })?;
                }
            }
        }

        // Stream ended without an explicit [DONE].
        let _ = tx.send(assembler.done_delta()).await;
        let outcome = assembler.into_outcome();
        debug!(target: "loco_rs::agui", usage = ?outcome_usage(&outcome), "provider stream done");
        Ok(outcome)
    }
}

/// Drain complete `\n`-terminated lines from a raw byte buffer, decoding each
/// full line as UTF-8. Decoding a *complete* line (only after its trailing
/// newline has arrived) means a multi-byte codepoint split across two network
/// chunks is never corrupted — the fix for the prior per-chunk `from_utf8_lossy`.
/// Any trailing partial line stays buffered for the next chunk.
pub(crate) fn drain_lines(buf: &mut Vec<u8>) -> Vec<String> {
    let mut lines = Vec::new();
    while let Some(nl) = buf.iter().position(|&b| b == b'\n') {
        let line_bytes: Vec<u8> = buf.drain(..=nl).collect();
        let line = String::from_utf8_lossy(&line_bytes[..line_bytes.len() - 1]);
        lines.push(line.trim().to_string());
    }
    lines
}

/// Whether an HTTP status is worth retrying (rate limit or server error).
pub(crate) fn is_retryable_status(status: reqwest013::StatusCode) -> bool {
    status == reqwest013::StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
}

/// Whether a transport error is transient (connect/timeout/request-send).
pub(crate) fn is_retryable_err(e: &reqwest013::Error) -> bool {
    e.is_connect() || e.is_timeout() || e.is_request()
}

/// Exponential backoff with light jitter: ~0.5s, 1s, 2s, … capped at 8s.
pub(crate) fn backoff_delay(attempt: u32) -> Duration {
    let base_ms = 500u64.saturating_mul(1u64 << attempt.min(4));
    let capped = base_ms.min(8_000);
    // Cheap deterministic-ish jitter (0..128ms) from the system clock nanos.
    let jitter = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::from(d.subsec_nanos()) % 128)
        .unwrap_or(0);
    Duration::from_millis(capped + jitter)
}

/// Parse a `Retry-After` header (delta-seconds form) into a duration.
pub(crate) fn parse_retry_after(resp: &reqwest013::Response) -> Option<Duration> {
    resp.headers()
        .get(reqwest013::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

/// Extract the [`Usage`] from an outcome (for logging only).
pub(crate) fn outcome_usage(outcome: &TurnOutcome) -> &Usage {
    match outcome {
        TurnOutcome::Final { usage, .. } | TurnOutcome::Tools { usage, .. } => usage,
    }
}

fn parse_non_streaming(v: &Value) -> Result<TurnOutcome> {
    let usage = v
        .get("usage")
        .filter(|u| !u.is_null())
        .map(parse_usage)
        .unwrap_or_default();

    let message = v
        .get("choices")
        .and_then(|c| c.get(0))
        .and_then(|c| c.get("message"))
        .ok_or_else(|| Error::string("provider response missing choices[0].message"))?;

    let mut text = message
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    // Reasoning-in-`reasoning` models (e.g. `openrouter/free` -> nemotron) leave
    // `content` empty; fall back to their reasoning text so nothing is lost.
    if text.is_empty() {
        text = extract_reasoning(message).to_string();
    }

    if let Some(tcs) = message.get("tool_calls").and_then(Value::as_array)
        && !tcs.is_empty()
    {
        let calls = tcs
            .iter()
            .map(|tc| {
                let id = tc
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let func = tc.get("function");
                let name = func
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let args = func
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                    .unwrap_or("{}");
                ToolCallReq {
                    id,
                    name,
                    arguments: parse_args(args),
                }
            })
            .collect();
        return Ok(TurnOutcome::Tools {
            calls,
            usage,
            partial_text: text,
            raw_content: None,
        });
    }

    Ok(TurnOutcome::Final { text, usage })
}

// ---------------------------------------------------------------------------
// StubProvider — deterministic, network-free
// ---------------------------------------------------------------------------

/// A deterministic, sleep-free provider for tests and local development.
///
/// If the last user message reads like a write intent and a [`ToolKind::Write`]
/// spec is available, it emits a single tool-call sequence for that tool.
/// Otherwise it chunks a canned reply into a few text deltas. No app tool names
/// are hardcoded.
#[derive(Debug, Clone, Default)]
pub struct StubProvider {
    /// Optional canned reply; defaults to a short generic message.
    pub reply: Option<String>,
}

impl StubProvider {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_reply(reply: impl Into<String>) -> Self {
        Self {
            reply: Some(reply.into()),
        }
    }

    fn canned(&self) -> String {
        self.reply
            .clone()
            .unwrap_or_else(|| "Hello from the stub provider.".to_string())
    }

    fn plan(&self, history: &[ChatMessage], tools: &[ToolSpec]) -> Plan {
        // Only consider a tool call when the conversation is waiting on the
        // model right after a *user* turn. Once a tool result has been appended
        // (last role is `tool`/`assistant`), fall through to a text answer so
        // the run-loop terminates instead of re-requesting the same tool.
        let last_is_user = history.last().map(|m| m.role == "user").unwrap_or(false);

        let last_user = history
            .iter()
            .rev()
            .find(|m| m.role == "user")
            .map(|m| m.content.to_lowercase())
            .unwrap_or_default();

        let write_intent = ["create", "write", "update", "delete", "add", "set", "make"]
            .iter()
            .any(|kw| last_user.contains(kw));

        if last_is_user
            && write_intent
            && let Some(spec) = tools.iter().find(|t| t.kind == ToolKind::Write)
        {
            return Plan::Tool {
                id: format!("call_stub_{}", spec.name),
                name: spec.name.clone(),
                args: json!({ "request": last_user }),
            };
        }
        Plan::Text(self.canned())
    }
}

enum Plan {
    Text(String),
    Tool {
        id: String,
        name: String,
        args: Value,
    },
}

#[async_trait::async_trait]
impl Provider for StubProvider {
    fn model_id(&self) -> String {
        "stub-model".to_string()
    }

    fn provider_name(&self) -> String {
        "stub".to_string()
    }

    async fn run_turn(
        &self,
        _system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
    ) -> Result<TurnOutcome> {
        Ok(match self.plan(history, tools) {
            Plan::Text(text) => TurnOutcome::Final {
                text,
                usage: Usage {
                    input_tokens: 1,
                    output_tokens: 1,
                    ..Usage::default()
                },
            },
            Plan::Tool { id, name, args } => TurnOutcome::Tools {
                calls: vec![ToolCallReq {
                    id,
                    name,
                    arguments: args,
                }],
                usage: Usage {
                    input_tokens: 1,
                    output_tokens: 1,
                    ..Usage::default()
                },
                partial_text: String::new(),
                raw_content: None,
            },
        })
    }

    async fn stream_turn(
        &self,
        _system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
        tx: &tokio::sync::mpsc::Sender<AgentDelta>,
    ) -> Result<TurnOutcome> {
        let usage = Usage {
            input_tokens: 1,
            output_tokens: 1,
            ..Usage::default()
        };
        let send = |d: AgentDelta| async {
            tx.send(d)
                .await
                .map_err(|_| Error::string("event receiver dropped (client disconnected)"))
        };

        match self.plan(history, tools) {
            Plan::Text(text) => {
                // Chunk the reply into a few deltas.
                for piece in chunk_words(&text, 3) {
                    send(AgentDelta::TextDelta(piece)).await?;
                }
                send(AgentDelta::Usage(usage.clone())).await?;
                send(AgentDelta::Done {
                    finish_reason: "stop".to_string(),
                })
                .await?;
                Ok(TurnOutcome::Final { text, usage })
            }
            Plan::Tool { id, name, args } => {
                let args_str = args.to_string();
                send(AgentDelta::ToolCallStart {
                    index: 0,
                    id: id.clone(),
                    name: name.clone(),
                })
                .await?;
                send(AgentDelta::ToolCallArgsDelta {
                    index: 0,
                    delta: args_str,
                })
                .await?;
                send(AgentDelta::ToolCallEnd { index: 0 }).await?;
                send(AgentDelta::Usage(usage.clone())).await?;
                send(AgentDelta::Done {
                    finish_reason: "tool_calls".to_string(),
                })
                .await?;
                Ok(TurnOutcome::Tools {
                    calls: vec![ToolCallReq {
                        id,
                        name,
                        arguments: args,
                    }],
                    usage,
                    partial_text: String::new(),
                    raw_content: None,
                })
            }
        }
    }
}

/// Split `text` into chunks of at most `n` whitespace-separated words,
/// preserving a trailing space between chunks so re-concatenation is lossless
/// up to internal whitespace normalization.
/// `text` in chunks of `n` words that concatenate back to exactly `text`, so a
/// streamed reply (JSON included) arrives as written.
fn chunk_words(text: &str, n: usize) -> Vec<String> {
    let words: Vec<&str> = text.split_inclusive(char::is_whitespace).collect();
    if words.is_empty() {
        return vec![text.to_string()];
    }
    words.chunks(n.max(1)).map(|c| c.concat()).collect()
}

/// Canned [`StubProvider`] replies per agent. Put one in `ctx.shared_store`
/// and, under `agui.provider.kind: stub`, runs of the named agents answer with
/// their reply instead of the stub's generic sentence — a way to test code that
/// parses an agent's answer (a job's typed result) offline:
///
/// ```rust,ignore
/// ctx.shared_store.insert(StubReplies::new().reply("room_reader", r#"{"rooms": []}"#));
/// ```
#[derive(Debug, Clone, Default)]
pub struct StubReplies(std::collections::HashMap<String, String>);

impl StubReplies {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Answer runs of `agent` with `reply`.
    #[must_use]
    pub fn reply(mut self, agent: impl Into<String>, reply: impl Into<String>) -> Self {
        self.0.insert(agent.into(), reply.into());
        self
    }

    /// The reply for `agent`, if one was set.
    #[must_use]
    pub fn get(&self, agent: &str) -> Option<&str> {
        self.0.get(agent).map(String::as_str)
    }
}

#[cfg(all(test, feature = "agui"))]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    /// The LLM client (reqwest 0.13, `rustls-no-provider`) resolves rustls'
    /// process-default provider, which must be Loco's ring even when the graph
    /// also contains aws-lc-rs.
    #[test]
    fn http_client_builds_with_the_ring_tls_provider() {
        crate::tls_provider::ensure_ring_provider();
        reqwest013::Client::builder()
            .build()
            .expect("reqwest 0.13 client builds with the ring provider");
    }

    #[test]
    fn history_from_parts_text_only_and_fallback() {
        let rows = vec![
            (
                "user".to_string(),
                Some(json!([{ "type": "text", "text": "hello" }])),
                None,
            ),
            // Legacy row with no structured parts falls back to plain content.
            ("assistant".to_string(), None, Some("hi there".to_string())),
        ];
        let msgs = history_from_parts(rows);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].role, "user");
        assert_eq!(msgs[0].content, "hello");
        assert!(msgs[0].tool_calls.is_empty());
        assert_eq!(msgs[1].role, "assistant");
        assert_eq!(msgs[1].content, "hi there");
    }

    #[test]
    fn history_from_parts_tool_roundtrip() {
        // assistant: some text + a tool_use + its tool_result (as persisted).
        let rows = vec![(
            "assistant".to_string(),
            Some(json!([
                { "type": "text", "text": "let me check" },
                { "type": "tool_use", "toolCallId": "c1", "name": "get_time", "input": {} },
                { "type": "tool_result", "toolCallId": "c1", "status": "ok", "content": { "time": "now" } },
            ])),
            None,
        )];
        let msgs = history_from_parts(rows);
        // Assistant message (with tool_calls) then the tool result message.
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].role, "assistant");
        assert_eq!(msgs[0].content, "let me check");
        assert_eq!(msgs[0].tool_calls.len(), 1);
        assert_eq!(msgs[0].tool_calls[0].id, "c1");
        assert_eq!(msgs[0].tool_calls[0].name, "get_time");
        assert_eq!(msgs[1].role, "tool");
        assert_eq!(msgs[1].tool_call_id.as_deref(), Some("c1"));
        assert!(msgs[1].content.contains("now"));
    }

    fn write_spec() -> ToolSpec {
        ToolSpec {
            name: "save_note".to_string(),
            description: "Save a note".to_string(),
            parameters: json!({"type": "object"}),
            kind: ToolKind::Write,
        }
    }

    async fn collect(
        provider: &StubProvider,
        history: &[ChatMessage],
        tools: &[ToolSpec],
    ) -> (Vec<AgentDelta>, TurnOutcome) {
        let (tx, mut rx) = mpsc::channel(64);
        let history = history.to_vec();
        let tools = tools.to_vec();
        let p = provider.clone();
        let handle = tokio::spawn(async move { p.stream_turn("", &history, &tools, &tx).await });
        let mut deltas = Vec::new();
        while let Some(d) = rx.recv().await {
            deltas.push(d);
        }
        let outcome = handle.await.unwrap().unwrap();
        (deltas, outcome)
    }

    #[tokio::test]
    async fn stub_text_path() {
        let stub = StubProvider::with_reply("one two three four five");
        let history = vec![ChatMessage::text("user", "just chatting")];
        let (deltas, outcome) = collect(&stub, &history, &[]).await;

        assert!(matches!(deltas.first(), Some(AgentDelta::TextDelta(_))));
        assert!(deltas.iter().any(|d| matches!(d, AgentDelta::Usage(_))));
        assert!(matches!(deltas.last(), Some(AgentDelta::Done { .. })));
        match outcome {
            TurnOutcome::Final { text, .. } => assert!(text.contains("one")),
            TurnOutcome::Tools { .. } => panic!("expected Final"),
        }
    }

    #[tokio::test]
    async fn stub_tool_path() {
        let stub = StubProvider::new();
        let history = vec![ChatMessage::text("user", "please create a note")];
        let tools = vec![write_spec()];
        let (deltas, outcome) = collect(&stub, &history, &tools).await;

        assert!(matches!(
            deltas.first(),
            Some(AgentDelta::ToolCallStart { .. })
        ));
        assert!(deltas
            .iter()
            .any(|d| matches!(d, AgentDelta::ToolCallArgsDelta { .. })));
        assert!(deltas
            .iter()
            .any(|d| matches!(d, AgentDelta::ToolCallEnd { .. })));
        match outcome {
            TurnOutcome::Tools { calls, .. } => {
                assert_eq!(calls.len(), 1);
                assert_eq!(calls[0].name, "save_note");
            }
            TurnOutcome::Final { .. } => panic!("expected Tools"),
        }
    }

    #[tokio::test]
    async fn stub_run_turn_parity() {
        let stub = StubProvider::new();
        // Text path
        let text_hist = vec![ChatMessage::text("user", "hello there")];
        assert!(matches!(
            stub.run_turn("", &text_hist, &[]).await.unwrap(),
            TurnOutcome::Final { .. }
        ));
        // Tool path
        let tool_hist = vec![ChatMessage::text("user", "update the record")];
        assert!(matches!(
            stub.run_turn("", &tool_hist, &[write_spec()])
                .await
                .unwrap(),
            TurnOutcome::Tools { .. }
        ));
    }

    #[test]
    fn assembler_text_and_usage() {
        let mut a = StreamAssembler::new();
        a.ingest(&json!({"choices":[{"delta":{"content":"Hel"}}]}));
        a.ingest(&json!({"choices":[{"delta":{"content":"lo"}}]}));
        a.ingest(&json!({"choices":[{"delta":{},"finish_reason":"stop"}]}));
        a.ingest(&json!({"usage":{"prompt_tokens":10,"completion_tokens":2}}));
        match a.into_outcome() {
            TurnOutcome::Final { text, usage } => {
                assert_eq!(text, "Hello");
                assert_eq!(usage.input_tokens, 10);
                assert_eq!(usage.output_tokens, 2);
            }
            TurnOutcome::Tools { .. } => panic!("expected Final"),
        }
    }

    #[test]
    fn assembler_tool_args_split_across_chunks() {
        let mut a = StreamAssembler::new();
        // First chunk: id + name
        let d0 = a.ingest(&json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"id":"call_1","function":{"name":"search","arguments":"{\"q\":"}}
        ]}}]}));
        assert!(d0
            .iter()
            .any(|d| matches!(d, AgentDelta::ToolCallStart { .. })));
        // Second chunk: more args
        a.ingest(&json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"function":{"arguments":"\"rust\"}"}}
        ]}}]}));
        // finish
        let dend = a.ingest(&json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}));
        assert!(dend
            .iter()
            .any(|d| matches!(d, AgentDelta::ToolCallEnd { .. })));
        a.ingest(&json!({"usage":{"prompt_tokens":5,"completion_tokens":7}}));

        match a.into_outcome() {
            TurnOutcome::Tools { calls, usage, .. } => {
                assert_eq!(calls.len(), 1);
                assert_eq!(calls[0].id, "call_1");
                assert_eq!(calls[0].name, "search");
                assert_eq!(calls[0].arguments["q"], "rust");
                assert_eq!(usage.output_tokens, 7);
            }
            TurnOutcome::Final { .. } => panic!("expected Tools"),
        }
    }

    #[test]
    fn assembler_openrouter_free_reasoning_with_tool_call() {
        // Shape observed from `openrouter/free` (-> `nvidia/nemotron`): the prose
        // arrives in `reasoning`, `content` stays empty, and the tool call is
        // streamed normally. The tool call must survive and the reasoning prose
        // must be surfaced rather than dropped.
        let mut a = StreamAssembler::new();
        a.ingest(&json!({"choices":[{"delta":{"reasoning":"I should list the tasks. "}}]}));
        a.ingest(&json!({"choices":[{"delta":{"reasoning":"Calling list_tasks."}}]}));
        a.ingest(&json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"id":"call_1","function":{"name":"list_tasks","arguments":"{}"}}
        ]}}]}));
        a.ingest(&json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}));
        a.ingest(&json!({"usage":{"prompt_tokens":20,"completion_tokens":5}}));

        match a.into_outcome() {
            TurnOutcome::Tools {
                calls,
                partial_text,
                ..
            } => {
                assert_eq!(calls.len(), 1);
                assert_eq!(calls[0].name, "list_tasks");
                assert_eq!(calls[0].arguments, json!({}));
                assert!(partial_text.contains("list the tasks"));
            }
            TurnOutcome::Final { .. } => panic!("expected Tools"),
        }
    }

    #[test]
    fn assembler_reasoning_fallback_when_content_empty() {
        let mut a = StreamAssembler::new();
        a.ingest(&json!({"choices":[{"delta":{"reasoning":"Hello "}}]}));
        a.ingest(&json!({"choices":[{"delta":{"reasoning":"there."}}]}));
        a.ingest(&json!({"choices":[{"delta":{},"finish_reason":"stop"}]}));
        match a.into_outcome() {
            TurnOutcome::Final { text, .. } => assert_eq!(text, "Hello there."),
            TurnOutcome::Tools { .. } => panic!("expected Final"),
        }
    }

    #[test]
    fn assembler_content_preferred_over_reasoning() {
        // A genuine reasoning model that fills both fields must keep `content` as
        // the visible answer and not leak its reasoning.
        let mut a = StreamAssembler::new();
        a.ingest(&json!({"choices":[{"delta":{"reasoning":"thinking..."}}]}));
        a.ingest(&json!({"choices":[{"delta":{"content":"Answer"}}]}));
        a.ingest(&json!({"choices":[{"delta":{},"finish_reason":"stop"}]}));
        match a.into_outcome() {
            TurnOutcome::Final { text, .. } => assert_eq!(text, "Answer"),
            TurnOutcome::Tools { .. } => panic!("expected Final"),
        }
    }

    #[test]
    fn non_streaming_openrouter_free_reasoning_with_tool_call() {
        // Non-streaming counterpart of the `openrouter/free` tool-call shape.
        let v = json!({
            "choices": [{"message": {
                "content": "",
                "reasoning": "I'll list the tasks now.",
                "tool_calls": [
                    {"id": "call_1", "function": {"name": "list_tasks", "arguments": "{}"}}
                ]
            }, "finish_reason": "tool_calls"}],
            "usage": {"prompt_tokens": 20, "completion_tokens": 5}
        });
        match parse_non_streaming(&v).unwrap() {
            TurnOutcome::Tools {
                calls,
                partial_text,
                ..
            } => {
                assert_eq!(calls[0].name, "list_tasks");
                assert!(partial_text.contains("list the tasks"));
            }
            TurnOutcome::Final { .. } => panic!("expected Tools"),
        }
    }

    #[test]
    fn non_streaming_reasoning_content_fallback() {
        // DeepSeek-style `reasoning_content` field, empty `content`, no tools.
        let v = json!({
            "choices": [{"message": {"content": "", "reasoning_content": "Fallback answer."}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1}
        });
        match parse_non_streaming(&v).unwrap() {
            TurnOutcome::Final { text, .. } => assert_eq!(text, "Fallback answer."),
            TurnOutcome::Tools { .. } => panic!("expected Final"),
        }
    }

    #[test]
    fn non_streaming_decode_tools() {
        let v = json!({
            "choices": [{"message": {"content": "", "tool_calls": [
                {"id": "c1", "function": {"name": "search", "arguments": "{\"q\":\"x\"}"}}
            ]}}],
            "usage": {"prompt_tokens": 3, "completion_tokens": 4}
        });
        match parse_non_streaming(&v).unwrap() {
            TurnOutcome::Tools { calls, .. } => {
                assert_eq!(calls[0].name, "search");
                assert_eq!(calls[0].arguments["q"], "x");
            }
            TurnOutcome::Final { .. } => panic!("expected Tools"),
        }
    }

    // ----- Stage 1: resiliency / caching / config ---------------------------

    #[test]
    fn utf8_codepoint_split_across_chunks_is_intact() {
        // "café ☕" as SSE data, with the multi-byte 'é' (0xC3 0xA9) and the
        // emoji split across two buffer appends. The old per-chunk
        // `from_utf8_lossy` would corrupt these; `drain_lines` must not.
        let full = "data: caf\u{e9} \u{2615}\n".as_bytes().to_vec();
        let split = full.len() - 3; // slice through a multi-byte sequence
        let mut buf: Vec<u8> = Vec::new();

        buf.extend_from_slice(&full[..split]);
        assert!(drain_lines(&mut buf).is_empty(), "no complete line yet");
        buf.extend_from_slice(&full[split..]);
        let lines = drain_lines(&mut buf);

        assert_eq!(lines, vec!["data: caf\u{e9} \u{2615}".to_string()]);
        assert!(buf.is_empty());
    }

    #[test]
    fn drain_lines_keeps_partial_trailing_line() {
        let mut buf = b"data: a\ndata: b".to_vec();
        let lines = drain_lines(&mut buf);
        assert_eq!(lines, vec!["data: a".to_string()]);
        // The partial "data: b" (no newline) stays buffered.
        assert_eq!(buf, b"data: b");
    }

    #[test]
    fn retryable_status_classification() {
        use reqwest013::StatusCode;
        assert!(is_retryable_status(StatusCode::TOO_MANY_REQUESTS));
        assert!(is_retryable_status(StatusCode::INTERNAL_SERVER_ERROR));
        assert!(is_retryable_status(StatusCode::BAD_GATEWAY));
        assert!(!is_retryable_status(StatusCode::BAD_REQUEST));
        assert!(!is_retryable_status(StatusCode::UNAUTHORIZED));
        assert!(!is_retryable_status(StatusCode::OK));
    }

    #[test]
    fn backoff_grows_and_is_capped() {
        let d0 = backoff_delay(0).as_millis();
        let d1 = backoff_delay(1).as_millis();
        // Base grows ~2x per attempt (jitter is < 128ms, base starts at 500ms).
        assert!((500..700).contains(&d0));
        assert!((1000..1200).contains(&d1));
        // Capped at 8s + jitter regardless of attempt.
        assert!(backoff_delay(20).as_millis() <= 8_128);
    }

    #[test]
    fn messages_to_json_cache_breakpoint_opt_in() {
        let hist = vec![ChatMessage::text("user", "hi")];
        // Off: plain string system content.
        let plain = messages_to_json("sys", &hist, false);
        assert_eq!(plain[0]["content"], json!("sys"));
        // On: array content with an ephemeral cache_control breakpoint.
        let cached = messages_to_json("sys", &hist, true);
        assert_eq!(cached[0]["content"][0]["type"], "text");
        assert_eq!(cached[0]["content"][0]["text"], "sys");
        assert_eq!(
            cached[0]["content"][0]["cache_control"]["type"],
            "ephemeral"
        );
    }

    #[test]
    fn build_body_folds_sampling_and_cache_only_when_set() {
        // Defaults: no sampling params, plain system content.
        let base = RigProvider::new("k", None, "m");
        let b0 = base.build_body("sys", &[], &[]);
        assert!(b0.get("temperature").is_none());
        assert!(b0.get("max_tokens").is_none());
        assert!(b0.get("top_p").is_none());
        assert_eq!(b0["messages"][0]["content"], json!("sys"));

        // Configured: params appear; system prompt is a cache breakpoint.
        let tuned = RigProvider::new("k", None, "m")
            .with_sampling(Some(0.2), Some(256), Some(0.9))
            .with_cache_system(true);
        let b1 = tuned.build_body("sys", &[], &[]);
        assert_eq!(b1["temperature"], json!(0.2));
        assert_eq!(b1["max_tokens"], json!(256));
        assert_eq!(b1["top_p"], json!(0.9));
        assert_eq!(
            b1["messages"][0]["content"][0]["cache_control"]["type"],
            "ephemeral"
        );
    }

    #[test]
    fn multimodal_content_forwards_as_structured() {
        let content = multimodal_content("what is this?", &["data:image/png;base64,AAAA".into()]);
        let hist = vec![ChatMessage::text("user", &content)];
        let msgs = messages_to_json("", &hist, false);
        // The user message content became a structured array (text + image_url).
        assert!(msgs[0]["content"].is_array());
        assert_eq!(msgs[0]["content"][0]["type"], "text");
        assert_eq!(msgs[0]["content"][1]["type"], "image_url");
        // Plain text still passes through as a string.
        let plain = messages_to_json("", &[ChatMessage::text("user", "hello")], false);
        assert_eq!(plain[0]["content"], json!("hello"));
    }

    #[test]
    fn response_format_wraps_schema_when_set() {
        let base = RigProvider::new("k", None, "m");
        assert!(base
            .build_body("s", &[], &[])
            .get("response_format")
            .is_none());

        let schema = json!({ "type": "object", "properties": { "title": { "type": "string" } } });
        let structured = RigProvider::new("k", None, "m").with_response_format(schema.clone());
        let body = structured.build_body("s", &[], &[]);
        assert_eq!(body["response_format"]["type"], "json_schema");
        assert_eq!(
            body["response_format"]["json_schema"]["strict"],
            json!(true)
        );
        assert_eq!(body["response_format"]["json_schema"]["schema"], schema);
    }

    #[test]
    fn boxed_provider_forwards_set_response_format() {
        // The run-loop holds the provider as a `Box<dyn Provider>` and calls
        // `set_response_format` through it. The `Provider for Box<T>` blanket
        // impl must forward to the inner provider, not fall back to the trait's
        // default no-op — otherwise structured output silently breaks once the
        // provider is boxed.
        let schema = json!({ "type": "object" });
        let mut boxed: Box<RigProvider> = Box::new(RigProvider::new("k", None, "m"));
        Provider::set_response_format(&mut boxed, schema.clone());
        let body = boxed.build_body("s", &[], &[]);
        assert_eq!(body["response_format"]["json_schema"]["schema"], schema);
    }

    #[test]
    fn response_format_text_is_sent_as_written() {
        let schema = r#"{"type": "object", "properties": {"summary": {"type": "string"}, "phases": {"type": "array"}, "items": {"type": "array"}}}"#;
        let mut boxed: Box<dyn Provider> = Box::new(RigProvider::new("k", None, "m"));
        boxed.set_response_format_text(schema);
        let mut p = RigProvider::new("k", None, "m");
        Provider::set_response_format_text(&mut p, schema);
        let body = p.build_body("s", &[], &[]);
        let sent = p.encode(&body);
        let parsed: Value = serde_json::from_str(&sent).unwrap();
        assert_eq!(parsed["response_format"]["type"], "json_schema");
        assert_eq!(parsed["response_format"]["json_schema"]["strict"], true);
        assert_eq!(parsed["model"], "m");
        // The properties keep their written order (a `Value` would sort them).
        let at = |k: &str| sent.find(&format!("\"{k}\": {{")).unwrap();
        assert!(at("summary") < at("phases"));
        assert!(at("phases") < at("items"));

        // Text that is not JSON is ignored, not sent.
        let mut bad = RigProvider::new("k", None, "m");
        Provider::set_response_format_text(&mut bad, "{ nope");
        let sent = bad.encode(&bad.build_body("s", &[], &[]));
        assert!(serde_json::from_str::<Value>(&sent).unwrap()["response_format"].is_null());
    }

    #[test]
    fn extra_body_adds_fields_but_not_over_the_request() {
        let mut p = RigProvider::new("k", None, "m");
        let mut boxed: Box<dyn Provider> = Box::new(RigProvider::new("k", None, "m"));
        let extra = json!({
            "temperature": 0,
            "plugins": [{ "id": "file-parser", "pdf": { "engine": "native" } }],
            "model": "other",
            "stream": false,
        });
        boxed.set_extra_body(extra.clone());
        Provider::set_extra_body(&mut p, extra);
        let body = p.build_body("s", &[ChatMessage::text("user", "hi")], &[]);
        assert_eq!(body["temperature"], json!(0));
        assert_eq!(body["plugins"][0]["pdf"]["engine"], "native");
        assert_eq!(body["model"], "m");
        assert!(body.get("stream").is_none());
    }

    #[test]
    fn openai_tool_messages_degrade_documents_to_text_and_user_parts_convert() {
        let doc = ContentPart::file_document("file_secret", "Spec").with_fallback_text("page one");
        let bare = ContentPart::file_document("file_secret2", "Plan");
        let history = [
            ChatMessage::text(
                "user",
                &content_parts("hi", [serde_json::to_value(&doc).unwrap()]),
            ),
            ChatMessage {
                content_parts: vec![doc, bare],
                ..ChatMessage::tool_result("t1", r#"{"pages":2}"#)
            },
        ];
        let out = messages_to_json("", &history, false);
        let sent = serde_json::to_string(&out).unwrap();
        assert!(
            !sent.contains("file_secret"),
            "no file ids to OpenAI: {sent}"
        );
        assert_eq!(out[0]["content"][1]["type"], "text");
        let tool = out[1]["content"].as_str().unwrap();
        assert!(tool.starts_with(r#"{"pages":2}"#));
        assert!(tool.contains("page one"));
        assert!(tool.contains("Plan"));
    }

    #[test]
    fn content_parts_forward_file_parts() {
        let file = json!({ "type": "file", "file": {
            "filename": "plan.pdf", "file_data": "data:application/pdf;base64,JVBE" } });
        let content = content_parts("read this", [file.clone()]);
        let msgs = messages_to_json("", &[ChatMessage::text("user", &content)], false);
        assert_eq!(msgs[0]["content"][0]["text"], "read this");
        assert_eq!(msgs[0]["content"][1], file);
    }

    #[test]
    fn stub_chunks_rejoin_to_the_reply() {
        let reply = "{\"rooms\": [\n  {\"name\": \"BATH  2\"},\n  {\"name\": \"KITCHEN\"}]}";
        assert_eq!(chunk_words(reply, 3).concat(), reply);
        assert_eq!(chunk_words("", 3).concat(), "");
        assert!(chunk_words("one two three four five", 3).len() > 1);
    }

    #[test]
    fn with_headers_sets_attribution() {
        let p = RigProvider::new("k", None, "m").with_headers("https://example.com", "MyApp");
        assert_eq!(p.config.referer.as_deref(), Some("https://example.com"));
        assert_eq!(p.config.title.as_deref(), Some("MyApp"));
    }

    /// Live end-to-end verification that `openrouter/free` drives a tool call
    /// through [`RigProvider`]. Ignored by default (needs network + a key); run
    /// it explicitly to reproduce the "does the tool flow work" check:
    ///
    /// ```bash
    /// OPENROUTER_API_KEY=sk-or-... \
    ///   cargo test --features agui -p loco-rs \
    ///   agui::provider::tests::live_openrouter_free_emits_tool_call -- --ignored --nocapture
    /// ```
    ///
    /// It sends a prompt that can only be answered by listing tasks, exposing a
    /// single read tool, and asserts the provider returns a [`TurnOutcome::Tools`]
    /// naming that tool — i.e. the model calls tools and our parser assembles the
    /// call regardless of whether prose landed in `content` or `reasoning`.
    #[tokio::test]
    #[ignore = "hits the live OpenRouter API; requires OPENROUTER_API_KEY"]
    async fn live_openrouter_free_emits_tool_call() {
        let api_key = std::env::var("OPENROUTER_API_KEY").unwrap_or_default();
        if api_key.is_empty() {
            eprintln!("skipping: OPENROUTER_API_KEY not set");
            return;
        }

        let provider = RigProvider::new(api_key, None, "openrouter/free");
        let tools = vec![ToolSpec {
            name: "list_tasks".to_string(),
            description: "List the user's current tasks.".to_string(),
            parameters: json!({"type": "object", "properties": {}}),
            kind: ToolKind::Read,
        }];
        let history = vec![ChatMessage::text(
            "user",
            "What tasks do I currently have? Use the available tool to find out.",
        )];

        let outcome = provider
            .run_turn(
                "You are a helpful assistant. Use tools when they can answer the question.",
                &history,
                &tools,
            )
            .await
            .expect("provider request should succeed");

        match outcome {
            TurnOutcome::Tools { calls, .. } => {
                assert!(
                    calls.iter().any(|c| c.name == "list_tasks"),
                    "expected a list_tasks call, got: {:?}",
                    calls.iter().map(|c| &c.name).collect::<Vec<_>>()
                );
            }
            TurnOutcome::Final { text, .. } => {
                panic!("expected a tool call, got final text: {text:?}");
            }
        }
    }
}
