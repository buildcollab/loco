//! # Native Anthropic Claude provider
//!
//! [`AnthropicProvider`] talks to the Claude [Messages API] directly over
//! `reqwest` (there is no official Rust SDK), as an alternative to the
//! OpenAI-compatible [`RigProvider`](crate::agui::provider::RigProvider).
//! Select it with `agui.provider.kind: anthropic`.
//!
//! What it maps, relative to the OpenAI-style history the run-loop keeps:
//!
//! - the system prompt becomes the top-level `system` array of text blocks;
//! - an assistant message with tool calls becomes `text` + `tool_use` blocks;
//! - every `tool` message becomes a `tool_result` block (`is_error` for a
//!   failed or denied tool), and all results answering one assistant turn go in
//!   **one** user message;
//! - the model's own content blocks (notably `thinking`) are kept on the
//!   assistant message ([`ChatMessage::raw_content`]) and sent back unchanged,
//!   which the API requires within a tool-use loop;
//! - prompt-cache breakpoints are placed on the last system block (caching the
//!   tools and system prompt), on the last message, and on the last message of
//!   the previous request, so the growing agent loop is read from cache;
//! - usage is read from `message_start` / `message_delta`, with
//!   `cache_read_input_tokens` as [`Usage::cached_tokens`] and
//!   `cache_creation_input_tokens` as [`Usage::cache_write_tokens`].
//!
//! Streaming events are decoded by [`AnthropicStreamAssembler`], which is
//! network-free and unit-tested against recorded SSE.
//!
//! [Messages API]: https://platform.claude.com/docs/en/api/messages

use std::collections::BTreeSet;
use std::time::Duration;

use serde_json::{json, Map, Value};
use tracing::{debug, warn};

use crate::agui::content::{CitationIndex, ContentPart, IndexEntry};
use crate::agui::provider::{
    content_value, drain_lines, outcome_usage, parse_args, send_with_retry, AgentDelta,
    ChatMessage, Provider, ToolCallReq, ToolSpec, TurnOutcome, Usage,
};
use crate::config::{
    AnthropicCacheTtl, AnthropicEffort, AnthropicSettings, AnthropicThinking,
    AnthropicThinkingDisplay, ProviderConfig,
};
use crate::{Error, Result};

/// Default base URL of the Anthropic API.
pub const ANTHROPIC_BASE_URL: &str = "https://api.anthropic.com";

/// The `anthropic-version` sent by default. `2026-10-21` rejects the sampling
/// parameters (`temperature`, `top_p`, `top_k`), which this provider never sends.
pub const ANTHROPIC_API_VERSION: &str = "2026-10-21";

/// `max_tokens` when the config sets none.
pub const DEFAULT_MAX_TOKENS: i64 = 16_000;

/// Request fields the provider sets itself, which an extra body may not override.
const RESERVED_BODY_FIELDS: [&str; 5] = ["model", "messages", "system", "tools", "stream"];

/// Sampling parameters the API rejects on `2026-10-21`; dropped from an extra body.
const REMOVED_SAMPLING_FIELDS: [&str; 3] = ["temperature", "top_p", "top_k"];

/// Tunables for [`AnthropicProvider`]. Build from config with
/// [`AnthropicConfig::from_settings`].
#[derive(Debug, Clone)]
pub struct AnthropicConfig {
    /// `max_tokens` of every request (thinking tokens count against it).
    pub max_tokens: i64,
    /// Send `thinking: {type: "adaptive"}`.
    pub thinking: Option<AnthropicThinking>,
    /// `thinking.display`; implies adaptive thinking.
    pub thinking_display: Option<AnthropicThinkingDisplay>,
    /// `output_config.effort`.
    pub effort: Option<AnthropicEffort>,
    /// Place prompt-cache breakpoints.
    pub cache: bool,
    /// Cache lifetime (`None`: the API default, 5 minutes).
    pub cache_ttl: Option<AnthropicCacheTtl>,
    /// The `anthropic-version` header.
    pub api_version: String,
    /// The `anthropic-workspace-id` header (`wrkspc_...`), required on every
    /// request with an organization-scoped API key.
    pub workspace_id: Option<String>,
    /// Max retry attempts for 429 / 5xx / 529 / transport failures.
    pub max_retries: usize,
    /// Idle timeout between streamed chunks (the API sends `ping`s while idle).
    pub idle_timeout: Duration,
    /// TCP connect timeout.
    pub connect_timeout: Duration,
}

impl Default for AnthropicConfig {
    fn default() -> Self {
        Self {
            max_tokens: DEFAULT_MAX_TOKENS,
            thinking: None,
            thinking_display: None,
            effort: None,
            cache: true,
            cache_ttl: None,
            api_version: ANTHROPIC_API_VERSION.to_string(),
            workspace_id: None,
            max_retries: 2,
            idle_timeout: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(10),
        }
    }
}

impl AnthropicConfig {
    /// The tunables from `agui.provider` (`kind: anthropic`) settings.
    #[must_use]
    pub fn from_settings(s: &AnthropicSettings) -> Self {
        let d = Self::default();
        Self {
            max_tokens: s.max_tokens.filter(|n| *n > 0).unwrap_or(d.max_tokens),
            thinking: s.thinking,
            thinking_display: s.thinking_display,
            effort: s.effort,
            cache: s.cache,
            cache_ttl: s.cache_ttl,
            api_version: s
                .api_version
                .clone()
                .filter(|v| !v.trim().is_empty())
                .unwrap_or(d.api_version),
            workspace_id: s.workspace_id.clone().filter(|w| !w.trim().is_empty()),
            max_retries: s.max_retries.unwrap_or(d.max_retries),
            ..d
        }
    }
}

/// Provider for the native Anthropic Messages API.
pub struct AnthropicProvider {
    api_key: String,
    base_url: String,
    model: String,
    client: reqwest013::Client,
    config: AnthropicConfig,
    /// `output_config.format` (structured output), set by `set_response_format`.
    response_format: Option<Value>,
    extra_body: Map<String, Value>,
}

impl AnthropicProvider {
    /// A provider with default tunables. `base_url` defaults to
    /// [`ANTHROPIC_BASE_URL`].
    #[must_use]
    pub fn new(
        api_key: impl Into<String>,
        base_url: Option<String>,
        model: impl Into<String>,
    ) -> Self {
        Self::with_config(api_key, base_url, model, AnthropicConfig::default())
    }

    /// A provider with explicit tunables.
    #[must_use]
    pub fn with_config(
        api_key: impl Into<String>,
        base_url: Option<String>,
        model: impl Into<String>,
        config: AnthropicConfig,
    ) -> Self {
        crate::tls_provider::ensure_ring_provider();
        let client = reqwest013::Client::builder()
            .connect_timeout(config.connect_timeout)
            .build()
            .unwrap_or_default();
        Self {
            api_key: api_key.into(),
            base_url: base_url
                .filter(|u| !u.trim().is_empty())
                .unwrap_or_else(|| ANTHROPIC_BASE_URL.to_string()),
            model: model.into(),
            client,
            config,
            response_format: None,
            extra_body: Map::new(),
        }
    }

    /// Build from `agui.provider`: the key, base URL and options come from the
    /// same config the other kinds read, so a copy of the app context with a
    /// different `api_key` yields a provider with that key.
    #[must_use]
    pub fn from_config(cfg: &ProviderConfig, model: impl Into<String>) -> Self {
        let settings = cfg.settings();
        let config = match cfg {
            ProviderConfig::Anthropic(a) => AnthropicConfig::from_settings(a),
            _ => AnthropicConfig::default(),
        };
        Self::with_config(
            settings.api_key.clone(),
            settings.base_url.clone(),
            model,
            config,
        )
    }

    fn endpoint(&self) -> String {
        format!("{}/v1/messages", self.base_url.trim_end_matches('/'))
    }

    fn cache_control(&self) -> Option<Value> {
        self.config
            .cache
            .then(|| cache_control(self.config.cache_ttl))
    }

    /// The request body for a streaming turn.
    #[cfg(test)]
    fn build_body(&self, system: &str, history: &[ChatMessage], tools: &[ToolSpec]) -> Value {
        self.build_request(system, history, tools).0
    }

    /// The request body for a streaming turn, and the index that maps the
    /// citations of its response back to the documents it carries.
    fn build_request(
        &self,
        system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
    ) -> (Value, CitationIndex) {
        let cache = self.cache_control();
        let (messages, index) = messages_to_anthropic_indexed(history, cache.as_ref());
        let mut body = json!({
            "model": self.model,
            "max_tokens": self.config.max_tokens,
            "stream": true,
            "messages": messages,
        });
        if let Some(system) = system_to_anthropic(system, cache.as_ref()) {
            body["system"] = system;
        }
        if !tools.is_empty() {
            body["tools"] = Value::Array(tools_to_anthropic(tools));
        }
        if self.config.thinking.is_some() || self.config.thinking_display.is_some() {
            let mut thinking = json!({ "type": "adaptive" });
            if let Some(display) = self.config.thinking_display {
                thinking["display"] = json!(match display {
                    AnthropicThinkingDisplay::Summarized => "summarized",
                    AnthropicThinkingDisplay::Omitted => "omitted",
                });
            }
            body["thinking"] = thinking;
        }
        let mut output_config = Map::new();
        if let Some(effort) = self.config.effort {
            output_config.insert(
                "effort".to_string(),
                json!(match effort {
                    AnthropicEffort::Low => "low",
                    AnthropicEffort::Medium => "medium",
                    AnthropicEffort::High => "high",
                    AnthropicEffort::Xhigh => "xhigh",
                    AnthropicEffort::Max => "max",
                }),
            );
        }
        if let Some(format) = &self.response_format {
            output_config.insert("format".to_string(), format.clone());
        }
        if !output_config.is_empty() {
            body["output_config"] = Value::Object(output_config);
        }
        for (key, value) in &self.extra_body {
            if !RESERVED_BODY_FIELDS.contains(&key.as_str()) {
                body[key.as_str()] = value.clone();
            }
        }
        (body, index)
    }

    fn prepare(&self, body: &Value) -> reqwest013::RequestBuilder {
        let req = self
            .client
            .post(self.endpoint())
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", &self.config.api_version)
            .header(reqwest013::header::CONTENT_TYPE, "application/json");
        let req = match &self.config.workspace_id {
            Some(w) => req.header("anthropic-workspace-id", w),
            None => req,
        };
        req.body(body.to_string())
    }
}

/// `cache_control` for a breakpoint.
fn cache_control(ttl: Option<AnthropicCacheTtl>) -> Value {
    match ttl {
        Some(AnthropicCacheTtl::OneHour) => json!({ "type": "ephemeral", "ttl": "1h" }),
        Some(AnthropicCacheTtl::FiveMinutes) => json!({ "type": "ephemeral", "ttl": "5m" }),
        None => json!({ "type": "ephemeral" }),
    }
}

// ---------------------------------------------------------------------------
// Request mapping
// ---------------------------------------------------------------------------

/// The top-level `system` value: one text block, carrying the cache breakpoint
/// (which caches the tools too, since they render before the system prompt).
/// `None` for an empty prompt.
pub(crate) fn system_to_anthropic(system: &str, cache: Option<&Value>) -> Option<Value> {
    if system.is_empty() {
        return None;
    }
    let mut block = json!({ "type": "text", "text": system });
    if let Some(cache) = cache {
        block["cache_control"] = cache.clone();
    }
    Some(Value::Array(vec![block]))
}

/// Tool definitions as `name` / `description` / `input_schema`, sorted by name
/// so the (cached) prefix is the same on every request whatever order the
/// executor lists its tools in.
pub(crate) fn tools_to_anthropic(tools: &[ToolSpec]) -> Vec<Value> {
    let mut sorted: Vec<&ToolSpec> = tools.iter().collect();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    sorted
        .into_iter()
        .map(|t| {
            let mut schema = match &t.parameters {
                Value::Object(map) => map.clone(),
                _ => Map::new(),
            };
            schema
                .entry("type".to_string())
                .or_insert_with(|| json!("object"));
            json!({
                "name": t.name,
                "description": t.description,
                "input_schema": Value::Object(schema),
            })
        })
        .collect()
}

/// An Anthropic message under construction.
struct Msg {
    role: &'static str,
    blocks: Vec<Value>,
}

/// Map the run-loop history to Anthropic `messages`.
///
/// Consecutive messages of one role are merged (all results of a parallel tool
/// call land in one user message, `tool_result` blocks first). A `tool_use`
/// with no result in the history (for example a run that died mid-tool) gets
/// an error result, and a result with no matching `tool_use` is dropped, since
/// the API rejects both. `cache` places the breakpoints on the last block of the
/// last message and of the last message of the previous request.
#[cfg(test)]
pub(crate) fn messages_to_anthropic(history: &[ChatMessage], cache: Option<&Value>) -> Vec<Value> {
    messages_to_anthropic_indexed(history, cache).0
}

/// [`messages_to_anthropic`] plus the [`CitationIndex`] of the request's
/// documents and search results (in the order the API counts them), and with
/// citations enabled on all of them when any has them (the API takes all or
/// none).
pub(crate) fn messages_to_anthropic_indexed(
    history: &[ChatMessage],
    cache: Option<&Value>,
) -> (Vec<Value>, CitationIndex) {
    let mut msgs: Vec<Msg> = Vec::with_capacity(history.len());
    for m in history {
        let (role, blocks) = match m.role.as_str() {
            "assistant" => ("assistant", assistant_blocks(m)),
            "tool" => ("user", vec![tool_result_block(m)]),
            _ => ("user", content_blocks(&m.content)),
        };
        push_merged(&mut msgs, role, blocks);
    }
    repair_tool_pairs(&mut msgs);

    let mut out: Vec<Value> = msgs
        .into_iter()
        .map(|m| json!({ "role": m.role, "content": m.blocks }))
        .collect();
    if let Some(cache) = cache {
        // Last message (this request's write), and the last message of the
        // previous request (its read point): the turn adds an assistant message
        // and a user message, so that is three from the end. Without the second
        // a long parallel tool turn could push the prior entry out of the
        // 20-block lookback.
        let n = out.len();
        mark_cache(&mut out, n.checked_sub(1), cache);
        if n >= 3 && out[n - 3]["role"] == "user" {
            mark_cache(&mut out, Some(n - 3), cache);
        }
    }
    let index = finish_documents(&mut out);
    (out, index)
}

/// Tag key carrying a part's app `reference` through block assembly; removed
/// by [`finish_documents`] before the request is sent.
const REF_TAG: &str = "_ref";

/// The Messages API block for a part, tagged with its reference.
fn part_block(part: &ContentPart) -> Option<Value> {
    let mut block = part.to_anthropic()?;
    if let Some(r) = part.reference() {
        block[REF_TAG] = json!(r);
    }
    Some(block)
}

/// Call `f` on every content block of every message, including the blocks
/// inside a `tool_result`.
fn for_each_block(messages: &mut [Value], f: &mut impl FnMut(&mut Value)) {
    for m in messages {
        let Some(blocks) = m["content"].as_array_mut() else {
            continue;
        };
        for b in blocks {
            f(b);
            if b["type"] == "tool_result"
                && let Some(inner) = b["content"].as_array_mut()
            {
                for ib in inner {
                    f(ib);
                }
            }
        }
    }
}

fn is_citable(b: &Value) -> bool {
    matches!(
        b.get("type").and_then(Value::as_str),
        Some("document" | "search_result")
    )
}

/// Strip reference tags, build the citation index in request order, and make
/// `citations` all-or-none across documents and search results.
fn finish_documents(messages: &mut [Value]) -> CitationIndex {
    let mut any_enabled = false;
    for_each_block(messages, &mut |b| {
        if is_citable(b) && b["citations"]["enabled"] == true {
            any_enabled = true;
        }
    });
    let mut index = CitationIndex::default();
    for_each_block(messages, &mut |b| {
        if !is_citable(b) {
            return;
        }
        let entry = IndexEntry {
            title: b.get("title").and_then(Value::as_str).map(str::to_string),
            reference: b.get(REF_TAG).and_then(Value::as_str).map(str::to_string),
        };
        if let Some(obj) = b.as_object_mut() {
            obj.remove(REF_TAG);
        }
        if any_enabled {
            b["citations"] = json!({ "enabled": true });
        }
        if b["type"] == "document" {
            index.documents.push(entry);
        } else {
            index.search_results.push(entry);
        }
    });
    index
}

fn push_merged(msgs: &mut Vec<Msg>, role: &'static str, blocks: Vec<Value>) {
    if blocks.is_empty() {
        return;
    }
    match msgs.last_mut() {
        Some(last) if last.role == role => last.blocks.extend(blocks),
        _ => msgs.push(Msg { role, blocks }),
    }
}

/// Put `cache_control` on the last block of `out[idx]`, unless that block
/// cannot carry one (thinking blocks).
fn mark_cache(out: &mut [Value], idx: Option<usize>, cache: &Value) {
    let Some(idx) = idx else { return };
    let Some(blocks) = out[idx]["content"].as_array_mut() else {
        return;
    };
    if let Some(last) = blocks.last_mut()
        && !matches!(
            last.get("type").and_then(Value::as_str),
            Some("thinking" | "redacted_thinking")
        )
    {
        last["cache_control"] = cache.clone();
    }
}

fn assistant_blocks(m: &ChatMessage) -> Vec<Value> {
    // The model's own blocks, exactly as received: required for thinking.
    if let Some(Value::Array(raw)) = &m.raw_content {
        return raw.clone();
    }
    let mut blocks = Vec::new();
    if !m.content.is_empty() {
        blocks.push(json!({ "type": "text", "text": m.content }));
    }
    for call in &m.tool_calls {
        blocks.push(json!({
            "type": "tool_use",
            "id": call.id,
            "name": call.name,
            "input": call.arguments,
        }));
    }
    blocks
}

fn tool_result_block(m: &ChatMessage) -> Value {
    // Rich results (documents, images, search results) go as content blocks;
    // `tool_result.content` accepts `text`, `image`, `document` and
    // `search_result`. Plain results stay a string.
    let content = if m.content_parts.is_empty() {
        json!(m.content)
    } else {
        let mut blocks = Vec::new();
        if !m.content.is_empty() {
            blocks.push(json!({ "type": "text", "text": m.content }));
        }
        blocks.extend(m.content_parts.iter().filter_map(part_block));
        if blocks.is_empty() {
            json!("")
        } else {
            Value::Array(blocks)
        }
    };
    let mut block = json!({
        "type": "tool_result",
        "tool_use_id": m.tool_call_id.clone().unwrap_or_default(),
        "content": content,
    });
    if m.is_error {
        block["is_error"] = json!(true);
    }
    block
}

/// A user message's content as blocks: plain text, or the OpenAI-style
/// multimodal parts [`multimodal_content`](crate::agui::provider::multimodal_content)
/// builds, converted.
fn content_blocks(content: &str) -> Vec<Value> {
    match content_value(content) {
        Value::Array(parts) => parts.iter().filter_map(convert_part).collect(),
        _ if content.is_empty() => Vec::new(),
        _ => vec![json!({ "type": "text", "text": content })],
    }
}

/// One OpenAI-style content part as an Anthropic block. Parts that are already
/// Anthropic blocks (`image`, `document`, ...) pass through.
fn convert_part(part: &Value) -> Option<Value> {
    match part.get("type").and_then(Value::as_str)? {
        "text" => {
            let text = part.get("text").and_then(Value::as_str)?;
            (!text.is_empty()).then(|| json!({ "type": "text", "text": text }))
        }
        "image_url" => {
            let url = part
                .get("image_url")
                .and_then(|u| u.get("url").or(Some(u)))
                .and_then(Value::as_str)?;
            Some(json!({ "type": "image", "source": url_source(url) }))
        }
        "file" => {
            let file = part.get("file")?;
            if let Some(id) = file.get("file_id").and_then(Value::as_str) {
                return Some(json!({
                    "type": "document",
                    "source": { "type": "file", "file_id": id },
                }));
            }
            let data = file.get("file_data").and_then(Value::as_str)?;
            let (media_type, b64) = split_data_url(data)?;
            Some(json!({
                "type": "document",
                "source": { "type": "base64", "media_type": media_type, "data": b64 },
            }))
        }
        // This crate's own typed parts and raw Messages API blocks. A block it
        // does not model (a `content`-source document) passes through as is.
        "document" | "image" | "search_result" => match ContentPart::from_value(part) {
            Some(p) => part_block(&p),
            None => Some(part.clone()),
        },
        _ => Some(part.clone()),
    }
}

fn url_source(url: &str) -> Value {
    match split_data_url(url) {
        Some((media_type, data)) => {
            json!({ "type": "base64", "media_type": media_type, "data": data })
        }
        None => json!({ "type": "url", "url": url }),
    }
}

/// `data:<media type>;base64,<data>` into (media type, data).
fn split_data_url(url: &str) -> Option<(&str, &str)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let media_type = meta.strip_suffix(";base64")?;
    Some((media_type, data))
}

/// The ids of a message's `tool_use` blocks.
fn tool_use_ids(msg: &Msg) -> Vec<String> {
    msg.blocks
        .iter()
        .filter(|b| b["type"] == "tool_use")
        .filter_map(|b| b["id"].as_str().map(str::to_string))
        .collect()
}

/// Make every `tool_use` answered by exactly one `tool_result` in the next
/// user message (see [`messages_to_anthropic`]).
fn repair_tool_pairs(msgs: &mut Vec<Msg>) {
    let mut i = 0;
    while i < msgs.len() {
        if msgs[i].role == "user" {
            // Drop results the previous assistant message did not ask for, and
            // put the rest first (the API wants `tool_result` blocks leading).
            let declared: BTreeSet<String> = i
                .checked_sub(1)
                .filter(|p| msgs[*p].role == "assistant")
                .map(|p| tool_use_ids(&msgs[p]).into_iter().collect())
                .unwrap_or_default();
            let before = msgs[i].blocks.len();
            msgs[i].blocks.retain(|b| {
                b["type"] != "tool_result"
                    || b["tool_use_id"]
                        .as_str()
                        .is_some_and(|id| declared.contains(id))
            });
            if msgs[i].blocks.len() != before {
                warn!(target: "loco_rs::agui", "dropped tool_result blocks with no matching tool_use");
            }
            msgs[i].blocks.sort_by_key(|b| b["type"] != "tool_result");
        } else {
            let ids = tool_use_ids(&msgs[i]);
            if !ids.is_empty() {
                if msgs.get(i + 1).is_none_or(|m| m.role != "user") {
                    msgs.insert(
                        i + 1,
                        Msg {
                            role: "user",
                            blocks: Vec::new(),
                        },
                    );
                }
                let answered: BTreeSet<&str> = msgs[i + 1]
                    .blocks
                    .iter()
                    .filter(|b| b["type"] == "tool_result")
                    .filter_map(|b| b["tool_use_id"].as_str())
                    .collect();
                let missing: Vec<Value> = ids
                    .iter()
                    .filter(|id| !answered.contains(id.as_str()))
                    .map(|id| {
                        warn!(target: "loco_rs::agui", tool_use_id = %id, "tool_use without a result in history; sending an error result");
                        json!({
                            "type": "tool_result",
                            "tool_use_id": id,
                            "content": "No result was recorded for this tool call.",
                            "is_error": true,
                        })
                    })
                    .collect();
                msgs[i + 1].blocks.splice(0..0, missing);
            }
        }
        i += 1;
    }
    msgs.retain(|m| !m.blocks.is_empty());
}

// ---------------------------------------------------------------------------
// Streaming
// ---------------------------------------------------------------------------

/// One streamed content block, kept as the JSON the API will want back.
struct Block {
    /// The block as received at `content_block_start`, with deltas applied.
    value: Value,
    /// Accumulated `input_json_delta` text (tool_use blocks).
    partial_json: String,
    /// Position among this turn's tool calls (tool_use blocks).
    tool_index: Option<usize>,
}

/// Assembles Anthropic SSE events into [`AgentDelta`]s and a [`TurnOutcome`].
///
/// Feed it each event's `data:` JSON with [`ingest`](Self::ingest); call
/// [`done_delta`](Self::done_delta) and [`into_outcome`](Self::into_outcome)
/// when the stream ends. Network-free, so it is tested against recorded SSE.
#[derive(Default)]
pub struct AnthropicStreamAssembler {
    blocks: std::collections::BTreeMap<usize, Block>,
    tool_calls: usize,
    usage: Usage,
    stop_reason: Option<String>,
    stop_details: Option<Value>,
    stopped: bool,
    /// Maps a citation's document index back to the request's document.
    index: CitationIndex,
}

impl AnthropicStreamAssembler {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// An assembler that resolves citations against `index` (the documents of
    /// the request whose response it assembles).
    #[must_use]
    pub fn with_index(index: CitationIndex) -> Self {
        Self {
            index,
            ..Self::default()
        }
    }

    /// Ingest one parsed event, returning the deltas it produced.
    ///
    /// # Errors
    /// An `error` event ends the turn: its type and message are returned.
    pub fn ingest(&mut self, event: &Value) -> Result<Vec<AgentDelta>> {
        let mut deltas = Vec::new();
        match event.get("type").and_then(Value::as_str) {
            Some("message_start") => {
                if let Some(usage) = event.get("message").and_then(|m| m.get("usage")) {
                    self.merge_usage(usage);
                }
            }
            Some("content_block_start") => self.block_start(event, &mut deltas),
            Some("content_block_delta") => self.block_delta(event, &mut deltas),
            Some("content_block_stop") => self.block_stop(event, &mut deltas),
            Some("message_delta") => {
                if let Some(delta) = event.get("delta") {
                    if let Some(reason) = delta.get("stop_reason").and_then(Value::as_str) {
                        self.stop_reason = Some(reason.to_string());
                    }
                    if let Some(details) = delta.get("stop_details").filter(|d| !d.is_null()) {
                        self.stop_details = Some(details.clone());
                    }
                }
                if let Some(usage) = event.get("usage") {
                    self.merge_usage(usage);
                    deltas.push(AgentDelta::Usage(self.usage.clone()));
                }
            }
            Some("message_stop") => self.stopped = true,
            Some("error") => {
                let error = event.get("error").unwrap_or(event);
                let kind = error
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown_error");
                let message = error.get("message").and_then(Value::as_str).unwrap_or("");
                return Err(Error::Message(format!(
                    "anthropic stream error ({kind}): {message}"
                )));
            }
            // `ping` and event types added later.
            _ => {}
        }
        Ok(deltas)
    }

    /// Token counts are cumulative: later events carry the running totals, and
    /// a field an event omits keeps its earlier value.
    fn merge_usage(&mut self, usage: &Value) {
        let get = |key: &str| usage.get(key).and_then(Value::as_i64);
        if let Some(n) = get("input_tokens") {
            self.usage.input_tokens = n;
        }
        if let Some(n) = get("output_tokens") {
            self.usage.output_tokens = n;
        }
        if let Some(n) = get("cache_read_input_tokens") {
            self.usage.cached_tokens = n;
        }
        if let Some(n) = get("cache_creation_input_tokens") {
            self.usage.cache_write_tokens = n;
        }
    }

    fn block_start(&mut self, event: &Value, deltas: &mut Vec<AgentDelta>) {
        let Some(index) = event_index(event) else {
            return;
        };
        let Some(value) = event.get("content_block").cloned() else {
            return;
        };
        // A text block that arrives whole (not built up by deltas) already
        // carries its citations.
        if let Some(list) = value.get("citations").and_then(Value::as_array) {
            deltas.extend(
                list.iter()
                    .filter_map(|raw| self.index.citation(raw))
                    .map(AgentDelta::Citation),
            );
        }
        let mut tool_index = None;
        if value["type"] == "tool_use" {
            let i = self.tool_calls;
            self.tool_calls += 1;
            tool_index = Some(i);
            deltas.push(AgentDelta::ToolCallStart {
                index: i,
                id: value["id"].as_str().unwrap_or_default().to_string(),
                name: value["name"].as_str().unwrap_or_default().to_string(),
            });
        }
        self.blocks.insert(
            index,
            Block {
                value,
                partial_json: String::new(),
                tool_index,
            },
        );
    }

    fn block_delta(&mut self, event: &Value, deltas: &mut Vec<AgentDelta>) {
        let Some(block) = event_index(event).and_then(|i| self.blocks.get_mut(&i)) else {
            return;
        };
        let Some(delta) = event.get("delta") else {
            return;
        };
        match delta.get("type").and_then(Value::as_str) {
            Some("text_delta") => {
                let text = delta
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                append_str(&mut block.value, "text", text);
                if !text.is_empty() {
                    deltas.push(AgentDelta::TextDelta(text.to_string()));
                }
            }
            Some("thinking_delta") => {
                let text = delta
                    .get("thinking")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                append_str(&mut block.value, "thinking", text);
                if !text.is_empty() {
                    deltas.push(AgentDelta::ReasoningDelta(text.to_string()));
                }
            }
            Some("signature_delta") => {
                let sig = delta
                    .get("signature")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                append_str(&mut block.value, "signature", sig);
            }
            Some("input_json_delta") => {
                let part = delta
                    .get("partial_json")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                block.partial_json.push_str(part);
                if let Some(index) = block.tool_index
                    && !part.is_empty()
                {
                    deltas.push(AgentDelta::ToolCallArgsDelta {
                        index,
                        delta: part.to_string(),
                    });
                }
            }
            // A citation is kept on the block (so a replayed assistant message is
            // unchanged) and surfaced, resolved to the cited document's reference.
            Some("citations_delta") => {
                if let Some(raw) = delta.get("citation") {
                    if let Value::Object(map) = &mut block.value {
                        match map.get_mut("citations") {
                            Some(Value::Array(list)) => list.push(raw.clone()),
                            _ => {
                                map.insert("citations".to_string(), json!([raw]));
                            }
                        }
                    }
                    if let Some(citation) = self.index.citation(raw) {
                        deltas.push(AgentDelta::Citation(citation));
                    }
                }
            }
            // Delta types added later do not change what we replay.
            _ => {}
        }
    }

    fn block_stop(&mut self, event: &Value, deltas: &mut Vec<AgentDelta>) {
        let Some(block) = event_index(event).and_then(|i| self.blocks.get_mut(&i)) else {
            return;
        };
        if let Some(index) = block.tool_index {
            block.value["input"] = parse_args(&block.partial_json);
            deltas.push(AgentDelta::ToolCallEnd { index });
        }
    }

    /// The terminal `Done` delta, with the finish reason in the runtime's
    /// vocabulary (`stop`, `tool_calls`, `length`) plus `refusal` and
    /// `pause_turn`. Send it before [`into_outcome`](Self::into_outcome).
    #[must_use]
    pub fn done_delta(&self) -> AgentDelta {
        let finish_reason = match self.stop_reason.as_deref() {
            None | Some("end_turn" | "stop_sequence") => "stop",
            Some("tool_use") => "tool_calls",
            Some("max_tokens" | "model_context_window_exceeded") => "length",
            Some(other) => other,
        };
        AgentDelta::Done {
            finish_reason: finish_reason.to_string(),
        }
    }

    /// Consume the assembler into a [`TurnOutcome`].
    ///
    /// # Errors
    /// - the stream ended before `message_stop`;
    /// - the model refused (`stop_reason: "refusal"`): the error names the
    ///   category and explanation, and no tool call from the turn is returned,
    ///   so none is run;
    /// - the output hit `max_tokens` in the middle of a tool call.
    pub fn into_outcome(self) -> Result<TurnOutcome> {
        let Self {
            blocks,
            usage,
            stop_reason,
            stop_details,
            stopped,
            ..
        } = self;
        if stop_reason.as_deref() == Some("refusal") {
            let detail = |key: &str| {
                stop_details
                    .as_ref()
                    .and_then(|d| d.get(key))
                    .and_then(Value::as_str)
                    .map(str::to_string)
            };
            let mut msg = "the model refused to answer (stop_reason: refusal".to_string();
            if let Some(category) = detail("category") {
                msg.push_str(&format!(", category: {category}"));
            }
            msg.push(')');
            if let Some(explanation) = detail("explanation") {
                msg.push_str(&format!(": {explanation}"));
            }
            return Err(Error::Message(msg));
        }
        if !stopped || stop_reason.is_none() {
            return Err(Error::string(
                "anthropic stream ended before message_stop (incomplete response)",
            ));
        }
        if stop_reason.as_deref() == Some("pause_turn") {
            warn!(target: "loco_rs::agui", "anthropic returned pause_turn (server tools are not used here); treating the turn as complete");
        }

        let mut text = String::new();
        let mut calls = Vec::new();
        let mut raw = Vec::with_capacity(blocks.len());
        for block in blocks.into_values() {
            match block.value["type"].as_str() {
                Some("text") => text.push_str(block.value["text"].as_str().unwrap_or_default()),
                Some("tool_use") => calls.push(ToolCallReq {
                    id: block.value["id"].as_str().unwrap_or_default().to_string(),
                    name: block.value["name"].as_str().unwrap_or_default().to_string(),
                    arguments: block.value["input"].clone(),
                }),
                _ => {}
            }
            raw.push(block.value);
        }
        if calls.is_empty() {
            return Ok(TurnOutcome::Final { text, usage });
        }
        if stop_reason.as_deref() == Some("max_tokens") {
            return Err(Error::string(
                "anthropic response hit max_tokens in the middle of a tool call; raise `max_tokens`",
            ));
        }
        Ok(TurnOutcome::Tools {
            calls,
            usage,
            partial_text: text,
            raw_content: Some(Value::Array(raw)),
        })
    }
}

fn event_index(event: &Value) -> Option<usize> {
    event
        .get("index")
        .and_then(Value::as_u64)
        .and_then(|i| usize::try_from(i).ok())
}

/// Append `s` to the string field `key` of a block (creating it if absent).
fn append_str(block: &mut Value, key: &str, s: &str) {
    if let Value::Object(map) = block {
        match map.get_mut(key) {
            Some(Value::String(existing)) => existing.push_str(s),
            _ => {
                map.insert(key.to_string(), Value::String(s.to_string()));
            }
        }
    }
}

/// Decode the SSE lines completed by `chunk` (buffering a trailing partial line
/// in `buf`) into assembler deltas. Only `data:` lines carry JSON; the `event:`
/// line repeats the JSON's `type`.
fn process_chunk(
    assembler: &mut AnthropicStreamAssembler,
    buf: &mut Vec<u8>,
    chunk: &[u8],
) -> Result<Vec<AgentDelta>> {
    buf.extend_from_slice(chunk);
    let mut deltas = Vec::new();
    for line in drain_lines(buf) {
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let Ok(event) = serde_json::from_str::<Value>(data.trim()) else {
            continue;
        };
        deltas.extend(assembler.ingest(&event)?);
    }
    Ok(deltas)
}

#[async_trait::async_trait]
impl Provider for AnthropicProvider {
    fn model_id(&self) -> String {
        self.model.clone()
    }

    fn provider_name(&self) -> String {
        "anthropic".to_string()
    }

    /// Structured output: `output_config.format` with a JSON schema.
    fn set_response_format(&mut self, schema: Value) {
        self.response_format = Some(json!({ "type": "json_schema", "schema": schema }));
    }

    fn set_extra_body(&mut self, extra: Value) {
        match extra {
            Value::Object(mut map) => {
                for key in REMOVED_SAMPLING_FIELDS {
                    if map.remove(key).is_some() {
                        warn!(target: "loco_rs::agui", field = key, "the Messages API rejects sampling parameters; dropped from the extra body");
                    }
                }
                self.extra_body = map;
            }
            other => {
                warn!(target: "loco_rs::agui", body = %other, "extra request body is not an object; ignored");
            }
        }
    }

    async fn run_turn(
        &self,
        system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
    ) -> Result<TurnOutcome> {
        // One code path: stream (no request timeout to trip on a long turn) and
        // discard the deltas.
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let turn = async {
            let outcome = self.stream_turn(system, history, tools, &tx).await;
            drop(tx);
            outcome
        };
        let drain = async { while rx.recv().await.is_some() {} };
        let (outcome, ()) = tokio::join!(turn, drain);
        outcome
    }

    async fn stream_turn(
        &self,
        system: &str,
        history: &[ChatMessage],
        tools: &[ToolSpec],
        tx: &tokio::sync::mpsc::Sender<AgentDelta>,
    ) -> Result<TurnOutcome> {
        use futures_util::StreamExt;

        let (body, index) = self.build_request(system, history, tools);
        let resp = send_with_retry(&self.model, true, self.config.max_retries, || {
            self.prepare(&body)
        })
        .await?;

        let mut assembler = AnthropicStreamAssembler::with_index(index);
        let mut stream = resp.bytes_stream();
        let mut buf: Vec<u8> = Vec::new();

        loop {
            let next = tokio::time::timeout(self.config.idle_timeout, stream.next()).await;
            let chunk = match next {
                Ok(Some(chunk)) => {
                    chunk.map_err(|e| Error::Message(format!("provider stream error: {e}")))?
                }
                Ok(None) => break,
                Err(_) => {
                    return Err(Error::Message(format!(
                        "provider stream idle for {}s",
                        self.config.idle_timeout.as_secs()
                    )))
                }
            };
            for delta in process_chunk(&mut assembler, &mut buf, &chunk)? {
                // A send error means the receiver was dropped: abort.
                tx.send(delta)
                    .await
                    .map_err(|_| Error::string("event receiver dropped (client disconnected)"))?;
            }
        }

        let _ = tx.send(assembler.done_delta()).await;
        let outcome = assembler.into_outcome()?;
        debug!(target: "loco_rs::agui", usage = ?outcome_usage(&outcome), "provider stream done");
        Ok(outcome)
    }
}

#[cfg(all(test, feature = "agui"))]
mod tests {
    use super::*;

    fn cc() -> Value {
        json!({ "type": "ephemeral" })
    }

    fn call(id: &str, name: &str, args: Value) -> ToolCallReq {
        ToolCallReq {
            id: id.into(),
            name: name.into(),
            arguments: args,
        }
    }

    fn assistant_calls(text: &str, calls: Vec<ToolCallReq>) -> ChatMessage {
        ChatMessage {
            role: "assistant".into(),
            content: text.into(),
            tool_calls: calls,
            tool_call_id: None,
            is_error: false,
            raw_content: None,
            content_parts: Vec::new(),
        }
    }

    fn spec(name: &str) -> ToolSpec {
        ToolSpec {
            name: name.into(),
            description: format!("{name} tool"),
            parameters: json!({ "type": "object", "properties": { "q": { "type": "string" } } }),
            kind: crate::agui::provider::ToolKind::Read,
        }
    }

    fn provider() -> AnthropicProvider {
        AnthropicProvider::new("sk-test", None, "claude-sonnet-5-5")
    }

    // ---- request building ------------------------------------------------

    #[test]
    fn system_is_a_top_level_block_array_with_the_breakpoint() {
        let body = provider().build_body("be brief", &[ChatMessage::text("user", "hi")], &[]);
        assert_eq!(
            body["system"],
            json!([{ "type": "text", "text": "be brief", "cache_control": cc() }])
        );
        assert_eq!(body["model"], "claude-sonnet-5-5");
        assert_eq!(body["stream"], true);
        assert_eq!(body["max_tokens"], DEFAULT_MAX_TOKENS);
        // No system role message, no tools, no sampling parameters.
        assert!(body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|m| m["role"] != "system"));
        for field in [
            "tools",
            "tool_choice",
            "temperature",
            "top_p",
            "top_k",
            "thinking",
        ] {
            assert!(body.get(field).is_none(), "{field} must not be sent");
        }
        let empty = provider().build_body("", &[ChatMessage::text("user", "hi")], &[]);
        assert!(empty.get("system").is_none());
    }

    #[test]
    fn tools_use_input_schema_and_are_sorted() {
        let tools = tools_to_anthropic(&[spec("zeta"), spec("alpha")]);
        assert_eq!(tools[0]["name"], "alpha");
        assert_eq!(tools[1]["name"], "zeta");
        assert_eq!(tools[0]["description"], "alpha tool");
        assert_eq!(tools[0]["input_schema"]["type"], "object");
        assert!(tools[0].get("parameters").is_none() && tools[0].get("type").is_none());
        // A schema with no `type` still reaches the API as an object schema.
        let mut bare = spec("bare");
        bare.parameters = Value::Null;
        assert_eq!(
            tools_to_anthropic(&[bare])[0]["input_schema"],
            json!({ "type": "object" })
        );
    }

    #[test]
    fn history_maps_tool_use_and_one_user_message_of_results() {
        let history = vec![
            ChatMessage::text("user", "weather in two cities"),
            assistant_calls(
                "checking",
                vec![
                    call("t1", "weather", json!({ "city": "Paris" })),
                    call("t2", "weather", json!({ "city": "Rome" })),
                ],
            ),
            ChatMessage::tool_result("t1", "sunny"),
            ChatMessage::tool_result_with_status("t2", "{\"error\":\"timeout\"}", "error"),
        ];
        let msgs = messages_to_anthropic(&history, None);
        assert_eq!(msgs.len(), 3, "both results share one user message");
        assert_eq!(
            msgs[1],
            json!({ "role": "assistant", "content": [
                { "type": "text", "text": "checking" },
                { "type": "tool_use", "id": "t1", "name": "weather", "input": { "city": "Paris" } },
                { "type": "tool_use", "id": "t2", "name": "weather", "input": { "city": "Rome" } },
            ]})
        );
        assert_eq!(
            msgs[2],
            json!({ "role": "user", "content": [
                { "type": "tool_result", "tool_use_id": "t1", "content": "sunny" },
                { "type": "tool_result", "tool_use_id": "t2", "content": "{\"error\":\"timeout\"}", "is_error": true },
            ]})
        );
    }

    #[test]
    fn tool_results_lead_a_following_user_message_and_alternation_holds() {
        let history = vec![
            ChatMessage::text("user", "go"),
            assistant_calls("", vec![call("t1", "x", json!({}))]),
            ChatMessage::tool_result("t1", "ok"),
            ChatMessage::text("user", "and then?"),
        ];
        let msgs = messages_to_anthropic(&history, None);
        let roles: Vec<_> = msgs.iter().map(|m| m["role"].as_str().unwrap()).collect();
        assert_eq!(roles, ["user", "assistant", "user"]);
        let last = msgs[2]["content"].as_array().unwrap();
        assert_eq!(last[0]["type"], "tool_result");
        assert_eq!(last[1], json!({ "type": "text", "text": "and then?" }));
    }

    #[test]
    fn unanswered_tool_use_gets_an_error_result_and_orphans_are_dropped() {
        let history = vec![
            ChatMessage::text("user", "go"),
            assistant_calls(
                "",
                vec![call("t1", "x", json!({})), call("t2", "x", json!({}))],
            ),
            ChatMessage::tool_result("t1", "ok"),
            ChatMessage::tool_result("ghost", "stale"),
        ];
        let msgs = messages_to_anthropic(&history, None);
        let results = msgs[2]["content"].as_array().unwrap();
        assert_eq!(results.len(), 2);
        let t2 = results.iter().find(|r| r["tool_use_id"] == "t2").unwrap();
        assert_eq!(t2["is_error"], true);
        assert!(results.iter().all(|r| r["tool_use_id"] != "ghost"));

        // A trailing tool_use with no user message after it is answered too.
        let tail = messages_to_anthropic(
            &[
                ChatMessage::text("user", "go"),
                assistant_calls("", vec![call("t9", "x", json!({}))]),
            ],
            None,
        );
        assert_eq!(tail.len(), 3);
        assert_eq!(tail[2]["content"][0]["tool_use_id"], "t9");
    }

    #[test]
    fn empty_text_is_not_sent() {
        let msgs = messages_to_anthropic(
            &[
                ChatMessage::text("user", "hi"),
                ChatMessage::text("assistant", ""),
                ChatMessage::text("user", "again"),
            ],
            None,
        );
        // The empty assistant turn vanishes and the two user turns merge.
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0]["content"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn multimodal_parts_are_converted() {
        let content = crate::agui::provider::content_parts(
            "what is this?",
            [
                json!({ "type": "image_url", "image_url": { "url": "data:image/png;base64,AAAA" } }),
                json!({ "type": "image_url", "image_url": { "url": "https://x.test/a.png" } }),
                json!({ "type": "file", "file": { "filename": "a.pdf", "file_data": "data:application/pdf;base64,BBBB" } }),
            ],
        );
        let msgs = messages_to_anthropic(&[ChatMessage::text("user", &content)], None);
        assert_eq!(
            msgs[0]["content"],
            json!([
                { "type": "text", "text": "what is this?" },
                { "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": "AAAA" } },
                { "type": "image", "source": { "type": "url", "url": "https://x.test/a.png" } },
                { "type": "document", "source": { "type": "base64", "media_type": "application/pdf", "data": "BBBB" } },
            ])
        );
    }

    #[test]
    fn cache_breakpoints_on_system_last_message_and_previous_read_point() {
        let history = vec![
            ChatMessage::text("user", "go"),
            assistant_calls("", vec![call("t1", "x", json!({}))]),
            ChatMessage::tool_result("t1", "one"),
            assistant_calls("", vec![call("t2", "x", json!({}))]),
            ChatMessage::tool_result("t2", "two"),
        ];
        let body = provider().build_body("sys", &history, &[spec("x")]);
        let msgs = body["messages"].as_array().unwrap();
        let marked: Vec<usize> = msgs
            .iter()
            .enumerate()
            .filter(|(_, m)| {
                m["content"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|b| b.get("cache_control").is_some())
            })
            .map(|(i, _)| i)
            .collect();
        // Last message (4) and the previous request's last message (2).
        assert_eq!(marked, [2, 4]);
        // Marker on the last block, not an earlier one.
        assert_eq!(msgs[4]["content"][0]["cache_control"], cc());
        // Total breakpoints stay within the API's limit of 4.
        let total = body.to_string().matches("cache_control").count();
        assert_eq!(total, 3);
        assert!(total <= 4);
    }

    #[test]
    fn cache_can_be_turned_off_and_ttl_set() {
        let config = AnthropicConfig {
            cache: false,
            ..AnthropicConfig::default()
        };
        let p = AnthropicProvider::with_config("k", None, "m", config);
        let body = p.build_body("sys", &[ChatMessage::text("user", "hi")], &[spec("x")]);
        assert!(!body.to_string().contains("cache_control"));

        let config = AnthropicConfig {
            cache_ttl: Some(AnthropicCacheTtl::OneHour),
            ..AnthropicConfig::default()
        };
        let p = AnthropicProvider::with_config("k", None, "m", config);
        let body = p.build_body("sys", &[ChatMessage::text("user", "hi")], &[]);
        assert_eq!(
            body["system"][0]["cache_control"],
            json!({ "type": "ephemeral", "ttl": "1h" })
        );
    }

    #[test]
    fn thinking_effort_and_format_go_in_the_right_places() {
        let config = AnthropicConfig {
            thinking: Some(AnthropicThinking::Adaptive),
            thinking_display: Some(AnthropicThinkingDisplay::Summarized),
            effort: Some(AnthropicEffort::Xhigh),
            max_tokens: 4000,
            ..AnthropicConfig::default()
        };
        let mut p = AnthropicProvider::with_config("k", None, "m", config);
        p.set_response_format(json!({ "type": "object" }));
        p.set_extra_body(
            json!({ "metadata": { "user_id": "u1" }, "temperature": 0.2, "model": "other" }),
        );
        let body = p.build_body("", &[ChatMessage::text("user", "hi")], &[]);
        assert_eq!(
            body["thinking"],
            json!({ "type": "adaptive", "display": "summarized" })
        );
        assert_eq!(body["output_config"]["effort"], "xhigh");
        assert_eq!(
            body["output_config"]["format"],
            json!({ "type": "json_schema", "schema": { "type": "object" } })
        );
        assert_eq!(body["max_tokens"], 4000);
        assert_eq!(body["metadata"]["user_id"], "u1");
        assert_eq!(body["model"], "m", "extra body cannot override the model");
        assert!(
            body.get("temperature").is_none(),
            "sampling params are dropped"
        );
    }

    #[test]
    fn thinking_blocks_round_trip_unchanged() {
        let raw = json!([
            { "type": "thinking", "thinking": "hmm", "signature": "SIG==" },
            { "type": "redacted_thinking", "data": "ENC" },
            { "type": "text", "text": "let me look" },
            { "type": "tool_use", "id": "t1", "name": "x", "input": { "a": 1 } },
        ]);
        let mut assistant =
            assistant_calls("let me look", vec![call("t1", "x", json!({ "a": 1 }))]);
        assistant.raw_content = Some(raw.clone());
        let history = vec![
            ChatMessage::text("user", "go"),
            assistant,
            ChatMessage::tool_result("t1", "ok"),
        ];
        let msgs = messages_to_anthropic(&history, Some(&cc()));
        // Replayed byte-for-byte: no cache marker, no reordering, none dropped.
        assert_eq!(msgs[1]["content"], raw);
        // A raw-content assistant message is not rebuilt from content/tool_calls.
        let mut stale = history[1].clone();
        stale.content = "edited by a guardrail".into();
        let again = messages_to_anthropic(&[history[0].clone(), stale, history[2].clone()], None);
        assert_eq!(again[1]["content"], raw);
    }

    #[test]
    fn cache_marker_skips_a_trailing_thinking_block() {
        let mut m = ChatMessage::text("assistant", "");
        m.raw_content = Some(json!([{ "type": "thinking", "thinking": "", "signature": "S" }]));
        let msgs = messages_to_anthropic(&[ChatMessage::text("user", "hi"), m], Some(&cc()));
        assert!(msgs[1]["content"][0].get("cache_control").is_none());
    }

    #[test]
    fn config_from_settings_applies_defaults_and_overrides() {
        let cfg: ProviderConfig = serde_yaml::from_str(
            "kind: anthropic\napi_key: k\nmax_tokens: 2000\neffort: low\ncache: false\nmax_retries: 5\napi_version: '2026-10-21'\n",
        )
        .unwrap();
        let ProviderConfig::Anthropic(s) = &cfg else {
            panic!()
        };
        let c = AnthropicConfig::from_settings(s);
        assert_eq!(c.max_tokens, 2000);
        assert_eq!(c.effort, Some(AnthropicEffort::Low));
        assert!(!c.cache);
        assert_eq!(c.max_retries, 5);
        let p = AnthropicProvider::from_config(&cfg, "claude-haiku-5-5");
        assert_eq!(p.api_key, "k");
        assert_eq!(p.endpoint(), "https://api.anthropic.com/v1/messages");
        assert_eq!(p.model_id(), "claude-haiku-5-5");
        assert_eq!(p.provider_name(), "anthropic");
        let defaults = AnthropicConfig::from_settings(&AnthropicSettings::default());
        assert_eq!(defaults.max_tokens, DEFAULT_MAX_TOKENS);
        assert!(defaults.cache);
        assert_eq!(defaults.api_version, ANTHROPIC_API_VERSION);
    }

    // ---- SSE parsing -----------------------------------------------------

    /// Recorded stream: text answer with cache usage.
    const SSE_TEXT: &str = r#"event: message_start
data: {"type":"message_start","message":{"id":"msg_01","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":25,"cache_creation_input_tokens":100,"cache_read_input_tokens":2000,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: ping
data: {"type":"ping"}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hello"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" wörld"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":12}}

event: message_stop
data: {"type":"message_stop"}

"#;

    /// Recorded stream: thinking, text, and two tool calls whose JSON arrives
    /// split mid-key and mid-value across deltas.
    const SSE_TOOLS: &str = r#"event: message_start
data: {"type":"message_start","message":{"id":"msg_02","type":"message","role":"assistant","model":"claude-opus-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":300,"cache_creation_input_tokens":0,"cache_read_input_tokens":0,"output_tokens":2}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"Two lookups"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"EqQB"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"Q0A=="}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: content_block_start
data: {"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Checking both."}}

event: content_block_stop
data: {"type":"content_block_stop","index":1}

event: content_block_start
data: {"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_A","name":"weather","input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"ci"}}

event: content_block_delta
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"ty\": \"Par"}}

event: content_block_delta
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"is\"}"}}

event: content_block_stop
data: {"type":"content_block_stop","index":2}

event: content_block_start
data: {"type":"content_block_start","index":3,"content_block":{"type":"tool_use","id":"toolu_B","name":"weather","input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":3,"delta":{"type":"input_json_delta","partial_json":"{\"city\":\"Rome\",\"days\":3}"}}

event: content_block_stop
data: {"type":"content_block_stop","index":3}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":87}}

event: message_stop
data: {"type":"message_stop"}

"#;

    const SSE_REFUSAL: &str = r#"event: message_start
data: {"type":"message_start","message":{"id":"msg_03","type":"message","role":"assistant","content":[],"usage":{"input_tokens":10,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"I can"}}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"refusal","stop_details":{"type":"refusal","category":"cyber","explanation":"blocked by a safeguard"}},"usage":{"output_tokens":4}}

event: message_stop
data: {"type":"message_stop"}

"#;

    const SSE_ERROR: &str = r#"event: message_start
data: {"type":"message_start","message":{"id":"msg_04","type":"message","role":"assistant","content":[],"usage":{"input_tokens":10,"output_tokens":1}}}

event: error
data: {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}

"#;

    /// Feed `sse` to a fresh assembler in chunks of `size` bytes, like the
    /// network would, collecting deltas.
    fn run(sse: &str, size: usize) -> (Vec<AgentDelta>, Result<TurnOutcome>) {
        let mut asm = AnthropicStreamAssembler::new();
        let mut buf = Vec::new();
        let mut deltas = Vec::new();
        for chunk in sse.as_bytes().chunks(size) {
            match process_chunk(&mut asm, &mut buf, chunk) {
                Ok(d) => deltas.extend(d),
                Err(e) => return (deltas, Err(e)),
            }
        }
        deltas.push(asm.done_delta());
        (deltas, asm.into_outcome())
    }

    #[test]
    fn sse_text_with_usage_and_utf8_split_across_chunks() {
        // 7-byte chunks split the two-byte `ö` and the event lines.
        for size in [7, 64, sse_len(SSE_TEXT)] {
            let (deltas, outcome) = run(SSE_TEXT, size);
            let texts: Vec<_> = deltas
                .iter()
                .filter_map(|d| match d {
                    AgentDelta::TextDelta(t) => Some(t.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(texts, ["Hello", " wörld"], "chunk size {size}");
            let Ok(TurnOutcome::Final { text, usage }) = outcome else {
                panic!("expected Final");
            };
            assert_eq!(text, "Hello wörld");
            assert_eq!(
                usage,
                Usage {
                    input_tokens: 25,
                    output_tokens: 12,
                    cached_tokens: 2000,
                    cache_write_tokens: 100,
                }
            );
            assert!(deltas
                .iter()
                .any(|d| matches!(d, AgentDelta::Usage(u) if u.output_tokens == 12)));
            assert!(matches!(
                deltas.last(),
                Some(AgentDelta::Done { finish_reason }) if finish_reason == "stop"
            ));
        }
    }

    fn sse_len(s: &str) -> usize {
        s.len()
    }

    #[test]
    fn sse_tool_use_assembles_partial_json_and_keeps_thinking() {
        for size in [5, 33, sse_len(SSE_TOOLS)] {
            let (deltas, outcome) = run(SSE_TOOLS, size);
            let Ok(TurnOutcome::Tools {
                calls,
                usage,
                partial_text,
                raw_content,
            }) = outcome
            else {
                panic!("expected Tools");
            };
            assert_eq!(partial_text, "Checking both.");
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].id, "toolu_A");
            assert_eq!(calls[0].arguments, json!({ "city": "Paris" }));
            assert_eq!(calls[1].arguments, json!({ "city": "Rome", "days": 3 }));
            assert_eq!(usage.input_tokens, 300);
            assert_eq!(usage.output_tokens, 87);

            // Thinking text streams as reasoning, tool calls as start/args/end.
            assert!(any(
                &deltas,
                |d| matches!(d, AgentDelta::ReasoningDelta(t) if t == "Two lookups")
            ));
            let args: String = deltas
                .iter()
                .filter_map(|d| match d {
                    AgentDelta::ToolCallArgsDelta { index: 0, delta } => Some(delta.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(args, "{\"city\": \"Paris\"}");
            assert!(any(
                &deltas,
                |d| matches!(d, AgentDelta::ToolCallStart { index: 1, id, .. } if id == "toolu_B")
            ));
            assert!(any(&deltas, |d| matches!(
                d,
                AgentDelta::ToolCallEnd { index: 1 }
            )));
            assert!(matches!(
                deltas.last(),
                Some(AgentDelta::Done { finish_reason }) if finish_reason == "tool_calls"
            ));

            // The raw blocks are what the next request must replay.
            assert_eq!(
                raw_content.unwrap(),
                json!([
                    { "type": "thinking", "thinking": "Two lookups", "signature": "EqQBQ0A==" },
                    { "type": "text", "text": "Checking both." },
                    { "type": "tool_use", "id": "toolu_A", "name": "weather", "input": { "city": "Paris" } },
                    { "type": "tool_use", "id": "toolu_B", "name": "weather", "input": { "city": "Rome", "days": 3 } },
                ])
            );
        }
    }

    fn any(deltas: &[AgentDelta], f: impl Fn(&AgentDelta) -> bool) -> bool {
        deltas.iter().any(f)
    }

    #[test]
    fn streamed_turn_replays_into_the_next_request() {
        // The full loop: stream a tool turn, store its raw blocks on the
        // assistant message as the runtime does, and build the follow-up.
        let (_, outcome) = run(SSE_TOOLS, 40);
        let Ok(TurnOutcome::Tools {
            calls,
            partial_text,
            raw_content,
            ..
        }) = outcome
        else {
            panic!("expected Tools");
        };
        let mut assistant = assistant_calls(&partial_text, calls);
        assistant.raw_content = raw_content.clone();
        let history = vec![
            ChatMessage::text("user", "weather?"),
            assistant,
            ChatMessage::tool_result("toolu_A", "sunny"),
            ChatMessage::tool_result("toolu_B", "rain"),
        ];
        let msgs = messages_to_anthropic(&history, Some(&cc()));
        assert_eq!(msgs[1]["content"], raw_content.unwrap());
        assert_eq!(msgs[2]["content"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn sse_refusal_is_an_error_with_category_and_no_tools_run() {
        let (deltas, outcome) = run(SSE_REFUSAL, 1000);
        let err = outcome.expect_err("a refusal is an error").to_string();
        assert!(err.contains("refused"), "{err}");
        assert!(err.contains("cyber"), "{err}");
        assert!(err.contains("blocked by a safeguard"), "{err}");
        assert!(matches!(
            deltas.last(),
            Some(AgentDelta::Done { finish_reason }) if finish_reason == "refusal"
        ));
    }

    #[test]
    fn sse_error_event_fails_the_turn() {
        let (_, outcome) = run(SSE_ERROR, 16);
        let err = outcome.expect_err("error event").to_string();
        assert!(
            err.contains("overloaded_error") && err.contains("Overloaded"),
            "{err}"
        );
    }

    #[test]
    fn truncated_stream_and_max_tokens_in_a_tool_call_are_errors() {
        // Cut before message_stop.
        let cut = SSE_TEXT.split("event: message_delta").next().unwrap();
        assert!(run(cut, 100).1.is_err());

        // max_tokens in the middle of a tool call must not run the tool.
        let truncated = SSE_TOOLS.replace(
            "\"stop_reason\":\"tool_use\"",
            "\"stop_reason\":\"max_tokens\"",
        );
        let err = run(&truncated, 100)
            .1
            .expect_err("truncated tool call")
            .to_string();
        assert!(err.contains("max_tokens"), "{err}");

        // max_tokens on plain text is a normal (truncated) answer.
        let text = SSE_TEXT.replace("end_turn", "max_tokens");
        let (deltas, outcome) = run(&text, 100);
        assert!(outcome.is_ok());
        assert!(matches!(
            deltas.last(),
            Some(AgentDelta::Done { finish_reason }) if finish_reason == "length"
        ));
    }

    // ---- HTTP (loopback server, no network) --------------------------------

    /// Serve `responses` (raw HTTP) to successive connections on a loopback
    /// port, returning the base URL and the requests received.
    async fn serve(
        responses: Vec<String>,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = requests.clone();
        tokio::spawn(async move {
            for response in responses {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut data = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    data.extend_from_slice(&tmp[..n]);
                    let text = String::from_utf8_lossy(&data).to_string();
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let len = head
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse::<usize>().unwrap())
                            })
                            .unwrap_or(0);
                        if body.len() >= len {
                            break;
                        }
                    }
                    if n == 0 {
                        break;
                    }
                }
                log.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&data).to_string());
                sock.write_all(response.as_bytes()).await.unwrap();
                sock.shutdown().await.ok();
            }
        });
        (url, requests)
    }

    fn http(status: &str, headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n{headers}\r\n{body}",
            body.len()
        )
    }

    #[tokio::test]
    async fn stream_turn_sends_headers_retries_overload_and_streams() {
        let (url, requests) = serve(vec![
            http(
                "529 Overloaded",
                "retry-after: 0\r\ncontent-type: application/json\r\n",
                r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
            ),
            http("200 OK", "content-type: text/event-stream\r\n", SSE_TOOLS),
        ])
        .await;
        let p = AnthropicProvider::new("sk-secret", Some(url), "claude-sonnet-5-5");
        let (tx, mut rx) = tokio::sync::mpsc::channel(256);
        let history = [ChatMessage::text("user", "weather?")];
        let outcome = p
            .stream_turn("sys", &history, &[spec("weather")], &tx)
            .await
            .unwrap();
        drop(tx);
        let mut n = 0;
        while rx.recv().await.is_some() {
            n += 1;
        }
        assert!(n > 5);
        assert!(matches!(outcome, TurnOutcome::Tools { ref calls, .. } if calls.len() == 2));

        let reqs = requests.lock().unwrap();
        assert_eq!(reqs.len(), 2, "one retry after the 529");
        let first = reqs[0].to_ascii_lowercase();
        assert!(first.starts_with("post /v1/messages "), "{first}");
        assert!(first.contains("x-api-key: sk-secret"));
        assert!(first.contains("anthropic-version: 2026-10-21"));
        assert!(first.contains("content-type: application/json"));
        assert!(!first.contains("authorization:"));
        assert!(
            !first.contains("anthropic-workspace-id"),
            "no workspace unless set"
        );
        let body: Value = serde_json::from_str(reqs[0].split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(body["stream"], true);
        assert_eq!(body["tools"][0]["name"], "weather");
    }

    #[tokio::test]
    async fn the_workspace_header_is_sent_on_every_messages_request() {
        let (url, requests) = serve(vec![
            http(
                "529 Overloaded",
                "retry-after: 0\r\ncontent-type: application/json\r\n",
                r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
            ),
            http("200 OK", "content-type: text/event-stream\r\n", SSE_TOOLS),
        ])
        .await;
        let cfg: ProviderConfig = serde_yaml::from_str(&format!(
            "kind: anthropic\napi_key: k\nbase_url: {url}\nworkspace_id: wrkspc_01ABC\n"
        ))
        .unwrap();
        let p = AnthropicProvider::from_config(&cfg, "claude-haiku-5-5");
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        p.stream_turn(
            "sys",
            &[ChatMessage::text("user", "hi")],
            &[spec("weather")],
            &tx,
        )
        .await
        .unwrap();
        let reqs = requests.lock().unwrap();
        assert_eq!(reqs.len(), 2, "the retry carries it too");
        for r in reqs.iter() {
            assert!(
                r.to_ascii_lowercase()
                    .contains("anthropic-workspace-id: wrkspc_01abc"),
                "{r}"
            );
        }
    }

    #[tokio::test]
    async fn non_retryable_status_fails_with_the_api_error() {
        let (url, requests) = serve(vec![http(
            "400 Bad Request",
            "content-type: application/json\r\n",
            r#"{"type":"error","error":{"type":"invalid_request_error","message":"bad"}}"#,
        )])
        .await;
        let p = AnthropicProvider::new("k", Some(url), "m");
        let err = p
            .run_turn("", &[ChatMessage::text("user", "hi")], &[])
            .await
            .expect_err("400 is not retried");
        assert!(err.to_string().contains("invalid_request_error"), "{err}");
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    // ---- usage accumulation ---------------------------------------------

    #[test]
    fn usage_add_sums_cache_write_and_old_json_still_loads() {
        let mut total = Usage::default();
        total.add(&Usage {
            input_tokens: 10,
            output_tokens: 5,
            cached_tokens: 100,
            cache_write_tokens: 40,
        });
        total.add(&Usage {
            input_tokens: 2,
            output_tokens: 3,
            cached_tokens: 140,
            cache_write_tokens: 0,
        });
        assert_eq!(
            total,
            Usage {
                input_tokens: 12,
                output_tokens: 8,
                cached_tokens: 240,
                cache_write_tokens: 40,
            }
        );
        // JSON persisted before `cache_write_tokens` existed.
        let old: Usage =
            serde_json::from_str(r#"{"input_tokens":1,"output_tokens":2,"cached_tokens":3}"#)
                .unwrap();
        assert_eq!(old.cache_write_tokens, 0);
        let round: Usage = serde_json::from_value(serde_json::to_value(&total).unwrap()).unwrap();
        assert_eq!(round, total);
    }

    #[test]
    fn usage_across_streamed_turns_accumulates() {
        let (_, a) = run(SSE_TEXT, 100);
        let (_, b) = run(SSE_TOOLS, 100);
        let mut total = Usage::default();
        for o in [a.unwrap(), b.unwrap()] {
            total.add(outcome_usage(&o));
        }
        assert_eq!(total.input_tokens, 325);
        assert_eq!(total.output_tokens, 99);
        assert_eq!(total.cached_tokens, 2000);
        assert_eq!(total.cache_write_tokens, 100);
    }

    #[test]
    fn history_from_parts_marks_failed_results() {
        let rows = vec![(
            "assistant".to_string(),
            Some(json!([
                { "type": "tool_use", "toolCallId": "c1", "name": "a", "input": {} },
                { "type": "tool_result", "toolCallId": "c1", "status": "error", "content": { "error": "x" } },
                { "type": "tool_use", "toolCallId": "c2", "name": "a", "input": {} },
                { "type": "tool_result", "toolCallId": "c2", "status": "success", "content": "fine" },
            ])),
            None,
        )];
        let history = crate::agui::provider::history_from_parts(rows);
        assert!(history[1].is_error && !history[2].is_error);
        let msgs = messages_to_anthropic(&history, None);
        assert_eq!(msgs[1]["content"][0]["is_error"], true);
        assert!(msgs[1]["content"][1].get("is_error").is_none());
    }

    // ---- documents, search results and citations --------------------------

    fn tool_msg(id: &str, text: &str, parts: Vec<ContentPart>) -> ChatMessage {
        ChatMessage {
            content_parts: parts,
            ..ChatMessage::tool_result(id, text)
        }
    }

    #[test]
    fn tool_result_carries_a_file_document_block() {
        let history = [
            ChatMessage::text("user", "read the spec"),
            assistant_calls("", vec![call("t1", "read_document", json!({}))]),
            tool_msg(
                "t1",
                r#"{"pages":3}"#,
                vec![ContentPart::file_document("file_01", "Spec")
                    .with_reference("attachment:a1")
                    .with_fallback_text("secret extracted text")],
            ),
        ];
        let (msgs, index) = messages_to_anthropic_indexed(&history, None);
        assert_eq!(
            msgs[2]["content"][0],
            json!({
                "type": "tool_result",
                "tool_use_id": "t1",
                "content": [
                    { "type": "text", "text": r#"{"pages":3}"# },
                    {
                        "type": "document",
                        "source": { "type": "file", "file_id": "file_01" },
                        "title": "Spec",
                        "citations": { "enabled": true },
                    },
                ],
            })
        );
        let sent = serde_json::to_string(&msgs).unwrap();
        assert!(!sent.contains("attachment:a1") && !sent.contains("_ref"));
        assert!(!sent.contains("secret extracted text"));
        assert_eq!(index.documents.len(), 1);
        assert_eq!(
            index.documents[0].reference.as_deref(),
            Some("attachment:a1")
        );
    }

    #[test]
    fn tool_result_search_results_and_plain_results() {
        let history = [
            ChatMessage::text("user", "find it"),
            assistant_calls(
                "",
                vec![
                    call("t1", "search", json!({})),
                    call("t2", "other", json!({})),
                ],
            ),
            tool_msg(
                "t1",
                "",
                vec![ContentPart::search_result(
                    "doc:1#p2",
                    "Spec p2",
                    vec!["alpha.".into(), "beta.".into()],
                )
                .with_reference("attachment:a1#2")],
            ),
            ChatMessage::tool_result("t2", r#"{"ok":true}"#),
        ];
        let (msgs, index) = messages_to_anthropic_indexed(&history, None);
        let results = msgs[2]["content"].as_array().unwrap();
        // An empty summary sends no text block; a plain result stays a string.
        assert_eq!(results[0]["content"][0]["type"], "search_result");
        assert_eq!(results[0]["content"].as_array().unwrap().len(), 1);
        assert_eq!(results[0]["content"][0]["content"][1]["text"], "beta.");
        assert_eq!(results[1]["content"], r#"{"ok":true}"#);
        assert_eq!(index.search_results[0].title.as_deref(), Some("Spec p2"));
        assert_eq!(
            index.search_results[0].reference.as_deref(),
            Some("attachment:a1#2")
        );
        // No block in the request carries citation text in user input.
        assert!(!serde_json::to_string(&msgs)
            .unwrap()
            .contains("\"citations\":["));
    }

    #[test]
    fn citations_are_enabled_on_all_documents_or_none() {
        let on = ContentPart::file_document("file_a", "A");
        let off = ContentPart::file_document("file_b", "B").with_citations(false);
        let none = [ChatMessage::text(
            "user",
            &crate::agui::provider::content_parts("plan", [serde_json::to_value(&off).unwrap()]),
        )];
        let (msgs, _) = messages_to_anthropic_indexed(&none, None);
        assert!(msgs[0]["content"][1].get("citations").is_none());

        let mixed = [
            ChatMessage::text(
                "user",
                &crate::agui::provider::content_parts(
                    "plan",
                    [serde_json::to_value(&off).unwrap()],
                ),
            ),
            assistant_calls("", vec![call("t1", "read", json!({}))]),
            tool_msg("t1", "{}", vec![on]),
        ];
        let (msgs, index) = messages_to_anthropic_indexed(&mixed, None);
        assert_eq!(
            msgs[0]["content"][1]["citations"],
            json!({ "enabled": true })
        );
        // Index order is request order: user document first, tool result second.
        assert_eq!(index.documents[0].title.as_deref(), Some("B"));
        assert_eq!(index.documents[1].title.as_deref(), Some("A"));
    }

    #[test]
    fn user_message_documents_by_file_id_and_base64() {
        let by_id = ContentPart::file_document("file_plan", "Plan")
            .with_citations(false)
            .with_reference("attachment:p");
        let b64 = ContentPart::Document {
            source: crate::agui::content::Source::Base64 {
                media_type: "application/pdf".into(),
                data: "QUJD".into(),
            },
            title: None,
            context: None,
            citations: false,
            reference: None,
            fallback_text: None,
        };
        let img = ContentPart::Image {
            source: crate::agui::content::Source::File {
                file_id: "file_img".into(),
            },
            reference: None,
        };
        let content = crate::agui::provider::content_parts(
            "detect rooms",
            [by_id, b64, img]
                .iter()
                .map(|p| serde_json::to_value(p).unwrap()),
        );
        let msgs = messages_to_anthropic(&[ChatMessage::text("user", &content)], None);
        let blocks = &msgs[0]["content"];
        assert_eq!(
            blocks[1]["source"],
            json!({ "type": "file", "file_id": "file_plan" })
        );
        assert_eq!(blocks[1]["title"], "Plan");
        assert!(blocks[1].get("citations").is_none());
        assert_eq!(blocks[2]["source"]["type"], "base64");
        assert_eq!(
            blocks[3],
            json!({ "type": "image", "source": { "type": "file", "file_id": "file_img" } })
        );
    }

    #[test]
    fn replayed_assistant_citations_stay_and_documents_never_enter_assistant_messages() {
        let mut a = assistant_calls("", vec![call("t1", "x", json!({}))]);
        a.raw_content = Some(json!([
            { "type": "text", "text": "see p2", "citations": [
                { "type": "page_location", "cited_text": "c", "document_index": 0,
                  "document_title": "Spec", "start_page_number": 2, "end_page_number": 3 } ] },
            { "type": "tool_use", "id": "t1", "name": "x", "input": {} },
        ]));
        let history = [
            ChatMessage::text("user", "q"),
            a,
            tool_msg("t1", "{}", vec![ContentPart::file_document("f", "Spec")]),
        ];
        let msgs = messages_to_anthropic(&history, None);
        assert_eq!(
            msgs[1]["content"][0]["citations"][0]["start_page_number"],
            2
        );
        for m in &msgs {
            if m["role"] == "assistant" {
                assert!(!serde_json::to_string(&m["content"])
                    .unwrap()
                    .contains("\"document\""));
            }
        }
        // User-side text blocks never carry citations.
        for m in msgs.iter().filter(|m| m["role"] == "user") {
            for b in m["content"].as_array().unwrap() {
                assert!(b.get("citations").is_none() || b["type"] == "document");
            }
        }
    }

    const SSE_CITATIONS: &str = r#"event: message_start
data: {"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[],"model":"claude-haiku-5-5","stop_reason":null,"usage":{"input_tokens":900,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"The wall is "}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: content_block_start
data: {"type":"content_block_start","index":1,"content_block":{"type":"text","text":"","citations":[]}}

event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"240 mm thick"}}

event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"citations_delta","citation":{"type":"page_location","cited_text":"Walls: 240 mm.","document_index":1,"document_title":"Plan","start_page_number":4,"end_page_number":5}}}

event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"citations_delta","citation":{"type":"search_result_location","cited_text":"Insulation","source":"doc:1#p7","title":"Spec p7","search_result_index":0,"start_block_index":0,"end_block_index":1}}}

event: content_block_stop
data: {"type":"content_block_stop","index":1}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":20}}

event: message_stop
data: {"type":"message_stop"}

"#;

    fn cite_index() -> CitationIndex {
        CitationIndex {
            documents: vec![
                IndexEntry {
                    title: Some("Spec".into()),
                    reference: Some("attachment:spec".into()),
                },
                IndexEntry {
                    title: Some("Plan".into()),
                    reference: Some("attachment:plan".into()),
                },
            ],
            search_results: vec![IndexEntry {
                title: Some("Spec p7".into()),
                reference: Some("attachment:spec#7".into()),
            }],
        }
    }

    #[test]
    fn sse_citations_delta_streams_resolved_citations_and_text_is_unchanged() {
        for size in [7, 64, 100_000] {
            let mut asm = AnthropicStreamAssembler::with_index(cite_index());
            let mut buf = Vec::new();
            let mut deltas = Vec::new();
            for chunk in SSE_CITATIONS.as_bytes().chunks(size) {
                deltas.extend(process_chunk(&mut asm, &mut buf, chunk).unwrap());
            }
            let cites: Vec<&crate::agui::content::Citation> = deltas
                .iter()
                .filter_map(|d| match d {
                    AgentDelta::Citation(c) => Some(c),
                    _ => None,
                })
                .collect();
            assert_eq!(cites.len(), 2, "chunk size {size}");
            assert_eq!(cites[0].kind, "page_location");
            assert_eq!(cites[0].reference.as_deref(), Some("attachment:plan"));
            assert_eq!((cites[0].start_page, cites[0].end_page), (Some(4), Some(5)));
            assert_eq!(cites[0].cited_text, "Walls: 240 mm.");
            assert_eq!(cites[1].kind, "search_result_location");
            assert_eq!(cites[1].reference.as_deref(), Some("attachment:spec#7"));
            assert_eq!(cites[1].source.as_deref(), Some("doc:1#p7"));

            let text: String = deltas
                .iter()
                .filter_map(|d| match d {
                    AgentDelta::TextDelta(t) => Some(t.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(text, "The wall is 240 mm thick");
            let TurnOutcome::Final { text, .. } = asm.into_outcome().unwrap() else {
                panic!("final");
            };
            assert_eq!(text, "The wall is 240 mm thick");
        }
    }

    #[test]
    fn sse_citations_are_kept_on_the_block_so_a_tool_turn_replays_unchanged() {
        let sse = SSE_CITATIONS
            .replace(r#""stop_reason":"end_turn""#, r#""stop_reason":"tool_use""#)
            .replace(
                "event: message_delta",
                r#"event: content_block_start
data: {"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_1","name":"read_document","input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{}"}}

event: content_block_stop
data: {"type":"content_block_stop","index":2}

event: message_delta"#,
            );
        let (_, outcome) = run(&sse, 50);
        let TurnOutcome::Tools { raw_content, .. } = outcome.unwrap() else {
            panic!("tools");
        };
        let raw = raw_content.unwrap();
        assert_eq!(raw[1]["citations"].as_array().unwrap().len(), 2);
        assert_eq!(raw[1]["citations"][0]["start_page_number"], 4);
        // Replaying it sends the citations back on the assistant block.
        let mut a = ChatMessage::text("assistant", "");
        a.tool_calls = vec![call("toolu_1", "read_document", json!({}))];
        a.raw_content = Some(raw);
        let msgs = messages_to_anthropic(
            &[
                ChatMessage::text("user", "q"),
                a,
                ChatMessage::tool_result("toolu_1", "{}"),
            ],
            None,
        );
        assert_eq!(
            msgs[1]["content"][1]["citations"][0]["document_title"],
            "Plan"
        );
    }

    #[test]
    fn a_text_block_that_arrives_whole_with_citations_is_surfaced() {
        let sse = r#"data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":"x","citations":[{"type":"char_location","cited_text":"x","document_index":0,"document_title":"Spec","start_char_index":0,"end_char_index":1}]}}

data: {"type":"content_block_stop","index":0}

data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}

data: {"type":"message_stop"}

"#;
        let mut asm = AnthropicStreamAssembler::with_index(cite_index());
        let mut buf = Vec::new();
        let deltas = process_chunk(&mut asm, &mut buf, sse.as_bytes()).unwrap();
        assert!(deltas.iter().any(|d| matches!(d, AgentDelta::Citation(c)
            if c.kind == "char_location" && c.reference.as_deref() == Some("attachment:spec"))));
    }

    #[tokio::test]
    async fn stream_turn_maps_document_index_through_the_request_it_sent() {
        let (url, requests) = serve(vec![http(
            "200 OK",
            "content-type: text/event-stream\r\n",
            SSE_CITATIONS,
        )])
        .await;
        let p = AnthropicProvider::new("k", Some(url), "claude-haiku-5-5");
        let history = [
            ChatMessage::text("user", "q"),
            assistant_calls("", vec![call("t1", "read_document", json!({}))]),
            tool_msg(
                "t1",
                "{}",
                vec![
                    ContentPart::file_document("file_spec", "Spec")
                        .with_reference("attachment:spec"),
                    ContentPart::file_document("file_plan", "Plan")
                        .with_reference("attachment:plan"),
                ],
            ),
        ];
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        p.stream_turn("sys", &history, &[], &tx).await.unwrap();
        drop(tx);
        let mut refs = Vec::new();
        while let Some(d) = rx.recv().await {
            if let AgentDelta::Citation(c) = d {
                refs.push(c.reference);
            }
        }
        assert_eq!(refs[0].as_deref(), Some("attachment:plan"));
        let reqs = requests.lock().unwrap();
        let body: Value = serde_json::from_str(reqs[0].split("\r\n\r\n").nth(1).unwrap()).unwrap();
        let sent = body.to_string();
        assert!(sent.contains("file_spec") && !sent.contains("attachment:"));
    }
}
