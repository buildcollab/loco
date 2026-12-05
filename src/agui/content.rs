//! # Rich content: documents, images, search results and citations
//!
//! The run-loop keeps its history in an OpenAI-shaped [`ChatMessage`]
//! (`content: String`). This module adds the provider-neutral vocabulary for
//! content that is more than text, so an agent can hand Claude a PDF the way
//! the Messages API wants it, and get citations back:
//!
//! - [`ContentPart`]: text, an image, a [`document`](ContentPart::Document)
//!   (PDF / plain text, by Files API `file_id`, base64 or URL) or a
//!   [`search_result`](ContentPart::SearchResult) (RAG-style cited text).
//! - A **tool result** carries parts next to its JSON summary: build the value a
//!   [`Tool`](crate::agui::tool::Tool) returns with [`tool_output`]. The
//!   run-loop splits it ([`split_tool_result`]) into the text the model reads
//!   and the parts, which [`AnthropicProvider`](crate::agui::anthropic::AnthropicProvider)
//!   sends as `tool_result.content` blocks (`text`, `document`, `image` and
//!   `search_result` are all valid there). Providers without native documents
//!   ([`RigProvider`](crate::agui::provider::RigProvider)) degrade: a document
//!   becomes its [`fallback_text`](ContentPart::Document::fallback_text)
//!   (typically the extracted text), an image or file without one becomes a
//!   one-line note.
//! - A user message can carry the same parts: put them in the JSON array built
//!   by [`content_parts`](crate::agui::provider::content_parts).
//! - [`Citation`] is what comes back: normalized from the API's
//!   `page_location` / `char_location` / `content_block_location` /
//!   `search_result_location`, with the [`reference`](ContentPart::Document::reference)
//!   of the document it points at, so the UI can link to it.
//!
//! ## Rules this module keeps
//!
//! - Citation-bearing text is never sent in a user message or a tool result
//!   (`2026-10-21` rejects it). Only the `citations: {enabled: true}` setting on
//!   documents and search results is sent, and the API requires it on *all* of
//!   a request's documents or none, which the Anthropic provider enforces.
//! - A `document` never goes in an assistant message (also a 400).
//! - A part's `reference` is an opaque app string (for example
//!   `attachment:<pid>`). It is never sent to the API. It lets the app refresh a
//!   `file_id` that has since been deleted or swept: rewrite the history parts
//!   in a [`Guardrail::on_input`](crate::agui::guardrail::Guardrail::on_input).
//! - A part's `source` (a `file_id`, base64 data) stays server-side: the events
//!   sent to the browser pass through [`redact_for_client`].

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Map, Value};

/// The key under which a tool result carries its [`ContentPart`]s.
pub const TOOL_CONTENT_KEY: &str = "_content";

/// Where a document's or image's bytes come from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Source {
    /// A file uploaded with the Files API.
    File { file_id: String },
    /// Inline base64 data. Avoid for large files: it is stored in the message.
    Base64 { media_type: String, data: String },
    /// A public URL the API fetches.
    Url { url: String },
    /// Inline plain text (documents only); cited as `char_location`.
    Text { media_type: String, data: String },
}

impl Source {
    /// The Messages API `source` object.
    fn to_anthropic(&self) -> Value {
        match self {
            Self::File { file_id } => json!({ "type": "file", "file_id": file_id }),
            Self::Base64 { media_type, data } => {
                json!({ "type": "base64", "media_type": media_type, "data": data })
            }
            Self::Url { url } => json!({ "type": "url", "url": url }),
            Self::Text { media_type, data } => {
                json!({ "type": "text", "media_type": media_type, "data": data })
            }
        }
    }
}

/// `citations` is stored as a bool, but accepts the API's `{"enabled": bool}`.
fn de_citations<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    let v = Value::deserialize(d)?;
    Ok(match v {
        Value::Bool(b) => b,
        Value::Object(o) => o.get("enabled").and_then(Value::as_bool).unwrap_or(false),
        _ => false,
    })
}

const fn is_false(b: &bool) -> bool {
    !*b
}

/// One piece of rich content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentPart {
    /// Plain text.
    Text { text: String },
    /// An image.
    Image {
        source: Source,
        /// Opaque app reference (never sent to the API).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reference: Option<String>,
    },
    /// A PDF or plain-text document the model can read natively.
    Document {
        source: Source,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        /// Free text about the document the model sees but cannot cite.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context: Option<String>,
        /// Ask the model to cite from this document.
        #[serde(
            default,
            skip_serializing_if = "is_false",
            deserialize_with = "de_citations"
        )]
        citations: bool,
        /// Opaque app reference (for example `attachment:<pid>`), echoed on
        /// every [`Citation`] of this document. Never sent to the API.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reference: Option<String>,
        /// Text a provider without native documents sees instead (typically the
        /// extracted text). Never sent to the Anthropic API.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fallback_text: Option<String>,
    },
    /// RAG-style cited text: the model cites the block(s) it used.
    SearchResult {
        /// A URL or label identifying where the text came from.
        source: String,
        title: String,
        /// The text blocks; the model cites whole blocks, so split finely.
        content: Vec<String>,
        #[serde(
            default,
            skip_serializing_if = "is_false",
            deserialize_with = "de_citations"
        )]
        citations: bool,
        /// Opaque app reference, echoed on every [`Citation`] of this result.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reference: Option<String>,
    },
}

impl ContentPart {
    /// A text part.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text { text: text.into() }
    }

    /// A document read from the Files API by `file_id`, with citations on.
    #[must_use]
    pub fn file_document(file_id: impl Into<String>, title: impl Into<String>) -> Self {
        Self::Document {
            source: Source::File {
                file_id: file_id.into(),
            },
            title: Some(title.into()),
            context: None,
            citations: true,
            reference: None,
            fallback_text: None,
        }
    }

    /// A search result with citations on.
    #[must_use]
    pub fn search_result(
        source: impl Into<String>,
        title: impl Into<String>,
        content: Vec<String>,
    ) -> Self {
        Self::SearchResult {
            source: source.into(),
            title: title.into(),
            content,
            citations: true,
            reference: None,
        }
    }

    /// Set the opaque app reference (documents, images and search results).
    #[must_use]
    pub fn with_reference(mut self, r: impl Into<String>) -> Self {
        match &mut self {
            Self::Document { reference, .. }
            | Self::Image { reference, .. }
            | Self::SearchResult { reference, .. } => *reference = Some(r.into()),
            Self::Text { .. } => {}
        }
        self
    }

    /// Set the text a provider without native documents sees (documents only).
    #[must_use]
    pub fn with_fallback_text(mut self, text: impl Into<String>) -> Self {
        if let Self::Document { fallback_text, .. } = &mut self {
            *fallback_text = Some(text.into());
        }
        self
    }

    /// Set whether the model should cite this part (documents, search results).
    #[must_use]
    pub fn with_citations(mut self, on: bool) -> Self {
        if let Self::Document { citations, .. } | Self::SearchResult { citations, .. } = &mut self {
            *citations = on;
        }
        self
    }

    /// The opaque app reference, if any.
    #[must_use]
    pub fn reference(&self) -> Option<&str> {
        match self {
            Self::Document { reference, .. }
            | Self::Image { reference, .. }
            | Self::SearchResult { reference, .. } => reference.as_deref(),
            Self::Text { .. } => None,
        }
    }

    /// Parse a part from JSON: this module's own form, or a raw Messages API
    /// block (`citations: {enabled: true}`). `None` for anything else.
    #[must_use]
    pub fn from_value(v: &Value) -> Option<Self> {
        match v.get("type").and_then(Value::as_str)? {
            "text" | "image" | "document" => serde_json::from_value(v.clone()).ok(),
            "search_result" => {
                // The API's `content` is `[{type: text, text}]`; ours is `[text]`.
                let mut v = v.clone();
                if let Some(Value::Array(blocks)) = v.get_mut("content") {
                    for b in blocks.iter_mut() {
                        if let Some(t) = b.get("text").and_then(Value::as_str) {
                            *b = Value::String(t.to_string());
                        }
                    }
                }
                serde_json::from_value(v).ok()
            }
            _ => None,
        }
    }

    /// The Messages API block, or `None` if it has no valid form (an image
    /// from inline text).
    #[must_use]
    pub fn to_anthropic(&self) -> Option<Value> {
        match self {
            Self::Text { text } => {
                (!text.is_empty()).then(|| json!({ "type": "text", "text": text }))
            }
            Self::Image { source, .. } => {
                if matches!(source, Source::Text { .. }) {
                    return None;
                }
                Some(json!({ "type": "image", "source": source.to_anthropic() }))
            }
            Self::Document {
                source,
                title,
                context,
                citations,
                ..
            } => {
                let mut b = json!({ "type": "document", "source": source.to_anthropic() });
                if let Some(t) = title.as_ref().filter(|t| !t.is_empty()) {
                    b["title"] = json!(t);
                }
                if let Some(c) = context.as_ref().filter(|c| !c.is_empty()) {
                    b["context"] = json!(c);
                }
                if *citations {
                    b["citations"] = json!({ "enabled": true });
                }
                Some(b)
            }
            Self::SearchResult {
                source,
                title,
                content,
                citations,
                ..
            } => {
                let blocks: Vec<Value> = content
                    .iter()
                    .filter(|t| !t.is_empty())
                    .map(|t| json!({ "type": "text", "text": t }))
                    .collect();
                if blocks.is_empty() {
                    return None;
                }
                let mut b = json!({
                    "type": "search_result",
                    "source": source,
                    "title": title,
                    "content": blocks,
                });
                if *citations {
                    b["citations"] = json!({ "enabled": true });
                }
                Some(b)
            }
        }
    }

    /// What a provider that cannot read this natively sees, in a text-only slot
    /// (an OpenAI tool message). Documents give their `fallback_text`; a
    /// document without one, and images, give a short note.
    #[must_use]
    pub fn fallback_text(&self) -> String {
        match self {
            Self::Text { text } => text.clone(),
            Self::Image { .. } => {
                "[an image is attached but this model cannot read it here]".to_string()
            }
            Self::Document {
                title,
                fallback_text,
                ..
            } => {
                let name = title.as_deref().unwrap_or("document");
                match fallback_text {
                    Some(t) if !t.is_empty() => format!("[Document: {name}]\n{t}"),
                    _ => format!("[Document \"{name}\" is attached but its text is not available to this model]"),
                }
            }
            Self::SearchResult {
                source,
                title,
                content,
                ..
            } => format!("[{title}] ({source})\n{}", content.join("\n")),
        }
    }

    /// The OpenAI-compatible content part for a user message: text and image
    /// URLs as usual, a base64 document as a `file` part (what OpenRouter takes,
    /// and what this crate sent before documents were native), otherwise the
    /// [`fallback_text`](Self::fallback_text).
    #[must_use]
    pub fn to_openai(&self) -> Value {
        match self {
            Self::Text { text } => json!({ "type": "text", "text": text }),
            Self::Image {
                source: Source::Base64 { media_type, data },
                ..
            } => json!({
                "type": "image_url",
                "image_url": { "url": format!("data:{media_type};base64,{data}") },
            }),
            Self::Image {
                source: Source::Url { url },
                ..
            } => json!({ "type": "image_url", "image_url": { "url": url } }),
            Self::Document {
                source: Source::Base64 { media_type, data },
                title,
                fallback_text: None,
                ..
            } => json!({
                "type": "file",
                "file": {
                    "filename": title.clone().unwrap_or_else(|| "document.pdf".to_string()),
                    "file_data": format!("data:{media_type};base64,{data}"),
                },
            }),
            other => json!({ "type": "text", "text": other.fallback_text() }),
        }
    }
}

/// The OpenAI-compatible form of a user message's content array: typed parts
/// (`document`, `image` with a `source`, `search_result`) are converted with
/// [`ContentPart::to_openai`], everything else is already OpenAI-shaped and
/// passes through.
#[must_use]
pub fn openai_content(content: Value) -> Value {
    let Value::Array(parts) = content else {
        return content;
    };
    Value::Array(
        parts
            .into_iter()
            .map(|p| {
                let typed = matches!(
                    p.get("type").and_then(Value::as_str),
                    Some("document" | "search_result")
                ) || (p.get("type").and_then(Value::as_str) == Some("image")
                    && p.get("source").is_some());
                if typed {
                    ContentPart::from_value(&p).map_or(p, |c| c.to_openai())
                } else {
                    p
                }
            })
            .collect(),
    )
}

// ---------------------------------------------------------------------------
// Tool results
// ---------------------------------------------------------------------------

/// Build a tool's return value: a JSON `summary` (what the model reads as text,
/// and what is shown in the UI) plus rich `parts` for the model.
///
/// A non-object summary is wrapped as `{"result": summary}`.
#[must_use]
pub fn tool_output(summary: Value, parts: impl IntoIterator<Item = ContentPart>) -> Value {
    let mut obj = match summary {
        Value::Object(o) => o,
        Value::Null => Map::new(),
        other => {
            let mut o = Map::new();
            o.insert("result".to_string(), other);
            o
        }
    };
    let parts: Vec<Value> = parts
        .into_iter()
        .filter_map(|p| serde_json::to_value(p).ok())
        .collect();
    if !parts.is_empty() {
        obj.insert(TOOL_CONTENT_KEY.to_string(), Value::Array(parts));
    }
    Value::Object(obj)
}

/// Split a tool result into the JSON the model reads as text and its
/// [`ContentPart`]s. A value with no [`TOOL_CONTENT_KEY`] is returned as is.
#[must_use]
pub fn split_tool_result(result: &Value) -> (Value, Vec<ContentPart>) {
    let Some(obj) = result.as_object() else {
        return (result.clone(), Vec::new());
    };
    let Some(Value::Array(raw)) = obj.get(TOOL_CONTENT_KEY) else {
        return (result.clone(), Vec::new());
    };
    let parts = raw.iter().filter_map(ContentPart::from_value).collect();
    let mut summary = obj.clone();
    summary.remove(TOOL_CONTENT_KEY);
    (Value::Object(summary), parts)
}

/// The text of a split tool summary: empty for an empty object.
#[must_use]
pub fn summary_text(summary: &Value) -> String {
    match summary {
        Value::Object(o) if o.is_empty() => String::new(),
        Value::Null => String::new(),
        v => v.to_string(),
    }
}

fn describe(part: &Value) -> Value {
    let mut d = Map::new();
    for key in ["type", "title", "reference"] {
        if let Some(v) = part.get(key) {
            d.insert(key.to_string(), v.clone());
        }
    }
    Value::Object(d)
}

/// A tool result as the browser may see it: each content part is reduced to its
/// `type`, `title` and `reference`, so file ids, base64 data and extracted text
/// stay server-side.
#[must_use]
pub fn redact_for_client(result: &Value) -> Value {
    let Some(obj) = result.as_object() else {
        return result.clone();
    };
    let Some(Value::Array(raw)) = obj.get(TOOL_CONTENT_KEY) else {
        return result.clone();
    };
    let mut out = obj.clone();
    out.insert(
        TOOL_CONTENT_KEY.to_string(),
        Value::Array(raw.iter().map(describe).collect()),
    );
    Value::Object(out)
}

/// [`redact_for_client`] over a persisted `parts` array: the `content` of every
/// `tool_result` part is redacted. Use it where an app returns raw message
/// `parts` to a browser.
#[must_use]
pub fn redact_parts(parts: &Value) -> Value {
    let Value::Array(items) = parts else {
        return parts.clone();
    };
    Value::Array(
        items
            .iter()
            .map(|p| {
                if p.get("type").and_then(Value::as_str) == Some("tool_result")
                    && let Some(c) = p.get("content")
                {
                    let mut p = p.clone();
                    p["content"] = redact_for_client(c);
                    p
                } else {
                    p.clone()
                }
            })
            .collect(),
    )
}

// ---------------------------------------------------------------------------
// Citations
// ---------------------------------------------------------------------------

/// A model citation, normalized from the API's location types.
///
/// Serialized (camelCase) into the `citations` array of a persisted `text` part
/// and of the `citations` `CUSTOM` event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Citation {
    /// `page_location`, `char_location`, `content_block_location` or
    /// `search_result_location` (anything else the API adds is kept verbatim).
    #[serde(rename = "type")]
    pub kind: String,
    /// The cited text (not billed as output).
    pub cited_text: String,
    /// The document's or search result's title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// The `reference` the app put on the cited part, if it is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    /// A search result's `source` (a URL or label).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// `document_index` / `search_result_index`: the cited part's position among
    /// the request's documents / search results.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<usize>,
    /// First cited page (1-based) for a `page_location`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_page: Option<i64>,
    /// End page, exclusive, for a `page_location`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_page: Option<i64>,
    /// `char_location`: first character (0-based).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_char: Option<i64>,
    /// `char_location`: end character, exclusive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_char: Option<i64>,
    /// `content_block_location` / `search_result_location`: first block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_block: Option<i64>,
    /// End block, exclusive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_block: Option<i64>,
}

/// One document or search result of a request, in request order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexEntry {
    pub title: Option<String>,
    pub reference: Option<String>,
}

/// The documents and search results of one request in the order the API counts
/// them, so a citation's `document_index` / `search_result_index` can be mapped
/// back to the part (and its `reference`) it points at.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CitationIndex {
    pub documents: Vec<IndexEntry>,
    pub search_results: Vec<IndexEntry>,
}

impl CitationIndex {
    /// The entry at `idx`, checked against `title`: if the entry at that
    /// position has a different title (the API counted differently from this
    /// index) the entry with that title is used when exactly one has it.
    fn lookup<'a>(
        entries: &'a [IndexEntry],
        idx: Option<usize>,
        title: Option<&str>,
    ) -> Option<&'a IndexEntry> {
        let at = idx.and_then(|i| entries.get(i));
        match (at, title) {
            (Some(e), Some(t)) if e.title.as_deref() != Some(t) => {
                let mut same = entries.iter().filter(|e| e.title.as_deref() == Some(t));
                match (same.next(), same.next()) {
                    (Some(only), None) => Some(only),
                    _ => at,
                }
            }
            (at, _) => at,
        }
    }

    /// Normalize an API citation object (a response block's `citations` item or
    /// a `citations_delta`'s `citation`).
    #[must_use]
    pub fn citation(&self, raw: &Value) -> Option<Citation> {
        let kind = raw.get("type").and_then(Value::as_str)?.to_string();
        let get_i = |k: &str| raw.get(k).and_then(Value::as_i64);
        let get_s = |k: &str| raw.get(k).and_then(Value::as_str).map(str::to_string);
        let is_search = kind == "search_result_location";
        let idx = raw
            .get(if is_search {
                "search_result_index"
            } else {
                "document_index"
            })
            .and_then(Value::as_u64)
            .and_then(|i| usize::try_from(i).ok());
        let title = get_s(if is_search { "title" } else { "document_title" });
        let entry = Self::lookup(
            if is_search {
                &self.search_results
            } else {
                &self.documents
            },
            idx,
            title.as_deref(),
        );
        Some(Citation {
            cited_text: get_s("cited_text").unwrap_or_default(),
            title: title.or_else(|| entry.and_then(|e| e.title.clone())),
            reference: entry.and_then(|e| e.reference.clone()),
            source: get_s("source"),
            index: idx,
            start_page: get_i("start_page_number"),
            end_page: get_i("end_page_number"),
            start_char: get_i("start_char_index"),
            end_char: get_i("end_char_index"),
            start_block: get_i("start_block_index"),
            end_block: get_i("end_block_index"),
            kind,
        })
    }
}

/// A `text` message part, with its citations when there are any.
#[must_use]
pub fn part_text_cited(text: &str, citations: &[Citation]) -> Value {
    let mut part = json!({ "type": "text", "text": text });
    if !citations.is_empty() {
        part["citations"] = serde_json::to_value(citations).unwrap_or(Value::Null);
    }
    part
}

#[cfg(all(test, feature = "agui"))]
mod tests {
    use super::*;

    #[test]
    fn document_renders_as_a_file_block_with_citations() {
        let p = ContentPart::file_document("file_01", "Spec")
            .with_reference("attachment:a1")
            .with_fallback_text("extracted");
        let b = p.to_anthropic().unwrap();
        assert_eq!(
            b,
            json!({
                "type": "document",
                "source": { "type": "file", "file_id": "file_01" },
                "title": "Spec",
                "citations": { "enabled": true },
            })
        );
        // The reference and fallback text never reach the API.
        assert!(!b.to_string().contains("attachment"));
        assert!(!b.to_string().contains("extracted"));
    }

    #[test]
    fn parts_round_trip_and_accept_raw_api_blocks() {
        let p = ContentPart::file_document("f", "T").with_reference("r");
        let v = serde_json::to_value(&p).unwrap();
        assert_eq!(v["citations"], true);
        assert_eq!(ContentPart::from_value(&v).unwrap(), p);

        let raw = json!({
            "type": "document",
            "source": { "type": "base64", "media_type": "application/pdf", "data": "AAAA" },
            "citations": { "enabled": true },
        });
        let ContentPart::Document { citations, .. } = ContentPart::from_value(&raw).unwrap() else {
            panic!("document");
        };
        assert!(citations);

        let sr = json!({
            "type": "search_result", "source": "doc:1", "title": "T",
            "content": [{ "type": "text", "text": "a" }, { "type": "text", "text": "b" }],
        });
        let ContentPart::SearchResult { content, .. } = ContentPart::from_value(&sr).unwrap()
        else {
            panic!("search result");
        };
        assert_eq!(content, ["a", "b"]);
        assert!(ContentPart::from_value(&json!({ "type": "tool_use" })).is_none());
    }

    #[test]
    fn search_result_renders_text_blocks_and_skips_empty() {
        let p = ContentPart::search_result(
            "doc:1#p3",
            "Spec p3",
            vec!["a".into(), String::new(), "b".into()],
        );
        let b = p.to_anthropic().unwrap();
        assert_eq!(b["content"].as_array().unwrap().len(), 2);
        assert_eq!(b["citations"], json!({ "enabled": true }));
        assert!(ContentPart::search_result("s", "t", vec![String::new()])
            .to_anthropic()
            .is_none());
        // The block must not itself carry citations (a 400 in user messages).
        assert!(b["content"][0].get("citations").is_none());
    }

    #[test]
    fn tool_output_splits_and_redacts() {
        let out = tool_output(
            json!({ "document": "Spec", "pages": 3 }),
            [ContentPart::file_document("file_secret", "Spec").with_reference("attachment:a1")],
        );
        let (summary, parts) = split_tool_result(&out);
        assert_eq!(summary, json!({ "document": "Spec", "pages": 3 }));
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].reference(), Some("attachment:a1"));

        let client = redact_for_client(&out);
        assert!(!client.to_string().contains("file_secret"));
        assert_eq!(client[TOOL_CONTENT_KEY][0]["reference"], "attachment:a1");
        assert_eq!(client["pages"], 3);

        // A result without content passes through untouched.
        let plain = json!([1, 2]);
        assert_eq!(split_tool_result(&plain).0, plain);
        assert_eq!(redact_for_client(&plain), plain);
        // A non-object summary is wrapped.
        assert_eq!(tool_output(json!("hi"), []), json!({ "result": "hi" }));
        assert_eq!(summary_text(&json!({})), "");
    }

    #[test]
    fn openai_degradation() {
        let doc = ContentPart::file_document("f", "Spec").with_fallback_text("page one text");
        assert!(doc.fallback_text().contains("page one text"));
        // A file document with fallback text becomes text for a user message.
        assert_eq!(doc.to_openai()["type"], "text");

        // A file document with no text becomes a note, never a file_id.
        let bare = ContentPart::file_document("file_x", "Plan");
        let note = bare.to_openai();
        assert_eq!(note["type"], "text");
        assert!(!note.to_string().contains("file_x"));

        // Base64 PDFs keep today's OpenRouter `file` part.
        let b64 = ContentPart::Document {
            source: Source::Base64 {
                media_type: "application/pdf".into(),
                data: "QUJD".into(),
            },
            title: Some("plan.pdf".into()),
            context: None,
            citations: false,
            reference: None,
            fallback_text: None,
        };
        assert_eq!(
            b64.to_openai(),
            json!({ "type": "file", "file": { "filename": "plan.pdf", "file_data": "data:application/pdf;base64,QUJD" } })
        );

        let arr = openai_content(json!([
            { "type": "text", "text": "hi" },
            { "type": "image_url", "image_url": { "url": "u" } },
            serde_json::to_value(&doc).unwrap(),
        ]));
        assert_eq!(arr[1]["type"], "image_url");
        assert_eq!(arr[2]["type"], "text");
    }

    #[test]
    fn citations_normalize_all_location_types_and_map_references() {
        let index = CitationIndex {
            documents: vec![
                IndexEntry {
                    title: Some("Spec".into()),
                    reference: Some("attachment:a1".into()),
                },
                IndexEntry {
                    title: Some("Plan".into()),
                    reference: Some("attachment:a2".into()),
                },
            ],
            search_results: vec![IndexEntry {
                title: Some("Spec p3".into()),
                reference: Some("attachment:a1#3".into()),
            }],
        };
        let page = index
            .citation(&json!({
                "type": "page_location", "cited_text": "x", "document_index": 1,
                "document_title": "Plan", "start_page_number": 4, "end_page_number": 5,
            }))
            .unwrap();
        assert_eq!(page.reference.as_deref(), Some("attachment:a2"));
        assert_eq!((page.start_page, page.end_page), (Some(4), Some(5)));

        // The index is wrong by one but the title identifies the document.
        let off = index
            .citation(&json!({
                "type": "page_location", "cited_text": "x", "document_index": 0,
                "document_title": "Plan", "start_page_number": 1, "end_page_number": 2,
            }))
            .unwrap();
        assert_eq!(off.reference.as_deref(), Some("attachment:a2"));

        let chars = index
            .citation(&json!({
                "type": "char_location", "cited_text": "x", "document_index": 0,
                "document_title": "Spec", "start_char_index": 0, "end_char_index": 9,
            }))
            .unwrap();
        assert_eq!((chars.start_char, chars.end_char), (Some(0), Some(9)));

        let block = index
            .citation(&json!({
                "type": "content_block_location", "cited_text": "x", "document_index": 0,
                "document_title": "Spec", "start_block_index": 2, "end_block_index": 3,
            }))
            .unwrap();
        assert_eq!(block.start_block, Some(2));

        let sr = index
            .citation(&json!({
                "type": "search_result_location", "cited_text": "x", "source": "doc:1#p3",
                "title": "Spec p3", "search_result_index": 0,
                "start_block_index": 0, "end_block_index": 1,
            }))
            .unwrap();
        assert_eq!(sr.reference.as_deref(), Some("attachment:a1#3"));
        assert_eq!(sr.source.as_deref(), Some("doc:1#p3"));

        let wire = serde_json::to_value(&page).unwrap();
        assert_eq!(wire["type"], "page_location");
        assert_eq!(wire["citedText"], "x");
        assert_eq!(wire["startPage"], 4);
        assert!(wire.get("startChar").is_none());
        let back: Citation = serde_json::from_value(wire).unwrap();
        assert_eq!(back, page);
    }

    #[test]
    fn text_part_carries_citations_only_when_present() {
        assert!(part_text_cited("a", &[]).get("citations").is_none());
        let c = CitationIndex::default()
            .citation(
                &json!({ "type": "page_location", "cited_text": "t", "document_index": 0,
                "document_title": "D", "start_page_number": 2, "end_page_number": 3 }),
            )
            .unwrap();
        let part = part_text_cited("a", &[c]);
        assert_eq!(part["citations"][0]["startPage"], 2);
    }

    #[test]
    fn redact_parts_hides_sources_in_persisted_messages() {
        let out = tool_output(
            json!({ "ok": true }),
            [ContentPart::file_document("file_secret", "T")],
        );
        let parts = json!([
            { "type": "text", "text": "hi" },
            { "type": "tool_result", "toolCallId": "c", "status": "success", "content": out },
        ]);
        let red = redact_parts(&parts);
        assert!(!red.to_string().contains("file_secret"));
        assert_eq!(red[1]["content"]["ok"], true);
    }
}
