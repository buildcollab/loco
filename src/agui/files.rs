//! # Anthropic Files API client
//!
//! [`AnthropicFiles`] uploads, inspects and deletes files with the Claude
//! [Files API] (`/v1/files`), so an agent can reference a PDF or an image by
//! `file_id` in a Messages request (a `document` / `image` block with
//! `source: {type: "file", file_id}`, see [`ContentPart`](crate::agui::content::ContentPart))
//! instead of sending its bytes with every request.
//!
//! It uses the same credentials as [`AnthropicProvider`](crate::agui::anthropic::AnthropicProvider):
//! build it from the `agui.provider` config with [`AnthropicFiles::from_config`]
//! (a copy of the config with another `api_key` gives a client with that key).
//! Calls retry 429 / 5xx / 529 and transport failures with the provider's
//! backoff. The Files API is out of beta: no `anthropic-beta` header is sent.
//!
//! ## Things to know
//!
//! - Files are scoped to the **workspace** of the API key, not to an end user.
//!   Never attach a `file_id` a user supplied; keep the user-to-file mapping in
//!   the app and attach ids server-side.
//! - Uploaded files are not downloadable, count against the organization's
//!   storage until deleted (or until `expires_in_seconds`, see
//!   [`UploadOptions`]), and cannot be modified. Operations on them are free;
//!   the content is billed as input tokens when a request uses it.
//! - A file name must be 1-255 characters without `< > : " | ? * \ /` or
//!   control characters; [`sanitize_filename`] is applied for you.
//!
//! [Files API]: https://platform.claude.com/docs/en/build-with-claude/files

use std::future::Future;

use bytes::Bytes;
use futures_util::stream::BoxStream;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::warn;

use crate::agui::anthropic::{ANTHROPIC_API_VERSION, ANTHROPIC_BASE_URL};
use crate::agui::provider::{
    backoff_delay, is_retryable_err, is_retryable_status, parse_retry_after,
};
use crate::config::ProviderConfig;

/// Metadata of an uploaded file (`GET /v1/files/{id}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileMetadata {
    /// The id to reference in a `source: {type: "file", file_id}`.
    pub id: String,
    #[serde(default)]
    pub filename: String,
    #[serde(default)]
    pub mime_type: String,
    #[serde(default)]
    pub size_bytes: i64,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub downloadable: bool,
    /// When the file expires (RFC 3339), if an expiry was set at upload.
    #[serde(default)]
    pub expires_at: Option<String>,
}

/// One page of `GET /v1/files` (newest first).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilePage {
    /// The files of this page.
    #[serde(default)]
    pub data: Vec<FileMetadata>,
    /// The cursor of the next page, `None` on the last one.
    #[serde(default)]
    pub next_page: Option<String>,
}

/// Options of an upload.
#[derive(Debug, Clone, Copy, Default)]
pub struct UploadOptions {
    /// Have the file expire after this many seconds (3 600 to 7 776 000).
    /// Set once at upload; a cheap backstop against files that are never
    /// deleted.
    pub expires_in_seconds: Option<u64>,
}

/// A Files API failure.
#[derive(Debug, thiserror::Error)]
pub enum FilesError {
    /// `404`: the file does not exist (or is not in this workspace). For a
    /// stored `file_id` this means "upload it again".
    #[error("file not found: {0}")]
    NotFound(String),
    /// The API refused the request.
    #[error("anthropic files API returned {status} ({error_type}): {message}")]
    Api {
        status: u16,
        error_type: String,
        message: String,
    },
    /// The request could not be sent or the response could not be read.
    #[error("anthropic files request failed: {0}")]
    Transport(String),
    /// The caller's byte source failed.
    #[error("could not read the upload source: {0}")]
    Source(String),
}

impl FilesError {
    /// Whether this is a `404` (a stale or foreign `file_id`).
    #[must_use]
    pub const fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound(_))
    }
}

impl From<FilesError> for crate::Error {
    fn from(e: FilesError) -> Self {
        Self::Message(e.to_string())
    }
}

/// A file name the Files API accepts: forbidden characters become `_`, the
/// length is cut to 255 characters, and an empty name becomes `file`.
#[must_use]
pub fn sanitize_filename(name: &str) -> String {
    let cleaned: String = name
        .trim()
        .chars()
        .map(|c| {
            if matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*' | '\\' | '/') || c.is_control() {
                '_'
            } else {
                c
            }
        })
        .take(255)
        .collect();
    if cleaned.is_empty() {
        "file".to_string()
    } else {
        cleaned
    }
}

/// A byte stream an upload reads from (an object-storage download, say).
pub type UploadStream = BoxStream<'static, std::io::Result<Bytes>>;

/// Client for the Anthropic Files API.
#[derive(Clone)]
pub struct AnthropicFiles {
    api_key: String,
    base_url: String,
    api_version: String,
    max_retries: usize,
    /// The `anthropic-workspace-id` header of every request.
    workspace_id: Option<String>,
    client: reqwest013::Client,
}

impl std::fmt::Debug for AnthropicFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnthropicFiles")
            .field("base_url", &self.base_url)
            .field("api_version", &self.api_version)
            .finish_non_exhaustive()
    }
}

impl AnthropicFiles {
    /// A client for `api_key`. `base_url` defaults to
    /// [`ANTHROPIC_BASE_URL`].
    #[must_use]
    pub fn new(api_key: impl Into<String>, base_url: Option<String>) -> Self {
        crate::tls_provider::ensure_ring_provider();
        Self {
            api_key: api_key.into(),
            base_url: base_url
                .filter(|u| !u.trim().is_empty())
                .unwrap_or_else(|| ANTHROPIC_BASE_URL.to_string()),
            api_version: ANTHROPIC_API_VERSION.to_string(),
            max_retries: 2,
            workspace_id: None,
            client: reqwest013::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(10))
                .build()
                .unwrap_or_default(),
        }
    }

    /// The client for `agui.provider` when it is `kind: anthropic` (same key,
    /// base URL, `anthropic-version` and retry budget as the provider), else
    /// `None`.
    #[must_use]
    pub fn from_config(cfg: &ProviderConfig) -> Option<Self> {
        let ProviderConfig::Anthropic(a) = cfg else {
            return None;
        };
        let mut files = Self::new(a.common.api_key.clone(), a.common.base_url.clone());
        if let Some(v) = a.api_version.as_ref().filter(|v| !v.trim().is_empty()) {
            files.api_version.clone_from(v);
        }
        if let Some(n) = a.max_retries {
            files.max_retries = n;
        }
        files.workspace_id = a.workspace_id.clone().filter(|w| !w.trim().is_empty());
        Some(files)
    }

    /// The same client for another workspace: every request carries
    /// `anthropic-workspace-id: <workspace_id>` (`None` sends none). A file
    /// belongs to one workspace, so upload, get, list and delete must all be
    /// made for the workspace the file lives in.
    #[must_use]
    pub fn in_workspace(&self, workspace_id: Option<String>) -> Self {
        Self {
            api_key: self.api_key.clone(),
            base_url: self.base_url.clone(),
            api_version: self.api_version.clone(),
            max_retries: self.max_retries,
            workspace_id: workspace_id.filter(|w| !w.trim().is_empty()),
            client: self.client.clone(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}/v1/files{path}", self.base_url.trim_end_matches('/'))
    }

    fn request(&self, method: reqwest013::Method, path: &str) -> reqwest013::RequestBuilder {
        let req = self
            .client
            .request(method, self.url(path))
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", &self.api_version);
        match &self.workspace_id {
            Some(w) => req.header("anthropic-workspace-id", w),
            None => req,
        }
    }

    /// Send the request `build` makes (a fresh one per attempt), retrying
    /// transient failures, and return the successful response.
    async fn send<F, Fut>(&self, what: &str, build: F) -> Result<reqwest013::Response, FilesError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<reqwest013::RequestBuilder, FilesError>>,
    {
        let mut attempt: u32 = 0;
        loop {
            let req = build().await?;
            match req.send().await {
                Ok(resp) if resp.status().is_success() => return Ok(resp),
                Ok(resp) => {
                    let status = resp.status();
                    let retry_after = parse_retry_after(&resp);
                    let text = resp.text().await.unwrap_or_default();
                    if is_retryable_status(status) && (attempt as usize) < self.max_retries {
                        let delay = retry_after.unwrap_or_else(|| backoff_delay(attempt));
                        warn!(target: "loco_rs::agui", %status, attempt, what, "files API retry (status)");
                        tokio::time::sleep(delay).await;
                        attempt += 1;
                        continue;
                    }
                    return Err(api_error(status.as_u16(), &text));
                }
                Err(e) => {
                    if is_retryable_err(&e) && (attempt as usize) < self.max_retries {
                        warn!(target: "loco_rs::agui", error = %e, attempt, what, "files API retry (transport)");
                        tokio::time::sleep(backoff_delay(attempt)).await;
                        attempt += 1;
                        continue;
                    }
                    return Err(FilesError::Transport(e.to_string()));
                }
            }
        }
    }

    async fn json<T: for<'de> Deserialize<'de>>(
        resp: reqwest013::Response,
    ) -> Result<T, FilesError> {
        resp.json::<T>()
            .await
            .map_err(|e| FilesError::Transport(format!("bad response body: {e}")))
    }

    /// Upload `data` as a file. The body is kept in memory, so a transient
    /// failure is retried; for large files read from storage use
    /// [`upload_stream`](Self::upload_stream).
    ///
    /// # Errors
    /// [`FilesError`] when the API refuses the file (too large, bad name,
    /// storage full) or cannot be reached after the retries.
    pub async fn upload(
        &self,
        filename: &str,
        media_type: &str,
        data: impl Into<Bytes>,
        opts: UploadOptions,
    ) -> Result<FileMetadata, FilesError> {
        let data: Bytes = data.into();
        let form = Multipart::new(filename, media_type, opts);
        let resp = self
            .send("upload", || {
                let req = self
                    .request(reqwest013::Method::POST, "")
                    .header(reqwest013::header::CONTENT_TYPE, form.content_type())
                    .body(form.body(&data));
                async move { Ok(req) }
            })
            .await?;
        Self::json(resp).await
    }

    /// Upload a file without holding it in memory: `open` is called for each
    /// attempt (so a retry reads the source again, for example by re-opening an
    /// S3 object) and returns the byte stream, which must yield exactly
    /// `content_length` bytes.
    ///
    /// # Errors
    /// As [`upload`](Self::upload), and [`FilesError::Source`] when `open`
    /// fails.
    pub async fn upload_stream<F, Fut>(
        &self,
        filename: &str,
        media_type: &str,
        content_length: u64,
        open: F,
        opts: UploadOptions,
    ) -> Result<FileMetadata, FilesError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<UploadStream, FilesError>>,
    {
        let form = Multipart::new(filename, media_type, opts);
        let resp = self
            .send("upload", || async {
                let source = open().await?;
                let head = Bytes::from(form.head());
                let tail = Bytes::from(form.tail());
                let total = head.len() as u64 + content_length + tail.len() as u64;
                let body = futures_util::stream::once(async move { Ok::<_, std::io::Error>(head) })
                    .chain(source)
                    .chain(futures_util::stream::once(async move {
                        Ok::<_, std::io::Error>(tail)
                    }));
                Ok(self
                    .request(reqwest013::Method::POST, "")
                    .header(reqwest013::header::CONTENT_TYPE, form.content_type())
                    .header(reqwest013::header::CONTENT_LENGTH, total)
                    .body(reqwest013::Body::wrap_stream(body)))
            })
            .await?;
        Self::json(resp).await
    }

    /// Get a file's metadata (also the cheap way to ask "does this `file_id`
    /// still exist?"; a missing file is [`FilesError::NotFound`]).
    ///
    /// # Errors
    /// [`FilesError::NotFound`] for a missing or expired-and-purged file.
    pub async fn metadata(&self, file_id: &str) -> Result<FileMetadata, FilesError> {
        let resp = self
            .send("metadata", || {
                let req = self.request(reqwest013::Method::GET, &format!("/{file_id}"));
                async move { Ok(req) }
            })
            .await
            .map_err(|e| not_found(e, file_id))?;
        Self::json(resp).await
    }

    /// One page of the workspace's files, newest first. `limit` is clamped to
    /// the API's 1 to 1000; `page` is the previous page's `next_page`.
    ///
    /// # Errors
    /// [`FilesError`] when the API refuses or cannot be reached.
    pub async fn list_page(&self, limit: u32, page: Option<&str>) -> Result<FilePage, FilesError> {
        let limit = limit.clamp(1, 1000).to_string();
        let resp = self
            .send("list", || {
                let mut req = self
                    .request(reqwest013::Method::GET, "")
                    .query(&[("limit", limit.as_str())]);
                if let Some(p) = page {
                    req = req.query(&[("page", p)]);
                }
                async move { Ok(req) }
            })
            .await?;
        Self::json(resp).await
    }

    /// Every file of the workspace, following the pagination (at most
    /// `max_files`, so a runaway workspace cannot loop forever).
    ///
    /// # Errors
    /// As [`list_page`](Self::list_page).
    pub async fn list_all(&self, max_files: usize) -> Result<Vec<FileMetadata>, FilesError> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let page = self.list_page(1000, cursor.as_deref()).await?;
            out.extend(page.data);
            match page.next_page {
                Some(next) if out.len() < max_files => cursor = Some(next),
                _ => break,
            }
        }
        out.truncate(max_files);
        Ok(out)
    }

    /// Delete a file. A file that is already gone is an `Ok(false)`; `Ok(true)`
    /// means it was deleted now.
    ///
    /// # Errors
    /// [`FilesError`] for anything but success or "not found".
    pub async fn delete(&self, file_id: &str) -> Result<bool, FilesError> {
        match self
            .send("delete", || {
                let req = self.request(reqwest013::Method::DELETE, &format!("/{file_id}"));
                async move { Ok(req) }
            })
            .await
        {
            Ok(_) => Ok(true),
            Err(e) => match not_found(e, file_id) {
                FilesError::NotFound(_) => Ok(false),
                other => Err(other),
            },
        }
    }
}

/// A 404 as [`FilesError::NotFound`] for `file_id`.
fn not_found(e: FilesError, file_id: &str) -> FilesError {
    match e {
        FilesError::Api { status: 404, .. } => FilesError::NotFound(file_id.to_string()),
        other => other,
    }
}

/// An error from a non-success response: the API's `{"error": {"type",
/// "message"}}` when the body has it.
fn api_error(status: u16, body: &str) -> FilesError {
    let parsed: Option<Value> = serde_json::from_str(body).ok();
    let field = |k: &str| {
        parsed
            .as_ref()
            .and_then(|v| v.get("error"))
            .and_then(|e| e.get(k))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    FilesError::Api {
        status,
        error_type: field("type").unwrap_or_else(|| "unknown".to_string()),
        message: field("message").unwrap_or_else(|| body.chars().take(300).collect()),
    }
}

/// A `multipart/form-data` upload body: an optional `expires_in_seconds` field
/// and the `file` part.
struct Multipart {
    boundary: String,
    filename: String,
    media_type: String,
    expires: Option<u64>,
}

impl Multipart {
    fn new(filename: &str, media_type: &str, opts: UploadOptions) -> Self {
        Self {
            boundary: format!("loco-{}", uuid::Uuid::new_v4().simple()),
            filename: sanitize_filename(filename),
            media_type: media_type.to_string(),
            expires: opts.expires_in_seconds,
        }
    }

    fn content_type(&self) -> String {
        format!("multipart/form-data; boundary={}", self.boundary)
    }

    /// Everything before the file bytes.
    fn head(&self) -> Vec<u8> {
        let mut h = String::new();
        if let Some(secs) = self.expires {
            h.push_str(&format!(
                "--{}\r\nContent-Disposition: form-data; name=\"expires_in_seconds\"\r\n\r\n{secs}\r\n",
                self.boundary
            ));
        }
        h.push_str(&format!(
            "--{}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{}\"\r\nContent-Type: {}\r\n\r\n",
            self.boundary, self.filename, self.media_type
        ));
        h.into_bytes()
    }

    /// Everything after the file bytes.
    fn tail(&self) -> Vec<u8> {
        format!("\r\n--{}--\r\n", self.boundary).into_bytes()
    }

    fn body(&self, data: &[u8]) -> Vec<u8> {
        let mut out = self.head();
        out.extend_from_slice(data);
        out.extend_from_slice(&self.tail());
        out
    }
}

#[cfg(all(test, feature = "agui"))]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Serve `responses` (raw HTTP) to successive connections on a loopback
    /// port: the base URL and the raw requests received (head and body).
    async fn serve(responses: Vec<String>) -> (String, Arc<Mutex<Vec<(String, Vec<u8>)>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let log = Arc::new(Mutex::new(Vec::new()));
        let out = log.clone();
        tokio::spawn(async move {
            for response in responses {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut data = Vec::new();
                let mut tmp = [0u8; 8192];
                let (head, body) = loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    data.extend_from_slice(&tmp[..n]);
                    if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&data[..at]).to_string();
                        let len = head
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse::<usize>().unwrap())
                            })
                            .unwrap_or(0);
                        if data.len() >= at + 4 + len {
                            break (head, data[at + 4..at + 4 + len].to_vec());
                        }
                    }
                    if n == 0 {
                        break (String::new(), Vec::new());
                    }
                };
                log.lock().unwrap().push((head, body));
                sock.write_all(response.as_bytes()).await.unwrap();
                sock.shutdown().await.ok();
            }
        });
        (url, out)
    }

    fn http(status: &str, headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\ncontent-type: application/json\r\n{headers}\r\n{body}",
            body.len()
        )
    }

    const META: &str = r#"{"id":"file_01","type":"file","filename":"plan.pdf","mime_type":"application/pdf","size_bytes":9,"created_at":"2026-12-01T00:00:00Z","downloadable":false,"expires_at":null}"#;

    #[test]
    fn filenames_are_made_valid() {
        assert_eq!(sanitize_filename("a/b:c?.pdf"), "a_b_c_.pdf");
        assert_eq!(sanitize_filename(""), "file");
        assert_eq!(sanitize_filename("  \n"), "file");
        assert_eq!(sanitize_filename(&"x".repeat(400)).chars().count(), 255);
        assert_eq!(
            sanitize_filename("Grundriss 1. OG.pdf"),
            "Grundriss 1. OG.pdf"
        );
    }

    #[test]
    fn from_config_only_for_the_anthropic_kind() {
        let a: ProviderConfig = serde_yaml::from_str(
            "kind: anthropic\napi_key: k\nbase_url: http://x\napi_version: v9\nmax_retries: 5\n",
        )
        .unwrap();
        let f = AnthropicFiles::from_config(&a).unwrap();
        assert_eq!(f.base_url, "http://x");
        assert_eq!(f.api_version, "v9");
        assert_eq!(f.max_retries, 5);
        let o: ProviderConfig = serde_yaml::from_str("kind: openrouter\napi_key: k\n").unwrap();
        assert!(AnthropicFiles::from_config(&o).is_none());
    }

    #[tokio::test]
    async fn upload_sends_multipart_with_name_type_and_headers() {
        let (url, log) = serve(vec![http("200 OK", "", META)]).await;
        let files = AnthropicFiles::new("sk-secret", Some(url));
        let meta = files
            .upload(
                "plan.pdf",
                "application/pdf",
                b"%PDF-1.7\n".to_vec(),
                UploadOptions {
                    expires_in_seconds: Some(3600),
                },
            )
            .await
            .unwrap();
        assert_eq!(meta.id, "file_01");
        assert_eq!(meta.size_bytes, 9);
        let log = log.lock().unwrap();
        let (head, body) = &log[0];
        let lower = head.to_ascii_lowercase();
        assert!(lower.starts_with("post /v1/files "), "{head}");
        assert!(lower.contains("x-api-key: sk-secret"));
        assert!(lower.contains("anthropic-version: 2026-10-21"));
        assert!(!lower.contains("anthropic-beta"), "the Files API is stable");
        assert!(lower.contains("content-type: multipart/form-data; boundary=loco-"));
        let body = String::from_utf8_lossy(body);
        assert!(body.contains("name=\"file\"; filename=\"plan.pdf\""));
        assert!(body.contains("Content-Type: application/pdf\r\n\r\n%PDF-1.7\n"));
        assert!(body.contains("name=\"expires_in_seconds\"\r\n\r\n3600"));
        assert!(body.trim_end().ends_with("--"));
    }

    #[tokio::test]
    async fn upload_stream_sends_a_correct_length_body_and_retries_by_reopening() {
        let (url, log) = serve(vec![
            http(
                "529 Overloaded",
                "retry-after: 0\r\n",
                r#"{"type":"error","error":{"type":"overloaded_error","message":"busy"}}"#,
            ),
            http("200 OK", "", META),
        ])
        .await;
        let files = AnthropicFiles::new("k", Some(url));
        let opened = Arc::new(Mutex::new(0));
        let counter = opened.clone();
        let meta = files
            .upload_stream(
                "plan.pdf",
                "application/pdf",
                6,
                move || {
                    *counter.lock().unwrap() += 1;
                    async {
                        let chunks: Vec<std::io::Result<Bytes>> = vec![
                            Ok(Bytes::from_static(b"abc")),
                            Ok(Bytes::from_static(b"def")),
                        ];
                        Ok(futures_util::stream::iter(chunks).boxed())
                    }
                },
                UploadOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(meta.id, "file_01");
        assert_eq!(
            *opened.lock().unwrap(),
            2,
            "the source is re-opened for the retry"
        );
        let log = log.lock().unwrap();
        assert_eq!(log.len(), 2);
        let body = String::from_utf8_lossy(&log[1].1);
        assert!(body.contains("\r\n\r\nabcdef\r\n--loco-"), "{body}");
    }

    #[tokio::test]
    async fn upload_stream_surfaces_a_source_failure() {
        let files = AnthropicFiles::new("k", Some("http://127.0.0.1:1".into()));
        let err = files
            .upload_stream(
                "a.pdf",
                "application/pdf",
                1,
                || async { Err(FilesError::Source("s3 gone".into())) },
                UploadOptions::default(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, FilesError::Source(_)), "{err}");
    }

    #[tokio::test]
    async fn list_all_follows_next_page() {
        let (url, log) = serve(vec![
            http(
                "200 OK",
                "",
                &format!(r#"{{"data":[{META}],"next_page":"page_2"}}"#),
            ),
            http(
                "200 OK",
                "",
                r#"{"data":[{"id":"file_02"}],"next_page":null}"#,
            ),
        ])
        .await;
        let files = AnthropicFiles::new("k", Some(url));
        let all = files.list_all(100).await.unwrap();
        assert_eq!(
            all.iter().map(|f| f.id.as_str()).collect::<Vec<_>>(),
            ["file_01", "file_02"]
        );
        let log = log.lock().unwrap();
        assert!(
            log[0].0.starts_with("GET /v1/files?limit=1000 "),
            "{}",
            log[0].0
        );
        assert!(log[1].0.contains("limit=1000&page=page_2"), "{}", log[1].0);
    }

    #[tokio::test]
    async fn the_workspace_header_is_sent_on_every_files_request() {
        let (url, log) = serve(vec![
            http("200 OK", "", META),
            http("200 OK", "", META),
            http("200 OK", "", r#"{"data":[],"next_page":null}"#),
            http("200 OK", "", r#"{"id":"file_01","type":"file_deleted"}"#),
            http("200 OK", "", META),
        ])
        .await;
        let files = AnthropicFiles::new("k", Some(url)).in_workspace(Some("wrkspc_01ABC".into()));
        files
            .upload(
                "plan.pdf",
                "application/pdf",
                b"%PDF".to_vec(),
                UploadOptions::default(),
            )
            .await
            .unwrap();
        files.metadata("file_01").await.unwrap();
        files.list_page(10, None).await.unwrap();
        files.delete("file_01").await.unwrap();
        // The config's static workspace is picked up too.
        let cfg: ProviderConfig = serde_yaml::from_str(&format!(
            "kind: anthropic\napi_key: k\nbase_url: {}\nworkspace_id: wrkspc_01ABC\n",
            files.base_url
        ))
        .unwrap();
        AnthropicFiles::from_config(&cfg)
            .unwrap()
            .metadata("file_01")
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.len(), 5);
        for (head, _) in log.iter() {
            assert!(
                head.to_ascii_lowercase()
                    .contains("anthropic-workspace-id: wrkspc_01abc"),
                "{head}"
            );
        }
        // Without a workspace there is no header.
        let (url, log) = serve(vec![http("200 OK", "", META)]).await;
        AnthropicFiles::new("k", Some(url))
            .metadata("file_01")
            .await
            .unwrap();
        assert!(!log.lock().unwrap()[0]
            .0
            .to_ascii_lowercase()
            .contains("workspace"));
    }

    #[tokio::test]
    async fn metadata_and_not_found() {
        let (url, log) = serve(vec![
            http("200 OK", "", META),
            http(
                "404 Not Found",
                "",
                r#"{"type":"error","error":{"type":"not_found_error","message":"File `file_gone` not found."}}"#,
            ),
        ])
        .await;
        let files = AnthropicFiles::new("k", Some(url));
        assert_eq!(
            files.metadata("file_01").await.unwrap().filename,
            "plan.pdf"
        );
        let err = files.metadata("file_gone").await.unwrap_err();
        assert!(err.is_not_found(), "{err}");
        let log = log.lock().unwrap();
        assert!(log[0].0.starts_with("GET /v1/files/file_01 "));
        assert!(log[1].0.starts_with("GET /v1/files/file_gone "));
    }

    #[tokio::test]
    async fn delete_reports_whether_the_file_existed() {
        let (url, log) = serve(vec![
            http("200 OK", "", r#"{"id":"file_01","type":"file_deleted"}"#),
            http(
                "404 Not Found",
                "",
                r#"{"type":"error","error":{"type":"not_found_error","message":"gone"}}"#,
            ),
            http(
                "403 Forbidden",
                "",
                r#"{"type":"error","error":{"type":"permission_error","message":"no"}}"#,
            ),
        ])
        .await;
        let files = AnthropicFiles::new("k", Some(url));
        assert!(files.delete("file_01").await.unwrap());
        assert!(
            !files.delete("file_01").await.unwrap(),
            "already deleted is not an error"
        );
        let err = files.delete("file_01").await.unwrap_err();
        assert!(matches!(err, FilesError::Api { status: 403, .. }), "{err}");
        assert!(log.lock().unwrap()[0]
            .0
            .starts_with("DELETE /v1/files/file_01 "));
    }

    #[tokio::test]
    async fn non_retryable_errors_are_not_retried_and_carry_the_api_message() {
        let (url, log) = serve(vec![http(
            "400 Bad Request",
            "",
            r#"{"type":"error","error":{"type":"invalid_request_error","message":"Invalid file name"}}"#,
        )])
        .await;
        let files = AnthropicFiles::new("k", Some(url));
        let err = files
            .upload(
                "x.pdf",
                "application/pdf",
                b"x".to_vec(),
                UploadOptions::default(),
            )
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("400") && msg.contains("Invalid file name"),
            "{msg}"
        );
        assert_eq!(log.lock().unwrap().len(), 1);
    }
}
