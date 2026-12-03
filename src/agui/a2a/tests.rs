//! End-to-end tests of the A2A interface: real requests through the mounted
//! router, the a2a-rs bindings and handler, down to a run on the stub provider.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt;

use super::{router, A2aOptions};
use crate::agui::agent::{AgentRegistry, Principal};
use crate::agui::entities::agent_runs;
use crate::agui::scope::ScopeResolver;
use crate::agui::service;
use crate::agui::task::{self, NewTask};
use crate::agui::worker::tests::{agent_app, conversation};
use crate::app::AppContext;
use sea_orm::EntityTrait;

const SECRET: &str = "PqRwLF2rhHe8J22oBeHy";

/// Tenants callers by an `x-org` header.
struct OrgScope;

#[async_trait::async_trait]
impl ScopeResolver for OrgScope {
    async fn resolve(
        &self,
        _ctx: &AppContext,
        parts: &axum::http::request::Parts,
        _principal: &Principal,
    ) -> crate::Result<Option<Value>> {
        Ok(parts
            .headers
            .get("x-org")
            .and_then(|v| v.to_str().ok())
            .map(|org| json!({ "org": org })))
    }
}

struct App {
    ctx: AppContext,
    registry: Arc<AgentRegistry>,
    router: axum::Router,
    org: Option<&'static str>,
    token: Option<String>,
}

impl App {
    async fn new(opts: impl FnOnce(A2aOptions) -> A2aOptions) -> Self {
        let (mut ctx, registry) = agent_app().await;
        ctx.config.auth = Some(crate::config::Auth {
            jwt: Some(crate::config::JWT {
                location: None,
                secret: SECRET.to_string(),
                expiration: 600,
            }),
            ..Default::default()
        });
        let opts = opts(A2aOptions::new("https://app.test").scope(Arc::new(OrgScope)));
        let router = router(&ctx, registry.clone(), opts);
        Self {
            ctx,
            registry,
            router,
            org: Some("acme"),
            token: None,
        }
    }

    /// An app that accepts anonymous callers (most tests are not about auth).
    async fn open() -> Self {
        Self::new(A2aOptions::allow_anonymous).await
    }

    fn as_org(&self, org: &'static str) -> Self {
        Self {
            ctx: self.ctx.clone(),
            registry: self.registry.clone(),
            router: self.router.clone(),
            org: Some(org),
            token: self.token.clone(),
        }
    }

    async fn raw(&self, method: &str, path: &str, body: Option<Value>) -> (StatusCode, String) {
        let mut req = Request::builder()
            .method(method)
            .uri(format!("/a2a/echo{path}"))
            .header("a2a-version", "1.0")
            .header("content-type", "application/json");
        if let Some(org) = self.org {
            req = req.header("x-org", org);
        }
        if let Some(token) = &self.token {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        let body = body.map_or_else(Body::empty, |b| Body::from(b.to_string()));
        let res = self
            .router
            .clone()
            .oneshot(req.body(body).unwrap())
            .await
            .unwrap();
        let status = res.status();
        let bytes = tokio::time::timeout(
            Duration::from_secs(10),
            axum::body::to_bytes(res.into_body(), usize::MAX),
        )
        .await
        .expect("response body ends")
        .unwrap();
        (status, String::from_utf8_lossy(&bytes).to_string())
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (StatusCode, Value) {
        let (status, text) = self.raw(method, path, body).await;
        let json = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text }));
        (status, json)
    }

    /// Send a message over the HTTP+JSON binding and return the task.
    async fn send(&self, text: &str, extra: Value) -> Value {
        let mut message = json!({
            "messageId": uuid::Uuid::new_v4().to_string(),
            "role": "ROLE_USER",
            "parts": [{ "text": text }],
        });
        for (k, v) in extra.as_object().into_iter().flatten() {
            message[k] = v.clone();
        }
        let (status, body) = self
            .call("POST", "/message:send", Some(json!({ "message": message })))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["task"].clone()
    }

    async fn rpc(&self, method: &str, params: Value) -> Value {
        let (status, body) = self
            .call(
                "POST",
                "/jsonrpc",
                Some(json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params })),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }
}

fn state(task: &Value) -> &str {
    task["status"]["state"].as_str().unwrap_or_default()
}

fn response_text(task: &Value) -> String {
    task["artifacts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|a| a["artifactId"] == "response")
        .flat_map(|a| a["parts"].as_array().cloned().unwrap_or_default())
        .filter_map(|p| p["text"].as_str().map(String::from))
        .collect()
}

#[tokio::test]
async fn the_agent_card_describes_the_interface() {
    let app = App::new(|o| o.default_agent("echo")).await;
    let (status, card) = app.call("GET", "/.well-known/agent-card.json", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(card["name"], "echo");
    assert_eq!(card["capabilities"]["streaming"], true);
    assert_eq!(card["skills"][0]["id"], "echo");
    assert!(!card["skills"][0]["tags"].as_array().unwrap().is_empty());
    let interfaces = card["supportedInterfaces"].as_array().unwrap();
    assert_eq!(interfaces[0]["url"], "https://app.test/a2a/echo/jsonrpc");
    assert_eq!(interfaces[0]["protocolBinding"], "JSONRPC");
    assert_eq!(interfaces[1]["url"], "https://app.test/a2a/echo");
    assert_eq!(interfaces[1]["protocolBinding"], "HTTP+JSON");
    // Authentication is required by default, and the card says how.
    assert_eq!(
        card["securitySchemes"]["bearer"]["httpAuthSecurityScheme"]["scheme"],
        "Bearer"
    );

    // The default agent's card is also at the origin's well-known path.
    let res = app
        .router
        .clone()
        .oneshot(
            Request::get("/.well-known/agent-card.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn requests_need_a_valid_token_unless_anonymous_is_allowed() {
    let mut app = App::new(|o| o).await;
    let body = json!({ "message": { "messageId": "m1", "role": "ROLE_USER", "parts": [{ "text": "hi" }] } });
    let (status, _) = app.call("POST", "/message:send", Some(body.clone())).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = app.call("GET", "/tasks", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // The card stays public.
    let (status, _) = app.call("GET", "/.well-known/agent-card.json", None).await;
    assert_eq!(status, StatusCode::OK);

    app.token = Some("not-a-token".to_string());
    let (status, _) = app.call("GET", "/tasks", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    app.token = Some(
        crate::auth::jwt::JWT::new(SECRET)
            .generate_token(600, "user-7".to_string(), serde_json::Map::new())
            .unwrap(),
    );
    let (status, body) = app.call("POST", "/message:send", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(state(&body["task"]), "TASK_STATE_COMPLETED");
    // The run is attributed to the token's subject.
    let id = body["task"]["id"].as_str().unwrap();
    let record = task::get(&app.ctx.db, id).await.unwrap().unwrap();
    assert_eq!(record.subject.as_deref(), Some("user-7"));
}

#[tokio::test]
async fn a_message_runs_to_a_completed_task() {
    let app = App::open().await;
    let task = app.send("hello there", json!({})).await;
    assert_eq!(state(&task), "TASK_STATE_COMPLETED");
    assert!(response_text(&task).starts_with("Hello from"));
    assert!(task["status"]["timestamp"].as_str().unwrap().ends_with('Z'));
    let id = task["id"].as_str().unwrap();
    let context = task["contextId"].as_str().unwrap();
    assert!(uuid::Uuid::parse_str(context).is_ok());

    // The task is readable afterwards, with its history.
    let (status, got) = app.call("GET", &format!("/tasks/{id}"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(got["id"], id);
    assert_eq!(state(&got), "TASK_STATE_COMPLETED");
    let roles: Vec<&str> = got["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert_eq!(roles, ["ROLE_USER", "ROLE_AGENT"]);
    assert_eq!(got["history"][0]["parts"][0]["text"], "hello there");
    // historyLength=0 leaves the history out.
    let (_, short) = app
        .call("GET", &format!("/tasks/{id}?historyLength=0"), None)
        .await;
    assert!(short["history"].as_array().is_none_or(Vec::is_empty));

    // A finished task takes no more messages (A2A §3.1.1).
    let (status, err) = app
        .call(
            "POST",
            "/message:send",
            Some(json!({ "message": {
                "messageId": "again", "role": "ROLE_USER", "taskId": id,
                "parts": [{ "text": "and another thing" }],
            }})),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
    assert!(err.to_string().contains("UNSUPPORTED_OPERATION"), "{err}");

    // A follow-up in the same context is a new task that sees the conversation.
    let next = app.send("and again", json!({ "contextId": context })).await;
    assert_eq!(next["contextId"], context);
    assert_ne!(next["id"], id);
    assert_eq!(state(&next), "TASK_STATE_COMPLETED");
}

#[tokio::test]
async fn json_rpc_binding_serves_the_same_operations() {
    let app = App::open().await;
    let sent = app
        .rpc(
            "SendMessage",
            json!({ "message": { "messageId": "m1", "role": "ROLE_USER", "parts": [{ "text": "hello" }] } }),
        )
        .await;
    let task = &sent["result"]["task"];
    assert_eq!(state(task), "TASK_STATE_COMPLETED", "{sent}");
    let id = task["id"].as_str().unwrap();

    let got = app.rpc("GetTask", json!({ "id": id })).await;
    assert_eq!(got["result"]["id"], id);

    let missing = app.rpc("GetTask", json!({ "id": "no-such-task" })).await;
    assert_eq!(missing["error"]["code"], -32001, "{missing}");

    let cancel = app.rpc("CancelTask", json!({ "id": id })).await;
    assert_eq!(cancel["error"]["code"], -32002, "{cancel}");

    let unknown = app.rpc("NoSuchMethod", json!({})).await;
    assert_eq!(unknown["error"]["code"], -32601);
}

#[tokio::test]
async fn a_streamed_message_opens_with_the_task_and_ends_when_it_does() {
    let app = App::open().await;
    let (status, body) = app
        .raw(
            "POST",
            "/message:stream",
            Some(json!({ "message": { "messageId": "m1", "role": "ROLE_USER", "parts": [{ "text": "hello" }] } })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let events: Vec<Value> = body
        .lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .filter_map(|d| serde_json::from_str(d.trim()).ok())
        .collect();
    assert!(
        events[0].get("task").is_some(),
        "first event is the task: {body}"
    );
    let last = events.last().unwrap();
    let id = events[0]["task"]["id"].as_str().unwrap();
    // A run that settles before the stream opens is delivered whole, as the
    // task; otherwise its answer follows in chunks and a final status.
    let text = if events.len() == 1 {
        assert_eq!(state(&last["task"]), "TASK_STATE_COMPLETED", "{body}");
        response_text(&last["task"])
    } else {
        let chunks: Vec<&Value> = events
            .iter()
            .filter(|e| e.get("artifactUpdate").is_some())
            .collect();
        assert_eq!(chunks.last().unwrap()["artifactUpdate"]["lastChunk"], true);
        assert_eq!(
            last["statusUpdate"]["status"]["state"], "TASK_STATE_COMPLETED",
            "{body}"
        );
        chunks
            .iter()
            .filter_map(|e| e["artifactUpdate"]["artifact"]["parts"][0]["text"].as_str())
            .collect()
    };
    assert!(text.starts_with("Hello from"), "{body}");

    // What was streamed is what the task now holds.
    let (_, got) = app.call("GET", &format!("/tasks/{id}"), None).await;
    assert_eq!(response_text(&got), text);
}

#[tokio::test]
async fn a_task_that_needs_input_continues_under_the_same_id() {
    let app = App::open().await;
    // A write intent makes the stub call a tool that needs approval.
    let paused = app.send("create a note", json!({})).await;
    assert_eq!(state(&paused), "TASK_STATE_INPUT_REQUIRED");
    let id = paused["id"].as_str().unwrap();
    let ask = &paused["status"]["message"];
    assert_eq!(ask["role"], "ROLE_AGENT");
    assert!(ask["parts"][0]["text"]
        .as_str()
        .unwrap()
        .contains("Approval"));
    assert!(ask["parts"][1]["data"]["interrupt"]["id"].is_string());

    // Subscribing to a task between turns yields the task and ends.
    let (status, body) = app
        .raw("POST", &format!("/tasks/{id}:subscribe"), None)
        .await;
    let (status, body) = if status == StatusCode::METHOD_NOT_ALLOWED {
        app.raw("GET", &format!("/tasks/{id}:subscribe"), None)
            .await
    } else {
        (status, body)
    };
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains("TASK_STATE_INPUT_REQUIRED"), "{body}");

    // The answer goes to the same task (A2A §3.4.3).
    let done = app
        .send(
            "deny",
            json!({ "taskId": id, "contextId": paused["contextId"] }),
        )
        .await;
    assert_eq!(done["id"], id);
    assert_eq!(state(&done), "TASK_STATE_COMPLETED");

    // One task, two runs.
    let runs = agent_runs::Entity::find().all(&app.ctx.db).await.unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|r| r.task_id.as_deref() == Some(id)));
    let (_, listed) = app.call("GET", "/tasks", None).await;
    assert_eq!(listed["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(listed["totalSize"], 1);

    // A mismatched contextId is refused.
    let other = app.send("hello", json!({})).await;
    let (status, _) = app
        .call(
            "POST",
            "/message:send",
            Some(json!({ "message": {
                "messageId": "x", "role": "ROLE_USER",
                "taskId": id, "contextId": other["contextId"],
                "parts": [{ "text": "hi" }],
            }})),
        )
        .await;
    assert_ne!(status, StatusCode::OK);
}

#[tokio::test]
async fn cancel_is_committed_and_idempotent() {
    let app = App::open().await;
    let paused = app.send("create a note", json!({})).await;
    let id = paused["id"].as_str().unwrap();

    let (status, canceled) = app
        .call("POST", &format!("/tasks/{id}:cancel"), Some(json!({})))
        .await;
    assert_eq!(status, StatusCode::OK, "{canceled}");
    assert_eq!(state(&canceled), "TASK_STATE_CANCELED");
    // Again: same answer.
    let (status, again) = app
        .call("POST", &format!("/tasks/{id}:cancel"), Some(json!({})))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(state(&again), "TASK_STATE_CANCELED");

    // A completed task is not cancelable, and a terminal one cannot be
    // subscribed to.
    let done = app.send("hello", json!({})).await;
    let done_id = done["id"].as_str().unwrap();
    let (status, err) = app
        .call("POST", &format!("/tasks/{done_id}:cancel"), Some(json!({})))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(err.to_string().contains("TASK_NOT_CANCELABLE"), "{err}");
    let rpc = app.rpc("SubscribeToTask", json!({ "id": done_id })).await;
    assert!(rpc.to_string().contains("-32004"), "{rpc}");
}

#[tokio::test]
async fn a_caller_sees_only_their_tenants_tasks() {
    let acme = App::open().await;
    let other = acme.as_org("globex");
    let task = acme.send("hello", json!({})).await;
    let id = task["id"].as_str().unwrap();
    let context = task["contextId"].as_str().unwrap();

    // Not found — indistinguishable from a task that does not exist.
    let (status, _) = other.call("GET", &format!("/tasks/{id}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = other
        .call("POST", &format!("/tasks/{id}:cancel"), Some(json!({})))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, listed) = other.call("GET", "/tasks", None).await;
    assert_eq!(listed["tasks"].as_array().unwrap().len(), 0);
    assert_eq!(listed["totalSize"], 0);
    let (status, _) = other
        .call(
            "POST",
            &format!("/tasks/{id}/pushNotificationConfigs"),
            Some(json!({ "url": "https://hooks.example.com/a2a" })),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Nor can they continue the other tenant's context.
    let (status, body) = other
        .call(
            "POST",
            "/message:send",
            Some(json!({ "message": {
                "messageId": "x", "role": "ROLE_USER", "contextId": context,
                "parts": [{ "text": "hi" }],
            }})),
        )
        .await;
    assert_ne!(status, StatusCode::OK, "{body}");

    // The owner still sees it.
    let (_, listed) = acme.call("GET", "/tasks", None).await;
    assert_eq!(listed["tasks"][0]["id"], id);
}

#[tokio::test]
async fn listing_pages_by_status_time_and_filters() {
    let app = App::open().await;
    let mut ids = Vec::new();
    for text in ["one", "two", "three"] {
        let task = app.send(text, json!({})).await;
        ids.push(task["id"].as_str().unwrap().to_string());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let paused = app.send("create a note", json!({})).await;

    let (_, first) = app.call("GET", "/tasks?pageSize=3", None).await;
    assert_eq!(first["totalSize"], 4);
    assert_eq!(first["pageSize"], 3);
    let page: Vec<&str> = first["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["id"].as_str().unwrap())
        .collect();
    // Most recently updated first.
    assert_eq!(page, [paused["id"].as_str().unwrap(), &ids[2], &ids[1]]);
    // Artifacts are left out unless asked for.
    assert!(first["tasks"][1].get("artifacts").is_none());
    let token = first["nextPageToken"].as_str().unwrap();
    assert!(!token.is_empty());

    let (_, second) = app
        .call("GET", &format!("/tasks?pageSize=3&pageToken={token}"), None)
        .await;
    assert_eq!(second["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(second["tasks"][0]["id"], ids[0].as_str());
    assert_eq!(second["nextPageToken"], "");

    let (_, waiting) = app
        .call(
            "GET",
            "/tasks?status=TASK_STATE_INPUT_REQUIRED&includeArtifacts=true",
            None,
        )
        .await;
    assert_eq!(waiting["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(waiting["tasks"][0]["id"], paused["id"]);

    let (_, in_context) = app
        .call(
            "GET",
            &format!("/tasks?contextId={}", paused["contextId"].as_str().unwrap()),
            None,
        )
        .await;
    assert_eq!(in_context["totalSize"], 1);

    let (status, _) = app.call("GET", "/tasks?pageToken=garbage", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_busy_context_rejects_a_second_task() {
    let app = App::open().await;
    // A run another node is executing right now holds the conversation.
    let conv = conversation(&app.ctx, "echo").await;
    service::set_title(&app.ctx.db, conv.id, "busy")
        .await
        .unwrap();
    crate::agui::entities::conversations::Entity::update_many()
        .col_expr(
            crate::agui::entities::conversations::Column::Scope,
            sea_orm::sea_query::Expr::value(json!({ "org": "acme" })),
        )
        .exec(&app.ctx.db)
        .await
        .unwrap();
    let live = NewTask {
        run_id: "live".into(),
        conversation_id: Some(conv.id),
        agent: Some("echo".into()),
        ..Default::default()
    };
    task::submit(&app.ctx.db, live).await.unwrap();
    task::claim(&app.ctx.db, "live").await.unwrap();
    service::set_active_run(&app.ctx.db, conv.id, Some("live"))
        .await
        .unwrap();

    let refused = app
        .send("hello", json!({ "contextId": conv.pid.to_string() }))
        .await;
    assert_eq!(state(&refused), "TASK_STATE_REJECTED", "{refused}");
    assert!(refused["status"]["message"]["parts"][0]["text"]
        .as_str()
        .unwrap()
        .contains("in progress"));
    // Rejected is terminal and stays readable.
    let id = refused["id"].as_str().unwrap();
    let (_, got) = app.call("GET", &format!("/tasks/{id}"), None).await;
    assert_eq!(state(&got), "TASK_STATE_REJECTED");
}

#[tokio::test]
async fn push_configs_are_stored_per_task() {
    let app = App::open().await;
    let paused = app.send("create a note", json!({})).await;
    let id = paused["id"].as_str().unwrap();
    let base = format!("/tasks/{id}/pushNotificationConfigs");

    let (status, created) = app
        .call(
            "POST",
            &base,
            Some(json!({ "url": "https://hooks.example.com/a2a", "token": "t0k" })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let config_id = created["id"].as_str().unwrap();

    let (_, listed) = app.call("GET", &base, None).await;
    assert_eq!(listed["configs"].as_array().unwrap().len(), 1);
    let (status, got) = app.call("GET", &format!("{base}/{config_id}"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(got["url"], "https://hooks.example.com/a2a");

    let (status, _) = app
        .call("DELETE", &format!("{base}/{config_id}"), None)
        .await;
    assert!(status.is_success());
    let (status, _) = app.call("GET", &format!("{base}/{config_id}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // An agent that does not offer push says so.
    let no_push = App::new(|o| o.allow_anonymous().without_push_notifications()).await;
    let task = no_push.send("create a note", json!({})).await;
    let (status, err) = no_push
        .call(
            "POST",
            &format!(
                "/tasks/{}/pushNotificationConfigs",
                task["id"].as_str().unwrap()
            ),
            Some(json!({ "url": "https://hooks.example.com/a2a" })),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        err.to_string().contains("PUSH_NOTIFICATION_NOT_SUPPORTED"),
        "{err}"
    );
}

#[tokio::test]
async fn unsupported_versions_and_content_are_refused() {
    let app = App::open().await;
    // No A2A-Version header means 0.3, which this interface does not speak.
    let res = app
        .router
        .clone()
        .oneshot(
            Request::get("/a2a/echo/tasks")
                .header("x-org", "acme")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // Bytes the agent cannot read end the task as rejected, not hanging.
    let (status, body) = app
        .call(
            "POST",
            "/message:send",
            Some(json!({ "message": {
                "messageId": "m", "role": "ROLE_USER",
                "parts": [{ "raw": "AAEC", "mediaType": "application/pdf" }],
            }})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(state(&body["task"]), "TASK_STATE_REJECTED");
}

#[tokio::test]
async fn a_subscription_follows_a_run_another_node_is_executing() {
    use crate::agui::event::{AgentEvent, RunOutcome};
    use crate::agui::hub::run_hub;

    let app = App::open().await;
    // A task whose run is in flight elsewhere: this process only sees its
    // record and the run hub.
    let conv = conversation(&app.ctx, "echo").await;
    crate::agui::entities::conversations::Entity::update_many()
        .col_expr(
            crate::agui::entities::conversations::Column::Scope,
            sea_orm::sea_query::Expr::value(json!({ "org": "acme" })),
        )
        .exec(&app.ctx.db)
        .await
        .unwrap();
    let remote = NewTask {
        run_id: "remote".into(),
        conversation_id: Some(conv.id),
        agent: Some("echo".into()),
        ..Default::default()
    };
    task::submit(&app.ctx.db, remote).await.unwrap();
    task::claim(&app.ctx.db, "remote").await.unwrap();
    let hub = run_hub(&app.ctx);
    hub.start("remote").await.unwrap();
    let text = |delta: &str| AgentEvent::TextMessageContent {
        message_id: "m".into(),
        delta: delta.into(),
    };
    hub.publish("remote", &text("already ")).await.unwrap();

    let (db, later) = (app.ctx.db.clone(), hub.clone());
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let finished = AgentEvent::RunFinished {
            thread_id: "t".into(),
            run_id: "remote".into(),
            outcome: RunOutcome::Success,
            interrupt: None,
        };
        for ev in [
            text("said, "),
            text("then more"),
            AgentEvent::TextMessageEnd {
                message_id: "m".into(),
            },
            finished.clone(),
        ] {
            later.publish("remote", &ev).await.unwrap();
        }
        task::record(&db, "remote", &finished, "already said, then more")
            .await
            .unwrap();
    });

    let (status, body) = app.raw("GET", "/tasks/remote:subscribe", None).await;
    let (status, body) = if status == StatusCode::METHOD_NOT_ALLOWED {
        app.raw("POST", "/tasks/remote:subscribe", None).await
    } else {
        (status, body)
    };
    assert_eq!(status, StatusCode::OK, "{body}");
    let events: Vec<Value> = body
        .lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .filter_map(|d| serde_json::from_str(d.trim()).ok())
        .collect();
    assert_eq!(events[0]["task"]["status"]["state"], "TASK_STATE_WORKING");
    // Everything the run said — before the subscription and after — once.
    let said: String = events
        .iter()
        .filter_map(|e| e["artifactUpdate"]["artifact"]["parts"][0]["text"].as_str())
        .collect();
    assert_eq!(said, "already said, then more");
    assert_eq!(
        events.last().unwrap()["statusUpdate"]["status"]["state"],
        "TASK_STATE_COMPLETED"
    );
}

#[tokio::test]
async fn a_remote_agent_is_usable_as_a_subagent() {
    use crate::agui::subagent::{Subagent, SubagentCtx};
    use crate::agui::transport::NullSink;

    // Serve the agents over real HTTP, and call them with a2a-rs's own client.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (ctx, registry) = agent_app().await;
    let served = router(&ctx, registry, A2aOptions::new(&origin).allow_anonymous());
    tokio::spawn(async move { axum::serve(listener, served).await.unwrap() });

    let remote = super::A2aSubagent::connect(&format!("{origin}/a2a/echo"))
        .await
        .unwrap();
    assert_eq!(remote.name(), "echo");
    let depth = SubagentCtx {
        depth: 1,
        max_depth: 3,
    };
    let out = remote.run("hello", &depth, &NullSink).await.unwrap();
    assert!(out.text.starts_with("Hello from"), "{}", out.text);

    // A remote task that stops for approval has nobody to answer it here.
    let err = remote
        .run("create a note", &depth, &NullSink)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("InputRequired"), "{err}");
}

/// A local webhook: records every notification it is sent.
struct Webhook {
    url: String,
    received: Arc<std::sync::Mutex<Vec<(axum::http::HeaderMap, Value)>>>,
}

impl Webhook {
    async fn start() -> Self {
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        let sink = received.clone();
        let app = axum::Router::new().route(
            "/hook",
            axum::routing::post(
                move |headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| {
                    let sink = sink.clone();
                    async move {
                        sink.lock().unwrap().push((headers, body));
                        StatusCode::OK
                    }
                },
            ),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { url, received }
    }

    /// Wait until a notification satisfying `want` has arrived, and return it.
    async fn wait_for(&self, want: impl Fn(&Value) -> bool) -> (axum::http::HeaderMap, Value) {
        for _ in 0..200 {
            if let Some(hit) = self
                .received
                .lock()
                .unwrap()
                .iter()
                .find(|(_, body)| want(body))
                .cloned()
            {
                return hit;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!(
            "no matching notification; got {:?}",
            self.received.lock().unwrap()
        );
    }
}

fn pushed_task_in(state: &'static str) -> impl Fn(&Value) -> bool {
    move |body| body["task"]["status"]["state"] == state
}

#[tokio::test]
async fn webhooks_hear_a_task_start_and_finish() {
    let app = App::open().await;
    let hook = Webhook::start().await;
    let (status, body) = app
        .call(
            "POST",
            "/message:send",
            Some(json!({
                "message": { "messageId": "m1", "role": "ROLE_USER", "parts": [{ "text": "hello" }] },
                "configuration": { "taskPushNotificationConfig": {
                    "url": hook.url,
                    "token": "t0k",
                    "authentication": { "scheme": "Bearer", "credentials": "s3cret" },
                }},
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let id = body["task"]["id"].as_str().unwrap();

    // The finished task itself is delivered, with what it produced...
    let (headers, done) = hook.wait_for(pushed_task_in("TASK_STATE_COMPLETED")).await;
    assert_eq!(done["task"]["id"], id);
    assert!(response_text(&done["task"]).starts_with("Hello from"));
    // ...authenticated the way the client asked.
    assert_eq!(headers["a2a-notification-token"], "t0k");
    assert_eq!(headers["authorization"], "Bearer s3cret");
    // The start was announced too.
    hook.wait_for(|b| b["statusUpdate"]["taskId"] == id).await;

    // A finished task's webhooks (and their credentials) are not kept.
    let (_, listed) = app
        .call("GET", &format!("/tasks/{id}/pushNotificationConfigs"), None)
        .await;
    assert!(
        listed["configs"].as_array().is_none_or(Vec::is_empty),
        "{listed}"
    );
}

#[tokio::test]
async fn webhooks_hear_a_task_pause_and_its_cancellation() {
    let app = App::open().await;
    let hook = Webhook::start().await;
    let (_, body) = app
        .call(
            "POST",
            "/message:send",
            Some(json!({
                "message": { "messageId": "m1", "role": "ROLE_USER", "parts": [{ "text": "create a note" }] },
                "configuration": { "taskPushNotificationConfig": { "url": hook.url } },
            })),
        )
        .await;
    let id = body["task"]["id"].as_str().unwrap();
    let (_, paused) = hook
        .wait_for(pushed_task_in("TASK_STATE_INPUT_REQUIRED"))
        .await;
    assert_eq!(paused["task"]["id"], id);
    // Still waiting on input: the webhook stays registered.
    let (_, listed) = app
        .call("GET", &format!("/tasks/{id}/pushNotificationConfigs"), None)
        .await;
    assert_eq!(listed["configs"].as_array().unwrap().len(), 1);

    // Nothing is running, so the cancel itself must tell the webhook.
    app.call("POST", &format!("/tasks/{id}:cancel"), Some(json!({})))
        .await;
    hook.wait_for(pushed_task_in("TASK_STATE_CANCELED")).await;
}

#[tokio::test]
async fn webhooks_fire_from_the_run_not_from_the_request() {
    use a2a_server::PushConfigStore;

    // No A2A request is in flight here at all: the run is started headless (as
    // a worker would pick it up), and a webhook registered for its task is
    // still told when it finishes.
    let (ctx, registry) = agent_app().await;
    let conv = conversation(&ctx, "echo").await;
    let hook = Webhook::start().await;
    super::DbPushConfigStore::new(ctx.db.clone())
        .save(a2a::TaskPushNotificationConfig {
            url: hook.url.clone(),
            id: None,
            task_id: "headless".to_string(),
            token: None,
            authentication: None,
            tenant: None,
        })
        .await
        .unwrap();
    let args = crate::agui::worker::RunArgs {
        conversation_pid: conv.pid.to_string(),
        run_id: "headless".to_string(),
        input: crate::agui::protocol::RunAgentInput {
            run_id: None,
            message: Some("hello".to_string()),
            resume: Vec::new(),
        },
        principal: Principal::default(),
        ..Default::default()
    };
    crate::agui::worker::dispatch_run(&ctx, &registry, conv.id, args)
        .await
        .unwrap();
    let (_, done) = hook.wait_for(pushed_task_in("TASK_STATE_COMPLETED")).await;
    assert_eq!(done["task"]["id"], "headless");
    assert_eq!(done["task"]["contextId"], conv.pid.to_string());
}
