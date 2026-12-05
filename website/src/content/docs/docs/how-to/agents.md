---
title: AI agents (AG-UI and A2A)
description: Declare LLM agents with typed tools and permission rules, stream them to a frontend over AG-UI, serve them over A2A, or run them as jobs with a typed result.
sidebar:
  order: 20
---

Loco's `agui` module runs LLM agents. An agent can be talked to from a frontend
over the [AG-UI protocol](https://docs.ag-ui.com) (Server-Sent Events), called
by other agents over [A2A](https://a2a-protocol.org), or run by your own code as
a job with a typed result. Whichever way it is started, it is the same run:
resumable, cancellable, recorded, and — optionally — executed durably on the
background-worker queue.

The module is generic infrastructure with **zero business logic**: everything
app-specific (which agents exist, their prompts, tools, and models) is declared
in your app; the persistence, provider wiring, run hub, HTTP router, and worker
all live in the framework.

## How it fits together

```text
   who starts a run                 the run                      who follows it
 ┌──────────────────────┐   ┌───────────────────────────┐   ┌──────────────────────┐
 │ browser  POST /run   │   │ dispatch_run              │   │ browser   SSE stream │
 │ A2A      SendMessage │──▶│  ├ one run per conversation│──▶│ A2A       task stream│
 │ code     start_run / │   │  ├ task record (state)    │   │ webhook   push notify│
 │          run_job     │   │  └ inline  or  worker job │   │ code      task::wait │
 │ agent    delegation  │   │                           │   └──────────▲───────────┘
 └──────────────────────┘   │ run loop                  │              │
                            │  model ⇄ tools            │   live events over cable
                            │  authorizer · hooks       │   + snapshot on the task
                            │  guardrail · budget       │──────────────┘
                            └─────────────┬─────────────┘
                                          │ durable
                     conversations · messages · agent_runs (tasks)
                              artifacts · memories
```

Five ideas carry the design:

- **An agent is a declaration.** Name, model, system prompt, tools, and the
  policies around them (authorizer, guardrail, budget, response schema). No
  loop to write. See [Declaring an agent](#declaring-an-agent).
- **A run is one turn of one conversation**, and a conversation runs one thing
  at a time. Every run has a **task**: a row saying what state it is in and
  what it settled with. State is durable and correct on every node; see
  [Tasks](#tasks-the-state-of-a-run).
- **The stream is ephemeral.** Live events travel over the app's
  [cable](/docs/how-to/cable); the task keeps a compacted snapshot for
  anyone who joins late or reconnects. Nothing is stored per event. See
  [Run hub](#run-hub-resumable--cancellable-streams).
- **A run executes once, anywhere.** Inline in the web process, or as a job on
  the [worker queue](/docs/how-to/add-worker), claimed with a lease so a
  retried job cannot run it twice. See
  [Durable execution](#durable-execution-background-workers).
- **Permission is enforced by the runtime, not the prompt.** Tool calls pass an
  authorizer; writes wait for a person unless a rule allows them; only the
  person who started a run may approve for it. See
  [Tools, hooks & authorization](#tools-hooks--authorization).

Which entry point to use:

| You want | Use |
|---|---|
| A chat UI talking to an agent | the [HTTP API](#http-api) (`POST /run`, SSE) |
| Another system's agent to call yours | [A2A](#a2a-agent-to-agent) |
| Your agent to call a remote agent | [`A2aSubagent`](#calling-a-remote-agent) |
| One agent to hand work to another of yours | [delegation](#delegation-subagents-are-runs) |
| A scheduled or triggered run nobody watches | [`start_run`](#headless-runs-no-client-attached) |
| A typed answer for your code (classify, extract, draft) | [`run_job` / `execute_job`](#jobs-run-an-agent-and-take-its-typed-result) |
| A fixed pipeline with no model deciding the order | [workflow agents](#building-blocks-for-richer-agents) |

## Enabling

Turn on the `agui` feature. It implies `cable` (the multi-node run hub streams over the app's cable) and builds on `with-db`, which is on by default. Add `a2a` to serve agents over the A2A protocol, and a `cable_*` backend when you run more than one node:

```toml
# Cargo.toml
loco-rs = { version = "1", features = ["agui", "a2a", "cable_redis"] }
```

The LLM client is reqwest 0.13 on rustls. Loco keeps one TLS provider, ring, and makes it the process default when you have not installed another.

On shutdown the default `Hooks::serve` ends every open run stream (`agui::shutdown`) so graceful shutdown is not held up by a long run. Runs are not cancelled: a run still in flight is recovered by its task record's lease or retried by the queue. An app that overrides `serve` should call `loco_rs::agui::shutdown(ctx)` itself.

## Generating an agent

```sh
$ cargo loco generate agent support
$ cargo loco db migrate && cargo loco db entities
```

The generator is deliberately thin — it scaffolds only what is specific to
*your* agent:

```text
src/agents/
  mod.rs             # the agent registry
  support/
    mod.rs           # the agent: name, model, system prompt
    tools.rs         # its typed tools
    hooks.rs         # its lifecycle callbacks
src/controllers/
  agents.rs          # a one-line mount of the framework router
migration/
  m<ts>_agents.rs    # the agent tables
```

Everything else — the conversation store, the run hub, the provider factory,
the HTTP handlers, and the durable worker — is **library code** in
`loco_rs::agui`, shared by every agent. Add more agents with the same command;
each new one is just another `src/agents/<name>/` module plus a registry line.

### Declaring an agent

An agent implements the [`Agent`] trait; its `name()` is its id, stored on each
conversation as `agent_id`:

```rust
// src/agents/support/mod.rs
pub struct SupportAgent;

#[async_trait]
impl Agent for SupportAgent {
    fn name(&self) -> &str { "support" }
    fn model(&self) -> String { "anthropic/claude-sonnet-5".to_string() }

    async fn system_prompt(&self, ctx: &AgentCtx<'_>) -> Result<String> {
        // Appends the conversation's mode + attached context items.
        loco_rs::agui::assemble_system(ctx, "You are support, a helpful assistant.").await
    }

    fn tools(&self) -> Tools { tools::tools() }
    fn hooks(&self) -> Arc<dyn AgentHooks> { Arc::new(hooks::SupportHooks) }
}
```

Agents are collected into a registry the controller resolves against:

```rust
// src/agents/mod.rs
pub fn registry() -> AgentRegistry {
    let mut registry = AgentRegistry::new();
    registry.register(support::SupportAgent);
    registry
}
```

## Configuration

Provider credentials, the run-hub backend, and the execution mode are chosen at
config time so they stay out of code:

```yaml
# config/development.yaml
agui:
  provider:
    kind: openrouter        # openrouter | openai | openai_compatible
    api_key: "{{ get_env(name='OPENROUTER_API_KEY', default='') }}"
    # base_url: ...         # required only for openai_compatible
    default_model: anthropic/claude-sonnet-5
  hub:
    kind: in_mem            # in_mem | redis | postgres
  execution:
    kind: inline            # inline | worker
```

- **provider** — any OpenAI-compatible endpoint, or Claude directly (see
  [Using Claude directly](#using-claude-directly-the-anthropic-provider)).
  `default_model` overrides the agent's declared model when set.
- **hub** — where per-run events are buffered and cancellation is coordinated
  (see [Run hub](#run-hub-resumable-cancellable-streams)).
- **execution** — inline or durable worker (see
  [Durable execution](#durable-execution-background-workers)).

### Using Claude directly: the Anthropic provider

`kind: anthropic` calls the Claude Messages API (`POST /v1/messages`) natively
instead of going through an OpenAI-compatible endpoint. Nothing changes for
existing configs: the other kinds are untouched.

```yaml
agui:
  provider:
    kind: anthropic
    api_key: "{{ get_env(name='ANTHROPIC_API_KEY', default='') }}"
    default_model: claude-sonnet-5-5   # claude-haiku-5-5 | claude-sonnet-5-5 | claude-opus-5-5
    # Everything below is optional; the values shown are the defaults
    # (a key left out sends nothing for it).
    # base_url: https://api.anthropic.com
    # max_tokens: 16000            # per request; thinking tokens count against it
    # thinking: adaptive           # sends thinking: {type: adaptive}
    # thinking_display: summarized # summarized | omitted; implies adaptive
    # effort: high                 # low | medium | high | xhigh | max
    # cache: true                  # prompt-cache breakpoints
    # cache_ttl: 5m                # 5m | 1h
    # api_version: "2026-10-21"    # anthropic-version header
    # max_retries: 2               # 429 / 529 / 5xx honour retry-after
```

- The key comes from `agui.provider.api_key` like every other kind, so an app
  that hands a run a copy of its context with another `api_key` (one key per
  tenant) works unchanged.
- Model ids have no date suffix. The provider never sends `temperature`,
  `top_p` or `top_k` (the API rejects them) and never forces a tool
  (`tool_choice` stays `auto`). A `temperature` in `Agent::extra_body` is
  dropped with a warning, and fields meant for other providers (such as
  OpenRouter's `plugins`) are sent as written and refused by the API.
- **Thinking.** Newer models think by default; set `thinking: adaptive` to ask
  for it explicitly and `effort` to trade depth for cost. Thinking text only
  streams to the client (as reasoning events) with `thinking_display:
  summarized`. Within a run, the model's thinking blocks are kept on the
  assistant history message and sent back exactly as received, as the API
  requires while a run loops over tool calls. They are not stored with the
  conversation, so a run resumed after an approval continues without them.
- **Prompt caching** is on by default: breakpoints go on the end of the system
  prompt (which also caches the tools), on the last message, and on the last
  message of the previous request, so each pass of a tool loop reads the earlier
  ones from cache. Keep the system prompt and tool list stable across a run; a
  guardrail that rewrites earlier history misses the cache. Prompts under the
  model's minimum (512 tokens on the current models) are not cached, silently.
- **Usage.** `Usage` gains `cache_write_tokens` (`cache_creation_input_tokens`)
  next to `cached_tokens` (`cache_read_input_tokens`), and
  `loco_agui_tokens_total` a `cache_write` kind. Anthropic's `input_tokens`
  excludes both cache counts, so the whole prompt is `input_tokens +
  cached_tokens + cache_write_tokens` (on the OpenAI-compatible kinds
  `input_tokens` already includes `cached_tokens`).
- **Refusals.** A response with `stop_reason: refusal` fails the run with an
  error naming the category, and none of its tool calls run. A response cut off
  by `max_tokens` in the middle of a tool call fails the same way; raise
  `max_tokens`.

### Documents, the Files API and citations

With `kind: anthropic` an agent can hand Claude a PDF natively (the model reads
the text and the page images) and get citations back, instead of pasting
extracted text into the prompt.

**Files API client.** `AnthropicFiles::from_config(&cfg.agui.provider)` builds a
client from the provider config (same key, base URL, `anthropic-version` and
retry budget; `None` for other kinds):

```rust
let agui = ctx.config.agui.as_ref().unwrap();
let files = AnthropicFiles::from_config(&agui.provider).unwrap();
let meta = files
    .upload("plan.pdf", "application/pdf", bytes, UploadOptions::default())
    .await?;                      // meta.id is the file_id
files.metadata(&meta.id).await?;  // FilesError::NotFound if it is gone
files.delete(&meta.id).await?;    // Ok(false) if it was already gone
```

`upload_stream` takes a closure that opens the byte source for each attempt, so
a large object is streamed from storage (and re-opened on a retry) instead of
held in memory. File names are sanitized to what the API accepts. Files belong
to the API key's *workspace*, not to a user: keep the user-to-file mapping in
your app, attach ids server-side, and never take a `file_id` from a client.
Uploaded files cost storage until deleted; `UploadOptions::expires_in_seconds`
sets an expiry at upload.

**One workspace per tenant.** A file lives in one workspace, and an API key
scoped to the Anthropic *organization* must name the workspace on every request
with an `anthropic-workspace-id` header (without it the API answers `400`).
`workspace_id` in the provider config sets it for the Messages API and the Files
API; `AnthropicFiles::in_workspace(Some(id))` returns the same client for another
workspace, so upload, get, list and delete all go to the workspace a file
belongs to. A multi-tenant app keeps one workspace per tenant, resolves it per
run, and puts it on a copy of the config the way it swaps `api_key` per tenant.

**Content in tool results.** A tool returns its usual JSON, plus parts for the
model, with `tool_output`:

```rust
use loco_rs::agui::content::{tool_output, ContentPart};

Ok(tool_output(
    json!({ "title": "Spec", "pages": 12 }),     // what the model and the UI read as text
    [ContentPart::file_document(file_id, "Spec")  // citations on by default
        .with_reference(format!("attachment:{pid}"))
        .with_fallback_text(extracted_text)],     // for providers without native PDFs
))
```

The Anthropic provider sends `tool_result.content` as `text` + `document` blocks
(`text`, `image`, `document` and `search_result` are all valid there), so nothing
has to move into a later user message. `ContentPart::search_result(source, title,
blocks)` is the RAG form: the model cites the text blocks it used. With
`openrouter` / `openai` the same result degrades to text (the document's
`fallback_text`, else a one-line note), so one tool serves both providers.
User messages take the same parts in the array `content_parts(text, parts)`
builds (a `file_id` document, a base64 document, an image by `file_id`).

Rules the provider enforces for you: citations are enabled on all documents and
search results of a request or none (the API takes all-or-none); `document`
blocks are never put in an assistant message; text with citations is never put
in a user message or tool result (a 400 on `anthropic-version: 2026-10-21`);
`reference` and `fallback_text` never reach the API.

**Citations out.** The streamed `citations_delta` events (and a text block that
arrives whole) become `AgentDelta::Citation`. The run-loop emits each as a
`CUSTOM` event named `citations`:

```json
{"type": "CUSTOM", "name": "citations", "value": {"messageId": "...", "citations": [
  {"type": "page_location", "citedText": "...", "title": "Spec",
   "reference": "attachment:a1", "index": 0, "startPage": 4, "endPage": 5}]}}
```

and persists them in the `citations` array of the message's `text` part.
`type` is `page_location` (`startPage`, `endPage` exclusive, 1-based),
`char_location` (`startChar`, `endChar`), `content_block_location` or
`search_result_location` (`startBlock`, `endBlock`, `source`). `reference` is the
one you set on the part, found through the request's document order. Replaying a
tool turn sends the assistant text blocks back with their citations unchanged,
which the API allows.

**A stale `file_id`.** A tool result is stored with its parts, so a later run
replays the document by the id it had. If the app deletes or sweeps files, refresh
the ids in a `Guardrail::on_input`: walk `history`, and for each tool message's
`content_parts` with a `reference` put a current `file_id` on its `source`.
Events sent to the client pass through `redact_for_client` (a part shows only its
`type`, `title` and `reference`); use `content::redact_parts` where your own API
returns raw message `parts`.

## HTTP API

The generated controller mounts the framework router with your registry:

```rust
// src/controllers/agents.rs — the whole file
pub fn routes() -> Routes {
    loco_rs::agui::controller::routes(Arc::new(crate::agents::registry()))
}
```

That gives you, under `/api`:

| Method & path                                | Purpose                                  |
|----------------------------------------------|------------------------------------------|
| `GET  /agents`                               | list declared agents                     |
| `GET  /agents/{agent_id}`                    | one agent                                |
| `GET  /agents/{agent_id}/conversations`      | list conversations                       |
| `POST /agents/{agent_id}/conversations`      | open a conversation                      |
| `GET  /conversations/{pid}/messages`         | message history                          |
| `POST /conversations/{pid}/context`          | attach context to the system prompt      |
| `POST /conversations/{pid}/run`              | start a run (SSE, resumable); `409` while one is in progress |
| `GET  /conversations/{pid}/stream?since=N`   | resume the live stream                   |
| `POST /conversations/{pid}/cancel`           | stop the active run                      |
| `GET  /conversations/{pid}/tasks`            | the conversation's runs as [tasks](#tasks-the-state-of-a-run) |
| `GET  /conversations/{pid}/tasks/{run_id}`   | one run's state and result               |

Start a run by POSTing an AG-UI `RunAgentInput` body:

```jsonc
POST /api/conversations/{pid}/run
{
  "runId": "optional-client-supplied-id",
  "message": "How do I reset my password?",
  "resume": []            // resume/approve instructions for an interrupted run
}
```

The response is an SSE stream of AG-UI events (`TEXT_MESSAGE_CONTENT`,
`TOOL_CALL_*`, `RUN_FINISHED`, ...).

Inside the framework these are `agui::AgentEvent` values — the run loop's own,
protocol-neutral event type. Its JSON form is the AG-UI event shape, which is
what the SSE transport sends and the run hub logs; `AguiEvent` remains as an
alias. An event read back from the log decodes with `HubEvent::to_event()`.

## Run hub: resumable & cancellable streams

The run is **decoupled from the HTTP connection** by a run hub. The run publishes
events into the hub; the HTTP handler subscribes to the hub and forwards them.
Two properties fall out of this:

- **Resumable** — every event carries a monotonic per-run sequence number
  (surfaced as the SSE `id:`). If the connection drops, the client reconnects
  with `GET /conversations/{pid}/stream?since=<lastEventId>` and replays from
  exactly where it left off. A dropped `fetch` does **not** cancel the run.
- **Cancellable** — `POST /conversations/{pid}/cancel` flips the run's
  cancellation token; the loop stops cooperatively, persisting partial output.

### Backends

| `agui.hub` | Backend          | Scope                                                        |
|------------|------------------|--------------------------------------------------------------|
| `in_mem`   | `InMemoryRunHub` | Single process — a per-run buffer + broadcast. The default.  |
| `cable`    | `SharedRunHub`   | Multi-node — live events over the app's [cable](/docs/how-to/cable), a snapshot on the task record. |

(`postgres` and `redis` are accepted as older names for `cable`.)

### How the multi-node hub works: durable state, ephemeral stream

A run emits an event for every chunk of text the model streams. Those events
are **not stored one by one**. They are sent to subscribers over the app's
cable as they happen — whichever backend `cable:` names (Redis, Postgres, ...).
What is stored, on the run's task record, is a *snapshot*: the run so far,
compacted (consecutive text chunks merged into one event), saved about once a
second and whenever the run settles or calls a tool. Streaming a run therefore
costs the database roughly one small write a second, however fast the model
produces text.

```yaml
agui:
  hub:
    kind: cable
cable:
  kind: Redis
  uri: "{{ get_env(name='REDIS_URL') }}"   # redis:// or rediss:// (TLS)
```

A subscriber is sent the snapshot, then the live events after it. If it joins
late, reconnects, or misses an event, it is sent a `CUSTOM` event named
`stream_reset` followed by the current snapshot: **what follows replaces its
picture of the run in progress** instead of adding to it. A client must handle
that event by discarding the run's partial text and tool calls and rebuilding
them from the events that follow. In exchange, a client always converges on the
truth, from any node, with no per-event log to keep.

Live delivery is as prompt as the cable: immediate on `Redis`; one
`polling_interval_ms` on the `Postgres` / `Sqlite` cables, which are polled
tables. With no `cable:` section at all, subscribers follow the snapshot alone —
correct, but in steps of about half a second.

Sequence numbers (the SSE `id:`) only grow, including across a run that is
picked up again by another node. An app can supply its own `RunHub` by inserting
an `Arc<dyn RunHub>` into `ctx.shared_store`.

## Tasks: the state of a run

Every run has a **task record** — a row in `agent_runs` holding which agent ran
for which conversation, the run's state, and what it settled with:

| State            | Meaning                                                        |
|------------------|----------------------------------------------------------------|
| `submitted`      | accepted, not yet picked up (e.g. waiting on the worker queue) |
| `working`        | the run loop is producing                                      |
| `input_required` | paused on an interrupt (approval gate / `ask_user`); `interrupt` holds it |
| `completed`      | finished; `result` holds the assistant text                    |
| `failed`         | errored; `error` holds the message                             |
| `canceled`       | stopped by a cancel                                            |

The record is kept in step with the run's events, whichever hub backend and
execution mode you use. Read it over HTTP (`GET /conversations/{pid}/tasks/{run_id}`)
or in code:

```rust
use loco_rs::agui::task::{self, TaskFilter, TaskState};

let t = task::get(&ctx.db, &run_id).await?.ok_or(Error::NotFound)?;
match t.state {
    TaskState::Completed => println!("{}", t.result.unwrap_or_default()),
    TaskState::InputRequired => println!("waiting on {:?}", t.interrupt),
    TaskState::Failed => println!("failed: {:?}", t.error),
    _ => {}
}

// everything still waiting on a person, newest first
let waiting = task::list(&ctx.db, &TaskFilter {
    state: Some(TaskState::InputRequired), ..Default::default()
}, 0, 50).await?;
```

Answering an interrupt starts a new run. The paused task is then closed as
`completed`, and its `resumed_by` names the run that continues it.

A run that cannot start at all — its agent is no longer registered, its prompt
cannot be built — fails its task and emits `RUN_ERROR` like any other failure,
so a client tailing the stream is not left waiting.

### One run per conversation, one executor per run

Two guards make this safe with several server instances and a worker fleet:

- **A conversation runs one thing at a time.** Starting a run while the
  conversation already has a live one is refused with `409 Conflict`
  (`{"error": "run_in_progress"}`); nothing is started. Clients should treat
  this as "still working" — it can also happen for a moment after a cancel,
  until the run has actually stopped.
- **A run is executed once.** The executing node *claims* the run's task with a
  conditional update that only one caller can win, so a job the queue delivers
  twice (or retries while the first attempt is alive) does nothing the second
  time.

The claimant heartbeats every 10 seconds. If its process dies, the heartbeat
stops; after 60 seconds the run counts as abandoned. A retried job can then
claim it and run it again, and the conversation accepts a new run (the
abandoned one is marked `failed`). A run that was submitted but never picked up
— no worker is consuming the queue — stops holding its conversation after five
minutes. The constants are `task::LEASE`, `task::HEARTBEAT_EVERY` and
`task::QUEUED_LEASE`.

### Tasks that span runs

A task that pauses for input and is then answered is continued by a new run.
Both runs carry the same `task_id` (the first run's id); the task's current run
is the one whose `resumed_by` is empty. `AgentTask::task_id` is therefore the
stable handle for "this piece of work", and `id` the handle for one run of it.
Messages record the `run_id` that wrote them and artifacts the `task_id` that
produced them. A run id is spent once its run settles: starting a run under a
settled run's id is refused (`409`, `run_already_settled`).

> **Upgrading an existing app:** the task record adds columns to `agent_runs`.
> Add a migration before upgrading: nullable `agent_id` (string), `scope`
> (JSONB), `subject` (string), `result` (text), `error` (text), `interrupt`
> (JSONB), `resumed_by` (string), `task_id` (string), `finished_at`,
> `heartbeat_at` and `status_at` (timestamptz); plus nullable `messages.run_id`
> and `artifacts.task_id` (strings), and — for the A2A interface — an
> `agent_push_configs` table (`task_id`, `config_id` strings, `config` JSONB).
> Also add nullable `agent_runs.snapshot` (JSONB) and `agent_runs.parent_run_id` (string). The `agent_events` table is
> no longer used and can be dropped once no older build is running.
> Backfill `task_id = run_id` and `status_at = COALESCE(finished_at,
> created_at)` on existing runs. New apps get
> them from `cargo loco generate agent`.

## A2A: agent-to-agent

With the `a2a` cargo feature, every registered agent is also reachable over the
[A2A protocol](https://a2a-protocol.org) (v1.0) — by other agents, other
frameworks, or another deployment of your own app — and a run can call remote
A2A agents. The protocol types, JSON-RPC and HTTP+JSON bindings, agent-card
endpoint and push delivery come from the
[a2a-rs](https://github.com/a2aproject/a2a-rs) crates.

```toml
loco-rs = { version = "*", features = ["a2a"] }
```

Mount the interfaces in `after_routes`:

```rust
use loco_rs::agui::a2a::{self, A2aOptions};

async fn after_routes(router: AxumRouter, ctx: &AppContext) -> Result<AxumRouter> {
    let opts = A2aOptions::new("https://app.example.com")    // public origin, for the cards
        .scope(Arc::new(crate::agents::MyScope));            // same ScopeResolver as the controller
    Ok(router.merge(a2a::router(ctx, Arc::new(crate::agents::registry()), opts)))
}
```

For an agent named `support` this serves, under `/a2a/support`:

| Path                            | What                                   |
|---------------------------------|----------------------------------------|
| `/.well-known/agent-card.json`  | the agent card (public)                |
| `/jsonrpc`                      | the JSON-RPC 2.0 binding               |
| `/message:send`, `/message:stream`, `/tasks`, `/tasks/{id}`, `/tasks/{id}:cancel`, `/tasks/{id}:subscribe`, `/tasks/{id}/pushNotificationConfigs` | the HTTP+JSON binding |

The card is built from the agent: its name, description and
[`skills()`](#declaring-an-agent) (by default one skill from the name and
description — override `Agent::skills` to advertise more).

How A2A maps onto what you already have:

| A2A        | Here                                                               |
|------------|--------------------------------------------------------------------|
| context    | a conversation (its `pid` is the `contextId`)                      |
| task       | a [task](#tasks-the-state-of-a-run) and the runs sharing its `task_id` |
| message    | a run's input; a message to a task waiting on input answers it     |
| artifact   | the streamed answer (`response`) plus the task's artifacts         |

A message starts an ordinary run, so an A2A task is inline or worker-executed
per `agui.execution`, runs on one node, outlives the request, and can be
cancelled. Task state comes from the task record, so `GetTask` and `ListTasks`
answer correctly from any node; with a DB-backed `agui.hub`, so does
`SubscribeToTask`.

**Access.** Requests need a bearer JWT (your app's, per `auth.jwt`) unless you
call `A2aOptions::allow_anonymous()`. The `ScopeResolver` confines a caller to
their tenant's contexts and tasks; anything outside reads as not found.

**Answering a paused task.** A task in `input-required` carries the agent's
question as its status message, with the interrupt as a data part. Reply to the
same `taskId`: for an `ask_user` question the text is the answer; for an
approval gate send `approve` / `deny`, or a data part `{"approved": true}`.
An ambiguous reply to an approval gate denies.

**Limits.** A context runs one task at a time — a message that would start a
second concurrent one gets a task in `rejected`. A working task takes no more
messages. Inline-bytes
parts are accepted only as text or JSON (send files and images by URL).
`auth-required` is never used.

**Push notifications.** A client can register webhooks for a task (in the send
request's `configuration.taskPushNotificationConfig`, or with the
`pushNotificationConfigs` operations). They are called by the node that
*executes* the run — not the one that took the request — so they fire for
worker-executed runs and keep firing if the web node goes away. A webhook hears
the task start (a status update) and settle (the task itself, with its answer
and artifacts); the answer is not pushed chunk by chunk. Each webhook is tried
once per notification, with a 10-second timeout, and failures are logged.
Webhook URLs that resolve into private or loopback networks are refused. A
task's webhooks are deleted when it reaches a terminal state.

### An agent is opaque to its callers

An A2A caller sees a task's state, its answer and its artifacts — not how the
work was done. Tool calls are not reported. To report them (a status message
`Using tool …` with a `toolCall` metadata entry), mount with
`A2aOptions::new(url).show_tool_activity()`.

### Calling a remote agent

`A2aSubagent` wraps any A2A agent as a [subagent](#building-blocks-for-richer-agents)
the parent's model can delegate to:

```rust
use loco_rs::agui::a2a::A2aSubagent;

let mut subagents = SubagentRegistry::default();
subagents.register(
    A2aSubagent::connect("https://agents.example.com/a2a/researcher")
        .await?
        .with_bearer(token),
);
```

It sends the delegated input, waits for the remote task to settle, and returns
its text. A remote task that fails, is rejected, or stops to ask for input is
an error to the parent — a delegated task has nobody to answer for it.

## Durable execution (background workers)

By default a run is driven on a `tokio::spawn` task inside the web process. That
survives a dropped client connection — but **not** a restart of that process.

Set `agui.execution` to `worker` to hand each run to the
[background-worker queue](/docs/how-to/add-worker) instead. A worker picks
it up and drives it, publishing to the (DB-backed) run hub, while the web node
that took the request keeps streaming to the client. The run is now **durable**:
it survives a web-process restart and can be retried by the queue.

```yaml
# config/production.yaml
workers:
  mode: BackgroundQueue     # required for worker execution
agui:
  hub:
    kind: postgres          # a DB-backed hub is required (redis | postgres)
  execution:
    kind: worker
```

Because worker execution needs a real queue, register the worker in
`connect_workers`, handing it the agent registry (the registry can't be
reconstructed from the serialized job payload, so the running instance carries
it):

```rust
// src/app.rs
async fn connect_workers(ctx: &AppContext, queue: &Queue) -> Result<()> {
    queue
        .register(loco_rs::agui::worker::RunAgentJob::with_registry(
            ctx,
            std::sync::Arc::new(crate::agents::registry()),
        ))
        .await?;
    Ok(())
}
```

Nothing else changes: the same `POST /run` endpoint enqueues the run instead of
spawning it, and the same `GET /stream` / `POST /cancel` endpoints work across
nodes through the shared `agent_events` / `agent_runs` tables.

> **Note:** Worker execution requires `workers.mode: BackgroundQueue` **and** a
> DB-backed `agui.hub` (`redis` or `postgres`) — with an in-memory hub a worker
> on another node could not share its event stream. If `agui.execution` is
> `worker` but the queue is not in `BackgroundQueue` mode, Loco logs a warning
> and falls back to inline execution so runs still work.

### Inline vs. worker

| Property                          | `inline` (default) | `worker`                     |
|-----------------------------------|--------------------|------------------------------|
| Survives a dropped connection     | ✅                 | ✅                           |
| Survives a web-process restart    | ❌                 | ✅                           |
| Retryable by the queue            | ❌                 | ✅                           |
| Requires a queue                  | ❌                 | ✅ (`BackgroundQueue`)       |
| Requires a DB-backed hub          | ❌                 | ✅ (`redis` / `postgres`)    |

## Headless runs (no client attached)

A run does not need an HTTP request or a browser watching the stream. To kick
off an agent from a **task**, the **scheduler**, or another **worker** — e.g. to
generate a report asynchronously — call `start_run`:

```rust
use loco_rs::agui::{start_run, Principal};

let run = start_run(
    &ctx,
    &std::sync::Arc::new(crate::agents::registry()),
    "report_writer",                       // agent id
    "Generate the Q3 sales report",        // the trigger prompt
    Principal::default(),                  // no request principal in the background
    None,                                  // tenancy scope (e.g. Some(json!({ "organization_id": 42 })))
).await?;
```

`start_run` opens a fresh conversation for the agent, seeds the prompt, and
dispatches the run — **durably onto the worker queue when `agui.execution=worker`,
otherwise inline**. It returns the conversation and run ids so you can check on
the run afterward through its [task](#tasks-the-state-of-a-run):

```rust
// later — has it finished, and with what?
let t = loco_rs::agui::task::get(&ctx.db, &run.run_id).await?.ok_or(Error::NotFound)?;
if t.state == loco_rs::agui::TaskState::Completed {
    let reply = t.result.unwrap_or_default();
}
```

Two idiomatic ways to consume the result:

- **Poll the task** until it settles and read its `result` (or subscribe to the
  run's stream with the returned `run_id`).
- **Produce an artifact** — have the agent call the built-in `create_artifact`
  tool (see [Artifacts](#tool-context-artifacts-tenancy--tokens) below). The
  deliverable persists on the `artifacts` table and is fetchable at
  `GET conversations/{pid}/artifacts`, so you never read messages back. This is
  usually the better fit for report generation.

Pair `start_run` with the [scheduler](/docs/how-to/schedule-jobs) for
recurring work (a nightly digest, a weekly report). For durability the same
requirements apply as any worker run: `workers.mode: BackgroundQueue` and a
DB-backed `agui.hub`.

> **Note:** the trigger message is persisted by the shared executor when the run
> actually starts — so with `execution=worker` the user message appears once a
> worker picks the job up, not at enqueue time. The HTTP `POST /run` endpoint
> and `start_run` behave identically here.

### Jobs: run an agent and take its typed result

When code — not a person — wants an agent's answer (classify this upload, draft
that plan), use `run_job`. It starts a headless run, waits for it to settle and
parses the answer into your type:

```rust
#[derive(serde::Deserialize)]
struct Rooms { rooms: Vec<String> }

let rooms: Rooms = loco_rs::agui::worker::run_job(
    &ctx, &registry, "room_detector",
    "List the rooms on this floor plan: …",
    Principal::default(),
    Some(json!({ "organization_id": 42 })),
    std::time::Duration::from_secs(120),
).await?;
```

Give the agent a `response_schema` so the answer is JSON by construction; the
parser also accepts JSON wrapped in a code fence or surrounded by prose. A run
that fails, is cancelled, pauses for input or outlives the timeout is an `Err`.
The pieces are available separately: `task::wait(db, run_id, timeout)` blocks
until a run settles (on any node), and `AgentTask::output::<T>()` parses a
settled task's result.

#### From a background worker: `execute_job`

`run_job` dispatches its run like any other — with `agui.execution=worker` it
enqueues a job and waits for a worker to take it. Code that is itself running in
a background worker should call `worker::execute_job` instead (same arguments):
it opens the conversation and task the same way, then drives the run **on the
calling task**, so a worker never sits waiting on a job that only a worker could
pick up. A run still going after `timeout` is cancelled. It runs on exactly the
`ctx` it is given, so a caller can hand it a copy with a tenant's API key or a
different `agui.provider.default_model`.

A job agent usually needs no tools and must never pause for approval: give it an
`authorizer` whose `hides` returns `true` for every tool, and nothing is offered
to the model. Register job agents in a registry of their own if they should not
appear at `GET agents` or be open for conversations.

#### Inputs: images and files

The input is the run's user message. To send more than text, build it with
`multimodal_content(text, image_urls)` (images, as URLs or data URLs) or
`content_parts(text, parts)` — any OpenAI-compatible content parts, forwarded to
the provider as written, e.g. a PDF for OpenRouter:

```rust
let input = loco_rs::agui::content_parts(
    "List the rooms on this floor plan.",
    [json!({ "type": "file", "file": {
        "filename": "plan.pdf",
        "file_data": format!("data:application/pdf;base64,{b64}"),
    } })],
);
```

The message is stored in full on the conversation, attachments included. A model
that cannot take a part refuses the request, and the run fails with the
provider's error (`provider returned 400 …`).

#### Request options and schema order

- `Agent::extra_body` adds top-level fields to each of the agent's model
  requests: `{"temperature": 0}`, or provider options such as OpenRouter's
  `"plugins": [{"id": "file-parser", "pdf": {"engine": "native"}}]`. Fields the
  runtime sets (`model`, `messages`, `tools`, `response_format`, streaming) are
  not overridden.
- Models tend to write an answer's fields in the order the schema lists them,
  and a `serde_json::Value` sorts its keys. When the order matters, override
  `Agent::response_schema_text` with the schema as JSON text; it is sent as
  written.

#### Testing a job offline

Under `agui.provider.kind: stub`, put a `StubReplies` in the context's shared
store and runs of the named agents answer with the canned text, so the code that
parses a job's result can be tested without a model:

```rust
ctx.shared_store.insert(
    loco_rs::agui::StubReplies::new().reply("room_reader", r#"{"rooms": ["Kitchen"]}"#),
);
```

## Delegation: subagents are runs

An agent names the other registered agents it may hand work to:

```rust
fn subagents(&self, _ctx: &AgentCtx<'_>) -> Vec<String> {
    vec!["researcher".into(), "estimator".into()]
}
```

Each becomes a tool the model can call with one string — the brief. The
delegate then runs as **a run of its own**: a fresh conversation in the parent's
tenancy scope, its own task record (`parent_run_id` points back; list them with
`task::children`), its own stored transcript, executed inline or on the worker
queue like any run. The parent gets back only the delegate's final answer, so a
delegate's exploration never fills the parent's context.

- A delegate starts with **only the brief** — none of the parent's history.
  Write agents' prompts to put everything needed into the brief.
- A delegate that fails is an error to the parent, not an answer.
- A delegate that pauses for approval pauses the parent; answering the parent's
  interrupt answers the delegate.
- Cancelling the parent cancels its running delegates.
- Delegation depth is capped (`delegate::MAX_DEPTH`, 3): at the cap a run is
  simply not offered delegates. A delegate has `delegate::DELEGATE_TIMEOUT`
  (15 minutes) to settle.

## Tools, hooks & authorization

- **Tools** (`src/agents/<name>/tools.rs`) are typed: each declares a `ToolSpec`
  once and receives deserialized arguments in `call`. Collect them into a
  `Tools` registry — specs and dispatch are derived, so there is no stringly
  typed `match` to maintain. A tool's `ToolKind` (`Read` / `Write`) drives
  approval gating.
- **Hooks** (`hooks.rs`) are observation / side-effect points around the run,
  each turn, and each tool call — metrics, auditing, redaction, cost tracking.
  A hook returning `Err` aborts the run.
- **Authorization** runs *before* hooks: an agent's `authorizer` can deny a tool
  call or require human approval. Approval surfaces as an AG-UI interrupt; the
  client answers by POSTing a `resume` instruction to `/run`.

### Permission rules

`PermissionRules` is an authorizer built from three lists, checked in a fixed
order — **deny, then ask, then allow** — with the first match deciding:

```rust
fn authorizer(&self, _ctx: &AgentCtx<'_>) -> Arc<dyn ToolAuthorizer> {
    Arc::new(
        PermissionRules::new()
            .deny("delete_project")     // refused, and never offered to the model
            .ask("send_*")              // always needs a person
            .allow("create_task")       // routine write: runs without a prompt
            .or_else(Arc::new(MyTenantChecks)), // everything else
    )
}
```

A pattern is a tool name or a prefix ending in `*`. A deny always beats an
allow, so adding an allow can never open what a deny closed. A tool denied by
its exact name is hidden: it is left out of what the model is offered. Calls no
rule matches fall through to `or_else` (default: reads run, writes ask).
`ToolDecision::AllowUnprompted` is the decision behind `allow` — an authorizer
of your own can return it to skip the approval gate for a write.

The rules are enforced by the runtime. Nothing in a prompt, a tool result or a
message from another agent changes them.

### Who may answer an interrupt

An approval is consent to act for someone, so it is tied to a person. By default
only the principal who **started** a run may answer its interrupt; anyone else
gets `403 not_your_run` and the run stays paused for its owner. (A run with no
identifiable starter — a headless job — can be answered by whoever can reach
it.) Widen it per agent:

```rust
fn may_answer(&self, starter: Option<&str>, answerer: &Principal) -> bool {
    starter == answerer.subject.as_deref() || answerer.scopes.iter().any(|s| s == "runs:approve")
}
```

## Tool context, artifacts, tenancy & tokens

Every tool call receives a `ToolContext` carrying the run's dependencies. It is
derived from the `AgentCtx` and rebuilt on the **executing node** (from the app
context, the principal, and the persisted conversation row), so nothing crosses
a serialized worker payload and inline/worker runs behave identically.

```rust
async fn call(&self, ctx: &ToolContext, args: MyArgs) -> Result<Value> {
    let app   = ctx.app();          // Option<&AppContext> — DB, storage, config
    let who   = &ctx.principal;     // the authenticated caller
    let scope = ctx.scope.as_ref(); // tenancy value (org/project), for billing/scoping
    let token = ctx.tokens();       // Option<Arc<dyn TokenResolver>>
    let deps  = ctx.ext::<MyDeps>(); // your custom deps (see below)
    // ...
}
```

- **Custom deps.** Override `Agent::extensions` to return an `Arc<dyn Any + Send +
  Sync>` (your own deps struct); recover it in a tool with `ctx.ext::<MyDeps>()`.
  It is built on the executing node, so it works under worker execution.
- **Token resolver.** Override `Agent::token_resolver` to return an
  `Arc<dyn TokenResolver>`; a tool calls `ctx.tokens().resolve("audience")` to
  mint/exchange a **fresh** access token — correct for long-running and durable
  runs whose captured principal would otherwise go stale.
- **Artifacts.** The framework injects built-in artifact tools —
  `create_artifact`, `update_artifact`, `get_artifact`, `list_artifacts`,
  `tag_artifact`. They persist to the `artifacts` table (id, name, kind,
  content/reference, `tags`, metadata, version), emit a `CUSTOM` event through the
  run hub (so a reconnecting client on any node sees them), and are fetchable at
  `GET conversations/{pid}/artifacts` and `.../artifacts/{artifact_pid}`.
- **Context & uploads.** Attach context to a conversation with
  `POST conversations/{pid}/context`, or upload a file with
  `POST conversations/{pid}/context/upload` (multipart → shared `Storage`). The
  agent reads them with the built-in `list_context` / `read_context` tools.

### Multitenancy (scoping conversations)

Conversations carry a `scope` JSON column. Tenant them by implementing a
`ScopeResolver` (compute the scope from request headers — e.g. an
`X-Organization-Id` — after loading/authorizing the org/project) and mounting it
with `routes_with_scope(registry, scope)`. The resolver stamps the scope on
create and filters every conversation read through one choke point, so a request
cannot reach a conversation outside its scope. The scope is read back off the row
on the executing node and exposed to tools via `ctx.scope`. Apps that own their
controller can call `service::create_conversation` / `service::find_conversation`
directly.

## Building blocks for richer agents

The framework injects a set of built-in tools into every run and exposes `Agent`
factories for the cross-cutting concerns a production, data-collating agent
needs:

- **Long-term memory (RAG).** `remember` / `search_memory` tools over a
  tenant-scoped `memories` table; `Agent::embedder` enables semantic (cosine)
  retrieval, else search is lexical. `cite` streams provenance.
- **Shared state.** `get_state` / `set_state` / `patch_state` persist structured
  working memory on the conversation and stream `STATE_SNAPSHOT` / `STATE_DELTA`
  so the UI reflects "the report so far" live.
- **Guardrails & budgets.** `Agent::guardrail` can rewrite or block model input
  and output (PII/injection/moderation); `Agent::budget` caps spend per
  tenant/run.
- **Deterministic workflows.** `SequentialAgent` / `ParallelAgent` / `LoopAgent`
  orchestrate child agents (pipe / fan-out / iterate) without an LLM in the loop.
- **Structured output.** `Agent::response_schema` constrains the answer to a JSON
  schema — reliable reports (`response_schema_text` to send it as written).
- **Planning & thinking.** `Agent::planner` (see `react_planner()`) adds a
  plan-then-act directive; the model's reasoning streams as `THINKING_CONTENT`.
- **Human-in-the-loop.** `ask_user` pauses for a clarifying answer;
  `suggest_followups` streams next-step prompts; long tools report progress via
  `ctx.progress()`.
- **Vision and files.** `multimodal_content(text, image_urls)` stores a user turn
  as image+text content for vision models; `content_parts(text, parts)` takes any
  content parts (a PDF `file` part, for example).
- **Eval.** `EvalCase` + `run_suite` assert on the trajectory (tools called +
  output) for regression tests.

## What lives where

| Concern                              | Location                                   |
|--------------------------------------|--------------------------------------------|
| AG-UI wire events, message parts     | `loco_rs::agui::protocol`                  |
| LLM provider abstraction             | `loco_rs::agui::provider`                  |
| Run loop (`run_turn` / `resume`)     | `loco_rs::agui::runtime`                   |
| Typed tools                          | `loco_rs::agui::tool`                      |
| Tool context (deps/scope/tokens)     | `loco_rs::agui::context`                   |
| Built-in artifact tools              | `loco_rs::agui::artifact`                  |
| Built-in context/upload tools        | `loco_rs::agui::context_tool`              |
| Long-term memory (RAG)               | `loco_rs::agui::memory`                    |
| Shared-state tools                   | `loco_rs::agui::state_tool`                |
| Interaction tools (ask_user, ...)    | `loco_rs::agui::interact`                  |
| Guardrails + budgets                 | `loco_rs::agui::guardrail`                 |
| Workflow agents (seq/par/loop)       | `loco_rs::agui::workflow`                  |
| Trajectory eval harness              | `loco_rs::agui::eval`                      |
| Tenancy scope resolver               | `loco_rs::agui::scope`                     |
| Subagents                            | `loco_rs::agui::subagent`                  |
| Agent trait + registry + hooks       | `loco_rs::agui::agent`                     |
| Run hub (resumable/cancellable)      | `loco_rs::agui::hub`                        |
| Conversation store (DB)              | `loco_rs::agui::store`                      |
| Framework-owned entities             | `loco_rs::agui::entities`                   |
| Provider / prompt factories          | `loco_rs::agui::service`                    |
| HTTP router                          | `loco_rs::agui::controller`                 |
| Dispatch, jobs, durable worker       | `loco_rs::agui::worker`                     |
| Task record (state of a run)         | `loco_rs::agui::task`                       |
| Delegation (subagents as runs)       | `loco_rs::agui::delegate`                   |
| Permission rules                     | `loco_rs::agui::permissions`                |
| A2A server and client (`a2a` feature)| `loco_rs::agui::a2a`                        |
| **Your agents** (prompt/tools/hooks) | `src/agents/`                              |
