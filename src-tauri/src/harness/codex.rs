//! Codex app-server adapter: JSON-RPC over framed stdio.
//!
//! Method, parameter and notification names come from the JSON schema that
//! `codex-cli 0.170.0` generates. Responses are parsed loosely: fields the
//! schema does not list (the spike observed `readStates` and
//! `workspaceRouting`) are ignored, and a missing optional field never fails
//! the call.
//!
//! This slice deliberately starts no model turn on its own. `start_turn` is a
//! public call for an explicit caller; no test and no other code path here
//! invokes it against a real Codex process.

use crate::{
    containment::{prepare_command, SpawnPolicy},
    error::{AppError, AppResult},
    harness::{process::AgentProcess, transport::FrameError, HarnessEvent},
};
use serde_json::{json, Map, Value};
use std::{
    collections::{HashSet, VecDeque},
    path::Path,
};
use tracing::{debug, warn};

/// The only Codex series this adapter has been checked against. The
/// app-server surface is labelled experimental, so a newer minor version is
/// refused rather than guessed at.
pub const TESTED_SERIES: &str = "0.170.";

/// The client name Octran presents during `initialize`.
const CLIENT_NAME: &str = "octran-code";
const CLIENT_TITLE: &str = "Octran Code";

const MAX_ID_BYTES: usize = 256;
const MAX_TEXT_BYTES: usize = 1024 * 1024;
const MAX_PATH_BYTES: usize = 4096;
const MAX_STATUS_BYTES: usize = 32;
const MAX_KIND_BYTES: usize = 32;
const MAX_MESSAGE_BYTES: usize = 512;
const MAX_USER_AGENT_BYTES: usize = 512;
const MAX_CURSOR_BYTES: usize = 4096;
const MAX_VERSION_BYTES: usize = 32;

/// One framed JSON channel. `AgentProcess` is the production implementation;
/// tests use a scripted in-memory queue so no Codex process is needed.
///
/// The futures are `Send`, so a client can run on any Tokio task. That is why
/// `AgentProcess::send` returns an owned future instead of borrowing `self`.
pub trait FrameChannel: Send {
    fn send(&self, frame: &Value) -> impl std::future::Future<Output = AppResult<()>> + Send;
    fn next_frame(
        &mut self,
    ) -> impl std::future::Future<Output = Option<Result<Value, FrameError>>> + Send;
}

impl FrameChannel for AgentProcess {
    fn send(&self, frame: &Value) -> impl std::future::Future<Output = AppResult<()>> + Send {
        AgentProcess::send(self, frame)
    }

    fn next_frame(
        &mut self,
    ) -> impl std::future::Future<Output = Option<Result<Value, FrameError>>> + Send {
        AgentProcess::next_frame(self)
    }
}

/// Run the installed `codex --version` through the containment seam and
/// return only the tested version token. No model turn is started.
pub fn probe_version(policy: SpawnPolicy) -> AppResult<String> {
    let output = prepare_command(policy, "codex")?
        .arg("--version")
        .spawn()
        .map_err(|_| probe_failed())?
        .wait_with_output()
        .map_err(|_| probe_failed())?;
    if !output.status.success() {
        return Err(probe_failed());
    }
    check_version(&String::from_utf8_lossy(&output.stdout))
}

/// Accept only a version token that begins with [`TESTED_SERIES`]. The
/// installed CLI prints `codex-cli 0.170.0`; callers may also pass a bare
/// version string.
pub fn check_version(output: &str) -> AppResult<String> {
    for token in output.split_whitespace() {
        let token = token.trim_matches(|ch: char| matches!(ch, ',' | ';' | '(' | ')'));
        if token.starts_with(TESTED_SERIES) {
            return Ok(capped(token, MAX_VERSION_BYTES));
        }
    }
    Err(AppError::new(
        "harness_version_unsupported",
        "The installed Codex version is not supported; this build requires the 0.170 series.",
    ))
}

fn probe_failed() -> AppError {
    AppError::new(
        "harness_version_probe_failed",
        "The installed Codex CLI could not be run for its version.",
    )
}

/// What `initialize` reported. `codexHome` is parsed but intentionally not
/// stored or logged: it names the agent's private state directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexHandshake {
    pub version: String,
    pub user_agent: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadRef {
    pub id: String,
    pub model: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ThreadPage {
    pub threads: Vec<ThreadRef>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnRef {
    pub id: String,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TurnPage {
    pub turns: Vec<TurnRef>,
    pub next_cursor: Option<String>,
}

/// Readiness only: whether an account is present, never an account value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountReadiness {
    pub has_account: bool,
    pub requires_openai_auth: bool,
    pub has_user_id: bool,
}

/// Readiness only: key presence and counts, never configuration values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigReadiness {
    pub has_config: bool,
    pub origin_count: usize,
    pub layer_count: usize,
}

/// One app-server connection. Requests get increasing integer ids; every
/// other frame that arrives while a response is awaited is dispatched too.
pub struct CodexClient<C: FrameChannel> {
    channel: C,
    next_id: i64,
    events: VecDeque<HarnessEvent>,
    active_turn: Option<String>,
    completed_turns: HashSet<String>,
    closed: bool,
}

impl<C: FrameChannel> CodexClient<C> {
    pub fn new(channel: C) -> Self {
        Self {
            channel,
            next_id: 1,
            events: VecDeque::new(),
            active_turn: None,
            completed_turns: HashSet::new(),
            closed: false,
        }
    }

    /// Probe the installed CLI and then perform the handshake. The probe runs
    /// on a blocking thread; it only asks for `--version`.
    pub async fn handshake_with_installed(
        &mut self,
        policy: SpawnPolicy,
    ) -> AppResult<CodexHandshake> {
        let version = tokio::task::spawn_blocking(move || probe_version(policy))
            .await
            .map_err(|_| probe_failed())??;
        self.handshake(&version).await
    }

    /// Send `initialize`, wait for its response, then send `initialized`.
    /// `version_line` is the output of the installed `codex --version`.
    pub async fn handshake(&mut self, version_line: &str) -> AppResult<CodexHandshake> {
        let version = check_version(version_line)?;
        let result = self
            .request_value(
                "initialize",
                json!({
                    "clientInfo": {
                        "name": CLIENT_NAME,
                        "title": CLIENT_TITLE,
                        "version": env!("CARGO_PKG_VERSION"),
                    }
                }),
            )
            .await
            .map_err(|failure| failure.app)?;

        let user_agent = result
            .get("userAgent")
            .and_then(Value::as_str)
            .map(|value| capped(value, MAX_USER_AGENT_BYTES))
            .unwrap_or_default();
        // Parsed to make sure the field is understood, then discarded. It is
        // never stored and never logged.
        let _codex_home = result.get("codexHome").and_then(Value::as_str);

        self.channel
            .send(&json!({ "method": "initialized" }))
            .await?;

        Ok(CodexHandshake {
            version,
            user_agent,
        })
    }

    /// `thread/start` with an explicit cwd, model and fixed sandbox choices.
    pub async fn start_thread(&mut self, cwd: &Path, model: Option<&str>) -> AppResult<ThreadRef> {
        let mut params = Map::new();
        params.insert("cwd".into(), json!(cwd.to_string_lossy()));
        params.insert("approvalPolicy".into(), json!("never"));
        params.insert("sandbox".into(), json!("workspace-write"));
        if let Some(model) = model {
            params.insert("model".into(), json!(model));
        }
        let result = self
            .request_value("thread/start", Value::Object(params))
            .await
            .map_err(|failure| failure.app)?;
        thread_ref(&result)
    }

    /// `thread/resume` by native id. A provider mismatch is retried once with
    /// `thread/fork`, because a provider cannot be changed on resume.
    pub async fn resume_thread(&mut self, thread_id: &str) -> AppResult<ThreadRef> {
        let params = json!({ "threadId": thread_id });
        match self.request_value("thread/resume", params.clone()).await {
            Ok(result) => thread_ref(&result),
            Err(failure) if failure.provider_mismatch => {
                let result = self
                    .request_value("thread/fork", params)
                    .await
                    .map_err(|failure| failure.app)?;
                thread_ref(&result)
            }
            Err(failure) => Err(failure.app),
        }
    }

    /// `thread/fork` by native id.
    pub async fn fork_thread(&mut self, thread_id: &str) -> AppResult<ThreadRef> {
        let result = self
            .request_value("thread/fork", json!({ "threadId": thread_id }))
            .await
            .map_err(|failure| failure.app)?;
        thread_ref(&result)
    }

    /// `thread/list` with the schema's `limit` and `cursor` parameters.
    pub async fn list_threads(
        &mut self,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> AppResult<ThreadPage> {
        let mut params = Map::new();
        if let Some(limit) = limit {
            params.insert("limit".into(), json!(limit));
        }
        if let Some(cursor) = cursor {
            params.insert("cursor".into(), json!(cursor));
        }
        let result = self
            .request_value("thread/list", Value::Object(params))
            .await
            .map_err(|failure| failure.app)?;
        Ok(thread_page(&result))
    }

    /// `thread/turns/list` reads a thread's turns without loading or resuming
    /// the thread itself.
    pub async fn list_turns(
        &mut self,
        thread_id: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> AppResult<TurnPage> {
        let mut params = Map::new();
        params.insert("threadId".into(), json!(thread_id));
        if let Some(limit) = limit {
            params.insert("limit".into(), json!(limit));
        }
        if let Some(cursor) = cursor {
            params.insert("cursor".into(), json!(cursor));
        }
        let result = self
            .request_value("thread/turns/list", Value::Object(params))
            .await
            .map_err(|failure| failure.app)?;
        Ok(turn_page(&result))
    }

    /// Start one turn. Only an explicit caller may reach this; no test calls
    /// it, and nothing else in this module starts a model turn.
    pub async fn start_turn(&mut self, thread_id: &str, text: &str) -> AppResult<TurnRef> {
        let input = json!([{
            "type": "text",
            "text": capped(text, MAX_TEXT_BYTES),
        }]);
        let result = self
            .request_value(
                "turn/start",
                json!({ "threadId": thread_id, "input": input }),
            )
            .await
            .map_err(|failure| failure.app)?;
        let turn = turn_ref(&result)?;
        self.active_turn = Some(turn.id.clone());
        Ok(turn)
    }

    /// `turn/interrupt` with both native ids.
    pub async fn interrupt_turn(&mut self, thread_id: &str, turn_id: &str) -> AppResult<()> {
        self.request_value(
            "turn/interrupt",
            json!({ "threadId": thread_id, "turnId": turn_id }),
        )
        .await
        .map(|_| ())
        .map_err(|failure| failure.app)
    }

    /// `account/read` reduced to booleans. Values are never returned or
    /// logged.
    pub async fn account_readiness(&mut self) -> AppResult<AccountReadiness> {
        let result = self
            .request_value("account/read", json!({}))
            .await
            .map_err(|failure| failure.app)?;
        Ok(AccountReadiness {
            has_account: result.get("account").is_some_and(|value| !value.is_null()),
            requires_openai_auth: result
                .get("requiresOpenaiAuth")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            has_user_id: result.get("userId").is_some_and(|value| !value.is_null()),
        })
    }

    /// `config/read` reduced to key presence and counts. Values are never
    /// returned or logged.
    pub async fn config_readiness(&mut self) -> AppResult<ConfigReadiness> {
        let result = self
            .request_value("config/read", json!({}))
            .await
            .map_err(|failure| failure.app)?;
        Ok(ConfigReadiness {
            has_config: result.get("config").is_some_and(Value::is_object),
            origin_count: result
                .get("origins")
                .and_then(Value::as_object)
                .map(Map::len)
                .unwrap_or(0),
            layer_count: result
                .get("layers")
                .and_then(Value::as_array)
                .map(Vec::len)
                .unwrap_or(0),
        })
    }

    /// Drain events produced while waiting for request responses.
    pub fn take_events(&mut self) -> Vec<HarnessEvent> {
        self.events.drain(..).collect()
    }

    /// The next event for the active turn. Notifications are mapped, server
    /// requests are answered, malformed frames are skipped without content,
    /// and EOF before `turn/completed` yields exactly one `Failed` with
    /// `agent_disconnected`. A caller owns any timeout around this call.
    pub async fn next_event(&mut self) -> Option<HarnessEvent> {
        loop {
            if let Some(event) = self.events.pop_front() {
                return Some(event);
            }
            if self.closed {
                return None;
            }
            match self.channel.next_frame().await {
                None => {
                    self.closed = true;
                    if let Some(turn_id) = self.active_turn.take() {
                        if !self.completed_turns.contains(&turn_id) {
                            return Some(failed_disconnected(&turn_id));
                        }
                    }
                    return None;
                }
                Some(Err(FrameError::Oversized)) => {
                    warn!("discarded an oversized codex frame");
                    continue;
                }
                Some(Err(_)) => {
                    debug!("discarded a malformed codex frame");
                    continue;
                }
                Some(Ok(frame)) => {
                    if self.dispatch_incoming(frame).await.is_err() {
                        // A response could not be written, so the channel is
                        // gone. End the turn the same way as an EOF.
                        self.closed = true;
                        if let Some(turn_id) = self.active_turn.take() {
                            if !self.completed_turns.contains(&turn_id) {
                                return Some(failed_disconnected(&turn_id));
                            }
                        }
                        return None;
                    }
                }
            }
        }
    }

    fn take_id(&mut self) -> i64 {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        id
    }

    /// Send one request and wait for the response with the same id. Every
    /// other frame is handled first: notifications become events and server
    /// requests are answered. Error responses are reduced to an `AppError`
    /// that keeps the numeric JSON-RPC code but never the server message.
    async fn request_value(&mut self, method: &str, params: Value) -> Result<Value, RpcFailure> {
        let id = self.take_id();
        let request = json!({ "id": id, "method": method, "params": params });
        self.channel
            .send(&request)
            .await
            .map_err(RpcFailure::from_app)?;

        loop {
            let frame = match self.channel.next_frame().await {
                None => return Err(RpcFailure::disconnected()),
                Some(Err(FrameError::Oversized)) => {
                    warn!("discarded an oversized codex frame");
                    continue;
                }
                Some(Err(_)) => {
                    debug!("discarded a malformed codex frame");
                    continue;
                }
                Some(Ok(frame)) => frame,
            };
            let Some(object) = frame.as_object() else {
                debug!("unrecognised codex frame");
                continue;
            };

            if let Some(server_method) = object.get("method").and_then(Value::as_str) {
                if object.contains_key("id") {
                    self.answer_server_request(object)
                        .await
                        .map_err(RpcFailure::from_app)?;
                } else {
                    self.handle_notification(server_method, object.get("params"));
                }
                continue;
            }

            if let Some(response_id) = object.get("id") {
                if id_matches(response_id, id) {
                    if let Some(error) = object.get("error") {
                        return Err(RpcFailure::from_error(error));
                    }
                    return Ok(object.get("result").cloned().unwrap_or(Value::Null));
                }
                debug!("ignored a response for an unknown request id");
                continue;
            }

            debug!("unrecognised codex frame");
        }
    }

    async fn dispatch_incoming(&mut self, frame: Value) -> AppResult<()> {
        let Some(object) = frame.as_object() else {
            debug!("unrecognised codex frame");
            return Ok(());
        };
        if let Some(method) = object.get("method").and_then(Value::as_str) {
            if object.contains_key("id") {
                return self.answer_server_request(object).await;
            }
            self.handle_notification(method, object.get("params"));
            return Ok(());
        }
        if object.contains_key("id") {
            debug!("ignored a codex response with no pending request");
        } else {
            debug!("unrecognised codex frame");
        }
        Ok(())
    }

    /// Answer every server request so Codex never waits on one. Approvals are
    /// always declined in this slice; none is accepted, and no command text
    /// from the request is copied into the event or the response.
    async fn answer_server_request(&mut self, request: &Map<String, Value>) -> AppResult<()> {
        let id = request.get("id").cloned().unwrap_or(Value::Null);
        let method = request
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let params = request.get("params").cloned().unwrap_or(Value::Null);

        let response = match method {
            "item/commandExecution/requestApproval" => {
                let turn_id = text_field(&params, "turnId").unwrap_or("");
                let item_id = text_field(&params, "itemId");
                self.declined_tool("command", turn_id, item_id);
                json!({ "decision": "decline" })
            }
            "item/fileChange/requestApproval" => {
                let turn_id = text_field(&params, "turnId").unwrap_or("");
                let item_id = text_field(&params, "itemId");
                self.declined_tool("file_change", turn_id, item_id);
                json!({ "decision": "decline" })
            }
            "item/permissions/requestApproval" => {
                let turn_id = text_field(&params, "turnId").unwrap_or("");
                let item_id = text_field(&params, "itemId");
                self.declined_tool("permissions", turn_id, item_id);
                // The permissions response schema has no decline field. An
                // empty grant is the only valid response that grants nothing.
                json!({ "permissions": {} })
            }
            "mcpServer/elicitation/request" => {
                let turn_id = text_field(&params, "turnId").unwrap_or("");
                self.declined_tool("mcp_elicitation", turn_id, None);
                json!({ "action": "decline" })
            }
            "execCommandApproval" => {
                let call_id = text_field(&params, "callId");
                // The legacy request carries no turn id, only a thread id.
                self.declined_tool("command", "", call_id);
                json!({
                    "decision": { "denied": { "rejection": "Declined by Octran Code." } }
                })
            }
            "applyPatchApproval" => {
                let call_id = text_field(&params, "callId");
                self.declined_tool("file_change", "", call_id);
                json!({
                    "decision": { "denied": { "rejection": "Declined by Octran Code." } }
                })
            }
            _ => {
                debug!(method, "unsupported codex server request");
                return self
                    .send_rpc_error(&id, -32601, "Method not supported by this client.")
                    .await;
            }
        };

        self.channel
            .send(&json!({ "id": id, "result": response }))
            .await
    }

    /// Taken by `&mut self` so the future never holds a shared borrow of the
    /// client across an await. A shared borrow would need the process channel to
    /// be `Sync`, and it is not.
    async fn send_rpc_error(&mut self, id: &Value, code: i64, message: &str) -> AppResult<()> {
        self.channel
            .send(&json!({ "id": id, "error": { "code": code, "message": message } }))
            .await
    }

    fn declined_tool(&mut self, kind: &str, turn_id: &str, native_id: Option<&str>) {
        self.events.push_back(HarnessEvent::Tool {
            turn_id: capped(turn_id, MAX_ID_BYTES),
            native_id: native_id.map(|value| capped(value, MAX_ID_BYTES)),
            kind: capped(kind, MAX_KIND_BYTES),
            path: None,
            status: "declined".into(),
        });
    }

    fn handle_notification(&mut self, method: &str, params: Option<&Value>) {
        match method {
            "turn/started" => {
                let Some(turn) = params.and_then(|value| value.get("turn")) else {
                    debug!(method, "notification without a turn");
                    return;
                };
                let Some(turn_id) = text_field(turn, "id") else {
                    debug!(method, "notification without a turn id");
                    return;
                };
                self.active_turn = Some(turn_id.to_owned());
                self.completed_turns.remove(turn_id);
                self.events.push_back(HarnessEvent::TurnStarted {
                    turn_id: capped(turn_id, MAX_ID_BYTES),
                });
            }
            "turn/completed" => {
                let Some(turn) = params.and_then(|value| value.get("turn")) else {
                    debug!(method, "notification without a turn");
                    return;
                };
                let Some(turn_id) = text_field(turn, "id") else {
                    debug!(method, "notification without a turn id");
                    return;
                };
                let status = text_field(turn, "status").unwrap_or("unknown");
                self.completed_turns.insert(turn_id.to_owned());
                if self.active_turn.as_deref() == Some(turn_id) {
                    self.active_turn = None;
                }
                self.events.push_back(HarnessEvent::TurnCompleted {
                    turn_id: capped(turn_id, MAX_ID_BYTES),
                    status: capped(status, MAX_STATUS_BYTES),
                });
            }
            "item/agentMessage/delta" => {
                let Some(params) = params else {
                    debug!(method, "notification without params");
                    return;
                };
                let turn_id = text_field(params, "turnId").unwrap_or("");
                let delta = text_field(params, "delta").unwrap_or("");
                self.events.push_back(HarnessEvent::TextDelta {
                    turn_id: capped(turn_id, MAX_ID_BYTES),
                    text: capped(delta, MAX_TEXT_BYTES),
                });
            }
            "item/started" | "item/completed" => {
                let Some(params) = params else {
                    debug!(method, "notification without params");
                    return;
                };
                let turn_id = text_field(params, "turnId").unwrap_or("");
                let Some(item) = params.get("item") else {
                    debug!(method, "notification without an item");
                    return;
                };
                let item_type = text_field(item, "type").unwrap_or("");
                if method == "item/completed" && item_type == "agentMessage" {
                    let text = text_field(item, "text").unwrap_or("");
                    self.events.push_back(HarnessEvent::AssistantMessage {
                        turn_id: capped(turn_id, MAX_ID_BYTES),
                        text: capped(text, MAX_TEXT_BYTES),
                    });
                } else if let Some(event) = tool_event(turn_id, item) {
                    self.events.push_back(event);
                }
            }
            "thread/tokenUsage/updated" => {
                let Some(params) = params else {
                    debug!(method, "notification without params");
                    return;
                };
                let turn_id = text_field(params, "turnId").unwrap_or("");
                let last = params.get("tokenUsage").and_then(|value| value.get("last"));
                self.events.push_back(HarnessEvent::Usage {
                    turn_id: capped(turn_id, MAX_ID_BYTES),
                    input_tokens: token_count(last, "inputTokens"),
                    output_tokens: token_count(last, "outputTokens"),
                });
            }
            "error" => {
                let Some(params) = params else {
                    debug!(method, "notification without params");
                    return;
                };
                // A retryable error leaves the turn running, so it is not a
                // terminal event. Only the final error becomes `Failed`.
                let will_retry = params
                    .get("willRetry")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if !will_retry {
                    let turn_id = text_field(params, "turnId").unwrap_or("");
                    self.events.push_back(HarnessEvent::Failed {
                        turn_id: capped(turn_id, MAX_ID_BYTES),
                        code: "codex_turn_error".into(),
                        message: capped("Codex reported a turn error.", MAX_MESSAGE_BYTES),
                    });
                }
            }
            _ => debug!(method, "unhandled codex notification"),
        }
    }
}

struct RpcFailure {
    app: AppError,
    provider_mismatch: bool,
}

impl RpcFailure {
    fn disconnected() -> Self {
        Self {
            app: AppError::new(
                "agent_disconnected",
                "The agent disconnected before responding.",
            ),
            provider_mismatch: false,
        }
    }

    fn from_app(app: AppError) -> Self {
        Self {
            app,
            provider_mismatch: false,
        }
    }

    /// Reduce a JSON-RPC error envelope to an `AppError`. The server's
    /// `message` is never copied: it may contain user content. The numeric
    /// code is kept in our fixed message, and `-32600` / `-32601` get stable
    /// codes. `data.type == "modelProviderMismatch"` is remembered so resume
    /// can fork.
    fn from_error(error: &Value) -> Self {
        let numeric = error.get("code").and_then(Value::as_i64);
        let provider_mismatch = error
            .get("data")
            .and_then(Value::as_object)
            .and_then(|data| data.get("type"))
            .and_then(Value::as_str)
            == Some("modelProviderMismatch");

        let app = match numeric {
            Some(-32600) => AppError::new(
                "codex_invalid_request",
                "Codex rejected the request as invalid (JSON-RPC error -32600).",
            ),
            Some(-32601) => AppError::new(
                "codex_method_unavailable",
                "Codex does not support this method (JSON-RPC error -32601).",
            ),
            Some(code) => AppError::new(
                "codex_protocol_error",
                format!("Codex returned an error response (JSON-RPC error {code})."),
            ),
            None => AppError::new("codex_protocol_error", "Codex returned an error response."),
        };
        Self {
            app,
            provider_mismatch,
        }
    }
}

fn id_matches(value: &Value, expected: i64) -> bool {
    value.as_i64() == Some(expected)
        || value.as_str().and_then(|text| text.parse::<i64>().ok()) == Some(expected)
}

fn text_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

fn token_count(value: Option<&Value>, key: &str) -> u64 {
    value
        .and_then(|value| value.get(key))
        .and_then(Value::as_i64)
        .map(|count| count.max(0) as u64)
        .unwrap_or(0)
}

/// Map a command or file-change item to a `Tool` event. Only schema fields
/// are used: `id`, `type`, `status`, and `changes[].path`. A command's argv is
/// never invented or copied.
fn tool_event(turn_id: &str, item: &Value) -> Option<HarnessEvent> {
    let item_type = text_field(item, "type")?;
    let kind = match item_type {
        "commandExecution" => "command",
        "fileChange" => "file_change",
        _ => return None,
    };
    let path = if item_type == "fileChange" {
        item.get("changes")
            .and_then(Value::as_array)
            .and_then(|changes| changes.first())
            .and_then(|change| text_field(change, "path"))
    } else {
        None
    };
    Some(HarnessEvent::Tool {
        turn_id: capped(turn_id, MAX_ID_BYTES),
        native_id: text_field(item, "id").map(|value| capped(value, MAX_ID_BYTES)),
        kind: capped(kind, MAX_KIND_BYTES),
        path: path.map(|value| capped(value, MAX_PATH_BYTES)),
        status: capped(
            text_field(item, "status").unwrap_or("unknown"),
            MAX_STATUS_BYTES,
        ),
    })
}

fn thread_ref(result: &Value) -> AppResult<ThreadRef> {
    let thread = result.get("thread").ok_or_else(|| {
        AppError::new(
            "codex_protocol_error",
            "Codex returned a thread response without a thread.",
        )
    })?;
    let id = text_field(thread, "id")
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            AppError::new(
                "codex_protocol_error",
                "Codex returned a thread response without a thread id.",
            )
        })?;
    Ok(ThreadRef {
        id: capped(id, MAX_ID_BYTES),
        model: text_field(thread, "model").map(|value| capped(value, MAX_ID_BYTES)),
    })
}

fn turn_ref(result: &Value) -> AppResult<TurnRef> {
    let turn = result.get("turn").ok_or_else(|| {
        AppError::new(
            "codex_protocol_error",
            "Codex returned a turn response without a turn.",
        )
    })?;
    let id = text_field(turn, "id")
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            AppError::new(
                "codex_protocol_error",
                "Codex returned a turn response without a turn id.",
            )
        })?;
    Ok(TurnRef {
        id: capped(id, MAX_ID_BYTES),
        status: capped(
            text_field(turn, "status").unwrap_or("unknown"),
            MAX_STATUS_BYTES,
        ),
    })
}

/// Parse `ThreadListResponse.data` loosely. Titles, previews and other user
/// content are deliberately not carried.
fn thread_page(result: &Value) -> ThreadPage {
    let threads = result
        .get("data")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let id = text_field(item, "id")?;
                    Some(ThreadRef {
                        id: capped(id, MAX_ID_BYTES),
                        model: text_field(item, "model").map(|value| capped(value, MAX_ID_BYTES)),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    ThreadPage {
        threads,
        next_cursor: text_field(result, "nextCursor").map(|value| capped(value, MAX_CURSOR_BYTES)),
    }
}

fn turn_page(result: &Value) -> TurnPage {
    let turns = result
        .get("data")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let id = text_field(item, "id")?;
                    Some(TurnRef {
                        id: capped(id, MAX_ID_BYTES),
                        status: capped(
                            text_field(item, "status").unwrap_or("unknown"),
                            MAX_STATUS_BYTES,
                        ),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    TurnPage {
        turns,
        next_cursor: text_field(result, "nextCursor").map(|value| capped(value, MAX_CURSOR_BYTES)),
    }
}

fn failed_disconnected(turn_id: &str) -> HarnessEvent {
    HarnessEvent::Failed {
        turn_id: capped(turn_id, MAX_ID_BYTES),
        code: "agent_disconnected".into(),
        message: capped(
            "The agent disconnected before the turn completed.",
            MAX_MESSAGE_BYTES,
        ),
    }
}

/// Cap one string at construction time, on a UTF-8 boundary. No suffix is
/// added, so the retained prefix is exactly the agent's text.
fn capped(value: &str, limit: usize) -> String {
    if value.len() <= limit {
        return value.to_owned();
    }
    let mut end = limit;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct ScriptedChannel {
        incoming: Arc<Mutex<VecDeque<Result<Value, FrameError>>>>,
        sent: Arc<Mutex<Vec<Value>>>,
    }

    impl ScriptedChannel {
        fn new(incoming: Vec<Value>) -> Self {
            Self {
                incoming: Arc::new(Mutex::new(incoming.into_iter().map(Ok).collect())),
                sent: Arc::default(),
            }
        }

        fn sent(&self) -> Vec<Value> {
            self.sent.lock().expect("sent lock").clone()
        }
    }

    impl FrameChannel for ScriptedChannel {
        fn send(&self, frame: &Value) -> impl std::future::Future<Output = AppResult<()>> + Send {
            self.sent.lock().expect("sent lock").push(frame.clone());
            std::future::ready(Ok(()))
        }

        fn next_frame(
            &mut self,
        ) -> impl std::future::Future<Output = Option<Result<Value, FrameError>>> + Send {
            let next = self.incoming.lock().expect("incoming lock").pop_front();
            std::future::ready(next)
        }
    }

    fn started(turn_id: &str) -> Value {
        json!({"method":"turn/started","params":{"threadId":"t","turn":{"id":turn_id,"status":"inProgress","items":[]}}})
    }

    fn completed(turn_id: &str, status: &str) -> Value {
        json!({"method":"turn/completed","params":{"threadId":"t","turn":{"id":turn_id,"status":status,"items":[]}}})
    }

    fn tool(
        turn_id: &str,
        native_id: &str,
        kind: &str,
        path: Option<&str>,
        status: &str,
    ) -> HarnessEvent {
        HarnessEvent::Tool {
            turn_id: turn_id.into(),
            native_id: Some(native_id.into()),
            kind: kind.into(),
            path: path.map(str::to_owned),
            status: status.into(),
        }
    }

    /// Compile-time check, never called: the adapter's futures must be `Send`
    /// for the real process channel too, so a client can run on any Tokio task.
    #[allow(dead_code)]
    fn client_futures_are_send_for_the_real_channel(client: &mut CodexClient<AgentProcess>) {
        fn assert_send<T: Send>(_future: T) {}
        assert_send(client.handshake("codex-cli 0.170.0"));
        assert_send(client.list_threads(None, None));
        assert_send(client.next_event());
    }

    #[tokio::test]
    async fn handshake_is_initialize_then_initialized_and_refuses_0_171() {
        let channel = ScriptedChannel::new(vec![json!({"id":1,"result":{
            "userAgent":"octran-code/0.0.0 codex-cli/0.170.0",
            "codexHome":"C:\\Users\\example\\.codex","platformFamily":"windows","workspaceRouting":{}
        }})]);
        let sent = channel.clone();
        let mut client = CodexClient::new(channel);
        let handshake = client
            .handshake("codex-cli 0.170.0")
            .await
            .expect("handshake");
        assert_eq!(handshake.version, "0.170.0");
        assert!(handshake.user_agent.contains("0.170.0"));
        assert!(!handshake.user_agent.contains("C:\\Users"));
        let frames = sent.sent();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0]["method"], "initialize");
        assert_eq!(frames[0]["params"]["clientInfo"]["name"], "octran-code");
        assert_eq!(frames[0]["params"]["clientInfo"]["title"], "Octran Code");
        assert_eq!(
            frames[0]["params"]["clientInfo"]["version"],
            env!("CARGO_PKG_VERSION")
        );
        assert_eq!(frames[1], json!({"method":"initialized"}));

        let refused = ScriptedChannel::new(Vec::new());
        let refused_sent = refused.clone();
        let mut refused_client = CodexClient::new(refused);
        let error = refused_client
            .handshake("codex-cli 0.171.0")
            .await
            .expect_err("0.171.0 must be refused");
        assert_eq!(error.code, "harness_version_unsupported");
        assert!(refused_sent.sent().is_empty());
        assert_eq!(check_version("codex-cli 0.170.4").unwrap(), "0.170.4");
    }

    #[tokio::test]
    async fn a_request_gets_its_response_after_notifications_arrive() {
        let channel = ScriptedChannel::new(vec![
            started("turn-1"),
            json!({"id":1,"result":{"data":[],"readStates":[],"nextCursor":null}}),
        ]);
        let sent = channel.clone();
        let mut client = CodexClient::new(channel);
        let page = client
            .list_threads(Some(5), None)
            .await
            .expect("thread/list");
        assert!(page.threads.is_empty());
        let frames = sent.sent();
        assert_eq!(frames[0]["method"], "thread/list");
        assert_eq!(frames[0]["params"]["limit"], 5);
        assert_eq!(
            client.take_events(),
            vec![HarnessEvent::TurnStarted {
                turn_id: "turn-1".into()
            }]
        );
    }

    #[tokio::test]
    async fn jsonrpc_errors_keep_codes_but_not_messages() {
        let invalid = ScriptedChannel::new(vec![json!({"id":1,"error":{
            "code":-32600,"message":"the secret user prompt was invalid"
        }})]);
        let mut client = CodexClient::new(invalid);
        let error = client
            .list_threads(None, None)
            .await
            .expect_err("invalid request");
        assert_eq!(error.code, "codex_invalid_request");
        assert!(error.message.contains("-32600"));
        assert!(!format!("{error:?}").contains("secret user prompt"));

        let unknown = ScriptedChannel::new(vec![json!({"id":1,"error":{
            "code":-32601,"message":"method not found"
        }})]);
        let mut client = CodexClient::new(unknown);
        let error = client
            .fork_thread("thread-1")
            .await
            .expect_err("unknown method");
        assert_eq!(error.code, "codex_method_unavailable");
        assert!(error.message.contains("-32601"));
    }

    #[tokio::test]
    async fn provider_mismatch_on_resume_falls_back_to_fork() {
        let channel = ScriptedChannel::new(vec![
            json!({"id":1,"error":{"code":-32600,"message":"provider mismatch","data":{
                "type":"modelProviderMismatch","modelProvider":"openai","currentModelProvider":"other"
            }}}),
            json!({"id":2,"result":{"thread":{"id":"thread-forked","model":"gpt-5"}}}),
        ]);
        let sent = channel.clone();
        let mut client = CodexClient::new(channel);
        let thread = client
            .resume_thread("thread-original")
            .await
            .expect("fork fallback");
        assert_eq!(thread.id, "thread-forked");
        assert_eq!(thread.model.as_deref(), Some("gpt-5"));
        let frames = sent.sent();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0]["method"], "thread/resume");
        assert_eq!(frames[0]["params"]["threadId"], "thread-original");
        assert_eq!(frames[1]["method"], "thread/fork");
        assert_eq!(frames[1]["params"]["threadId"], "thread-original");
    }

    #[tokio::test]
    async fn a_turn_maps_started_deltas_message_command_and_completion_in_order() {
        let channel = ScriptedChannel::new(vec![
            started("turn-1"),
            json!({"method":"item/agentMessage/delta","params":{"threadId":"t","turnId":"turn-1","itemId":"msg-1","delta":"Hello "}}),
            json!({"method":"item/completed","params":{"threadId":"t","turnId":"turn-1","completedAtMs":10,
                "item":{"id":"msg-1","type":"agentMessage","text":"Hello world"}}}),
            json!({"method":"item/completed","params":{"threadId":"t","turnId":"turn-1","completedAtMs":11,
                "item":{"id":"cmd-1","type":"commandExecution","command":"echo secret","commandActions":[],"cwd":"C:\\work","status":"completed"}}}),
            completed("turn-1", "completed"),
        ]);
        let mut client = CodexClient::new(channel);
        let mut events = Vec::new();
        while let Some(event) = client.next_event().await {
            let terminal = matches!(
                event,
                HarnessEvent::TurnCompleted { .. } | HarnessEvent::Failed { .. }
            );
            events.push(event);
            if terminal {
                break;
            }
        }
        assert_eq!(
            events,
            vec![
                HarnessEvent::TurnStarted {
                    turn_id: "turn-1".into()
                },
                HarnessEvent::TextDelta {
                    turn_id: "turn-1".into(),
                    text: "Hello ".into()
                },
                HarnessEvent::AssistantMessage {
                    turn_id: "turn-1".into(),
                    text: "Hello world".into()
                },
                tool("turn-1", "cmd-1", "command", None, "completed"),
                HarnessEvent::TurnCompleted {
                    turn_id: "turn-1".into(),
                    status: "completed".into()
                },
            ]
        );
        assert_eq!(client.next_event().await, None);
    }

    #[tokio::test]
    async fn an_approval_request_is_declined_and_never_accepted() {
        let channel = ScriptedChannel::new(vec![
            json!({"id":41,"method":"item/commandExecution/requestApproval","params":{
                "threadId":"t","turnId":"turn-1","itemId":"cmd-1","startedAtMs":10,
                "command":"printf secret","cwd":"C:\\work","reason":"needs network"
            }}),
        ]);
        let sent = channel.clone();
        let mut client = CodexClient::new(channel);
        assert_eq!(
            client.next_event().await,
            Some(tool("turn-1", "cmd-1", "command", None, "declined"))
        );
        let frames = sent.sent();
        let response = frames
            .iter()
            .find(|frame| frame.get("id") == Some(&json!(41)))
            .expect("approval response");
        assert_eq!(response["result"]["decision"], "decline");
        assert!(response.get("error").is_none());
        let serialised = serde_json::to_string(&frames).expect("sent frames");
        assert!(!serialised.contains("accept"));
        assert!(!serialised.contains("printf secret"));
    }

    #[tokio::test]
    async fn eof_mid_turn_emits_exactly_one_disconnect_failure() {
        let mut client = CodexClient::new(ScriptedChannel::new(vec![started("turn-1")]));
        assert_eq!(
            client.next_event().await,
            Some(HarnessEvent::TurnStarted {
                turn_id: "turn-1".into()
            })
        );
        assert_eq!(
            client.next_event().await,
            Some(HarnessEvent::Failed {
                turn_id: "turn-1".into(),
                code: "agent_disconnected".into(),
                message: "The agent disconnected before the turn completed.".into(),
            })
        );
        assert_eq!(client.next_event().await, None);
        assert_eq!(client.next_event().await, None);
    }

    #[tokio::test]
    async fn account_readiness_contains_no_account_values() {
        let channel = ScriptedChannel::new(vec![json!({"id":1,"result":{
            "account":{"type":"chatgpt","email":"person@example.com","planType":"pro"},
            "requiresOpenaiAuth":true,"userId":"user-secret-123",
            "workspaceRouting":{"workspace":"private-workspace"}
        }})]);
        let mut client = CodexClient::new(channel);
        let readiness = client.account_readiness().await.expect("account/read");
        assert_eq!(
            readiness,
            AccountReadiness {
                has_account: true,
                requires_openai_auth: true,
                has_user_id: true
            }
        );
        let debug = format!("{readiness:?}");
        for secret in [
            "person@example.com",
            "user-secret-123",
            "private-workspace",
            "chatgpt",
        ] {
            assert!(!debug.contains(secret));
        }
    }

    #[tokio::test]
    async fn every_string_placed_in_an_event_is_capped() {
        let long_id = "i".repeat(10_000);
        let long_text = "x".repeat(MAX_TEXT_BYTES + 5_000);
        let long_path = "p".repeat(MAX_PATH_BYTES + 100);
        let long_status = "s".repeat(500);
        let channel = ScriptedChannel::new(vec![
            started(&long_id),
            json!({"method":"item/agentMessage/delta","params":{"threadId":"t","turnId":long_id,
                "itemId":"msg-1","delta":long_text}}),
            json!({"method":"item/completed","params":{"threadId":"t","turnId":long_id,"completedAtMs":10,
                "item":{"id":"msg-1","type":"agentMessage","text":long_text}}}),
            json!({"method":"item/completed","params":{"threadId":"t","turnId":long_id,"completedAtMs":11,
                "item":{"id":long_id,"type":"fileChange","status":long_status,
                    "changes":[{"path":long_path,"diff":"d","kind":"update"}]}}}),
            completed(&long_id, &long_status),
        ]);
        let mut client = CodexClient::new(channel);
        while let Some(event) = client.next_event().await {
            assert_capped(&event);
            if matches!(
                event,
                HarnessEvent::TurnCompleted { .. } | HarnessEvent::Failed { .. }
            ) {
                break;
            }
        }
    }

    fn assert_capped(event: &HarnessEvent) {
        match event {
            HarnessEvent::TurnStarted { turn_id } => assert!(turn_id.len() <= MAX_ID_BYTES),
            HarnessEvent::TextDelta { turn_id, text }
            | HarnessEvent::AssistantMessage { turn_id, text } => {
                assert!(turn_id.len() <= MAX_ID_BYTES);
                assert!(text.len() <= MAX_TEXT_BYTES);
            }
            HarnessEvent::Tool {
                turn_id,
                native_id,
                kind,
                path,
                status,
            } => {
                assert!(turn_id.len() <= MAX_ID_BYTES);
                assert!(native_id.as_ref().is_none_or(|id| id.len() <= MAX_ID_BYTES));
                assert!(kind.len() <= MAX_KIND_BYTES);
                assert!(path
                    .as_ref()
                    .is_none_or(|path| path.len() <= MAX_PATH_BYTES));
                assert!(status.len() <= MAX_STATUS_BYTES);
            }
            HarnessEvent::TurnCompleted { turn_id, status } => {
                assert!(turn_id.len() <= MAX_ID_BYTES);
                assert!(status.len() <= MAX_STATUS_BYTES);
            }
            HarnessEvent::Failed {
                turn_id,
                code,
                message,
            } => {
                assert!(turn_id.len() <= MAX_ID_BYTES);
                assert!(code.len() <= MAX_KIND_BYTES);
                assert!(message.len() <= MAX_MESSAGE_BYTES);
            }
            _ => {}
        }
    }
}
