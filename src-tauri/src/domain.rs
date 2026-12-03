use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const TASK_TERMINAL_RUN_HISTORY_LIMIT: usize = 12;
pub const SCHEDULED_TASK_RUN_HISTORY_LIMIT: usize = 100;

pub fn now() -> String {
    chrono::Utc::now().to_rfc3339()
}
pub fn id() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn is_false(value: &bool) -> bool {
    !value
}

fn is_native_execution_target(target: &ExecutionTarget) -> bool {
    *target == ExecutionTarget::Native
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderProtocol {
    Preview,
    OpenAiResponses,
    OpenAiChat,
    Anthropic,
    Gemini,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Provider {
    pub id: String,
    pub name: String,
    pub protocol: ProviderProtocol,
    pub base_url: Option<String>,
    pub models: Vec<Model>,
    #[serde(default)]
    pub connected: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Model {
    pub id: String,
    #[serde(alias = "providerId")]
    pub provider: String,
    #[serde(alias = "name")]
    pub display_name: String,
    /// Wire API selected for a model served through a multi-protocol gateway.
    /// `None` means use the owning provider's configured default protocol.
    #[serde(default)]
    pub api_protocol: Option<ProviderProtocol>,
    #[serde(default)]
    pub capabilities: Vec<ModelCapability>,
    #[serde(default)]
    pub supports_tools: bool,
    #[serde(default)]
    pub supports_vision: bool,
    #[serde(default)]
    pub supports_reasoning: bool,
    #[serde(default = "default_true")]
    pub supports_streaming: bool,
    pub context_window: Option<u64>,
    #[serde(default)]
    pub input_price: Option<f64>,
    #[serde(default)]
    pub output_price: Option<f64>,
    #[serde(default)]
    pub status: ModelStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ModelCapability {
    Tools,
    Vision,
    Reasoning,
    Streaming,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ModelStatus {
    #[default]
    Available,
    Deprecated,
    Unavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ModelReference {
    pub provider_id: String,
    pub model_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ModelPreferences {
    pub default_model: Option<ModelReference>,
    pub favorites: Vec<ModelReference>,
    pub recent: Vec<ModelReference>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum DecisionMode {
    #[default]
    Off,
    Shadow,
    Advisory,
    Assisted,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DecisionPreferences {
    pub mode: DecisionMode,
    pub model_id: String,
}

impl Default for DecisionPreferences {
    fn default() -> Self {
        Self {
            mode: DecisionMode::Off,
            model_id: "jev-latest".into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionModel {
    pub id: String,
    pub description: String,
    pub release_date: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionAvailability {
    pub connected: bool,
    pub models: Vec<DecisionModel>,
}

/// Usage for the separate decision service. It is intentionally not merged
/// into provider usage or cost estimates for coding-model requests.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DecisionUsageRecord {
    pub id: String,
    pub session_id: String,
    pub session_title: String,
    pub project_id: String,
    /// Configured model name or alias selected by the user.
    pub model_id: String,
    /// Model identifier returned by TypeSafe for this request, when available.
    #[serde(default)]
    pub resolved_model_id: Option<String>,
    /// True when the structured answer was recorded but not used to steer the task.
    #[serde(default)]
    pub shadow_mode: bool,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub duration_ms: u64,
    pub success: bool,
    pub failure_code: Option<String>,
    pub selected_option: Option<String>,
    pub selected_probability: Option<f64>,
    pub created_at: String,
}

/// Result of replaying one synthetic Jev evaluation case. Records contain only
/// fixture identifiers and structured decisions, never repository/task content.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DecisionEvaluationRecord {
    pub id: String,
    pub run_id: String,
    pub suite_version: String,
    pub case_id: String,
    pub case_title: String,
    pub requested_model_id: String,
    pub resolved_model_id: Option<String>,
    pub expected_answers: std::collections::BTreeMap<String, Vec<String>>,
    pub actual_answers: std::collections::BTreeMap<String, String>,
    pub matched_fields: Vec<String>,
    pub mismatched_fields: Vec<String>,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub duration_ms: u64,
    pub failure_code: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum UpdateChannel {
    #[default]
    Stable,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct UpdatePreferences {
    #[serde(default = "default_true")]
    pub automatically_check: bool,
    #[serde(default)]
    pub automatically_download: bool,
    #[serde(default)]
    pub channel: UpdateChannel,
    #[serde(default)]
    pub deferred_version: Option<String>,
    #[serde(default)]
    pub skipped_version: Option<String>,
    #[serde(default)]
    pub remind_after: Option<String>,
    #[serde(default)]
    pub download_requested_version: Option<String>,
}

impl Default for UpdatePreferences {
    fn default() -> Self {
        Self {
            automatically_check: true,
            automatically_download: false,
            channel: UpdateChannel::Stable,
            deferred_version: None,
            skipped_version: None,
            remind_after: None,
            download_requested_version: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    #[serde(alias = "idle")]
    Queued,
    Planning,
    #[serde(alias = "running")]
    Working,
    #[serde(alias = "awaiting_permission")]
    WaitingForPermission,
    WaitingForUser,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceMode {
    #[default]
    Direct,
    Isolated,
}

/// Immutable task capability boundary, independent of approval grants.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TaskMode {
    #[default]
    Agent,
    Plan,
}

impl TaskMode {
    pub const PLAN_NOTICE: &str = "Plan mode is read-only. Edits, commands, and MCP execution are blocked. Start a new Agent task to implement this plan.";

    pub fn allows_tool(self, name: &str) -> bool {
        self == Self::Agent
            || matches!(
                name,
                "read_file"
                    | "read_files"
                    | "list_directory"
                    | "search_files"
                    | "search_text"
                    | "file_metadata"
                    | "find_symbol"
                    | "find_references"
                    | "inspect_project"
                    | "git_status"
                    | "git_diff"
                    | "git_log"
                    | "git_show"
                    | "git_branch"
                    | "ask_user"
            )
    }

    /// The one rule every execution path applies. An extension tool is refused
    /// in Plan mode even when its name matches a read-only built-in.
    pub fn permits(self, name: &str, extension_owned: bool) -> bool {
        self == Self::Agent || (!extension_owned && self.allows_tool(name))
    }
}

/// Where a piece of task guidance came from. Folders are the opened folder
/// (`folder`) or a folder between the repository root and it (`ancestor`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskContextScope {
    Settings,
    Ancestor,
    Folder,
    /// Guidance in a subfolder, applying to paths under it.
    Nested,
    /// A file-scoped rule, applying to the paths its frontmatter names.
    Scoped,
    /// A skill the user invoked for this task.
    Skill,
    /// A transcript from another tool that the user imported as reference. It grants nothing.
    Transcript,
}

/// The directory a task's guidance was read from: the opened folder, or the
/// task's own isolated workspace, which is where its tools act.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GuidanceRoot {
    #[default]
    Project,
    TaskWorkspace,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskContextStatus {
    Included,
    Skipped,
    /// Recorded at task start and added to the conversation only when a matching path is touched.
    Pending,
}

/// Guidance resolved when a task started. It records metadata only: the text
/// itself is part of the task's first system message, and the fingerprint lets
/// the inspector report whether the file has changed since.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskContextSource {
    pub path: String,
    pub scope: TaskContextScope,
    pub status: TaskContextStatus,
    pub summary: String,
    pub bytes: u64,
    #[serde(default)]
    pub secret_lines: Vec<u32>,
    #[serde(default)]
    pub fingerprint: Option<String>,
    /// Path patterns for `Nested` and `Scoped` sources, relative to the opened folder.
    #[serde(default)]
    pub globs: Vec<String>,
}

/// Which root guidance file a folder contributes. CLAUDE.md is always read. Of the
/// other files a folder has, the policy reads one and lists the rest as not used,
/// so conflicting guidance is never merged silently. `Default` reads AGENTS.md.
/// `AgentsOverride` reads AGENTS.override.md in place of AGENTS.md, as Codex does.
/// `GeminiFirst` and `CopilotFirst` prefer GEMINI.md or the repository's Copilot
/// instructions, and fall back to AGENTS.md.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GuidancePrecedence {
    #[default]
    Default,
    AgentsOverride,
    GeminiFirst,
    CopilotFirst,
}

/// The effective-context view. A task compares its recorded sources with the
/// files now on disk; a new task previews what it would send, with secret lines
/// masked in the preview text.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveContext {
    pub basis: EffectiveContextBasis,
    pub budget_bytes: u64,
    pub used_bytes: u64,
    /// The guidance rules version that chose these sources.
    pub resolver_version: u32,
    /// The directory the sources were read from.
    pub root: GuidanceRoot,
    pub sources: Vec<EffectiveContextSource>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EffectiveContextBasis {
    Task,
    Preview,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveContextSource {
    #[serde(flatten)]
    pub source: TaskContextSource,
    pub change: Option<SourceChange>,
    pub preview: Option<String>,
}

/// How a source differs from what the task recorded when it started.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SourceChange {
    Unchanged,
    Changed,
    Removed,
    Added,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueuedFollowUp {
    pub id: String,
    pub content: String,
    pub created_at: String,
}

/// Where a task's turns execute: Octran's native provider loop, or an external
/// agent bound through the harness supervisor.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionTarget {
    #[default]
    Native,
    Harness,
}

/// The wire protocol a harness adapter speaks. Adapters arrive in later slices.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HarnessProtocol {
    Codex,
    Acp,
    ClaudeStreamJson,
}

/// The durable link between an Octran task and one external agent session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HarnessBinding {
    pub instance_id: String,
    pub protocol: HarnessProtocol,
    #[serde(default)]
    pub native_id: Option<String>,
    pub cwd: String,
    #[serde(default)]
    pub model: Option<String>,
    pub mode: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub last_sequence: u64,
    pub state: String,
}

/// Provenance of a conversation imported from an agent's own store.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ImportOrigin {
    pub source_store: String,
    pub native_id: String,
    pub imported_at: String,
}

/// A pending approval reported by an external agent. It is a grant request,
/// not an Octran tool call, and never widens containment.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HarnessApproval {
    pub id: String,
    pub wire_id: String,
    pub title: String,
    pub categories: Vec<String>,
    pub can_always_allow: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSession {
    #[serde(default)]
    pub task_mode: TaskMode,
    #[serde(default, skip_serializing_if = "is_false")]
    pub pinned: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queued_follow_ups: Vec<QueuedFollowUp>,
    /// Parent task whose branch this task was created to extend.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// The engine that runs this task's turns. Existing tasks load as native.
    #[serde(default, skip_serializing_if = "is_native_execution_target")]
    pub execution_target: ExecutionTarget,
    /// The external agent bound to this task, once a harness turn has started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness_binding: Option<HarnessBinding>,
    /// Provenance of a conversation imported from an agent's own store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub import_origin: Option<ImportOrigin>,
    /// Last external harness used for this task's worktree, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_harness: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_model: Option<String>,
    pub id: String,
    pub project_id: String,
    pub provider_id: String,
    pub model_id: String,
    pub title: String,
    pub status: SessionStatus,
    pub messages: Vec<AgentMessage>,
    pub permission_policy: PermissionPolicy,
    #[serde(default)]
    pub pending_tool_call: Option<ToolCall>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_permission: Option<PermissionRequest>,
    /// A harness approval has no Octran tool call, so it gets its own slot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_harness_approval: Option<HarnessApproval>,
    /// Hashed grants live for the lifetime of this task. They never contain a
    /// command string or credential value.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub session_permission_grants: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub one_time_permission_grants: Vec<String>,
    #[serde(default)]
    pub pending_user_input: Option<ToolCall>,
    pub queued_tool_calls: Vec<ToolCall>,
    #[serde(default)]
    pub iterations: u32,
    #[serde(default)]
    pub tool_calls: u32,
    #[serde(default)]
    pub activity_events: Vec<AgentActivityEvent>,
    /// User-run task terminal commands and bounded, redacted output.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub terminal_runs: Vec<TaskTerminalRun>,
    pub created_at: String,
    pub updated_at: String,
    pub error: Option<String>,
    pub tool_rounds: u32,
    #[serde(default)]
    pub archived_at: Option<String>,
    #[serde(default)]
    pub git_branch: Option<String>,
    #[serde(default)]
    pub workspace_mode: WorkspaceMode,
    #[serde(default)]
    pub base_branch: Option<String>,
    #[serde(default)]
    pub worktree_path: Option<String>,
    #[serde(default)]
    pub working_context: WorkingContext,
    #[serde(default)]
    pub project_instruction_files: Vec<String>,
    #[serde(default)]
    pub context_sources: Vec<TaskContextSource>,
    /// The guidance rules version that chose `context_sources`. Zero for tasks
    /// recorded before versions were stored.
    #[serde(default)]
    pub context_resolver_version: u32,
    /// Where `context_sources` were read from. Tasks recorded before this was
    /// stored read from the opened folder.
    #[serde(default)]
    pub context_root: GuidanceRoot,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskTerminalRunStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
    TimedOut,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskTerminalRun {
    pub id: String,
    pub command: String,
    pub output: String,
    pub status: TaskTerminalRunStatus,
    pub exit_code: Option<i32>,
    pub started_at: String,
    pub completed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_port: Option<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ScheduledTaskFrequency {
    Once,
    Daily,
    Weekly,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ScheduledTaskRunStatus {
    Starting,
    Running,
    WaitingForPermission,
    WaitingForUser,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduledTask {
    pub id: String,
    pub name: String,
    pub project_id: String,
    pub provider_id: String,
    pub model_id: String,
    pub prompt: String,
    pub permission_policy: PermissionPolicy,
    pub workspace_mode: WorkspaceMode,
    pub base_branch: Option<String>,
    pub frequency: ScheduledTaskFrequency,
    pub next_run_at: String,
    pub enabled: bool,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduledTaskRun {
    pub id: String,
    pub scheduled_task_id: String,
    pub scheduled_task_name: String,
    pub scheduled_for: String,
    pub started_at: String,
    pub completed_at: Option<String>,
    pub session_id: Option<String>,
    pub status: ScheduledTaskRunStatus,
    pub error: Option<String>,
}

/// Durable, user-visible task context. It contains summaries of observable
/// work only; private model reasoning is never requested or stored here.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct WorkingContext {
    #[serde(default)]
    pub objective: String,
    #[serde(default)]
    pub decisions: Vec<String>,
    #[serde(default)]
    pub repository_facts: Vec<String>,
    #[serde(default)]
    pub implementation_state: String,
    #[serde(default)]
    pub outstanding_tasks: Vec<String>,
    /// Original user requests are retained verbatim when older assistant/tool
    /// turns are compacted so explicit constraints are never summarized away.
    #[serde(default)]
    pub protected_instructions: Vec<String>,
    #[serde(default)]
    pub compacted_through: Option<String>,
    #[serde(default)]
    pub compacted_turns: u32,
    /// Local completion evidence and optional Jev shadow classifications.
    #[serde(default)]
    pub completion_review: Option<CompletionReview>,
    /// Bounds Stage 1 recovery suggestions to one attempt per task.
    #[serde(default)]
    pub stage1_stall_signal_emitted: bool,
    /// Workspace-relative write targets already checked by the Stage 1 scope signal.
    #[serde(default)]
    pub stage1_scope_checked_paths: Vec<String>,
    /// Bounds the local-only Stage 2 focus baseline to one report per task.
    #[serde(default)]
    pub stage2_focus_baseline_emitted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompletionReview {
    pub requirements: Vec<CompletionRequirement>,
    pub changed_files: Vec<String>,
    pub test_runs: Vec<CompletionTestRun>,
    pub omitted_requirement_count: u32,
    pub jev_shadow_assessed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompletionRequirement {
    pub text: String,
    pub assessment: Option<CompletionAssessment>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompletionAssessment {
    Supported,
    Partial,
    NoEvidence,
    Unclear,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompletionTestRun {
    pub label: String,
    pub status: CompletionTestStatus,
    pub exit_code: Option<i32>,
    pub tool_call_id: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompletionTestStatus {
    Passed,
    Failed,
    Unknown,
}

impl AgentSession {
    /// Keep provider history valid when a run is interrupted or cancelled.
    pub fn close_pending_tools(&mut self, reason: &str) {
        let completed: std::collections::HashSet<_> = self
            .messages
            .iter()
            .filter_map(|message| {
                message
                    .tool_result
                    .as_ref()
                    .map(|result| result.tool_call_id.clone())
            })
            .collect();
        let calls: Vec<_> = self
            .messages
            .iter()
            .flat_map(|message| message.tool_calls.clone())
            .filter(|call| !completed.contains(&call.id))
            .collect();
        for call in calls {
            let result = ToolResult {
                tool_call_id: call.id,
                name: call.name,
                content: reason.into(),
                is_error: true,
                duration_ms: 0,
                structured_content: None,
            };
            let mut message = AgentMessage::text(MessageRole::Tool, result.content.clone());
            message.tool_result = Some(result);
            self.messages.push(message);
        }
        self.pending_tool_call = None;
        self.pending_permission = None;
        self.pending_user_input = None;
        self.queued_tool_calls.clear();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentActivityKind {
    Plan,
    Progress,
    ToolStarted,
    ToolCompleted,
    FileInspected,
    SearchPerformed,
    CommandExecuted,
    FileEdited,
    TestRun,
    ContextCompacted,
    DecisionAdvisory,
    JevRecoveryHint,
    JevScopeWarning,
    FocusBaseline,
    TaskOverlapWarning,
    ContextActivated,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentActivityEvent {
    pub id: String,
    pub session_id: String,
    pub kind: AgentActivityKind,
    pub summary: String,
    pub tool_call_id: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentStreamChunk {
    pub session_id: String,
    pub delta: String,
    pub reset: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolOutputChunk {
    pub session_id: String,
    pub tool_call_id: String,
    pub stream: String,
    pub chunk: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum MessageRole {
    System,
    User,
    Assistant,
    Tool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentMessage {
    pub id: String,
    pub role: MessageRole,
    pub content: String,
    pub tool_calls: Vec<ToolCall>,
    pub tool_result: Option<ToolResult>,
    pub created_at: String,
    #[serde(default)]
    pub provider_data: Option<Value>,
}

impl AgentMessage {
    pub fn text(role: MessageRole, content: impl Into<String>) -> Self {
        Self {
            id: id(),
            role,
            content: content.into(),
            tool_calls: vec![],
            tool_result: None,
            created_at: now(),
            provider_data: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ToolCategory {
    ReadFiles,
    Git,
    WriteFiles,
    Shell,
    UserInteraction,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolRiskLevel {
    Low,
    Medium,
    High,
    Critical,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Tool {
    pub name: String,
    pub description: String,
    /// Permission category checked by the runtime before execution.
    pub permission: ToolCategory,
    pub risk_level: ToolRiskLevel,
    pub timeout_ms: u64,
    #[serde(default)]
    pub parallel_safe: bool,
    pub input_schema: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub arguments: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolResult {
    pub tool_call_id: String,
    pub name: String,
    pub content: String,
    pub is_error: bool,
    pub duration_ms: u64,
    #[serde(default)]
    pub structured_content: Option<Value>,
}

/// MCP servers are configured as external tool integrations, never as model
/// providers. Environment values are represented only by key names here; the
/// corresponding values exist exclusively in the OS credential store.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum McpScope {
    User,
    Project,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum McpTransport {
    Stdio { command: String, args: Vec<String> },
    Http { url: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpServerConfig {
    pub id: String,
    pub name: String,
    pub scope: McpScope,
    #[serde(default)]
    pub project_id: Option<String>,
    pub transport: McpTransport,
    #[serde(default)]
    pub env_names: Vec<String>,
    #[serde(default)]
    pub has_auth_token: bool,
    #[serde(default)]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum McpConnectionStatus {
    Disabled,
    Untrusted,
    Disconnected,
    Connected,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerView {
    pub config: McpServerConfig,
    pub status: McpConnectionStatus,
    pub trusted: bool,
    pub available_tools: Vec<String>,
    pub permission_summary: String,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Workspace {
    pub id: String,
    pub name: String,
    pub projects: Vec<Project>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Project {
    pub id: String,
    pub workspace_id: String,
    pub name: String,
    pub path: String,
    #[serde(default)]
    pub repository_root: Option<String>,
    #[serde(default)]
    pub active_branch: Option<String>,
    #[serde(default = "now")]
    pub last_opened_at: String,
    #[serde(default)]
    pub project_instructions: String,
    #[serde(default)]
    pub preferred_model: Option<String>,
    #[serde(default)]
    pub permissions: PermissionPolicy,
    /// Which root guidance files each folder contributes. Defaults to the
    /// behavior from before the setting existed.
    #[serde(default)]
    pub guidance_precedence: GuidancePrecedence,
    #[serde(default = "default_true")]
    pub is_recent: bool,
    /// Per-project reduced-safety opt-in (D1). Off by default; the machine
    /// switch can still block it.
    #[serde(default)]
    pub reduced_safety_opt_in: bool,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProjectMemoryCategory {
    Convention,
    Architecture,
    Workflow,
    Testing,
    Decision,
    Other,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ProjectMemorySourceStatus {
    Current,
    Stale,
    Missing,
    #[default]
    Unverified,
    Unavailable,
}

/// User-reviewed, project-scoped note. The source fingerprint is kept in the
/// native database model and is intentionally omitted from the renderer view.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectMemory {
    pub id: String,
    pub project_id: String,
    pub title: String,
    pub category: ProjectMemoryCategory,
    pub content: String,
    pub source_path: Option<String>,
    pub source_fingerprint: Option<String>,
    pub source_status: ProjectMemorySourceStatus,
    pub source_checked_at: Option<String>,
    pub pinned: bool,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectMemoryView {
    pub id: String,
    pub project_id: String,
    pub title: String,
    pub category: ProjectMemoryCategory,
    pub content: String,
    pub source_path: Option<String>,
    pub source_status: ProjectMemorySourceStatus,
    pub source_checked_at: Option<String>,
    pub pinned: bool,
    pub created_at: String,
    pub updated_at: String,
}

/// Coding agent whose documented file conventions produced a context item.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContextAgent {
    Jevcode,
    Codex,
    ClaudeCode,
    Cursor,
    GeminiCli,
    Antigravity,
    Copilot,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContextItemKind {
    Instructions,
    Rule,
    Skill,
    SkillIndex,
    Command,
    Workflow,
    Settings,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum ContextItemStatus {
    Loaded,
    Importable,
    ImportedStale,
    Imported,
    Unsupported,
    Skipped,
}

/// One discovered instruction, rule, skill, or configuration file. Secret
/// findings carry line numbers only; values never leave the native process.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectContextItem {
    pub id: String,
    pub path: String,
    pub kind: ContextItemKind,
    pub agents: Vec<ContextAgent>,
    pub status: ContextItemStatus,
    pub summary: String,
    pub scope: Option<String>,
    pub size_bytes: Option<u64>,
    pub warnings: Vec<String>,
    pub secret_lines: Vec<u32>,
    pub import_blocked: Option<String>,
    pub preview: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectContextScan {
    pub project_id: String,
    pub items: Vec<ProjectContextItem>,
    pub scan_limited: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectFileEntry {
    pub name: String,
    pub path: String,
    pub kind: String,
    pub size_bytes: u64,
    pub is_symlink: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangedFile {
    pub path: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    Added,
    Modified,
    Deleted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionChange {
    pub path: String,
    pub kind: ChangeKind,
    pub additions: u64,
    pub deletions: u64,
    pub preexisting_status: Option<String>,
    pub staged: bool,
    pub unstaged: bool,
    pub conflicted: bool,
    pub can_stage: bool,
    pub reviewed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionChanges {
    pub session_id: String,
    pub files: Vec<SessionChange>,
    pub additions: u64,
    pub deletions: u64,
    pub tests_summary: Option<String>,
    pub working_tree: String,
    pub baseline_head: Option<String>,
    pub baseline_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionFileDiff {
    pub path: String,
    pub diff: String,
    pub binary: bool,
    pub conflicted: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewFileAction {
    Accept,
    Revert,
    Stage,
    Open,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewAllAction {
    AcceptAll,
    RevertAll,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LanguageCount {
    pub name: String,
    pub files: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectOverview {
    pub project_id: String,
    pub repository_root: Option<String>,
    pub active_branch: Option<String>,
    pub git_status_available: bool,
    pub is_dirty: bool,
    pub changed_files: Vec<ChangedFile>,
    pub repository_size_bytes: u64,
    pub scan_limited: bool,
    pub languages: Vec<LanguageCount>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskWorktree {
    pub session_id: String,
    pub title: String,
    pub branch: String,
    pub base_branch: String,
    pub task_status: SessionStatus,
    pub available: bool,
    pub dirty: bool,
    pub has_committed_changes: bool,
    pub changed_files: Vec<ChangedFile>,
    pub conflicts: Vec<String>,
    pub additions: u64,
    pub deletions: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskWorktreeAction {
    pub worktree: Option<TaskWorktree>,
    pub conflicts: Vec<String>,
    pub message: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskCheckState {
    Passed,
    Failed,
    Pending,
    Skipped,
    Cancelled,
    Unknown,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskPullRequestReviewState {
    Approved,
    ChangesRequested,
    ReviewRequired,
    Unknown,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskPullRequestState {
    Open,
    Closed,
    Merged,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskPullRequestCheck {
    pub name: String,
    pub state: TaskCheckState,
    pub url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskPullRequestStatus {
    pub url: String,
    pub state: TaskPullRequestState,
    pub is_draft: bool,
    pub review_state: Option<TaskPullRequestReviewState>,
    pub checks: Vec<TaskPullRequestCheck>,
    pub refreshed_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TaskWorktreeDiff {
    pub text: String,
    pub fingerprint: Option<String>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalResult {
    pub output: String,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum PermissionMode {
    #[default]
    Ask,
    WorkspaceWrite,
    FullAccess,
}

fn is_ask(mode: &PermissionMode) -> bool {
    *mode == PermissionMode::Ask
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum PermissionCategory {
    Read,
    Write,
    Command,
    Network,
    Dangerous,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionRequest {
    pub categories: Vec<PermissionCategory>,
    pub summary: String,
    pub reason: String,
    pub can_always_allow: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PermissionResolution {
    AllowOnce,
    AllowSession,
    AlwaysAllowForProject,
    Deny,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionRule {
    pub id: String,
    pub project_id: String,
    pub categories: Vec<PermissionCategory>,
    pub summary: String,
    pub created_at: String,
    #[serde(skip_serializing, default)]
    pub(crate) fingerprint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageRecord {
    pub id: String,
    pub session_id: String,
    /// Snapshot title keeps request history meaningful after a task is removed.
    #[serde(default)]
    pub session_title: String,
    #[serde(default)]
    pub project_id: String,
    pub provider_id: String,
    pub model_id: String,
    #[serde(default)]
    pub input_tokens: u64,
    /// False when the provider response omitted token usage metadata.
    #[serde(default = "default_true")]
    pub usage_available: bool,
    #[serde(default)]
    pub cached_input_tokens: Option<u64>,
    #[serde(default)]
    pub output_tokens: u64,
    /// Local estimate in USD; this is never a provider-reported account bill.
    #[serde(default, alias = "estimatedCostUsd")]
    pub cost_usd: Option<f64>,
    #[serde(default)]
    pub duration_ms: u64,
    /// Old records were written only for successful requests.
    #[serde(default = "default_true")]
    pub success: bool,
    #[serde(default)]
    pub failure_code: Option<String>,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppDiagnostics {
    pub app_version: String,
    pub operating_system: String,
    pub architecture: String,
    pub data_directory: String,
    pub logs_directory: String,
    pub project_count: usize,
    pub task_count: usize,
    pub connected_provider_count: usize,
    pub provider_attention_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ProviderAuthMethod {
    #[serde(rename = "api_key")]
    ApiKey,
    #[serde(rename = "google_oauth")]
    GoogleOAuth,
    #[serde(rename = "openai_chatgpt")]
    OpenAiChatGpt,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderAuthState {
    NotConnected,
    Connected,
    NeedsAttention,
}

/// Safe account metadata. Credential material is stored separately in the OS keychain.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAccount {
    pub provider_id: String,
    pub provider_name: String,
    pub state: ProviderAuthState,
    pub auth_method: Option<ProviderAuthMethod>,
    pub account_label: Option<String>,
    pub connected_at: Option<String>,
    pub last_validated_at: Option<String>,
    pub last_error_code: Option<String>,
    pub available_methods: Vec<ProviderAuthMethodOption>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAuthMethodOption {
    pub method: ProviderAuthMethod,
    pub label: String,
    pub available: bool,
    pub unavailable_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAccountInfo {
    pub provider_id: String,
    pub provider_name: String,
    pub auth_method: ProviderAuthMethod,
    pub account_label: String,
}

/// Non-secret profile information returned by the native OpenAI auth layer.
/// OAuth tokens and session credentials deliberately have no fields here.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OpenAiAccount {
    pub id: String,
    pub connected: bool,
    #[serde(default)]
    pub access_token_valid: bool,
    #[serde(default)]
    pub requires_reconnect: bool,
    pub display_name: Option<String>,
    pub email: Option<String>,
    pub organization: Option<String>,
    /// OAuth client identifier issued to this application by OpenAI.
    pub client_id: Option<String>,
    pub granted_scopes: Vec<String>,
    pub connected_at: String,
    pub expires_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenAiChatGptAuthStatus {
    pub available: bool,
    pub connected_accounts: Vec<OpenAiAccount>,
    pub selected_account_id: Option<String>,
    pub selected_auth_method: Option<ProviderAuthMethod>,
    pub unavailable_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenAiAuthStatus {
    pub api_key: ProviderAccount,
    pub chatgpt: OpenAiChatGptAuthStatus,
}

/// Public Google authentication mode. Vertex AI is reserved for a later provider
/// transport and is never inferred from local gcloud state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GoogleAuthType {
    GoogleOAuth,
    GeminiApiKey,
    VertexAdc,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum GoogleAccountType {
    Individual,
    Workspace,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GoogleCodeAssistAvailability {
    NotConnected,
    ConsumerAccessRetired,
    ProjectRequired,
    EligibilityUnknown,
}

/// Account classification derived only from Google's verified OIDC identity.
/// It does not claim that an account has a Code Assist license or entitlement.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GoogleCodeAssistStatus {
    pub account_type: GoogleAccountType,
    pub availability: GoogleCodeAssistAvailability,
    pub requires_cloud_project: bool,
    pub cloud_project_id: Option<String>,
    /// Google does not expose this tier through the documented OAuth identity flow.
    pub user_tier: Option<String>,
    /// Octran Code deliberately keeps this false until Google documents a supported
    /// third-party Code Assist inference API.
    pub inference_available: bool,
}

/// Safe Google account metadata. OAuth token values are intentionally absent.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GoogleAccount {
    pub id: String,
    pub email: Option<String>,
    pub display_name: Option<String>,
    pub auth_type: GoogleAuthType,
    #[serde(default)]
    pub account_type: GoogleAccountType,
    #[serde(default)]
    pub cloud_project_id: Option<String>,
    pub connected: bool,
    pub requires_reconnect: bool,
    pub expires_at: Option<String>,
    pub granted_scopes: Vec<String>,
}

/// Safe status returned to the webview. Tokens remain in the native keychain.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GoogleAuthStatus {
    pub account: Option<GoogleAccount>,
    #[serde(default)]
    pub accounts: Vec<GoogleAccount>,
    #[serde(default)]
    pub selected_account_id: Option<String>,
    pub code_assist: GoogleCodeAssistStatus,
    pub selected_auth_type: Option<GoogleAuthType>,
    pub api_key_connected: bool,
    pub oauth_available: bool,
    pub unavailable_reason: Option<String>,
}

/// Safe handle for a native Google browser flow.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GoogleAuthStart {
    pub attempt_id: String,
    pub expires_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GoogleAuthAttemptState {
    Connected,
    Denied,
    Cancelled,
    TimedOut,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GoogleAuthFailureReason {
    BrowserUnavailable,
    PermissionDenied,
    NetworkError,
    ProviderOutage,
    OauthFailure,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GoogleAuthAttemptEvent {
    pub attempt_id: String,
    pub state: GoogleAuthAttemptState,
    pub failure_reason: Option<GoogleAuthFailureReason>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GoogleLogoutResult {
    pub revocation_confirmed: bool,
}

/// Safe handle for an in-progress native sign-in attempt. OAuth values and the
/// authorization URL intentionally never cross the IPC boundary.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OpenAiAuthStart {
    pub attempt_id: String,
    pub expires_at: String,
}

/// Result of removing a local ChatGPT registration. No credential material is
/// returned; false means the local session was cleared but remote revocation
/// could not be confirmed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OpenAiLogoutResult {
    pub revocation_confirmed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OpenAiAuthAttemptState {
    CallbackReceived,
    Denied,
    Cancelled,
    TimedOut,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OpenAiAuthFailureReason {
    BrowserUnavailable,
    PermissionDenied,
    NetworkError,
    ProviderOutage,
    CallbackRejected,
    AuthorizationCodeRejected,
    AuthorizationExchangeRejected,
    IdentityVerificationFailed,
    InvalidResponse,
    LocalFailure,
    SecureStorageUnavailable,
    AccountMismatch,
    AccountAlreadyConnected,
    ConfigurationError,
    SubscriptionUnavailable,
    OauthFailure,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OpenAiAuthAttemptEvent {
    pub attempt_id: String,
    pub state: OpenAiAuthAttemptState,
    #[serde(default)]
    pub failure_reason: Option<OpenAiAuthFailureReason>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PermissionDecision {
    Allow,
    Ask,
    Deny,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionPolicy {
    #[serde(default, skip_serializing_if = "is_ask")]
    pub mode: PermissionMode,
    pub read_files: PermissionDecision,
    pub git: PermissionDecision,
    pub write_files: PermissionDecision,
    pub shell: PermissionDecision,
    #[serde(default = "deny_permission")]
    pub external_files: PermissionDecision,
    pub max_tool_rounds: u32,
}

fn deny_permission() -> PermissionDecision {
    PermissionDecision::Deny
}

impl Default for PermissionPolicy {
    fn default() -> Self {
        Self {
            mode: PermissionMode::Ask,
            read_files: PermissionDecision::Allow,
            git: PermissionDecision::Allow,
            write_files: PermissionDecision::Allow,
            shell: PermissionDecision::Allow,
            external_files: PermissionDecision::Ask,
            max_tool_rounds: 8,
        }
    }
}

impl PermissionPolicy {
    pub fn decision(&self, category: &ToolCategory) -> PermissionDecision {
        match category {
            ToolCategory::ReadFiles => self.read_files,
            ToolCategory::Git => self.git,
            ToolCategory::WriteFiles => self.write_files,
            ToolCategory::Shell => self.shell,
            ToolCategory::UserInteraction => PermissionDecision::Allow,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn update_preferences_accept_legacy_saved_values() {
        let legacy: UpdatePreferences = serde_json::from_str(
            r#"{"automaticallyCheck":false,"automaticallyDownload":true,"channel":"stable"}"#,
        )
        .unwrap();

        assert_eq!(legacy.deferred_version, None);
        assert_eq!(legacy.skipped_version, None);
        assert!(!legacy.automatically_check);
        assert!(legacy.automatically_download);
    }

    #[test]
    fn shared_typescript_fixture_roundtrips_without_field_drift() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/session.json")).unwrap();
        let session: AgentSession = serde_json::from_value(fixture.clone()).unwrap();
        assert_eq!(serde_json::to_value(session).unwrap(), fixture);
    }

    #[test]
    fn plan_mode_permits_only_built_in_read_tools() {
        for name in [
            "read_file",
            "read_files",
            "list_directory",
            "search_files",
            "search_text",
            "file_metadata",
            "find_symbol",
            "find_references",
            "inspect_project",
            "git_status",
            "git_diff",
            "git_log",
            "git_show",
            "git_branch",
            "ask_user",
        ] {
            assert!(
                TaskMode::Plan.permits(name, false),
                "{name} should run in Plan mode"
            );
        }
        for name in [
            "apply_patch",
            "create_file",
            "delete_file",
            "move_file",
            "run_command",
            "a_tool_added_later",
        ] {
            assert!(
                !TaskMode::Plan.permits(name, false),
                "{name} must be refused in Plan mode"
            );
        }
    }

    #[test]
    fn plan_mode_refuses_extension_tools_even_under_a_read_only_name() {
        assert!(!TaskMode::Plan.permits("read_file", true));
        assert!(!TaskMode::Plan.permits("mcp__docs__search", true));
    }

    #[test]
    fn agent_mode_keeps_built_in_and_extension_tools_available() {
        assert!(TaskMode::Agent.permits("apply_patch", false));
        assert!(TaskMode::Agent.permits("mcp__docs__search", true));
    }

    #[test]
    fn legacy_sessions_without_task_mode_load_as_agent() {
        let mut fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/session.json")).unwrap();
        fixture.as_object_mut().unwrap().remove("taskMode");
        let session: AgentSession = serde_json::from_value(fixture).unwrap();
        assert_eq!(session.task_mode, TaskMode::Agent);
    }

    #[test]
    fn sessions_without_harness_fields_load_as_native_and_unbound() {
        let mut fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/session.json")).unwrap();
        let object = fixture.as_object_mut().unwrap();
        for key in [
            "executionTarget",
            "harnessBinding",
            "importOrigin",
            "pendingHarnessApproval",
        ] {
            object.remove(key);
        }

        let session: AgentSession = serde_json::from_value(fixture).unwrap();

        assert_eq!(session.execution_target, ExecutionTarget::Native);
        assert_eq!(session.harness_binding, None);
        assert_eq!(session.import_origin, None);
        assert_eq!(session.pending_harness_approval, None);
    }
}
