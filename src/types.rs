//! Data models used by the OpenCode SDK.
//!
//! This module contains:
//! - Event and stream payload types.
//! - Configuration and session models.
//! - API-specific helper request/response structs.

use futures_util::Stream;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::{
    MessageId, PartId, PermissionId, ProjectId, ProviderId, PtyId, QuestionId,
    SessionId, WorkspaceId,
};

/// Health information
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum HealthResponse {
    /// Health check passed.
    Healthy,
    /// Health check failed.
    Unhealthy,
}

impl<'de> Deserialize<'de> for HealthResponse {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Raw {
            healthy: bool,
        }

        let raw = Raw::deserialize(deserializer)?;
        match raw.healthy {
            true => Ok(Self::Healthy),
            false => Ok(Self::Unhealthy),
        }
    }
}

/// Event stream
pub type GlobalEventStream =
    std::pin::Pin<Box<dyn Stream<Item = crate::Result<GlobalEvent>> + Send>>;

/// Single event of the event stream
#[derive(Debug, Clone, PartialEq, PartialOrd, Deserialize)]
pub struct GlobalEvent {
    #[serde(default)]
    pub directory: Option<String>,
    #[serde(rename = "payload")]
    pub event: Event,
}

/// Event payload for event stream event
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "type", content = "properties")]
pub enum Event {
    #[serde(rename = "server.connected")]
    ServerConnected(EmptyProperties),
    #[serde(rename = "server.heartbeat")]
    ServerHeartbeat(EmptyProperties),
    #[serde(rename = "global.disposed")]
    GlobalDisposed(EmptyProperties),
    #[serde(rename = "tui.prompt.append")]
    TuiPromptAppend(TuiPromptAppendProperties),
    #[serde(rename = "tui.command.execute")]
    TuiCommandExecute(TuiCommandExecuteProperties),
    #[serde(rename = "tui.toast.show")]
    TuiToastShow(TuiToastShowProperties),
    #[serde(rename = "tui.session.select")]
    TuiSessionSelect(TuiSessionSelectProperties),
    #[serde(rename = "installation.updated")]
    InstallationUpdated(InstallationUpdatedProperties),
    #[serde(rename = "installation.update-available")]
    InstallationUpdateAvailable(InstallationUpdateAvailableProperties),
    #[serde(rename = "project.updated")]
    ProjectUpdated(Project),
    #[serde(rename = "workspace.ready")]
    WorkspaceReady(WorkspaceReadyProperties),
    #[serde(rename = "workspace.failed")]
    WorkspaceFailed(WorkspaceFailedProperties),
    #[serde(rename = "server.instance.disposed")]
    ServerInstanceDisposed(ServerInstanceDisposedProperties),
    #[serde(rename = "file.edited")]
    FileEdited(FileEditedProperties),
    #[serde(rename = "worktree.ready")]
    WorktreeReady(WorktreeReadyProperties),
    #[serde(rename = "worktree.failed")]
    WorktreeFailed(WorktreeFailedProperties),
    #[serde(rename = "permission.asked")]
    PermissionAsked(PermissionRequest),
    #[serde(rename = "permission.replied")]
    PermissionReplied(PermissionRepliedProperties),
    #[serde(rename = "question.asked")]
    QuestionAsked(QuestionRequest),
    #[serde(rename = "question.replied")]
    QuestionReplied(QuestionRepliedProperties),
    #[serde(rename = "question.rejected")]
    QuestionRejected(QuestionRejectedProperties),
    #[serde(rename = "lsp.client.diagnostics")]
    LspClientDiagnostics(LspClientDiagnosticsProperties),
    #[serde(rename = "session.status")]
    SessionStatus(SessionStatusProperties),
    #[serde(rename = "session.idle")]
    SessionIdle(SessionIdleProperties),
    #[serde(rename = "todo.updated")]
    TodoUpdated(TodoUpdatedProperties),
    #[serde(rename = "pty.created")]
    PtyCreated(PtyCreatedProperties),
    #[serde(rename = "pty.updated")]
    PtyUpdated(PtyUpdatedProperties),
    #[serde(rename = "pty.exited")]
    PtyExited(PtyExitedProperties),
    #[serde(rename = "pty.deleted")]
    PtyDeleted(PtyDeletedProperties),
    #[serde(rename = "lsp.updated")]
    LspUpdated(EmptyProperties),
    #[serde(rename = "file.watcher.updated")]
    FileWatcherUpdated(FileWatcherUpdatedProperties),
    #[serde(rename = "mcp.tools.changed")]
    McpToolsChanged(McpToolsChangedProperties),
    #[serde(rename = "mcp.browser.open.failed")]
    McpBrowserOpenFailed(McpBrowserOpenFailedProperties),
    #[serde(rename = "message.updated")]
    MessageUpdated(MessageUpdatedProperties),
    #[serde(rename = "message.removed")]
    MessageRemoved(MessageRemovedProperties),
    #[serde(rename = "message.part.updated")]
    MessagePartUpdated(MessagePartUpdatedProperties),
    #[serde(rename = "message.part.delta")]
    MessagePartDelta(MessagePartDeltaProperties),
    #[serde(rename = "message.part.removed")]
    MessagePartRemoved(MessagePartRemovedProperties),
    #[serde(rename = "vcs.branch.updated")]
    VcsBranchUpdated(VcsBranchUpdatedProperties),
    #[serde(rename = "command.executed")]
    CommandExecuted(CommandExecutedProperties),
    #[serde(rename = "session.compacted")]
    SessionCompacted(SessionCompactedProperties),
    #[serde(rename = "session.created")]
    SessionCreated(SessionChangedProperties),
    #[serde(rename = "session.updated")]
    SessionUpdated(SessionChangedProperties),
    #[serde(rename = "session.deleted")]
    SessionDeleted(SessionChangedProperties),
    #[serde(rename = "session.diff")]
    SessionDiff(SessionDiffProperties),
    #[serde(rename = "session.error")]
    SessionError(SessionErrorProperties),
}

impl Event {
    fn rank(&self) -> u8 {
        match self {
            Self::ServerConnected(_) => 0,
            Self::ServerHeartbeat(_) => 1,
            Self::GlobalDisposed(_) => 2,
            Self::TuiPromptAppend(_) => 3,
            Self::TuiCommandExecute(_) => 4,
            Self::TuiToastShow(_) => 5,
            Self::TuiSessionSelect(_) => 6,
            Self::InstallationUpdated(_) => 7,
            Self::InstallationUpdateAvailable(_) => 8,
            Self::ProjectUpdated(_) => 9,
            Self::WorkspaceReady(_) => 10,
            Self::WorkspaceFailed(_) => 11,
            Self::ServerInstanceDisposed(_) => 12,
            Self::FileEdited(_) => 13,
            Self::WorktreeReady(_) => 14,
            Self::WorktreeFailed(_) => 15,
            Self::PermissionAsked(_) => 16,
            Self::PermissionReplied(_) => 17,
            Self::QuestionAsked(_) => 18,
            Self::QuestionReplied(_) => 19,
            Self::QuestionRejected(_) => 20,
            Self::LspClientDiagnostics(_) => 21,
            Self::SessionStatus(_) => 22,
            Self::SessionIdle(_) => 23,
            Self::TodoUpdated(_) => 24,
            Self::PtyCreated(_) => 25,
            Self::PtyUpdated(_) => 26,
            Self::PtyExited(_) => 27,
            Self::PtyDeleted(_) => 28,
            Self::LspUpdated(_) => 29,
            Self::FileWatcherUpdated(_) => 30,
            Self::McpToolsChanged(_) => 31,
            Self::McpBrowserOpenFailed(_) => 32,
            Self::MessageUpdated(_) => 33,
            Self::MessageRemoved(_) => 34,
            Self::MessagePartUpdated(_) => 35,
            Self::MessagePartDelta(_) => 36,
            Self::MessagePartRemoved(_) => 37,
            Self::VcsBranchUpdated(_) => 38,
            Self::CommandExecuted(_) => 39,
            Self::SessionCompacted(_) => 40,
            Self::SessionCreated(_) => 41,
            Self::SessionUpdated(_) => 42,
            Self::SessionDeleted(_) => 43,
            Self::SessionDiff(_) => 44,
            Self::SessionError(_) => 45,
        }
    }
}

impl PartialOrd for Event {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.rank().cmp(&other.rank()))
    }
}

/// Generic string-keyed JSON object map.
pub type JsonObject = BTreeMap<String, Value>;
/// String-keyed boolean map.
pub type BoolMap = BTreeMap<String, bool>;
/// String-keyed string map.
pub type StringMap = BTreeMap<String, String>;

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
pub struct EmptyProperties {}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TuiPromptAppendProperties {
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TuiCommandExecuteProperties {
    pub command: TuiCommand,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum TuiCommand {
    Builtin(TuiBuiltinCommand),
    Custom(String),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum TuiBuiltinCommand {
    #[serde(rename = "session.list")]
    SessionList,
    #[serde(rename = "session.new")]
    SessionNew,
    #[serde(rename = "session.share")]
    SessionShare,
    #[serde(rename = "session.interrupt")]
    SessionInterrupt,
    #[serde(rename = "session.compact")]
    SessionCompact,
    #[serde(rename = "session.page.up")]
    SessionPageUp,
    #[serde(rename = "session.page.down")]
    SessionPageDown,
    #[serde(rename = "session.line.up")]
    SessionLineUp,
    #[serde(rename = "session.line.down")]
    SessionLineDown,
    #[serde(rename = "session.half.page.up")]
    SessionHalfPageUp,
    #[serde(rename = "session.half.page.down")]
    SessionHalfPageDown,
    #[serde(rename = "session.first")]
    SessionFirst,
    #[serde(rename = "session.last")]
    SessionLast,
    #[serde(rename = "prompt.clear")]
    PromptClear,
    #[serde(rename = "prompt.submit")]
    PromptSubmit,
    #[serde(rename = "agent.cycle")]
    AgentCycle,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TuiToastShowProperties {
    pub title: Option<String>,
    pub message: String,
    pub variant: ToastVariant,
    pub duration: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum ToastVariant {
    #[serde(rename = "info")]
    Info,
    #[serde(rename = "success")]
    Success,
    #[serde(rename = "warning")]
    Warning,
    #[serde(rename = "error")]
    Error,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TuiSessionSelectProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct InstallationUpdatedProperties {
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct InstallationUpdateAvailableProperties {
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct WorkspaceReadyProperties {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct WorkspaceFailedProperties {
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ServerInstanceDisposedProperties {
    pub directory: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FileEditedProperties {
    pub file: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct WorktreeReadyProperties {
    pub name: String,
    pub branch: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct WorktreeFailedProperties {
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PermissionRepliedProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "requestID")]
    pub request_id: PermissionId,
    pub reply: PermissionReply,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum PermissionReply {
    #[serde(rename = "once")]
    Once,
    #[serde(rename = "always")]
    Always,
    #[serde(rename = "reject")]
    Reject,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct QuestionRepliedProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "requestID")]
    pub request_id: QuestionId,
    pub answers: Vec<QuestionAnswer>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct QuestionRejectedProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "requestID")]
    pub request_id: QuestionId,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct LspClientDiagnosticsProperties {
    #[serde(rename = "serverID")]
    pub server_id: String,
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionStatusProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    pub status: SessionStatus,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionIdleProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TodoUpdatedProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    pub todos: Vec<Todo>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PtyCreatedProperties {
    pub info: Pty,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PtyUpdatedProperties {
    pub info: Pty,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PtyExitedProperties {
    pub id: PtyId,
    #[serde(rename = "exitCode")]
    pub exit_code: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PtyDeletedProperties {
    pub id: PtyId,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FileWatcherUpdatedProperties {
    pub file: String,
    pub event: FileWatcherEvent,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum FileWatcherEvent {
    #[serde(rename = "add")]
    Add,
    #[serde(rename = "change")]
    Change,
    #[serde(rename = "unlink")]
    Unlink,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct McpToolsChangedProperties {
    pub server: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct McpBrowserOpenFailedProperties {
    #[serde(rename = "mcpName")]
    pub mcp_name: String,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessageUpdatedProperties {
    pub info: Message,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessageRemovedProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessagePartUpdatedProperties {
    pub part: Part,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessagePartDeltaProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    #[serde(rename = "partID")]
    pub part_id: PartId,
    pub field: String,
    pub delta: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessagePartRemovedProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    #[serde(rename = "partID")]
    pub part_id: PartId,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct VcsBranchUpdatedProperties {
    pub branch: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct CommandExecutedProperties {
    pub name: String,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    pub arguments: String,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionCompactedProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionChangedProperties {
    pub info: Session,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionDiffProperties {
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    pub diff: Vec<FileDiff>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionErrorProperties {
    #[serde(rename = "sessionID")]
    pub session_id: Option<SessionId>,
    pub error: Option<SessionError>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Project {
    pub id: ProjectId,
    pub worktree: String,
    pub vcs: Option<ProjectVcs>,
    pub name: Option<String>,
    pub icon: Option<ProjectIcon>,
    pub commands: Option<ProjectCommands>,
    pub time: ProjectTime,
    pub sandboxes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum ProjectVcs {
    #[serde(rename = "git")]
    Git,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProjectIcon {
    pub url: Option<String>,
    pub override_: Option<String>,
    pub color: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProjectCommands {
    pub start: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProjectTime {
    pub created: f64,
    pub updated: f64,
    pub initialized: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PermissionRequest {
    pub id: PermissionId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    pub permission: String,
    pub patterns: Vec<String>,
    pub metadata: JsonObject,
    pub always: Vec<String>,
    pub tool: Option<PermissionTool>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PermissionTool {
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    #[serde(rename = "callID")]
    pub call_id: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct QuestionRequest {
    pub id: QuestionId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    pub questions: Vec<QuestionInfo>,
    pub tool: Option<QuestionTool>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct QuestionInfo {
    pub question: String,
    pub header: String,
    pub options: Vec<QuestionOption>,
    pub multiple: Option<bool>,
    pub custom: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct QuestionOption {
    pub label: String,
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct QuestionTool {
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    #[serde(rename = "callID")]
    pub call_id: String,
}

pub type QuestionAnswer = Vec<String>;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "type")]
pub enum SessionStatus {
    #[serde(rename = "idle")]
    Idle,
    #[serde(rename = "busy")]
    Busy,
    #[serde(rename = "retry")]
    Retry {
        attempt: f64,
        message: String,
        next: f64,
    },
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Todo {
    pub content: String,
    pub status: String,
    pub priority: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Pty {
    pub id: PtyId,
    pub title: String,
    pub command: String,
    pub args: Vec<String>,
    pub cwd: String,
    pub status: PtyStatus,
    pub pid: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum PtyStatus {
    #[serde(rename = "running")]
    Running,
    #[serde(rename = "exited")]
    Exited,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FileDiff {
    pub file: String,
    pub before: String,
    pub after: String,
    pub additions: f64,
    pub deletions: f64,
    pub status: Option<FileDiffStatus>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum FileDiffStatus {
    #[serde(rename = "added")]
    Added,
    #[serde(rename = "deleted")]
    Deleted,
    #[serde(rename = "modified")]
    Modified,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "name", content = "data")]
pub enum SessionError {
    #[serde(rename = "ProviderAuthError")]
    ProviderAuth {
        #[serde(rename = "providerID")]
        provider_id: ProviderId,
        message: String,
    },
    #[serde(rename = "UnknownError")]
    Unknown { message: String },
    #[serde(rename = "MessageOutputLengthError")]
    MessageOutputLength {},
    #[serde(rename = "MessageAbortedError")]
    MessageAborted { message: String },
    #[serde(rename = "StructuredOutputError")]
    StructuredOutput { message: String, retries: f64 },
    #[serde(rename = "ContextOverflowError")]
    ContextOverflow {
        message: String,
        #[serde(rename = "responseBody")]
        response_body: Option<String>,
    },
    #[serde(rename = "APIError")]
    Api(ApiErrorData),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ApiErrorData {
    pub message: String,
    #[serde(rename = "statusCode")]
    pub status_code: Option<f64>,
    #[serde(rename = "isRetryable")]
    pub is_retryable: bool,
    #[serde(rename = "responseHeaders")]
    pub response_headers: Option<StringMap>,
    #[serde(rename = "responseBody")]
    pub response_body: Option<String>,
    pub metadata: Option<StringMap>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "name", content = "data")]
pub enum ApiErrorPayload {
    #[serde(rename = "APIError")]
    Api(ApiErrorData),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "role")]
pub enum Message {
    #[serde(rename = "user")]
    User(Box<UserMessage>),
    #[serde(rename = "assistant")]
    Assistant(Box<AssistantMessage>),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct UserMessage {
    pub id: MessageId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    pub time: MessageTime,
    pub format: Option<OutputFormat>,
    pub summary: Option<UserMessageSummary>,
    pub agent: String,
    pub model: MessageModel,
    pub system: Option<String>,
    pub tools: Option<BoolMap>,
    pub variant: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AssistantMessage {
    pub id: MessageId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    pub time: AssistantMessageTime,
    pub error: Option<SessionError>,
    #[serde(rename = "parentID")]
    pub parent_id: MessageId,
    #[serde(rename = "modelID")]
    pub model_id: String,
    #[serde(rename = "providerID")]
    pub provider_id: ProviderId,
    pub mode: String,
    pub agent: String,
    pub path: MessagePath,
    pub summary: Option<bool>,
    pub cost: f64,
    pub tokens: MessageTokens,
    pub structured: Option<Value>,
    pub variant: Option<String>,
    pub finish: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessageTime {
    pub created: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AssistantMessageTime {
    pub created: f64,
    pub completed: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessageModel {
    #[serde(rename = "providerID")]
    pub provider_id: ProviderId,
    #[serde(rename = "modelID")]
    pub model_id: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct UserMessageSummary {
    pub title: Option<String>,
    pub body: Option<String>,
    pub diffs: Vec<FileDiff>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessagePath {
    pub cwd: String,
    pub root: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessageTokens {
    pub total: Option<f64>,
    pub input: f64,
    pub output: f64,
    pub reasoning: f64,
    pub cache: MessageTokenCache,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessageTokenCache {
    pub read: f64,
    pub write: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "type")]
pub enum OutputFormat {
    #[serde(rename = "text")]
    Text,
    #[serde(rename = "json_schema")]
    JsonSchema {
        schema: JsonObject,
        #[serde(rename = "retryCount")]
        retry_count: Option<u64>,
    },
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "type")]
pub enum Part {
    #[serde(rename = "text")]
    Text(TextPart),
    #[serde(rename = "subtask")]
    Subtask(SubtaskPart),
    #[serde(rename = "reasoning")]
    Reasoning(ReasoningPart),
    #[serde(rename = "file")]
    File(FilePart),
    #[serde(rename = "tool")]
    Tool(ToolPart),
    #[serde(rename = "step-start")]
    StepStart(StepStartPart),
    #[serde(rename = "step-finish")]
    StepFinish(StepFinishPart),
    #[serde(rename = "snapshot")]
    Snapshot(SnapshotPart),
    #[serde(rename = "patch")]
    Patch(PatchPart),
    #[serde(rename = "agent")]
    Agent(AgentPart),
    #[serde(rename = "retry")]
    Retry(RetryPart),
    #[serde(rename = "compaction")]
    Compaction(CompactionPart),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TextPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub text: String,
    pub synthetic: Option<bool>,
    pub ignored: Option<bool>,
    pub time: Option<PartTimeRange>,
    pub metadata: Option<JsonObject>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SubtaskPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub prompt: String,
    pub description: String,
    pub agent: String,
    pub model: Option<MessageModel>,
    pub command: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ReasoningPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub text: String,
    pub metadata: Option<JsonObject>,
    pub time: PartTimeRange,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FilePart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub mime: String,
    pub filename: Option<String>,
    pub url: String,
    pub source: Option<FilePartSource>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ToolPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    #[serde(rename = "callID")]
    pub call_id: String,
    pub tool: String,
    pub state: ToolState,
    pub metadata: Option<JsonObject>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct StepStartPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub snapshot: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct StepFinishPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub reason: String,
    pub snapshot: Option<String>,
    pub cost: f64,
    pub tokens: MessageTokens,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SnapshotPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub snapshot: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PatchPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub hash: String,
    pub files: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AgentPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub name: String,
    pub source: Option<FilePartSourceText>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct RetryPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub attempt: f64,
    pub error: ApiErrorPayload,
    pub time: MessageTime,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct CompactionPart {
    pub id: PartId,
    #[serde(rename = "sessionID")]
    pub session_id: SessionId,
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    pub auto: bool,
    pub overflow: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PartTimeRange {
    pub start: f64,
    pub end: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "type")]
pub enum FilePartSource {
    #[serde(rename = "file")]
    File(FileSource),
    #[serde(rename = "symbol")]
    Symbol(SymbolSource),
    #[serde(rename = "resource")]
    Resource(ResourceSource),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FilePartSourceText {
    pub value: String,
    pub start: i64,
    pub end: i64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FileSource {
    pub text: FilePartSourceText,
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SymbolSource {
    pub text: FilePartSourceText,
    pub path: String,
    pub range: Range,
    pub name: String,
    pub kind: i64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ResourceSource {
    pub text: FilePartSourceText,
    #[serde(rename = "clientName")]
    pub client_name: String,
    pub uri: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Range {
    pub start: RangePosition,
    pub end: RangePosition,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct RangePosition {
    pub line: f64,
    pub character: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "status")]
pub enum ToolState {
    #[serde(rename = "pending")]
    Pending { input: JsonObject, raw: String },
    #[serde(rename = "running")]
    Running {
        input: JsonObject,
        title: Option<String>,
        metadata: Option<JsonObject>,
        time: ToolStateRunningTime,
    },
    #[serde(rename = "completed")]
    Completed {
        input: JsonObject,
        output: String,
        title: String,
        metadata: JsonObject,
        time: ToolStateCompletedTime,
        attachments: Option<Vec<FilePart>>,
    },
    #[serde(rename = "error")]
    Error {
        input: JsonObject,
        error: String,
        metadata: Option<JsonObject>,
        time: ToolStateErrorTime,
    },
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ToolStateRunningTime {
    pub start: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ToolStateCompletedTime {
    pub start: f64,
    pub end: f64,
    pub compacted: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ToolStateErrorTime {
    pub start: f64,
    pub end: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Session {
    pub id: SessionId,
    pub slug: String,
    #[serde(rename = "projectID")]
    pub project_id: ProjectId,
    #[serde(rename = "workspaceID")]
    pub workspace_id: Option<WorkspaceId>,
    pub directory: String,
    #[serde(rename = "parentID")]
    pub parent_id: Option<SessionId>,
    pub summary: Option<SessionSummary>,
    pub share: Option<SessionShare>,
    pub title: String,
    pub version: String,
    pub time: SessionTime,
    pub permission: Option<PermissionRuleset>,
    pub revert: Option<SessionRevert>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionSummary {
    pub additions: f64,
    pub deletions: f64,
    pub files: f64,
    pub diffs: Option<Vec<FileDiff>>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionShare {
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionTime {
    pub created: f64,
    pub updated: f64,
    pub compacting: Option<f64>,
    pub archived: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionRevert {
    #[serde(rename = "messageID")]
    pub message_id: MessageId,
    #[serde(rename = "partID")]
    pub part_id: Option<PartId>,
    pub snapshot: Option<String>,
    pub diff: Option<String>,
}

pub type PermissionRuleset = Vec<PermissionRule>;

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PermissionRule {
    pub permission: String,
    pub pattern: String,
    pub action: PermissionAction,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum PermissionAction {
    #[serde(rename = "allow")]
    Allow,
    #[serde(rename = "deny")]
    Deny,
    #[serde(rename = "ask")]
    Ask,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Config {
    #[serde(rename = "$schema")]
    pub schema: Option<String>,
    #[serde(rename = "logLevel")]
    pub log_level: Option<LogLevel>,
    pub server: Option<ServerConfig>,
    pub command: Option<BTreeMap<String, ConfigCommand>>,
    pub skills: Option<ConfigSkills>,
    pub watcher: Option<ConfigWatcher>,
    pub plugin: Option<Vec<String>>,
    pub snapshot: Option<bool>,
    pub share: Option<ConfigShare>,
    pub autoshare: Option<bool>,
    pub autoupdate: Option<ConfigAutoupdate>,
    pub disabled_providers: Option<Vec<String>>,
    pub enabled_providers: Option<Vec<String>>,
    pub model: Option<String>,
    pub small_model: Option<String>,
    pub default_agent: Option<String>,
    pub username: Option<String>,
    pub mode: Option<ConfigMode>,
    pub agent: Option<ConfigAgentMap>,
    pub provider: Option<BTreeMap<String, ProviderConfig>>,
    pub mcp: Option<BTreeMap<String, McpConfigEntry>>,
    pub formatter: Option<FormatterConfig>,
    pub lsp: Option<LspConfig>,
    pub instructions: Option<Vec<String>>,
    pub layout: Option<LayoutConfig>,
    pub permission: Option<PermissionConfig>,
    pub tools: Option<BTreeMap<String, bool>>,
    pub enterprise: Option<EnterpriseConfig>,
    pub compaction: Option<CompactionConfig>,
    pub experimental: Option<ExperimentalConfig>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum LogLevel {
    #[serde(rename = "DEBUG")]
    Debug,
    #[serde(rename = "INFO")]
    Info,
    #[serde(rename = "WARN")]
    Warn,
    #[serde(rename = "ERROR")]
    Error,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ServerConfig {
    pub port: Option<u64>,
    pub hostname: Option<String>,
    pub mdns: Option<bool>,
    #[serde(rename = "mdnsDomain")]
    pub mdns_domain: Option<String>,
    pub cors: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ConfigCommand {
    pub template: String,
    pub description: Option<String>,
    pub agent: Option<String>,
    pub model: Option<String>,
    pub subtask: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ConfigSkills {
    pub paths: Option<Vec<String>>,
    pub urls: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ConfigWatcher {
    pub ignore: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum ConfigShare {
    #[serde(rename = "manual")]
    Manual,
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "disabled")]
    Disabled,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum ConfigAutoupdate {
    Boolean(bool),
    Notify(ConfigAutoupdateNotify),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum ConfigAutoupdateNotify {
    #[serde(rename = "notify")]
    Notify,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ConfigMode {
    pub build: Option<AgentConfig>,
    pub plan: Option<AgentConfig>,
    #[serde(flatten)]
    pub additional: BTreeMap<String, AgentConfig>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ConfigAgentMap {
    pub plan: Option<AgentConfig>,
    pub build: Option<AgentConfig>,
    pub general: Option<AgentConfig>,
    pub explore: Option<AgentConfig>,
    pub title: Option<AgentConfig>,
    pub summary: Option<AgentConfig>,
    pub compaction: Option<AgentConfig>,
    #[serde(flatten)]
    pub additional: BTreeMap<String, AgentConfig>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AgentConfig {
    pub model: Option<String>,
    pub variant: Option<String>,
    pub temperature: Option<f64>,
    pub top_p: Option<f64>,
    pub prompt: Option<String>,
    pub tools: Option<BTreeMap<String, bool>>,
    pub disable: Option<bool>,
    pub description: Option<String>,
    pub mode: Option<AgentModeConfig>,
    pub hidden: Option<bool>,
    pub options: Option<JsonObject>,
    pub color: Option<AgentColorConfig>,
    pub steps: Option<u64>,
    #[serde(rename = "maxSteps")]
    pub max_steps: Option<u64>,
    pub permission: Option<PermissionConfig>,
    #[serde(flatten)]
    pub additional: JsonObject,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum AgentModeConfig {
    #[serde(rename = "subagent")]
    Subagent,
    #[serde(rename = "primary")]
    Primary,
    #[serde(rename = "all")]
    All,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum AgentColorConfig {
    Hex(String),
    Theme(AgentThemeColorConfig),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum AgentThemeColorConfig {
    #[serde(rename = "primary")]
    Primary,
    #[serde(rename = "secondary")]
    Secondary,
    #[serde(rename = "accent")]
    Accent,
    #[serde(rename = "success")]
    Success,
    #[serde(rename = "warning")]
    Warning,
    #[serde(rename = "error")]
    Error,
    #[serde(rename = "info")]
    Info,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum PermissionConfig {
    Rules(PermissionConfigObject),
    Action(PermissionActionConfig),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PermissionConfigObject {
    #[serde(rename = "__originalKeys")]
    pub original_keys: Option<Vec<String>>,
    pub read: Option<PermissionRuleConfig>,
    pub edit: Option<PermissionRuleConfig>,
    pub glob: Option<PermissionRuleConfig>,
    pub grep: Option<PermissionRuleConfig>,
    pub list: Option<PermissionRuleConfig>,
    pub bash: Option<PermissionRuleConfig>,
    pub task: Option<PermissionRuleConfig>,
    pub external_directory: Option<PermissionRuleConfig>,
    pub todowrite: Option<PermissionActionConfig>,
    pub todoread: Option<PermissionActionConfig>,
    pub question: Option<PermissionActionConfig>,
    pub webfetch: Option<PermissionActionConfig>,
    pub websearch: Option<PermissionActionConfig>,
    pub codesearch: Option<PermissionActionConfig>,
    pub lsp: Option<PermissionRuleConfig>,
    pub doom_loop: Option<PermissionActionConfig>,
    pub skill: Option<PermissionRuleConfig>,
    #[serde(flatten)]
    pub additional: BTreeMap<String, PermissionRuleConfig>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum PermissionActionConfig {
    #[serde(rename = "ask")]
    Ask,
    #[serde(rename = "allow")]
    Allow,
    #[serde(rename = "deny")]
    Deny,
}

pub type PermissionObjectConfig = BTreeMap<String, PermissionActionConfig>;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum PermissionRuleConfig {
    Action(PermissionActionConfig),
    Object(PermissionObjectConfig),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum LayoutConfig {
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "stretch")]
    Stretch,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderConfig {
    pub api: Option<String>,
    pub name: Option<String>,
    pub env: Option<Vec<String>>,
    pub id: Option<String>,
    pub npm: Option<String>,
    pub models: Option<BTreeMap<String, ProviderModelConfig>>,
    pub whitelist: Option<Vec<String>>,
    pub blacklist: Option<Vec<String>>,
    pub options: Option<ProviderOptionsConfig>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderModelConfig {
    pub id: Option<String>,
    pub name: Option<String>,
    pub family: Option<String>,
    pub release_date: Option<String>,
    pub attachment: Option<bool>,
    pub reasoning: Option<bool>,
    pub temperature: Option<bool>,
    pub tool_call: Option<bool>,
    pub interleaved: Option<ProviderInterleavedConfig>,
    pub cost: Option<ProviderModelCostConfig>,
    pub limit: Option<ProviderModelLimitConfig>,
    pub modalities: Option<ProviderModelModalitiesConfig>,
    pub experimental: Option<bool>,
    pub status: Option<ProviderModelStatusConfig>,
    pub options: Option<JsonObject>,
    pub headers: Option<StringMap>,
    pub provider: Option<ProviderModelProviderConfig>,
    pub variants: Option<BTreeMap<String, ProviderModelVariantConfig>>,
    #[serde(flatten)]
    pub additional: JsonObject,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum ProviderInterleavedConfig {
    Enabled(bool),
    Field(ProviderInterleavedFieldConfig),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderInterleavedFieldConfig {
    pub field: ProviderInterleavedFieldNameConfig,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum ProviderInterleavedFieldNameConfig {
    #[serde(rename = "reasoning_content")]
    ReasoningContent,
    #[serde(rename = "reasoning_details")]
    ReasoningDetails,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderModelCostConfig {
    pub input: f64,
    pub output: f64,
    pub cache_read: Option<f64>,
    pub cache_write: Option<f64>,
    pub context_over_200k: Option<ProviderModelCostContextOver200kConfig>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderModelCostContextOver200kConfig {
    pub input: f64,
    pub output: f64,
    pub cache_read: Option<f64>,
    pub cache_write: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderModelLimitConfig {
    pub context: f64,
    pub input: Option<f64>,
    pub output: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderModelModalitiesConfig {
    pub input: Vec<ProviderModelModalityConfig>,
    pub output: Vec<ProviderModelModalityConfig>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum ProviderModelModalityConfig {
    #[serde(rename = "text")]
    Text,
    #[serde(rename = "audio")]
    Audio,
    #[serde(rename = "image")]
    Image,
    #[serde(rename = "video")]
    Video,
    #[serde(rename = "pdf")]
    Pdf,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum ProviderModelStatusConfig {
    #[serde(rename = "alpha")]
    Alpha,
    #[serde(rename = "beta")]
    Beta,
    #[serde(rename = "deprecated")]
    Deprecated,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderModelProviderConfig {
    pub npm: Option<String>,
    pub api: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderModelVariantConfig {
    pub disabled: Option<bool>,
    #[serde(flatten)]
    pub additional: JsonObject,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderOptionsConfig {
    #[serde(rename = "apiKey")]
    pub api_key: Option<String>,
    #[serde(rename = "baseURL")]
    pub base_url: Option<String>,
    #[serde(rename = "enterpriseUrl")]
    pub enterprise_url: Option<String>,
    #[serde(rename = "setCacheKey")]
    pub set_cache_key: Option<bool>,
    pub timeout: Option<ProviderTimeoutConfig>,
    #[serde(rename = "chunkTimeout")]
    pub chunk_timeout: Option<u64>,
    #[serde(flatten)]
    pub additional: JsonObject,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum ProviderTimeoutConfig {
    Millis(u64),
    Disabled(bool),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum McpConfigEntry {
    Local(McpLocalConfig),
    Remote(McpRemoteConfig),
    EnabledOnly(McpEnabledOnlyConfig),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct McpEnabledOnlyConfig {
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct McpLocalConfig {
    #[serde(rename = "type")]
    pub config_type: McpLocalTypeConfig,
    pub command: Vec<String>,
    pub environment: Option<StringMap>,
    pub enabled: Option<bool>,
    pub timeout: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum McpLocalTypeConfig {
    #[serde(rename = "local")]
    Local,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct McpRemoteConfig {
    #[serde(rename = "type")]
    pub config_type: McpRemoteTypeConfig,
    pub url: String,
    pub enabled: Option<bool>,
    pub headers: Option<StringMap>,
    pub oauth: Option<McpRemoteOauthConfig>,
    pub timeout: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum McpRemoteTypeConfig {
    #[serde(rename = "remote")]
    Remote,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum McpRemoteOauthConfig {
    Config(McpOAuthConfig),
    Disabled(bool),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct McpOAuthConfig {
    #[serde(rename = "clientId")]
    pub client_id: Option<String>,
    #[serde(rename = "clientSecret")]
    pub client_secret: Option<String>,
    pub scope: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum FormatterConfig {
    Disabled(bool),
    Rules(BTreeMap<String, FormatterRuleConfig>),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FormatterRuleConfig {
    pub disabled: Option<bool>,
    pub command: Option<Vec<String>>,
    pub environment: Option<StringMap>,
    pub extensions: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum LspConfig {
    Disabled(bool),
    Servers(BTreeMap<String, LspServerConfig>),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum LspServerConfig {
    Disabled(LspDisabledServerConfig),
    Enabled(LspEnabledServerConfig),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct LspDisabledServerConfig {
    pub disabled: bool,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct LspEnabledServerConfig {
    pub command: Vec<String>,
    pub extensions: Option<Vec<String>>,
    pub disabled: Option<bool>,
    pub env: Option<StringMap>,
    pub initialization: Option<JsonObject>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct EnterpriseConfig {
    pub url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct CompactionConfig {
    pub auto: Option<bool>,
    pub prune: Option<bool>,
    pub reserved: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ExperimentalConfig {
    pub disable_paste_summary: Option<bool>,
    pub batch_tool: Option<bool>,
    #[serde(rename = "openTelemetry")]
    pub open_telemetry: Option<bool>,
    pub primary_tools: Option<Vec<String>>,
    pub continue_loop_on_deny: Option<bool>,
    pub mcp_timeout: Option<u64>,
}

/// Optional request context carried as query parameters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct RequestContext<'a> {
    /// Optional project directory to scope API calls.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub directory: Option<&'a str>,
    /// Optional workspace ID to scope API calls.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace: Option<&'a WorkspaceId>,
}

/// Event stream scoped to the current request context.
pub type EventStream =
    std::pin::Pin<Box<dyn Stream<Item = crate::Result<Event>> + Send>>;

/// Tool IDs returned by `/experimental/tool/ids`.
pub type ToolIds = Vec<String>;

/// Tool list returned by `/experimental/tool`.
pub type ToolList = Vec<ToolListItem>;

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ToolListItem {
    /// Tool identifier.
    pub id: String,
    /// Human readable tool description.
    pub description: String,
    /// Tool JSON schema-like parameter descriptor.
    pub parameters: Value,
}

/// Workspace metadata returned by experimental workspace endpoints.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Workspace {
    pub id: WorkspaceId,
    #[serde(rename = "type")]
    pub workspace_type: String,
    pub branch: Option<String>,
    pub name: Option<String>,
    pub directory: Option<String>,
    pub extra: Option<Value>,
    #[serde(rename = "projectID")]
    pub project_id: String,
    #[serde(flatten)]
    pub additional: JsonObject,
}

/// Worktree descriptor returned by experimental worktree endpoints.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Worktree {
    pub name: String,
    pub branch: String,
    pub directory: String,
}

/// Request payload for creating a worktree.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorktreeCreateInput {
    pub name: Option<String>,
    #[serde(rename = "startCommand")]
    pub start_command: Option<String>,
}

/// Request payload for removing a worktree.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorktreeRemoveInput {
    pub directory: String,
}

/// Request payload for resetting a worktree.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorktreeResetInput {
    pub directory: String,
}

/// Minimal global session view used by experimental session listing.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct GlobalSession {
    pub id: SessionId,
    #[serde(flatten)]
    pub additional: JsonObject,
}

/// Resource map keyed by resource identifier.
pub type McpResources = BTreeMap<String, McpResource>;

/// MCP resource descriptor.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct McpResource {
    pub name: String,
    pub uri: String,
    pub description: Option<String>,
    #[serde(rename = "mimeType")]
    pub mime_type: Option<String>,
    pub client: String,
}

/// Message envelope with all associated parts.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MessageWithParts {
    pub info: Message,
    pub parts: Vec<Part>,
}

/// Assistant message envelope with all associated parts.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AssistantMessageWithParts {
    pub info: AssistantMessage,
    pub parts: Vec<Part>,
}

/// Map of session IDs to current status.
pub type SessionStatusMap = BTreeMap<String, SessionStatus>;

/// Provider/model pair used in request payloads.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuthModel {
    #[serde(rename = "providerID")]
    pub provider_id: String,
    #[serde(rename = "modelID")]
    pub model_id: String,
}

/// Authentication payload accepted by `auth.set`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Auth {
    #[serde(rename = "oauth")]
    OAuth(OAuthAuth),
    #[serde(rename = "api")]
    Api(ApiAuth),
    #[serde(rename = "wellknown")]
    WellKnown(WellKnownAuth),
}

/// OAuth credential payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OAuthAuth {
    pub refresh: String,
    pub access: String,
    pub expires: f64,
    #[serde(rename = "accountId")]
    pub account_id: Option<String>,
    #[serde(rename = "enterpriseUrl")]
    pub enterprise_url: Option<String>,
}

/// API key credential payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApiAuth {
    pub key: String,
}

/// Well-known key+token credential payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WellKnownAuth {
    pub key: String,
    pub token: String,
}

/// Result for provider OAuth authorization startup.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderAuthAuthorization {
    pub url: String,
    pub method: ProviderAuthAuthorizationMethod,
    pub instructions: String,
}

/// Provider authorization method.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum ProviderAuthAuthorizationMethod {
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "code")]
    Code,
}

/// Lightweight `find.text` result payload.
pub type FindTextResults = Vec<Value>;

/// Symbol search result.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Symbol {
    pub name: String,
    pub kind: f64,
    pub location: SymbolLocation,
}

/// Source location for a symbol.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SymbolLocation {
    pub uri: String,
    pub range: Range,
}

/// File tree entry returned by `/file`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FileNode {
    pub name: String,
    pub path: String,
    pub absolute: String,
    #[serde(rename = "type")]
    pub node_type: FileNodeType,
    pub ignored: bool,
}

/// File tree node type.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum FileNodeType {
    #[serde(rename = "file")]
    File,
    #[serde(rename = "directory")]
    Directory,
}

/// File content payload from `/file/content`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FileContent {
    #[serde(rename = "type")]
    pub content_type: FileContentType,
    pub content: String,
    pub diff: Option<String>,
    pub patch: Option<Value>,
    pub encoding: Option<FileContentEncoding>,
    #[serde(rename = "mimeType")]
    pub mime_type: Option<String>,
}

/// File content mode.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum FileContentType {
    #[serde(rename = "text")]
    Text,
    #[serde(rename = "binary")]
    Binary,
}

/// Optional encoding for binary file content.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum FileContentEncoding {
    #[serde(rename = "base64")]
    Base64,
}

/// Git-like file status information.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FileStatus {
    pub path: String,
    pub added: i64,
    pub removed: i64,
    pub status: FileStatusKind,
}

/// File status variant.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum FileStatusKind {
    #[serde(rename = "added")]
    Added,
    #[serde(rename = "deleted")]
    Deleted,
    #[serde(rename = "modified")]
    Modified,
}

/// MCP status map keyed by MCP server name.
pub type McpStatusMap = BTreeMap<String, McpStatus>;

/// MCP connection status union.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "status")]
pub enum McpStatus {
    #[serde(rename = "connected")]
    Connected,
    #[serde(rename = "disabled")]
    Disabled,
    #[serde(rename = "failed")]
    Failed { error: String },
    #[serde(rename = "needs_auth")]
    NeedsAuth,
    #[serde(rename = "needs_client_registration")]
    NeedsClientRegistration { error: String },
}

/// Response for starting MCP OAuth flow.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct McpAuthStartResponse {
    #[serde(rename = "authorizationUrl")]
    pub authorization_url: String,
}

/// Response for removing MCP OAuth credentials.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct McpAuthRemoveResponse {
    pub success: bool,
}

/// Next TUI control instruction.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TuiControlNextResponse {
    pub path: String,
    pub body: Value,
}

/// OpenCode path information.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PathInfo {
    pub home: String,
    pub state: String,
    pub config: String,
    pub worktree: String,
    pub directory: String,
}

/// VCS information for current project context.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct VcsInfo {
    pub branch: String,
}

/// Command descriptor returned by `/command`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct CommandInfo {
    pub name: String,
    pub description: Option<String>,
    pub agent: Option<String>,
    pub model: Option<String>,
    pub source: Option<CommandSource>,
    pub template: String,
    pub subtask: Option<bool>,
    #[serde(default)]
    pub hints: Vec<String>,
}

/// Source of a registered command.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum CommandSource {
    #[serde(rename = "command")]
    Command,
    #[serde(rename = "mcp")]
    Mcp,
    #[serde(rename = "skill")]
    Skill,
}

/// Agent descriptor returned by `/agent`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Agent {
    pub name: String,
    pub description: Option<String>,
    pub mode: Option<String>,
    pub native: Option<bool>,
    pub hidden: Option<bool>,
    #[serde(flatten)]
    pub additional: JsonObject,
}

/// Skill descriptor returned by `/skill`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Skill {
    pub name: String,
    pub description: String,
    pub location: String,
    pub content: String,
}

/// LSP server status.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct LspStatus {
    pub id: String,
    pub name: String,
    pub root: String,
    pub status: LspConnectionStatus,
}

/// LSP connection state.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum LspConnectionStatus {
    #[serde(rename = "connected")]
    Connected,
    #[serde(rename = "error")]
    Error,
}

/// Formatter status for one formatter rule.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FormatterStatus {
    pub name: String,
    pub extensions: Vec<String>,
    pub enabled: bool,
}

/// Provider descriptor returned by provider APIs.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Provider {
    pub id: String,
    pub name: String,
    pub source: Option<ProviderSource>,
    #[serde(default)]
    pub env: Vec<String>,
    #[serde(default)]
    pub options: JsonObject,
    #[serde(default)]
    pub models: BTreeMap<String, Value>,
    #[serde(flatten)]
    pub additional: JsonObject,
}

/// Origin of provider configuration.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum ProviderSource {
    #[serde(rename = "env")]
    Env,
    #[serde(rename = "config")]
    Config,
    #[serde(rename = "custom")]
    Custom,
    #[serde(rename = "api")]
    Api,
}

/// Response from `/config/providers`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ConfigProvidersResponse {
    pub providers: Vec<Provider>,
    #[serde(rename = "default")]
    pub default_provider: StringMap,
}

/// Response from `/provider`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderListResponse {
    pub all: Vec<Provider>,
    #[serde(rename = "default")]
    pub default_provider: StringMap,
    pub connected: Vec<String>,
}

/// Map from provider ID to available auth methods.
pub type ProviderAuthResponse = BTreeMap<String, Vec<ProviderAuthMethod>>;

/// One authentication method for a provider.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProviderAuthMethod {
    #[serde(rename = "type")]
    pub auth_type: ProviderAuthType,
    pub label: String,
}

/// Authentication method kind.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum ProviderAuthType {
    #[serde(rename = "oauth")]
    Oauth,
    #[serde(rename = "api")]
    Api,
}
