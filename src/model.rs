use std::{collections::BTreeMap, sync::Arc};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

impl Role {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::Tool => "tool",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FunctionCall {
    pub name: String,
    #[serde(default)]
    pub arguments: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ToolCall {
    pub id: String,
    #[serde(rename = "type", default = "tool_type")]
    pub kind: String,
    pub function: FunctionCall,
}

fn tool_type() -> String {
    "function".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChatMessage {
    pub role: Role,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<MessageContent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_content: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCall>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum MessageContent {
    Text(String),
    Parts(Vec<ContentPart>),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentPart {
    Text {
        text: String,
    },
    ImageUrl {
        image_url: ImageUrl,
    },
    File {
        #[serde(skip_serializing_if = "Option::is_none")]
        file_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        file_data: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ImageUrl {
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl MessageContent {
    pub fn text(value: impl Into<String>) -> Self {
        Self::Text(value.into())
    }

    pub fn text_value(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Parts(parts) => parts
                .iter()
                .filter_map(|part| match part {
                    ContentPart::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n\n"),
        }
    }

    pub fn approximate_chars(&self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Parts(parts) => parts
                .iter()
                .map(|part| match part {
                    ContentPart::Text { text } => text.len(),
                    ContentPart::ImageUrl { image_url } => image_url.url.len(),
                    ContentPart::File {
                        file_id,
                        file_data,
                        filename,
                    } => {
                        file_id.as_deref().map_or(0, str::len)
                            + file_data.as_deref().map_or(0, str::len)
                            + filename.as_deref().map_or(0, str::len)
                    }
                })
                .sum(),
        }
    }
}

impl ChatMessage {
    pub fn system(content: impl Into<String>) -> Self {
        Self {
            role: Role::System,
            content: Some(MessageContent::text(content)),
            reasoning_content: None,
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self {
            role: Role::User,
            content: Some(MessageContent::text(content)),
            reasoning_content: None,
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    pub fn user_parts(parts: Vec<ContentPart>) -> Self {
        let content = if parts
            .iter()
            .all(|part| matches!(part, ContentPart::Text { .. }))
            && parts.len() == 1
        {
            match parts.into_iter().next() {
                Some(ContentPart::Text { text }) => MessageContent::Text(text),
                _ => unreachable!("single text part"),
            }
        } else {
            MessageContent::Parts(parts)
        };
        Self {
            role: Role::User,
            content: Some(content),
            reasoning_content: None,
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    pub fn user_content(content: MessageContent) -> Self {
        Self {
            role: Role::User,
            content: Some(content),
            reasoning_content: None,
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    pub fn assistant(content: Option<String>, reasoning_content: Option<String>) -> Self {
        Self {
            role: Role::Assistant,
            content: content.map(MessageContent::text),
            reasoning_content,
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    pub fn tool(tool_call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            role: Role::Tool,
            content: Some(MessageContent::text(content)),
            reasoning_content: None,
            tool_calls: Vec::new(),
            tool_call_id: Some(tool_call_id.into()),
        }
    }

    pub fn text_content(&self) -> Option<&str> {
        match self.content.as_ref() {
            Some(MessageContent::Text(text)) => Some(text),
            _ => None,
        }
    }

    pub fn approximate_chars(&self) -> usize {
        self.content
            .as_ref()
            .map_or(0, MessageContent::approximate_chars)
            + self.reasoning_content.as_deref().map_or(0, str::len)
            + self
                .tool_calls
                .iter()
                .map(|call| {
                    call.function.name.len() + call.function.arguments.len() + call.id.len() + 24
                })
                .sum::<usize>()
            + self.tool_call_id.as_deref().map_or(0, str::len)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct TokenUsage {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub total_tokens: u64,
    pub prompt_cache_hit_tokens: u64,
    pub prompt_cache_miss_tokens: u64,
    /// Cache writes DSH reports separately from prompt tokens.
    ///
    /// Defaulted so session files persisted before this counter existed still
    /// deserialize.
    #[serde(default)]
    pub prompt_cache_write_tokens: u64,
    /// Output tokens spent on reasoning, when the provider reports them.
    #[serde(default)]
    pub reasoning_tokens: u64,
}

impl TokenUsage {
    pub fn saturating_add(&mut self, other: &Self) {
        self.prompt_tokens = self.prompt_tokens.saturating_add(other.prompt_tokens);
        self.completion_tokens = self
            .completion_tokens
            .saturating_add(other.completion_tokens);
        self.total_tokens = self.total_tokens.saturating_add(other.total_tokens);
        self.prompt_cache_hit_tokens = self
            .prompt_cache_hit_tokens
            .saturating_add(other.prompt_cache_hit_tokens);
        self.prompt_cache_miss_tokens = self
            .prompt_cache_miss_tokens
            .saturating_add(other.prompt_cache_miss_tokens);
        self.prompt_cache_write_tokens = self
            .prompt_cache_write_tokens
            .saturating_add(other.prompt_cache_write_tokens);
        self.reasoning_tokens = self.reasoning_tokens.saturating_add(other.reasoning_tokens);
    }

    /// The usage one turn added on top of the session total it started from.
    ///
    /// Counters saturate at zero so a truncated or reordered session snapshot
    /// can never underflow a turn delta.
    pub fn saturating_sub(&self, other: &Self) -> Self {
        Self {
            prompt_tokens: self.prompt_tokens.saturating_sub(other.prompt_tokens),
            completion_tokens: self
                .completion_tokens
                .saturating_sub(other.completion_tokens),
            total_tokens: self.total_tokens.saturating_sub(other.total_tokens),
            prompt_cache_hit_tokens: self
                .prompt_cache_hit_tokens
                .saturating_sub(other.prompt_cache_hit_tokens),
            prompt_cache_miss_tokens: self
                .prompt_cache_miss_tokens
                .saturating_sub(other.prompt_cache_miss_tokens),
            prompt_cache_write_tokens: self
                .prompt_cache_write_tokens
                .saturating_sub(other.prompt_cache_write_tokens),
            reasoning_tokens: self.reasoning_tokens.saturating_sub(other.reasoning_tokens),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct SessionConfig {
    pub model: String,
    pub mode: String,
    pub permission_mode: crate::config::PermissionMode,
    pub network: bool,
    /// Sessions stored before thinking effort was configurable default to
    /// DeepSeek's own default, high.
    #[serde(default)]
    pub reasoning_effort: crate::config::ReasoningEffort,
}

impl SessionConfig {
    /// The config a new session starts with.
    pub fn new(
        model: String,
        permission_mode: crate::config::PermissionMode,
        reasoning_effort: crate::config::ReasoningEffort,
    ) -> Self {
        Self {
            model,
            mode: "agent".to_string(),
            permission_mode,
            network: true,
            reasoning_effort,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolOutcomeStatus {
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedDiff {
    pub path: String,
    pub old_text: Option<String>,
    pub new_text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedTerminal {
    pub terminal_id: String,
    pub command: String,
    pub cwd: std::path::PathBuf,
    pub output: String,
    pub exit_code: Option<u32>,
    pub signal: Option<String>,
    pub exited: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PersistedToolOutcome {
    pub status: ToolOutcomeStatus,
    pub text: String,
    pub raw_output: serde_json::Value,
    #[serde(default)]
    pub structured_content: Vec<serde_json::Value>,
    #[serde(default)]
    pub diff: Option<PersistedDiff>,
    #[serde(default)]
    pub terminal: Option<PersistedTerminal>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedCompaction {
    pub id: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PendingUserMessage {
    pub message_id: String,
    pub content: MessageContent,
    #[serde(default)]
    pub blocks: Vec<serde_json::Value>,
}

/// How a client-provided system prompt combines with the harness's own
/// instructions.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ClientPromptMode {
    /// After the built-in harness prompt, launch configuration, and AGENTS.md.
    #[default]
    Append,
    /// In place of the built-in harness prompt.
    Override,
}

/// The text of a client-provided ACP system prompt and its mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientSystemPrompt {
    pub mode: ClientPromptMode,
    pub text: String,
}

/// The most exact DSH events one record keeps. The projection is diagnostic
/// and currently write-only; an unbounded tail would grow every session file
/// and every snapshot clone for the life of the session.
pub const MAX_DSH_EVENTS: usize = 4096;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRecord {
    pub id: String,
    pub cwd: std::path::PathBuf,
    #[serde(default)]
    pub additional_directories: Vec<std::path::PathBuf>,
    #[serde(default)]
    pub title: Option<String>,
    /// Whether `title` was set with `session/set_title`. A generated title
    /// only fills a missing one, and this keeps a turn whose save fails from
    /// putting back the title it replaced. Records stored before
    /// `session/set_title` support have no flag, so their titles count as
    /// generated.
    #[serde(default)]
    pub title_set_by_client: bool,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
    pub config: SessionConfig,
    #[serde(default)]
    pub system_prompt: Option<String>,
    /// How `system_prompt` applies. Records stored before override support
    /// have no mode and append.
    #[serde(default)]
    pub system_prompt_mode: ClientPromptMode,
    #[serde(default)]
    pub messages: Vec<ChatMessage>,
    #[serde(default)]
    pub prompt_blocks: BTreeMap<String, Vec<serde_json::Value>>,
    #[serde(default)]
    pub message_ids: BTreeMap<String, String>,
    #[serde(default)]
    pub pending_steering: Vec<PendingUserMessage>,
    #[serde(default)]
    pub tool_outcomes: BTreeMap<String, PersistedToolOutcome>,
    #[serde(default)]
    pub compactions: Vec<PersistedCompaction>,
    #[serde(default)]
    pub usage: TokenUsage,
    #[serde(default)]
    pub context_used: u64,
    #[serde(default)]
    pub parent_session_id: Option<String>,
    /// Exact DSH session events observed on this connection. DSH remains the
    /// execution owner; this projection makes ACP load replay independent of
    /// backend-specific Rust message reconstruction.
    #[serde(default)]
    pub dsh_events: Vec<serde_json::Value>,
}

impl SessionRecord {
    pub fn new(
        cwd: std::path::PathBuf,
        additional_directories: Vec<std::path::PathBuf>,
        default_model: String,
        permission_mode: crate::config::PermissionMode,
        reasoning_effort: crate::config::ReasoningEffort,
        system_prompt: Option<ClientSystemPrompt>,
        parent_session_id: Option<String>,
    ) -> Self {
        let now = chrono::Utc::now();
        Self {
            id: format!("dsh-{}", Uuid::new_v4().simple()),
            cwd,
            additional_directories,
            title: None,
            title_set_by_client: false,
            created_at: now,
            updated_at: now,
            config: SessionConfig::new(default_model, permission_mode, reasoning_effort),
            system_prompt_mode: system_prompt
                .as_ref()
                .map(|prompt| prompt.mode)
                .unwrap_or_default(),
            system_prompt: system_prompt.map(|prompt| prompt.text),
            messages: Vec::new(),
            prompt_blocks: BTreeMap::new(),
            message_ids: BTreeMap::new(),
            pending_steering: Vec::new(),
            tool_outcomes: BTreeMap::new(),
            compactions: Vec::new(),
            usage: TokenUsage::default(),
            context_used: 0,
            parent_session_id,
            dsh_events: Vec::new(),
        }
    }

    pub fn client_system_prompt(&self) -> Option<ClientSystemPrompt> {
        self.system_prompt.clone().map(|text| ClientSystemPrompt {
            mode: self.system_prompt_mode,
            text,
        })
    }

    pub fn set_client_system_prompt(&mut self, prompt: ClientSystemPrompt) {
        self.system_prompt_mode = prompt.mode;
        self.system_prompt = Some(prompt.text);
    }

    /// Store a title the client chose with `session/set_title`.
    pub fn set_client_title(&mut self, title: &str) {
        self.title = Some(title.to_string());
        self.title_set_by_client = true;
    }

    pub fn install_system_prompt(&mut self, prompt: String) {
        self.messages.retain(|message| message.role != Role::System);
        self.messages.insert(0, ChatMessage::system(prompt));
    }

    pub fn touch(&mut self) {
        self.updated_at = chrono::Utc::now();
    }

    /// Keep the newest [`MAX_DSH_EVENTS`] exact events, dropping the oldest
    /// half in one pass when the record is full.
    pub fn push_dsh_event(&mut self, event: serde_json::Value) {
        if self.dsh_events.len() >= MAX_DSH_EVENTS {
            let excess = self.dsh_events.len() - MAX_DSH_EVENTS / 2;
            self.dsh_events.drain(..excess);
        }
        self.dsh_events.push(event);
    }

    /// Record a failed result for each tool call of the last assistant message
    /// that has none, when nothing but tool results follows it. That is the
    /// state a process that died while running a tool leaves behind; without
    /// the results, every later model request is rejected and replay shows the
    /// calls as still running. Returns whether anything changed.
    pub fn close_interrupted_tool_calls(&mut self) -> bool {
        let Some(assistant) = self
            .messages
            .iter()
            .rposition(|message| message.role != Role::Tool)
        else {
            return false;
        };
        let answered: Vec<String> = self.messages[assistant + 1..]
            .iter()
            .filter_map(|message| message.tool_call_id.clone())
            .collect();
        let interrupted: Vec<String> = self.messages[assistant]
            .tool_calls
            .iter()
            .map(|call| call.id.clone())
            .filter(|id| !answered.contains(id))
            .collect();
        for id in &interrupted {
            self.messages
                .push(ChatMessage::tool(id.clone(), INTERRUPTED_TOOL_CALL));
            self.tool_outcomes
                .entry(id.clone())
                .or_insert_with(|| PersistedToolOutcome {
                    status: ToolOutcomeStatus::Failed,
                    text: INTERRUPTED_TOOL_CALL.to_string(),
                    raw_output: serde_json::json!({"status": "failed"}),
                    structured_content: Vec::new(),
                    diff: None,
                    terminal: None,
                });
        }
        !interrupted.is_empty()
    }

    pub fn flush_pending_steering(&mut self) {
        let pending = std::mem::take(&mut self.pending_steering);
        for message in pending {
            let index = self.messages.len();
            self.messages
                .push(ChatMessage::user_content(message.content));
            self.prompt_blocks.insert(index.to_string(), message.blocks);
            self.message_ids
                .insert(index.to_string(), message.message_id);
        }
    }

    pub fn context_messages(&self, budget_chars: usize) -> Vec<ChatMessage> {
        let mut system = Vec::new();
        let mut rest = Vec::new();
        for message in &self.messages {
            if message.role == Role::System {
                system.push(message.clone());
            } else {
                rest.push(message.clone());
            }
        }

        let system_chars = system
            .iter()
            .map(ChatMessage::approximate_chars)
            .sum::<usize>();
        let mut remaining = budget_chars.saturating_sub(system_chars);
        let mut start = rest.len();
        while start > 0 {
            let size = rest[start - 1].approximate_chars();
            if size > remaining && !rest.is_empty() {
                break;
            }
            remaining = remaining.saturating_sub(size);
            start -= 1;
        }

        // A tool result must never be separated from the assistant message that
        // requested it. Move the boundary backwards until it is a user message.
        while start < rest.len() && rest[start].role == Role::Tool {
            start = start.saturating_sub(1);
            if start == 0 {
                break;
            }
        }
        if start < rest.len() && rest[start].role == Role::Tool {
            start = rest.len();
        }
        if start == rest.len() {
            start = rest
                .iter()
                .rposition(|message| message.role == Role::User)
                .unwrap_or(rest.len());
        }

        // The API rejects an assistant tool call that no tool message answers.
        // A record a crash left that way before a later prompt was added
        // cannot be repaired in place, so answer such calls in the request.
        let mut unanswered: Vec<String> = Vec::new();
        for mut message in rest.into_iter().skip(start) {
            // reasoning_content is a response-only DeepSeek field. Keep it in
            // the persisted transcript for replay and thought rendering, but
            // do not send it back in the next completion request.
            message.reasoning_content = None;
            if message.role == Role::Tool {
                unanswered.retain(|id| message.tool_call_id.as_ref() != Some(id));
            } else {
                answer_interrupted(&mut system, &mut unanswered);
                unanswered = message
                    .tool_calls
                    .iter()
                    .map(|call| call.id.clone())
                    .collect();
            }
            system.push(message);
        }
        answer_interrupted(&mut system, &mut unanswered);
        system
    }
}

/// The result recorded for a tool call that never finished.
pub const INTERRUPTED_TOOL_CALL: &str = "Tool call was interrupted.";

fn answer_interrupted(messages: &mut Vec<ChatMessage>, unanswered: &mut Vec<String>) {
    for id in unanswered.drain(..) {
        messages.push(ChatMessage::tool(id, INTERRUPTED_TOOL_CALL));
    }
}

#[derive(Debug, Clone)]
pub struct SessionRuntime {
    pub state: Arc<tokio::sync::Mutex<SessionState>>,
    pub lifecycle: Arc<tokio::sync::Mutex<()>>,
    pub turn_lock: Arc<tokio::sync::Mutex<()>>,
    pub closed: Arc<std::sync::atomic::AtomicBool>,
    /// The same flag as `SessionState::active_prompt`, readable without the
    /// state lock, which can be held across an MCP call.
    pub active_prompt: Arc<std::sync::atomic::AtomicBool>,
    /// The same flag as `SessionState::requires_action`, likewise.
    pub requires_action: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Debug)]
pub struct SessionState {
    pub record: SessionRecord,
    pub cancellation: tokio_util::sync::CancellationToken,
    pub active_prompt: Arc<std::sync::atomic::AtomicBool>,
    pub requires_action: Arc<std::sync::atomic::AtomicBool>,
    pub activity_notify: Arc<tokio::sync::Notify>,
    pub prompt_seq: u64,
    /// Keys of the tool calls allowed for this session
    /// (`crate::tools::session_approval_key`).
    pub session_approvals: std::collections::HashSet<String>,
    /// Cloned out before any MCP request, so the state lock is never held
    /// while waiting on an MCP server and `session/cancel` can reach the turn.
    pub mcp: Option<Arc<crate::mcp::McpSession>>,
    /// Stable directory capabilities for the session's canonical roots.
    pub workspace: Option<Arc<crate::workspace::WorkspaceRoots>>,
    /// The prompt suggestions this connection's client is offered.
    pub prompt_suggestions: crate::prompt_suggestions::Offer,
}

impl SessionRuntime {
    pub fn new(record: SessionRecord) -> Self {
        let active_prompt = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let requires_action = Arc::new(std::sync::atomic::AtomicBool::new(false));
        Self {
            state: Arc::new(tokio::sync::Mutex::new(SessionState {
                record,
                cancellation: tokio_util::sync::CancellationToken::new(),
                active_prompt: active_prompt.clone(),
                requires_action: requires_action.clone(),
                activity_notify: Arc::new(tokio::sync::Notify::new()),
                prompt_seq: 0,
                session_approvals: std::collections::HashSet::new(),
                mcp: None,
                workspace: None,
                prompt_suggestions: crate::prompt_suggestions::Offer::default(),
            })),
            lifecycle: Arc::new(tokio::sync::Mutex::new(())),
            turn_lock: Arc::new(tokio::sync::Mutex::new(())),
            closed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            active_prompt,
            requires_action,
        }
    }

    pub async fn snapshot(&self) -> SessionRecord {
        self.state.lock().await.record.clone()
    }
}

pub fn ensure_session_unique_tool_call_ids(record: &SessionRecord, calls: &mut [ToolCall]) {
    let mut seen = std::collections::HashSet::new();
    for message in &record.messages {
        for call in &message.tool_calls {
            seen.insert(call.id.clone());
        }
        if let Some(id) = &message.tool_call_id {
            seen.insert(id.clone());
        }
    }
    for call in calls {
        if call.id.is_empty() || !seen.insert(call.id.clone()) {
            call.id = format!("call_{}", Uuid::new_v4().simple());
            seen.insert(call.id.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{PermissionMode, ReasoningEffort};

    fn record() -> SessionRecord {
        SessionRecord::new(
            std::env::current_dir().unwrap(),
            Vec::new(),
            "deepseek-flash".to_string(),
            PermissionMode::Ask,
            ReasoningEffort::High,
            None,
            None,
        )
    }

    #[test]
    fn api_context_omits_response_only_reasoning_content() {
        let mut record = record();
        let mut assistant =
            ChatMessage::assistant(Some("answer".to_string()), Some("thought".to_string()));
        assistant.tool_calls.push(ToolCall {
            id: "call-1".to_string(),
            kind: "function".to_string(),
            function: FunctionCall {
                name: "read_file".to_string(),
                arguments: "{}".to_string(),
            },
        });
        record.messages.push(assistant);
        let context = record.context_messages(10_000);
        assert_eq!(context[0].reasoning_content, None);
        assert_eq!(context[0].tool_calls.len(), 1);
    }

    #[test]
    fn api_context_answers_a_tool_call_a_crash_left_before_later_prompts() {
        let mut record = record();
        let mut assistant = ChatMessage::assistant(None, None);
        assistant.tool_calls.push(ToolCall {
            id: "call-1".to_string(),
            kind: "function".to_string(),
            function: FunctionCall {
                name: "run_command".to_string(),
                arguments: "{}".to_string(),
            },
        });
        record.messages.push(ChatMessage::user("run it"));
        record.messages.push(assistant);
        record.messages.push(ChatMessage::user("are you there?"));
        let context = record.context_messages(10_000);
        let roles: Vec<&str> = context
            .iter()
            .map(|message| message.role.as_str())
            .collect();
        assert_eq!(roles, ["user", "assistant", "tool", "user"]);
        assert_eq!(context[2].tool_call_id.as_deref(), Some("call-1"));
    }

    #[test]
    fn oversized_context_still_contains_latest_user_turn() {
        let mut record = record();
        record.messages.push(ChatMessage::user("old"));
        record
            .messages
            .push(ChatMessage::assistant(Some("old answer".to_string()), None));
        record.messages.push(ChatMessage::user("latest request"));
        let context = record.context_messages(1);
        assert_eq!(
            context.last().and_then(ChatMessage::text_content),
            Some("latest request")
        );
    }

    #[test]
    fn usage_math_includes_cache_writes_and_reasoning() {
        let mut usage = TokenUsage {
            prompt_tokens: 30,
            completion_tokens: 12,
            total_tokens: 42,
            prompt_cache_hit_tokens: 12,
            prompt_cache_miss_tokens: 14,
            prompt_cache_write_tokens: 4,
            reasoning_tokens: 5,
        };
        usage.saturating_add(&TokenUsage {
            prompt_tokens: 10,
            completion_tokens: 4,
            total_tokens: 14,
            prompt_cache_hit_tokens: 2,
            prompt_cache_miss_tokens: 7,
            prompt_cache_write_tokens: 1,
            reasoning_tokens: 3,
        });
        assert_eq!(
            usage,
            TokenUsage {
                prompt_tokens: 40,
                completion_tokens: 16,
                total_tokens: 56,
                prompt_cache_hit_tokens: 14,
                prompt_cache_miss_tokens: 21,
                prompt_cache_write_tokens: 5,
                reasoning_tokens: 8,
            }
        );
        let delta = usage.saturating_sub(&TokenUsage {
            prompt_tokens: 30,
            completion_tokens: 12,
            total_tokens: 42,
            prompt_cache_hit_tokens: 12,
            prompt_cache_miss_tokens: 14,
            prompt_cache_write_tokens: 4,
            reasoning_tokens: 5,
        });
        assert_eq!(delta.prompt_tokens, 10);
        assert_eq!(delta.total_tokens, 14);
        assert_eq!(delta.prompt_cache_write_tokens, 1);
        assert_eq!(delta.reasoning_tokens, 3);
    }

    #[test]
    fn persisted_session_without_new_usage_counters_still_deserializes() {
        let stored = record();
        let mut value = serde_json::to_value(&stored).unwrap();
        let usage = value["usage"].as_object_mut().unwrap();
        // The shape written before cache writes and reasoning were tracked.
        assert!(usage.remove("prompt_cache_write_tokens").is_some());
        assert!(usage.remove("reasoning_tokens").is_some());
        usage.insert("prompt_tokens".to_string(), serde_json::json!(11));
        usage.insert("completion_tokens".to_string(), serde_json::json!(5));
        usage.insert("total_tokens".to_string(), serde_json::json!(16));
        usage.insert("prompt_cache_hit_tokens".to_string(), serde_json::json!(2));
        usage.insert("prompt_cache_miss_tokens".to_string(), serde_json::json!(9));

        let restored: SessionRecord = serde_json::from_value(value).unwrap();
        assert_eq!(restored.usage.prompt_tokens, 11);
        assert_eq!(restored.usage.completion_tokens, 5);
        assert_eq!(restored.usage.total_tokens, 16);
        assert_eq!(restored.usage.prompt_cache_hit_tokens, 2);
        assert_eq!(restored.usage.prompt_cache_miss_tokens, 9);
        assert_eq!(restored.usage.prompt_cache_write_tokens, 0);
        assert_eq!(restored.usage.reasoning_tokens, 0);
    }

    #[test]
    fn tool_call_ids_are_remapped_when_reused_across_turns() {
        let mut record = record();
        let mut previous = ChatMessage::assistant(None, None);
        previous.tool_calls.push(ToolCall {
            id: "call-existing".to_string(),
            kind: "function".to_string(),
            function: FunctionCall {
                name: "read_file".to_string(),
                arguments: "{}".to_string(),
            },
        });
        record.messages.push(previous);
        let mut calls = vec![ToolCall {
            id: "call-existing".to_string(),
            kind: "function".to_string(),
            function: FunctionCall {
                name: "read_file".to_string(),
                arguments: "{}".to_string(),
            },
        }];
        ensure_session_unique_tool_call_ids(&record, &mut calls);
        assert_ne!(calls[0].id, "call-existing");
    }
}
