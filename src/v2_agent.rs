use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use agent_client_protocol::{
    Agent, Client, ConnectTo, Error, JsonRpcMessage, UntypedMessage,
    v2::ConnectionTo as V2ConnectionTo,
    v2::schema::{
        self as v2, AgentCapabilities, AgentMessage, AgentThought, AuthMethod, AuthMethodAgent,
        AvailableCommand, CompactionStatus, CompactionUpdate, ContentBlock, ContentChunk, Diff,
        DiffChange, DiffFileType, DisableProviderRequest, DisableProviderResponse, IdleStateUpdate,
        Implementation, InitializeRequest, InitializeResponse, ListProvidersRequest,
        ListProvidersResponse, LlmProtocol, LoginAuthRequest, LoginAuthResponse, LogoutAuthRequest,
        LogoutAuthResponse, Notice, NoticeSeverity, PermissionOption, PermissionOptionKind,
        PlanEntry, PlanEntryPriority, PlanEntryStatus, PlanUpdate, PlanUpdateContent,
        PromptRequest, PromptResponse, ProviderCurrentConfig, ProviderId, ProviderInfo,
        ProvidersCapabilities, ReplayFrom, RequestPermissionOutcome, RequestPermissionRequest,
        RequiresActionStateUpdate, RunningStateUpdate, SessionUpdate, SetProviderRequest,
        SetProviderResponse, StateUpdate, StopReason, Terminal, TerminalExitStatus, TerminalOutput,
        TerminalOutputChunk, TerminalUpdate, TextContent, ToolCallContent, ToolCallContentChunk,
        ToolCallStatus, ToolCallUpdate, UpdateSessionNotification,
    },
};
use base64::Engine as _;
use serde_json::{Value, json};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use crate::{
    agent::{
        Harness, dsh_writable_roots, record_dsh_usage, reject_duplicate_config_ids,
        steering_params, typed_json,
    },
    auth_status,
    config::ReasoningEffort,
    deepseek::{Completion, StreamEvent},
    model::{
        ChatMessage, ClientPromptMode, ClientSystemPrompt, ContentPart, ImageUrl, MessageContent,
        PendingUserMessage, PersistedCompaction, PersistedDiff, Role, SessionConfig, SessionRecord,
        SessionRuntime, TokenUsage, ToolOutcomeStatus, ensure_session_unique_tool_call_ids,
    },
    session::{SessionPresence, session_title},
    session_set_title, session_status,
    tools::{
        ToolAccess, ToolResult, built_in_definitions, git_patch, persisted_diff,
        persisted_tool_outcome, result_status, structured_content,
    },
};

const PAGE_SIZE: usize = 100;
const MAX_MODEL_TOOLS: usize = 128;
const CONTEXT_WINDOW: u64 = 1_000_000;
const STEERING_METHOD: &str = "_session/steering";

#[derive(Clone)]
struct V2Harness {
    base: Harness,
    capabilities: Arc<RwLock<v2::ClientCapabilities>>,
    initialized: Arc<AtomicBool>,
}

pub(crate) fn component(harness: Harness) -> impl ConnectTo<Client> + 'static {
    let harness = V2Harness {
        base: harness,
        capabilities: Arc::new(RwLock::new(v2::ClientCapabilities::default())),
        initialized: Arc::new(AtomicBool::new(false)),
    };
    Agent
        .v2()
        .name("dsh-acp-v2")
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: LoginAuthRequest,
                            responder: agent_client_protocol::v2::Responder<LoginAuthResponse>,
                            connection: V2ConnectionTo<Client>| {
                    harness.clone().login(request, responder, connection).await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: LogoutAuthRequest,
                            responder: agent_client_protocol::v2::Responder<LogoutAuthResponse>,
                            connection: V2ConnectionTo<Client>| {
                    harness.clone().logout(request, responder, connection).await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: ListProvidersRequest,
                            responder: agent_client_protocol::v2::Responder<
                    ListProvidersResponse,
                >,
                            _connection: V2ConnectionTo<Client>| {
                    harness.clone().list_providers(request, responder).await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: SetProviderRequest,
                            responder: agent_client_protocol::v2::Responder<SetProviderResponse>,
                            connection: V2ConnectionTo<Client>| {
                    harness
                        .clone()
                        .set_provider(request, responder, connection)
                        .await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: DisableProviderRequest,
                            responder: agent_client_protocol::v2::Responder<
                    DisableProviderResponse,
                >,
                            connection: V2ConnectionTo<Client>| {
                    harness
                        .clone()
                        .disable_provider(request, responder, connection)
                        .await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: v2::NewSessionRequest,
                            responder: agent_client_protocol::v2::Responder<
                    v2::NewSessionResponse,
                >,
                            connection: V2ConnectionTo<Client>| {
                    harness
                        .clone()
                        .new_session(request, responder, connection)
                        .await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: v2::ListSessionsRequest,
                            responder: agent_client_protocol::v2::Responder<
                    v2::ListSessionsResponse,
                >,
                            _connection: V2ConnectionTo<Client>| {
                    harness.clone().list_sessions(request, responder).await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: v2::ResumeSessionRequest,
                            responder: agent_client_protocol::v2::Responder<
                    v2::ResumeSessionResponse,
                >,
                            connection: V2ConnectionTo<Client>| {
                    harness
                        .clone()
                        .resume_session(request, responder, connection)
                        .await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: v2::ForkSessionRequest,
                            responder: agent_client_protocol::v2::Responder<
                    v2::ForkSessionResponse,
                >,
                            connection: V2ConnectionTo<Client>| {
                    harness
                        .clone()
                        .fork_session(request, responder, connection)
                        .await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: v2::DeleteSessionRequest,
                            responder: agent_client_protocol::v2::Responder<
                    v2::DeleteSessionResponse,
                >,
                            _connection: V2ConnectionTo<Client>| {
                    harness.clone().delete_session(request, responder).await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: v2::CloseSessionRequest,
                            responder: agent_client_protocol::v2::Responder<
                    v2::CloseSessionResponse,
                >,
                            _connection: V2ConnectionTo<Client>| {
                    harness.clone().close_session(request, responder).await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: v2::SessionOptionsRequest,
                            responder: agent_client_protocol::v2::Responder<
                    v2::SessionOptionsResponse,
                >,
                            _connection: V2ConnectionTo<Client>| {
                    harness.clone().session_options(request, responder).await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: v2::SetSessionConfigOptionRequest,
                            responder: agent_client_protocol::v2::Responder<
                    v2::SetSessionConfigOptionResponse,
                >,
                            connection: V2ConnectionTo<Client>| {
                    harness
                        .clone()
                        .set_config(request, responder, connection)
                        .await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: PromptRequest,
                            responder: agent_client_protocol::v2::Responder<PromptResponse>,
                            connection: V2ConnectionTo<Client>| {
                    harness.clone().prompt(request, responder, connection).await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let harness = harness.clone();
                async move |request: UntypedMessage,
                            responder: agent_client_protocol::v2::Responder<Value>,
                            connection: V2ConnectionTo<Client>| {
                    match request.method.as_str() {
                        // Handled as JSON so that `initialize` can pick the protocol
                        // version and malformed draft-method requests get our errors.
                        "initialize" => {
                            match InitializeRequest::parse_message(&request.method, &request.params)
                            {
                                Ok(initialize) => {
                                    harness.clone().initialize(initialize, responder).await
                                }
                                Err(error) => responder.respond_with_error(error),
                            }
                        }
                        STEERING_METHOD => {
                            harness
                                .clone()
                                .steering(request.params, responder, connection)
                                .await
                        }
                        session_status::METHOD => {
                            harness
                                .clone()
                                .session_status(request.params, responder)
                                .await
                        }
                        session_set_title::METHOD => {
                            harness
                                .clone()
                                .session_set_title(request.params, responder, connection)
                                .await
                        }
                        auth_status::METHOD => respond_json(
                            responder,
                            auth_status::auth_status_message!(
                                agent_client_protocol::v2::schema,
                                AuthStatusResponse,
                                harness.base.auth_status().await
                            ),
                        ),
                        _ => responder.respond_with_error(Error::method_not_found()),
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            {
                let harness = harness.clone();
                async move |notification: v2::CancelSessionNotification,
                            _connection: V2ConnectionTo<Client>| {
                    harness.clone().cancel(notification).await;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
}

impl V2Harness {
    async fn initialize(
        self,
        request: InitializeRequest,
        responder: agent_client_protocol::v2::Responder<Value>,
    ) -> agent_client_protocol::Result<()> {
        *self.capabilities.write().await = request.capabilities.clone();
        self.initialized.store(true, Ordering::Release);
        let mut prompt_capabilities = v2::PromptCapabilities::new()
            .embedded_context(v2::PromptEmbeddedContextCapabilities::new())
            .skill(v2::PromptSkillCapabilities::new());
        if self
            .base
            .config
            .models
            .iter()
            .any(|model| crate::config::Config::model_supports_images(model))
        {
            prompt_capabilities = prompt_capabilities.image(v2::PromptImageCapabilities::new());
        }
        let session_capabilities = v2::SessionCapabilities::new()
            .additional_directories(v2::SessionAdditionalDirectoriesCapabilities::new())
            .prompt(prompt_capabilities)
            .mcp(
                v2::McpCapabilities::new()
                    .stdio(v2::McpStdioCapabilities::new())
                    .http(v2::McpHttpCapabilities::new()),
            )
            .delete(v2::SessionDeleteCapabilities::new())
            .fork(v2::SessionForkCapabilities::new())
            .status(v2::SessionStatusCapabilities::new())
            .options(v2::SessionOptionsCapabilities::new())
            .title(v2::SessionTitleCapabilities::new())
            .system_prompt(
                v2::SessionSystemPromptCapabilities::new().mode(
                    v2::SessionSystemPromptModeCapabilities::new()
                        .override_(v2::SessionSystemPromptOverrideCapabilities::new()),
                ),
            );
        let capabilities = AgentCapabilities::new()
            .session(session_capabilities)
            .auth(v2::AgentAuthCapabilities::new().status(v2::AuthStatusCapabilities::new()))
            .providers(ProvidersCapabilities::new());
        let response = InitializeResponse::new(
            request.protocol_version,
            Implementation::new("dsh-acp", env!("CARGO_PKG_VERSION")).title("DeepSeek Harness"),
        )
        .capabilities(capabilities)
        .auth_methods(vec![AuthMethod::Agent(
            AuthMethodAgent::new("deepseek-api-key", "DeepSeek API key").description(
                "Uses DEEPSEEK_API_KEY, --api-key-file, or an Authorization provider header.",
            ),
        )])
        .meta(Some(serde_json::Map::from_iter([(
            "steering".to_string(),
            json!({"supported": true, "idleBehaviors": ["promptRequired"]}),
        )])));
        respond_json(responder, response)
    }

    async fn login(
        self,
        request: LoginAuthRequest,
        responder: agent_client_protocol::v2::Responder<LoginAuthResponse>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        if request.method_id.to_string() != "deepseek-api-key" {
            return responder
                .respond_with_error(Error::invalid_params().data("unknown authentication method"));
        }
        let has_credential = self
            .base
            .provider
            .read()
            .await
            .credential(&self.base.config)
            .is_some();
        if has_credential {
            let before = self.base.auth_status().await;
            self.base.provider.write().await.enabled = true;
            responder.respond(LoginAuthResponse::new())?;
            self.announce_auth_status(&before, &connection).await
        } else {
            responder.respond_with_error(Error::auth_required().data(
                "Configure DEEPSEEK_API_KEY, --api-key-file, or a provider Authorization header first",
            ))
        }
    }

    async fn logout(
        self,
        _request: LogoutAuthRequest,
        responder: agent_client_protocol::v2::Responder<LogoutAuthResponse>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        let before = self.base.auth_status().await;
        self.base.provider.write().await.enabled = false;
        responder.respond(LogoutAuthResponse::new())?;
        self.announce_auth_status(&before, &connection).await
    }

    /// Sends `auth/status_update` when the auth state differs from `before`,
    /// the state before the request that just changed it.
    async fn announce_auth_status(
        &self,
        before: &auth_status::AuthStatus,
        connection: &V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        let status = self.base.auth_status().await;
        if status == *before {
            return Ok(());
        }
        connection.send_notification(auth_status::auth_status_message!(
            agent_client_protocol::v2::schema,
            AuthStatusUpdateNotification,
            status
        ))
    }

    async fn list_providers(
        self,
        _request: ListProvidersRequest,
        responder: agent_client_protocol::v2::Responder<ListProvidersResponse>,
    ) -> agent_client_protocol::Result<()> {
        let routing = self.base.provider.read().await;
        let current = routing
            .enabled
            .then(|| ProviderCurrentConfig::new(LlmProtocol::OpenAi, routing.base_url.clone()));
        responder.respond(ListProvidersResponse::new(vec![ProviderInfo::new(
            ProviderId::new("deepseek"),
            vec![LlmProtocol::OpenAi],
            false,
            current,
        )]))
    }

    async fn set_provider(
        self,
        request: SetProviderRequest,
        responder: agent_client_protocol::v2::Responder<SetProviderResponse>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        if request.provider_id.to_string() != "deepseek" {
            return responder.respond_with_error(
                Error::invalid_params().data("only the deepseek provider is supported"),
            );
        }
        if !matches!(&request.api_type, LlmProtocol::OpenAi) {
            return responder.respond_with_error(
                Error::invalid_params().data("DeepSeek requires the openai protocol"),
            );
        }
        if reqwest::Url::parse(&request.base_url).is_err() {
            return responder
                .respond_with_error(Error::invalid_params().data("invalid provider base URL"));
        }
        if let Err(error) = self
            .base
            .dsh
            .get()
            .await?
            .request(
                "dsh/provider/set",
                json!({
                    "baseUrl": request.base_url.clone(),
                    "headers": serde_json::to_value(&request.headers).map_err(Error::into_internal_error)?,
                }),
            )
            .await
        {
            return responder.respond_with_error(error);
        }
        let before = self.base.auth_status().await;
        *self.base.provider.write().await = crate::agent::ProviderRouting {
            enabled: true,
            base_url: request.base_url,
            headers: request.headers.into_iter().collect(),
        };
        responder.respond(SetProviderResponse::new())?;
        self.announce_auth_status(&before, &connection).await
    }

    async fn disable_provider(
        self,
        request: DisableProviderRequest,
        responder: agent_client_protocol::v2::Responder<DisableProviderResponse>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        if request.provider_id.to_string() != "deepseek" {
            return responder.respond_with_error(
                Error::invalid_params().data("only the deepseek provider is supported"),
            );
        }
        let before = self.base.auth_status().await;
        // The runtime child keeps its launch credential: removing it there
        // would make a later `authenticate` unable to restore it, and every
        // prompt path checks this connection's flag before opening a turn.
        self.base.provider.write().await.enabled = false;
        responder.respond(DisableProviderResponse::new())?;
        self.announce_auth_status(&before, &connection).await
    }

    async fn new_session(
        self,
        request: v2::NewSessionRequest,
        responder: agent_client_protocol::v2::Responder<v2::NewSessionResponse>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        if !self.initialized.load(Ordering::Acquire) {
            return responder.respond_with_error(Error::invalid_request().data("initialize first"));
        }
        let system_prompt = match v2_client_system_prompt(request.system_prompt.as_ref()) {
            Ok(prompt) => prompt,
            Err(error) => return responder.respond_with_error(error),
        };
        if let Err(error) = validate_initial_config(&request.config_options) {
            return responder.respond_with_error(error);
        }
        let runtime = match self
            .base
            .store
            .create(
                request.cwd.into_inner(),
                absolute_paths(request.additional_directories),
                system_prompt,
                None,
            )
            .await
        {
            Ok(runtime) => runtime,
            Err(error) => return responder.respond_with_error(error),
        };
        if let Err(error) = self
            .base
            .open_dsh_session(
                &runtime.snapshot().await,
                false,
                &runtime.snapshot().await.additional_directories,
            )
            .await
        {
            let id = runtime.snapshot().await.id;
            let _ = self.base.close_dsh_session(&id).await;
            let _ = self.base.store.delete(&id).await;
            return responder.respond_with_error(error);
        }
        if let Err(error) = self
            .attach_mcp(&runtime, &request.mcp_servers, &connection)
            .await
        {
            let id = runtime.snapshot().await.id;
            let _ = self.base.close_dsh_session(&id).await;
            let _ = self.base.store.delete(&id).await;
            return responder.respond_with_error(error);
        }
        if !request.config_options.is_empty() {
            self.apply_initial_config(&runtime, &request.config_options)
                .await;
            if let Err(error) = self.base.store.save(&runtime).await {
                let id = runtime.snapshot().await.id;
                let _ = self.base.close_dsh_session(&id).await;
                let _ = self.base.store.delete(&id).await;
                return responder.respond_with_error(error);
            }
        }
        if let Err(error) = self.base.sync_dsh_config(&runtime.snapshot().await).await {
            let id = runtime.snapshot().await.id;
            let _ = self.base.close_dsh_session(&id).await;
            let _ = self.base.store.delete(&id).await;
            return responder.respond_with_error(error);
        }
        let record = runtime.snapshot().await;
        responder.respond(
            v2::NewSessionResponse::new(record.id.clone())
                .config_options(self.config_options(&record.config))
                .available_commands(self.dsh_commands(&record.id).await),
        )?;
        send_update(
            &connection,
            &v2_session_id(&record.id),
            SessionUpdate::StateUpdate(StateUpdate::Idle(IdleStateUpdate::new())),
        )
    }

    async fn list_sessions(
        self,
        request: v2::ListSessionsRequest,
        responder: agent_client_protocol::v2::Responder<v2::ListSessionsResponse>,
    ) -> agent_client_protocol::Result<()> {
        let offset = match request.cursor.as_ref() {
            Some(cursor) => match cursor.as_ref().parse::<usize>() {
                Ok(offset) => offset,
                Err(_) => {
                    return responder.respond_with_error(
                        Error::invalid_params().data("invalid pagination cursor"),
                    );
                }
            },
            None => 0,
        };
        let local_records = self.base.store.list(None).await.unwrap_or_default();
        let local_titles = local_records
            .iter()
            .filter_map(|record| record.title.clone().map(|title| (record.id.clone(), title)))
            .collect::<std::collections::HashMap<_, _>>();
        let local_directories = local_records
            .into_iter()
            .map(|record| (record.id, record.additional_directories))
            .collect::<std::collections::HashMap<_, _>>();
        let runtime = match self.base.dsh.get().await {
            Ok(runtime) => runtime,
            Err(error) => return responder.respond_with_error(error),
        };
        let listed = match runtime
            .request(
                "dsh/session/list",
                json!({
                    "cwd": request.cwd.as_ref().map(|cwd| cwd.0.to_string_lossy().to_string())
                }),
            )
            .await
        {
            Ok(listed) => listed,
            Err(error) => return responder.respond_with_error(error),
        };
        let records = listed
            .get("sessions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let total = records.len();
        let sessions = records
            .into_iter()
            .skip(offset)
            .take(PAGE_SIZE)
            .filter_map(|record| {
                let id = record.get("sessionId")?.as_str()?.to_string();
                let cwd = record.get("cwd")?.as_str()?.to_string();
                let title = record
                    .get("title")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
                    .or_else(|| local_titles.get(&id).cloned());
                let mut info = v2::SessionInfo::new(id.clone(), cwd);
                if let Some(directories) = local_directories.get(&id) {
                    info = info.additional_directories(
                        directories
                            .iter()
                            .map(|directory| v2::AbsolutePath::new(directory.clone())),
                    );
                }
                if let Some(title) = title {
                    info = info.title(title);
                }
                if let Some(updated) = record.get("updatedAt").and_then(Value::as_str) {
                    info = info.updated_at(updated.to_string());
                }
                Some(info)
            })
            .collect::<Vec<_>>();
        let next = offset.saturating_add(sessions.len());
        responder.respond(
            v2::ListSessionsResponse::new(sessions)
                .next_cursor((next < total).then(|| v2::SessionListCursor::new(next.to_string()))),
        )
    }

    async fn resume_session(
        self,
        request: v2::ResumeSessionRequest,
        responder: agent_client_protocol::v2::Responder<v2::ResumeSessionResponse>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        if matches!(request.replay_from.as_ref(), Some(ReplayFrom::Other(_))) {
            return responder
                .respond_with_error(Error::invalid_params().data("unsupported replay cursor"));
        }
        let system_prompt = match v2_client_system_prompt(request.system_prompt.as_ref()) {
            Ok(prompt) => prompt,
            Err(error) => return responder.respond_with_error(error),
        };
        if let Err(error) = validate_initial_config(&request.config_options) {
            return responder.respond_with_error(error);
        }
        let runtime = match self.base.store.get(&request.session_id.to_string()).await {
            Ok(runtime) => runtime,
            Err(error) => return responder.respond_with_error(error),
        };
        let requested_cwd = match crate::workspace::canonical_directory(&request.cwd.0) {
            Ok(cwd) => cwd,
            Err(error) => return responder.respond_with_error(error),
        };
        let additional_directories = absolute_paths(request.additional_directories.clone());
        if let Err(error) = crate::session::validate_roots(&request.cwd.0, &additional_directories)
        {
            return responder.respond_with_error(error);
        }
        let _lifecycle = runtime.lifecycle.lock().await;
        if runtime
            .state
            .lock()
            .await
            .active_prompt
            .load(Ordering::Acquire)
        {
            return responder.respond_with_error(
                Error::invalid_request().data("cannot resume a session with active work"),
            );
        }
        let instructions = {
            let state = runtime.state.lock().await;
            if state.record.cwd != requested_cwd {
                return responder.respond_with_error(Error::invalid_params().data(format!(
                    "session cwd mismatch: stored {}, requested {}",
                    state.record.cwd.display(),
                    requested_cwd.display()
                )));
            }
            match self.base.store.session_instructions(
                &state.record,
                additional_directories,
                system_prompt,
            ) {
                Ok(instructions) => instructions,
                Err(error) => return responder.respond_with_error(error),
            }
        };
        if let Err(error) = self
            .base
            .open_dsh_session(
                &runtime.snapshot().await,
                true,
                instructions.additional_directories(),
            )
            .await
        {
            return responder.respond_with_error(error);
        }
        // A resume whose MCP servers fail to connect leaves the session as it
        // was. Installing touches only the instructions, so a turn that is
        // still running keeps the messages it adds meanwhile.
        if let Err(error) = self
            .attach_mcp(&runtime, &request.mcp_servers, &connection)
            .await
        {
            let _ = self
                .base
                .close_dsh_session(&runtime.snapshot().await.id)
                .await;
            return responder.respond_with_error(error);
        }
        instructions.install(&mut runtime.state.lock().await.record);
        if let Err(error) = self.base.store.refresh_workspace(&runtime).await {
            let _ = self
                .base
                .close_dsh_session(&runtime.snapshot().await.id)
                .await;
            return responder.respond_with_error(error);
        }
        self.apply_initial_config(&runtime, &request.config_options)
            .await;
        if let Err(error) = self.base.sync_dsh_config(&runtime.snapshot().await).await {
            let _ = self
                .base
                .close_dsh_session(&runtime.snapshot().await.id)
                .await;
            return responder.respond_with_error(error);
        }
        if let Err(error) = self.base.store.save(&runtime).await {
            let _ = self
                .base
                .close_dsh_session(&runtime.snapshot().await.id)
                .await;
            return responder.respond_with_error(error);
        }
        let record = runtime.snapshot().await;
        if request.replay_from.is_some() {
            if let Err(error) = replay_history(&connection, &record) {
                return responder.respond_with_error(error);
            }
            // Ends the replay, also for an empty history. The state snapshot
            // below is current state, not history, so it follows the marker.
            send_update(
                &connection,
                &v2_session_id(&record.id),
                SessionUpdate::ReplayComplete(v2::ReplayComplete::new()),
            )?;
        }
        {
            let state = runtime.state.lock().await;
            send_update(
                &connection,
                &v2_session_id(&record.id),
                SessionUpdate::StateUpdate(foreground_state(
                    &state.active_prompt,
                    &state.requires_action,
                )),
            )?;
        }
        responder.respond(
            v2::ResumeSessionResponse::new()
                .config_options(self.config_options(&record.config))
                .available_commands(self.dsh_commands(&record.id).await),
        )
    }

    async fn fork_session(
        self,
        request: v2::ForkSessionRequest,
        responder: agent_client_protocol::v2::Responder<v2::ForkSessionResponse>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        if let Err(error) = validate_initial_config(&request.config_options) {
            return responder.respond_with_error(error);
        }
        let source_runtime = match self.base.store.get(&request.session_id.to_string()).await {
            Ok(runtime) => runtime,
            Err(error) => return responder.respond_with_error(error),
        };
        let requested_cwd = match crate::workspace::canonical_directory(&request.cwd.0) {
            Ok(cwd) => cwd,
            Err(error) => return responder.respond_with_error(error),
        };
        if source_runtime
            .state
            .lock()
            .await
            .active_prompt
            .load(Ordering::Acquire)
        {
            return responder.respond_with_error(
                Error::invalid_request().data("cannot fork a session with active work"),
            );
        }
        let source = source_runtime.snapshot().await;
        if source.cwd != requested_cwd {
            return responder.respond_with_error(Error::invalid_params().data(format!(
                "session cwd mismatch: stored {}, requested {}",
                source.cwd.display(),
                requested_cwd.display()
            )));
        }
        let system_prompt = match v2_client_system_prompt(request.system_prompt.as_ref()) {
            Ok(prompt) => prompt.or_else(|| source.client_system_prompt()),
            Err(error) => return responder.respond_with_error(error),
        };
        let runtime = match self
            .base
            .store
            .create(
                requested_cwd,
                absolute_paths(request.additional_directories),
                system_prompt,
                Some(source.id.clone()),
            )
            .await
        {
            Ok(runtime) => runtime,
            Err(error) => return responder.respond_with_error(error),
        };
        let runtime_id = runtime.snapshot().await.id;
        let child_roots = match dsh_writable_roots(&runtime.snapshot().await.additional_directories)
        {
            Ok(roots) => roots,
            Err(error) => {
                let _ = self.base.store.delete(&runtime_id).await;
                return responder.respond_with_error(error);
            }
        };
        let fork = match self.base.dsh.get().await {
            Ok(dsh) => {
                dsh.request(
                    "dsh/session/fork",
                    json!({
                        "sourceSessionId": source.id,
                        "childSessionId": runtime_id.clone(),
                        "cwd": source.cwd,
                        "provider": "deepseek-official",
                        "model": source.config.model,
                        "reasoningEffort": dsh_effort(source.config.reasoning_effort),
                        "permissionMode": source.config.permission_mode.as_str(),
                        "additionalWritableRoots": child_roots,
                    }),
                )
                .await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = fork {
            let _ = self.base.close_dsh_session(&runtime_id).await;
            let _ = self.base.store.delete(&runtime_id).await;
            return responder.respond_with_error(error);
        }
        let refresh = {
            let mut state = runtime.state.lock().await;
            let mut candidate = state.record.clone();
            candidate.messages = source.messages.clone();
            candidate.prompt_blocks = source.prompt_blocks.clone();
            candidate.message_ids = source.message_ids.clone();
            candidate.pending_steering = source.pending_steering.clone();
            candidate.tool_outcomes = source.tool_outcomes.clone();
            candidate.compactions = source.compactions.clone();
            candidate.config = source.config;
            candidate.title = source.title;
            candidate.title_set_by_client = source.title_set_by_client;
            candidate.usage = source.usage;
            candidate.context_used = source.context_used;
            let refresh = self.base.store.rebuild_system_prompt(&mut candidate);
            if refresh.is_ok() {
                state.record = candidate;
            }
            refresh
        };
        if let Err(error) = refresh {
            let _ = self.base.close_dsh_session(&runtime_id).await;
            let _ = self.base.store.delete(&runtime_id).await;
            return responder.respond_with_error(error);
        }
        if let Err(error) = self
            .attach_mcp(&runtime, &request.mcp_servers, &connection)
            .await
        {
            let _ = self.base.close_dsh_session(&runtime_id).await;
            let _ = self.base.store.delete(&runtime_id).await;
            return responder.respond_with_error(error);
        }
        self.apply_initial_config(&runtime, &request.config_options)
            .await;
        if let Err(error) = self.base.sync_dsh_config(&runtime.snapshot().await).await {
            let _ = self.base.close_dsh_session(&runtime_id).await;
            let _ = self.base.store.delete(&runtime_id).await;
            return responder.respond_with_error(error);
        }
        if let Err(error) = self.base.store.save(&runtime).await {
            let _ = self.base.close_dsh_session(&runtime_id).await;
            let _ = self.base.store.delete(&runtime_id).await;
            return responder.respond_with_error(error);
        }
        let record = runtime.snapshot().await;
        responder.respond(
            v2::ForkSessionResponse::new(record.id.clone())
                .config_options(self.config_options(&record.config))
                .available_commands(self.dsh_commands(&record.id).await),
        )?;
        send_update(
            &connection,
            &v2_session_id(&record.id),
            SessionUpdate::StateUpdate(StateUpdate::Idle(IdleStateUpdate::new())),
        )
    }

    async fn delete_session(
        self,
        request: v2::DeleteSessionRequest,
        responder: agent_client_protocol::v2::Responder<v2::DeleteSessionResponse>,
    ) -> agent_client_protocol::Result<()> {
        if let Err(error) = self
            .base
            .dsh
            .get()
            .await?
            .request(
                "dsh/session/delete",
                json!({"sessionId": request.session_id.to_string()}),
            )
            .await
        {
            return responder.respond_with_error(error);
        }
        match self
            .base
            .store
            .delete(&request.session_id.to_string())
            .await
        {
            Ok(()) => responder.respond(v2::DeleteSessionResponse::new()),
            Err(error) => responder.respond_with_error(error),
        }
    }

    async fn close_session(
        self,
        request: v2::CloseSessionRequest,
        responder: agent_client_protocol::v2::Responder<v2::CloseSessionResponse>,
    ) -> agent_client_protocol::Result<()> {
        let runtime = match self.base.store.get(&request.session_id.to_string()).await {
            Ok(runtime) => runtime,
            Err(error) => return responder.respond_with_error(error),
        };
        {
            let _lifecycle = runtime.lifecycle.lock().await;
            runtime.closed.store(true, Ordering::Release);
        }
        let (active, notify, cancellation) = {
            let state = runtime.state.lock().await;
            (
                state.active_prompt.clone(),
                state.activity_notify.clone(),
                state.cancellation.clone(),
            )
        };
        cancellation.cancel();
        loop {
            let notified = notify.notified();
            if !active.load(Ordering::Acquire) {
                break;
            }
            notified.await;
        }
        if let Err(error) = self
            .base
            .close_dsh_session(&request.session_id.to_string())
            .await
        {
            tracing::warn!(?error, "failed to close DSH session");
        }
        match self.base.store.close(&request.session_id.to_string()).await {
            Ok(()) => responder.respond(v2::CloseSessionResponse::new()),
            Err(error) => responder.respond_with_error(error),
        }
    }

    async fn session_status(
        self,
        params: Value,
        responder: agent_client_protocol::v2::Responder<Value>,
    ) -> agent_client_protocol::Result<()> {
        if !self.initialized.load(Ordering::Acquire) {
            return responder.respond_with_error(Error::invalid_request().data("initialize first"));
        }
        let session_id = match session_status::requested_session_id(&params) {
            Ok(session_id) => session_id,
            Err(error) => return responder.respond_with_error(error),
        };
        match self.base.store.presence(session_id).await {
            Ok(SessionPresence::Active(runtime)) => {
                // Without the state lock, which can be held across an MCP
                // call while every other request on the connection waits.
                let state = foreground_state(&runtime.active_prompt, &runtime.requires_action);
                respond_json(
                    responder,
                    v2::SessionStatusResponse::new(v2::SessionStatus::Open).state(state),
                )
            }
            Ok(SessionPresence::Inactive) => respond_json(
                responder,
                v2::SessionStatusResponse::new(v2::SessionStatus::Saved),
            ),
            Ok(SessionPresence::Unknown) => {
                responder.respond_with_error(session_status::unknown_session(session_id))
            }
            Err(error) => responder.respond_with_error(error),
        }
    }

    async fn session_set_title(
        self,
        params: Value,
        responder: agent_client_protocol::v2::Responder<Value>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        if !self.initialized.load(Ordering::Acquire) {
            return responder.respond_with_error(Error::invalid_request().data("initialize first"));
        }
        let stored = match self.base.store_session_title(&params).await {
            Ok(stored) => stored,
            Err(error) => return responder.respond_with_error(error),
        };
        if let Err(error) = self
            .base
            .dsh
            .get()
            .await?
            .request(
                "dsh/session/set_title",
                json!({"sessionId": stored.session_id.clone(), "title": stored.title.clone()}),
            )
            .await
        {
            return responder.respond_with_error(error);
        }
        if stored.loaded {
            // The result carries the title, so a client does not depend on
            // this and a failed send does not fail the request.
            let _ = send_update(
                &connection,
                &v2_session_id(&stored.session_id),
                SessionUpdate::SessionInfoUpdate(
                    v2::SessionInfoUpdate::new().title(stored.title.clone()),
                ),
            );
        }
        respond_json(responder, v2::SetSessionTitleResponse::new(stored.title))
    }

    /// `session/options`: the config options a session would start with.
    /// It creates, loads, and changes nothing, and connects to no MCP server.
    async fn session_options(
        self,
        request: v2::SessionOptionsRequest,
        responder: agent_client_protocol::v2::Responder<v2::SessionOptionsResponse>,
    ) -> agent_client_protocol::Result<()> {
        if !self.initialized.load(Ordering::Acquire) {
            return responder.respond_with_error(Error::invalid_request().data("initialize first"));
        }
        let session_id = request.session_id.as_ref().map(ToString::to_string);
        let additional_directories = absolute_paths(request.additional_directories);
        match self
            .base
            .store
            .config_preview(
                &request.cwd.0,
                &additional_directories,
                session_id.as_deref(),
            )
            .await
        {
            Ok(config) => responder.respond(
                v2::SessionOptionsResponse::new()
                    .config_options(self.config_options(&config))
                    .available_commands(
                        self.session_commands(&request.cwd.0, &additional_directories)
                            .await,
                    ),
            ),
            Err(error) => responder.respond_with_error(error),
        }
    }

    /// The command list of a session with these workspace roots: the harness
    /// commands, and the skills found for it when the client takes `skill`
    /// entries.
    async fn dsh_commands(&self, session_id: &str) -> Vec<AvailableCommand> {
        let runtime = match self.base.dsh.get().await {
            Ok(runtime) => runtime,
            Err(_) => return harness_commands(),
        };
        let response = runtime
            .request("dsh/session/commands", json!({"sessionId": session_id}))
            .await;
        let Ok(response) = response else {
            return harness_commands();
        };
        response
            .get("commands")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|command| {
                Some(AvailableCommand::Command(v2::Command::new(
                    command.get("name")?.as_str()?,
                    command.get("description")?.as_str()?,
                )))
            })
            .collect()
    }

    async fn session_commands(
        &self,
        cwd: &Path,
        additional_directories: &[PathBuf],
    ) -> Vec<AvailableCommand> {
        let mut commands = harness_commands();
        let takes_skills = self
            .capabilities
            .read()
            .await
            .session
            .as_ref()
            .and_then(|session| session.commands.as_ref())
            .is_some_and(|commands| commands.skill.is_some());
        if takes_skills {
            commands.extend(
                self.skills(cwd, additional_directories)
                    .await
                    .into_iter()
                    .map(|skill| {
                        AvailableCommand::Skill(
                            v2::Skill::new(skill.name, skill.description)
                                .path(v2::AbsolutePath::new(skill.path)),
                        )
                    }),
            );
        }
        commands
    }

    /// The skills of a session with these workspace roots, read from disk on
    /// a blocking thread.
    async fn skills(
        &self,
        cwd: &Path,
        additional_directories: &[PathBuf],
    ) -> Vec<crate::skills::Skill> {
        let roots = self.base.store.skill_roots(cwd, additional_directories);
        tokio::task::spawn_blocking(move || {
            let reserved = HARNESS_COMMANDS
                .iter()
                .map(|(name, _)| *name)
                .collect::<Vec<_>>();
            roots.discover(&reserved)
        })
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(?error, "skill discovery failed");
            Vec::new()
        })
    }

    /// Splits a prompt into the skill it invokes, if any, and its other
    /// blocks. A prompt may carry one `skill` block, as its first block, and
    /// the skill must be one the session's command list could name.
    async fn invoked_skill<'a>(
        &self,
        runtime: &SessionRuntime,
        blocks: &'a [ContentBlock],
    ) -> Result<(Option<crate::skills::Skill>, &'a [ContentBlock]), Error> {
        if blocks
            .iter()
            .skip(1)
            .any(|block| matches!(block, ContentBlock::Skill(_)))
        {
            return Err(Error::invalid_params()
                .data("a prompt may carry one skill block, as its first block"));
        }
        let Some(ContentBlock::Skill(reference)) = blocks.first() else {
            return Ok((None, blocks));
        };
        let (cwd, additional_directories) = {
            let state = runtime.state.lock().await;
            (
                state.record.cwd.clone(),
                state.record.additional_directories.clone(),
            )
        };
        let skill = self
            .skills(&cwd, &additional_directories)
            .await
            .into_iter()
            .find(|skill| skill.name == reference.name)
            .ok_or_else(|| {
                Error::invalid_params().data(format!("unknown skill {}", reference.name))
            })?;
        Ok((Some(skill), &blocks[1..]))
    }

    /// Applies a setup request's initial config options in order, without
    /// notifications. An unknown option, a mismatched value type, or a value
    /// that is not allowed is ignored, as the protocol requires.
    async fn apply_initial_config(
        &self,
        runtime: &SessionRuntime,
        options: &[v2::InitialSessionConfigOption],
    ) {
        if options.is_empty() {
            return;
        }
        let mut state = runtime.state.lock().await;
        let before = state.record.config.clone();
        for option in options {
            let _ = apply_config(
                &mut state.record,
                option.config_id.to_string().as_str(),
                &option.value,
                &self.base.config.models,
            );
        }
        if state.record.config != before {
            state.record.touch();
        }
    }

    async fn set_config(
        self,
        request: v2::SetSessionConfigOptionRequest,
        responder: agent_client_protocol::v2::Responder<v2::SetSessionConfigOptionResponse>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        let runtime = match self.base.store.get(&request.session_id.to_string()).await {
            Ok(runtime) => runtime,
            Err(error) => return responder.respond_with_error(error),
        };
        let mode_before = {
            let mut state = runtime.state.lock().await;
            let mode_before = state.record.config.mode.clone();
            if let Err(error) = apply_config(
                &mut state.record,
                request.config_id.to_string().as_str(),
                &request.value,
                &self.base.config.models,
            ) {
                return responder.respond_with_error(error);
            }
            state.record.touch();
            mode_before
        };
        let record = runtime.snapshot().await;
        if let Err(error) = self
            .base
            .dsh
            .get()
            .await?
            .request(
                "dsh/session/set_config",
                json!({
                    "sessionId": record.id,
                    "provider": "deepseek-official",
                    "model": record.config.model,
                    "reasoningEffort": dsh_effort(record.config.reasoning_effort),
                    "permissionMode": record.config.permission_mode.as_str(),
                }),
            )
            .await
        {
            return responder.respond_with_error(error);
        }
        if record.config.mode != mode_before
            && let Err(error) = self
                .base
                .dsh
                .get()
                .await?
                .request(
                    "dsh/session/set_mode",
                    json!({"sessionId": record.id, "modeId": record.config.mode}),
                )
                .await
        {
            return responder.respond_with_error(error);
        }
        if let Err(error) = self.base.store.save(&runtime).await {
            return responder.respond_with_error(error);
        }
        let options = self.config_options(&record.config);
        send_update(
            &connection,
            &v2_session_id(&record.id),
            SessionUpdate::ConfigOptionUpdate(v2::ConfigOptionUpdate::new(options.clone())),
        )?;
        responder.respond(v2::SetSessionConfigOptionResponse::new(options))
    }

    async fn prompt(
        self,
        request: PromptRequest,
        responder: agent_client_protocol::v2::Responder<PromptResponse>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        let runtime = match self.base.store.get(&request.session_id.to_string()).await {
            Ok(runtime) => runtime,
            Err(error) => return responder.respond_with_error(error),
        };
        let _lifecycle = runtime.lifecycle.lock().await;
        if runtime.closed.load(Ordering::Acquire) {
            return responder.respond_with_error(Error::request_cancelled());
        }
        let (skill, blocks) = match self.invoked_skill(&runtime, &request.prompt).await {
            Ok(invoked) => invoked,
            Err(error) => return responder.respond_with_error(error),
        };
        // A skill needs no input, so its block alone is a prompt.
        let prompt = match content_blocks_to_prompt(blocks) {
            Ok(prompt)
                if skill.is_some() || !prompt.text.trim().is_empty() || prompt.has_images =>
            {
                prompt
            }
            Ok(_) => {
                return responder
                    .respond_with_error(Error::invalid_params().data("prompt is empty"));
            }
            Err(error) => return responder.respond_with_error(error),
        };
        let skill_title = skill_title(skill.as_ref(), &prompt);
        let prompt = prompt.with_skill(skill.as_ref());
        let prompt_blocks = serde_json::to_value(message_content_to_v2_blocks(&prompt.content))
            .map_err(Error::into_internal_error)?;
        let model = runtime.snapshot().await.config.model;
        if prompt.has_images
            && !prompt.text.trim().starts_with('/')
            && !crate::config::Config::model_supports_images(&model)
        {
            return responder.respond_with_error(Error::invalid_params().data(format!(
                "model {model} does not support image prompts; select deepseek-flash"
            )));
        }
        let cancellation = CancellationToken::new();
        let turn = runtime.turn_lock.lock().await;
        let (message_id, message_index, previous_title, starts_work, prompt_seq) = {
            let mut state = runtime.state.lock().await;
            let starts_work = !state.active_prompt.load(Ordering::Acquire);
            if starts_work {
                state.active_prompt.store(true, Ordering::Release);
                state.cancellation = cancellation.clone();
            }
            state.prompt_seq = state.prompt_seq.saturating_add(1);
            let prompt_seq = state.prompt_seq;
            let message_id = message_id_for(
                &state.record.id,
                state.record.messages.len() + state.record.pending_steering.len(),
            );
            let message_index = starts_work.then_some(state.record.messages.len());
            let previous_title = state.record.title.clone();
            let blocks = if let Ok(blocks) = serde_json::to_value(&request.prompt)
                && let Some(blocks) = blocks.as_array()
            {
                blocks.clone()
            } else {
                Vec::new()
            };
            if let Some(message_index) = message_index {
                state
                    .record
                    .messages
                    .push(ChatMessage::user_content(prompt.content.clone()));
                state
                    .record
                    .prompt_blocks
                    .insert(message_index.to_string(), blocks);
                state
                    .record
                    .message_ids
                    .insert(message_index.to_string(), message_id.clone());
            } else {
                state.record.pending_steering.push(PendingUserMessage {
                    message_id: message_id.clone(),
                    content: prompt.content.clone(),
                    blocks,
                });
            }
            state.record.touch();
            if state.record.title.is_none() {
                state.record.title = match skill_title {
                    Some(title) if message_index.is_some() => Some(title),
                    _ => session_title(&state.record),
                };
            }
            (
                message_id,
                message_index,
                previous_title,
                starts_work,
                prompt_seq,
            )
        };
        if !starts_work
            && let Err(error) = self
                .steer_dsh(&request.session_id, prompt_blocks.clone())
                .await
        {
            let mut state = runtime.state.lock().await;
            state.record.pending_steering.pop();
            state.prompt_seq = state.prompt_seq.saturating_sub(1);
            return responder.respond_with_error(error);
        }
        if let Err(error) = self.base.store.save(&runtime).await {
            let mut state = runtime.state.lock().await;
            if let Some(message_index) = message_index {
                if state.record.messages.len() > message_index {
                    state.record.messages.remove(message_index);
                }
                state
                    .record
                    .prompt_blocks
                    .remove(&message_index.to_string());
                state.record.message_ids.remove(&message_index.to_string());
            } else {
                state.record.pending_steering.pop();
            }
            // A title set with `session/set_title` meanwhile stays.
            if !state.record.title_set_by_client {
                state.record.title = previous_title;
            }
            state.prompt_seq = state.prompt_seq.saturating_sub(1);
            if starts_work {
                state.active_prompt.store(false, Ordering::Release);
                state.activity_notify.notify_waiters();
            }
            return responder.respond_with_error(error);
        }
        connection.send_notification(UpdateSessionNotification::new(
            request.session_id.clone(),
            SessionUpdate::UserMessage(
                v2::UserMessage::new(message_id.clone()).content(request.prompt.clone()),
            ),
        ))?;
        responder.respond(PromptResponse::new(message_id))?;
        drop(turn);
        drop(_lifecycle);

        if !starts_work {
            return Ok(());
        }

        let prompt_connection = connection.clone();
        let capabilities = self.capabilities.read().await.clone();
        let work_runtime = runtime.clone();
        let work_session_id = request.session_id.clone();
        let spawn_result = connection.spawn(async move {
            self.run_prompt_work(
                work_runtime,
                work_session_id,
                prompt.text,
                prompt_blocks,
                prompt_seq,
                capabilities,
                prompt_connection,
                cancellation,
            )
            .await;
            Ok(())
        });
        if let Err(error) = spawn_result {
            let state = runtime.state.lock().await;
            state.active_prompt.store(false, Ordering::Release);
            state.activity_notify.notify_waiters();
            let _ = send_update(
                &connection,
                &request.session_id,
                SessionUpdate::StateUpdate(StateUpdate::Idle(IdleStateUpdate::new().stop_reason(
                    Some(StopReason::Error(
                        v2::ErrorStopReason::new().error(Some(v2_error_from(error))),
                    )),
                ))),
            );
        }
        Ok(())
    }

    /// Hands an already accepted prompt to the running DSH turn. ACP v2
    /// accepts a prompt or a steering message while a turn is running, and
    /// DSH owns the turn's message inbox, so the message is only on the
    /// client's screen until this reaches the runtime.
    async fn steer_dsh(
        &self,
        session_id: &v2::SessionId,
        content_blocks: Value,
    ) -> Result<(), Error> {
        self.base
            .dsh
            .get()
            .await?
            .request(
                "dsh/session/steer",
                json!({
                    "sessionId": session_id.to_string(),
                    "contentBlocks": content_blocks,
                }),
            )
            .await?;
        Ok(())
    }

    async fn steering(
        self,
        params: Value,
        responder: agent_client_protocol::v2::Responder<Value>,
        connection: V2ConnectionTo<Client>,
    ) -> agent_client_protocol::Result<()> {
        let (session_id, prompt, idle_behavior) = match steering_params::<ContentBlock>(&params) {
            Ok(params) => params,
            Err(error) => return responder.respond_with_error(error),
        };
        let session_id = v2::SessionId::new(session_id.to_string());
        let runtime = match self.base.store.get(&session_id.to_string()).await {
            Ok(runtime) => runtime,
            Err(error) => return responder.respond_with_error(error),
        };
        let _lifecycle = runtime.lifecycle.lock().await;
        if runtime.closed.load(Ordering::Acquire) {
            return responder
                .respond_with_error(Error::invalid_request().data("session is closing"));
        }
        let turn = runtime.turn_lock.lock().await;
        let is_active = runtime
            .state
            .lock()
            .await
            .active_prompt
            .load(Ordering::Acquire);
        if !is_active && idle_behavior == Some("promptRequired") {
            return responder.respond(json!({
                "outcome": "promptRequired",
                "reason": "noRunningTurn"
            }));
        }
        // A steering prompt invokes a skill as `session/prompt` does.
        let (skill, own_blocks) = match self.invoked_skill(&runtime, &prompt).await {
            Ok(invoked) => invoked,
            Err(error) => return responder.respond_with_error(error),
        };
        let payload = match content_blocks_to_prompt(own_blocks) {
            Ok(payload)
                if skill.is_some() || !payload.text.trim().is_empty() || payload.has_images =>
            {
                payload
            }
            Ok(_) => {
                return responder
                    .respond_with_error(Error::invalid_params().data("steering prompt is empty"));
            }
            Err(error) => return responder.respond_with_error(error),
        };
        let skill_title = skill_title(skill.as_ref(), &payload);
        let payload = payload.with_skill(skill.as_ref());
        let prompt_blocks = serde_json::to_value(message_content_to_v2_blocks(&payload.content))
            .map_err(Error::into_internal_error)?;
        let model = runtime.snapshot().await.config.model;
        if payload.has_images
            && !payload.text.trim().starts_with('/')
            && !crate::config::Config::model_supports_images(&model)
        {
            return responder.respond_with_error(Error::invalid_params().data(format!(
                "model {model} does not support image prompts; select deepseek-flash"
            )));
        }
        let blocks = serde_json::to_value(&prompt)
            .ok()
            .and_then(|value| value.as_array().cloned())
            .unwrap_or_default();
        if is_active {
            if let Err(error) = self.steer_dsh(&session_id, prompt_blocks.clone()).await {
                return responder.respond_with_error(error);
            }
            let (message_id, previous_index, previous_seq) = {
                let mut state = runtime.state.lock().await;
                let previous_index = state.record.pending_steering.len();
                let previous_seq = state.prompt_seq;
                state.prompt_seq = state.prompt_seq.saturating_add(1);
                let message_id = message_id_for(
                    &state.record.id,
                    state.record.messages.len() + state.record.pending_steering.len(),
                );
                state.record.pending_steering.push(PendingUserMessage {
                    message_id: message_id.clone(),
                    content: payload.content,
                    blocks,
                });
                state.record.touch();
                (message_id, previous_index, previous_seq)
            };
            if let Err(error) = self.base.store.save(&runtime).await {
                let mut state = runtime.state.lock().await;
                state.record.pending_steering.truncate(previous_index);
                state.prompt_seq = previous_seq;
                return responder.respond_with_error(error);
            }
            send_update(
                &connection,
                &session_id,
                SessionUpdate::UserMessage(v2::UserMessage::new(message_id).content(prompt)),
            )?;
            return responder.respond(json!({"outcome": "injected"}));
        }

        let cancellation = CancellationToken::new();
        let (message_id, message_index, previous_title, prompt_seq) = {
            let mut state = runtime.state.lock().await;
            state.active_prompt.store(true, Ordering::Release);
            state.cancellation = cancellation.clone();
            state.prompt_seq = state.prompt_seq.saturating_add(1);
            let prompt_seq = state.prompt_seq;
            let message_index = state.record.messages.len();
            let previous_title = state.record.title.clone();
            let message_id = message_id_for(&state.record.id, message_index);
            state
                .record
                .messages
                .push(ChatMessage::user_content(payload.content));
            state
                .record
                .prompt_blocks
                .insert(message_index.to_string(), blocks);
            state
                .record
                .message_ids
                .insert(message_index.to_string(), message_id.clone());
            state.record.touch();
            if state.record.title.is_none() {
                state.record.title = skill_title.or_else(|| session_title(&state.record));
            }
            (message_id, message_index, previous_title, prompt_seq)
        };
        if let Err(error) = self.base.store.save(&runtime).await {
            let mut state = runtime.state.lock().await;
            state.record.messages.remove(message_index);
            state
                .record
                .prompt_blocks
                .remove(&message_index.to_string());
            state.record.message_ids.remove(&message_index.to_string());
            // A title set with `session/set_title` meanwhile stays.
            if !state.record.title_set_by_client {
                state.record.title = previous_title;
            }
            state.prompt_seq = prompt_seq.saturating_sub(1);
            state.active_prompt.store(false, Ordering::Release);
            state.activity_notify.notify_waiters();
            return responder.respond_with_error(error);
        }
        send_update(
            &connection,
            &session_id,
            SessionUpdate::UserMessage(v2::UserMessage::new(message_id).content(prompt)),
        )?;
        send_update(
            &connection,
            &session_id,
            SessionUpdate::StateUpdate(StateUpdate::Running(RunningStateUpdate::new())),
        )?;
        let work_connection = connection.clone();
        let capabilities = self.capabilities.read().await.clone();
        let work_runtime = runtime.clone();
        let work_session_id = session_id.clone();
        let spawn_result = connection.spawn(async move {
            self.run_prompt_work(
                work_runtime,
                work_session_id,
                payload.text,
                prompt_blocks,
                prompt_seq,
                capabilities,
                work_connection,
                cancellation,
            )
            .await;
            Ok(())
        });
        drop(turn);
        drop(_lifecycle);
        if let Err(error) = spawn_result {
            let state = runtime.state.lock().await;
            state.active_prompt.store(false, Ordering::Release);
            state.activity_notify.notify_waiters();
            let _ = send_update(
                &connection,
                &session_id,
                SessionUpdate::StateUpdate(StateUpdate::Idle(IdleStateUpdate::new().stop_reason(
                    Some(StopReason::Error(
                        v2::ErrorStopReason::new().error(Some(v2_error_from(error))),
                    )),
                ))),
            );
            return responder.respond(json!({"outcome": "failed"}));
        }
        responder.respond(json!({"outcome": "startedNewTurn"}))
    }

    async fn cancel(&self, notification: v2::CancelSessionNotification) {
        if let Ok(runtime) = self
            .base
            .store
            .get(&notification.session_id.to_string())
            .await
        {
            runtime.state.lock().await.cancellation.cancel();
        }
        if let Ok(runtime) = self.base.dsh.get().await {
            let _ = runtime
                .request(
                    "dsh/session/cancel",
                    json!({"sessionId": notification.session_id.to_string()}),
                )
                .await;
        }
    }

    async fn run_dsh_prompt_work(
        &self,
        runtime: SessionRuntime,
        session_id: v2::SessionId,
        prompt_blocks: Value,
        capabilities: v2::ClientCapabilities,
        connection: V2ConnectionTo<Client>,
        cancellation: CancellationToken,
    ) {
        let initial_usage = runtime.snapshot().await.usage;
        if !self.base.provider.read().await.enabled {
            let error = Error::auth_required()
                .data("the DeepSeek provider is disabled for this connection; authenticate first");
            self.finish_dsh_v2(
                &runtime,
                &session_id,
                StopReason::Error(v2::ErrorStopReason::new().error(Some(v2_error_from(error)))),
                &initial_usage,
                &connection,
            )
            .await;
            return;
        }
        // A prompt accepted by `session/prompt` starts foreground work; the
        // client is told at once, not only when the turn turns idle again.
        runtime.requires_action.store(false, Ordering::Release);
        let _ = send_update(
            &connection,
            &session_id,
            SessionUpdate::StateUpdate(StateUpdate::Running(RunningStateUpdate::new())),
        );
        let record = runtime.snapshot().await;
        if let Err(error) = self
            .base
            .open_dsh_session(&record, false, &record.additional_directories)
            .await
        {
            self.finish_dsh_v2(
                &runtime,
                &session_id,
                StopReason::Error(v2::ErrorStopReason::new().error(Some(v2_error_from(error)))),
                &initial_usage,
                &connection,
            )
            .await;
            return;
        }
        let runtime_handle = match self.base.dsh.get().await {
            Ok(runtime) => runtime,
            Err(error) => {
                self.finish_dsh_v2(
                    &runtime,
                    &session_id,
                    StopReason::Error(v2::ErrorStopReason::new().error(Some(v2_error_from(error)))),
                    &initial_usage,
                    &connection,
                )
                .await;
                return;
            }
        };
        let mut events = runtime_handle.subscribe();
        let mut requests = runtime_handle.subscribe_requests();
        if let Err(error) = runtime_handle
            .request(
                "session/query",
                json!({
                    "sessionId": session_id.to_string(),
                    "contentBlocks": prompt_blocks,
                }),
            )
            .await
        {
            self.finish_dsh_v2(
                &runtime,
                &session_id,
                StopReason::Error(v2::ErrorStopReason::new().error(Some(v2_error_from(error)))),
                &initial_usage,
                &connection,
            )
            .await;
            return;
        }
        let wait = runtime_handle.wait_session(session_id.to_string());
        tokio::pin!(wait);
        let mut stop_reason = StopReason::EndTurn;
        let mut failure = None;
        let mut wait_finished = false;
        let mut cancel_sent = false;
        let mut final_reply = crate::final_reply::FinalReply::new();
        while !wait_finished {
            tokio::select! {
                biased;
                _ = cancellation.cancelled(), if !cancel_sent => {
                    cancel_sent = true;
                    let _ = runtime_handle.request(
                        "dsh/session/cancel",
                        json!({"sessionId": session_id.to_string()}),
                    ).await;
                    stop_reason = StopReason::Cancelled;
                }
                request = requests.recv() => {
                    match request {
                        Ok(request) => {
                            if !runtime_handle.claim_request(&request) {
                                continue;
                            }
                            runtime.requires_action.store(true, Ordering::Release);
                            let _ = send_update(
                                &connection,
                                &session_id,
                                SessionUpdate::StateUpdate(StateUpdate::RequiresAction(
                                    RequiresActionStateUpdate::new(),
                                )),
                            );
                            let result = self
                                .answer_dsh_v2_request(
                                    &runtime_handle,
                                    &connection,
                                    &capabilities,
                                    &cancellation,
                                    request,
                                )
                                .await;
                            runtime.requires_action.store(false, Ordering::Release);
                            let _ = send_update(
                                &connection,
                                &session_id,
                                SessionUpdate::StateUpdate(StateUpdate::Running(
                                    RunningStateUpdate::new(),
                                )),
                            );
                            if let Err(error) = result {
                                tracing::warn!(?error, "failed to answer a DSH request");
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                            tracing::warn!(skipped, "lagged DSH request notifications");
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            failure = Some(Error::internal_error().data("DSH request channel closed"));
                            wait_finished = true;
                        }
                    }
                }
                notification = events.recv() => {
                    match notification {
                        Ok(notification) => {
                            final_reply.observe(&notification, &session_id.to_string());
                            match apply_v2_dsh_notification(
                                &connection,
                                &runtime,
                                &session_id,
                                &notification,
                            ).await {
                                Ok(Some((reason, error))) => {
                                    if let Some(reason) = reason {
                                        stop_reason = reason;
                                    }
                                    failure = error.or(failure);
                                }
                                Ok(None) => {}
                                Err(error) => {
                                    failure = Some(error);
                                    wait_finished = true;
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                            tracing::warn!(skipped, "lagged DSH session events");
                            final_reply.lost_events();
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            failure = Some(Error::internal_error().data("DSH event stream closed"));
                            wait_finished = true;
                        }
                    }
                }
                result = &mut wait => {
                    wait_finished = true;
                    if let Err(error) = result {
                        if cancellation.is_cancelled() {
                            stop_reason = StopReason::Cancelled;
                        } else {
                            failure = Some(error);
                        }
                    }
                    loop {
                        match events.try_recv() {
                            Ok(notification) => {
                                final_reply.observe(&notification, &session_id.to_string());
                                match apply_v2_dsh_notification(&connection, &runtime, &session_id, &notification).await {
                                    Ok(Some((reason, error))) => {
                                        if let Some(reason) = reason { stop_reason = reason; }
                                        failure = error.or(failure);
                                    }
                                    Ok(None) => {}
                                    Err(error) => failure = Some(error),
                                }
                            }
                            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(skipped)) => {
                                tracing::warn!(skipped, "lagged DSH session events while draining");
                                final_reply.lost_events();
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
        }
        {
            // Every steering message was handed to DSH while this turn ran,
            // so it now belongs to the transcript rather than the queue.
            let mut state = runtime.state.lock().await;
            if !state.record.pending_steering.is_empty() {
                state.record.flush_pending_steering();
                state.record.touch();
            }
        }
        let _ = self.base.store.save(&runtime).await;
        if let Some(error) = failure {
            stop_reason =
                StopReason::Error(v2::ErrorStopReason::new().error(Some(v2_error_from(error))));
        }
        if matches!(stop_reason, StopReason::EndTurn)
            && let Some(id) = final_reply.message_id()
        {
            let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new("")), id)
                .meta(Some(crate::final_reply::final_meta()));
            if let Err(error) = send_update(
                &connection,
                &session_id,
                SessionUpdate::AgentMessageChunk(chunk),
            ) {
                tracing::warn!(?error, "failed to send final answer marker");
            }
        }
        self.finish_dsh_v2(
            &runtime,
            &session_id,
            stop_reason,
            &initial_usage,
            &connection,
        )
        .await;
    }

    async fn finish_dsh_v2(
        &self,
        runtime: &SessionRuntime,
        session_id: &v2::SessionId,
        stop_reason: StopReason,
        initial_usage: &TokenUsage,
        connection: &V2ConnectionTo<Client>,
    ) {
        let usage = runtime.snapshot().await.usage;
        let state = runtime.state.lock().await;
        state.active_prompt.store(false, Ordering::Release);
        state.requires_action.store(false, Ordering::Release);
        state.activity_notify.notify_waiters();
        let _ = send_update(
            connection,
            session_id,
            SessionUpdate::StateUpdate(StateUpdate::Idle(
                IdleStateUpdate::new()
                    .stop_reason(Some(stop_reason))
                    .usage(Some(v2_turn_usage(&usage, initial_usage))),
            )),
        );
    }

    async fn answer_dsh_v2_request(
        &self,
        dsh: &crate::dsh::DshRuntime,
        connection: &V2ConnectionTo<Client>,
        capabilities: &v2::ClientCapabilities,
        cancellation: &CancellationToken,
        request: Value,
    ) -> Result<(), Error> {
        let id = request.get("id").cloned().unwrap_or(Value::Null);
        let method = request
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let params = request.get("params").cloned().unwrap_or(Value::Null);
        match method {
            "approval/request" => {
                let session_id = v2::SessionId::new(
                    params
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                );
                let call_id = params
                    .get("callId")
                    .and_then(Value::as_str)
                    .unwrap_or("dsh-approval");
                let tool_name = params
                    .get("toolName")
                    .and_then(Value::as_str)
                    .unwrap_or("DSH tool");
                let tool_call = ToolCallUpdate::new(call_id)
                    .title(tool_name.to_string())
                    .status(ToolCallStatus::Pending);
                let decision = request_permission(
                    connection,
                    &session_id,
                    tool_call,
                    tool_name,
                    cancellation,
                    // DSH approvals are one-shot: the runtime protocol has no
                    // persistent grant, so offering "always" would lie.
                    false,
                )
                .await;
                let outcome = match decision {
                    PermissionDecision::AllowOnce | PermissionDecision::AllowAlways => {
                        "allowed-once"
                    }
                    PermissionDecision::Cancelled => "cancelled",
                    PermissionDecision::Deny | PermissionDecision::Failed(_) => "rejected",
                };
                dsh.respond(id, json!({"outcome": outcome})).await
            }
            "user-question/ask" => {
                let supports_form = capabilities
                    .elicitation
                    .as_ref()
                    .is_some_and(|elicitation| elicitation.supports_form());
                if !supports_form {
                    return dsh
                        .respond_error(id, "the ACP client does not support form elicitation")
                        .await;
                }
                let questions = params
                    .get("questions")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let session_id = v2::SessionId::new(
                    params
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                );
                let mut answers = Vec::new();
                for question in questions {
                    let question_id = question
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("question")
                        .to_string();
                    let message = question
                        .get("question")
                        .and_then(Value::as_str)
                        .unwrap_or("DSH needs input");
                    let schema = v2::ElicitationSchema::new()
                        .title(
                            question
                                .get("header")
                                .and_then(Value::as_str)
                                .unwrap_or("Question"),
                        )
                        .string("response", true);
                    let request = v2::CreateElicitationRequest::new(
                        v2::ElicitationMode::Form(v2::ElicitationFormMode::new(
                            v2::ElicitationSessionScope::new(session_id.clone()),
                            schema,
                        )),
                        message,
                    );
                    let response = tokio::select! {
                        _ = cancellation.cancelled() => {
                            return dsh.respond(id, json!({"cancelled": true})).await;
                        }
                        response = connection.send_request(request).block_task() => response,
                    };
                    let response = match response {
                        Ok(response) => response,
                        Err(_) if cancellation.is_cancelled() => {
                            return dsh.respond(id, json!({"cancelled": true})).await;
                        }
                        Err(error) => {
                            return dsh
                                .respond_error(
                                    id,
                                    format!("the ACP elicitation request failed: {error:?}"),
                                )
                                .await;
                        }
                    };
                    match response.action {
                        v2::ElicitationAction::Accept(action) => {
                            let text = action
                                .content
                                .as_ref()
                                .and_then(|content| content.get("response"))
                                .map(elicitation_text)
                                .unwrap_or_default();
                            answers.push(json!({
                                "id": question_id,
                                "selected": [],
                                "custom": text,
                            }));
                        }
                        v2::ElicitationAction::Decline | v2::ElicitationAction::Cancel => {
                            return dsh.respond(id, json!({"cancelled": true})).await;
                        }
                        _ => {
                            return dsh
                                .respond_error(
                                    id,
                                    "the ACP client returned an unsupported elicitation action",
                                )
                                .await;
                        }
                    }
                }
                dsh.respond(id, json!({"answers": answers})).await
            }
            _ => {
                dsh.respond_error(
                    id,
                    format!("unsupported DSH runtime request method: {method}"),
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[allow(unreachable_code, unused_variables)]
    async fn run_prompt_work(
        self,
        runtime: SessionRuntime,
        session_id: v2::SessionId,
        prompt_text: String,
        prompt_blocks: Value,
        last_request_seq: u64,
        capabilities: v2::ClientCapabilities,
        connection: V2ConnectionTo<Client>,
        cancellation: CancellationToken,
    ) {
        self.run_dsh_prompt_work(
            runtime,
            session_id,
            prompt_blocks,
            capabilities,
            connection,
            cancellation,
        )
        .await;
        return;
        {
            let mut state = runtime.state.lock().await;
            state.requires_action.store(false, Ordering::Release);
            send_update(
                &connection,
                &session_id,
                SessionUpdate::StateUpdate(StateUpdate::Running(RunningStateUpdate::new())),
            )
            .ok();
            // The suggestions offered after the last turn are now stale.
            if state.prompt_suggestions.start_turn() {
                let _ = send_prompt_suggestions(&connection, &session_id, Vec::new());
            }
            // Also under the state lock, so this never announces a title
            // that `session/set_title` has already replaced.
            let _ = send_update(
                &connection,
                &session_id,
                SessionUpdate::SessionInfoUpdate(
                    v2::SessionInfoUpdate::new().title(state.record.title.clone()),
                ),
            );
        }
        let initial_usage = runtime.snapshot().await.usage;
        let mut usage = initial_usage.clone();
        let mut allow_command = true;
        let mut ended_turn = false;
        loop {
            let result = self
                .run_model_loop(
                    &runtime,
                    &session_id,
                    &prompt_text,
                    allow_command,
                    &capabilities,
                    &connection,
                    &cancellation,
                    usage.clone(),
                )
                .await;
            allow_command = false;
            let (stop_reason, next_usage, request_seq) = match result {
                Ok(result) => result,
                Err(error) if error.code == agent_client_protocol::ErrorCode::REQUEST_CANCELLED => {
                    (
                        StopReason::Cancelled,
                        runtime.snapshot().await.usage,
                        last_request_seq,
                    )
                }
                Err(error) => (
                    StopReason::Error(v2::ErrorStopReason::new().error(Some(v2_error_from(error)))),
                    runtime.snapshot().await.usage,
                    last_request_seq,
                ),
            };
            last_request_seq = request_seq;
            usage = next_usage;
            let (continue_for_steering, flushed_steering) = {
                let _turn = runtime.turn_lock.lock().await;
                let mut state = runtime.state.lock().await;
                let flushed_steering = !state.record.pending_steering.is_empty();
                if flushed_steering {
                    state.record.flush_pending_steering();
                    state.record.touch();
                }
                let pending_steering = state.prompt_seq > last_request_seq;
                if matches!(&stop_reason, StopReason::EndTurn) && pending_steering {
                    (true, flushed_steering)
                } else {
                    ended_turn = matches!(&stop_reason, StopReason::EndTurn);
                    // Before the update: `session/status` reads the flags
                    // without this lock.
                    state.active_prompt.store(false, Ordering::Release);
                    state.requires_action.store(false, Ordering::Release);
                    let _ = send_update(
                        &connection,
                        &session_id,
                        SessionUpdate::StateUpdate(StateUpdate::Idle(
                            IdleStateUpdate::new()
                                .stop_reason(Some(stop_reason))
                                .usage(Some(v2_turn_usage(&usage, &initial_usage))),
                        )),
                    );
                    state.activity_notify.notify_waiters();
                    (false, flushed_steering)
                }
            };
            if flushed_steering && let Err(error) = self.base.store.save(&runtime).await {
                tracing::warn!(?error, "failed to persist consumed steering prompt");
            }
            if !continue_for_steering {
                break;
            }
        }
        let offers_suggestions = capabilities
            .session
            .as_ref()
            .is_some_and(|session| session.prompt_suggestions.is_some());
        if ended_turn && offers_suggestions {
            crate::prompt_suggestions::suggest(&self.base, &runtime, |suggestions| {
                send_prompt_suggestions(&connection, &session_id, suggestions).is_ok()
            })
            .await;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_model_loop(
        &self,
        runtime: &SessionRuntime,
        session_id: &v2::SessionId,
        prompt: &str,
        allow_command: bool,
        capabilities: &v2::ClientCapabilities,
        connection: &V2ConnectionTo<Client>,
        cancellation: &CancellationToken,
        mut usage: TokenUsage,
    ) -> Result<(StopReason, TokenUsage, u64), Error> {
        if allow_command && prompt.trim().starts_with('/') {
            let request_seq = runtime.state.lock().await.prompt_seq;
            let before = runtime.snapshot().await;
            let response = self.command(runtime, prompt).await?;
            {
                let mut state = runtime.state.lock().await;
                state
                    .record
                    .messages
                    .push(ChatMessage::assistant(Some(response.clone()), None));
                state.record.touch();
            }
            self.base.store.save(runtime).await?;
            send_agent_text(connection, session_id, &response)?;
            let after = runtime.snapshot().await;
            // Compare the whole config rather than a hand-listed set of fields,
            // so a new option such as thinking effort is announced too.
            if before.config != after.config {
                send_update(
                    connection,
                    session_id,
                    SessionUpdate::ConfigOptionUpdate(v2::ConfigOptionUpdate::new(
                        self.config_options(&after.config),
                    )),
                )?;
            }
            return Ok((
                StopReason::EndTurn,
                runtime.snapshot().await.usage,
                request_seq,
            ));
        }
        let client = self.base.deepseek_client().await?;
        let supports_elicitation = capabilities
            .elicitation
            .as_ref()
            .is_some_and(|capabilities| {
                capabilities.supports_form() || capabilities.supports_url()
            });
        let supports_url_elicitation = capabilities
            .elicitation
            .as_ref()
            .is_some_and(|capabilities| capabilities.supports_url());
        let mut compaction_reported = false;
        // A turn runs until the model stops asking for tools, the user
        // cancels, or a request fails. There is no round limit: a task that
        // needs many steps used to be cut off mid-way.
        loop {
            {
                let mut state = runtime.state.lock().await;
                if !state.record.pending_steering.is_empty() {
                    state.record.flush_pending_steering();
                    state.record.touch();
                    drop(state);
                    self.base.store.save(runtime).await?;
                }
            }
            if cancellation.is_cancelled() {
                return Ok((
                    StopReason::Cancelled,
                    usage,
                    runtime.state.lock().await.prompt_seq,
                ));
            }
            let (record, request_seq) = {
                let state = runtime.state.lock().await;
                (state.record.clone(), state.prompt_seq)
            };
            let mut tools = built_in_definitions(&self.base.config);
            if supports_elicitation {
                tools.push(crate::tools::ask_user_definition());
            }
            if supports_url_elicitation {
                tools.push(crate::tools::complete_url_elicitation_definition());
            }
            let read_only_mcp_names = {
                let mcp = runtime.state.lock().await.mcp.clone();
                if let Some(mcp) = mcp {
                    if let Err(error) = mcp.refresh(cancellation).await {
                        // A cancel that lands during the refresh ends the
                        // work; the refresh did not fail.
                        if error.code == agent_client_protocol::ErrorCode::REQUEST_CANCELLED {
                            return Ok((
                                StopReason::Cancelled,
                                usage,
                                runtime.state.lock().await.prompt_seq,
                            ));
                        }
                        tracing::warn!(?error, "failed to refresh MCP tools");
                        let _ = send_update(
                            connection,
                            session_id,
                            SessionUpdate::Notice(
                                Notice::new(NoticeSeverity::Warning, "MCP tool refresh failed")
                                    .description(Some(error.message)),
                            ),
                        );
                    }
                    tools.extend(mcp.definitions());
                    mcp.read_only_names()
                } else {
                    Vec::new()
                }
            };
            tools.truncate(MAX_MODEL_TOOLS);
            let mut context = record.context_messages(self.base.config.context_chars);
            if record.config.mode == "plan" {
                crate::tools::restrict_to_plan_mode(&mut tools, &mut context, &read_only_mcp_names);
            }
            let retained_non_system = context
                .iter()
                .filter(|message| message.role != Role::System)
                .count();
            let original_non_system = record
                .messages
                .iter()
                .filter(|message| message.role != Role::System)
                .count();
            if !compaction_reported && retained_non_system < original_non_system {
                let compaction_id = format!("cmp-{}", uuid::Uuid::new_v4().simple());
                {
                    let mut state = runtime.state.lock().await;
                    state.record.compactions.push(PersistedCompaction {
                        id: compaction_id.clone(),
                        status: "completed".to_string(),
                    });
                    state.record.touch();
                }
                self.base.store.save(runtime).await?;
                send_update(
                    connection,
                    session_id,
                    SessionUpdate::CompactionUpdate(
                        CompactionUpdate::new(compaction_id).status(CompactionStatus::Completed),
                    ),
                )?;
                compaction_reported = true;
            }
            let request = client.request(
                record.config.model.clone(),
                record.config.reasoning_effort,
                context,
                tools,
            );
            let answer_id = message_id_for(&record.id, record.messages.len());
            let thought_id = format!("{answer_id}-thought");
            let mut on_event = |event: StreamEvent| match event {
                StreamEvent::Text(text) => {
                    let _ = send_chunk(connection, session_id, &answer_id, text, false);
                }
                StreamEvent::Reasoning(text) => {
                    let _ = send_chunk(connection, session_id, &thought_id, text, true);
                }
                StreamEvent::Usage(_) => {}
            };
            let mut completion = client
                .stream_chat(request, cancellation, &mut on_event)
                .await?;
            ensure_session_unique_tool_call_ids(
                &runtime.snapshot().await,
                &mut completion.tool_calls,
            );
            usage.saturating_add(&completion.usage);
            self.persist_completion(runtime, &completion, usage.clone())
                .await?;
            send_update(
                connection,
                session_id,
                SessionUpdate::UsageUpdate(
                    v2::UsageUpdate::new()
                        .used(runtime.snapshot().await.context_used)
                        .size(CONTEXT_WINDOW),
                ),
            )?;
            // A response cut off by the token cap is not a finished answer. The
            // tool calls it carries are half-written, so they must not run, and
            // the turn must not end silently.
            if completion.finish_reason.as_deref() == Some("length") {
                {
                    let mut state = runtime.state.lock().await;
                    state.record.flush_pending_steering();
                    state.record.touch();
                }
                self.base.store.save(runtime).await?;
                if !completion.tool_calls.is_empty() {
                    self.append_unfinished_tools(
                        runtime,
                        session_id,
                        connection,
                        &completion.tool_calls,
                        0,
                        ToolOutcomeStatus::Failed,
                    )
                    .await?;
                }
                send_update(
                    connection,
                    session_id,
                    SessionUpdate::Notice(
                        Notice::new(
                            NoticeSeverity::Warning,
                            "The response reached the token limit and was cut off",
                        )
                        .description(Some(
                            "Raise --max-tokens, or omit it to use the model's maximum."
                                .to_string(),
                        )),
                    ),
                )?;
                return Ok((StopReason::MaxTokens, usage, request_seq));
            }
            if completion.tool_calls.is_empty() {
                {
                    let mut state = runtime.state.lock().await;
                    if !state.record.pending_steering.is_empty() {
                        state.record.flush_pending_steering();
                        state.record.touch();
                        drop(state);
                        self.base.store.save(runtime).await?;
                    }
                }
                let reason = match completion.finish_reason.as_deref() {
                    Some("content_filter") => StopReason::Refusal,
                    _ => StopReason::EndTurn,
                };
                return Ok((reason, usage, request_seq));
            }
            for (index, call) in completion.tool_calls.iter().enumerate() {
                if cancellation.is_cancelled() {
                    self.append_unfinished_tools(
                        runtime,
                        session_id,
                        connection,
                        &completion.tool_calls,
                        index,
                        ToolOutcomeStatus::Cancelled,
                    )
                    .await?;
                    return Ok((StopReason::Cancelled, usage, request_seq));
                }
                let result = match self
                    .execute_tool(
                        runtime,
                        session_id,
                        call,
                        capabilities,
                        connection,
                        cancellation,
                    )
                    .await
                {
                    Ok(result) => result,
                    Err(error)
                        if error.code == agent_client_protocol::ErrorCode::REQUEST_CANCELLED =>
                    {
                        self.append_unfinished_tools(
                            runtime,
                            session_id,
                            connection,
                            &completion.tool_calls,
                            index,
                            ToolOutcomeStatus::Cancelled,
                        )
                        .await?;
                        return Ok((StopReason::Cancelled, usage, request_seq));
                    }
                    Err(error) => {
                        self.append_unfinished_tools(
                            runtime,
                            session_id,
                            connection,
                            &completion.tool_calls,
                            index,
                            ToolOutcomeStatus::Failed,
                        )
                        .await?;
                        return Err(error);
                    }
                };
                let mut state = runtime.state.lock().await;
                let outcome = persisted_tool_outcome(call, &result, result_status(&result));
                state.record.tool_outcomes.insert(call.id.clone(), outcome);
                state
                    .record
                    .messages
                    .push(ChatMessage::tool(call.id.clone(), result.text));
                state.record.touch();
                drop(state);
                self.base.store.save(runtime).await?;
            }
        }
    }

    async fn command(&self, runtime: &SessionRuntime, prompt: &str) -> Result<String, Error> {
        let trimmed = prompt.trim();
        let (command, argument) = trimmed
            .split_once(char::is_whitespace)
            .map_or((trimmed, ""), |(command, argument)| {
                (command, argument.trim())
            });
        let response = match command {
            "/help" => "Available commands:\n/plan - enter read-only planning mode\n/agent - enter agent mode\n/model [name] - show or select the model\n/effort [none|low|high|max] - show or select the thinking effort\n/status - show session configuration".to_string(),
            "/plan" => {
                let mut state = runtime.state.lock().await;
                state.record.config.mode = "plan".to_string();
                state.record.touch();
                drop(state);
                self.base.store.save(runtime).await?;
                "Plan mode enabled. File mutations and commands are disabled.".to_string()
            }
            "/agent" => {
                let mut state = runtime.state.lock().await;
                state.record.config.mode = "agent".to_string();
                state.record.touch();
                drop(state);
                self.base.store.save(runtime).await?;
                "Agent mode enabled.".to_string()
            }
            "/model" if argument.is_empty() => {
                format!("Current model: {}", runtime.snapshot().await.config.model)
            }
            "/model" if self.base.config.models.iter().any(|model| model == argument) => {
                let mut state = runtime.state.lock().await;
                state.record.config.model = argument.to_string();
                state.record.touch();
                drop(state);
                self.base.store.save(runtime).await?;
                format!("Model set to {argument}.")
            }
            "/effort" if argument.is_empty() => {
                format!(
                    "Current thinking effort: {}",
                    runtime.snapshot().await.config.reasoning_effort.as_str()
                )
            }
            "/effort" => match argument.parse::<ReasoningEffort>() {
                Ok(effort) => {
                    let mut state = runtime.state.lock().await;
                    state.record.config.reasoning_effort = effort;
                    state.record.touch();
                    drop(state);
                    self.base.store.save(runtime).await?;
                    format!("Thinking effort set to {}.", effort.as_str())
                }
                Err(()) => "Unknown effort. Use none, low, high, or max.".to_string(),
            },
            "/status" => {
                let record = runtime.snapshot().await;
                format!(
                    "model: {}\nmode: {}\npermission: {}\neffort: {}\nweb_fetch: {}\nusage: {} tokens",
                    record.config.model,
                    record.config.mode,
                    record.config.permission_mode.as_str(),
                    record.config.reasoning_effort.as_str(),
                    record.config.network,
                    record.usage.total_tokens
                )
            }
            _ => "Unknown command. Use /help.".to_string(),
        };
        Ok(response)
    }

    async fn persist_completion(
        &self,
        runtime: &SessionRuntime,
        completion: &Completion,
        usage: TokenUsage,
    ) -> Result<(), Error> {
        {
            let mut state = runtime.state.lock().await;
            let content = (!completion.content.is_empty()).then(|| completion.content.clone());
            let reasoning = (!completion.reasoning_content.is_empty())
                .then(|| completion.reasoning_content.clone());
            let mut message = ChatMessage::assistant(content, reasoning);
            message.tool_calls = completion.tool_calls.clone();
            state.record.messages.push(message);
            state.record.usage = usage;
            if completion.usage.total_tokens > 0 {
                state.record.context_used = completion.usage.total_tokens;
            }
            state.record.touch();
        }
        self.base.store.save(runtime).await
    }

    async fn append_unfinished_tools(
        &self,
        runtime: &SessionRuntime,
        session_id: &v2::SessionId,
        connection: &V2ConnectionTo<Client>,
        calls: &[crate::model::ToolCall],
        start: usize,
        outcome_status: ToolOutcomeStatus,
    ) -> Result<(), Error> {
        for call in calls.iter().skip(start) {
            let status = match outcome_status {
                ToolOutcomeStatus::Completed => ToolCallStatus::Completed,
                ToolOutcomeStatus::Failed => ToolCallStatus::Failed,
                ToolOutcomeStatus::Cancelled => ToolCallStatus::Cancelled,
            };
            send_update(
                connection,
                session_id,
                SessionUpdate::ToolCallUpdate(
                    ToolCallUpdate::new(call.id.clone())
                        .name(call.function.name.clone())
                        .status(status),
                ),
            )?;
        }
        {
            let mut state = runtime.state.lock().await;
            for call in calls.iter().skip(start) {
                let text = match outcome_status {
                    ToolOutcomeStatus::Completed => "Tool call completed.",
                    ToolOutcomeStatus::Failed => "Tool call failed before completion.",
                    ToolOutcomeStatus::Cancelled => "Tool call was cancelled before execution.",
                }
                .to_string();
                let raw = json!({
                    "status": match outcome_status {
                        ToolOutcomeStatus::Completed => "completed",
                        ToolOutcomeStatus::Failed => "failed",
                        ToolOutcomeStatus::Cancelled => "cancelled",
                    }
                });
                let result = ToolResult {
                    text: text.clone(),
                    raw,
                };
                state.record.tool_outcomes.insert(
                    call.id.clone(),
                    persisted_tool_outcome(call, &result, outcome_status),
                );
                state
                    .record
                    .messages
                    .push(ChatMessage::tool(call.id.clone(), text));
            }
            state.record.touch();
        }
        self.base.store.save(runtime).await
    }

    async fn execute_tool(
        &self,
        runtime: &SessionRuntime,
        session_id: &v2::SessionId,
        call: &crate::model::ToolCall,
        capabilities: &v2::ClientCapabilities,
        connection: &V2ConnectionTo<Client>,
        cancellation: &CancellationToken,
    ) -> Result<ToolResult, Error> {
        let arguments: Value = match serde_json::from_str(&call.function.arguments) {
            Ok(arguments) => arguments,
            Err(error) => {
                let result = ToolResult {
                    text: format!(
                        "Tool {} received invalid JSON arguments: {error}",
                        call.function.name
                    ),
                    raw: json!({"error": "invalid arguments"}),
                };
                send_tool_result(connection, session_id, call, &result, false)?;
                return Ok(result);
            }
        };
        let record = runtime.snapshot().await;
        let workspace = runtime
            .state
            .lock()
            .await
            .workspace
            .clone()
            .ok_or_else(|| Error::internal_error().data("session workspace is unavailable"))?;
        let title = tool_title(&call.function.name, &arguments);
        let read_only_mcp = runtime
            .state
            .lock()
            .await
            .mcp
            .as_ref()
            .is_some_and(|mcp| mcp.is_read_only(&call.function.name));
        let refused_in_plan_mode = record.config.mode == "plan"
            && crate::tools::refused_in_plan_mode(&call.function.name, read_only_mcp);
        // Show what a write or edit will change before the user approves it.
        // Plan mode refuses the call below, so there is nothing to show.
        let preview = if refused_in_plan_mode {
            None
        } else {
            crate::tools::preview_diff(&workspace, &call.function.name, &arguments).await
        };
        let update = ToolCallUpdate::new(call.id.clone())
            .name(call.function.name.clone())
            .title(title.clone())
            .kind(tool_kind(&call.function.name))
            .status(ToolCallStatus::Pending)
            .content(preview.as_ref().map(|diff| vec![diff_content(diff)]))
            .raw_input(arguments.clone());
        send_update(
            connection,
            session_id,
            SessionUpdate::ToolCallUpdate(update.clone()),
        )?;
        if call.function.name == "update_plan" {
            // Like other tool failures, an invalid plan tells the model why
            // and the turn goes on.
            let entries = match parse_plan(&arguments) {
                Ok(entries) => entries,
                Err(error) => {
                    let result = crate::tools::error_result("Unable to update plan", &error);
                    send_tool_result(connection, session_id, call, &result, false)?;
                    return Ok(result);
                }
            };
            send_update(
                connection,
                session_id,
                SessionUpdate::PlanUpdate(PlanUpdate::new(PlanUpdateContent::items(
                    "default", entries,
                ))),
            )?;
            let result = ToolResult {
                text: "Plan updated.".to_string(),
                raw: json!({"updated": true}),
            };
            send_tool_result(connection, session_id, call, &result, true)?;
            return Ok(result);
        }
        if call.function.name == "ask_user"
            && capabilities
                .elicitation
                .as_ref()
                .is_some_and(|capabilities| {
                    capabilities.supports_form() || capabilities.supports_url()
                })
        {
            // Validate and reserve first: a refused request never waits on the
            // user, so it reports no `requires_action`.
            let result = match self
                .elicitation_request(session_id, call, &arguments, capabilities)
                .await
            {
                Ok((request, url_elicitation_id)) => {
                    {
                        let state = runtime.state.lock().await;
                        state.requires_action.store(true, Ordering::Release);
                        send_update(
                            connection,
                            session_id,
                            SessionUpdate::StateUpdate(StateUpdate::RequiresAction(
                                RequiresActionStateUpdate::new(),
                            )),
                        )?;
                    }
                    let result = self
                        .ask_user(
                            connection,
                            session_id,
                            request,
                            url_elicitation_id.as_deref(),
                            cancellation,
                        )
                        .await;
                    {
                        let state = runtime.state.lock().await;
                        state.requires_action.store(false, Ordering::Release);
                        send_update(
                            connection,
                            session_id,
                            SessionUpdate::StateUpdate(StateUpdate::Running(
                                RunningStateUpdate::new(),
                            )),
                        )?;
                    }
                    result
                }
                Err(error) => Err(error),
            };
            // Like other tool failures, a refused or failed request tells the
            // model why and the turn goes on. Only the turn's own cancellation
            // ends it: a Client that cancels the elicitation answers -32800 too.
            let (result, success) = match result {
                Ok(result) => (result, true),
                Err(_) if cancellation.is_cancelled() => return Err(Error::request_cancelled()),
                Err(error) => (crate::tools::ask_user_failed(&error), false),
            };
            send_tool_result(connection, session_id, call, &result, success)?;
            return Ok(result);
        }
        // Only a protocol notification to the Client: it needs no permission,
        // stays available in plan mode, and is not a foreground state change.
        if call.function.name == "complete_url_elicitation" {
            let result = crate::tools::complete_url_elicitation(
                &self.base.store,
                &session_id.to_string(),
                &arguments,
                |elicitation_id| {
                    connection
                        .send_notification(v2::CompleteElicitationNotification::new(elicitation_id))
                },
            )
            .await;
            let success = result_status(&result) == ToolOutcomeStatus::Completed;
            send_tool_result(connection, session_id, call, &result, success)?;
            return Ok(result);
        }
        // Refuse before asking permission: approving a call plan mode then
        // refuses would only mislead the user.
        if refused_in_plan_mode {
            let result = ToolResult {
                text: crate::tools::PLAN_MODE_REFUSAL.to_string(),
                raw: json!({"denied": true, "reason": "plan_mode"}),
            };
            send_tool_result(connection, session_id, call, &result, false)?;
            return Ok(result);
        }
        let needs_permission =
            crate::tools::permission_required(&workspace, &call.function.name, &arguments)
                || call.function.name.starts_with("mcp__");
        let approval_key =
            crate::tools::session_approval_key(&record, &call.function.name, &arguments);
        let approved = runtime.state.lock().await.session_approvals.clone();
        if needs_permission && !crate::tools::is_auto_approved(&record, &approved, &approval_key) {
            if record.config.permission_mode == crate::config::PermissionMode::Deny {
                let result = ToolResult {
                    text: "Permission denied by policy.".to_string(),
                    raw: json!({"denied": true}),
                };
                send_tool_result(connection, session_id, call, &result, false)?;
                return Ok(result);
            }
            {
                let state = runtime.state.lock().await;
                state.requires_action.store(true, Ordering::Release);
                send_update(
                    connection,
                    session_id,
                    SessionUpdate::StateUpdate(StateUpdate::RequiresAction(
                        RequiresActionStateUpdate::new(),
                    )),
                )?;
            }
            let decision = request_permission(
                connection,
                session_id,
                update,
                crate::tools::session_approval_label(&call.function.name),
                cancellation,
                true,
            )
            .await;
            runtime
                .state
                .lock()
                .await
                .requires_action
                .store(false, Ordering::Release);
            let refusal = match decision {
                PermissionDecision::AllowOnce => None,
                PermissionDecision::AllowAlways => {
                    runtime
                        .state
                        .lock()
                        .await
                        .session_approvals
                        .insert(approval_key);
                    None
                }
                PermissionDecision::Deny => Some(ToolResult {
                    text: "The user denied permission.".to_string(),
                    raw: json!({"denied": true}),
                }),
                PermissionDecision::Failed(error) => {
                    Some(crate::tools::permission_request_failed(&error))
                }
                PermissionDecision::Cancelled => return Err(Error::request_cancelled()),
            };
            // The turn goes on whether or not the tool runs.
            {
                let state = runtime.state.lock().await;
                send_update(
                    connection,
                    session_id,
                    SessionUpdate::StateUpdate(StateUpdate::Running(RunningStateUpdate::new())),
                )?;
                drop(state);
            }
            if let Some(result) = refusal {
                send_tool_result(connection, session_id, call, &result, false)?;
                return Ok(result);
            }
        }
        send_update(
            connection,
            session_id,
            SessionUpdate::ToolCallUpdate(
                ToolCallUpdate::new(call.id.clone()).status(ToolCallStatus::InProgress),
            ),
        )?;
        let access = ToolAccess {
            connection: None,
            client: Default::default(),
            config: self.base.config.clone(),
            workspace,
        };
        let mut result = if call.function.name.starts_with("mcp__") {
            let mcp = runtime.state.lock().await.mcp.clone();
            let mcp_result = match mcp {
                Some(mcp) => mcp.call(&call.function.name, arguments, cancellation).await,
                // With no MCP server attached, the model named a tool it was
                // never offered: that fails only this call, as any unknown
                // MCP tool does.
                None => Err(Error::invalid_params().data("unknown MCP tool")),
            };
            match mcp_result {
                Ok(value) => ToolResult {
                    text: crate::mcp::mcp_result_text(&value),
                    raw: value,
                },
                Err(error) => crate::tools::error_result("MCP tool failed", &error),
            }
        } else {
            match crate::tools::execute(
                &access,
                &record,
                &call.function.name,
                arguments,
                None,
                cancellation,
            )
            .await
            {
                Ok(result) => result,
                Err(error) => crate::tools::error_result("Tool failed", &error),
            }
        };
        if call.function.name == "run_command" {
            let terminal_id = format!("term-{}", call.id);
            send_command_terminal(connection, session_id, &terminal_id, &record, &result.raw)?;
            if let Some(raw) = result.raw.as_object_mut() {
                raw.insert("_terminal_id".to_string(), Value::String(terminal_id));
            }
        }
        let success = result.raw.get("error").is_none()
            && result
                .raw
                .get("isError")
                .and_then(Value::as_bool)
                .is_none_or(|is_error| !is_error);
        send_tool_result(connection, session_id, call, &result, success)?;
        Ok(result)
    }

    /// Validate an `ask_user` call and build its request, reserving a URL
    /// elicitation's ID. Returns that ID with the request.
    async fn elicitation_request(
        &self,
        session_id: &v2::SessionId,
        call: &crate::model::ToolCall,
        arguments: &Value,
        capabilities: &v2::ClientCapabilities,
    ) -> Result<(v2::CreateElicitationRequest, Option<String>), Error> {
        let message = arguments
            .get("message")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::invalid_params().data("ask_user requires message"))?;
        let scope = v2::ElicitationSessionScope::new(session_id.clone())
            .tool_call_id(Some(v2::ToolCallId::new(call.id.clone())));
        let mut url_elicitation_id = None;
        let mode =
            if let Some(url) = arguments.get("url").and_then(Value::as_str) {
                if !capabilities
                    .elicitation
                    .as_ref()
                    .is_some_and(|capabilities| capabilities.supports_url())
                {
                    return Err(Error::invalid_request()
                        .data("the Client does not support URL elicitation"));
                }
                let parsed = reqwest::Url::parse(url)
                    .map_err(|error| Error::invalid_params().data(error.to_string()))?;
                if parsed.username() != "" || parsed.password().is_some() {
                    return Err(Error::invalid_params()
                        .data("URL elicitations must not contain embedded credentials"));
                }
                if parsed.scheme() != "https" && parsed.host_str() != Some("localhost") {
                    return Err(Error::invalid_params()
                        .data("URL elicitations require HTTPS outside localhost"));
                }
                let elicitation_id = arguments
                    .get("elicitation_id")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| format!("elicit-{}", uuid::Uuid::new_v4().simple()));
                self.base
                    .store
                    .reserve_url_elicitation(&session_id.to_string(), &elicitation_id)
                    .await?;
                url_elicitation_id = Some(elicitation_id.clone());
                v2::ElicitationMode::Url(v2::ElicitationUrlMode::new(scope, elicitation_id, url))
            } else {
                if !capabilities
                    .elicitation
                    .as_ref()
                    .is_some_and(|capabilities| capabilities.supports_form())
                {
                    return Err(Error::invalid_request()
                        .data("the Client does not support form elicitation"));
                }
                let schema = v2::ElicitationSchema::new()
                    .title("User input")
                    .description("Provide the requested information.")
                    .string("response", true);
                v2::ElicitationMode::Form(v2::ElicitationFormMode::new(scope, schema))
            };
        Ok((
            v2::CreateElicitationRequest::new(mode, message),
            url_elicitation_id,
        ))
    }

    async fn ask_user(
        &self,
        connection: &V2ConnectionTo<Client>,
        session_id: &v2::SessionId,
        request: v2::CreateElicitationRequest,
        url_elicitation_id: Option<&str>,
        cancellation: &CancellationToken,
    ) -> Result<ToolResult, Error> {
        let response: Result<v2::CreateElicitationResponse, Error> = tokio::select! {
            // The Client may already have accepted, so a URL elicitation's ID
            // stays reserved, though never completable, until the session
            // closes.
            _ = cancellation.cancelled() => return Err(Error::request_cancelled()),
            response = connection.send_request(request).block_task() => response,
        };
        if let Some(elicitation_id) = url_elicitation_id {
            let accepted = response
                .as_ref()
                .is_ok_and(|response| matches!(response.action, v2::ElicitationAction::Accept(_)));
            self.base
                .store
                .settle_url_elicitation(&session_id.to_string(), elicitation_id, accepted)
                .await;
        }
        Ok(match response?.action {
            v2::ElicitationAction::Accept(action) => {
                // Consent, not completion. What the user enters out of band
                // must stay out of the model's context, so URL content is not
                // read.
                if let Some(elicitation_id) = url_elicitation_id {
                    return Ok(crate::tools::url_elicitation_accepted(elicitation_id));
                }
                ToolResult {
                    text: action
                        .content
                        .as_ref()
                        .and_then(|content| content.get("response"))
                        .map(elicitation_text)
                        .unwrap_or_else(|| "The user accepted without text.".to_string()),
                    raw: json!({"action": "accept"}),
                }
            }
            v2::ElicitationAction::Decline => ToolResult {
                text: "The user declined.".to_string(),
                raw: json!({"action": "decline"}),
            },
            v2::ElicitationAction::Cancel => ToolResult {
                text: "The user cancelled.".to_string(),
                raw: json!({"action": "cancel"}),
            },
            _ => ToolResult {
                text: "Unsupported elicitation response.".to_string(),
                raw: json!({"action": "unknown"}),
            },
        })
    }

    fn config_options(&self, config: &SessionConfig) -> Vec<v2::SessionConfigOption> {
        let model_options = self
            .base
            .config
            .models
            .iter()
            .map(|model| v2::SessionConfigSelectOption::new(model.clone(), model.clone()))
            .collect::<Vec<_>>();
        vec![
            v2::SessionConfigOption::select(
                "model",
                "Model",
                config.model.clone(),
                model_options,
            )
            .category(v2::SessionConfigOptionCategory::Model),
            v2::SessionConfigOption::select(
                "mode",
                "Mode",
                config.mode.clone(),
                vec![
                    v2::SessionConfigSelectOption::new("agent", "Agent"),
                    v2::SessionConfigSelectOption::new("plan", "Plan"),
                ],
            )
            .category(v2::SessionConfigOptionCategory::Mode),
            v2::SessionConfigOption::select(
                "permission_mode",
                "Tool permissions",
                config.permission_mode.as_str(),
                vec![
                    v2::SessionConfigSelectOption::new("ask", "Ask"),
                    v2::SessionConfigSelectOption::new("allow", "Allow"),
                    v2::SessionConfigSelectOption::new("deny", "Deny"),
                ],
            ),
            v2::SessionConfigOption::select(
                "reasoning_effort",
                "Thinking effort",
                config.reasoning_effort.as_str(),
                ReasoningEffort::VALUES
                    .into_iter()
                    .map(|effort| {
                        v2::SessionConfigSelectOption::new(effort.as_str(), effort.label())
                    })
                    .collect::<Vec<_>>(),
            )
            .description("How hard DeepSeek thinks before answering. None disables thinking.")
            .category(v2::SessionConfigOptionCategory::ThoughtLevel),
            v2::SessionConfigOption::boolean(
                "web_fetch",
                "web_fetch access",
                config.network,
            )
            .description(
                "Controls only the built-in web_fetch tool; commands and MCP servers have separate network policy.",
            ),
        ]
    }

    async fn attach_mcp(
        &self,
        runtime: &SessionRuntime,
        servers: &[v2::McpServer],
        connection: &V2ConnectionTo<Client>,
    ) -> Result<(), Error> {
        if servers.is_empty() {
            return Ok(());
        }
        let converted = servers
            .iter()
            .map(convert_mcp_server)
            .collect::<Result<Vec<_>, _>>()?;
        self.base
            .attach_mcp(
                runtime,
                &converted,
                crate::mcp::AcpConnection::V2(connection.clone()),
            )
            .await
    }
}

/// The foreground state snapshot that `session/resume` and `session/status`
/// report.
///
/// Every transition sets these flags before it sends its `state_update`, so a
/// snapshot read after the client has seen an update is at least that new.
fn foreground_state(active_prompt: &AtomicBool, requires_action: &AtomicBool) -> StateUpdate {
    if requires_action.load(Ordering::Acquire) {
        StateUpdate::RequiresAction(RequiresActionStateUpdate::new())
    } else if active_prompt.load(Ordering::Acquire) {
        StateUpdate::Running(RunningStateUpdate::new())
    } else {
        StateUpdate::Idle(IdleStateUpdate::new())
    }
}

fn send_update(
    connection: &V2ConnectionTo<Client>,
    session_id: &v2::SessionId,
    update: SessionUpdate,
) -> Result<(), Error> {
    connection.send_notification(UpdateSessionNotification::new(session_id.clone(), update))
}

/// Replaces the client's list of prompt suggestions. An empty list withdraws
/// them.
fn send_prompt_suggestions(
    connection: &V2ConnectionTo<Client>,
    session_id: &v2::SessionId,
    suggestions: Vec<String>,
) -> Result<(), Error> {
    send_update(
        connection,
        session_id,
        SessionUpdate::PromptSuggestionsUpdate(v2::PromptSuggestionsUpdate::new(
            suggestions
                .into_iter()
                .map(|text| {
                    v2::PromptSuggestion::new(vec![ContentBlock::Text(TextContent::new(text))])
                })
                .collect(),
        )),
    )
}

fn send_chunk(
    connection: &V2ConnectionTo<Client>,
    session_id: &v2::SessionId,
    message_id: &str,
    text: String,
    thought: bool,
) -> Result<(), Error> {
    if text.is_empty() {
        return Ok(());
    }
    let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new(text)), message_id);
    send_update(
        connection,
        session_id,
        if thought {
            SessionUpdate::AgentThoughtChunk(chunk)
        } else {
            SessionUpdate::AgentMessageChunk(chunk)
        },
    )
}

fn send_agent_text(
    connection: &V2ConnectionTo<Client>,
    session_id: &v2::SessionId,
    text: &str,
) -> Result<(), Error> {
    send_chunk(
        connection,
        session_id,
        &format!("message-{}", uuid::Uuid::new_v4().simple()),
        text.to_string(),
        false,
    )
}

fn send_command_terminal(
    connection: &V2ConnectionTo<Client>,
    session_id: &v2::SessionId,
    terminal_id: &str,
    record: &SessionRecord,
    raw: &Value,
) -> Result<(), Error> {
    let command = crate::tools::command_display(raw);
    let cwd = raw
        .get("cwd")
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .unwrap_or_else(|| record.cwd.clone());
    let stdout = raw
        .get("stdout")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let stderr = raw
        .get("stderr")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let mut output = String::with_capacity(stdout.len() + stderr.len());
    output.push_str(stdout);
    if !stderr.is_empty() && !stdout.is_empty() && !stdout.ends_with('\n') {
        output.push('\n');
    }
    output.push_str(stderr);
    let failed = raw.get("error").is_some();
    let exit_status = (!failed && (raw.get("exit_code").is_some() || raw.get("signal").is_some()))
        .then(|| {
            TerminalExitStatus::new()
                .exit_code(raw.get("exit_code").and_then(Value::as_i64))
                .signal(
                    raw.get("signal")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned),
                )
        });
    send_update(
        connection,
        session_id,
        SessionUpdate::TerminalUpdate(
            TerminalUpdate::new(terminal_id)
                .command(Some(command.clone()))
                .cwd(Some(v2::AbsolutePath::new(cwd))),
        ),
    )?;
    for chunk in output.as_bytes().chunks(8192) {
        send_update(
            connection,
            session_id,
            SessionUpdate::TerminalOutputChunk(TerminalOutputChunk::new(
                terminal_id,
                base64::engine::general_purpose::STANDARD.encode(chunk),
            )),
        )?;
    }
    if let Some(exit_status) = exit_status {
        send_update(
            connection,
            session_id,
            SessionUpdate::TerminalUpdate(
                TerminalUpdate::new(terminal_id)
                    .command(Some(command))
                    .exit_status(Some(exit_status)),
            ),
        )?;
    }
    Ok(())
}

fn send_persisted_terminal(
    connection: &V2ConnectionTo<Client>,
    session_id: &v2::SessionId,
    record: &SessionRecord,
    terminal: &crate::model::PersistedTerminal,
) -> Result<(), Error> {
    let cwd = if terminal.cwd.as_os_str().is_empty() {
        record.cwd.clone()
    } else {
        terminal.cwd.clone()
    };
    let exit_status = terminal.exited.then(|| {
        TerminalExitStatus::new()
            .exit_code(terminal.exit_code.map(i64::from))
            .signal(terminal.signal.clone())
    });
    send_update(
        connection,
        session_id,
        SessionUpdate::TerminalUpdate(
            TerminalUpdate::new(terminal.terminal_id.clone())
                .command(Some(terminal.command.clone()))
                .cwd(Some(v2::AbsolutePath::new(cwd)))
                .output(Some(TerminalOutput::new(
                    base64::engine::general_purpose::STANDARD.encode(terminal.output.as_bytes()),
                )))
                .exit_status(exit_status),
        ),
    )
}

fn send_tool_result(
    connection: &V2ConnectionTo<Client>,
    session_id: &v2::SessionId,
    call: &crate::model::ToolCall,
    result: &ToolResult,
    success: bool,
) -> Result<(), Error> {
    if result.text.chars().count() > 4096 {
        let mut chunk = String::new();
        let mut chunk_chars = 0usize;
        for character in result.text.chars() {
            chunk.push(character);
            chunk_chars += 1;
            if chunk_chars == 4096 {
                send_update(
                    connection,
                    session_id,
                    SessionUpdate::ToolCallContentChunk(ToolCallContentChunk::new(
                        call.id.clone(),
                        ToolCallContent::Content(Box::new(v2::Content::new(ContentBlock::Text(
                            TextContent::new(std::mem::take(&mut chunk)),
                        )))),
                    )),
                )?;
                chunk_chars = 0;
            }
        }
        if !chunk.is_empty() {
            send_update(
                connection,
                session_id,
                SessionUpdate::ToolCallContentChunk(ToolCallContentChunk::new(
                    call.id.clone(),
                    ToolCallContent::Content(Box::new(v2::Content::new(ContentBlock::Text(
                        TextContent::new(chunk),
                    )))),
                )),
            )?;
        }
    }
    let mut content = vec![ToolCallContent::Content(Box::new(v2::Content::new(
        ContentBlock::Text(TextContent::new(result.text.clone())),
    )))];
    for item in structured_content(&result.raw) {
        if let Ok(block) = serde_json::from_value::<ContentBlock>(item) {
            content.push(ToolCallContent::Content(Box::new(v2::Content::new(block))));
        }
    }
    if let Some(terminal_id) = result.raw.get("_terminal_id").and_then(Value::as_str) {
        content.push(ToolCallContent::Terminal(Terminal::new(terminal_id)));
    }
    if let Some(diff) = persisted_diff(&call.function.name, &result.raw) {
        content.push(diff_content(&diff));
    }
    send_update(
        connection,
        session_id,
        SessionUpdate::ToolCallUpdate(
            ToolCallUpdate::new(call.id.clone())
                .status(if success {
                    ToolCallStatus::Completed
                } else {
                    ToolCallStatus::Failed
                })
                .content(Some(content))
                .raw_output(Some(result.raw.clone())),
        ),
    )
}

/// A file change as ACP v2 tool call content: a git-style patch of the whole
/// file.
fn diff_content(diff: &PersistedDiff) -> ToolCallContent {
    let operation = if diff.old_text.is_some() {
        DiffChange::modify(&diff.path)
    } else {
        DiffChange::add(&diff.path)
    }
    .file_type(Some(DiffFileType::Text));
    ToolCallContent::Diff(Box::new(Diff::patch(git_patch(diff), vec![operation])))
}

enum PermissionDecision {
    AllowOnce,
    AllowAlways,
    Deny,
    /// The Client answered with an error while the turn went on.
    Failed(Error),
    Cancelled,
}

async fn request_permission(
    connection: &V2ConnectionTo<Client>,
    session_id: &v2::SessionId,
    tool_call: ToolCallUpdate,
    session_approval_label: &str,
    cancellation: &CancellationToken,
    allow_always: bool,
) -> PermissionDecision {
    let mut options = vec![PermissionOption::new(
        v2::PermissionOptionId::new("allow_once"),
        "Allow once",
        PermissionOptionKind::AllowOnce,
    )];
    if allow_always {
        options.push(PermissionOption::new(
            v2::PermissionOptionId::new("allow_always"),
            session_approval_label,
            PermissionOptionKind::AllowAlways,
        ));
    }
    options.push(PermissionOption::new(
        v2::PermissionOptionId::new("reject"),
        "Deny",
        PermissionOptionKind::RejectOnce,
    ));
    let request = RequestPermissionRequest::new(session_id.clone(), "Run sensitive tool", options)
        .subject(Some(v2::RequestPermissionSubject::from(tool_call)));
    let response = tokio::select! {
        _ = cancellation.cancelled() => return PermissionDecision::Cancelled,
        response = connection.send_request(request).block_task() => response,
    };
    let response: v2::RequestPermissionResponse = match response {
        Ok(response) => response,
        // Only the turn's own cancellation ends it: a Client that cancels
        // the permission request itself answers -32800 too.
        Err(_) if cancellation.is_cancelled() => return PermissionDecision::Cancelled,
        Err(error) => return PermissionDecision::Failed(error),
    };
    match response.outcome {
        RequestPermissionOutcome::Cancelled(_) => PermissionDecision::Cancelled,
        RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome { option_id, .. }) => {
            match option_id.to_string().as_str() {
                "allow_once" => PermissionDecision::AllowOnce,
                "allow_always" => PermissionDecision::AllowAlways,
                _ => PermissionDecision::Deny,
            }
        }
        _ => PermissionDecision::Deny,
    }
}

/// Answers a request handled as JSON with a typed SDK response.
fn respond_json(
    responder: agent_client_protocol::v2::Responder<Value>,
    response: impl serde::Serialize,
) -> agent_client_protocol::Result<()> {
    match typed_json(response) {
        Ok(response) => responder.respond(response),
        Err(error) => responder.respond_with_error(error),
    }
}

async fn apply_v2_dsh_notification(
    connection: &V2ConnectionTo<Client>,
    runtime: &SessionRuntime,
    session_id: &v2::SessionId,
    notification: &Value,
) -> Result<Option<(Option<StopReason>, Option<Error>)>, Error> {
    let incoming_session = notification
        .pointer("/params/sessionId")
        .and_then(Value::as_str);
    if incoming_session.is_some_and(|id| id != session_id.to_string()) {
        return Ok(None);
    }
    match notification.get("method").and_then(Value::as_str) {
        Some("dsh/assistant-stream") => {
            let frame = notification
                .pointer("/params/frame")
                .cloned()
                .unwrap_or(Value::Null);
            if frame.get("type").and_then(Value::as_str) != Some("chunk") {
                return Ok(None);
            }
            let chunk = frame.get("chunk").cloned().unwrap_or(Value::Null);
            let message_id = frame
                .get("attemptId")
                .and_then(Value::as_str)
                .unwrap_or("dsh-message");
            match chunk.get("type").and_then(Value::as_str) {
                Some("text-delta") => {
                    if let Some(text) = chunk.get("text").and_then(Value::as_str) {
                        send_chunk(connection, session_id, message_id, text.to_string(), false)?;
                    }
                }
                Some("reasoning-delta") => {
                    if let Some(text) = chunk.get("text").and_then(Value::as_str) {
                        send_chunk(connection, session_id, message_id, text.to_string(), true)?;
                    }
                }
                _ => {}
            }
            Ok(None)
        }
        Some("session.event") => {
            let Some(event) = notification.pointer("/params/event") else {
                return Ok(None);
            };
            let event_type = event
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let data = event.get("data").cloned().unwrap_or(Value::Null);
            {
                let mut state = runtime.state.lock().await;
                state.record.push_dsh_event(event.clone());
                match event_type {
                    "assistant/message" => {
                        let blocks = data
                            .pointer("/message/content")
                            .and_then(Value::as_array)
                            .cloned()
                            .unwrap_or_default();
                        let text = blocks
                            .iter()
                            .filter(|block| {
                                block.get("type").and_then(Value::as_str) == Some("text")
                            })
                            .filter_map(|block| block.get("text").and_then(Value::as_str))
                            .collect::<Vec<_>>()
                            .join("");
                        let reasoning = blocks
                            .iter()
                            .filter(|block| {
                                block.get("type").and_then(Value::as_str) == Some("reasoning")
                            })
                            .filter_map(|block| block.get("text").and_then(Value::as_str))
                            .collect::<Vec<_>>()
                            .join("");
                        if !text.is_empty() || !reasoning.is_empty() {
                            state.record.messages.push(ChatMessage::assistant(
                                (!text.is_empty()).then_some(text),
                                (!reasoning.is_empty()).then_some(reasoning),
                            ));
                        }
                        if let Some(usage) = data.get("usage") {
                            record_dsh_usage(&mut state.record, usage);
                        }
                    }
                    "tool/call" => {
                        let call_id = data
                            .get("callId")
                            .and_then(Value::as_str)
                            .unwrap_or("dsh-tool");
                        let name = data.get("name").and_then(Value::as_str).unwrap_or("tool");
                        let arguments = data
                            .get("arguments")
                            .and_then(Value::as_str)
                            .unwrap_or("{}");
                        let mut message = ChatMessage::assistant(None, None);
                        message.tool_calls.push(crate::model::ToolCall {
                            id: call_id.to_string(),
                            kind: "function".to_string(),
                            function: crate::model::FunctionCall {
                                name: name.to_string(),
                                arguments: arguments.to_string(),
                            },
                        });
                        state.record.messages.push(message);
                    }
                    "tool/result" => {
                        let call_id = data
                            .pointer("/message/toolCallId")
                            .and_then(Value::as_str)
                            .unwrap_or("dsh-tool");
                        let is_error = data
                            .pointer("/message/isError")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        let text = data
                            .pointer("/message/content")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten()
                            .filter(|block| {
                                block.get("type").and_then(Value::as_str) == Some("text")
                            })
                            .filter_map(|block| block.get("text").and_then(Value::as_str))
                            .collect::<Vec<_>>()
                            .join("\n");
                        state
                            .record
                            .messages
                            .push(ChatMessage::tool(call_id.to_string(), text.clone()));
                        state.record.tool_outcomes.insert(
                            call_id.to_string(),
                            crate::model::PersistedToolOutcome {
                                status: if is_error {
                                    ToolOutcomeStatus::Failed
                                } else {
                                    ToolOutcomeStatus::Completed
                                },
                                text,
                                raw_output: data.clone(),
                                structured_content: Vec::new(),
                                diff: None,
                                terminal: None,
                            },
                        );
                    }
                    "session/title" => {
                        if let Some(title) = data.get("title").and_then(Value::as_str) {
                            state.record.title = Some(title.to_string());
                        }
                    }
                    _ => {}
                }
                state.record.touch();
            }
            match event_type {
                "tool/call" => {
                    let call_id = data
                        .get("callId")
                        .and_then(Value::as_str)
                        .unwrap_or("dsh-tool")
                        .to_string();
                    let name = data
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("DSH tool")
                        .to_string();
                    let raw_input = data
                        .get("arguments")
                        .and_then(Value::as_str)
                        .and_then(|arguments| serde_json::from_str::<Value>(arguments).ok())
                        .unwrap_or(Value::Null);
                    send_update(
                        connection,
                        session_id,
                        SessionUpdate::ToolCallUpdate(
                            ToolCallUpdate::new(call_id)
                                .name(name.clone())
                                .title(name)
                                .status(ToolCallStatus::Pending)
                                .raw_input(raw_input),
                        ),
                    )?;
                }
                "tool/result" => {
                    let call_id = data
                        .pointer("/message/toolCallId")
                        .and_then(Value::as_str)
                        .unwrap_or("dsh-tool")
                        .to_string();
                    let is_error = data
                        .pointer("/message/isError")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let content = data
                        .pointer("/message/content")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(|block| {
                            serde_json::from_value::<ContentBlock>(block.clone()).ok()
                        })
                        .map(|block| ToolCallContent::Content(Box::new(v2::Content::new(block))))
                        .collect::<Vec<_>>();
                    send_update(
                        connection,
                        session_id,
                        SessionUpdate::ToolCallUpdate(
                            ToolCallUpdate::new(call_id)
                                .status(if is_error {
                                    ToolCallStatus::Failed
                                } else {
                                    ToolCallStatus::Completed
                                })
                                .content(Some(content)),
                        ),
                    )?;
                }
                "todo/write" => {
                    let entries = data
                        .get("todos")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(|todo| {
                            let content = todo.get("content")?.as_str()?.to_string();
                            let status = match todo.get("status")?.as_str()? {
                                "completed" => PlanEntryStatus::Completed,
                                "in_progress" => PlanEntryStatus::InProgress,
                                _ => PlanEntryStatus::Pending,
                            };
                            Some(PlanEntry::new(content, PlanEntryPriority::Medium, status))
                        })
                        .collect::<Vec<_>>();
                    send_update(
                        connection,
                        session_id,
                        SessionUpdate::PlanUpdate(PlanUpdate::new(PlanUpdateContent::items(
                            "default", entries,
                        ))),
                    )?;
                }
                "session/title" => {
                    if let Some(title) = data.get("title").and_then(Value::as_str) {
                        send_update(
                            connection,
                            session_id,
                            SessionUpdate::SessionInfoUpdate(
                                v2::SessionInfoUpdate::new().title(title.to_string()),
                            ),
                        )?;
                    }
                }
                "assistant/message" => {
                    let record = runtime.snapshot().await;
                    send_update(
                        connection,
                        session_id,
                        SessionUpdate::UsageUpdate(
                            v2::UsageUpdate::new()
                                .used(record.context_used)
                                .size(CONTEXT_WINDOW),
                        ),
                    )?;
                }
                "turn/end" => {
                    let kind = data
                        .pointer("/reason/kind")
                        .and_then(Value::as_str)
                        .unwrap_or("completed");
                    let reason = match kind {
                        "max-tokens" => StopReason::MaxTokens,
                        "aborted" | "disposed" | "rejected" => StopReason::Cancelled,
                        "error" => {
                            let message = data
                                .pointer("/reason/error/message")
                                .or_else(|| data.pointer("/reason/failure/message"))
                                .and_then(Value::as_str)
                                .unwrap_or("DSH turn failed");
                            let error = Error::internal_error().data(message.to_string());
                            return Ok(Some((
                                Some(StopReason::Error(
                                    v2::ErrorStopReason::new().error(Some(v2_error_from(error))),
                                )),
                                None,
                            )));
                        }
                        _ => StopReason::EndTurn,
                    };
                    return Ok(Some((Some(reason), None)));
                }
                _ => {}
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

fn replay_history(
    connection: &V2ConnectionTo<Client>,
    record: &SessionRecord,
) -> Result<(), Error> {
    let mut pending_calls = Vec::<String>::new();
    for (index, message) in record.messages.iter().enumerate() {
        let id = record
            .message_ids
            .get(&index.to_string())
            .cloned()
            .unwrap_or_else(|| message_id_for(&record.id, index));
        match message.role {
            Role::User => {
                if let Some(content) = &message.content {
                    let blocks = record
                        .prompt_blocks
                        .get(&index.to_string())
                        .and_then(|blocks| {
                            serde_json::from_value::<Vec<ContentBlock>>(Value::Array(
                                blocks.clone(),
                            ))
                            .ok()
                        })
                        .unwrap_or_else(|| message_content_to_v2_blocks(content));
                    send_update(
                        connection,
                        &v2_session_id(&record.id),
                        SessionUpdate::UserMessage(v2::UserMessage::new(id).content(blocks)),
                    )?;
                }
            }
            Role::Assistant => {
                if let Some(reasoning) = &message.reasoning_content {
                    send_update(
                        connection,
                        &v2_session_id(&record.id),
                        SessionUpdate::AgentThought(
                            AgentThought::new(format!("{id}-thought"))
                                .content(vec![ContentBlock::Text(TextContent::new(reasoning))]),
                        ),
                    )?;
                }
                if let Some(content) = &message.content {
                    send_update(
                        connection,
                        &v2_session_id(&record.id),
                        SessionUpdate::AgentMessage(AgentMessage::new(id.clone()).content(vec![
                            ContentBlock::Text(TextContent::new(content.text_value())),
                        ])),
                    )?;
                }
                for call in &message.tool_calls {
                    let input = serde_json::from_str(&call.function.arguments)
                        .unwrap_or_else(|_| Value::String(call.function.arguments.clone()));
                    send_update(
                        connection,
                        &v2_session_id(&record.id),
                        SessionUpdate::ToolCallUpdate(
                            ToolCallUpdate::new(call.id.clone())
                                .name(call.function.name.clone())
                                .title(call.function.name.clone())
                                .status(ToolCallStatus::Pending)
                                .raw_input(input),
                        ),
                    )?;
                    if call.function.name == "update_plan"
                        && let Ok(arguments) =
                            serde_json::from_str::<Value>(&call.function.arguments)
                        && let Ok(entries) = parse_plan(&arguments)
                    {
                        send_update(
                            connection,
                            &v2_session_id(&record.id),
                            SessionUpdate::PlanUpdate(PlanUpdate::new(PlanUpdateContent::items(
                                "default", entries,
                            ))),
                        )?;
                    }
                    pending_calls.push(call.id.clone());
                }
            }
            Role::Tool => {
                if let Some(tool_call_id) = &message.tool_call_id {
                    let outcome = record.tool_outcomes.get(tool_call_id);
                    let status =
                        outcome.map_or(ToolCallStatus::Failed, |outcome| match outcome.status {
                            ToolOutcomeStatus::Completed => ToolCallStatus::Completed,
                            ToolOutcomeStatus::Failed => ToolCallStatus::Failed,
                            ToolOutcomeStatus::Cancelled => ToolCallStatus::Cancelled,
                        });
                    let mut content = vec![ToolCallContent::Content(Box::new(v2::Content::new(
                        ContentBlock::Text(TextContent::new(
                            message
                                .content
                                .as_ref()
                                .map(crate::model::MessageContent::text_value)
                                .unwrap_or_default(),
                        )),
                    )))];
                    if let Some(outcome) = outcome {
                        for item in &outcome.structured_content {
                            if let Ok(block) = serde_json::from_value::<ContentBlock>(item.clone())
                            {
                                content.push(ToolCallContent::Content(Box::new(v2::Content::new(
                                    block,
                                ))));
                            }
                        }
                        if let Some(diff) = &outcome.diff {
                            content.push(diff_content(diff));
                        }
                        if let Some(terminal) = &outcome.terminal {
                            content.push(ToolCallContent::Terminal(Terminal::new(
                                terminal.terminal_id.clone(),
                            )));
                            send_persisted_terminal(
                                connection,
                                &v2_session_id(&record.id),
                                record,
                                terminal,
                            )?;
                        }
                    }
                    send_update(
                        connection,
                        &v2_session_id(&record.id),
                        SessionUpdate::ToolCallUpdate(
                            ToolCallUpdate::new(tool_call_id.clone())
                                .status(status)
                                .content(Some(content))
                                .raw_output(outcome.map(|outcome| outcome.raw_output.clone())),
                        ),
                    )?;
                    pending_calls.retain(|id| id != tool_call_id);
                }
            }
            Role::System => {}
        }
    }
    for tool_call_id in pending_calls {
        send_update(
            connection,
            &v2_session_id(&record.id),
            SessionUpdate::ToolCallUpdate(
                ToolCallUpdate::new(tool_call_id).status(ToolCallStatus::Failed),
            ),
        )?;
    }
    for pending in &record.pending_steering {
        let blocks =
            serde_json::from_value::<Vec<ContentBlock>>(Value::Array(pending.blocks.clone()))
                .unwrap_or_else(|_| message_content_to_v2_blocks(&pending.content));
        send_update(
            connection,
            &v2_session_id(&record.id),
            SessionUpdate::UserMessage(
                v2::UserMessage::new(pending.message_id.clone()).content(blocks),
            ),
        )?;
    }
    send_update(
        connection,
        &v2_session_id(&record.id),
        SessionUpdate::SessionInfoUpdate(v2::SessionInfoUpdate::new().title(record.title.clone())),
    )?;
    for compaction in &record.compactions {
        let status = match compaction.status.as_str() {
            "failed" => CompactionStatus::Failed,
            "cancelled" => CompactionStatus::Cancelled,
            "in_progress" => CompactionStatus::InProgress,
            _ => CompactionStatus::Completed,
        };
        send_update(
            connection,
            &v2_session_id(&record.id),
            SessionUpdate::CompactionUpdate(
                CompactionUpdate::new(compaction.id.clone()).status(status),
            ),
        )?;
    }
    send_update(
        connection,
        &v2_session_id(&record.id),
        SessionUpdate::UsageUpdate(
            v2::UsageUpdate::new()
                .used(record.context_used)
                .size(CONTEXT_WINDOW),
        ),
    )
}

fn message_id_for(session_id: &str, index: usize) -> String {
    format!("{session_id}-m{index}")
}

fn v2_session_id(session_id: &str) -> v2::SessionId {
    v2::SessionId::new(session_id.to_string())
}

fn message_content_to_v2_blocks(content: &MessageContent) -> Vec<ContentBlock> {
    match content {
        MessageContent::Text(text) => {
            vec![ContentBlock::Text(TextContent::new(text))]
        }
        MessageContent::Parts(parts) => parts
            .iter()
            .filter_map(|part| match part {
                ContentPart::Text { text } => Some(ContentBlock::Text(TextContent::new(text))),
                ContentPart::ImageUrl { image_url } => {
                    let data_url = image_url.url.strip_prefix("data:")?;
                    let (mime_type, data) = data_url.split_once(";base64,")?;
                    Some(ContentBlock::Image(v2::ImageContent::new(data, mime_type)))
                }
                ContentPart::File { file_data, .. } => {
                    let data_url = file_data.as_deref()?.strip_prefix("data:")?;
                    let (mime_type, data) = data_url.split_once(";base64,")?;
                    Some(ContentBlock::Image(v2::ImageContent::new(data, mime_type)))
                }
            })
            .collect(),
    }
}

/// The harness's slash commands: name and description. A skill may not take
/// one of these names.
const HARNESS_COMMANDS: &[(&str, &str)] = &[
    ("help", "Show available harness commands"),
    ("plan", "Enter read-only planning mode"),
    ("agent", "Enter agent mode"),
    ("model", "Show or select the model"),
    ("status", "Show session configuration"),
];

fn harness_commands() -> Vec<AvailableCommand> {
    HARNESS_COMMANDS
        .iter()
        .map(|(name, description)| AvailableCommand::Command(v2::Command::new(*name, *description)))
        .collect()
}

fn absolute_paths(paths: Vec<v2::AbsolutePath>) -> Vec<PathBuf> {
    paths
        .into_iter()
        .map(v2::AbsolutePath::into_inner)
        .collect()
}

fn v2_client_system_prompt(
    prompt: Option<&v2::SystemPrompt>,
) -> Result<Option<ClientSystemPrompt>, Error> {
    let Some(prompt) = prompt else {
        return Ok(None);
    };
    let mode = match &prompt.mode {
        v2::SystemPromptMode::Append => ClientPromptMode::Append,
        v2::SystemPromptMode::Override => ClientPromptMode::Override,
        mode => {
            return Err(Error::invalid_params().data(format!(
                "unsupported client system prompt mode {}; this agent supports append and override",
                serde_json::to_string(mode).unwrap_or_default()
            )));
        }
    };
    let text = prompt
        .content
        .iter()
        .map(|block| match block {
            ContentBlock::Text(text) => Ok(text.text.as_str()),
            _ => Err(Error::invalid_params().data("client system prompts may contain only text")),
        })
        .collect::<Result<Vec<_>, _>>()?
        .join("\n\n");
    Ok(Some(ClientSystemPrompt { mode, text }))
}

fn dsh_effort(effort: crate::config::ReasoningEffort) -> &'static str {
    match effort {
        crate::config::ReasoningEffort::None => "off",
        crate::config::ReasoningEffort::Low => "low",
        crate::config::ReasoningEffort::High => "high",
        crate::config::ReasoningEffort::Max => "max",
    }
}

struct V2PromptPayload {
    text: String,
    content: MessageContent,
    has_images: bool,
}

/// The generated title for a session whose first prompt invokes `skill`:
/// what the user wrote, or the skill's name, not the skill's text. Taken
/// from the payload before the skill is added to it.
fn skill_title(skill: Option<&crate::skills::Skill>, own: &V2PromptPayload) -> Option<String> {
    let skill = skill?;
    Some(if own.text.trim().is_empty() {
        skill.name.clone()
    } else {
        crate::session::title_from_text(&own.text)
    })
}

impl V2PromptPayload {
    /// Puts an invoked skill's instructions ahead of the user's own content.
    fn with_skill(mut self, skill: Option<&crate::skills::Skill>) -> Self {
        let Some(skill) = skill else {
            return self;
        };
        let skill_text = skill.prompt_text();
        self.text = if self.text.trim().is_empty() {
            skill_text.clone()
        } else {
            format!("{skill_text}\n\n{}", self.text)
        };
        self.content = match self.content {
            MessageContent::Text(_) => MessageContent::Text(self.text.clone()),
            MessageContent::Parts(mut parts) => {
                parts.insert(0, ContentPart::Text { text: skill_text });
                MessageContent::Parts(parts)
            }
        };
        self
    }
}

fn content_blocks_to_prompt(blocks: &[ContentBlock]) -> Result<V2PromptPayload, Error> {
    let mut text_parts = Vec::new();
    let mut content_parts = Vec::new();
    let mut has_images = false;
    for block in blocks {
        match block {
            ContentBlock::Text(text) => {
                text_parts.push(text.text.clone());
                content_parts.push(ContentPart::Text {
                    text: text.text.clone(),
                });
            }
            ContentBlock::ResourceLink(link) => {
                let text = format!("[resource: {} ({})]", link.name, link.uri);
                text_parts.push(text.clone());
                content_parts.push(ContentPart::Text { text });
            }
            ContentBlock::Resource(resource) => match &resource.resource {
                v2::EmbeddedResourceResource::TextResourceContents(text) => {
                    let text = format!("[embedded resource: {}]\n{}", text.uri, text.text);
                    text_parts.push(text.clone());
                    content_parts.push(ContentPart::Text { text });
                }
                v2::EmbeddedResourceResource::BlobResourceContents(blob) => {
                    let mime = blob
                        .mime_type
                        .as_ref()
                        .map(|mime| mime.as_ref())
                        .unwrap_or("application/octet-stream");
                    if mime.starts_with("image/") {
                        has_images = true;
                        content_parts.push(ContentPart::ImageUrl {
                            image_url: ImageUrl {
                                url: format!("data:{mime};base64,{}", blob.blob),
                                detail: None,
                            },
                        });
                    } else {
                        let text = format!(
                            "[embedded binary resource: {}, mime={}, {} base64 bytes]",
                            blob.uri,
                            mime,
                            blob.blob.len()
                        );
                        text_parts.push(text.clone());
                        content_parts.push(ContentPart::Text { text });
                    }
                }
                _ => {
                    let text = "[unsupported resource]".to_string();
                    text_parts.push(text.clone());
                    content_parts.push(ContentPart::Text { text });
                }
            },
            ContentBlock::Image(image) => {
                has_images = true;
                content_parts.push(ContentPart::ImageUrl {
                    image_url: ImageUrl {
                        url: format!("data:{};base64,{}", image.mime_type, image.data),
                        detail: None,
                    },
                });
            }
            ContentBlock::Audio(audio) => {
                let text = format!(
                    "[audio omitted: mime={}, {} base64 bytes]",
                    audio.mime_type,
                    audio.data.len()
                );
                text_parts.push(text.clone());
                content_parts.push(ContentPart::Text { text });
            }
            _ => {
                let text = "[unsupported content]".to_string();
                text_parts.push(text.clone());
                content_parts.push(ContentPart::Text { text });
            }
        }
    }
    let text = text_parts.join("\n\n");
    let content = if has_images {
        MessageContent::Parts(content_parts)
    } else {
        MessageContent::Text(text.clone())
    };
    Ok(V2PromptPayload {
        text,
        content,
        has_images,
    })
}

/// Checks a setup request's initial config options before anything is
/// created or changed: an option named twice or a value type this agent does
/// not support fails the request.
fn validate_initial_config(options: &[v2::InitialSessionConfigOption]) -> Result<(), Error> {
    reject_duplicate_config_ids(options.iter().map(|option| option.config_id.to_string()))?;
    for option in options {
        if let v2::SessionConfigOptionValue::Other(other) = &option.value {
            return Err(Error::invalid_params().data(format!(
                "unsupported config option value type {}",
                other.type_
            )));
        }
    }
    Ok(())
}

fn apply_config(
    record: &mut SessionRecord,
    config_id: &str,
    value: &v2::SessionConfigOptionValue,
    models: &[String],
) -> Result<(), Error> {
    match (config_id, value) {
        ("model", v2::SessionConfigOptionValue::Id { value })
            if models.iter().any(|model| model == value.0.as_ref()) =>
        {
            record.config.model = value.to_string();
            Ok(())
        }
        ("mode", v2::SessionConfigOptionValue::Id { value })
            if matches!(value.to_string().as_str(), "agent" | "plan") =>
        {
            record.config.mode = value.to_string();
            Ok(())
        }
        ("permission_mode", v2::SessionConfigOptionValue::Id { value }) => {
            record.config.permission_mode = value
                .to_string()
                .parse()
                .map_err(|()| Error::invalid_params().data("invalid permission policy"))?;
            Ok(())
        }
        ("reasoning_effort", v2::SessionConfigOptionValue::Id { value }) => {
            record.config.reasoning_effort = value
                .to_string()
                .parse()
                .map_err(|()| Error::invalid_params().data("invalid reasoning effort"))?;
            Ok(())
        }
        ("web_fetch" | "network", v2::SessionConfigOptionValue::Boolean { value }) => {
            record.config.network = *value;
            Ok(())
        }
        _ => Err(Error::invalid_params().data("unknown or invalid config option")),
    }
}

fn parse_plan(arguments: &Value) -> Result<Vec<PlanEntry>, Error> {
    let values = arguments
        .get("entries")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::invalid_params().data("update_plan requires entries"))?;
    values
        .iter()
        .map(|entry| {
            let content = entry
                .get("content")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::invalid_params().data("plan entry requires content"))?;
            let priority = match entry.get("priority").and_then(Value::as_str) {
                Some("high") => PlanEntryPriority::High,
                Some("low") => PlanEntryPriority::Low,
                _ => PlanEntryPriority::Medium,
            };
            let status = match entry.get("status").and_then(Value::as_str) {
                Some("in_progress") => PlanEntryStatus::InProgress,
                Some("completed") => PlanEntryStatus::Completed,
                Some("cancelled") => PlanEntryStatus::Cancelled,
                _ => PlanEntryStatus::Pending,
            };
            Ok(PlanEntry::new(content, priority, status))
        })
        .collect()
}

fn convert_mcp_server(
    server: &v2::McpServer,
) -> Result<agent_client_protocol::v1::schema::McpServer, Error> {
    use agent_client_protocol::v1::schema as v1;
    match server {
        v2::McpServer::Stdio(config) => Ok(v1::McpServer::Stdio(
            v1::McpServerStdio::new(&config.name, config.command.0.clone())
                .args(config.args.clone())
                .env(
                    config
                        .env
                        .iter()
                        .map(|env| v1::EnvVariable::new(&env.name, &env.value))
                        .collect(),
                ),
        )),
        v2::McpServer::Http(config) => Ok(v1::McpServer::Http(
            v1::McpServerHttp::new(&config.name, &config.url).headers(
                config
                    .headers
                    .iter()
                    .map(|header| v1::HttpHeader::new(&header.name, &header.value))
                    .collect(),
            ),
        )),
        // Requests to it are still sent as v2 `mcp/message`, over the v2
        // connection `attach_mcp` passes along.
        v2::McpServer::Acp(config) => Ok(v1::McpServer::Acp(v1::McpServerAcp::new(
            &config.name,
            config.server_id.0.clone(),
        ))),
        _ => Err(Error::invalid_params()
            .data("this v2 MCP transport is not supported by the pinned DSH runtime")),
    }
}

fn tool_kind(name: &str) -> v2::ToolKind {
    match name {
        "read_file" => v2::ToolKind::Read,
        "write_file" | "edit_file" => v2::ToolKind::Edit,
        "search_files" | "list_directory" => v2::ToolKind::Search,
        "run_command" => v2::ToolKind::Execute,
        "web_fetch" => v2::ToolKind::Fetch,
        _ => v2::ToolKind::Other,
    }
}

fn tool_title(name: &str, arguments: &Value) -> String {
    if name == "run_command" {
        return format!("run command {}", crate::tools::command_display(arguments));
    }
    arguments
        .get("path")
        .or_else(|| arguments.get("url"))
        .or_else(|| arguments.get("command"))
        .and_then(Value::as_str)
        .map_or_else(
            || name.replace('_', " "),
            |target| format!("{} {target}", name.replace('_', " ")),
        )
}

fn v2_usage(usage: TokenUsage) -> v2::Usage {
    v2::Usage::new(
        usage.total_tokens,
        usage.prompt_tokens,
        usage.completion_tokens,
    )
    .cached_read_tokens(Some(usage.prompt_cache_hit_tokens))
    .cached_write_tokens(Some(usage.prompt_cache_write_tokens))
    .thought_tokens((usage.reasoning_tokens > 0).then_some(usage.reasoning_tokens))
}

/// A completed v2 foreground turn's own usage. `usage_update` still carries
/// the session total, while this declares the scope the idle snapshot uses.
fn v2_turn_usage(session_usage: &TokenUsage, initial_usage: &TokenUsage) -> v2::Usage {
    v2_usage(session_usage.saturating_sub(initial_usage)).meta(Some(serde_json::Map::from_iter([
        ("mjolnir.dev/usage-scope".to_string(), json!("turn")),
    ])))
}

fn v2_error_from(error: Error) -> v2::Error {
    serde_json::to_value(error)
        .ok()
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_else(v2::Error::internal_error)
}

fn elicitation_text(value: &v2::ElicitationContentValue) -> String {
    match value {
        v2::ElicitationContentValue::String(value) => value.clone(),
        v2::ElicitationContentValue::Integer(value) => value.to_string(),
        v2::ElicitationContentValue::Number(value) => value.to_string(),
        v2::ElicitationContentValue::Boolean(value) => value.to_string(),
        v2::ElicitationContentValue::StringArray(values) => values.join(", "),
        _ => serde_json::to_string(value).unwrap_or_else(|_| "<value>".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usage(
        prompt: u64,
        completion: u64,
        hit: u64,
        miss: u64,
        write: u64,
        reasoning: u64,
    ) -> TokenUsage {
        TokenUsage {
            prompt_tokens: prompt,
            completion_tokens: completion,
            total_tokens: prompt.saturating_add(completion),
            prompt_cache_hit_tokens: hit,
            prompt_cache_miss_tokens: miss,
            prompt_cache_write_tokens: write,
            reasoning_tokens: reasoning,
        }
    }

    #[test]
    fn v2_turn_usage_reports_only_the_turn_delta_with_cache_and_scope() {
        let initial = usage(30, 12, 12, 14, 4, 4);
        let session = usage(39, 16, 14, 20, 5, 9);
        let turn = v2_turn_usage(&session, &initial);

        assert_eq!(turn.input_tokens, 9);
        assert_eq!(turn.output_tokens, 4);
        assert_eq!(turn.total_tokens, 13);
        assert_eq!(turn.cached_read_tokens, Some(2));
        assert_eq!(turn.cached_write_tokens, Some(1));
        assert_eq!(turn.thought_tokens, Some(5));
        assert_eq!(turn.input_tokens + turn.output_tokens, turn.total_tokens);
        assert_eq!(
            turn.meta
                .as_ref()
                .and_then(|meta| meta.get("mjolnir.dev/usage-scope"))
                .and_then(Value::as_str),
            Some("turn")
        );
    }

    #[test]
    fn v2_zero_usage_keeps_the_same_shape_as_v1() {
        let initial = usage(0, 0, 0, 0, 0, 0);
        let turn = v2_turn_usage(&initial, &initial);
        assert_eq!(turn.total_tokens, 0);
        assert_eq!(turn.cached_read_tokens, Some(0));
        assert_eq!(turn.cached_write_tokens, Some(0));
        assert_eq!(turn.thought_tokens, None);
    }
}
