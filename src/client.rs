//! HTTP client for the OpenCode API.
//!
//! [`OpenCode`] is intentionally stateless: each method builds and sends one
//! request without internal caching or hidden mutable state.

use crate::types::*;
use crate::{
    error::Result, Error, MessageId, PartId, PermissionId, ProjectId,
    ProviderId, PtyId, QuestionId, SessionId, WorkspaceId,
};
use eventsource_stream::Eventsource;
use futures_util::StreamExt;
use reqwest::{Method, RequestBuilder, StatusCode};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

/// Stateless OpenCode API client.
#[derive(Clone)]
pub struct OpenCode {
    base_url: String,
    client: reqwest::Client,
}

impl OpenCode {
    /// Creates a new API client for an OpenCode server base URL.
    pub fn new(base_url: impl Into<String>) -> Self {
        let base_url = base_url.into();
        let client = reqwest::Client::builder()
            .user_agent("opencode-rs/0.1.0")
            .build()
            .expect("Failed to create HTTP client");

        Self { base_url, client }
    }

    #[inline(always)]
    /// Returns the configured API base URL.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    #[inline]
    /// Builds a full endpoint URL from a relative API path.
    fn endpoint(&self, path: &str) -> String {
        let mut url = String::with_capacity(self.base_url.len() + path.len());
        url.push_str(self.base_url());
        url.push_str(path);
        url
    }

    #[inline]
    /// Creates a request builder for a method/path pair.
    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.client.request(method, self.endpoint(path))
    }

    #[inline]
    /// Adds common request context query parameters.
    fn with_context<'a>(
        &self,
        request: RequestBuilder,
        context: RequestContext<'a>,
    ) -> RequestBuilder {
        request.query(&context)
    }

    /// Sends a request and maps non-success responses to [`Error`].
    async fn send(&self, request: RequestBuilder) -> Result<reqwest::Response> {
        let response = request.send().await?;
        let status = response.status();

        if status.is_success() {
            return Ok(response);
        }

        let body = response.text().await.unwrap_or_default();
        Err(Self::map_http_error(status, body))
    }

    /// Sends a request and deserializes JSON response payload.
    async fn send_json<T>(&self, request: RequestBuilder) -> Result<T>
    where
        T: DeserializeOwned,
    {
        let response = self.send(request).await?;
        response.json::<T>().await.map_err(Into::into)
    }

    /// Sends a JSON request body and deserializes JSON response payload.
    async fn send_json_body<B, T>(
        &self,
        request: RequestBuilder,
        body: &B,
    ) -> Result<T>
    where
        B: Serialize + ?Sized,
        T: DeserializeOwned,
    {
        self.send_json(request.json(body)).await
    }

    /// Sends a request where the response body is intentionally ignored.
    async fn send_empty(&self, request: RequestBuilder) -> Result<()> {
        self.send(request).await?;
        Ok(())
    }

    /// Sends an SSE request and deserializes each event payload as JSON.
    async fn send_sse<T>(
        &self,
        request: RequestBuilder,
    ) -> Result<
        std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<T>> + Send>>,
    >
    where
        T: DeserializeOwned + Send + 'static,
    {
        let response = self
            .send(request.header(reqwest::header::ACCEPT, "text/event-stream"))
            .await?;

        let stream = response.bytes_stream().eventsource().map(|event_raw| {
            match event_raw {
                Ok(event) => serde_json::from_str::<T>(&event.data)
                    .map_err(|e| Error::Deserialization(e.to_string())),
                Err(e) => Err(Error::Sse(e.to_string())),
            }
        });

        Ok(Box::pin(stream))
    }

    /// Converts HTTP status + body into a crate-level [`Error`].
    fn map_http_error(status: StatusCode, body: String) -> Error {
        let message = Self::extract_error_message(&body)
            .or_else(|| {
                let trimmed = body.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed.to_string())
                }
            })
            .unwrap_or_else(|| status.to_string());

        match status {
            StatusCode::BAD_REQUEST => Error::BadRequest(message),
            StatusCode::UNAUTHORIZED => Error::Unauthorized(message),
            StatusCode::FORBIDDEN => Error::Forbidden(message),
            StatusCode::NOT_FOUND => Error::NotFound(message),
            StatusCode::INTERNAL_SERVER_ERROR => {
                Error::InternalServerError(message)
            }
            _ => Error::Api { message },
        }
    }

    /// Best-effort extraction of a readable error message from JSON payloads.
    fn extract_error_message(body: &str) -> Option<String> {
        let value = serde_json::from_str::<Value>(body).ok()?;

        value
            .get("message")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .or_else(|| {
                value
                    .get("error")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            })
    }

    /// Get health information about the OpenCode server.
    pub async fn health(&self) -> Result<HealthResponse> {
        self.send_json(self.request(Method::GET, "/global/health"))
            .await
    }

    /// Subscribe to global events from the OpenCode system.
    pub async fn events(&self) -> Result<GlobalEventStream> {
        self.send_sse(self.request(Method::GET, "/global/event"))
            .await
    }

    /// Get global configuration
    ///
    /// Retrieve the current global OpenCode configuration settings and preferences.
    ///
    /// Operation ID:
    /// - `global.config.get`
    ///
    /// Endpoint:
    /// - `GET "/global/config"`
    ///
    /// Responses:
    /// - `200`: Get global config info
    pub async fn global_config_get(&self) -> Result<Config> {
        self.send_json(self.request(Method::GET, "/global/config"))
            .await
    }

    /// Update global configuration
    ///
    /// Update global OpenCode configuration settings and preferences.
    ///
    /// Operation ID:
    /// - `global.config.update`
    ///
    /// Endpoint:
    /// - `PATCH "/global/config"`
    ///
    /// Responses:
    /// - `200`: Successfully updated global config
    pub async fn global_config_update<B>(&self, body: &B) -> Result<Config>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(self.request(Method::PATCH, "/global/config"), body)
            .await
    }

    /// Dispose instance
    ///
    /// Clean up and dispose all OpenCode instances, releasing all resources.
    ///
    /// Operation ID:
    /// - `global.dispose`
    ///
    /// Endpoint:
    /// - `POST "/global/dispose"`
    ///
    /// Responses:
    /// - `200`: Global disposed
    pub async fn global_dispose(&self) -> Result<bool> {
        self.send_json(self.request(Method::POST, "/global/dispose"))
            .await
    }

    /// Set auth credentials
    ///
    /// Set authentication credentials
    ///
    /// Operation ID:
    /// - `auth.set`
    ///
    /// Endpoint:
    /// - `PUT "/auth/{providerID}"`
    ///
    /// Responses:
    /// - `200`: Successfully set authentication credentials
    pub async fn auth_set<B>(
        &self,
        provider_id: &ProviderId,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.request(
                Method::PUT,
                &format!("/auth/{}", provider_id.as_str()),
            ),
            body,
        )
        .await
    }

    /// Remove auth credentials
    ///
    /// Remove authentication credentials
    ///
    /// Operation ID:
    /// - `auth.remove`
    ///
    /// Endpoint:
    /// - `DELETE "/auth/{providerID}"`
    ///
    /// Responses:
    /// - `200`: Successfully removed authentication credentials
    pub async fn auth_remove(&self, provider_id: &ProviderId) -> Result<bool> {
        self.send_json(self.request(
            Method::DELETE,
            &format!("/auth/{}", provider_id.as_str()),
        ))
        .await
    }

    /// List all projects
    ///
    /// Get a list of projects that have been opened with OpenCode.
    ///
    /// Operation ID:
    /// - `project.list`
    ///
    /// Endpoint:
    /// - `GET "/project"`
    ///
    /// Responses:
    /// - `200`: List of projects
    pub async fn project_list(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<Project>> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/project"), context),
        )
        .await
    }

    /// Get current project
    ///
    /// Retrieve the currently active project that OpenCode is working with.
    ///
    /// Operation ID:
    /// - `project.current`
    ///
    /// Endpoint:
    /// - `GET "/project/current"`
    ///
    /// Responses:
    /// - `200`: Current project information
    pub async fn project_current(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Project> {
        self.send_json(self.with_context(
            self.request(Method::GET, "/project/current"),
            context,
        ))
        .await
    }

    /// Initialize git repository
    ///
    /// Create a git repository for the current project and return the refreshed project info.
    ///
    /// Operation ID:
    /// - `project.initGit`
    ///
    /// Endpoint:
    /// - `POST "/project/git/init"`
    ///
    /// Responses:
    /// - `200`: Project information after git initialization
    pub async fn project_init_git(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Project> {
        self.send_json(self.with_context(
            self.request(Method::POST, "/project/git/init"),
            context,
        ))
        .await
    }

    /// Update project
    ///
    /// Update project properties such as name, icon, and commands.
    ///
    /// Operation ID:
    /// - `project.update`
    ///
    /// Endpoint:
    /// - `PATCH "/project/{projectID}"`
    ///
    /// Responses:
    /// - `200`: Updated project information
    pub async fn project_update<B>(
        &self,
        context: RequestContext<'_>,
        project_id: &ProjectId,
        body: &B,
    ) -> Result<Project>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::PATCH,
                    &format!("/project/{}", project_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// List PTY sessions
    ///
    /// Get a list of all active pseudo-terminal (PTY) sessions managed by OpenCode.
    ///
    /// Operation ID:
    /// - `pty.list`
    ///
    /// Endpoint:
    /// - `GET "/pty"`
    ///
    /// Responses:
    /// - `200`: List of sessions
    pub async fn pty_list(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<Pty>> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/pty"), context),
        )
        .await
    }

    /// Create PTY session
    ///
    /// Create a new pseudo-terminal (PTY) session for running shell commands and processes.
    ///
    /// Operation ID:
    /// - `pty.create`
    ///
    /// Endpoint:
    /// - `POST "/pty"`
    ///
    /// Responses:
    /// - `200`: Created session
    pub async fn pty_create<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<Pty>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(self.request(Method::POST, "/pty"), context),
            body,
        )
        .await
    }

    /// Get PTY session
    ///
    /// Retrieve detailed information about a specific pseudo-terminal (PTY) session.
    ///
    /// Operation ID:
    /// - `pty.get`
    ///
    /// Endpoint:
    /// - `GET "/pty/{ptyID}"`
    ///
    /// Responses:
    /// - `200`: Session info
    pub async fn pty_get(
        &self,
        context: RequestContext<'_>,
        pty_id: &PtyId,
    ) -> Result<Pty> {
        self.send_json(self.with_context(
            self.request(Method::GET, &format!("/pty/{}", pty_id.as_str())),
            context,
        ))
        .await
    }

    /// Update PTY session
    ///
    /// Update properties of an existing pseudo-terminal (PTY) session.
    ///
    /// Operation ID:
    /// - `pty.update`
    ///
    /// Endpoint:
    /// - `PUT "/pty/{ptyID}"`
    ///
    /// Responses:
    /// - `200`: Updated session
    pub async fn pty_update<B>(
        &self,
        context: RequestContext<'_>,
        pty_id: &PtyId,
        body: &B,
    ) -> Result<Pty>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(Method::PUT, &format!("/pty/{}", pty_id.as_str())),
                context,
            ),
            body,
        )
        .await
    }

    /// Remove PTY session
    ///
    /// Remove and terminate a specific pseudo-terminal (PTY) session.
    ///
    /// Operation ID:
    /// - `pty.remove`
    ///
    /// Endpoint:
    /// - `DELETE "/pty/{ptyID}"`
    ///
    /// Responses:
    /// - `200`: Session removed
    pub async fn pty_remove(
        &self,
        context: RequestContext<'_>,
        pty_id: &PtyId,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(Method::DELETE, &format!("/pty/{}", pty_id.as_str())),
            context,
        ))
        .await
    }

    /// Connect to PTY session
    ///
    /// Establish a WebSocket connection to interact with a pseudo-terminal (PTY) session in real-time.
    ///
    /// Operation ID:
    /// - `pty.connect`
    ///
    /// Endpoint:
    /// - `GET "/pty/{ptyID}/connect"`
    ///
    /// Responses:
    /// - `200`: Connected session
    pub async fn pty_connect(
        &self,
        context: RequestContext<'_>,
        pty_id: &PtyId,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(
                Method::GET,
                &format!("/pty/{}/connect", pty_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// Get configuration
    ///
    /// Retrieve the current OpenCode configuration settings and preferences.
    ///
    /// Operation ID:
    /// - `config.get`
    ///
    /// Endpoint:
    /// - `GET "/config"`
    ///
    /// Responses:
    /// - `200`: Get config info
    pub async fn config_get(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Config> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/config"), context),
        )
        .await
    }

    /// Update configuration
    ///
    /// Update OpenCode configuration settings and preferences.
    ///
    /// Operation ID:
    /// - `config.update`
    ///
    /// Endpoint:
    /// - `PATCH "/config"`
    ///
    /// Responses:
    /// - `200`: Successfully updated config
    pub async fn config_update<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<Config>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(self.request(Method::PATCH, "/config"), context),
            body,
        )
        .await
    }

    /// List config providers
    ///
    /// Get a list of all configured AI providers and their default models.
    ///
    /// Operation ID:
    /// - `config.providers`
    ///
    /// Endpoint:
    /// - `GET "/config/providers"`
    ///
    /// Responses:
    /// - `200`: List of providers
    pub async fn config_providers(
        &self,
        context: RequestContext<'_>,
    ) -> Result<ConfigProvidersResponse> {
        self.send_json(self.with_context(
            self.request(Method::GET, "/config/providers"),
            context,
        ))
        .await
    }

    /// List tool IDs
    ///
    /// Get a list of all available tool IDs, including both built-in tools and dynamically registered tools.
    ///
    /// Operation ID:
    /// - `tool.ids`
    ///
    /// Endpoint:
    /// - `GET "/experimental/tool/ids"`
    ///
    /// Responses:
    /// - `200`: Tool IDs
    pub async fn tool_ids(
        &self,
        context: RequestContext<'_>,
    ) -> Result<ToolIds> {
        self.send_json(self.with_context(
            self.request(Method::GET, "/experimental/tool/ids"),
            context,
        ))
        .await
    }

    /// List tools
    ///
    /// Get a list of available tools with their JSON schema parameters for a specific provider and model combination.
    ///
    /// Operation ID:
    /// - `tool.list`
    ///
    /// Endpoint:
    /// - `GET "/experimental/tool"`
    ///
    /// Responses:
    /// - `200`: Tools
    pub async fn tool_list(
        &self,
        context: RequestContext<'_>,
        provider: &str,
        model: &str,
    ) -> Result<ToolList> {
        #[derive(Serialize)]
        struct Query<'a> {
            #[serde(flatten)]
            context: RequestContext<'a>,
            provider: &'a str,
            model: &'a str,
        }

        let query = Query {
            context,
            provider,
            model,
        };

        self.send_json(
            self.request(Method::GET, "/experimental/tool")
                .query(&query),
        )
        .await
    }

    /// Create workspace
    ///
    /// Create a workspace for the current project.
    ///
    /// Operation ID:
    /// - `experimental.workspace.create`
    ///
    /// Endpoint:
    /// - `POST "/experimental/workspace"`
    ///
    /// Responses:
    /// - `200`: Workspace created
    pub async fn experimental_workspace_create<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<Workspace>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(Method::POST, "/experimental/workspace"),
                context,
            ),
            body,
        )
        .await
    }

    /// List workspaces
    ///
    /// List all workspaces.
    ///
    /// Operation ID:
    /// - `experimental.workspace.list`
    ///
    /// Endpoint:
    /// - `GET "/experimental/workspace"`
    ///
    /// Responses:
    /// - `200`: Workspaces
    pub async fn experimental_workspace_list(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<Workspace>> {
        self.send_json(self.with_context(
            self.request(Method::GET, "/experimental/workspace"),
            context,
        ))
        .await
    }

    /// Remove workspace
    ///
    /// Remove an existing workspace.
    ///
    /// Operation ID:
    /// - `experimental.workspace.remove`
    ///
    /// Endpoint:
    /// - `DELETE "/experimental/workspace/{id}"`
    ///
    /// Responses:
    /// - `200`: Workspace removed
    pub async fn experimental_workspace_remove(
        &self,
        context: RequestContext<'_>,
        workspace_id: &WorkspaceId,
    ) -> Result<Workspace> {
        self.send_json(self.with_context(
            self.request(
                Method::DELETE,
                &format!("/experimental/workspace/{}", workspace_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// Create worktree
    ///
    /// Create a new git worktree for the current project and run any configured startup scripts.
    ///
    /// Operation ID:
    /// - `worktree.create`
    ///
    /// Endpoint:
    /// - `POST "/experimental/worktree"`
    ///
    /// Responses:
    /// - `200`: Worktree created
    pub async fn worktree_create(
        &self,
        context: RequestContext<'_>,
        body: &WorktreeCreateInput,
    ) -> Result<Worktree> {
        self.send_json_body(
            self.with_context(
                self.request(Method::POST, "/experimental/worktree"),
                context,
            ),
            body,
        )
        .await
    }

    /// List worktrees
    ///
    /// List all sandbox worktrees for the current project.
    ///
    /// Operation ID:
    /// - `worktree.list`
    ///
    /// Endpoint:
    /// - `GET "/experimental/worktree"`
    ///
    /// Responses:
    /// - `200`: List of worktree directories
    pub async fn worktree_list(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<String>> {
        self.send_json(self.with_context(
            self.request(Method::GET, "/experimental/worktree"),
            context,
        ))
        .await
    }

    /// Remove worktree
    ///
    /// Remove a git worktree and delete its branch.
    ///
    /// Operation ID:
    /// - `worktree.remove`
    ///
    /// Endpoint:
    /// - `DELETE "/experimental/worktree"`
    ///
    /// Responses:
    /// - `200`: Worktree removed
    pub async fn worktree_remove(
        &self,
        context: RequestContext<'_>,
        body: &WorktreeRemoveInput,
    ) -> Result<bool> {
        self.send_json_body(
            self.with_context(
                self.request(Method::DELETE, "/experimental/worktree"),
                context,
            ),
            body,
        )
        .await
    }

    /// Reset worktree
    ///
    /// Reset a worktree branch to the primary default branch.
    ///
    /// Operation ID:
    /// - `worktree.reset`
    ///
    /// Endpoint:
    /// - `POST "/experimental/worktree/reset"`
    ///
    /// Responses:
    /// - `200`: Worktree reset
    pub async fn worktree_reset(
        &self,
        context: RequestContext<'_>,
        body: &WorktreeResetInput,
    ) -> Result<bool> {
        self.send_json_body(
            self.with_context(
                self.request(Method::POST, "/experimental/worktree/reset"),
                context,
            ),
            body,
        )
        .await
    }

    /// List sessions
    ///
    /// Get a list of all OpenCode sessions across projects, sorted by most recently updated. Archived sessions are excluded by default.
    ///
    /// Operation ID:
    /// - `experimental.session.list`
    ///
    /// Endpoint:
    /// - `GET "/experimental/session"`
    ///
    /// Responses:
    /// - `200`: List of sessions
    pub async fn experimental_session_list(
        &self,
        context: RequestContext<'_>,
        roots: Option<bool>,
        start: Option<u64>,
        cursor: Option<u64>,
        search: Option<&str>,
        limit: Option<u64>,
        archived: Option<bool>,
    ) -> Result<Vec<GlobalSession>> {
        #[derive(Serialize)]
        struct Query<'a> {
            #[serde(flatten)]
            context: RequestContext<'a>,
            #[serde(skip_serializing_if = "Option::is_none")]
            roots: Option<bool>,
            #[serde(skip_serializing_if = "Option::is_none")]
            start: Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            cursor: Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            search: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            limit: Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            archived: Option<bool>,
        }

        let query = Query {
            context,
            roots,
            start,
            cursor,
            search,
            limit,
            archived,
        };

        self.send_json(
            self.request(Method::GET, "/experimental/session")
                .query(&query),
        )
        .await
    }

    /// Get MCP resources
    ///
    /// Get all available MCP resources from connected servers. Optionally filter by name.
    ///
    /// Operation ID:
    /// - `experimental.resource.list`
    ///
    /// Endpoint:
    /// - `GET "/experimental/resource"`
    ///
    /// Responses:
    /// - `200`: MCP resources
    pub async fn experimental_resource_list(
        &self,
        context: RequestContext<'_>,
    ) -> Result<McpResources> {
        self.send_json(self.with_context(
            self.request(Method::GET, "/experimental/resource"),
            context,
        ))
        .await
    }

    /// List sessions
    ///
    /// Get a list of all OpenCode sessions, sorted by most recently updated.
    ///
    /// Operation ID:
    /// - `session.list`
    ///
    /// Endpoint:
    /// - `GET "/session"`
    ///
    /// Responses:
    /// - `200`: List of sessions
    pub async fn session_list(
        &self,
        context: RequestContext<'_>,
        roots: Option<bool>,
        start: Option<u64>,
        search: Option<&str>,
        limit: Option<u64>,
    ) -> Result<Vec<Session>> {
        #[derive(Serialize)]
        struct Query<'a> {
            #[serde(flatten)]
            context: RequestContext<'a>,
            #[serde(skip_serializing_if = "Option::is_none")]
            roots: Option<bool>,
            #[serde(skip_serializing_if = "Option::is_none")]
            start: Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            search: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            limit: Option<u64>,
        }

        let query = Query {
            context,
            roots,
            start,
            search,
            limit,
        };

        self.send_json(self.request(Method::GET, "/session").query(&query))
            .await
    }

    /// Create session
    ///
    /// Create a new OpenCode session for interacting with AI assistants and managing conversations.
    ///
    /// Operation ID:
    /// - `session.create`
    ///
    /// Endpoint:
    /// - `POST "/session"`
    ///
    /// Responses:
    /// - `200`: Successfully created session
    pub async fn session_create<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<Session>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(self.request(Method::POST, "/session"), context),
            body,
        )
        .await
    }

    /// Get session status
    ///
    /// Retrieve the current status of all sessions, including active, idle, and completed states.
    ///
    /// Operation ID:
    /// - `session.status`
    ///
    /// Endpoint:
    /// - `GET "/session/status"`
    ///
    /// Responses:
    /// - `200`: Get session status
    pub async fn session_status(
        &self,
        context: RequestContext<'_>,
    ) -> Result<SessionStatusMap> {
        self.send_json(self.with_context(
            self.request(Method::GET, "/session/status"),
            context,
        ))
        .await
    }

    /// Get session
    ///
    /// Retrieve detailed information about a specific OpenCode session.
    ///
    /// Operation ID:
    /// - `session.get`
    ///
    /// Endpoint:
    /// - `GET "/session/{sessionID}"`
    ///
    /// Responses:
    /// - `200`: Get session
    pub async fn session_get(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
    ) -> Result<Session> {
        self.send_json(self.with_context(
            self.request(
                Method::GET,
                &format!("/session/{}", session_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// Delete session
    ///
    /// Delete a session and permanently remove all associated data, including messages and history.
    ///
    /// Operation ID:
    /// - `session.delete`
    ///
    /// Endpoint:
    /// - `DELETE "/session/{sessionID}"`
    ///
    /// Responses:
    /// - `200`: Successfully deleted session
    pub async fn session_delete(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(
                Method::DELETE,
                &format!("/session/{}", session_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// Update session
    ///
    /// Update properties of an existing session, such as title or other metadata.
    ///
    /// Operation ID:
    /// - `session.update`
    ///
    /// Endpoint:
    /// - `PATCH "/session/{sessionID}"`
    ///
    /// Responses:
    /// - `200`: Successfully updated session
    pub async fn session_update<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        body: &B,
    ) -> Result<Session>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::PATCH,
                    &format!("/session/{}", session_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Get session children
    ///
    /// Retrieve all child sessions that were forked from the specified parent session.
    ///
    /// Operation ID:
    /// - `session.children`
    ///
    /// Endpoint:
    /// - `GET "/session/{sessionID}/children"`
    ///
    /// Responses:
    /// - `200`: List of children
    pub async fn session_children(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
    ) -> Result<Vec<Session>> {
        self.send_json(self.with_context(
            self.request(
                Method::GET,
                &format!("/session/{}/children", session_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// Get session todos
    ///
    /// Retrieve the todo list associated with a specific session, showing tasks and action items.
    ///
    /// Operation ID:
    /// - `session.todo`
    ///
    /// Endpoint:
    /// - `GET "/session/{sessionID}/todo"`
    ///
    /// Responses:
    /// - `200`: Todo list
    pub async fn session_todo(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
    ) -> Result<Vec<Todo>> {
        self.send_json(self.with_context(
            self.request(
                Method::GET,
                &format!("/session/{}/todo", session_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// Initialize session
    ///
    /// Analyze the current application and create an AGENTS.md file with project-specific agent configurations.
    ///
    /// Operation ID:
    /// - `session.init`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/init"`
    ///
    /// Responses:
    /// - `200`: 200
    pub async fn session_init<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/session/{}/init", session_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Fork session
    ///
    /// Create a new session by forking an existing session at a specific message point.
    ///
    /// Operation ID:
    /// - `session.fork`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/fork"`
    ///
    /// Responses:
    /// - `200`: 200
    pub async fn session_fork<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        body: &B,
    ) -> Result<Session>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/session/{}/fork", session_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Abort session
    ///
    /// Abort an active session and stop any ongoing AI processing or command execution.
    ///
    /// Operation ID:
    /// - `session.abort`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/abort"`
    ///
    /// Responses:
    /// - `200`: Aborted session
    pub async fn session_abort(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(
                Method::POST,
                &format!("/session/{}/abort", session_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// Share session
    ///
    /// Create a shareable link for a session, allowing others to view the conversation.
    ///
    /// Operation ID:
    /// - `session.share`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/share"`
    ///
    /// Responses:
    /// - `200`: Successfully shared session
    pub async fn session_share(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
    ) -> Result<Session> {
        self.send_json(self.with_context(
            self.request(
                Method::POST,
                &format!("/session/{}/share", session_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// Unshare session
    ///
    /// Remove the shareable link for a session, making it private again.
    ///
    /// Operation ID:
    /// - `session.unshare`
    ///
    /// Endpoint:
    /// - `DELETE "/session/{sessionID}/share"`
    ///
    /// Responses:
    /// - `200`: Successfully unshared session
    pub async fn session_unshare(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
    ) -> Result<Session> {
        self.send_json(self.with_context(
            self.request(
                Method::DELETE,
                &format!("/session/{}/share", session_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// Get message diff
    ///
    /// Get the file changes (diff) that resulted from a specific user message in the session.
    ///
    /// Operation ID:
    /// - `session.diff`
    ///
    /// Endpoint:
    /// - `GET "/session/{sessionID}/diff"`
    ///
    /// Responses:
    /// - `200`: Successfully retrieved diff
    pub async fn session_diff(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        message_id: Option<&MessageId>,
    ) -> Result<Vec<FileDiff>> {
        #[derive(Serialize)]
        struct Query<'a> {
            #[serde(flatten)]
            context: RequestContext<'a>,
            #[serde(
                rename = "messageID",
                skip_serializing_if = "Option::is_none"
            )]
            message_id: Option<&'a MessageId>,
        }

        let query = Query {
            context,
            message_id,
        };

        self.send_json(
            self.request(
                Method::GET,
                &format!("/session/{}/diff", session_id.as_str()),
            )
            .query(&query),
        )
        .await
    }

    /// Summarize session
    ///
    /// Generate a concise summary of the session using AI compaction to preserve key information.
    ///
    /// Operation ID:
    /// - `session.summarize`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/summarize"`
    ///
    /// Responses:
    /// - `200`: Summarized session
    pub async fn session_summarize<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/session/{}/summarize", session_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Get session messages
    ///
    /// Retrieve all messages in a session, including user prompts and AI responses.
    ///
    /// Operation ID:
    /// - `session.messages`
    ///
    /// Endpoint:
    /// - `GET "/session/{sessionID}/message"`
    ///
    /// Responses:
    /// - `200`: List of messages
    pub async fn session_messages(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        limit: Option<u64>,
        before: Option<&MessageId>,
    ) -> Result<Vec<MessageWithParts>> {
        #[derive(Serialize)]
        struct Query<'a> {
            #[serde(flatten)]
            context: RequestContext<'a>,
            #[serde(skip_serializing_if = "Option::is_none")]
            limit: Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            before: Option<&'a MessageId>,
        }

        let query = Query {
            context,
            limit,
            before,
        };

        self.send_json(
            self.request(
                Method::GET,
                &format!("/session/{}/message", session_id.as_str()),
            )
            .query(&query),
        )
        .await
    }

    /// Send message
    ///
    /// Create and send a new message to a session, streaming the AI response.
    ///
    /// Operation ID:
    /// - `session.prompt`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/message"`
    ///
    /// Responses:
    /// - `200`: Created message
    pub async fn session_prompt<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        body: &B,
    ) -> Result<AssistantMessageWithParts>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/session/{}/message", session_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Get message
    ///
    /// Retrieve a specific message from a session by its message ID.
    ///
    /// Operation ID:
    /// - `session.message`
    ///
    /// Endpoint:
    /// - `GET "/session/{sessionID}/message/{messageID}"`
    ///
    /// Responses:
    /// - `200`: Message
    pub async fn session_message(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        message_id: &MessageId,
    ) -> Result<MessageWithParts> {
        self.send_json(self.with_context(
            self.request(
                Method::GET,
                &format!(
                    "/session/{}/message/{}",
                    session_id.as_str(),
                    message_id.as_str()
                ),
            ),
            context,
        ))
        .await
    }

    /// Delete message
    ///
    /// Permanently delete a specific message (and all of its parts) from a session. This does not revert any file changes that may have been made while processing the message.
    ///
    /// Operation ID:
    /// - `session.deleteMessage`
    ///
    /// Endpoint:
    /// - `DELETE "/session/{sessionID}/message/{messageID}"`
    ///
    /// Responses:
    /// - `200`: Successfully deleted message
    pub async fn session_delete_message(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        message_id: &MessageId,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(
                Method::DELETE,
                &format!(
                    "/session/{}/message/{}",
                    session_id.as_str(),
                    message_id.as_str()
                ),
            ),
            context,
        ))
        .await
    }

    /// part.delete
    ///
    /// Delete a part from a message
    ///
    /// Operation ID:
    /// - `part.delete`
    ///
    /// Endpoint:
    /// - `DELETE "/session/{sessionID}/message/{messageID}/part/{partID}"`
    ///
    /// Responses:
    /// - `200`: Successfully deleted part
    pub async fn part_delete(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        message_id: &MessageId,
        part_id: &PartId,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(
                Method::DELETE,
                &format!(
                    "/session/{}/message/{}/part/{}",
                    session_id.as_str(),
                    message_id.as_str(),
                    part_id.as_str()
                ),
            ),
            context,
        ))
        .await
    }

    /// part.update
    ///
    /// Update a part in a message
    ///
    /// Operation ID:
    /// - `part.update`
    ///
    /// Endpoint:
    /// - `PATCH "/session/{sessionID}/message/{messageID}/part/{partID}"`
    ///
    /// Responses:
    /// - `200`: Successfully updated part
    pub async fn part_update<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        message_id: &MessageId,
        part_id: &PartId,
        body: &B,
    ) -> Result<Part>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::PATCH,
                    &format!(
                        "/session/{}/message/{}/part/{}",
                        session_id.as_str(),
                        message_id.as_str(),
                        part_id.as_str()
                    ),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Send async message
    ///
    /// Create and send a new message to a session asynchronously, starting the session if needed and returning immediately.
    ///
    /// Operation ID:
    /// - `session.prompt_async`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/prompt_async"`
    ///
    /// Responses:
    /// - `200`: Success
    pub async fn session_prompt_async<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        body: &B,
    ) -> Result<()>
    where
        B: Serialize + ?Sized,
    {
        self.send_empty(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/session/{}/prompt_async", session_id.as_str()),
                ),
                context,
            )
            .json(body),
        )
        .await
    }

    /// Send command
    ///
    /// Send a new command to a session for execution by the AI assistant.
    ///
    /// Operation ID:
    /// - `session.command`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/command"`
    ///
    /// Responses:
    /// - `200`: Created message
    pub async fn session_command<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        body: &B,
    ) -> Result<AssistantMessageWithParts>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/session/{}/command", session_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Run shell command
    ///
    /// Execute a shell command within the session context and return the AI's response.
    ///
    /// Operation ID:
    /// - `session.shell`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/shell"`
    ///
    /// Responses:
    /// - `200`: Created message
    pub async fn session_shell<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        body: &B,
    ) -> Result<AssistantMessage>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/session/{}/shell", session_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Revert message
    ///
    /// Revert a specific message in a session, undoing its effects and restoring the previous state.
    ///
    /// Operation ID:
    /// - `session.revert`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/revert"`
    ///
    /// Responses:
    /// - `200`: Updated session
    pub async fn session_revert<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        body: &B,
    ) -> Result<Session>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/session/{}/revert", session_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Restore reverted messages
    ///
    /// Restore all previously reverted messages in a session.
    ///
    /// Operation ID:
    /// - `session.unrevert`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/unrevert"`
    ///
    /// Responses:
    /// - `200`: Updated session
    pub async fn session_unrevert(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
    ) -> Result<Session> {
        self.send_json(self.with_context(
            self.request(
                Method::POST,
                &format!("/session/{}/unrevert", session_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// Respond to permission
    ///
    /// Approve or deny a permission request from the AI assistant.
    ///
    /// Operation ID:
    /// - `permission.respond`
    ///
    /// Endpoint:
    /// - `POST "/session/{sessionID}/permissions/{permissionID}"`
    ///
    /// Responses:
    /// - `200`: Permission processed successfully
    pub async fn permission_respond<B>(
        &self,
        context: RequestContext<'_>,
        session_id: &SessionId,
        permission_id: &PermissionId,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!(
                        "/session/{}/permissions/{}",
                        session_id.as_str(),
                        permission_id.as_str()
                    ),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Respond to permission request
    ///
    /// Approve or deny a permission request from the AI assistant.
    ///
    /// Operation ID:
    /// - `permission.reply`
    ///
    /// Endpoint:
    /// - `POST "/permission/{requestID}/reply"`
    ///
    /// Responses:
    /// - `200`: Permission processed successfully
    pub async fn permission_reply<B>(
        &self,
        context: RequestContext<'_>,
        request_id: &PermissionId,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/permission/{}/reply", request_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// List pending permissions
    ///
    /// Get all pending permission requests across all sessions.
    ///
    /// Operation ID:
    /// - `permission.list`
    ///
    /// Endpoint:
    /// - `GET "/permission"`
    ///
    /// Responses:
    /// - `200`: List of pending permissions
    pub async fn permission_list(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<PermissionRequest>> {
        self.send_json(
            self.with_context(
                self.request(Method::GET, "/permission"),
                context,
            ),
        )
        .await
    }

    /// List pending questions
    ///
    /// Get all pending question requests across all sessions.
    ///
    /// Operation ID:
    /// - `question.list`
    ///
    /// Endpoint:
    /// - `GET "/question"`
    ///
    /// Responses:
    /// - `200`: List of pending questions
    pub async fn question_list(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<QuestionRequest>> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/question"), context),
        )
        .await
    }

    /// Reply to question request
    ///
    /// Provide answers to a question request from the AI assistant.
    ///
    /// Operation ID:
    /// - `question.reply`
    ///
    /// Endpoint:
    /// - `POST "/question/{requestID}/reply"`
    ///
    /// Responses:
    /// - `200`: Question answered successfully
    pub async fn question_reply<B>(
        &self,
        context: RequestContext<'_>,
        request_id: &QuestionId,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/question/{}/reply", request_id.as_str()),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Reject question request
    ///
    /// Reject a question request from the AI assistant.
    ///
    /// Operation ID:
    /// - `question.reject`
    ///
    /// Endpoint:
    /// - `POST "/question/{requestID}/reject"`
    ///
    /// Responses:
    /// - `200`: Question rejected successfully
    pub async fn question_reject(
        &self,
        context: RequestContext<'_>,
        request_id: &QuestionId,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(
                Method::POST,
                &format!("/question/{}/reject", request_id.as_str()),
            ),
            context,
        ))
        .await
    }

    /// List providers
    ///
    /// Get a list of all available AI providers, including both available and connected ones.
    ///
    /// Operation ID:
    /// - `provider.list`
    ///
    /// Endpoint:
    /// - `GET "/provider"`
    ///
    /// Responses:
    /// - `200`: List of providers
    pub async fn provider_list(
        &self,
        context: RequestContext<'_>,
    ) -> Result<ProviderListResponse> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/provider"), context),
        )
        .await
    }

    /// Get provider auth methods
    ///
    /// Retrieve available authentication methods for all AI providers.
    ///
    /// Operation ID:
    /// - `provider.auth`
    ///
    /// Endpoint:
    /// - `GET "/provider/auth"`
    ///
    /// Responses:
    /// - `200`: Provider auth methods
    pub async fn provider_auth(
        &self,
        context: RequestContext<'_>,
    ) -> Result<ProviderAuthResponse> {
        self.send_json(
            self.with_context(
                self.request(Method::GET, "/provider/auth"),
                context,
            ),
        )
        .await
    }

    /// OAuth authorize
    ///
    /// Initiate OAuth authorization for a specific AI provider to get an authorization URL.
    ///
    /// Operation ID:
    /// - `provider.oauth.authorize`
    ///
    /// Endpoint:
    /// - `POST "/provider/{providerID}/oauth/authorize"`
    ///
    /// Responses:
    /// - `200`: Authorization URL and method
    pub async fn provider_oauth_authorize<B>(
        &self,
        context: RequestContext<'_>,
        provider_id: &ProviderId,
        body: &B,
    ) -> Result<ProviderAuthAuthorization>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!(
                        "/provider/{}/oauth/authorize",
                        provider_id.as_str()
                    ),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// OAuth callback
    ///
    /// Handle the OAuth callback from a provider after user authorization.
    ///
    /// Operation ID:
    /// - `provider.oauth.callback`
    ///
    /// Endpoint:
    /// - `POST "/provider/{providerID}/oauth/callback"`
    ///
    /// Responses:
    /// - `200`: OAuth callback processed successfully
    pub async fn provider_oauth_callback<B>(
        &self,
        context: RequestContext<'_>,
        provider_id: &ProviderId,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!(
                        "/provider/{}/oauth/callback",
                        provider_id.as_str()
                    ),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Find text
    ///
    /// Search for text patterns across files in the project using ripgrep.
    ///
    /// Operation ID:
    /// - `find.text`
    ///
    /// Endpoint:
    /// - `GET "/find"`
    ///
    /// Responses:
    /// - `200`: Matches
    pub async fn find_text(
        &self,
        context: RequestContext<'_>,
        pattern: &str,
    ) -> Result<FindTextResults> {
        #[derive(Serialize)]
        struct Query<'a> {
            #[serde(flatten)]
            context: RequestContext<'a>,
            pattern: &'a str,
        }

        let query = Query { context, pattern };

        self.send_json(self.request(Method::GET, "/find").query(&query))
            .await
    }

    /// Find files
    ///
    /// Search for files or directories by name or pattern in the project directory.
    ///
    /// Operation ID:
    /// - `find.files`
    ///
    /// Endpoint:
    /// - `GET "/find/file"`
    ///
    /// Responses:
    /// - `200`: File paths
    pub async fn find_files(
        &self,
        context: RequestContext<'_>,
        query: &str,
        dirs: Option<bool>,
        file_type: Option<&str>,
        limit: Option<u64>,
    ) -> Result<Vec<String>> {
        #[derive(Serialize)]
        struct Query<'a> {
            #[serde(flatten)]
            context: RequestContext<'a>,
            query: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            dirs: Option<bool>,
            #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
            file_type: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            limit: Option<u64>,
        }

        let query = Query {
            context,
            query,
            dirs,
            file_type,
            limit,
        };

        self.send_json(self.request(Method::GET, "/find/file").query(&query))
            .await
    }

    /// Find symbols
    ///
    /// Search for workspace symbols like functions, classes, and variables using LSP.
    ///
    /// Operation ID:
    /// - `find.symbols`
    ///
    /// Endpoint:
    /// - `GET "/find/symbol"`
    ///
    /// Responses:
    /// - `200`: Symbols
    pub async fn find_symbols(
        &self,
        context: RequestContext<'_>,
        query: &str,
    ) -> Result<Vec<Symbol>> {
        #[derive(Serialize)]
        struct Query<'a> {
            #[serde(flatten)]
            context: RequestContext<'a>,
            query: &'a str,
        }

        let query = Query { context, query };

        self.send_json(self.request(Method::GET, "/find/symbol").query(&query))
            .await
    }

    /// List files
    ///
    /// List files and directories in a specified path.
    ///
    /// Operation ID:
    /// - `file.list`
    ///
    /// Endpoint:
    /// - `GET "/file"`
    ///
    /// Responses:
    /// - `200`: Files and directories
    pub async fn file_list(
        &self,
        context: RequestContext<'_>,
        path: &str,
    ) -> Result<Vec<FileNode>> {
        #[derive(Serialize)]
        struct Query<'a> {
            #[serde(flatten)]
            context: RequestContext<'a>,
            path: &'a str,
        }

        let query = Query { context, path };

        self.send_json(self.request(Method::GET, "/file").query(&query))
            .await
    }

    /// Read file
    ///
    /// Read the content of a specified file.
    ///
    /// Operation ID:
    /// - `file.read`
    ///
    /// Endpoint:
    /// - `GET "/file/content"`
    ///
    /// Responses:
    /// - `200`: File content
    pub async fn file_read(
        &self,
        context: RequestContext<'_>,
        path: &str,
    ) -> Result<FileContent> {
        #[derive(Serialize)]
        struct Query<'a> {
            #[serde(flatten)]
            context: RequestContext<'a>,
            path: &'a str,
        }

        let query = Query { context, path };

        self.send_json(self.request(Method::GET, "/file/content").query(&query))
            .await
    }

    /// Get file status
    ///
    /// Get the git status of all files in the project.
    ///
    /// Operation ID:
    /// - `file.status`
    ///
    /// Endpoint:
    /// - `GET "/file/status"`
    ///
    /// Responses:
    /// - `200`: File status
    pub async fn file_status(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<FileStatus>> {
        self.send_json(
            self.with_context(
                self.request(Method::GET, "/file/status"),
                context,
            ),
        )
        .await
    }

    /// Get MCP status
    ///
    /// Get the status of all Model Context Protocol (MCP) servers.
    ///
    /// Operation ID:
    /// - `mcp.status`
    ///
    /// Endpoint:
    /// - `GET "/mcp"`
    ///
    /// Responses:
    /// - `200`: MCP server status
    pub async fn mcp_status(
        &self,
        context: RequestContext<'_>,
    ) -> Result<McpStatusMap> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/mcp"), context),
        )
        .await
    }

    /// Add MCP server
    ///
    /// Dynamically add a new Model Context Protocol (MCP) server to the system.
    ///
    /// Operation ID:
    /// - `mcp.add`
    ///
    /// Endpoint:
    /// - `POST "/mcp"`
    ///
    /// Responses:
    /// - `200`: MCP server added successfully
    pub async fn mcp_add<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<McpStatusMap>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(self.request(Method::POST, "/mcp"), context),
            body,
        )
        .await
    }

    /// Start MCP OAuth
    ///
    /// Start OAuth authentication flow for a Model Context Protocol (MCP) server.
    ///
    /// Operation ID:
    /// - `mcp.auth.start`
    ///
    /// Endpoint:
    /// - `POST "/mcp/{name}/auth"`
    ///
    /// Responses:
    /// - `200`: OAuth flow started
    pub async fn mcp_auth_start(
        &self,
        context: RequestContext<'_>,
        name: &str,
    ) -> Result<McpAuthStartResponse> {
        self.send_json(self.with_context(
            self.request(Method::POST, &format!("/mcp/{name}/auth")),
            context,
        ))
        .await
    }

    /// Remove MCP OAuth
    ///
    /// Remove OAuth credentials for an MCP server
    ///
    /// Operation ID:
    /// - `mcp.auth.remove`
    ///
    /// Endpoint:
    /// - `DELETE "/mcp/{name}/auth"`
    ///
    /// Responses:
    /// - `200`: OAuth credentials removed
    pub async fn mcp_auth_remove(
        &self,
        context: RequestContext<'_>,
        name: &str,
    ) -> Result<McpAuthRemoveResponse> {
        self.send_json(self.with_context(
            self.request(Method::DELETE, &format!("/mcp/{name}/auth")),
            context,
        ))
        .await
    }

    /// Complete MCP OAuth
    ///
    /// Complete OAuth authentication for a Model Context Protocol (MCP) server using the authorization code.
    ///
    /// Operation ID:
    /// - `mcp.auth.callback`
    ///
    /// Endpoint:
    /// - `POST "/mcp/{name}/auth/callback"`
    ///
    /// Responses:
    /// - `200`: OAuth authentication completed
    pub async fn mcp_auth_callback<B>(
        &self,
        context: RequestContext<'_>,
        name: &str,
        body: &B,
    ) -> Result<McpStatus>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(
                    Method::POST,
                    &format!("/mcp/{name}/auth/callback"),
                ),
                context,
            ),
            body,
        )
        .await
    }

    /// Authenticate MCP OAuth
    ///
    /// Start OAuth flow and wait for callback (opens browser)
    ///
    /// Operation ID:
    /// - `mcp.auth.authenticate`
    ///
    /// Endpoint:
    /// - `POST "/mcp/{name}/auth/authenticate"`
    ///
    /// Responses:
    /// - `200`: OAuth authentication completed
    pub async fn mcp_auth_authenticate(
        &self,
        context: RequestContext<'_>,
        name: &str,
    ) -> Result<McpStatus> {
        self.send_json(self.with_context(
            self.request(
                Method::POST,
                &format!("/mcp/{name}/auth/authenticate"),
            ),
            context,
        ))
        .await
    }

    /// mcp.connect
    ///
    /// Connect an MCP server
    ///
    /// Operation ID:
    /// - `mcp.connect`
    ///
    /// Endpoint:
    /// - `POST "/mcp/{name}/connect"`
    ///
    /// Responses:
    /// - `200`: MCP server connected successfully
    pub async fn mcp_connect(
        &self,
        context: RequestContext<'_>,
        name: &str,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(Method::POST, &format!("/mcp/{name}/connect")),
            context,
        ))
        .await
    }

    /// mcp.disconnect
    ///
    /// Disconnect an MCP server
    ///
    /// Operation ID:
    /// - `mcp.disconnect`
    ///
    /// Endpoint:
    /// - `POST "/mcp/{name}/disconnect"`
    ///
    /// Responses:
    /// - `200`: MCP server disconnected successfully
    pub async fn mcp_disconnect(
        &self,
        context: RequestContext<'_>,
        name: &str,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(Method::POST, &format!("/mcp/{name}/disconnect")),
            context,
        ))
        .await
    }

    /// Append TUI prompt
    ///
    /// Append prompt to the TUI
    ///
    /// Operation ID:
    /// - `tui.appendPrompt`
    ///
    /// Endpoint:
    /// - `POST "/tui/append-prompt"`
    ///
    /// Responses:
    /// - `200`: Prompt processed successfully
    pub async fn tui_append_prompt<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(Method::POST, "/tui/append-prompt"),
                context,
            ),
            body,
        )
        .await
    }

    /// Open help dialog
    ///
    /// Open the help dialog in the TUI to display user assistance information.
    ///
    /// Operation ID:
    /// - `tui.openHelp`
    ///
    /// Endpoint:
    /// - `POST "/tui/open-help"`
    ///
    /// Responses:
    /// - `200`: Help dialog opened successfully
    pub async fn tui_open_help(
        &self,
        context: RequestContext<'_>,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(Method::POST, "/tui/open-help"),
            context,
        ))
        .await
    }

    /// Open sessions dialog
    ///
    /// Open the session dialog
    ///
    /// Operation ID:
    /// - `tui.openSessions`
    ///
    /// Endpoint:
    /// - `POST "/tui/open-sessions"`
    ///
    /// Responses:
    /// - `200`: Session dialog opened successfully
    pub async fn tui_open_sessions(
        &self,
        context: RequestContext<'_>,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(Method::POST, "/tui/open-sessions"),
            context,
        ))
        .await
    }

    /// Open themes dialog
    ///
    /// Open the theme dialog
    ///
    /// Operation ID:
    /// - `tui.openThemes`
    ///
    /// Endpoint:
    /// - `POST "/tui/open-themes"`
    ///
    /// Responses:
    /// - `200`: Theme dialog opened successfully
    pub async fn tui_open_themes(
        &self,
        context: RequestContext<'_>,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(Method::POST, "/tui/open-themes"),
            context,
        ))
        .await
    }

    /// Open models dialog
    ///
    /// Open the model dialog
    ///
    /// Operation ID:
    /// - `tui.openModels`
    ///
    /// Endpoint:
    /// - `POST "/tui/open-models"`
    ///
    /// Responses:
    /// - `200`: Model dialog opened successfully
    pub async fn tui_open_models(
        &self,
        context: RequestContext<'_>,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(Method::POST, "/tui/open-models"),
            context,
        ))
        .await
    }

    /// Submit TUI prompt
    ///
    /// Submit the prompt
    ///
    /// Operation ID:
    /// - `tui.submitPrompt`
    ///
    /// Endpoint:
    /// - `POST "/tui/submit-prompt"`
    ///
    /// Responses:
    /// - `200`: Prompt submitted successfully
    pub async fn tui_submit_prompt(
        &self,
        context: RequestContext<'_>,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(Method::POST, "/tui/submit-prompt"),
            context,
        ))
        .await
    }

    /// Clear TUI prompt
    ///
    /// Clear the prompt
    ///
    /// Operation ID:
    /// - `tui.clearPrompt`
    ///
    /// Endpoint:
    /// - `POST "/tui/clear-prompt"`
    ///
    /// Responses:
    /// - `200`: Prompt cleared successfully
    pub async fn tui_clear_prompt(
        &self,
        context: RequestContext<'_>,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(Method::POST, "/tui/clear-prompt"),
            context,
        ))
        .await
    }

    /// Execute TUI command
    ///
    /// Execute a TUI command (e.g. agent_cycle)
    ///
    /// Operation ID:
    /// - `tui.executeCommand`
    ///
    /// Endpoint:
    /// - `POST "/tui/execute-command"`
    ///
    /// Responses:
    /// - `200`: Command executed successfully
    pub async fn tui_execute_command<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(Method::POST, "/tui/execute-command"),
                context,
            ),
            body,
        )
        .await
    }

    /// Show TUI toast
    ///
    /// Show a toast notification in the TUI
    ///
    /// Operation ID:
    /// - `tui.showToast`
    ///
    /// Endpoint:
    /// - `POST "/tui/show-toast"`
    ///
    /// Responses:
    /// - `200`: Toast notification shown successfully
    pub async fn tui_show_toast<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(Method::POST, "/tui/show-toast"),
                context,
            ),
            body,
        )
        .await
    }

    /// Publish TUI event
    ///
    /// Publish a TUI event
    ///
    /// Operation ID:
    /// - `tui.publish`
    ///
    /// Endpoint:
    /// - `POST "/tui/publish"`
    ///
    /// Responses:
    /// - `200`: Event published successfully
    pub async fn tui_publish<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(Method::POST, "/tui/publish"),
                context,
            ),
            body,
        )
        .await
    }

    /// Select session
    ///
    /// Navigate the TUI to display the specified session.
    ///
    /// Operation ID:
    /// - `tui.selectSession`
    ///
    /// Endpoint:
    /// - `POST "/tui/select-session"`
    ///
    /// Responses:
    /// - `200`: Session selected successfully
    pub async fn tui_select_session<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(Method::POST, "/tui/select-session"),
                context,
            ),
            body,
        )
        .await
    }

    /// Get next TUI request
    ///
    /// Retrieve the next TUI (Terminal User Interface) request from the queue for processing.
    ///
    /// Operation ID:
    /// - `tui.control.next`
    ///
    /// Endpoint:
    /// - `GET "/tui/control/next"`
    ///
    /// Responses:
    /// - `200`: Next TUI request
    pub async fn tui_control_next(
        &self,
        context: RequestContext<'_>,
    ) -> Result<TuiControlNextResponse> {
        self.send_json(self.with_context(
            self.request(Method::GET, "/tui/control/next"),
            context,
        ))
        .await
    }

    /// Submit TUI response
    ///
    /// Submit a response to the TUI request queue to complete a pending request.
    ///
    /// Operation ID:
    /// - `tui.control.response`
    ///
    /// Endpoint:
    /// - `POST "/tui/control/response"`
    ///
    /// Responses:
    /// - `200`: Response submitted successfully
    pub async fn tui_control_response<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(
                self.request(Method::POST, "/tui/control/response"),
                context,
            ),
            body,
        )
        .await
    }

    /// Dispose instance
    ///
    /// Clean up and dispose the current OpenCode instance, releasing all resources.
    ///
    /// Operation ID:
    /// - `instance.dispose`
    ///
    /// Endpoint:
    /// - `POST "/instance/dispose"`
    ///
    /// Responses:
    /// - `200`: Instance disposed
    pub async fn instance_dispose(
        &self,
        context: RequestContext<'_>,
    ) -> Result<bool> {
        self.send_json(self.with_context(
            self.request(Method::POST, "/instance/dispose"),
            context,
        ))
        .await
    }

    /// Get paths
    ///
    /// Retrieve the current working directory and related path information for the OpenCode instance.
    ///
    /// Operation ID:
    /// - `path.get`
    ///
    /// Endpoint:
    /// - `GET "/path"`
    ///
    /// Responses:
    /// - `200`: Path
    pub async fn path_get(
        &self,
        context: RequestContext<'_>,
    ) -> Result<PathInfo> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/path"), context),
        )
        .await
    }

    /// Get VCS info
    ///
    /// Retrieve version control system (VCS) information for the current project, such as git branch.
    ///
    /// Operation ID:
    /// - `vcs.get`
    ///
    /// Endpoint:
    /// - `GET "/vcs"`
    ///
    /// Responses:
    /// - `200`: VCS info
    pub async fn vcs_get(
        &self,
        context: RequestContext<'_>,
    ) -> Result<VcsInfo> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/vcs"), context),
        )
        .await
    }

    /// List commands
    ///
    /// Get a list of all available commands in the OpenCode system.
    ///
    /// Operation ID:
    /// - `command.list`
    ///
    /// Endpoint:
    /// - `GET "/command"`
    ///
    /// Responses:
    /// - `200`: List of commands
    pub async fn command_list(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<CommandInfo>> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/command"), context),
        )
        .await
    }

    /// Write log
    ///
    /// Write a log entry to the server logs with specified level and metadata.
    ///
    /// Operation ID:
    /// - `app.log`
    ///
    /// Endpoint:
    /// - `POST "/log"`
    ///
    /// Responses:
    /// - `200`: Log entry written successfully
    pub async fn app_log<B>(
        &self,
        context: RequestContext<'_>,
        body: &B,
    ) -> Result<bool>
    where
        B: Serialize + ?Sized,
    {
        self.send_json_body(
            self.with_context(self.request(Method::POST, "/log"), context),
            body,
        )
        .await
    }

    /// List agents
    ///
    /// Get a list of all available AI agents in the OpenCode system.
    ///
    /// Operation ID:
    /// - `app.agents`
    ///
    /// Endpoint:
    /// - `GET "/agent"`
    ///
    /// Responses:
    /// - `200`: List of agents
    pub async fn app_agents(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<Agent>> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/agent"), context),
        )
        .await
    }

    /// List skills
    ///
    /// Get a list of all available skills in the OpenCode system.
    ///
    /// Operation ID:
    /// - `app.skills`
    ///
    /// Endpoint:
    /// - `GET "/skill"`
    ///
    /// Responses:
    /// - `200`: List of skills
    pub async fn app_skills(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<Skill>> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/skill"), context),
        )
        .await
    }

    /// Get LSP status
    ///
    /// Get LSP server status
    ///
    /// Operation ID:
    /// - `lsp.status`
    ///
    /// Endpoint:
    /// - `GET "/lsp"`
    ///
    /// Responses:
    /// - `200`: LSP server status
    pub async fn lsp_status(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<LspStatus>> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/lsp"), context),
        )
        .await
    }

    /// Get formatter status
    ///
    /// Get formatter status
    ///
    /// Operation ID:
    /// - `formatter.status`
    ///
    /// Endpoint:
    /// - `GET "/formatter"`
    ///
    /// Responses:
    /// - `200`: Formatter status
    pub async fn formatter_status(
        &self,
        context: RequestContext<'_>,
    ) -> Result<Vec<FormatterStatus>> {
        self.send_json(
            self.with_context(self.request(Method::GET, "/formatter"), context),
        )
        .await
    }

    /// Subscribe to events
    ///
    /// Get events
    ///
    /// Operation ID:
    /// - `event.subscribe`
    ///
    /// Endpoint:
    /// - `GET "/event"`
    ///
    /// Responses:
    /// - `200`: Event stream
    pub async fn subscribe(
        &self,
        context: RequestContext<'_>,
    ) -> Result<EventStream> {
        self.send_sse(
            self.with_context(self.request(Method::GET, "/event"), context),
        )
        .await
    }
}
