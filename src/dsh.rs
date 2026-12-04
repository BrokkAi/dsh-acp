//! Private runtime protocol between the Rust ACP server and the pinned DSH
//! runtime plugin.

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use agent_client_protocol::{Error, ErrorCode};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter},
    process::{Child, ChildStdin, Command},
    sync::{Mutex, OnceCell, broadcast, oneshot},
};

const DSH_PACKAGE: &str = "@deepseek-ai/dsh";
pub const PINNED_DSH_VERSION: &str = "0.2.2-rc.5";
const PLUGIN_SOURCE: &str = include_str!("../dsh-plugin/index.mjs");

/// Launch configuration for the pinned DSH runtime.
#[derive(Clone, Debug)]
pub struct RuntimeConfig {
    pub command: PathBuf,
    pub prefix_args: Vec<String>,
    pub profile: String,
    pub home: Option<PathBuf>,
    pub runtime_modules: Option<PathBuf>,
    pub api_key: Option<String>,
    pub base_url: Option<String>,
    pub data_dir: PathBuf,
    pub request_timeout: Duration,
    /// Remove DSH's web tools from the pinned profile.
    pub disable_web: bool,
    /// Extra system instructions appended to the deployment persona.
    pub system_prompt: Option<String>,
}

impl RuntimeConfig {
    pub fn validate(&self) -> Result<(), Error> {
        if self.command.as_os_str().is_empty() {
            return Err(Error::invalid_params().data("DSH command must not be empty"));
        }
        if self.profile.trim().is_empty() {
            return Err(Error::invalid_params().data("DSH profile must not be empty"));
        }
        if self.request_timeout.is_zero() {
            return Err(Error::invalid_params().data("DSH request timeout must be positive"));
        }
        Ok(())
    }
}

/// Requests awaiting a response. After the runtime's stdout closes no response
/// can arrive, so `closed` holds the failure for every later request.
#[derive(Default)]
struct Pending {
    replies: HashMap<u64, oneshot::Sender<Result<Value, Error>>>,
    closed: Option<Error>,
}

/// Removes a request's reply slot when its future finishes or is dropped, so an
/// abandoned request cannot leave an entry behind.
struct PendingGuard<'a> {
    pending: &'a StdMutex<Pending>,
    id: u64,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.pending.lock() {
            pending.replies.remove(&self.id);
        }
    }
}

struct RuntimeInner {
    stdin: Mutex<Option<BufWriter<ChildStdin>>>,
    pending: StdMutex<Pending>,
    notifications: broadcast::Sender<Value>,
    requests: broadcast::Sender<Value>,
    child: Mutex<Child>,
    next_id: AtomicU64,
    request_timeout: StdMutex<Duration>,
    /// Reverse requests some turn has already taken responsibility for.
    claimed_requests: StdMutex<HashSet<u64>>,
}

/// One pinned DSH process and its private JSON-RPC transport.
#[derive(Clone)]
pub struct DshRuntime {
    inner: Arc<RuntimeInner>,
}

/// Lazily starts one DSH process per ACP connection.
#[derive(Clone)]
pub struct DshRuntimeProvider {
    config: RuntimeConfig,
    runtime: Arc<OnceCell<Result<Arc<DshRuntime>, String>>>,
}

impl DshRuntimeProvider {
    pub fn new(config: RuntimeConfig) -> Self {
        Self {
            config,
            runtime: Arc::new(OnceCell::new()),
        }
    }

    pub async fn get(&self) -> Result<Arc<DshRuntime>, Error> {
        self.runtime
            .get_or_init(|| async {
                DshRuntime::start(self.config.clone())
                    .await
                    .map(Arc::new)
                    .map_err(|error| format!("{error:?}"))
            })
            .await
            .clone()
            .map_err(|error| {
                Error::internal_error().data(format!(
                    "pinned DeepSeek Harness runtime is unavailable: {error}"
                ))
            })
    }

    pub async fn close(&self) {
        if let Some(Ok(runtime)) = self.runtime.get() {
            runtime.close().await;
        }
    }
}

impl Drop for DshRuntimeProvider {
    fn drop(&mut self) {
        if Arc::strong_count(&self.runtime) != 1 {
            return;
        }
        let Some(Ok(runtime)) = self.runtime.get() else {
            return;
        };
        let runtime = Arc::clone(runtime);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                runtime.close().await;
            });
        }
    }
}

impl DshRuntime {
    pub async fn start(config: RuntimeConfig) -> Result<Self, Error> {
        config.validate()?;
        let patch = install_runtime_assets(
            &config.data_dir,
            config.disable_web,
            config.system_prompt.as_deref(),
        )?;
        let mut command = Command::new(&config.command);
        command
            .args(&config.prefix_args)
            .arg("--profile")
            .arg(&config.profile)
            .arg("--patch")
            .arg(&patch)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(home) = &config.home {
            command.env("DSH_HOME", home);
        }
        if let Some(modules) = config
            .runtime_modules
            .clone()
            .or_else(|| infer_runtime_modules(&config))
        {
            command.env("DSH_ACP_RUNTIME_MODULES", modules);
        }
        if let Some(api_key) = &config.api_key {
            command.env("DEEPSEEK_API_KEY", api_key);
        }
        if let Some(base_url) = &config.base_url {
            command.env("DEEPSEEK_BASE_URL", base_url);
        }
        let mut child = command.spawn().map_err(|error| {
            Error::internal_error().data(format!(
                "failed to start pinned {DSH_PACKAGE} {PINNED_DSH_VERSION}: {error}"
            ))
        })?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| Error::internal_error().data("DSH runtime has no stdin pipe"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Error::internal_error().data("DSH runtime has no stdout pipe"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| Error::internal_error().data("DSH runtime has no stderr pipe"))?;
        let (notifications, _) = broadcast::channel(1024);
        let (requests, _) = broadcast::channel(64);
        let runtime = Self {
            inner: Arc::new(RuntimeInner {
                stdin: Mutex::new(Some(BufWriter::new(stdin))),
                pending: StdMutex::new(Pending::default()),
                notifications,
                requests,
                child: Mutex::new(child),
                next_id: AtomicU64::new(1),
                request_timeout: StdMutex::new(config.request_timeout),
                claimed_requests: StdMutex::new(HashSet::new()),
            }),
        };
        tokio::spawn(read_stdout(Arc::clone(&runtime.inner), stdout));
        tokio::spawn(read_stderr(stderr));
        let hello = runtime.request("dsh/hello", json!({})).await?;
        let version = hello
            .get("version")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if version != PINNED_DSH_VERSION {
            runtime.close().await;
            return Err(Error::internal_error().data(format!(
                "DeepSeek Harness {PINNED_DSH_VERSION} is required, but the runtime reported {version:?}"
            )));
        }
        Ok(runtime)
    }

    /// Sends a request that the runtime must answer within `request_timeout`.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value, Error> {
        let timeout = *self.inner.request_timeout.lock().unwrap();
        self.send_request(method, params, Some(timeout)).await
    }

    /// Waits until DSH finishes everything it is doing for `session_id`.
    ///
    /// DSH answers `session/wait` only when the whole turn ends, and a turn may
    /// legitimately run for any length of time, so this has no deadline. It
    /// still fails when the runtime exits: a closed runtime answers every
    /// pending and later request with an error. Dropping the future abandons
    /// the wait.
    pub async fn wait_session(&self, session_id: String) -> Result<Value, Error> {
        self.send_request("session/wait", json!({"sessionId": session_id}), None)
            .await
    }

    /// Shortens the deadline after startup, so a test's `dsh/hello` does not
    /// race a slow process launch on a loaded runner.
    #[cfg(test)]
    fn set_request_timeout(&self, timeout: Duration) {
        *self.inner.request_timeout.lock().unwrap() = timeout;
    }

    async fn send_request(
        &self,
        method: &str,
        params: Value,
        deadline: Option<Duration>,
    ) -> Result<Value, Error> {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let (reply, response) = oneshot::channel();
        {
            let mut pending = self.inner.pending.lock().expect("pending lock poisoned");
            if let Some(error) = &pending.closed {
                return Err(error.clone());
            }
            pending.replies.insert(id, reply);
        }
        let _guard = PendingGuard {
            pending: &self.inner.pending,
            id,
        };
        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        self.write_frame(frame).await?;
        let response = async {
            response.await.unwrap_or_else(|_| {
                Err(Error::internal_error().data("DSH runtime closed the request"))
            })
        };
        match deadline {
            None => response.await,
            Some(deadline) => tokio::time::timeout(deadline, response)
                .await
                .unwrap_or_else(|_| {
                    Err(Error::internal_error().data(format!(
                        "DSH runtime did not answer {method} within {deadline:?}"
                    )))
                }),
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Value> {
        self.inner.notifications.subscribe()
    }

    pub fn subscribe_requests(&self) -> broadcast::Receiver<Value> {
        self.inner.requests.subscribe()
    }

    /// Whether this turn should answer a reverse request. The request
    /// broadcast reaches every active turn; the first turn to claim an id
    /// answers it, so two concurrent sessions cannot answer one child request
    /// twice. Requests without a numeric id are left to the caller.
    pub fn claim_request(&self, request: &Value) -> bool {
        let Some(id) = request.get("id").and_then(Value::as_u64) else {
            return true;
        };
        let mut claimed = self
            .inner
            .claimed_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // DSH request ids only grow, so dropping old entries cannot admit a
        // duplicate for a request that is still outstanding.
        if claimed.len() > 4096 {
            claimed.clear();
        }
        claimed.insert(id)
    }

    pub async fn respond(&self, id: Value, result: Value) -> Result<(), Error> {
        let frame = json!({"jsonrpc": "2.0", "id": id, "result": result});
        self.write_frame(frame).await
    }

    pub async fn respond_error(&self, id: Value, message: impl Into<String>) -> Result<(), Error> {
        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32603, "message": message.into()},
        });
        self.write_frame(frame).await
    }

    async fn write_frame(&self, frame: Value) -> Result<(), Error> {
        let mut stdin = self.inner.stdin.lock().await;
        let stdin = stdin
            .as_mut()
            .ok_or_else(|| Error::internal_error().data("DSH runtime is closed"))?;
        stdin
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .map_err(Error::into_internal_error)?;
        stdin.flush().await.map_err(Error::into_internal_error)
    }

    pub async fn close(&self) {
        self.inner.stdin.lock().await.take();
        let mut child = self.inner.child.lock().await;
        if tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .is_err()
        {
            let _ = child.kill().await;
        }
    }
}

fn infer_runtime_modules(config: &RuntimeConfig) -> Option<PathBuf> {
    let mut candidates = vec![config.command.clone()];
    candidates.extend(
        config
            .prefix_args
            .iter()
            .filter(|argument| argument.ends_with(".js") || argument.ends_with(".mjs"))
            .map(PathBuf::from),
    );
    for candidate in candidates {
        let resolved = std::fs::canonicalize(&candidate).unwrap_or(candidate);
        if resolved.file_name().is_some_and(|name| name == "bin.js")
            && let Some(modules) = resolved
                .parent()
                .and_then(Path::parent)
                .and_then(Path::parent)
                .and_then(Path::parent)
        {
            return Some(modules.to_path_buf());
        }
    }
    None
}

fn install_runtime_assets(
    data_dir: &Path,
    disable_web: bool,
    system_prompt: Option<&str>,
) -> Result<PathBuf, Error> {
    // The default data directory is relative, and a relative `file://` URL is
    // not a valid module URL (Node reads its first component as a host name).
    // Resolve the directory and build a real file URL, which also escapes
    // spaces, quotes, and non-ASCII characters in the path.
    let directory =
        std::path::absolute(data_dir.join("dsh-runtime")).map_err(Error::into_internal_error)?;
    std::fs::create_dir_all(&directory).map_err(Error::into_internal_error)?;
    let plugin = directory.join("index.mjs");
    std::fs::write(&plugin, PLUGIN_SOURCE).map_err(Error::into_internal_error)?;
    let patch = directory.join("profile.patch.yml");
    let plugin_url = reqwest::Url::from_file_path(&plugin).map_err(|()| {
        Error::internal_error().data(format!(
            "cannot make a file URL for the runtime plugin at {}",
            plugin.display()
        ))
    })?;
    // The URL is a YAML single-quoted scalar: a quote is written twice.
    let plugin_url = plugin_url.as_str().replace('\'', "''");
    let mut contents = format!(
        "- id: sdk-jsonrpc-server\n  disabled: true\n\n- insert:\n    - id: dsh-acp-runtime\n      name: '{plugin_url}'\n"
    );
    if disable_web {
        // The base profile mounts web_search and web_fetch. Disabling the
        // row here is the only switch the pinned runtime exposes.
        contents.push_str("\n- id: tool-web\n  disabled: true\n");
    }
    if let Some(text) = system_prompt.filter(|text| !text.trim().is_empty()) {
        // The pinned runtime builds its own system prompt, so launch-time
        // instructions are appended to its persona suffix. YAML forbids an
        // unindented literal block, so every line is indented.
        contents.push_str("\n- id: system-prompt\n  config:\n    personaSuffix: |-\n");
        for line in text.lines() {
            contents.push_str("      ");
            contents.push_str(line);
            contents.push('\n');
        }
    }
    std::fs::write(&patch, contents).map_err(Error::into_internal_error)?;
    Ok(patch)
}

/// One line larger than this cannot be a runtime frame this server needs;
/// reading it unbounded would let a buggy or hostile child exhaust memory.
const DSH_MAX_LINE_BYTES: usize = 16 * 1024 * 1024;

enum BoundedLine {
    Line(Vec<u8>),
    Eof,
    TooLarge,
}

async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    limit: usize,
) -> std::io::Result<BoundedLine> {
    let mut line = Vec::with_capacity(limit.min(64 * 1024));
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(if line.is_empty() {
                BoundedLine::Eof
            } else {
                BoundedLine::Line(line)
            });
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let take = newline.map_or(available.len(), |position| position + 1);
        if line.len().saturating_add(take) > limit {
            reader.consume(take);
            return Ok(BoundedLine::TooLarge);
        }
        line.extend_from_slice(&available[..take]);
        reader.consume(take);
        if newline.is_some() {
            return Ok(BoundedLine::Line(line));
        }
    }
}

async fn read_stdout(inner: Arc<RuntimeInner>, stdout: tokio::process::ChildStdout) {
    let mut lines = BufReader::new(stdout);
    loop {
        let line = match read_bounded_line(&mut lines, DSH_MAX_LINE_BYTES).await {
            Ok(BoundedLine::Line(line)) => line,
            Ok(BoundedLine::Eof) => break,
            Ok(BoundedLine::TooLarge) => {
                tracing::error!(
                    limit = DSH_MAX_LINE_BYTES,
                    "DSH runtime emitted an oversized protocol line"
                );
                break;
            }
            Err(error) => {
                tracing::warn!(?error, "failed to read DSH runtime output");
                break;
            }
        };
        let Ok(message) = serde_json::from_slice::<Value>(&line) else {
            tracing::warn!(
                line = String::from_utf8_lossy(&line).trim_end(),
                "ignored non-JSON DSH runtime output"
            );
            continue;
        };
        let response_id = message.get("id").and_then(Value::as_u64);
        let is_response = message.get("result").is_some() || message.get("error").is_some();
        if is_response {
            if let Some(id) = response_id {
                let reply = inner
                    .pending
                    .lock()
                    .expect("pending lock poisoned")
                    .replies
                    .remove(&id);
                if let Some(reply) = reply {
                    let result = if let Some(error) = message.get("error") {
                        Err(Error::new(
                            ErrorCode::INTERNAL_ERROR,
                            error
                                .get("message")
                                .and_then(Value::as_str)
                                .unwrap_or("DSH runtime request failed"),
                        ))
                    } else {
                        Ok(message.get("result").cloned().unwrap_or(Value::Null))
                    };
                    let _ = reply.send(result);
                }
            }
            continue;
        }
        if message.get("method").is_some() && message.get("id").is_some() {
            let _ = inner.requests.send(message);
            continue;
        }
        let _ = inner.notifications.send(message);
    }
    let error = Error::internal_error().data("DSH runtime protocol stdout closed");
    let replies = {
        let mut pending = inner.pending.lock().expect("pending lock poisoned");
        pending.closed = Some(error.clone());
        std::mem::take(&mut pending.replies)
    };
    for (_, reply) in replies {
        let _ = reply.send(Err(error.clone()));
    }
}

async fn read_stderr(stderr: tokio::process::ChildStderr) {
    let mut lines = BufReader::new(stderr);
    loop {
        match read_bounded_line(&mut lines, DSH_MAX_LINE_BYTES).await {
            Ok(BoundedLine::Line(line)) => {
                tracing::info!(
                    target: "dsh_runtime",
                    "{}",
                    String::from_utf8_lossy(&line).trim_end()
                );
            }
            Ok(BoundedLine::Eof) => break,
            Ok(BoundedLine::TooLarge) => tracing::warn!(
                limit = DSH_MAX_LINE_BYTES,
                "dropped an oversized DSH stderr line"
            ),
            Err(_) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_patch_replaces_only_the_sdk_protocol_entry() {
        let temp = tempfile::tempdir().unwrap();
        let data_dir = temp.path().join("it's a data dir");
        std::fs::create_dir_all(&data_dir).unwrap();
        let patch = install_runtime_assets(&data_dir, false, None).unwrap();
        let text = std::fs::read_to_string(patch).unwrap();
        assert!(text.contains("- id: sdk-jsonrpc-server\n  disabled: true"));
        assert!(text.contains("- id: dsh-acp-runtime"));
        // An absolute, properly escaped file URL, not `file://relative/path`.
        assert!(text.contains("name: 'file:///"), "{text}");
        assert!(text.contains("/dsh-runtime/index.mjs'"), "{text}");
        // A single quote in the path is doubled inside the YAML scalar.
        assert_eq!(text.matches('\'').count(), 4, "{text}");
    }

    #[test]
    fn a_launch_system_prompt_is_forwarded_to_the_runtime_persona() {
        let temp = tempfile::tempdir().unwrap();
        let patch =
            install_runtime_assets(temp.path(), false, Some("first line\nsecond line")).unwrap();
        let text = std::fs::read_to_string(patch).unwrap();
        assert!(text.contains("- id: system-prompt"), "{text}");
        assert!(
            text.contains("    personaSuffix: |-\n      first line\n      second line\n"),
            "{text}"
        );

        let patch = install_runtime_assets(temp.path(), false, Some("   ")).unwrap();
        let text = std::fs::read_to_string(patch).unwrap();
        assert!(!text.contains("personaSuffix"), "{text}");
    }

    #[test]
    fn disabling_web_removes_the_runtime_tool_row() {
        let temp = tempfile::tempdir().unwrap();
        let patch = install_runtime_assets(temp.path(), true, None).unwrap();
        let text = std::fs::read_to_string(patch).unwrap();
        assert!(
            text.contains("\n- id: tool-web\n  disabled: true\n"),
            "{text}"
        );

        let patch = install_runtime_assets(temp.path(), false, None).unwrap();
        let text = std::fs::read_to_string(patch).unwrap();
        assert!(!text.contains("tool-web"), "{text}");
    }

    #[test]
    fn a_relative_data_directory_still_builds_an_absolute_plugin_url() {
        let relative = PathBuf::from("target").join(format!(
            "dsh-acp-relative-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let patch = install_runtime_assets(&relative, false, None).unwrap();
        let text = std::fs::read_to_string(&patch).unwrap();
        let url = text
            .lines()
            .find_map(|line| line.trim().strip_prefix("name: '"))
            .and_then(|value| value.strip_suffix('\''))
            .expect("the patch names the plugin");
        assert!(url.starts_with("file:///"), "{url}");
        assert!(url.ends_with("/index.mjs"), "{url}");
        let parsed = reqwest::Url::parse(url).unwrap();
        assert!(parsed.to_file_path().is_ok(), "{url}");
        let _ = std::fs::remove_dir_all(&relative);
    }

    #[test]
    fn npm_and_plugin_manifests_pin_the_same_runtime() {
        let npm: Value = serde_json::from_str(include_str!("../npm/package.json")).unwrap();
        assert_eq!(npm["dependencies"]["@deepseek-ai/dsh"], PINNED_DSH_VERSION);
        let plugin: Value =
            serde_json::from_str(include_str!("../dsh-plugin/package.json")).unwrap();
        assert_eq!(plugin["engines"]["dsh"], PINNED_DSH_VERSION);
    }

    #[test]
    fn runtime_modules_are_inferred_from_the_dsh_javascript_entrypoint() {
        let temp = tempfile::tempdir().unwrap();
        let bin = temp.path().join("node_modules/@deepseek-ai/dsh/lib/bin.js");
        std::fs::create_dir_all(bin.parent().unwrap()).unwrap();
        std::fs::write(&bin, "").unwrap();
        let config = RuntimeConfig {
            command: PathBuf::from("node"),
            prefix_args: vec![bin.display().to_string()],
            profile: "sdk".to_string(),
            home: None,
            runtime_modules: None,
            api_key: None,
            base_url: None,
            data_dir: temp.path().join("data"),
            request_timeout: Duration::from_secs(1),
            disable_web: false,
            system_prompt: None,
        };
        let modules = std::fs::canonicalize(temp.path().join("node_modules")).unwrap();
        assert_eq!(infer_runtime_modules(&config), Some(modules));
    }

    /// A stand-in for the DSH runtime. `dsh/hello` reports the pinned version,
    /// `dsh/exit` ends the process without replying, and every other request is
    /// answered after the delay named by its `delayMs` parameter or by a
    /// `wait-<ms>` session id.
    const FAKE_RUNTIME: &str = r#"
const readline = require('node:readline')
const reply = (id, result) => process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id, result }) + '\n')
readline.createInterface({ input: process.stdin }).on('close', () => process.exit(0)).on('line', line => {
  const { id, method, params } = JSON.parse(line)
  if (method === 'dsh/hello') return reply(id, { version: 'PINNED_VERSION' })
  if (method === 'dsh/exit') process.exit(3)
  const named = Number((params.sessionId ?? '').split('-')[1])
  setTimeout(() => reply(id, {}), params.delayMs ?? (named || 0))
})
"#;

    async fn start_fake_runtime(directory: &Path) -> DshRuntime {
        let script = directory.join("fake-runtime.cjs");
        std::fs::write(
            &script,
            FAKE_RUNTIME.replace("PINNED_VERSION", PINNED_DSH_VERSION),
        )
        .unwrap();
        DshRuntime::start(RuntimeConfig {
            command: std::env::var_os("DSH_ACP_TEST_NODE")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("node")),
            prefix_args: vec![script.display().to_string()],
            profile: "sdk".to_string(),
            home: Some(directory.join("home")),
            runtime_modules: None,
            api_key: None,
            base_url: None,
            data_dir: directory.join("data"),
            request_timeout: Duration::from_secs(60),
            disable_web: false,
            system_prompt: None,
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn reverse_requests_are_claimed_by_one_turn_only() {
        let temp = tempfile::tempdir().unwrap();
        let runtime = start_fake_runtime(temp.path()).await;
        let request =
            json!({"jsonrpc": "2.0", "id": 7, "method": "approval/request", "params": {}});
        assert!(runtime.claim_request(&request));
        assert!(!runtime.claim_request(&request), "one turn must answer it");
        // A message without an id has no response to race over.
        let notification = json!({"jsonrpc": "2.0", "method": "note", "params": {}});
        assert!(runtime.claim_request(&notification));
        assert!(runtime.claim_request(&notification));
        runtime.close().await;
    }

    #[tokio::test]
    async fn session_wait_outlasts_the_request_timeout() {
        let temp = tempfile::tempdir().unwrap();
        let runtime = start_fake_runtime(temp.path()).await;
        runtime.set_request_timeout(Duration::from_millis(500));
        // The turn takes four times longer than the request timeout.
        runtime.wait_session("wait-2000".to_string()).await.unwrap();
        // Other requests still have the deadline.
        let slow = runtime
            .request("dsh/slow", json!({"delayMs": 2000}))
            .await
            .unwrap_err();
        assert!(
            format!("{slow:?}").contains("did not answer dsh/slow within 500ms"),
            "{slow:?}"
        );
        runtime.close().await;
    }

    #[tokio::test]
    async fn runtime_exit_fails_a_pending_wait_and_later_requests() {
        let temp = tempfile::tempdir().unwrap();
        let runtime = start_fake_runtime(temp.path()).await;
        let wait = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.wait_session("wait-600000".to_string()).await }
        });
        // Let the wait reach the runtime before it exits.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let exit = runtime.request("dsh/exit", json!({})).await.unwrap_err();
        assert!(format!("{exit:?}").contains("stdout closed"), "{exit:?}");
        let wait = tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .expect("a wait must not outlive the runtime")
            .unwrap()
            .unwrap_err();
        assert!(format!("{wait:?}").contains("stdout closed"), "{wait:?}");
        let later = tokio::time::timeout(
            Duration::from_secs(10),
            runtime.wait_session("wait-600000".to_string()),
        )
        .await
        .expect("a wait on a dead runtime must not hang")
        .unwrap_err();
        assert!(format!("{later:?}").contains("stdout closed"), "{later:?}");
    }

    #[tokio::test]
    async fn dropping_a_wait_releases_its_pending_entry() {
        let temp = tempfile::tempdir().unwrap();
        let runtime = start_fake_runtime(temp.path()).await;
        let abandoned = tokio::time::timeout(
            Duration::from_millis(200),
            runtime.wait_session("wait-600000".to_string()),
        )
        .await;
        assert!(abandoned.is_err());
        assert!(runtime.inner.pending.lock().unwrap().replies.is_empty());
        runtime.close().await;
    }
}
