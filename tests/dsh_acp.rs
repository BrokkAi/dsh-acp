//! End-to-end ACP coverage against the pinned official DSH runtime.

use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdin, Command},
    task::JoinHandle,
    time::{sleep, timeout},
};

const TEST_TIMEOUT: Duration = Duration::from_secs(120);

struct Peer {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<tokio::process::ChildStdout>,
    updates: Vec<Value>,
}

impl Peer {
    async fn spawn(home: &Path, data: &Path, base_url: &str) -> Self {
        let dsh_js = real_dsh_js();
        let mut child = Command::new(env!("CARGO_BIN_EXE_dsh-acp"))
            .arg("--dsh-js")
            .arg(dsh_js)
            .arg("--node")
            .arg(std::env::var("DSH_ACP_TEST_NODE").unwrap_or_else(|_| "node".to_string()))
            .arg("--dsh-home")
            .arg(home)
            .arg("--data-dir")
            .arg(data)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .env("DEEPSEEK_API_KEY", "dsh-acp-test")
            .env("DEEPSEEK_BASE_URL", base_url)
            .env_remove("DSH_ACP_DSH_COMMAND")
            .env_remove("DSH_ACP_DSH_JS")
            .env_remove("RUST_LOG")
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            stdin,
            stdout,
            updates: Vec::new(),
        }
    }

    async fn initialize(&mut self, version: u64) {
        let params = if version == 2 {
            json!({
                "protocolVersion": 2,
                "info": {"name": "dsh-acp-test", "version": "1"},
                "capabilities": {}
            })
        } else {
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {}
            })
        };
        let response = self.request(1, "initialize", params).await;
        assert_eq!(response["protocolVersion"], version);
    }

    async fn new_session(&mut self, id: u64, cwd: &Path) -> String {
        let response = self
            .request(
                id,
                "session/new",
                json!({"cwd": cwd, "mcpServers": [], "additionalDirectories": []}),
            )
            .await;
        response["sessionId"].as_str().unwrap().to_string()
    }

    async fn request(&mut self, id: u64, method: &str, params: Value) -> Value {
        self.start_request(id, method, params).await;
        self.await_response(id).await
    }

    async fn request_error(&mut self, id: u64, method: &str, params: Value) -> Value {
        self.start_request(id, method, params).await;
        timeout(TEST_TIMEOUT, async {
            loop {
                let message = self.next().await;
                if message.get("method").is_some() {
                    self.handle_server_message(message).await;
                    continue;
                }
                if message.get("id") == Some(&json!(id)) {
                    let error = message["error"].clone();
                    assert!(!error.is_null(), "expected an ACP error: {message}");
                    return error;
                }
            }
        })
        .await
        .expect("timed out waiting for ACP error")
    }

    async fn start_request(&mut self, id: u64, method: &str, params: Value) {
        self.write(json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        }))
        .await;
    }

    async fn notify(&mut self, method: &str, params: Value) {
        self.write(json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params
        }))
        .await;
    }

    async fn await_response(&mut self, id: u64) -> Value {
        timeout(TEST_TIMEOUT, async {
            loop {
                let message = self.next().await;
                if message.get("method").is_some() {
                    self.handle_server_message(message).await;
                    continue;
                }
                if message.get("id") == Some(&json!(id)) {
                    assert!(message.get("error").is_none(), "ACP error: {message}");
                    return message["result"].clone();
                }
            }
        })
        .await
        .expect("timed out waiting for ACP response")
    }

    async fn next(&mut self) -> Value {
        let mut line = String::new();
        let read = timeout(TEST_TIMEOUT, self.stdout.read_line(&mut line))
            .await
            .expect("timed out waiting for ACP output")
            .unwrap();
        assert_ne!(read, 0, "dsh-acp stdout closed");
        serde_json::from_str(&line).unwrap()
    }

    async fn handle_server_message(&mut self, message: Value) {
        match message.get("method").and_then(Value::as_str) {
            Some("session/update") => {
                self.updates.push(message["params"]["update"].clone());
            }
            Some("session/request_permission") => {
                let option = message["params"]["options"][0]["optionId"].clone();
                self.write(json!({
                    "jsonrpc": "2.0",
                    "id": message["id"],
                    "result": {"outcome": {"outcome": "selected", "optionId": option}}
                }))
                .await;
            }
            Some(method) => panic!("unexpected server request: {method}: {message}"),
            None => {}
        }
    }

    async fn wait_for_idle(&mut self) -> Value {
        timeout(TEST_TIMEOUT, async {
            loop {
                let message = self.next().await;
                if message.get("method") == Some(&json!("session/update")) {
                    let update = message["params"]["update"].clone();
                    if update["sessionUpdate"] == "state_update" && update["state"] == "idle" {
                        return update;
                    }
                    self.updates.push(update);
                } else {
                    self.handle_server_message(message).await;
                }
            }
        })
        .await
        .expect("ACP v2 prompt did not become idle")
    }

    fn streamed_text(&self) -> String {
        self.updates
            .iter()
            .filter(|update| update["sessionUpdate"] == "agent_message_chunk")
            .filter_map(|update| update["content"]["text"].as_str())
            .collect()
    }

    async fn write(&mut self, value: Value) {
        self.stdin
            .write_all(format!("{}\n", serde_json::to_string(&value).unwrap()).as_bytes())
            .await
            .unwrap();
        self.stdin.flush().await.unwrap();
    }

    async fn shutdown(self) {
        let mut child = self.child;
        drop(self.stdin);
        let status = timeout(TEST_TIMEOUT, child.wait())
            .await
            .expect("bridge did not exit")
            .unwrap();
        assert!(status.success(), "bridge exited with {status}");
    }
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v1_streams_from_real_dsh_and_reopens_the_persisted_session() {
    let server = MessagesServer::text("Hello from DSH", 2).await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let workspace = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(1).await;
    let session_id = peer.new_session(2, workspace.path()).await;
    let result = peer
        .request(
            3,
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Say hello"}]}),
        )
        .await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_eq!(peer.streamed_text(), "Hello from DSH");
    let forked = peer
        .request(
            4,
            "session/fork",
            json!({
                "sessionId": session_id,
                "cwd": workspace.path(),
                "mcpServers": [],
                "additionalDirectories": []
            }),
        )
        .await;
    let fork_id = forked["sessionId"].as_str().unwrap().to_string();
    peer.request(
        5,
        "session/prompt",
        json!({"sessionId": fork_id, "prompt": [{"type": "text", "text": "Continue"}]}),
    )
    .await;
    assert_eq!(peer.streamed_text(), "Hello from DSHHello from DSH");
    peer.request(6, "session/close", json!({"sessionId": fork_id}))
        .await;
    assert_eq!(server.requests().await, 2);

    peer.request(
        7,
        "session/set_mode",
        json!({"sessionId": session_id, "modeId": "plan"}),
    )
    .await;
    let configured = peer
        .request(
            8,
            "session/set_config_option",
            json!({
                "sessionId": session_id,
                "configId": "model",
                "value": "deepseek-v4-pro"
            }),
        )
        .await;
    assert!(
        configured["configOptions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|option| option["id"] == "model" && option["currentValue"] == "deepseek-v4-pro")
    );
    peer.request(
        9,
        "session/set_title",
        json!({"sessionId": session_id, "title": "DSH bridge test"}),
    )
    .await;
    peer.request(10, "session/close", json!({"sessionId": session_id}))
        .await;
    let listed = peer.request(11, "session/list", json!({})).await;
    assert!(
        listed["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|session| {
                session["sessionId"] == session_id && session["title"] == "DSH bridge test"
            })
    );
    peer.request(
        12,
        "session/resume",
        json!({"sessionId": session_id, "cwd": workspace.path(), "mcpServers": []}),
    )
    .await;
    peer.request(13, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v1_permission_request_controls_a_real_dsh_write() {
    let server = MessagesServer::permission_write().await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let workspace = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(1).await;
    let session_id = peer.new_session(2, workspace.path()).await;
    let result = peer
        .request(
            3,
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Write approved.txt"}]}),
        )
        .await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_eq!(
        std::fs::read_to_string(workspace.path().join("approved.txt")).unwrap(),
        "approved write"
    );
    assert_eq!(server.requests().await, 2);
    peer.request(4, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v1_initialize_advertises_additional_directories() {
    let server = MessagesServer::text("unused", 1).await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    let result = peer
        .request(
            1,
            "initialize",
            json!({"protocolVersion": 1, "clientCapabilities": {}}),
        )
        .await;
    assert!(
        result["agentCapabilities"]["sessionCapabilities"]["additionalDirectories"].is_object(),
        "v1 initialize must advertise additionalDirectories: {result}"
    );
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v2_initialize_advertises_additional_directories() {
    let server = MessagesServer::text("unused", 1).await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    let result = peer
        .request(
            1,
            "initialize",
            json!({
                "protocolVersion": 2,
                "info": {"name": "dsh-acp-test", "version": "1"},
                "capabilities": {}
            }),
        )
        .await;
    assert!(
        result["capabilities"]["session"]["additionalDirectories"].is_object(),
        "v2 initialize must advertise additionalDirectories: {result}"
    );
    peer.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v1_additional_directories_canonicalize_and_allow_file_and_bash_writes() {
    let workspace = TempDir::new().unwrap();
    let extra_real = extra_tempdir();
    let link_parent = TempDir::new().unwrap();
    let link = link_parent.path().join("extra-link");
    std::os::unix::fs::symlink(extra_real.path(), &link).unwrap();
    let canonical_extra = std::fs::canonicalize(extra_real.path()).unwrap();
    let file_target = canonical_extra.join("via-file-tool.txt");
    let bash_target = canonical_extra.join("via-bash.txt");
    let server = MessagesServer::scripted(
        vec![
            write_tool_response(&file_target, "file tool", "toolu_file"),
            text_response("file done"),
            bash_tool_response(
                &format!("printf 'bash tool' > {}", bash_target.display()),
                "toolu_bash",
            ),
            text_response("bash done"),
        ],
        4,
    )
    .await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(1).await;
    let created = peer
        .request(
            2,
            "session/new",
            json!({
                "cwd": workspace.path(),
                "mcpServers": [],
                "additionalDirectories": [link]
            }),
        )
        .await;
    let session_id = created["sessionId"].as_str().unwrap().to_string();
    let listed = peer.request(3, "session/list", json!({})).await;
    assert_eq!(
        listed_directories(&listed, &session_id),
        Some(vec![canonical_extra.to_string_lossy().into_owned()]),
        "list must report the canonical extra root: {listed}"
    );
    let result = peer
        .request(
            4,
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Write via file tool"}]}),
        )
        .await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_eq!(std::fs::read_to_string(&file_target).unwrap(), "file tool");
    let result = peer
        .request(
            5,
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Write via bash"}]}),
        )
        .await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_eq!(std::fs::read_to_string(&bash_target).unwrap(), "bash tool");
    assert_eq!(server.requests().await, 4);
    peer.request(6, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v1_resume_replaces_additional_directories_and_revokes_dropped_roots() {
    let workspace = TempDir::new().unwrap();
    let extra_a = extra_tempdir();
    let extra_b = extra_tempdir();
    let canonical_a = std::fs::canonicalize(extra_a.path()).unwrap();
    let canonical_b = std::fs::canonicalize(extra_b.path()).unwrap();
    let server = MessagesServer::scripted(
        vec![
            write_tool_response(&canonical_a.join("a1.txt"), "a1", "toolu_a1"),
            text_response("done"),
            write_tool_response(&canonical_a.join("a2.txt"), "a2", "toolu_a2"),
            text_response("done"),
            write_tool_response(&canonical_a.join("a3.txt"), "a3", "toolu_a3"),
            text_response("done"),
            write_tool_response(&canonical_b.join("b1.txt"), "b1", "toolu_b1"),
            text_response("done"),
            write_tool_response(&canonical_a.join("a4.txt"), "a4", "toolu_a4"),
            text_response("done"),
        ],
        10,
    )
    .await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(1).await;
    let created = peer
        .request(
            2,
            "session/new",
            json!({
                "cwd": workspace.path(),
                "mcpServers": [],
                "additionalDirectories": [canonical_a]
            }),
        )
        .await;
    let session_id = created["sessionId"].as_str().unwrap().to_string();
    let prompt =
        |text: &str| json!({"sessionId": session_id, "prompt": [{"type": "text", "text": text}]});
    let result = peer.request(3, "session/prompt", prompt("Write a1")).await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_eq!(
        std::fs::read_to_string(canonical_a.join("a1.txt")).unwrap(),
        "a1"
    );
    peer.request(4, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.request(
        5,
        "session/resume",
        json!({
            "sessionId": session_id,
            "cwd": workspace.path(),
            "mcpServers": [],
            "additionalDirectories": [canonical_a]
        }),
    )
    .await;
    let result = peer.request(6, "session/prompt", prompt("Write a2")).await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_eq!(
        std::fs::read_to_string(canonical_a.join("a2.txt")).unwrap(),
        "a2"
    );
    peer.request(7, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.request(
        8,
        "session/resume",
        json!({
            "sessionId": session_id,
            "cwd": workspace.path(),
            "mcpServers": [],
            "additionalDirectories": []
        }),
    )
    .await;
    let listed = peer.request(9, "session/list", json!({})).await;
    assert_eq!(
        listed_directories(&listed, &session_id),
        Some(vec![]),
        "resume with no directories must replace the stored list: {listed}"
    );
    let result = peer.request(10, "session/prompt", prompt("Write a3")).await;
    assert_eq!(result["stopReason"], "end_turn");
    assert!(
        !canonical_a.join("a3.txt").exists(),
        "dropped root must no longer be writable"
    );
    peer.request(11, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.request(
        12,
        "session/resume",
        json!({
            "sessionId": session_id,
            "cwd": workspace.path(),
            "mcpServers": [],
            "additionalDirectories": [canonical_b]
        }),
    )
    .await;
    let listed = peer.request(13, "session/list", json!({})).await;
    assert_eq!(
        listed_directories(&listed, &session_id),
        Some(vec![canonical_b.to_string_lossy().into_owned()]),
        "resume must report the replacement root: {listed}"
    );
    let result = peer.request(14, "session/prompt", prompt("Write b1")).await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_eq!(
        std::fs::read_to_string(canonical_b.join("b1.txt")).unwrap(),
        "b1"
    );
    peer.request(15, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.request(
        16,
        "session/load",
        json!({
            "sessionId": session_id,
            "cwd": workspace.path(),
            "mcpServers": [],
            "additionalDirectories": [canonical_a]
        }),
    )
    .await;
    let listed = peer.request(17, "session/list", json!({})).await;
    assert_eq!(
        listed_directories(&listed, &session_id),
        Some(vec![canonical_a.to_string_lossy().into_owned()]),
        "load must replace the stored roots: {listed}"
    );
    let result = peer.request(18, "session/prompt", prompt("Write a4")).await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_eq!(
        std::fs::read_to_string(canonical_a.join("a4.txt")).unwrap(),
        "a4"
    );
    assert_eq!(server.requests().await, 10);
    peer.request(19, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v1_fork_isolates_additional_directories_between_parent_and_child() {
    let workspace = TempDir::new().unwrap();
    let extra_a = extra_tempdir();
    let extra_b = extra_tempdir();
    let canonical_a = std::fs::canonicalize(extra_a.path()).unwrap();
    let canonical_b = std::fs::canonicalize(extra_b.path()).unwrap();
    let server = MessagesServer::scripted(
        vec![
            write_tool_response(&canonical_b.join("child.txt"), "child", "toolu_child"),
            text_response("done"),
            write_tool_response(
                &canonical_b.join("parent-attempt.txt"),
                "parent",
                "toolu_parent",
            ),
            text_response("done"),
            write_tool_response(
                &canonical_a.join("child-attempt.txt"),
                "child",
                "toolu_child2",
            ),
            text_response("done"),
        ],
        6,
    )
    .await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(1).await;
    let created = peer
        .request(
            2,
            "session/new",
            json!({
                "cwd": workspace.path(),
                "mcpServers": [],
                "additionalDirectories": [canonical_a]
            }),
        )
        .await;
    let parent_id = created["sessionId"].as_str().unwrap().to_string();
    let forked = peer
        .request(
            3,
            "session/fork",
            json!({
                "sessionId": parent_id,
                "cwd": workspace.path(),
                "mcpServers": [],
                "additionalDirectories": [canonical_b]
            }),
        )
        .await;
    let child_id = forked["sessionId"].as_str().unwrap().to_string();
    let listed = peer.request(4, "session/list", json!({})).await;
    assert_eq!(
        listed_directories(&listed, &parent_id),
        Some(vec![canonical_a.to_string_lossy().into_owned()]),
        "parent must keep its own root: {listed}"
    );
    assert_eq!(
        listed_directories(&listed, &child_id),
        Some(vec![canonical_b.to_string_lossy().into_owned()]),
        "child must list its fork root: {listed}"
    );
    let result = peer
        .request(
            5,
            "session/prompt",
            json!({"sessionId": child_id, "prompt": [{"type": "text", "text": "Write child"}]}),
        )
        .await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_eq!(
        std::fs::read_to_string(canonical_b.join("child.txt")).unwrap(),
        "child"
    );
    let result = peer
        .request(
            6,
            "session/prompt",
            json!({"sessionId": parent_id, "prompt": [{"type": "text", "text": "Write parent"}]}),
        )
        .await;
    assert_eq!(result["stopReason"], "end_turn");
    assert!(
        !canonical_b.join("parent-attempt.txt").exists(),
        "parent must not write into the child's root"
    );
    let result = peer
        .request(
            7,
            "session/prompt",
            json!({"sessionId": child_id, "prompt": [{"type": "text", "text": "Write child again"}]}),
        )
        .await;
    assert_eq!(result["stopReason"], "end_turn");
    assert!(
        !canonical_a.join("child-attempt.txt").exists(),
        "child must not write into the parent's root"
    );
    assert_eq!(server.requests().await, 6);
    peer.request(8, "session/close", json!({"sessionId": child_id}))
        .await;
    peer.request(9, "session/close", json!({"sessionId": parent_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v1_invalid_additional_directories_are_rejected_before_open() {
    let server = MessagesServer::text("unused", 1).await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let workspace = TempDir::new().unwrap();
    let file = workspace.path().join("file.txt");
    std::fs::write(&file, "not a directory").unwrap();
    let missing = workspace.path().join("missing");
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(1).await;
    for (index, directories) in [
        json!(["relative/dir"]),
        json!([missing.clone()]),
        json!([file.clone()]),
    ]
    .into_iter()
    .enumerate()
    {
        let error = peer
            .request_error(
                10 + index as u64,
                "session/new",
                json!({
                    "cwd": workspace.path(),
                    "mcpServers": [],
                    "additionalDirectories": directories
                }),
            )
            .await;
        assert!(
            error["code"].is_number(),
            "invalid roots must fail: {error}"
        );
    }
    let created = peer
        .request(
            20,
            "session/new",
            json!({"cwd": workspace.path(), "mcpServers": [], "additionalDirectories": []}),
        )
        .await;
    let session_id = created["sessionId"].as_str().unwrap().to_string();
    peer.request(21, "session/close", json!({"sessionId": session_id}))
        .await;
    let error = peer
        .request_error(
            22,
            "session/resume",
            json!({
                "sessionId": session_id,
                "cwd": workspace.path(),
                "mcpServers": [],
                "additionalDirectories": [missing.clone()]
            }),
        )
        .await;
    assert!(
        error["code"].is_number(),
        "invalid resume roots must fail: {error}"
    );
    peer.request(
        23,
        "session/resume",
        json!({"sessionId": session_id, "cwd": workspace.path(), "mcpServers": []}),
    )
    .await;
    let error = peer
        .request_error(
            24,
            "session/fork",
            json!({
                "sessionId": session_id,
                "cwd": workspace.path(),
                "mcpServers": [],
                "additionalDirectories": [missing.clone()]
            }),
        )
        .await;
    assert!(
        error["code"].is_number(),
        "invalid fork roots must fail: {error}"
    );
    peer.request(25, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v1_cancel_stops_the_real_dsh_model_stream() {
    let server = MessagesServer::hang().await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let workspace = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(1).await;
    let session_id = peer.new_session(2, workspace.path()).await;
    peer.start_request(
        3,
        "session/prompt",
        json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Wait forever"}]}),
    )
    .await;
    server.wait_until_requested().await;
    peer.notify("session/cancel", json!({"sessionId": session_id}))
        .await;
    let result = peer.await_response(3).await;
    assert_eq!(result["stopReason"], "cancelled");
    peer.request(4, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v2_keeps_asynchronous_prompt_acceptance_and_dsh_streaming() {
    let server = MessagesServer::text("V2 from DSH", 1).await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let workspace = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(2).await;
    let session_id = peer.new_session(2, workspace.path()).await;
    let accepted = peer
        .request(
            3,
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Say hello"}]}),
        )
        .await;
    assert!(accepted["messageId"].as_str().is_some());
    let idle = peer.wait_for_idle().await;
    assert_eq!(idle["stopReason"], "end_turn");
    assert_eq!(peer.streamed_text(), "V2 from DSH");
    server.requests().await;
    peer.request(4, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v2_cancel_settles_the_dsh_turn_to_idle() {
    let server = MessagesServer::hang().await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let workspace = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(2).await;
    let session_id = peer.new_session(2, workspace.path()).await;
    let accepted = peer
        .request(
            3,
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Wait forever"}]}),
        )
        .await;
    assert!(accepted["messageId"].as_str().is_some());
    server.wait_until_requested().await;
    peer.notify("session/cancel", json!({"sessionId": session_id}))
        .await;
    let idle = peer.wait_for_idle().await;
    assert_eq!(idle["stopReason"], "cancelled");
    peer.request(4, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v1_native_dsh_usage_sums_steps_and_reports_turn_deltas() {
    let first = json!({
        "inputTokens": 10,
        "outputTokens": 10,
        "cacheReadTokens": 7,
        "cacheWriteTokens": 3
    });
    let second = json!({
        "inputTokens": 4,
        "outputTokens": 2,
        "cacheReadTokens": 5,
        "cacheWriteTokens": 1
    });
    let third = json!({
        "inputTokens": 6,
        "outputTokens": 4,
        "cacheReadTokens": 2,
        "cacheWriteTokens": 1
    });
    let server = MessagesServer::scripted(
        vec![
            tool_write_response_with_usage(&first),
            text_response_with_usage("write completed", &second),
            text_response_with_usage("second answer", &third),
        ],
        3,
    )
    .await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let workspace = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(1).await;
    let session_id = peer.new_session(2, workspace.path()).await;

    let result = peer
        .request(
            3,
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Write approved.txt"}]}),
        )
        .await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_turn_usage(&result["usage"], 30, 12, 12, 4);
    assert_eq!(
        usage_updates(&peer),
        vec![30, 12],
        "context_used follows each model call, not the cumulative turn total"
    );
    assert_eq!(peer.streamed_text(), "write completed");

    let result = peer
        .request(
            4,
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Continue"}]}),
        )
        .await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_turn_usage(&result["usage"], 9, 4, 2, 1);
    assert_eq!(
        usage_updates(&peer),
        vec![30, 12, 13],
        "the second turn reports its own last call"
    );
    assert_eq!(peer.streamed_text(), "write completedsecond answer");
    assert_eq!(server.requests().await, 3);
    peer.request(5, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn v2_native_dsh_usage_sums_steps_and_reports_turn_deltas() {
    let first = json!({
        "inputTokens": 10,
        "outputTokens": 10,
        "cacheReadTokens": 7,
        "cacheWriteTokens": 3
    });
    let second = json!({
        "inputTokens": 4,
        "outputTokens": 2,
        "cacheReadTokens": 5,
        "cacheWriteTokens": 1
    });
    let third = json!({
        "inputTokens": 6,
        "outputTokens": 4,
        "cacheReadTokens": 2,
        "cacheWriteTokens": 1
    });
    let server = MessagesServer::scripted(
        vec![
            tool_write_response_with_usage(&first),
            text_response_with_usage("write completed", &second),
            text_response_with_usage("second answer", &third),
        ],
        3,
    )
    .await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let workspace = TempDir::new().unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(2).await;
    let session_id = peer.new_session(2, workspace.path()).await;

    let accepted = peer
        .request(
            3,
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Write approved.txt"}]}),
        )
        .await;
    assert!(accepted["messageId"].as_str().is_some());
    let idle = peer.wait_for_idle().await;
    assert_eq!(idle["stopReason"], "end_turn");
    assert_turn_usage(&idle["usage"], 30, 12, 12, 4);
    assert_eq!(
        usage_updates(&peer),
        vec![30, 12],
        "context_used follows each model call, not the cumulative turn total"
    );
    assert_eq!(peer.streamed_text(), "write completed");

    let accepted = peer
        .request(
            4,
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "Continue"}]}),
        )
        .await;
    assert!(accepted["messageId"].as_str().is_some());
    let idle = peer.wait_for_idle().await;
    assert_eq!(idle["stopReason"], "end_turn");
    assert_turn_usage(&idle["usage"], 9, 4, 2, 1);
    assert_eq!(
        usage_updates(&peer),
        vec![30, 12, 13],
        "the second turn reports its own last call"
    );
    assert_eq!(peer.streamed_text(), "write completedsecond answer");
    assert_eq!(server.requests().await, 3);
    peer.request(5, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn session_new_mounts_an_acp_mcp_server_in_dsh() {
    let server = MessagesServer::scripted(vec![], 0).await;
    let home = TempDir::new().unwrap();
    let data = TempDir::new().unwrap();
    let workspace = TempDir::new().unwrap();
    let fixture = workspace.path().join("mcp-server.mjs");
    std::fs::write(
        &fixture,
        r#"
import readline from 'node:readline';
const rl = readline.createInterface({ input: process.stdin });
for await (const line of rl) {
  const request = JSON.parse(line);
  if (request.id === undefined) continue;
  let result;
  if (request.method === 'initialize') {
    result = {
      protocolVersion: '2025-06-18',
      capabilities: { tools: {} },
      serverInfo: { name: 'fixture', version: '1.0.0' }
    };
  } else if (request.method === 'tools/list') {
    result = {
      tools: [{
        name: 'echo',
        description: 'Echo one value',
        inputSchema: {
          type: 'object',
          properties: { value: { type: 'string' } },
          required: ['value']
        }
      }]
    };
  } else {
    result = {};
  }
  process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: request.id, result }) + '\n');
}
"#,
    )
    .unwrap();
    let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
    peer.initialize(1).await;
    let created = peer
        .request(
            2,
            "session/new",
            json!({
                "cwd": workspace.path(),
                "mcpServers": [{
                    "name": "fixture",
                    "command": executable("node"),
                    "args": [fixture],
                    "env": []
                }],
                "additionalDirectories": []
            }),
        )
        .await;
    let session_id = created["sessionId"].as_str().unwrap().to_string();
    peer.request(3, "session/close", json!({"sessionId": session_id}))
        .await;
    peer.shutdown().await;
}

// Hard-won: Series 56: completed DSH replies lacked the AIR final-answer phase.
#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn final_answer_marker_follows_stream_and_never_marks_tool_commentary()
-> Result<(), Box<dyn std::error::Error>> {
    for version in [1, 2] {
        let mut tool = tool_write_response();
        tool.insert(1, json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}));
        tool.insert(2, json!({"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"I will write it."}}));
        tool.insert(3, json!({"type":"content_block_stop","index":1}));
        let mut answer = text_response("finished ");
        answer.insert(3, json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"now"}}));
        let server = MessagesServer::scripted(vec![tool, answer], 2).await;
        let home = TempDir::new()?;
        let data = TempDir::new()?;
        let workspace = TempDir::new()?;
        let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
        peer.initialize(version).await;
        let session_id = peer.new_session(2, workspace.path()).await;
        let result = peer.request(3, "session/prompt", json!({"sessionId":session_id,"prompt":[{"type":"text","text":"Write approved.txt"}]})).await;
        if version == 2 {
            assert_eq!(peer.wait_for_idle().await["stopReason"], "end_turn");
        } else {
            assert_eq!(result["stopReason"], "end_turn");
        }
        let chunks: Vec<_> = peer
            .updates
            .iter()
            .filter(|u| u["sessionUpdate"] == "agent_message_chunk")
            .collect();
        let markers: Vec<_> = chunks
            .iter()
            .filter(|u| u["_meta"]["jetbrains"]["air"]["phase"] == "final_answer")
            .collect();
        assert_eq!(markers.len(), 1, "{chunks:?}");
        let marker = markers[0];
        assert_eq!(marker["content"]["text"], "");
        let final_id = &marker["messageId"];
        let answer: String = chunks
            .iter()
            .filter(|u| &u["messageId"] == final_id)
            .filter_map(|u| u["content"]["text"].as_str())
            .collect();
        assert_eq!(answer, "finished now");
        assert!(
            chunks
                .iter()
                .any(|u| u["content"]["text"] == "I will write it." && u["messageId"] != *final_id)
        );
        assert_eq!(server.requests().await, 2);
        peer.request(4, "session/close", json!({"sessionId":session_id}))
            .await;
        peer.shutdown().await;
    }
    Ok(())
}

// Hard-won: Series 56: tool commentary must not become the final answer.
#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn empty_completion_after_tool_does_not_mark_commentary()
-> Result<(), Box<dyn std::error::Error>> {
    for version in [1, 2] {
        let mut tool = tool_write_response();
        tool.insert(1, json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}));
        tool.insert(2, json!({"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Writing it."}}));
        tool.insert(3, json!({"type":"content_block_stop","index":1}));
        let server = MessagesServer::scripted(vec![tool, text_response("")], 2).await;
        let home = TempDir::new()?;
        let data = TempDir::new()?;
        let workspace = TempDir::new()?;
        let mut peer = Peer::spawn(home.path(), data.path(), &server.base_url).await;
        peer.initialize(version).await;
        let session_id = peer.new_session(2, workspace.path()).await;
        let result = peer.request(3, "session/prompt", json!({"sessionId":session_id,"prompt":[{"type":"text","text":"Write approved.txt"}]})).await;
        if version == 2 {
            assert_eq!(peer.wait_for_idle().await["stopReason"], "end_turn");
        } else {
            assert_eq!(result["stopReason"], "end_turn");
        }
        assert_eq!(peer.streamed_text(), "Writing it.");
        assert!(
            !peer
                .updates
                .iter()
                .any(|u| u["_meta"]["jetbrains"]["air"]["phase"] == "final_answer"),
            "{:?}",
            peer.updates
        );
        assert_eq!(server.requests().await, 2);
        peer.request(4, "session/close", json!({"sessionId":session_id}))
            .await;
        peer.shutdown().await;
    }
    Ok(())
}

// Hard-won: Series 56: pi-ai replies need the same final marker as native DSH.
#[tokio::test]
#[ignore = "requires the pinned official DeepSeek Harness runtime"]
async fn openai_completions_provider_marks_final_after_tool()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        for index in 0..2 {
            let (mut socket, _) = listener.accept().await?;
            let _request = read_http_json(&mut socket).await;
            let deltas = if index == 0 {
                vec![
                    json!({"role":"assistant","reasoning_content":"Think carefully."}),
                    json!({"tool_calls":[{"index":0,"id":"call_123","type":"function","function":{"name":"read","arguments":""}}]}),
                    json!({"tool_calls":[{"index":0,"function":{"arguments":"{\"file_path\":\"input.txt\"}"}}]}),
                ]
            } else {
                vec![
                    json!({"role":"assistant","content":"Mock "}),
                    json!({"content":"answer."}),
                ]
            };
            let mut body = String::new();
            for delta in deltas {
                let event = json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","created":1,"model":"deepseek-v4-flash","choices":[{"index":0,"delta":delta,"finish_reason":null}]});
                body.push_str(&format!("data: {event}\n\n"));
            }
            let finish = if index == 0 { "tool_calls" } else { "stop" };
            let event = json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","created":1,"model":"deepseek-v4-flash","choices":[{"index":0,"delta":{},"finish_reason":finish}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}});
            body.push_str(&format!("data: {event}\n\ndata: [DONE]\n\n"));
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            socket.write_all(head.as_bytes()).await?;
            socket.write_all(body.as_bytes()).await?;
            socket.shutdown().await?;
        }
        Ok::<(), std::io::Error>(())
    });
    let home = TempDir::new()?;
    let data = TempDir::new()?;
    let workspace = TempDir::new()?;
    std::fs::write(workspace.path().join("input.txt"), "fixture")?;
    let profile = home.path().join("profiles/sdk");
    std::fs::create_dir_all(&profile)?;
    std::fs::write(
        profile.join("cordis.patch.yml"),
        format!(
            r#"- id: llm-deepseek
  disabled: true
- id: llm-pi-ai
  config:
    providers:
      deepseek-official:
        api: openai-completions
        baseURL: http://{address}/v1
        apiKeyEnv: DEEPSEEK_API_KEY
        defaultContextWindow: 131072
        defaultMaxTokens: 8192
        models:
          - id: deepseek-flash
            reasoningEfforts:
              high: high
"#
        ),
    )?;
    let mut peer = Peer::spawn(home.path(), data.path(), "http://127.0.0.1:1").await;
    peer.initialize(1).await;
    let session_id = peer.new_session(2, workspace.path()).await;
    let result = peer.request(3, "session/prompt", json!({"sessionId":session_id,"prompt":[{"type":"text","text":"Read input.txt and answer"}]})).await;
    assert_eq!(result["stopReason"], "end_turn");
    assert_eq!(peer.streamed_text(), "Mock answer.");
    assert!(
        peer.updates
            .iter()
            .any(|u| u["sessionUpdate"] == "agent_thought_chunk")
    );
    assert!(
        peer.updates
            .iter()
            .any(|u| u["sessionUpdate"] == "tool_call")
    );
    let marker = peer
        .updates
        .iter()
        .find(|u| u["_meta"]["jetbrains"]["air"]["phase"] == "final_answer")
        .expect("final marker");
    assert!(
        peer.updates
            .iter()
            .any(|u| u["messageId"] == marker["messageId"] && u["content"]["text"] == "Mock ")
    );
    server.await??;
    peer.request(4, "session/close", json!({"sessionId":session_id}))
        .await;
    peer.shutdown().await;
    Ok(())
}

fn real_dsh_js() -> PathBuf {
    std::env::var_os("DSH_ACP_REAL_DSH_JS")
        .map(PathBuf::from)
        .expect("DSH_ACP_REAL_DSH_JS must name @deepseek-ai/dsh/lib/bin.js")
}

fn executable(name: &str) -> PathBuf {
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|paths| std::env::split_paths(&paths).collect::<Vec<_>>())
        .map(|directory| directory.join(name))
        .find(|candidate| candidate.is_file())
        .unwrap_or_else(|| panic!("{name} is not on PATH"))
}

struct MessagesServer {
    base_url: String,
    requests: JoinHandle<usize>,
    observed: tokio::sync::watch::Receiver<usize>,
}

impl MessagesServer {
    async fn text(text: &'static str, expected: usize) -> Self {
        let responses = vec![text_response(text)];
        Self::scripted(responses, expected).await
    }

    async fn permission_write() -> Self {
        Self::scripted(
            vec![tool_write_response(), text_response("write completed")],
            2,
        )
        .await
    }

    async fn scripted(responses: Vec<Vec<Value>>, expected: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/anthropic", listener.local_addr().unwrap());
        let (observed_tx, observed) = tokio::sync::watch::channel(0);
        let requests = tokio::spawn(async move {
            for index in 0..expected {
                let (mut socket, _) = listener.accept().await.unwrap();
                let _ = read_http_json(&mut socket).await;
                observed_tx.send_replace(index + 1);
                let response = &responses[index.min(responses.len() - 1)];
                write_sse(&mut socket, response).await;
            }
            expected
        });
        Self {
            base_url,
            requests,
            observed,
        }
    }

    async fn hang() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/anthropic", listener.local_addr().unwrap());
        let (observed_tx, observed) = tokio::sync::watch::channel(0);
        let requests = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_json(&mut socket).await;
            observed_tx.send_replace(1);
            let body = sse(&[json!({
                "type": "message_start",
                "message": {
                    "id": "msg_hang",
                    "model": "deepseek-v4-flash",
                    "usage": {"input_tokens": 3, "output_tokens": 0}
                }
            })]);
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            socket
                .write_all(format!("{:x}\r\n{body}\r\n", body.len()).as_bytes())
                .await
                .unwrap();
            socket.flush().await.unwrap();
            sleep(Duration::from_secs(30)).await;
            1
        });
        Self {
            base_url,
            requests,
            observed,
        }
    }

    async fn wait_until_requested(&self) {
        let mut observed = self.observed.clone();
        timeout(TEST_TIMEOUT, async {
            while *observed.borrow() == 0 {
                observed.changed().await.unwrap();
            }
        })
        .await
        .expect("mock model did not receive the prompt");
    }

    async fn requests(self) -> usize {
        self.requests.await.unwrap()
    }
}

fn text_response(text: &str) -> Vec<Value> {
    vec![
        json!({"type":"message_start","message":{"id":"msg_text","model":"deepseek-v4-flash","usage":{"input_tokens":3,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}),
        json!({"type":"message_stop"}),
    ]
}

fn tool_write_response() -> Vec<Value> {
    tool_write_response_with_usage(&json!({
        "inputTokens": 10,
        "outputTokens": 10,
        "cacheReadTokens": 0,
        "cacheWriteTokens": 0
    }))
}

/// The fake Messages API usage fields DSH maps onto its disjoint counters.
fn wire_usage(usage: &Value) -> Value {
    json!({
        "input_tokens": usage["inputTokens"],
        "output_tokens": 0,
        "cache_read_input_tokens": usage["cacheReadTokens"],
        "cache_creation_input_tokens": usage["cacheWriteTokens"],
    })
}

fn text_response_with_usage(text: &str, usage: &Value) -> Vec<Value> {
    vec![
        json!({"type":"message_start","message":{"id":"msg_text","model":"deepseek-v4-flash","usage":wire_usage(usage)}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":usage["outputTokens"]}}),
        json!({"type":"message_stop"}),
    ]
}

fn tool_write_response_with_usage(usage: &Value) -> Vec<Value> {
    let arguments = json!({
        "file_path": "approved.txt",
        "content": "approved write",
        "sandbox_permissions": "danger-full-access",
        "justification": "The user asked for this exact file write."
    });
    vec![
        json!({"type":"message_start","message":{"id":"msg_tool","model":"deepseek-v4-flash","usage":wire_usage(usage)}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"write","input":{}}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":arguments.to_string()}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":usage["outputTokens"]}}),
        json!({"type":"message_stop"}),
    ]
}

/// A tempdir outside the sandbox's always-writable temp areas (`/tmp` and
/// `os.tmpdir()`): a granted root under one of those stays writable with or
/// without its grant, so revocation and isolation could not be observed.
fn extra_tempdir() -> TempDir {
    tempfile::Builder::new()
        .prefix("dsh-acp-extra-")
        .tempdir_in(env!("CARGO_MANIFEST_DIR"))
        .unwrap()
}

/// The `additionalDirectories` a `session/list` response reports for one
/// session: `Some` of the wire list (empty when the field is omitted), or
/// `None` when the session is not listed at all.
fn listed_directories(listed: &Value, session_id: &str) -> Option<Vec<String>> {
    let session = listed["sessions"]
        .as_array()?
        .iter()
        .find(|session| session["sessionId"] == session_id)?;
    Some(
        session["additionalDirectories"]
            .as_array()
            .map(|directories| {
                directories
                    .iter()
                    .filter_map(|directory| directory.as_str().map(ToOwned::to_owned))
                    .collect()
            })
            .unwrap_or_default(),
    )
}

/// A tool-call response with no sandbox escalation, so the call runs under
/// the session's `workspace-write` policy and its writable roots.
fn tool_call_response(id: &str, name: &str, input: &Value) -> Vec<Value> {
    vec![
        json!({"type":"message_start","message":{"id":"msg_tool","model":"deepseek-v4-flash","usage":{"input_tokens":3,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":id,"name":name,"input":{}}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":input.to_string()}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":3}}),
        json!({"type":"message_stop"}),
    ]
}

fn write_tool_response(file_path: &Path, content: &str, id: &str) -> Vec<Value> {
    tool_call_response(
        id,
        "write",
        &json!({"file_path": file_path.to_string_lossy(), "content": content}),
    )
}

fn bash_tool_response(command: &str, id: &str) -> Vec<Value> {
    tool_call_response(
        id,
        "bash",
        &json!({"description": "Write a file in the extra root", "command": command}),
    )
}

fn usage_updates(peer: &Peer) -> Vec<u64> {
    peer.updates
        .iter()
        .filter(|update| update["sessionUpdate"] == "usage_update")
        .filter_map(|update| update["used"].as_u64())
        .collect()
}

/// A turn-scoped usage report whose input includes cache tokens, as Mjolnir
/// prices it, with the cache buckets also declared separately.
fn assert_turn_usage(usage: &Value, input: u64, output: u64, read: u64, write: u64) {
    assert_eq!(usage["inputTokens"].as_u64(), Some(input), "usage: {usage}");
    assert_eq!(
        usage["outputTokens"].as_u64(),
        Some(output),
        "usage: {usage}"
    );
    assert_eq!(
        usage["totalTokens"].as_u64(),
        Some(input + output),
        "usage: {usage}"
    );
    assert_eq!(
        usage["cachedReadTokens"].as_u64(),
        Some(read),
        "usage: {usage}"
    );
    assert_eq!(
        usage["cachedWriteTokens"].as_u64(),
        Some(write),
        "usage: {usage}"
    );
    assert_eq!(
        usage["inputTokens"].as_u64().unwrap() + usage["outputTokens"].as_u64().unwrap(),
        usage["totalTokens"].as_u64().unwrap(),
        "input + output must equal total: {usage}"
    );
    assert_eq!(
        usage["_meta"]["mjolnir.dev/usage-scope"].as_str(),
        Some("turn"),
        "usage: {usage}"
    );
    assert!(
        usage.get("thoughtTokens").is_none(),
        "DeepSeek reports no separate reasoning count: {usage}"
    );
}

async fn read_http_json(socket: &mut TcpStream) -> Value {
    let mut bytes = Vec::new();
    let header_end = loop {
        let mut chunk = [0u8; 4096];
        let read = socket.read(&mut chunk).await.unwrap();
        assert!(read > 0);
        bytes.extend_from_slice(&chunk[..read]);
        if let Some(index) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let headers = String::from_utf8_lossy(&bytes[..header_end]);
    let content_length = headers
        .lines()
        .find_map(|line| {
            line.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .and_then(|value| value.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    while bytes.len() < header_end + content_length {
        let mut chunk = [0u8; 4096];
        let read = socket.read(&mut chunk).await.unwrap();
        assert!(read > 0);
        bytes.extend_from_slice(&chunk[..read]);
    }
    serde_json::from_slice(&bytes[header_end..header_end + content_length]).unwrap()
}

async fn write_sse(socket: &mut TcpStream, events: &[Value]) {
    let body = sse(events);
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
}

fn sse(events: &[Value]) -> String {
    events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {}\n\n",
                event["type"].as_str().unwrap(),
                serde_json::to_string(event).unwrap()
            )
        })
        .collect()
}
