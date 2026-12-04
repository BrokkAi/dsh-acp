use std::path::PathBuf;

use dsh_acp::config::{Config, PermissionMode, ReasoningEffort};

#[tokio::test]
async fn a_relative_data_dir_creates_a_session() {
    let workspace = tempfile::tempdir().unwrap();
    let probe = PathBuf::from("target").join(format!("relative-probe-{}", uuid::Uuid::new_v4()));
    let config = Config {
        api_key: Some("test-key".to_string()),
        base_url: "http://localhost".to_string(),
        default_model: "deepseek-flash".to_string(),
        models: vec!["deepseek-flash".to_string()],
        data_dir: probe.clone(),
        permission_mode: PermissionMode::Ask,
        system_prompt: None,
        max_tokens: None,
        reasoning_effort: ReasoningEffort::High,
        context_chars: 1000,
        tool_output_bytes: 1000,
        http_timeout: std::time::Duration::from_secs(1),
        mcp_connect_timeout: std::time::Duration::from_secs(1),
        allow_insecure_mcp_http: false,
        disable_web: true,
        disable_prompt_suggestions: false,
        trace: false,
        dsh_command: PathBuf::from("dsh"),
        dsh_prefix_args: Vec::new(),
        dsh_profile: "sdk".to_string(),
        dsh_home: None,
        dsh_runtime_modules: None,
    };
    let store = dsh_acp::session::SessionStore::open(&config).await.unwrap();
    let result = store
        .create(workspace.path().to_path_buf(), Vec::new(), None, None)
        .await;
    let _ = std::fs::remove_dir_all(&probe);
    result.expect("a relative data directory must work like the documented default");
}
