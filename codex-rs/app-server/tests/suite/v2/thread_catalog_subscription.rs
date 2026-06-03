use anyhow::Result;
use app_test_support::TestAppServer;
use app_test_support::create_fake_rollout;
use app_test_support::create_fake_rollout_with_source;
use app_test_support::to_response;
use codex_app_server_protocol::JSONRPCNotification;
use codex_app_server_protocol::JSONRPCResponse;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ThreadCatalogChangedNotification;
use codex_app_server_protocol::ThreadCatalogSubscribeParams;
use codex_app_server_protocol::ThreadListParams;
use codex_app_server_protocol::ThreadListResponse;
use codex_app_server_protocol::ThreadSetNameParams;
use codex_app_server_protocol::ThreadSetNameResponse;
use codex_app_server_protocol::ThreadSortKey;
use codex_protocol::protocol::SessionSource as CoreSessionSource;
use pretty_assertions::assert_eq;
use std::path::Path;
use tempfile::TempDir;
use tokio::time::Duration;
use tokio::time::timeout;

const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(10);
const NO_NOTIFICATION_TIMEOUT: Duration = Duration::from_millis(250);

#[tokio::test]
async fn catalog_subscription_reports_matching_thread_outside_loaded_page() -> Result<()> {
    let codex_home = TempDir::new()?;
    create_minimal_config(codex_home.path())?;
    let older_thread_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Older thread",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let newer_thread_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-05-00",
        "2025-01-05T12:05:00Z",
        "Newer thread",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    let mut app = TestAppServer::new(codex_home.path()).await?;
    timeout(DEFAULT_READ_TIMEOUT, app.initialize()).await??;

    let subscribe_id = app
        .send_raw_request(
            "thread/catalog/subscribe",
            Some(serde_json::to_value(ThreadCatalogSubscribeParams {
                subscription_id: "sidebar".to_string(),
                model_providers: Some(vec!["mock_provider".to_string()]),
                source_kinds: None,
                archived: None,
                cwd: None,
                search_term: None,
            })?),
        )
        .await?;
    let subscribe_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        app.read_stream_until_response_message(RequestId::Integer(subscribe_id)),
    )
    .await??;
    let _: codex_app_server_protocol::ThreadCatalogSubscribeResponse = to_response(subscribe_resp)?;

    let list_id = app
        .send_thread_list_request(ThreadListParams {
            cursor: None,
            limit: Some(1),
            sort_key: Some(ThreadSortKey::CreatedAt),
            sort_direction: None,
            model_providers: Some(vec!["mock_provider".to_string()]),
            source_kinds: None,
            archived: None,
            cwd: None,
            use_state_db_only: false,
            search_term: None,
        })
        .await?;
    let list_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        app.read_stream_until_response_message(RequestId::Integer(list_id)),
    )
    .await??;
    let page = to_response::<ThreadListResponse>(list_resp)?;
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].id, newer_thread_id);

    rename_thread(
        &mut app,
        older_thread_id.clone(),
        "Renamed outside first page",
    )
    .await?;

    let notification: JSONRPCNotification = timeout(
        DEFAULT_READ_TIMEOUT,
        app.read_stream_until_notification_message("thread/catalog/changed"),
    )
    .await??;
    let raw_params = notification
        .params
        .expect("thread/catalog/changed should have params");
    assert_eq!(raw_params["thread"].get("turns"), None);

    let changed: ThreadCatalogChangedNotification = serde_json::from_value(raw_params)?;
    assert_eq!(changed.subscription_id, "sidebar");
    assert_eq!(changed.thread.id, older_thread_id);
    assert_eq!(
        changed.thread.name.as_deref(),
        Some("Renamed outside first page")
    );
    assert_eq!(changed.thread.archived_at, None);

    Ok(())
}

#[tokio::test]
async fn catalog_subscription_defaults_match_thread_list_filters() -> Result<()> {
    let codex_home = TempDir::new()?;
    create_minimal_config(codex_home.path())?;
    let matching_thread_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Default provider CLI thread",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let other_provider_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-05-00",
        "2025-01-05T12:05:00Z",
        "Other provider CLI thread",
        Some("other_provider"),
        /*git_info*/ None,
    )?;
    let exec_thread_id = create_fake_rollout_with_source(
        codex_home.path(),
        "2025-01-05T12-10-00",
        "2025-01-05T12:10:00Z",
        "Default provider exec thread",
        Some("mock_provider"),
        /*git_info*/ None,
        CoreSessionSource::Exec,
    )?;

    let mut app = TestAppServer::new(codex_home.path()).await?;
    timeout(DEFAULT_READ_TIMEOUT, app.initialize()).await??;

    let subscribe_id = app
        .send_raw_request(
            "thread/catalog/subscribe",
            Some(serde_json::to_value(ThreadCatalogSubscribeParams {
                subscription_id: "sidebar".to_string(),
                model_providers: None,
                source_kinds: None,
                archived: None,
                cwd: None,
                search_term: None,
            })?),
        )
        .await?;
    let subscribe_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        app.read_stream_until_response_message(RequestId::Integer(subscribe_id)),
    )
    .await??;
    let _: codex_app_server_protocol::ThreadCatalogSubscribeResponse = to_response(subscribe_resp)?;

    rename_thread(&mut app, other_provider_id, "Ignored other provider").await?;
    assert!(
        timeout(
            NO_NOTIFICATION_TIMEOUT,
            app.read_stream_until_notification_message("thread/catalog/changed")
        )
        .await
        .is_err()
    );

    rename_thread(&mut app, exec_thread_id, "Ignored exec source").await?;
    assert!(
        timeout(
            NO_NOTIFICATION_TIMEOUT,
            app.read_stream_until_notification_message("thread/catalog/changed")
        )
        .await
        .is_err()
    );

    rename_thread(
        &mut app,
        matching_thread_id.clone(),
        "Included default provider CLI",
    )
    .await?;
    let notification: JSONRPCNotification = timeout(
        DEFAULT_READ_TIMEOUT,
        app.read_stream_until_notification_message("thread/catalog/changed"),
    )
    .await??;
    let changed: ThreadCatalogChangedNotification = serde_json::from_value(
        notification
            .params
            .expect("thread/catalog/changed should have params"),
    )?;
    assert_eq!(changed.thread.id, matching_thread_id);
    assert_eq!(
        changed.thread.name.as_deref(),
        Some("Included default provider CLI")
    );

    Ok(())
}

async fn rename_thread(app: &mut TestAppServer, thread_id: String, name: &str) -> Result<()> {
    let rename_id = app
        .send_thread_set_name_request(ThreadSetNameParams {
            thread_id,
            name: name.to_string(),
        })
        .await?;
    let rename_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        app.read_stream_until_response_message(RequestId::Integer(rename_id)),
    )
    .await??;
    let _: ThreadSetNameResponse = to_response(rename_resp)?;
    Ok(())
}

fn create_minimal_config(codex_home: &Path) -> std::io::Result<()> {
    let config_toml = codex_home.join("config.toml");
    std::fs::write(
        config_toml,
        r#"
model = "mock-model"
model_provider = "mock_provider"
approval_policy = "never"

[model_providers.mock_provider]
name = "mock_provider"
base_url = "http://localhost:1/v1"
"#,
    )
}
