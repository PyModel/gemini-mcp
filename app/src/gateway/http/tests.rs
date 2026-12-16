use super::*;
use crate::gateway::state::random_hex;

#[tokio::test]
async fn poisoned_store_fails_closed_but_shutdown_releases_lock() {
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gateway-poison-{}", random_hex(12)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    store.lock().unwrap();
    let app = GatewayApp::with_components(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    );
    let shared = Arc::clone(&app.store);
    let worker = std::thread::spawn(move || {
        let _guard = shared.lock().unwrap();
        panic!("simulate an interrupted update");
    });
    assert!(worker.join().is_err());
    assert!(app.store.is_poisoned());
    let request = Request::builder()
        .uri("/ready")
        .header("Host", "127.0.0.1:47821")
        .body(Body::empty())
        .unwrap();
    let response = app.handle(request).await;
    assert_eq!(response.status(), 500);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["error"]["code"], "INTERNAL_ERROR");
    app.shutdown();
    let mut reopened = StateStore::open(&dir, None, OpenMode::OpenExisting).unwrap();
    reopened.lock().unwrap();
    reopened.unlock();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rejects_malformed_percent_encoding_and_control_bytes() {
    for bad in [
        "%", "/%4", "/%zz", "/%4g", "/a%00b", "/a\u{1}", "/a\u{7f}", "/%%41",
    ] {
        assert!(has_bad_uri_encoding(bad), "{bad:?}");
    }
    for ok in ["/", "/%41", "/a%2Fb?q=%e2%9c%93", "/é", "/%0a"] {
        assert!(!has_bad_uri_encoding(ok), "{ok:?}");
    }
}
