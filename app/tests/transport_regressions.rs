#![cfg(test)]
//! End-to-end loopback regressions for transport & Terms RPC hardening:
//! - Proxy URL CRLF rejection
//! - Native Google `ToS` `RST_STREAM` (`TOS_STREAM_RESET` + `rstCode`) vs early socket close

use std::time::Duration;

use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::wire::proxy::resolve_proxy_for_url;
use gemini_gateway::wire::terms::accept_google_main_terms;
use serde_json::json;
use tokio::net::TcpListener;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_crlf_rejection_and_tos_rst_vs_early_close_diagnostics() {
    // Proxy env vars with CR/LF rejected prior to URL parsing
    let bad_env = EnvSnapshot::from_pairs([("HTTPS_PROXY", "http://127.0.0.1:8080\r\nX-Bad: 1")]);
    let target = url::Url::parse("https://example.com/").unwrap();
    assert!(resolve_proxy_for_url(&target, &bad_env).is_none());

    // Peer HTTP/2 RST_STREAM -> TOS_STREAM_RESET with rstCode vs socket close -> TOS_STREAM_CLOSED_EARLY
    let rst_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rst_addr = rst_listener.local_addr().unwrap();
    let rst_task = tokio::spawn(async move {
        if let Ok((tcp, _)) = rst_listener.accept().await
            && let Ok(mut conn) = h2::server::handshake(tcp).await
        {
            while let Some(Ok((_req, mut respond))) = conn.accept().await {
                respond.send_reset(h2::Reason::ENHANCE_YOUR_CALM);
            }
        }
    });

    let err_rst = accept_google_main_terms(
        &format!("http://{rst_addr}"),
        "ya29.test_tok",
        "en",
        Duration::from_secs(5),
        &EnvSnapshot::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(err_rst.code, "TOS_STREAM_RESET");
    let ev_rst = err_rst.terms_evidence().unwrap();
    assert_eq!(ev_rst["operation"], json!("version"));
    assert_eq!(ev_rst["rstCode"], json!(11)); // ENHANCE_YOUR_CALM = 0xb = 11

    // Raw socket drop immediately after TCP accept -> TOS_STREAM_CLOSED_EARLY (or reset)
    let drop_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let drop_addr = drop_listener.local_addr().unwrap();
    let drop_task = tokio::spawn(async move {
        if let Ok((tcp, _)) = drop_listener.accept().await
            && let Ok(mut conn) = h2::server::handshake(tcp).await
            && let Some(Ok((_req, _respond))) = conn.accept().await
        {
            drop(conn);
        }
    });

    let err_early = accept_google_main_terms(
        &format!("http://{drop_addr}"),
        "ya29.test_tok",
        "en",
        Duration::from_secs(5),
        &EnvSnapshot::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            err_early.code.as_str(),
            "TOS_STREAM_CLOSED_EARLY" | "TOS_STREAM_RESET"
        ),
        "got {}",
        err_early.code
    );
    assert!(err_early.terms_evidence().is_some());

    rst_task.abort();
    drop_task.abort();
}
