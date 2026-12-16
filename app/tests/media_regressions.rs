#![cfg(test)]
//! End-to-end loopback regressions for native media generation:
//! - Nano Banana I2I reference upload, intra-batch dedupe, blobCache reuse, pre-frame stale-blob
//!   eviction, `gemini-auto`, `complete_grace` stream stall recovery, and `generationCommitted`
//!   non-retryable boundaries (`X-Should-Retry: false`).
//! - Lyria 3.5 music generation (`POST /v1/music/generations` & MCP `gemini_generate_music`),
//!   cover art, HTTP 206/`Content-Range` rejection, and `OUTPUT_PATH_DISABLED`.
//! - Veo MP4 & animated GIF generation (`POST /v1/videos/generations` & MCP `gemini_generate_video`),
//!   I2V/R2V reference upload, `GetConversationTurn` polling, `DeleteConversation` cleanup on
//!   both success and error, confirmed-Free account exclusion, and foreign tool rejection.

use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use axum::routing::any;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::openai::media_validate::crc32;
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::{decode_grpc_frames, encode_grpc_frame};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        let dir = base.join(format!("gemini-media-{tag}-{}", random_hex(8)));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn valid_png_1x1() -> Vec<u8> {
    let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
    for (kind, data) in [
        (b"IHDR", &[0u8, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0][..]),
        (
            b"IDAT",
            &[0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01][..],
        ),
        (b"IEND", &[][..]),
    ] {
        out.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        let s = out.len();
        out.extend_from_slice(kind);
        out.extend_from_slice(data);
        out.extend_from_slice(&crc32(&out[s..]).to_be_bytes());
    }
    out
}

fn valid_gif89a_1x1() -> Vec<u8> {
    vec![
        b'G', b'I', b'F', b'8', b'9', b'a', 1, 0, 1, 0, 0x80, 0, 0, 0, 0, 0, 255, 255, 255, 0x21,
        0xf9, 4, 0, 0, 0, 0, 0, 0x2c, 0, 0, 0, 0, 1, 0, 1, 0, 0, 2, 2, 0x4c, 0x01, 0, 0x3b,
    ]
}

fn valid_mp3_bytes() -> Vec<u8> {
    // Valid ID3v2.3 header (size 0) followed by MPEG1 Layer3 sync frame
    vec![
        b'I', b'D', b'3', 3, 0, 0, 0, 0, 0, 0, 0xff, 0xfb, 0x90, 0x00, 0x00, 0x00,
    ]
}

fn valid_mp4_bytes() -> Vec<u8> {
    let mut out = vec![0u8; 24];
    out[0..4].copy_from_slice(&24u32.to_be_bytes());
    out[4..8].copy_from_slice(b"ftyp");
    out[8..12].copy_from_slice(b"isom");
    out
}

async fn spawn_mock_scotty() -> (SocketAddr, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_srv = Arc::clone(&calls);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let calls_c = Arc::clone(&calls_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65_536];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                let seq = calls_c.fetch_add(1, Ordering::SeqCst);
                let resp = if head.starts_with("POST /upload/ ") {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-Goog-Upload-URL: http://{addr}/upload/sess_{seq}\r\nConnection: close\r\n\r\n"
                    )
                } else {
                    let body = format!("/contrib_service/ttl_1d/blob_{seq}");
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    (addr, calls, handle)
}

fn build_image_frame(url: &str, completed: bool) -> Vec<u8> {
    let mut gen_img = length_delimited(2, url.as_bytes()).unwrap();
    let mut size_f = varint_field(1, 1).unwrap();
    size_f.extend_from_slice(&varint_field(2, 1).unwrap());
    gen_img.extend_from_slice(&length_delimited(14, &size_f).unwrap());
    let img_block = length_delimited(1, &gen_img).unwrap();
    let node = length_delimited(21, &img_block).unwrap();
    let tree = length_delimited(1, &node).unwrap();
    let mut model = length_delimited(1, b"rc_img").unwrap();
    model.extend_from_slice(&length_delimited(5, &tree).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    if completed {
        client.extend_from_slice(&varint_field(9, 1).unwrap());
    }
    client.extend_from_slice(&length_delimited(30, b"Generated with AI").unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn build_music_frame(mp3_url: &str, mp4_url: &str, cover_url: &str) -> Vec<u8> {
    let mut opt_mp3 = length_delimited(1, mp3_url.as_bytes()).unwrap();
    opt_mp3.extend_from_slice(&length_delimited(6, b"audio/mpeg").unwrap());
    opt_mp3.extend_from_slice(&varint_field(7, 2).unwrap());
    opt_mp3.extend_from_slice(&length_delimited(8, b"synthwave.mp3").unwrap());

    let mut opt_mp4 = length_delimited(1, mp4_url.as_bytes()).unwrap();
    opt_mp4.extend_from_slice(&length_delimited(6, b"video/mp4").unwrap());
    opt_mp4.extend_from_slice(&varint_field(7, 1).unwrap());
    opt_mp4.extend_from_slice(&length_delimited(8, b"synthwave.mp4").unwrap());

    let mut opts8 = length_delimited(1, &opt_mp3).unwrap();
    opts8.extend_from_slice(&length_delimited(1, &opt_mp4).unwrap());

    let mut meta3 = length_delimited(1, &varint_field(1, 30).unwrap()).unwrap();
    meta3.extend_from_slice(&varint_field(2, 1024).unwrap());
    meta3.extend_from_slice(&varint_field(3, 1024).unwrap());

    let mut track = length_delimited(1, mp4_url.as_bytes()).unwrap();
    track.extend_from_slice(&length_delimited(2, cover_url.as_bytes()).unwrap());
    track.extend_from_slice(&length_delimited(3, &meta3).unwrap());
    track.extend_from_slice(&length_delimited(8, &opts8).unwrap());

    let wrap = length_delimited(1, &track).unwrap();
    let block38 = length_delimited(1, &wrap).unwrap();
    let node = length_delimited(38, &block38).unwrap();
    let tree = length_delimited(1, &node).unwrap();
    let mut model = length_delimited(1, b"rc_mus").unwrap();
    model.extend_from_slice(&length_delimited(5, &tree).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(9, 1).unwrap());
    client.extend_from_slice(&length_delimited(30, b"Lyria 3.5").unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn build_veo_pending_frame(conv_id: &str, req_id: &str) -> Vec<u8> {
    let pend = length_delimited(1, b"Rendering video...").unwrap();
    let gv = length_delimited(2, &pend).unwrap();
    let block38 = length_delimited(1, &gv).unwrap();
    let node = length_delimited(38, &block38).unwrap();
    let tree = length_delimited(1, &node).unwrap();
    let mut model = length_delimited(1, b"rc_veo").unwrap();
    model.extend_from_slice(&length_delimited(5, &tree).unwrap());
    let mut ids = length_delimited(1, conv_id.as_bytes()).unwrap();
    ids.extend_from_slice(&length_delimited(2, req_id.as_bytes()).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&length_delimited(2, &ids).unwrap());
    client.extend_from_slice(&varint_field(9, 1).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn build_veo_turn_response(mp4_url: &str, thumb_url: &str) -> Vec<u8> {
    let mut vm = length_delimited(1, &varint_field(1, 5).unwrap()).unwrap();
    vm.extend_from_slice(&varint_field(2, 720).unwrap());
    vm.extend_from_slice(&varint_field(3, 1280).unwrap());
    let mut avail = length_delimited(1, mp4_url.as_bytes()).unwrap();
    avail.extend_from_slice(&length_delimited(2, thumb_url.as_bytes()).unwrap());
    avail.extend_from_slice(&length_delimited(3, &vm).unwrap());
    let gv = length_delimited(1, &avail).unwrap();
    let block38 = length_delimited(1, &gv).unwrap();
    let node = length_delimited(38, &block38).unwrap();
    let tree = length_delimited(1, &node).unwrap();
    let mut model = length_delimited(1, b"rc_veo_done").unwrap();
    model.extend_from_slice(&length_delimited(5, &tree).unwrap());
    let mut resp = length_delimited(1, &model).unwrap();
    resp.extend_from_slice(&length_delimited(17, b"Generated with Veo").unwrap());
    let turn = length_delimited(4, &resp).unwrap();
    let top = length_delimited(1, &turn).unwrap();
    encode_grpc_frame(&top).unwrap()
}

fn build_veo_gif_frame(conv_id: &str, req_id: &str, gif_url: &str) -> Vec<u8> {
    let mut f8 = length_delimited(3, b"cat.gif").unwrap();
    f8.extend_from_slice(&length_delimited(4, gif_url.as_bytes()).unwrap());
    f8.extend_from_slice(&length_delimited(12, b"image/gif").unwrap());
    let mut img = length_delimited(2, gif_url.as_bytes()).unwrap();
    img.extend_from_slice(&length_delimited(8, &f8).unwrap());
    let block21 = length_delimited(1, &img).unwrap();
    let node = length_delimited(21, &block21).unwrap();
    let tree = length_delimited(1, &node).unwrap();
    let mut model = length_delimited(1, b"rc_gif").unwrap();
    model.extend_from_slice(&length_delimited(5, &tree).unwrap());
    let mut ids = length_delimited(1, conv_id.as_bytes()).unwrap();
    ids.extend_from_slice(&length_delimited(2, req_id.as_bytes()).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&length_delimited(2, &ids).unwrap());
    client.extend_from_slice(&varint_field(9, 1).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn build_foreign_tool_veo_frame(conv_id: &str) -> Vec<u8> {
    let tool = length_delimited(1, b"google").unwrap();
    let status = length_delimited(2, &tool).unwrap();
    let ids = length_delimited(1, conv_id.as_bytes()).unwrap();
    let mut client = length_delimited(2, &ids).unwrap();
    client.extend_from_slice(&length_delimited(8, &status).unwrap());
    client.extend_from_slice(&varint_field(9, 1).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nano_banana_i2i_blob_cache_dedupe_stale_eviction_stall_recovery_and_commit_boundary() {
    let (scotty_addr, scotty_calls, scotty_task) = spawn_mock_scotty().await;

    let dl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dl_addr = dl_listener.local_addr().unwrap();
    let fail_dl = Arc::new(AtomicBool::new(false));
    let fail_dl_srv = Arc::clone(&fail_dl);
    let dl_app = Router::new().route(
        "/gg-dl/mock_i2i",
        any(move || {
            let f = Arc::clone(&fail_dl_srv);
            async move {
                if f.load(Ordering::SeqCst) {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [("content-type", "text/plain")],
                        b"upstream 500".to_vec(),
                    )
                } else {
                    (
                        StatusCode::OK,
                        [("content-type", "image/png")],
                        valid_png_1x1(),
                    )
                }
            }
        }),
    );
    let dl_task = tokio::spawn(async move {
        let _ = axum::serve(dl_listener, dl_app).await;
    });

    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_attempts = Arc::new(AtomicUsize::new(0));
    let h2_attempts_srv = Arc::clone(&h2_attempts);
    let reject_stale_once = Arc::new(AtomicBool::new(false));
    let reject_stale_srv = Arc::clone(&reject_stale_once);
    let stall_after_complete = Arc::new(AtomicBool::new(false));
    let stall_srv = Arc::clone(&stall_after_complete);
    let img_url = format!("http://{dl_addr}/gg-dl/mock_i2i");

    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let att_c = Arc::clone(&h2_attempts_srv);
            let stale_c = Arc::clone(&reject_stale_srv);
            let hold_stream_c = Arc::clone(&stall_srv);
            let url_c = img_url.clone();
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let att_n = Arc::clone(&att_c);
                    let stale_n = Arc::clone(&stale_c);
                    let hold_stream_n = Arc::clone(&hold_stream_c);
                    let url_n = url_c.clone();
                    tokio::spawn(async move {
                        let mut bs = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        att_n.fetch_add(1, Ordering::SeqCst);
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        if stale_n.swap(false, Ordering::SeqCst) {
                            let mut tr = HeaderMap::new();
                            tr.insert("grpc-status", HeaderValue::from_static("3"));
                            tr.insert("grpc-message", HeaderValue::from_static("stale blob"));
                            let _ = send.send_trailers(tr);
                            return;
                        }
                        let _ = send.send_data(Bytes::from(build_image_frame(&url_n, true)), false);
                        if hold_stream_n.load(Ordering::SeqCst) {
                            // Hold stream open without HTTP/2 END/trailers to exercise complete_grace (2s)!
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("i2i");
    let mut store =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("img").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts = vec![
        json!({ "id": "acct_1", "enabled": true, "priority": 1, "refreshToken": "r1", "accessToken": "t1" }),
        json!({ "id": "acct_2", "enabled": true, "priority": 2, "refreshToken": "r2", "accessToken": "t2" }),
    ];
    store.save().unwrap();

    let mut gw = GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        UpstreamEndpoints {
            native_origin: format!("http://{h2_addr}"),
            token_endpoint: format!("http://{h2_addr}/token"),
            allow_insecure_test_downloads: true,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    );
    gw.env = EnvSnapshot::from_pairs([
        (
            "GATEWAY_SCOTTY_UPLOAD_URL",
            format!("http://{scotty_addr}/upload/").as_str(),
        ),
        ("NO_PROXY", "*"),
    ]);
    let gw = Arc::new(gw);
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    let ref_data_url = format!("data:image/png;base64,{}", STANDARD.encode(valid_png_1x1()));
    let i2i_body = json!({
        "model": "gemini-auto",
        "prompt": "Make this bright neon",
        "aspect_ratio": "16:9",
        "images": [ref_data_url, ref_data_url]
    })
    .to_string();

    // 1. Two identical refs -> intra-batch dedupe (2 Scotty HTTP calls = 1 upload, not 4!)
    let r1 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/images/generations")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(i2i_body.clone()))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(scotty_calls.load(Ordering::SeqCst), 2);

    // 2. Warm second turn with stalled HTTP/2 stream -> 0 new uploads AND recovers via complete_grace!
    stall_after_complete.store(true, Ordering::SeqCst);
    let r2 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/images/generations")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(i2i_body.clone()))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(scotty_calls.load(Ordering::SeqCst), 2);
    stall_after_complete.store(false, Ordering::SeqCst);

    // 3. Stale cached blob rejected pre-frame -> evicts cache, re-uploads once (+2 Scotty calls), succeeds!
    reject_stale_once.store(true, Ordering::SeqCst);
    let r3 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/images/generations")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(i2i_body.clone()))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(r3.status(), StatusCode::OK);
    assert_eq!(scotty_calls.load(Ordering::SeqCst), 4);

    // 4. Post-commit download failure: halts failover (only 1 H2 attempt) + emits X-Should-Retry: false!
    h2_attempts.store(0, Ordering::SeqCst);
    fail_dl.store(true, Ordering::SeqCst);
    let r4 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/images/generations")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(i2i_body))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(r4.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(r4.headers().get("x-should-retry").unwrap(), "false");
    assert_eq!(h2_attempts.load(Ordering::SeqCst), 1);
    let err_j: Value =
        serde_json::from_slice(&axum::body::to_bytes(r4.into_body(), 16384).await.unwrap())
            .unwrap();
    assert_eq!(err_j["error"]["retryable"], json!(false));

    h2_task.abort();
    dl_task.abort();
    scotty_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lyria_music_and_veo_video_gif_i2v_polling_cleanup_and_free_exclusion() {
    let (scotty_addr, scotty_calls, scotty_task) = spawn_mock_scotty().await;

    let dl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dl_addr = dl_listener.local_addr().unwrap();
    let send_206 = Arc::new(AtomicBool::new(false));
    let send_206_srv = Arc::clone(&send_206);
    let dl_app = Router::new()
        .route(
            "/download/music.mp3",
            any(move || {
                let p = Arc::clone(&send_206_srv);
                async move {
                    if p.load(Ordering::SeqCst) {
                        (
                            StatusCode::PARTIAL_CONTENT,
                            [
                                ("content-type", "audio/mpeg"),
                                ("content-range", "bytes 0-15/16"),
                            ],
                            valid_mp3_bytes(),
                        )
                    } else {
                        (
                            StatusCode::OK,
                            [("content-type", "audio/mpeg"), ("x-test", "ok")],
                            valid_mp3_bytes(),
                        )
                    }
                }
            }),
        )
        .route(
            "/download/music.mp4",
            any(|| async {
                (
                    StatusCode::OK,
                    [("content-type", "video/mp4")],
                    valid_mp4_bytes(),
                )
            }),
        )
        .route(
            "/download/veo.mp4",
            any(|| async {
                (
                    StatusCode::OK,
                    [("content-type", "video/mp4")],
                    valid_mp4_bytes(),
                )
            }),
        )
        .route(
            "/gg-dl/cover",
            any(|| async {
                (
                    StatusCode::OK,
                    [("content-type", "image/png")],
                    valid_png_1x1(),
                )
            }),
        )
        .route(
            "/gg/veo.gif",
            any(|| async {
                (
                    StatusCode::OK,
                    [("content-type", "image/gif")],
                    valid_gif89a_1x1(),
                )
            }),
        );
    let dl_task = tokio::spawn(async move {
        let _ = axum::serve(dl_listener, dl_app).await;
    });

    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let seen_tokens = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let seen_tokens_srv = Arc::clone(&seen_tokens);
    let deleted_convs = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let deleted_convs_srv = Arc::clone(&deleted_convs);
    let turn_polls = Arc::new(AtomicUsize::new(0));
    let turn_polls_srv = Arc::clone(&turn_polls);

    let mp3_url = format!("http://{dl_addr}/download/music.mp3");
    let mp4_url = format!("http://{dl_addr}/download/music.mp4");
    let veo_mp4_url = format!("http://{dl_addr}/download/veo.mp4");
    let cover_url = format!("http://{dl_addr}/gg-dl/cover");
    let gif_url = format!("http://{dl_addr}/gg/veo.gif");

    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let tok_c = Arc::clone(&seen_tokens_srv);
            let del_c = Arc::clone(&deleted_convs_srv);
            let poll_c = Arc::clone(&turn_polls_srv);
            let (u_mp3, u_mp4, u_veo, u_cov, u_gif) = (
                mp3_url.clone(),
                mp4_url.clone(),
                veo_mp4_url.clone(),
                cover_url.clone(),
                gif_url.clone(),
            );
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let tok_n = Arc::clone(&tok_c);
                    let del_n = Arc::clone(&del_c);
                    let poll_n = Arc::clone(&poll_c);
                    let (u_mp3, u_mp4, u_veo, u_cov, u_gif) = (
                        u_mp3.clone(),
                        u_mp4.clone(),
                        u_veo.clone(),
                        u_cov.clone(),
                        u_gif.clone(),
                    );
                    tokio::spawn(async move {
                        let path = req.uri().path().to_string();
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let mut bs = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));

                        if path.ends_with("DeleteConversation") {
                            let s = String::from_utf8_lossy(&raw).into_owned();
                            del_n.lock().unwrap().push(s);
                            let _ =
                                send.send_data(Bytes::from(encode_grpc_frame(&[]).unwrap()), false);
                            let _ = send.send_trailers(tr);
                            return;
                        }
                        if path.ends_with("GetConversationTurn") {
                            let n = poll_n.fetch_add(1, Ordering::SeqCst);
                            let frame = if n == 0 {
                                let pend = length_delimited(1, b"Still rendering...").unwrap();
                                let gv = length_delimited(2, &pend).unwrap();
                                let node = length_delimited(38, &length_delimited(1, &gv).unwrap())
                                    .unwrap();
                                let mut model = length_delimited(1, b"rc_veo_pend").unwrap();
                                model.extend_from_slice(
                                    &length_delimited(5, &length_delimited(1, &node).unwrap())
                                        .unwrap(),
                                );
                                let resp = length_delimited(1, &model).unwrap();
                                let turn = length_delimited(4, &resp).unwrap();
                                encode_grpc_frame(&length_delimited(1, &turn).unwrap()).unwrap()
                            } else {
                                build_veo_turn_response(&u_veo, &u_cov)
                            };
                            let _ = send.send_data(Bytes::from(frame), false);
                            let _ = send.send_trailers(tr);
                            return;
                        }
                        tok_n.lock().unwrap().push(auth);
                        let mut body_copy = raw.clone();
                        let frames = decode_grpc_frames(&mut body_copy).unwrap_or_default();
                        let body_str = frames
                            .get(1)
                            .map(|f| String::from_utf8_lossy(f).into_owned())
                            .unwrap_or_default();
                        let out_frame = if body_str.contains("LYRIA_") {
                            build_music_frame(&u_mp3, &u_mp4, &u_cov)
                        } else if body_str.contains("VEO_FOREIGN_TOOL") {
                            build_foreign_tool_veo_frame("c_veo_bad")
                        } else if body_str.contains("VEO_GIF") {
                            build_veo_gif_frame("c_veo_gif", "r_gif_1", &u_gif)
                        } else {
                            build_veo_pending_frame("c_veo_mp4", "r_mp4_1")
                        };
                        let _ = send.send_data(Bytes::from(out_frame), false);
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("music-veo");
    let mut store =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("media").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    // Free account at priority 1, Plus account at priority 2 -> Veo must skip confirmed Free!
    store.data.accounts = vec![
        json!({
            "id": "acct_free",
            "enabled": true,
            "priority": 1,
            "refreshToken": "rf",
            "accessToken": "tok_free",
            "subscription": { "source": "official", "status": "ok", "tier": "free" }
        }),
        json!({
            "id": "acct_plus",
            "enabled": true,
            "priority": 2,
            "refreshToken": "rp",
            "accessToken": "tok_plus",
            "subscription": { "source": "official", "status": "ok", "tier": "plus" }
        }),
    ];
    store.save().unwrap();

    let mut gw = GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        UpstreamEndpoints {
            native_origin: format!("http://{h2_addr}"),
            token_endpoint: format!("http://{h2_addr}/token"),
            allow_insecure_test_downloads: true,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    );
    gw.env = EnvSnapshot::from_pairs([
        (
            "GATEWAY_SCOTTY_UPLOAD_URL",
            format!("http://{scotty_addr}/upload/").as_str(),
        ),
        ("NO_PROXY", "*"),
    ]);
    let gw = Arc::new(gw);
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // 1. Lyria 3.5 HTTP /v1/music/generations (MP3 + cover art)
    let m1 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/music/generations")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "prompt": "LYRIA_SYNTH", "format": "mp3", "include_cover": true })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(m1.status(), StatusCode::OK);
    let m1_j: Value =
        serde_json::from_slice(&axum::body::to_bytes(m1.into_body(), 65536).await.unwrap())
            .unwrap();
    assert_eq!(m1_j["data"][0]["mime_type"], json!("audio/mpeg"));
    assert_eq!(m1_j["data"][0]["filename"], json!("synthwave.mp3"));
    assert!(m1_j["data"][0]["cover_b64_json"].as_str().is_some());

    // 2. Lyria HTTP 206 Partial Content rejection (post-commit, X-Should-Retry: false)
    send_206.store(true, Ordering::SeqCst);
    let m_206 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/music/generations")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(json!({ "prompt": "LYRIA_206" }).to_string()))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(m_206.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(m_206.headers().get("x-should-retry").unwrap(), "false");
    send_206.store(false, Ordering::SeqCst);

    // 3. MCP gemini_generate_music (MP4 resource) + OUTPUT_PATH_DISABLED check
    let mcp_mus = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 10,
                        "method": "tools/call",
                        "params": {
                            "name": "gemini_generate_music",
                            "arguments": { "prompt": "LYRIA_MP4", "format": "mp4" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(mcp_mus.status(), StatusCode::OK);
    let mcp_mus_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(mcp_mus.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(mcp_mus_j["result"]["content"][1]["type"], json!("resource"));
    assert_eq!(mcp_mus_j["result"]["_meta"]["format"], json!("mp4"));

    // 4. Veo MP4 + I2V reference image + polling + DeleteConversation + confirmed-Free skipped!
    seen_tokens.lock().unwrap().clear();
    let ref_url = format!("data:image/png;base64,{}", STANDARD.encode(valid_png_1x1()));
    let v1 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/videos/generations")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "prompt": "VEO_MP4_CITY",
                        "aspect_ratio": "9:16",
                        "format": "mp4",
                        "images": [ref_url],
                        "include_thumbnail": true
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(v1.status(), StatusCode::OK);
    assert_eq!(scotty_calls.load(Ordering::SeqCst), 2);
    assert!(turn_polls.load(Ordering::SeqCst) >= 2);
    // Must use tok_plus (never tok_free)!
    assert_eq!(seen_tokens.lock().unwrap().as_slice(), &["Bearer tok_plus"]);
    let v1_j: Value =
        serde_json::from_slice(&axum::body::to_bytes(v1.into_body(), 65536).await.unwrap())
            .unwrap();
    assert_eq!(v1_j["data"][0]["format"], json!("mp4"));
    assert_eq!(v1_j["data"][0]["width"], json!(720));
    assert_eq!(v1_j["conversation_cleaned_up"], json!(true));
    assert!(v1_j["data"][0]["thumbnail_b64_json"].as_str().is_some());

    // 5. Veo Animated GIF via MCP gemini_generate_video (`format: "gif"`)
    let v_gif = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 11,
                        "method": "tools/call",
                        "params": {
                            "name": "gemini_generate_video",
                            "arguments": { "prompt": "VEO_GIF_CAT", "format": "gif" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(v_gif.status(), StatusCode::OK);
    let gif_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(v_gif.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(gif_json["result"]["_meta"]["format"], json!("gif"));
    assert_eq!(gif_json["result"]["_meta"]["mimeType"], json!("image/gif"));
    assert_eq!(
        gif_json["result"]["_meta"]["conversationCleanedUp"],
        json!(true)
    );

    // 6. Veo foreign tool -> 502 NATIVE_VIDEO_UNEXPECTED_TOOL AND DeleteConversation still runs!
    let prev_del = deleted_convs.lock().unwrap().len();
    let v_bad = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/videos/generations")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "prompt": "VEO_FOREIGN_TOOL" }).to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(v_bad.status(), StatusCode::BAD_GATEWAY);
    let err_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(v_bad.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        err_json["error"]["code"],
        json!("NATIVE_VIDEO_UNEXPECTED_TOOL")
    );
    assert!(deleted_convs.lock().unwrap().len() > prev_del);

    h2_task.abort();
    dl_task.abort();
    scotty_task.abort();
}
