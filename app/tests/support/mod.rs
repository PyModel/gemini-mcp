//! Helpers shared by the edge and admission regression crates: a temporary state directory,
//! mock upstream frames and a gateway wired to a loopback HTTP/2 mock.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use gemini_gateway::gateway::environment::{EnvSnapshot, apply_settings_env_defaults};
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::wire::oauth::{
    OAuthProfile, default_oauth_scopes, parse_oauth_profile_from_env,
};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use serde_json::Value;

pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(tag: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        let dir = base.join(format!("gemini-edge-{tag}-{}", random_hex(8)));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    pub fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub fn text_frame(text: &str, mode_cat: Option<u64>, downgrade: Option<u64>) -> Vec<u8> {
    let display = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"rc_edge").unwrap();
    model.extend_from_slice(&length_delimited(2, &display).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    if let Some(d) = downgrade {
        client.extend_from_slice(&varint_field(31, d).unwrap());
    }
    if let Some(m) = mode_cat {
        client.extend_from_slice(&varint_field(41, m).unwrap());
    }
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

pub fn done_frame() -> Vec<u8> {
    let outer = length_delimited(1003, &length_delimited(2, &[]).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

pub fn make_gw(
    dir: &std::path::Path,
    h2_addr: std::net::SocketAddr,
    policy: PoolPolicy,
    settings_patch: &Value,
    accounts: Vec<Value>,
    env: EnvSnapshot,
) -> (Arc<GatewayApp>, String) {
    let mut store = StateStore::open(
        &dir.join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    if !settings_patch
        .as_object()
        .is_none_or(serde_json::Map::is_empty)
    {
        store.update_settings(settings_patch).unwrap();
    }
    let api_key = store.create_key("edge").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts = accounts;
    store.runtime_oauth_profile = parse_oauth_profile_from_env(&env).unwrap().or_else(|| {
        Some(OAuthProfile {
            context: 2,
            enable_fst: true,
            client_id: "123456-mockclient.apps.googleusercontent.com".into(),
            client_secret: "mock-client-secret".into(),
            scopes: default_oauth_scopes(),
        })
    });
    apply_settings_env_defaults(&mut store, &env).unwrap();
    store.save().unwrap();
    let mut gw = GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(policy),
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
    gw.env = env;
    (Arc::new(gw), api_key)
}
