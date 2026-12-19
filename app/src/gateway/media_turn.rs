//! Shared Robin `ProcessQuery` stream lifecycle & phase diagnostics for native media generation
//! (Nano Banana images & Lyria 3.5 music), plus shared best-effort `DeleteConversation` cleanup.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use http::{HeaderMap, HeaderValue};
use serde_json::{Map, Value};
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::provider::{CandidateAccount, UpstreamEndpoints, resolve_access_token};
use crate::gateway::state::StateStore;
use crate::wire::oauth::OAuthProfile;
use crate::wire::robin::{
    NATIVE_DELETE_CONVERSATION_PATH, decode_grpc_frames, decode_process_query_frame,
    extract_conversation_id_from_grpc_bytes,
};
use crate::wire::robin_media::{build_delete_conversation_wire, is_valid_conversation_id};
use crate::wire::transport::{H2ChunkPoll, H2Stream, send_h2_request};
use crate::wire::user_agent::outbound_user_agent_header;

pub const DEFAULT_MEDIA_POST_COMPLETE_GRACE: Duration = Duration::from_secs(2);
pub const DEFAULT_MEDIA_POST_ASSET_IDLE: Duration = Duration::from_secs(15);
pub const DEFAULT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);
pub const VEO_CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CLEANUP_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_MEDIA_STREAM_BUFFER_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaPhase {
    Init,
    Auth,
    Upload,
    Open,
    PreFrame,
    Generating,
    PostAsset,
    PostComplete,
    Download,
    DownloadAuthRefresh,
}

impl MediaPhase {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Init => "init",
            Self::Auth => "auth",
            Self::Upload => "upload",
            Self::Open => "open",
            Self::PreFrame => "pre_frame",
            Self::Generating => "generating",
            Self::PostAsset => "post_asset",
            Self::PostComplete => "post_complete",
            Self::Download => "download",
            Self::DownloadAuthRefresh => "download_auth_refresh",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaExitReason {
    WireEnd,
    CompleteGrace,
    AssetIdle,
}

impl MediaExitReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WireEnd => "wire_end",
            Self::CompleteGrace => "complete_grace",
            Self::AssetIdle => "asset_idle",
        }
    }
}

/// Non-sensitive phase & timing tracker for native media generation attempts (zero prompt/URL/PII).
#[derive(Debug, Clone)]
pub struct MediaDiagnostics {
    started_at: Instant,
    pub phase: MediaPhase,
    upload_started_at: Option<Instant>,
    pub upload_ms: Option<u64>,
    pub headers_ms: Option<u64>,
    pub first_frame_ms: Option<u64>,
    pub first_asset_ms: Option<u64>,
    pub model_completed_ms: Option<u64>,
    pub frame_count: usize,
    pub model_completed: bool,
    pub wire_ended: bool,
    pub exit_reason: Option<MediaExitReason>,
    pub generation_committed: bool,
}

impl Default for MediaDiagnostics {
    fn default() -> Self {
        Self::new()
    }
}

impl MediaDiagnostics {
    #[must_use]
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            phase: MediaPhase::Init,
            upload_started_at: None,
            upload_ms: None,
            headers_ms: None,
            first_frame_ms: None,
            first_asset_ms: None,
            model_completed_ms: None,
            frame_count: 0,
            model_completed: false,
            wire_ended: false,
            exit_reason: None,
            generation_committed: false,
        }
    }

    #[must_use]
    pub fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    pub fn set_phase(&mut self, next: MediaPhase) {
        self.phase = next;
    }

    pub fn start_upload(&mut self) {
        self.phase = MediaPhase::Upload;
        self.upload_started_at = Some(Instant::now());
    }

    pub fn finish_upload(&mut self) {
        if let Some(started) = self.upload_started_at {
            self.upload_ms = Some(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX));
        }
    }

    pub fn record_headers(&mut self) {
        if self.headers_ms.is_none() {
            self.headers_ms = Some(self.elapsed_ms());
        }
        if self.phase == MediaPhase::Open {
            self.phase = MediaPhase::PreFrame;
        }
    }

    pub fn record_frame(&mut self) {
        self.frame_count = self.frame_count.saturating_add(1);
        if self.first_frame_ms.is_none() {
            self.first_frame_ms = Some(self.elapsed_ms());
        }
        if matches!(self.phase, MediaPhase::Open | MediaPhase::PreFrame) {
            self.phase = MediaPhase::Generating;
        }
    }

    pub fn record_asset(&mut self) {
        if self.first_asset_ms.is_none() {
            self.first_asset_ms = Some(self.elapsed_ms());
        }
        if !matches!(
            self.phase,
            MediaPhase::PostComplete | MediaPhase::Download | MediaPhase::DownloadAuthRefresh
        ) {
            self.phase = MediaPhase::PostAsset;
        }
    }

    pub fn record_model_completed(&mut self) {
        if !self.model_completed {
            self.model_completed = true;
            self.model_completed_ms = Some(self.elapsed_ms());
        }
        if !matches!(
            self.phase,
            MediaPhase::Download | MediaPhase::DownloadAuthRefresh
        ) {
            self.phase = MediaPhase::PostComplete;
        }
    }

    pub fn record_wire_end(&mut self) {
        self.wire_ended = true;
    }

    pub fn record_exit_reason(&mut self, reason: MediaExitReason) {
        self.exit_reason = Some(reason);
    }

    pub fn mark_committed(&mut self) {
        self.generation_committed = true;
    }

    #[must_use]
    pub fn snapshot(&self) -> Value {
        let mut map = Map::new();
        map.insert("phase".into(), Value::String(self.phase.as_str().into()));
        map.insert("elapsedMs".into(), Value::from(self.elapsed_ms()));
        if let Some(v) = self.upload_ms {
            map.insert("uploadMs".into(), Value::from(v));
        }
        if let Some(v) = self.headers_ms {
            map.insert("headersMs".into(), Value::from(v));
        }
        if let Some(v) = self.first_frame_ms {
            map.insert("firstFrameMs".into(), Value::from(v));
        }
        if let Some(v) = self.first_asset_ms {
            map.insert("firstAssetMs".into(), Value::from(v));
        }
        if let Some(v) = self.model_completed_ms {
            map.insert("modelCompletedMs".into(), Value::from(v));
        }
        map.insert("frameCount".into(), Value::from(self.frame_count));
        map.insert("modelCompleted".into(), Value::Bool(self.model_completed));
        map.insert("wireEnded".into(), Value::Bool(self.wire_ended));
        if let Some(r) = self.exit_reason {
            map.insert("exitReason".into(), Value::String(r.as_str().into()));
        }
        map.insert(
            "generationCommitted".into(),
            Value::Bool(self.generation_committed),
        );
        Value::Object(map)
    }
}

/// Formats an actionable, non-sensitive timeout message from [`MediaDiagnostics`].
#[must_use]
pub fn format_media_timeout_message(media_label: &str, diag: &MediaDiagnostics) -> String {
    let label = if media_label.is_empty() {
        "media"
    } else {
        media_label
    };
    let mut chars = label.chars();
    let label_cap = match chars.next() {
        Some(c) => format!("{}{}", c.to_ascii_uppercase(), chars.as_str()),
        None => "Media".to_string(),
    };
    let secs_tenths = diag.elapsed_ms() / 100;
    let timing_suffix = format!(" after {}.{}s", secs_tenths / 10, secs_tenths % 10);
    let committed_note = if diag.generation_committed {
        " Generation was committed; do not retry automatically."
    } else {
        ""
    };
    match diag.phase {
        MediaPhase::Auth => {
            format!(
                "{label_cap} generation timed out while refreshing OAuth credentials{timing_suffix}."
            )
        }
        MediaPhase::Upload => {
            format!(
                "{label_cap} generation timed out while uploading reference image(s){timing_suffix}."
            )
        }
        MediaPhase::Open => {
            format!(
                "{label_cap} generation timed out waiting for upstream response headers{timing_suffix}."
            )
        }
        MediaPhase::PreFrame => {
            format!(
                "{label_cap} generation timed out waiting for the first upstream response frame{timing_suffix}."
            )
        }
        MediaPhase::Generating => {
            let frames_note = if diag.frame_count > 0 {
                let plural = if diag.frame_count == 1 { "" } else { "s" };
                format!(" ({} frame{plural} received)", diag.frame_count)
            } else {
                String::new()
            };
            format!(
                "{label_cap} generation timed out waiting for upstream {label} output{timing_suffix}{frames_note}.{committed_note}"
            )
        }
        MediaPhase::PostAsset | MediaPhase::PostComplete => {
            format!(
                "{label_cap} generation timed out waiting for upstream stream completion after receiving output{timing_suffix}.{committed_note}"
            )
        }
        MediaPhase::Download | MediaPhase::DownloadAuthRefresh => {
            format!(
                "{label_cap} generation timed out while downloading the generated {label}{timing_suffix}.{committed_note}"
            )
        }
        MediaPhase::Init => {
            format!("{label_cap} generation timed out{timing_suffix}.{committed_note}")
        }
    }
}

/// Strips case-insensitive upstream placeholder URLs (e.g. `https?://googleusercontent.com/.../\S+`)
/// while preserving surrounding text cleanly.
#[must_use]
pub fn strip_placeholder_urls(text: &str, prefixes: &[&str]) -> String {
    let lower = text.to_ascii_lowercase();
    let mut out = String::with_capacity(text.len());
    let mut pos = 0usize;
    while pos < text.len() {
        let Some(rem_lower) = lower.get(pos..) else {
            break;
        };
        let next = prefixes.iter().filter_map(|p| rem_lower.find(p)).min();
        let Some(rel) = next else {
            if let Some(tail) = text.get(pos..) {
                out.push_str(tail);
            }
            break;
        };
        if let Some(before) = text.get(pos..pos + rel) {
            out.push_str(before);
        }
        let match_start = pos + rel;
        let after = text.get(match_start..).unwrap_or("");
        let end_rel = after
            .find(|c: char| c.is_whitespace() || matches!(c, ')' | ']' | '"' | '\''))
            .unwrap_or(after.len());
        pos = match_start + end_rel;
    }
    out.trim().to_string()
}

/// Frame inspection summary returned by caller's `on_frame` callback.
#[derive(Debug, Clone, Default)]
pub struct MediaFrameState {
    pub has_evidence: bool,
    pub has_asset: bool,
    pub asset_signature: Option<String>,
    pub has_terminal_text: Option<bool>,
    pub model_completed: bool,
}

/// Summary returned by [`consume_native_media_turn`].
#[derive(Debug)]
pub struct ConsumedMediaTurn {
    pub exit_reason: MediaExitReason,
    pub wire_ended: bool,
    pub committed: bool,
    pub model_completed: bool,
    pub trailers: Option<HeaderMap>,
}

/// Snapshot of streaming media progress used by [`select_media_idle_deadline`].
#[derive(Debug, Clone, Copy)]
pub struct MediaIdleInput {
    pub model_completed: bool,
    pub model_completed_at: Option<Instant>,
    pub has_asset: bool,
    pub has_terminal_text: bool,
    pub last_asset_progress_at: Option<Instant>,
    pub post_complete_grace: Option<Duration>,
    pub post_asset_idle: Option<Duration>,
}

/// Pure idle deadline selector for post-complete grace and asset-idle recovery.
#[must_use]
pub fn select_media_idle_deadline(
    input: MediaIdleInput,
    now: Instant,
) -> Option<(MediaExitReason, Duration)> {
    if input.model_completed && (input.has_asset || input.has_terminal_text) {
        let grace = input.post_complete_grace?;
        let elapsed = input
            .model_completed_at
            .map_or(Duration::ZERO, |t| now.saturating_duration_since(t));
        return Some((
            MediaExitReason::CompleteGrace,
            grace.saturating_sub(elapsed),
        ));
    }
    if input.has_asset {
        let idle = input.post_asset_idle?;
        let elapsed = input
            .last_asset_progress_at
            .map_or(Duration::ZERO, |t| now.saturating_duration_since(t));
        return Some((MediaExitReason::AssetIdle, idle.saturating_sub(elapsed)));
    }
    None
}

/// Consumes an open HTTP/2 `ProcessQuery` stream for direct media generation (`image` or `music`)
/// with 2s `complete_grace`, 15s conservative `asset_idle`, explicit `exit_reason`, and actionable
/// timeout phase diagnostics.
pub async fn consume_native_media_turn<F>(
    mut stream: H2Stream,
    deadline: Instant,
    media_label: &str,
    post_complete_grace: Option<Duration>,
    post_asset_idle: Option<Duration>,
    diag: &mut MediaDiagnostics,
    mut on_frame: F,
) -> Result<ConsumedMediaTurn, GatewayFault>
where
    F: FnMut(&[u8]) -> Result<MediaFrameState, GatewayFault>,
{
    diag.record_headers();
    let mut committed = false;
    let mut has_asset = false;
    let mut has_terminal_text = false;
    let mut last_asset_sig: Option<String> = None;
    let mut last_asset_progress_at: Option<Instant> = None;
    let mut model_completed = false;
    let mut model_completed_at: Option<Instant> = None;
    let mut wire_ended = false;
    let mut exit_reason = MediaExitReason::WireEnd;
    let mut raw_buf = Vec::new();

    loop {
        let now = Instant::now();
        if now >= deadline {
            if committed {
                diag.mark_committed();
            }
            let msg = format_media_timeout_message(media_label, diag);
            return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                .with_public_message(msg)
                .with_media_diagnostics(diag.snapshot())
                .with_generation_committed(committed));
        }
        let hard_rem = deadline - now;
        let idle_choice = select_media_idle_deadline(
            MediaIdleInput {
                model_completed,
                model_completed_at,
                has_asset,
                has_terminal_text,
                last_asset_progress_at,
                post_complete_grace,
                post_asset_idle,
            },
            now,
        );
        let (wait_reason, idle_bound) = match idle_choice {
            Some((reason, wait)) if wait <= hard_rem => (Some(reason), Some(wait)),
            _ => (None, None),
        };
        if let (Some(reason), Some(wait)) = (wait_reason, idle_bound)
            && wait.is_zero()
        {
            exit_reason = reason;
            diag.record_exit_reason(reason);
            break;
        }
        match stream.next_chunk(idle_bound).await {
            Ok(H2ChunkPoll::Data(chunk)) => {
                if raw_buf.len().saturating_add(chunk.len()) > MAX_MEDIA_STREAM_BUFFER_BYTES {
                    return Err(GatewayFault::new("NATIVE_STREAM_FAILED", 502)
                        .with_generation_committed(committed));
                }
                raw_buf.extend_from_slice(&chunk);
                let frames = decode_grpc_frames(&mut raw_buf).map_err(|_| {
                    GatewayFault::new("INVALID_NATIVE_RESPONSE", 502)
                        .with_generation_committed(committed)
                })?;
                for frame in frames {
                    diag.record_frame();
                    let st = on_frame(&frame).map_err(|e| {
                        if committed {
                            e.with_generation_committed(true)
                        } else {
                            e
                        }
                    })?;
                    if (st.has_evidence || st.has_asset) && !committed {
                        committed = true;
                        diag.mark_committed();
                    }
                    if st.has_asset {
                        let sig = st
                            .asset_signature
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| "__asset__".to_string());
                        if !has_asset || last_asset_sig.as_deref() != Some(sig.as_str()) {
                            let became_ready = !has_asset && !has_terminal_text;
                            let now_t = Instant::now();
                            has_asset = true;
                            last_asset_sig = Some(sig);
                            last_asset_progress_at = Some(now_t);
                            if model_completed && became_ready {
                                model_completed_at = Some(now_t);
                            }
                            diag.record_asset();
                        }
                    }
                    if let Some(term) = st.has_terminal_text {
                        let was_ready = has_asset || has_terminal_text;
                        has_terminal_text = term;
                        if model_completed && !was_ready && has_terminal_text {
                            model_completed_at = Some(Instant::now());
                        }
                    }
                    if st.model_completed && !model_completed {
                        model_completed = true;
                        model_completed_at = Some(Instant::now());
                        diag.record_model_completed();
                    }
                }
            }
            Ok(H2ChunkPoll::Eof) => {
                wire_ended = true;
                diag.record_wire_end();
                diag.record_exit_reason(MediaExitReason::WireEnd);
                break;
            }
            Ok(H2ChunkPoll::IdleTimeout) => {
                let reason = wait_reason.unwrap_or(MediaExitReason::CompleteGrace);
                exit_reason = reason;
                diag.record_exit_reason(reason);
                break;
            }
            Err(err) => {
                if err.code == "NATIVE_TURN_TIMEOUT" {
                    if committed {
                        diag.mark_committed();
                    }
                    let msg = format_media_timeout_message(media_label, diag);
                    return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                        .with_public_message(msg)
                        .with_media_diagnostics(diag.snapshot())
                        .with_generation_committed(committed));
                }
                return Err(if committed {
                    err.with_generation_committed(true)
                } else {
                    err
                });
            }
        }
    }

    let trailers = if wire_ended {
        if !raw_buf.is_empty() {
            return Err(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502)
                .with_generation_committed(committed));
        }
        stream.trailers().await.map_err(|e| {
            if committed {
                e.with_generation_committed(true)
            } else {
                e
            }
        })?
    } else {
        None
    };

    Ok(ConsumedMediaTurn {
        exit_reason,
        wire_ended,
        committed,
        model_completed,
        trailers,
    })
}

/// Best-effort unary HTTP/2 `RobinService/DeleteConversation` cleanup.
/// Returns `true` iff Google confirmed HTTP `200` + `grpc-status: 0` with `<= 1` valid gRPC frame.
pub(crate) async fn delete_native_conversation(
    accounts_mu: &Mutex<AccountManager>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    endpoints: &UpstreamEndpoints,
    conversation_id: &str,
    timeout: Duration,
    env: &EnvSnapshot,
) -> bool {
    if !is_valid_conversation_id(conversation_id) {
        return false;
    }
    let Ok(wire) = build_delete_conversation_wire(conversation_id) else {
        return false;
    };
    let Ok(url) = Url::parse(&format!(
        "{}{}",
        endpoints.native_origin.trim_end_matches('/'),
        NATIVE_DELETE_CONVERSATION_PATH
    )) else {
        return false;
    };
    let bounded = timeout.clamp(Duration::from_millis(200), Duration::from_secs(15));
    for force_refresh in [false, true] {
        let Ok(token) = resolve_access_token(
            accounts_mu,
            profile,
            candidate,
            &endpoints.token_endpoint,
            force_refresh,
            bounded,
            env,
        )
        .await
        else {
            return false;
        };
        let mut headers = HeaderMap::new();
        let Ok(auth) = HeaderValue::from_str(&format!("Bearer {token}")) else {
            return false;
        };
        headers.insert(http::header::AUTHORIZATION, auth);
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/grpc"),
        );
        headers.insert(http::header::TE, HeaderValue::from_static("trailers"));
        headers.insert(http::header::USER_AGENT, outbound_user_agent_header(env));
        if let Ok(tval) = HeaderValue::from_str(&format!("{}m", bounded.as_millis().max(1))) {
            headers.insert("grpc-timeout", tval);
        }
        let Ok(resp) =
            send_h2_request(&url, headers, Bytes::from(wire.clone()), bounded, env).await
        else {
            return false;
        };
        let grpc_status =
            crate::gateway::provider::extract_grpc_status(&resp.headers, resp.trailers.as_ref());
        if (resp.status.as_u16() == 401 || grpc_status == Some(16)) && !force_refresh {
            if let Ok(mut accts) = accounts_mu.lock() {
                accts.evict_access_token(&candidate.id);
            }
            continue;
        }
        if resp.status.as_u16() != 200 || grpc_status != Some(0) {
            return false;
        }
        if resp.body.len() > MAX_CLEANUP_RESPONSE_BYTES {
            return false;
        }
        let mut buf = resp.body;
        if let Ok(frames) = decode_grpc_frames(&mut buf)
            && buf.is_empty()
            && frames.len() <= 1
        {
            return true;
        }
        return false;
    }
    false
}

/// Spawns a detached, best-effort `DeleteConversation` cleanup task without blocking the response,
/// flushing any OAuth refresh-token rotation performed during cleanup back to `state.json`.
#[expect(clippy::too_many_arguments, reason = "detached cleanup context")]
pub(crate) fn spawn_background_conversation_cleanup(
    store_mu: &Arc<Mutex<StateStore>>,
    accounts_mu: &Arc<Mutex<AccountManager>>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    rpc_url: &Url,
    token_endpoint: &str,
    conversation_id: &str,
    env: &EnvSnapshot,
) {
    if !is_valid_conversation_id(conversation_id) {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let native_origin = format!("{}://{}", rpc_url.scheme(), rpc_url.authority());
    let endpoints = UpstreamEndpoints {
        native_origin,
        token_endpoint: token_endpoint.to_string(),
        allow_insecure_test_downloads: false,
    };
    let store_mu = Arc::clone(store_mu);
    let accounts_mu = Arc::clone(accounts_mu);
    let profile = profile.cloned();
    let candidate = candidate.clone();
    let cid = conversation_id.to_string();
    let env = env.clone();
    handle.spawn(async move {
        let _ = delete_native_conversation(
            &accounts_mu,
            profile.as_ref(),
            &candidate,
            &endpoints,
            &cid,
            DEFAULT_CLEANUP_TIMEOUT,
            &env,
        )
        .await;
        crate::gateway::transport_recovery::flush_account_rotated_token(
            &store_mu,
            &accounts_mu,
            &candidate.id,
        );
    });
}

/// Scans remaining decoded gRPC frames after an early-stop break for cleanup `conversation_id`
/// metadata without processing their text.
#[must_use]
pub(crate) fn scan_remaining_frames_for_conv_id(frames: &[Bytes]) -> Option<String> {
    let mut found = None;
    for frame in frames {
        if let Ok(Some(decoded)) = decode_process_query_frame(frame)
            && let Some(cid) = decoded.conversation_id
        {
            found = Some(cid);
        }
    }
    found
}

/// Drop-safe background `DeleteConversation` guard for non-temporary explicit-tier turns.
/// Once armed with a valid `conversation_id`, schedules detached cleanup exactly once on explicit
/// trigger or on drop (cancellation, disconnect, or retry exit).
pub(crate) struct BackgroundCleanupGuard {
    store_mu: Arc<Mutex<StateStore>>,
    accounts_mu: Arc<Mutex<AccountManager>>,
    profile: Option<OAuthProfile>,
    candidate: CandidateAccount,
    rpc_url: Url,
    token_endpoint: String,
    env: EnvSnapshot,
    temporary_chat: bool,
    conv_id: Option<String>,
}

impl BackgroundCleanupGuard {
    #[expect(clippy::too_many_arguments, reason = "detached cleanup guard context")]
    pub(crate) fn new(
        store_mu: Arc<Mutex<StateStore>>,
        accounts_mu: Arc<Mutex<AccountManager>>,
        profile: Option<OAuthProfile>,
        candidate: CandidateAccount,
        rpc_url: Url,
        token_endpoint: String,
        env: EnvSnapshot,
        temporary_chat: bool,
    ) -> Self {
        Self {
            store_mu,
            accounts_mu,
            profile,
            candidate,
            rpc_url,
            token_endpoint,
            env,
            temporary_chat,
            conv_id: None,
        }
    }

    pub(crate) fn arm(&mut self, cid: String) {
        if !self.temporary_chat && is_valid_conversation_id(&cid) {
            self.conv_id = Some(cid);
        }
    }

    #[must_use]
    pub(crate) const fn has_cid(&self) -> bool {
        self.conv_id.is_some()
    }

    pub(crate) fn trigger_now(&mut self) {
        if !self.temporary_chat
            && let Some(cid) = self.conv_id.take()
        {
            spawn_background_conversation_cleanup(
                &self.store_mu,
                &self.accounts_mu,
                self.profile.as_ref(),
                &self.candidate,
                &self.rpc_url,
                &self.token_endpoint,
                &cid,
                &self.env,
            );
        }
    }
}

impl Drop for BackgroundCleanupGuard {
    fn drop(&mut self) {
        self.trigger_now();
    }
}

/// Spawns a bounded detached drain on an idle-completed non-temporary stream to capture any late
/// `conversation_id` without adding latency to the caller's response.
pub(crate) fn spawn_detached_idle_cid_cleanup(
    mut h2_stream: H2Stream,
    mut tail: BytesMut,
    mut guard: BackgroundCleanupGuard,
) {
    if guard.temporary_chat || guard.has_cid() {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    handle.spawn(async move {
        let _ = h2_stream
            .drain_terminal_trailers_with_tail(
                crate::gateway::provider::TERMINAL_TRAILER_DRAIN_TIMEOUT,
                Some(&mut tail),
            )
            .await;
        if let Some(cid) = extract_conversation_id_from_grpc_bytes(&tail) {
            guard.arm(cid);
        }
        guard.trigger_now();
    });
}

/// RAII guard running best-effort `DeleteConversation` cleanup on [`Self::finish_now`], or
/// spawning a detached cleanup task on the current Tokio runtime if dropped/cancelled earlier.
pub(crate) struct ConversationCleanupGuard {
    accounts_mu: Arc<Mutex<AccountManager>>,
    profile: Option<OAuthProfile>,
    candidate: CandidateAccount,
    endpoints: UpstreamEndpoints,
    conversation_id: Option<String>,
    timeout: Duration,
    env: EnvSnapshot,
}

impl ConversationCleanupGuard {
    pub(crate) fn new(
        accounts_mu: Arc<Mutex<AccountManager>>,
        profile: Option<OAuthProfile>,
        candidate: CandidateAccount,
        endpoints: UpstreamEndpoints,
        timeout: Duration,
        env: EnvSnapshot,
    ) -> Self {
        Self {
            accounts_mu,
            profile,
            candidate,
            endpoints,
            conversation_id: None,
            timeout,
            env,
        }
    }

    pub(crate) fn set(&mut self, cid: Option<&str>) {
        self.conversation_id = cid.map(str::to_string);
    }

    pub(crate) async fn finish_now(mut self) -> Option<bool> {
        let cid = self.conversation_id.as_deref()?;
        let ok = delete_native_conversation(
            &self.accounts_mu,
            self.profile.as_ref(),
            &self.candidate,
            &self.endpoints,
            cid,
            self.timeout,
            &self.env,
        )
        .await;
        // Disarm Drop only after completion so mid-cleanup cancellation still schedules deletion.
        self.conversation_id = None;
        Some(ok)
    }
}

impl Drop for ConversationCleanupGuard {
    fn drop(&mut self) {
        if let Some(cid) = self.conversation_id.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let accounts_mu = Arc::clone(&self.accounts_mu);
            let profile = self.profile.take();
            let candidate = self.candidate.clone();
            let endpoints = self.endpoints.clone();
            let timeout = self.timeout;
            let env = self.env.clone();
            handle.spawn(async move {
                let _ = delete_native_conversation(
                    &accounts_mu,
                    profile.as_ref(),
                    &candidate,
                    &endpoints,
                    &cid,
                    timeout,
                    &env,
                )
                .await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_idle_prioritizes_complete_grace_over_asset_idle() {
        let now = Instant::now();
        let choice = select_media_idle_deadline(
            MediaIdleInput {
                model_completed: true,
                model_completed_at: Some(now),
                has_asset: true,
                has_terminal_text: false,
                last_asset_progress_at: Some(now),
                post_complete_grace: Some(DEFAULT_MEDIA_POST_COMPLETE_GRACE),
                post_asset_idle: Some(DEFAULT_MEDIA_POST_ASSET_IDLE),
            },
            now,
        );
        assert_eq!(
            choice,
            Some((MediaExitReason::CompleteGrace, Duration::from_secs(2)))
        );

        let asset_only = select_media_idle_deadline(
            MediaIdleInput {
                model_completed: false,
                model_completed_at: None,
                has_asset: true,
                has_terminal_text: false,
                last_asset_progress_at: Some(now),
                post_complete_grace: Some(DEFAULT_MEDIA_POST_COMPLETE_GRACE),
                post_asset_idle: Some(DEFAULT_MEDIA_POST_ASSET_IDLE),
            },
            now,
        );
        assert_eq!(
            asset_only,
            Some((MediaExitReason::AssetIdle, Duration::from_secs(15)))
        );

        let waiting = select_media_idle_deadline(
            MediaIdleInput {
                model_completed: true,
                model_completed_at: Some(now),
                has_asset: false,
                has_terminal_text: false,
                last_asset_progress_at: None,
                post_complete_grace: Some(DEFAULT_MEDIA_POST_COMPLETE_GRACE),
                post_asset_idle: Some(DEFAULT_MEDIA_POST_ASSET_IDLE),
            },
            now,
        );
        assert_eq!(waiting, None);
    }

    #[test]
    fn timeout_message_includes_phase_and_committed_note() {
        let mut diag = MediaDiagnostics::new();
        diag.set_phase(MediaPhase::PostComplete);
        diag.mark_committed();
        let msg = format_media_timeout_message("image", &diag);
        assert!(msg.contains("Image generation timed out waiting for upstream stream completion"));
        assert!(msg.contains("Generation was committed; do not retry automatically."));
    }
}
