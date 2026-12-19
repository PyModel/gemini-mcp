//! Candidate account selection (tier-aware + cooldown-aware), OAuth token resolution,
//! HTTP/2 401 token-eviction retry, and account verification/cooldown persistence (`G-05`).

use std::sync::Mutex;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::{FaultKind, GatewayFault, parse_retry_after_secs};
use crate::gateway::failover_select::FailedAttemptRetention;
use crate::gateway::generic_replies::UPSTREAM_GENERIC_FAILURE;
use crate::gateway::media_upload::{
    DEFAULT_SCOTTY_UPLOAD_ENDPOINT, ExtractedMediaItem, ResolvedAttachments,
    is_stale_blob_rejection, resolve_native_image_attachments,
};
use crate::gateway::pool::{AccountInFlightGuard, AccountPool, PoolPolicy};
use crate::gateway::state::StateStore;
use crate::gateway::telemetry::TelemetryStore;
use crate::wire::oauth::OAuthProfile;
use crate::wire::robin::{NativeAttachment, TurnWireOptions, build_turn_wire};
use crate::wire::transport::{H2Keepalive, H2Stream, open_h2_stream, send_h2_request};

/// Uploads turn media attachments for a specific candidate account using the shared Scotty
/// resolver (per-account LRU cache, intra-batch dedupe, `NATIVE_IMAGE_UPLOAD_RESET` retry) (`G-09`).
#[expect(
    clippy::too_many_arguments,
    reason = "internal Scotty candidate upload"
)]
pub(crate) async fn upload_turn_media_for_candidate_detailed(
    accounts_mu: &Mutex<AccountManager>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    token_endpoint: &str,
    allow_insecure_test_downloads: bool,
    media_items: &[ExtractedMediaItem],
    bypass_cache: bool,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<ResolvedAttachments, GatewayFault> {
    if media_items.is_empty() {
        return Ok(ResolvedAttachments::default());
    }
    let deadline = Instant::now() + timeout;
    let cache = accounts_mu.lock()?.blob_cache();
    let upload_url = env
        .get("GATEWAY_SCOTTY_UPLOAD_URL")
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_SCOTTY_UPLOAD_ENDPOINT.to_string());
    for force_refresh in [false, true] {
        let token = resolve_access_token(
            accounts_mu,
            profile,
            candidate,
            token_endpoint,
            force_refresh,
            remaining_budget(deadline)?,
            env,
        )
        .await?;
        match resolve_native_image_attachments(
            &cache,
            &candidate.id,
            &token,
            &upload_url,
            allow_insecure_test_downloads,
            media_items,
            bypass_cache,
            deadline,
            env,
        )
        .await
        {
            Ok(resolved) => return Ok(resolved),
            Err(e) if e.code == "NATIVE_PERMISSION_OR_AUTH" && !force_refresh => {
                accounts_mu.lock()?.evict_access_token(&candidate.id);
            }
            Err(e) => return Err(e),
        }
    }
    Err(GatewayFault::new("NATIVE_PERMISSION_OR_AUTH", 403))
}

#[derive(Debug, Clone)]
pub(crate) struct CandidateAccount {
    pub id: String,
    pub refresh_token: String,
    pub direct_access_token: Option<String>,
    pub priority: u64,
    pub cooldown_until: u64,
}

pub(crate) fn mark_account_model_verified(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    telemetry_mu: Option<&Mutex<TelemetryStore>>,
    account_id: &str,
    model_id: &str,
) {
    let persist = || -> Result<(), GatewayFault> {
        let mut store = store_mu.lock()?;
        let acct_mgr = accounts_mu.lock()?;
        acct_mgr.mark_model_verified(&mut store, account_id, model_id)
    };
    if let Err(err) = persist() {
        if let Some(telem) = telemetry_mu
            && let Ok(mut telemetry) = telem.lock()
        {
            telemetry.record_audit(
                "account.verify_persist_failed",
                &format!("{account_id}:{model_id}:{}", err.code),
            );
        } else {
            eprintln!("account.verify_persist_failed {}", err.code);
        }
    }
}

pub(crate) fn record_account_turn_failure(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    account_id: &str,
    fault: &GatewayFault,
) {
    record_account_turn_failure_opt_model(store_mu, accounts_mu, account_id, None, fault);
}

pub(crate) fn record_account_turn_failure_for_model(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    account_id: &str,
    model_id: &str,
    fault: &GatewayFault,
) {
    record_account_turn_failure_opt_model(store_mu, accounts_mu, account_id, Some(model_id), fault);
}

fn record_account_turn_failure_opt_model(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    account_id: &str,
    model_id: Option<&str>,
    fault: &GatewayFault,
) {
    let persist = || -> Result<(), GatewayFault> {
        let mut store = store_mu.lock()?;
        let mut acct_mgr = accounts_mu.lock()?;
        if let Err(err) = acct_mgr.flush_rotated_refresh_token(&mut store, account_id) {
            eprintln!("account.rotation_persist_failed {}", err.code);
        }
        if fault.code == "OAUTH_TOKEN_REVOKED" {
            acct_mgr.mark_account_auth_error(&mut store, account_id, "OAUTH_TOKEN_REVOKED");
            return Ok(());
        }
        acct_mgr.record_account_failure(&mut store, account_id, fault)?;
        if fault.code == "MODEL_DOWNGRADE_REJECTED"
            && let Some(mid) = model_id
        {
            acct_mgr.record_model_downgrade(&mut store, account_id, mid)?;
        }
        Ok(())
    };
    if let Err(err) = persist() {
        eprintln!("account.cooldown_persist_failed {}", err.code);
    }
}

pub(crate) fn record_account_turn_success(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    account_id: &str,
    refresh_token: &str,
) {
    let persist = || -> Result<(), GatewayFault> {
        let mut store = store_mu.lock()?;
        let mut acct_mgr = accounts_mu.lock()?;
        let effective_rt = match acct_mgr.flush_rotated_refresh_token(&mut store, account_id) {
            Ok(Some(rotated)) => rotated,
            Ok(None) => refresh_token.to_string(),
            Err(err) => {
                eprintln!("account.rotation_persist_failed {}", err.code);
                refresh_token.to_string()
            }
        };
        let rt_opt = (!effective_rt.is_empty()).then_some(effective_rt.as_str());
        acct_mgr.record_account_success_for_token(&mut store, account_id, rt_opt)
    };
    if let Err(err) = persist() {
        eprintln!("account.success_persist_failed {}", err.code);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal H2 stream + 401 retry helper"
)]
pub(crate) async fn open_h2_with_token_retry(
    accounts_mu: &Mutex<AccountManager>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    token_endpoint: &str,
    rpc_url: &Url,
    wire_bytes: &[u8],
    timeout: Duration,
    request_id: &str,
    model_id: &str,
    env: &EnvSnapshot,
) -> Result<H2Stream, GatewayFault> {
    open_h2_with_token_retry_bytes(
        accounts_mu,
        profile,
        candidate,
        token_endpoint,
        rpc_url,
        Bytes::copy_from_slice(wire_bytes),
        timeout,
        request_id,
        model_id,
        env,
    )
    .await
}

/// Zero-copy [`Bytes`] variant of [`open_h2_with_token_retry`] so multi-MiB prompts share
/// one reference-counted buffer across retries and account failover.
#[expect(
    clippy::too_many_arguments,
    reason = "internal H2 stream + 401 retry helper"
)]
pub(crate) async fn open_h2_with_token_retry_bytes(
    accounts_mu: &Mutex<AccountManager>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    token_endpoint: &str,
    rpc_url: &Url,
    wire_bytes: Bytes,
    timeout: Duration,
    request_id: &str,
    model_id: &str,
    env: &EnvSnapshot,
) -> Result<H2Stream, GatewayFault> {
    open_h2_with_token_retry_stream(
        accounts_mu,
        profile,
        candidate,
        token_endpoint,
        rpc_url,
        wire_bytes,
        timeout,
        timeout,
        request_id,
        model_id,
        env,
    )
    .await
}

/// Streaming variant of [`open_h2_with_token_retry_bytes`] that sends a ceiling `grpc-timeout`
/// header while enforcing the local `timeout` budget on stream open and reads.
#[expect(
    clippy::too_many_arguments,
    reason = "internal H2 stream + 401 retry helper"
)]
pub(crate) async fn open_h2_with_token_retry_stream(
    accounts_mu: &Mutex<AccountManager>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    token_endpoint: &str,
    rpc_url: &Url,
    wire_bytes: Bytes,
    timeout: Duration,
    grpc_timeout: Duration,
    request_id: &str,
    model_id: &str,
    env: &EnvSnapshot,
) -> Result<H2Stream, GatewayFault> {
    let deadline = Instant::now() + timeout;
    for force_refresh in [false, true] {
        let token = resolve_access_token(
            accounts_mu,
            profile,
            candidate,
            token_endpoint,
            force_refresh,
            remaining_budget(deadline)?,
            env,
        )
        .await?;
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| GatewayFault::new("NATIVE_CREDENTIAL_REQUIRED", 503))?,
        );
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/grpc"),
        );
        headers.insert(http::header::TE, HeaderValue::from_static("trailers"));
        headers.insert(
            http::header::USER_AGENT,
            crate::wire::user_agent::outbound_user_agent_header(env),
        );
        let budget = remaining_budget(deadline)?;
        let header_ms = grpc_timeout.max(budget).as_millis().max(1);
        if let Ok(tval) = HeaderValue::from_str(&format!("{header_ms}m")) {
            headers.insert("grpc-timeout", tval);
        }

        let stream = open_h2_stream(
            rpc_url,
            headers,
            wire_bytes.clone(),
            budget,
            H2Keepalive::from_env(env)?,
            env,
        )
        .await?;

        let grpc_status = extract_grpc_status_strict(&stream.headers, None)?;
        let is_unauth = stream.status.as_u16() == 401 || grpc_status == Some(16);
        if is_unauth && !force_refresh {
            accounts_mu.lock()?.evict_access_token(&candidate.id);
            continue;
        }
        check_upstream_http_status(stream.status, &stream.headers)?;
        if let Some(code) = grpc_status
            && code != 0
        {
            let msg = extract_grpc_message(&stream.headers, None);
            return Err(map_grpc_status_with_message(
                code,
                msg.as_deref(),
                UpstreamLogCtx::new(request_id, &candidate.id, model_id),
            ));
        }
        return Ok(stream);
    }
    Err(GatewayFault::new("NATIVE_PERMISSION_OR_AUTH", 403).with_upstream_response())
}

#[expect(clippy::too_many_arguments, reason = "internal H2 + 401 retry helper")]
pub(crate) async fn send_h2_with_token_retry(
    accounts_mu: &Mutex<AccountManager>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    token_endpoint: &str,
    rpc_url: &Url,
    wire_bytes: &[u8],
    timeout: Duration,
    request_id: &str,
    model_id: &str,
    env: &EnvSnapshot,
) -> Result<crate::wire::transport::H2UnaryResponse, GatewayFault> {
    let deadline = Instant::now() + timeout;
    for force_refresh in [false, true] {
        let token = resolve_access_token(
            accounts_mu,
            profile,
            candidate,
            token_endpoint,
            force_refresh,
            remaining_budget(deadline)?,
            env,
        )
        .await?;
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| GatewayFault::new("NATIVE_CREDENTIAL_REQUIRED", 503))?,
        );
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/grpc"),
        );
        headers.insert(http::header::TE, HeaderValue::from_static("trailers"));
        headers.insert(
            http::header::USER_AGENT,
            crate::wire::user_agent::outbound_user_agent_header(env),
        );
        let budget = remaining_budget(deadline)?;
        if let Ok(tval) = HeaderValue::from_str(&format!("{}m", budget.as_millis().max(1))) {
            headers.insert("grpc-timeout", tval);
        }

        let resp = send_h2_request(
            rpc_url,
            headers,
            Bytes::from(wire_bytes.to_vec()),
            budget,
            env,
        )
        .await?;

        let grpc_status = extract_grpc_status_strict(&resp.headers, resp.trailers.as_ref())?;
        let is_unauth = resp.status.as_u16() == 401 || grpc_status == Some(16);
        if is_unauth && !force_refresh {
            accounts_mu.lock()?.evict_access_token(&candidate.id);
            continue;
        }
        check_upstream_http_status(resp.status, &resp.headers)?;
        match grpc_status {
            Some(0) => return Ok(resp),
            Some(code) => {
                let msg = extract_grpc_message(&resp.headers, resp.trailers.as_ref());
                return Err(map_grpc_status_with_message(
                    code,
                    msg.as_deref(),
                    UpstreamLogCtx::new(request_id, &candidate.id, model_id),
                ));
            }
            None => return Err(GatewayFault::new("NATIVE_INVALID_STATUS", 502)),
        }
    }
    Err(GatewayFault::new("NATIVE_PERMISSION_OR_AUTH", 403).with_upstream_response())
}

/// Selects routable candidates with subscription-tier filtering, optional confirmed-free
/// exclusion (for paid-only features such as Veo), healthy-before-cooling ordering,
/// and ascending numeric `priority` tie-breaking (`A-025`, `G-05`).
pub(crate) use crate::gateway::failover_select::eligible_candidates_with_opts;

pub(crate) struct StreamOpenContext<'a> {
    pub store_mu: &'a Mutex<StateStore>,
    pub accounts_mu: &'a Mutex<AccountManager>,
    pub pool: &'a AccountPool,
    pub profile: Option<&'a OAuthProfile>,
    pub token_endpoint: &'a str,
    pub allow_insecure_test_downloads: bool,
    pub rpc_url: &'a Url,
    pub wire_bytes: Bytes,
    pub base_user_text: &'a str,
    pub media_items: &'a [ExtractedMediaItem],
    pub request_id: &'a str,
    pub model_id: &'a str,
    pub mode_category: u8,
    pub thinking_level: u8,
    pub temporary_chat: bool,
    pub allow_native_tools: bool,
    pub deadline: Instant,
    pub grpc_timeout: Option<Duration>,
    pub env: &'a EnvSnapshot,
}

pub(crate) struct StreamOpenFailure {
    pub fault: GatewayFault,
    pub attempts: usize,
    pub account_id: Option<String>,
    pub opened: bool,
    pub failover_events: Vec<(String, String, String)>,
}

pub(crate) struct OpenedCandidateStream {
    pub candidate_idx: usize,
    pub candidate: CandidateAccount,
    pub stream: H2Stream,
    pub uploaded_media: Vec<NativeAttachment>,
    pub used_cached_keys: Vec<crate::gateway::media_upload::ScottyCacheKey>,
    pub account_slot: AccountInFlightGuard,
    pub attempts: usize,
    pub failover_events: Vec<(String, String, String)>,
    pub retained: FailedAttemptRetention,
    pub open_started: Instant,
    pub headers_at: Instant,
    pub credential_generation: u64,
}

/// Waits up to `deadline` to re-acquire an in-flight slot for `account_id` after a backoff sleep.
pub(crate) async fn wait_acquire_account_slot(
    pool: &AccountPool,
    account_id: &str,
    deadline: Instant,
) -> Result<AccountInFlightGuard, GatewayFault> {
    loop {
        let rem = remaining_budget(deadline)?;
        let mut slot_rx = pool.subscribe_slot_release();
        if let Some(guard) = pool.acquire_account_slot(account_id) {
            return Ok(guard);
        }
        if tokio::time::timeout(rem, slot_rx.changed()).await.is_err() {
            return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504));
        }
    }
}

/// Opens the first reachable streaming candidate starting at `start_idx`, uploading per-account
/// Scotty media, recording upstream failures, and holding a live per-account in-flight slot.
pub(crate) async fn open_streaming_candidate(
    ctx: &StreamOpenContext<'_>,
    candidates: &[CandidateAccount],
    start_idx: usize,
    initial_prev_failed: Option<(String, String)>,
) -> Result<OpenedCandidateStream, StreamOpenFailure> {
    let mut attempts = 0usize;
    let mut failover_events = Vec::new();
    let mut prev_failed = initial_prev_failed;
    let mut last_account_id: Option<String> = None;
    let mut retained = FailedAttemptRetention::new();
    let mut tried_failed: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut saw_busy_ever = false;

    loop {
        let mut slot_rx = ctx.pool.subscribe_slot_release();
        let mut saw_busy = false;
        let mut stop_all = false;

        for (idx, candidate) in candidates.iter().enumerate().skip(start_idx) {
            if tried_failed.contains(&candidate.id) {
                continue;
            }
            // Check deadline before recording a failover or attempt (`A-023`).
            let budget = match remaining_budget(ctx.deadline) {
                Ok(b) => b,
                Err(e) => {
                    return Err(StreamOpenFailure {
                        fault: e,
                        attempts,
                        account_id: last_account_id,
                        opened: false,
                        failover_events,
                    });
                }
            };
            let Some(account_slot) = ctx.pool.acquire_account_slot(&candidate.id) else {
                saw_busy = true;
                saw_busy_ever = true;
                continue;
            };
            if let Some((from_id, reason)) = prev_failed.take()
                && from_id != candidate.id
            {
                failover_events.push((from_id, candidate.id.clone(), reason));
            }
            attempts += 1;
            last_account_id = Some(candidate.id.clone());
            let cred_gen = ctx
                .accounts_mu
                .lock()
                .map_or(0, |a| a.credential_generation(&candidate.id));
            let mut uploaded_resolved = if ctx.media_items.is_empty() {
                ResolvedAttachments::default()
            } else {
                match upload_turn_media_for_candidate_detailed(
                    ctx.accounts_mu,
                    ctx.profile,
                    candidate,
                    ctx.token_endpoint,
                    ctx.allow_insecure_test_downloads,
                    ctx.media_items,
                    false,
                    budget.min(crate::gateway::media_batch::MAX_UPLOAD_TIMEOUT_CAP),
                    ctx.env,
                )
                .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        record_account_turn_failure(
                            ctx.store_mu,
                            ctx.accounts_mu,
                            &candidate.id,
                            &e,
                        );
                        ctx.pool
                            .stats()
                            .record_provider_failure(&candidate.id, ctx.model_id, &e);
                        let retryable = should_failover_fault(&ctx.pool.policy, &e);
                        prev_failed = Some((candidate.id.clone(), e.code.clone()));
                        retained.record_open_failure(e, Some(candidate.id.clone()));
                        drop(account_slot);
                        tried_failed.insert(candidate.id.clone());
                        if !retryable {
                            stop_all = true;
                            break;
                        }
                        continue;
                    }
                }
            };
            let mut stale_blob_retried = false;
            let mut open_transport_retries = 0usize;
            let open_started = Instant::now();
            let open_res = loop {
                let wire_for_cand = if uploaded_resolved.attachments.is_empty() {
                    ctx.wire_bytes.clone()
                } else {
                    match build_turn_wire(&TurnWireOptions {
                        user_text: ctx.base_user_text.to_string(),
                        system_text: None,
                        images: uploaded_resolved.attachments.clone(),
                        mode_category: ctx.mode_category,
                        thinking_level: ctx.thinking_level,
                        temporary_chat: ctx.temporary_chat,
                        allow_native_tools: ctx.allow_native_tools,
                        image_generation: false,
                    }) {
                        Ok(w) => Bytes::from(w),
                        Err(_) => {
                            return Err(StreamOpenFailure {
                                fault: GatewayFault::new("PROMPT_TOO_LARGE", 413),
                                attempts,
                                account_id: last_account_id,
                                opened: false,
                                failover_events,
                            });
                        }
                    }
                };
                let step_budget = match remaining_budget(ctx.deadline) {
                    Ok(b) => b,
                    Err(e) => break Err(e),
                };
                let grpc_timeout = ctx.grpc_timeout.unwrap_or(step_budget);
                match open_h2_with_token_retry_stream(
                    ctx.accounts_mu,
                    ctx.profile,
                    candidate,
                    ctx.token_endpoint,
                    ctx.rpc_url,
                    wire_for_cand,
                    step_budget,
                    grpc_timeout,
                    ctx.request_id,
                    ctx.model_id,
                    ctx.env,
                )
                .await
                {
                    Ok(stream) => {
                        crate::gateway::transport_recovery::flush_account_rotated_token(
                            ctx.store_mu,
                            ctx.accounts_mu,
                            &candidate.id,
                        );
                        break Ok(stream);
                    }
                    Err(e)
                        if !stale_blob_retried
                            && !uploaded_resolved.used_cached_keys.is_empty()
                            && is_stale_blob_rejection(&e.code) =>
                    {
                        if let Ok(accts) = ctx.accounts_mu.lock() {
                            accts
                                .blob_cache()
                                .evict_keys(&uploaded_resolved.used_cached_keys);
                        }
                        stale_blob_retried = true;
                        let Ok(retry_budget) = remaining_budget(ctx.deadline) else {
                            break Err(e);
                        };
                        match upload_turn_media_for_candidate_detailed(
                            ctx.accounts_mu,
                            ctx.profile,
                            candidate,
                            ctx.token_endpoint,
                            ctx.allow_insecure_test_downloads,
                            ctx.media_items,
                            true,
                            retry_budget,
                            ctx.env,
                        )
                        .await
                        {
                            Ok(fresh) => uploaded_resolved = fresh,
                            Err(up_err) => break Err(up_err),
                        }
                    }
                    Err(e)
                        if crate::gateway::transport_recovery::maybe_retry_open_transport(
                            &e,
                            ctx.rpc_url,
                            &mut open_transport_retries,
                            ctx.deadline.saturating_duration_since(Instant::now()),
                            ctx.deadline,
                        )
                        .await => {}
                    Err(e) => break Err(e),
                }
            };
            match open_res {
                Ok(stream) => {
                    let headers_at = Instant::now();
                    return Ok(OpenedCandidateStream {
                        candidate_idx: idx,
                        candidate: candidate.clone(),
                        stream,
                        uploaded_media: uploaded_resolved.attachments,
                        used_cached_keys: uploaded_resolved.used_cached_keys,
                        account_slot,
                        attempts,
                        failover_events,
                        retained,
                        open_started,
                        headers_at,
                        credential_generation: cred_gen,
                    });
                }
                Err(e) => {
                    record_account_turn_failure(ctx.store_mu, ctx.accounts_mu, &candidate.id, &e);
                    ctx.pool
                        .stats()
                        .record_provider_failure(&candidate.id, ctx.model_id, &e);
                    let retryable = should_failover_fault(&ctx.pool.policy, &e);
                    prev_failed = Some((candidate.id.clone(), e.code.clone()));
                    retained.record_open_failure(e, Some(candidate.id.clone()));
                    drop(account_slot);
                    tried_failed.insert(candidate.id.clone());
                    if !retryable {
                        stop_all = true;
                        break;
                    }
                }
            }
        }
        if stop_all {
            break;
        }
        if saw_busy
            && candidates
                .iter()
                .skip(start_idx)
                .any(|c| !tried_failed.contains(&c.id))
            && let Ok(rem) = remaining_budget(ctx.deadline)
        {
            let _ = tokio::time::timeout(rem, slot_rx.changed()).await;
            continue;
        }
        break;
    }

    if attempts == 0 && saw_busy_ever {
        return Err(StreamOpenFailure {
            fault: GatewayFault::new("ACCOUNT_BUSY", 409),
            attempts,
            account_id: last_account_id,
            opened: false,
            failover_events,
        });
    }

    let (fault, account_id, opened) = retained.into_parts(last_account_id);
    Err(StreamOpenFailure {
        fault,
        attempts,
        account_id,
        opened,
        failover_events,
    })
}

/// Ensures an in-flight OAuth refresh slot is always cleared and waiters woken on drop/cancel.
struct RefreshInflightGuard<'a> {
    accounts_mu: &'a Mutex<AccountManager>,
    account_id: String,
    refresh_id: u64,
    tx: tokio::sync::watch::Sender<bool>,
}

impl Drop for RefreshInflightGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut accts) = self.accounts_mu.lock() {
            accts.finish_token_refresh(&self.account_id, self.refresh_id);
        }
        let _ = self.tx.send(true);
    }
}

pub(crate) async fn resolve_access_token(
    accounts_mu: &Mutex<AccountManager>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    token_endpoint: &str,
    force_refresh: bool,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<String, GatewayFault> {
    if !force_refresh {
        if let Some(cached) = accounts_mu.lock()?.cached_access_token(&candidate.id) {
            return Ok(cached);
        }
        if let Some(ref direct) = candidate.direct_access_token {
            return Ok(direct.clone());
        }
    }
    if candidate.refresh_token.is_empty() {
        return Err(GatewayFault::new("LOGIN_REQUIRED", 409));
    }
    let prof = profile.ok_or_else(|| GatewayFault::new("OAUTH_PROFILE_REQUIRED", 409))?;
    let deadline = Instant::now() + timeout;

    // Singleflight coalescing: if another request is already refreshing this account's token,
    // wait on its `watch` channel under our deadline instead of firing duplicate OAuth calls.
    let (refresh_id, leader_tx) = loop {
        let state = {
            let mut accts = accounts_mu.lock()?;
            if !force_refresh && let Some(cached) = accts.cached_access_token(&candidate.id) {
                return Ok(cached);
            }
            accts.begin_or_join_token_refresh(&candidate.id)
        };
        match state {
            Ok(pair) => break pair,
            Err(mut waiter_rx) => {
                let rem = remaining_budget(deadline)?;
                let _ = tokio::time::timeout(rem, waiter_rx.wait_for(|&done| done))
                    .await
                    .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?;
                if let Some(cached) = accounts_mu.lock()?.cached_access_token(&candidate.id) {
                    return Ok(cached);
                }
            }
        }
    };
    let _guard = RefreshInflightGuard {
        accounts_mu,
        account_id: candidate.id.clone(),
        refresh_id,
        tx: leader_tx,
    };

    let mut last_err = GatewayFault::new("OAUTH_REFRESH_FAILED", 502);
    for attempt in 0..2 {
        let rem = remaining_budget(deadline)?;
        let (cred_gen, active_rt) = {
            let accts = accounts_mu.lock()?;
            (
                accts.credential_generation(&candidate.id),
                accts.latest_refresh_token(&candidate.id, &candidate.refresh_token),
            )
        };
        match AccountManager::refresh_token_remote(prof, &active_rt, token_endpoint, rem, env).await
        {
            Ok((token, rotated_rt, expires_in)) => {
                let mut accts = accounts_mu.lock()?;
                if accts.credential_generation(&candidate.id) == cred_gen {
                    accts.cache_access_token(candidate.id.clone(), token.clone(), expires_in);
                    if let Some(new_rt) = rotated_rt.filter(|s| !s.is_empty() && s != &active_rt) {
                        accts.record_rotated_refresh_token(
                            candidate.id.clone(),
                            cred_gen,
                            active_rt,
                            new_rt,
                        );
                    }
                }
                return Ok(token);
            }
            Err(err) if err.code == "NATIVE_TURN_TIMEOUT" || err.code == "OAUTH_TOKEN_REVOKED" => {
                return Err(err);
            }
            Err(err) => {
                last_err = err;
                if attempt == 0 {
                    let delay = Duration::from_millis(150);
                    if remaining_budget(deadline).is_ok_and(|r| r > delay) {
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                }
                break;
            }
        }
    }
    Err(last_err)
}

pub(crate) fn extract_grpc_status_strict(
    headers: &HeaderMap,
    trailers: Option<&HeaderMap>,
) -> Result<Option<u32>, GatewayFault> {
    let raw = trailers
        .and_then(|t| t.get("grpc-status"))
        .or_else(|| headers.get("grpc-status"));
    let Some(val) = raw else {
        return Ok(None);
    };
    let s = val
        .to_str()
        .map(str::trim)
        .map_err(|_| GatewayFault::new("NATIVE_INVALID_STATUS", 502))?;
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(GatewayFault::new("NATIVE_INVALID_STATUS", 502));
    }
    let code = s
        .parse::<u32>()
        .ok()
        .filter(|&c| c <= 16)
        .ok_or_else(|| GatewayFault::new("NATIVE_INVALID_STATUS", 502))?;
    Ok(Some(code))
}

pub(crate) fn extract_grpc_status(
    headers: &HeaderMap,
    trailers: Option<&HeaderMap>,
) -> Option<u32> {
    extract_grpc_status_strict(headers, trailers).ok().flatten()
}

pub(crate) fn extract_grpc_message(
    headers: &HeaderMap,
    trailers: Option<&HeaderMap>,
) -> Option<String> {
    let raw = trailers
        .and_then(|t| t.get("grpc-message"))
        .or_else(|| headers.get("grpc-message"))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let trimmed: String = raw.chars().take(240).collect();
    Some(crate::gateway::mcp_tasks::redact_diagnostic(&trimmed))
}

pub(crate) use crate::gateway::failover_select::{UpstreamLogCtx, map_grpc_status_with_message};

pub(crate) use crate::gateway::turn_finalize::{remaining_budget, resolve_post_text_idle_timeout};

fn check_upstream_http_status(
    status: http::StatusCode,
    headers: &HeaderMap,
) -> Result<(), GatewayFault> {
    let mut fault = match status.as_u16() {
        200 => return Ok(()),
        401 => GatewayFault::new("NATIVE_PERMISSION_OR_AUTH", 401),
        403 => GatewayFault::new("NATIVE_PERMISSION_OR_AUTH", 403),
        429 => GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429),
        503 => GatewayFault::new("NATIVE_UPSTREAM_UNAVAILABLE", 503),
        _ => GatewayFault::new("NATIVE_HTTP_REJECTED", 502),
    };
    if matches!(status.as_u16(), 429 | 503)
        && let Some(secs) = headers
            .get(http::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_retry_after_secs)
    {
        fault = fault.with_retry_after_secs(secs);
    }
    Err(fault
        .with_upstream_response()
        .with_upstream_status(status.as_u16()))
}

/// Centralized retry / failover eligibility across HTTP, streaming, and media paths (`A-011`, `A-023`).
pub(crate) fn should_failover_fault(policy: &PoolPolicy, fault: &GatewayFault) -> bool {
    // Post-commit media/generation failures and non-provider faults must NEVER fail over.
    if fault.is_generation_committed() || !matches!(fault.kind, FaultKind::Provider) {
        return false;
    }
    match fault.code.as_str() {
        // Global/request-level faults never benefit from switching accounts (`A-023`).
        "NATIVE_TURN_TIMEOUT"
        | "NATIVE_TURN_ABORTED"
        | "REQUEST_CANCELLED"
        | "OAUTH_PROFILE_REQUIRED"
        | "PROMPT_TOO_LARGE"
        | "PROMPT_SIZE_LIMIT"
        | "NATIVE_SEARCH_PROMPT_TOO_LARGE"
        | "NATIVE_YOUTUBE_PROMPT_TOO_LARGE"
        | "UNSUPPORTED_NATIVE_TOOL_REPORT"
        | "UNSUPPORTED_NATIVE_TOOL_EVENT"
        | "NATIVE_METADATA_LIMIT"
        | "NATIVE_TOOL_STATUS_LIMIT"
        | "NATIVE_SEARCH_NOT_OBSERVED"
        | "NATIVE_YOUTUBE_NOT_OBSERVED"
        | "NATIVE_THINKING_MISMATCH"
        | "NATIVE_RESPONSE_REFUSED"
        | "NATIVE_ASYNC_RESPONSE_UNSUPPORTED"
        | "NATIVE_RESPONSE_LIMIT"
        | "NATIVE_FRAME_REJECTED"
        | "NATIVE_RECEIVE_LIMIT"
        | "RESPONSE_TOO_LARGE"
        | "TOOL_SIZE_LIMIT"
        | "INTERNAL_ERROR" => false,
        "NATIVE_QUOTA_EXHAUSTED" | "NATIVE_QUOTA_INSUFFICIENT" | "MODEL_DOWNGRADE_REJECTED" => {
            policy.allow_quota_failover || policy.allow_failover || policy.allow_automatic_recovery
        }
        "EMPTY_NATIVE_RESPONSE" | UPSTREAM_GENERIC_FAILURE => {
            policy.allow_empty_response_failover
                || policy.allow_failover
                || policy.allow_automatic_recovery
        }
        "MALFORMED_TOOL_CALL"
        | "UNDECLARED_TOOL_CALL"
        | "TOOL_ARGUMENT_SCHEMA_MISMATCH"
        | "TOOL_CHOICE_VIOLATION"
        | "INVALID_STRUCTURED_OUTPUT_JSON"
        | "STRUCTURED_OUTPUT_SCHEMA_MISMATCH" => policy.allow_automatic_recovery,
        _ => policy.allow_failover || policy.allow_automatic_recovery,
    }
}

/// Enforces resolved upstream mode & output verification (`A-010`).
pub(crate) use crate::gateway::output_verify::{
    OutputVerifyInput, TurnWireBudget, verify_native_output,
};
