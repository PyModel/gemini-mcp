//! Native Veo MP4 video & animated GIF generation + I2V/R2V (`POST /v1/videos/generations`,
//! MCP `gemini_generate_video`, CLI `gemini-gateway video`).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use bytes::Bytes;
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::contribution_download::{
    download_contribution_media_committed, download_lh3_image_committed,
    validate_contribution_download_url, validate_generated_image_url_opts,
};
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::media_turn::{
    ConversationCleanupGuard, MediaDiagnostics, MediaPhase, VEO_CLEANUP_TIMEOUT,
    format_media_timeout_message,
};
use crate::gateway::media_upload::{
    ExtractedMediaItem, MediaSource, ResolvedAttachments, is_stale_blob_rejection,
};
use crate::gateway::pool::AccountPool;
use crate::gateway::provider::{
    UpstreamEndpoints, UpstreamLogCtx, extract_grpc_message, extract_grpc_status_strict,
    map_grpc_status_with_message, open_h2_with_token_retry, record_account_turn_failure,
    record_account_turn_success, remaining_budget, send_h2_with_token_retry, should_failover_fault,
    upload_turn_media_for_candidate_detailed,
};
use crate::gateway::state::StateStore;
use crate::gateway::telemetry::TelemetryStore;
pub use crate::gateway::video_gen_contract::{
    GeneratedVideo, MAX_HTTP_JSON_VIDEO_BYTES, MAX_VIDEO_DOWNLOAD_BYTES,
    MAX_VIDEO_GEN_REFERENCE_IMAGES, MAX_VIDEO_PROMPT_BYTES, MAX_VIDEO_THUMBNAIL_BYTES,
    NormalizedVideoGenRequest, normalize_video_generation_request,
};
use crate::gateway::video_gen_contract::{
    VideoBlockAccumulator, build_video_prompt, map_video_error, sanitize_video_filename,
    video_no_output_fault,
};
use crate::wire::robin::{
    NATIVE_CONVERSATION_TURN_PATH, NATIVE_RPC_PATH, attachment_extension_for_mime,
    decode_grpc_frames,
};
use crate::wire::robin_media::{
    VideoGenWireOptions, build_get_conversation_turn_wire, build_video_generation_wire,
    decode_conversation_turn_videos_detailed, decode_generated_videos_detailed,
    extract_turn_identifiers_strict, inspect_unexpected_video_tools, new_client_instance_id,
};
use crate::wire::transport::H2ChunkPoll;

const MAX_WRAPPED_PROMPT_BYTES: usize = 4 * 1024 * 1024;
const MAX_VIDEO_STREAM_BUFFER_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_VIDEO_TIMEOUT: Duration = Duration::from_secs(300);
const POLL_INTERVAL: Duration = Duration::from_secs(5);
const PER_POLL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_CONSECUTIVE_POLL_TRANSIENT: usize = 3;
const VIDEO_DOWNLOAD_CAP: Duration = Duration::from_secs(90);
const THUMBNAIL_SUPPLEMENTAL_CAP: Duration = Duration::from_secs(15);
const MIN_SUPPLEMENTAL_BUDGET: Duration = Duration::from_millis(500);
const VIDEO_UPLOAD_CAP: Duration = Duration::from_secs(60);

/// Native chat model every video request runs on; per-key model allowlists apply to it.
pub(crate) const VIDEO_NATIVE_MODEL: &str = "gemini-helium";

/// Executes native Veo video (`mp4`) or animated GIF (`gif`) generation with optional I2V/R2V
/// reference images, `GetConversationTurn` async polling, confirmed-Free account exclusion,
/// irreversible `generation_committed` boundaries, and best-effort `DeleteConversation` cleanup.
#[expect(clippy::too_many_arguments, reason = "Veo generation pipeline")]
pub async fn execute_video_generation(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Arc<Mutex<AccountManager>>,
    telemetry_mu: Option<&Mutex<TelemetryStore>>,
    pool: &AccountPool,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    req: &NormalizedVideoGenRequest,
    max_download_bytes: usize,
    request_id: &str,
) -> Result<GeneratedVideo, GatewayFault> {
    let (candidates, profile, configured_timeout_ms) = {
        let store = store_mu.lock()?;
        // Paid Google AI Plus / Pro / Ultra accounts only: exclude confirmed Free accounts,
        // and prefer lowest eligible paid tier first to conserve higher tiers.
        let list = crate::gateway::provider_pool::eligible_candidates_with_opts(
            &store,
            pool,
            Some(VIDEO_NATIVE_MODEL),
            None,
            crate::gateway::pool::CandidateSelectionOpts {
                exclude_confirmed_free: true,
                prefer_tier_order: Some(crate::gateway::pool::TierOrder::LowestFirst),
                ..Default::default()
            },
        );
        let prof = AccountManager::profile_from_store(&store).ok();
        (list, prof, store.settings().timeout_ms)
    };
    if candidates.is_empty() {
        return Err(GatewayFault::new("NO_AVAILABLE_ACCOUNTS", 503));
    }

    let prompt_text = build_video_prompt(&req.prompt, &req.format, !req.images.is_empty());
    if prompt_text.len() > MAX_WRAPPED_PROMPT_BYTES {
        return Err(GatewayFault::new("PROMPT_TOO_LARGE", 413));
    }
    let ref_media_items: Vec<ExtractedMediaItem> = req
        .images
        .iter()
        .enumerate()
        .map(|(i, img)| {
            let ext = attachment_extension_for_mime(&img.mime_type).unwrap_or("png");
            ExtractedMediaItem {
                filename: format!("image-{}.{ext}", i + 1),
                mime_type: img.mime_type.clone(),
                source: MediaSource::InlineBytes(Bytes::from(img.bytes.clone())),
            }
        })
        .collect();

    let rpc_url = Url::parse(&format!(
        "{}{}",
        endpoints.native_origin.trim_end_matches('/'),
        NATIVE_RPC_PATH
    ))
    .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let poll_url = Url::parse(&format!(
        "{}{}",
        endpoints.native_origin.trim_end_matches('/'),
        NATIVE_CONVERSATION_TURN_PATH
    ))
    .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;

    let max_accounts = if pool.policy.allow_failover
        || pool.policy.allow_quota_failover
        || pool.policy.allow_automatic_recovery
    {
        candidates.len()
    } else {
        1
    };
    let overall_timeout = if configured_timeout_ms > 0 {
        Duration::from_millis(configured_timeout_ms.max(1000))
    } else {
        DEFAULT_VIDEO_TIMEOUT
    };
    let deadline = Instant::now() + overall_timeout;
    let is_gif = req.format == "gif";
    let mut last_err = GatewayFault::new("NO_AVAILABLE_ACCOUNTS", 503);
    let mut prev_failed: Option<(String, String)> = None;

    let selected: Vec<&_> = candidates.iter().take(max_accounts).collect();
    let mut tried_failed: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut saw_busy_ever = false;
    let mut any_attempted = false;

    loop {
        let mut slot_rx = pool.subscribe_slot_release();
        let mut saw_busy = false;
        let mut stop_all = false;

        for &candidate in &selected {
            if tried_failed.contains(&candidate.id) {
                continue;
            }
            if remaining_budget(deadline).is_err() {
                let mut d = MediaDiagnostics::new();
                d.set_phase(MediaPhase::Init);
                return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                    .with_public_message(format_media_timeout_message("video", &d))
                    .with_media_diagnostics(d.snapshot()));
            }
            let Some(_acct_slot) = pool.acquire_account_slot(&candidate.id) else {
                saw_busy = true;
                saw_busy_ever = true;
                continue;
            };
            any_attempted = true;
            if let Some((from_id, reason)) = prev_failed.take()
                && from_id != candidate.id
                && let Some(telem) = telemetry_mu
            {
                telem
                    .lock()?
                    .record_failover(&from_id, &candidate.id, &reason, "video_gen");
            }

            let client_instance_id = new_client_instance_id();
            let mut cleanup_guard = ConversationCleanupGuard::new(
                Arc::clone(accounts_mu),
                profile.clone(),
                candidate.clone(),
                endpoints.clone(),
                VEO_CLEANUP_TIMEOUT,
                env.clone(),
            );
            let mut conv_ambiguous = false;

            let attempt_res: Result<GeneratedVideo, GatewayFault> = async {
                let mut diag = MediaDiagnostics::new();
                let mut uploaded_resolved = if ref_media_items.is_empty() {
                    ResolvedAttachments::default()
                } else {
                    diag.start_upload();
                    let up_budget = remaining_budget(deadline)
                        .map_err(|_| {
                            GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                .with_public_message(format_media_timeout_message("video", &diag))
                                .with_media_diagnostics(diag.snapshot())
                        })?
                        .min(VIDEO_UPLOAD_CAP);
                    let res = upload_turn_media_for_candidate_detailed(
                        accounts_mu,
                        profile.as_ref(),
                        candidate,
                        &endpoints.token_endpoint,
                        endpoints.allow_insecure_test_downloads,
                        &ref_media_items,
                        false,
                        up_budget,
                        env,
                    )
                    .await
                    .map_err(|e| {
                        if e.code == "NATIVE_TURN_TIMEOUT" {
                            GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                .with_public_message(format_media_timeout_message("video", &diag))
                                .with_media_diagnostics(diag.snapshot())
                        } else {
                            e
                        }
                    })?;
                    diag.finish_upload();
                    res
                };

                let mut stale_blob_retried = false;
                let mut acc: VideoBlockAccumulator;
                let mut conv_id: Option<String>;
                let mut req_id: Option<String>;
                let mut resp_id: Option<String>;
                let mut unexpected_tool: bool;
                let mut committed: bool;

                loop {
                    let wire = build_video_generation_wire(&VideoGenWireOptions {
                        prompt: prompt_text.clone(),
                        images: uploaded_resolved.attachments.clone(),
                        aspect_ratio: req.aspect_ratio.clone(),
                        format: req.format.clone(),
                        client_instance_id: client_instance_id.clone(),
                    })
                    .map_err(|_| GatewayFault::new("PROMPT_TOO_LARGE", 413))?;
                    diag.set_phase(MediaPhase::Open);
                    let open_budget = remaining_budget(deadline).map_err(|_| {
                        GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                            .with_public_message(format_media_timeout_message("video", &diag))
                            .with_media_diagnostics(diag.snapshot())
                    })?;
                    let mut stream = match open_h2_with_token_retry(
                        accounts_mu,
                        profile.as_ref(),
                        candidate,
                        &endpoints.token_endpoint,
                        &rpc_url,
                        &wire,
                        open_budget,
                        request_id,
                        VIDEO_NATIVE_MODEL,
                        env,
                    )
                    .await
                    {
                        Ok(s) => s,
                        Err(e)
                            if !stale_blob_retried
                                && !uploaded_resolved.used_cached_keys.is_empty()
                                && is_stale_blob_rejection(&e.code) =>
                        {
                            if let Ok(accts) = accounts_mu.lock() {
                                accts
                                    .blob_cache()
                                    .evict_keys(&uploaded_resolved.used_cached_keys);
                            }
                            stale_blob_retried = true;
                            diag.start_upload();
                            let up_budget = remaining_budget(deadline)
                                .map_err(|_| {
                                    GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                        .with_public_message(format_media_timeout_message(
                                            "video", &diag,
                                        ))
                                        .with_media_diagnostics(diag.snapshot())
                                })?
                                .min(VIDEO_UPLOAD_CAP);
                            uploaded_resolved = upload_turn_media_for_candidate_detailed(
                                accounts_mu,
                                profile.as_ref(),
                                candidate,
                                &endpoints.token_endpoint,
                                endpoints.allow_insecure_test_downloads,
                                &ref_media_items,
                                true,
                                up_budget,
                                env,
                            )
                            .await
                            .map_err(|err| {
                                if err.code == "NATIVE_TURN_TIMEOUT" {
                                    GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                        .with_public_message(format_media_timeout_message(
                                            "video", &diag,
                                        ))
                                        .with_media_diagnostics(diag.snapshot())
                                } else {
                                    err
                                }
                            })?;
                            diag.finish_upload();
                            continue;
                        }
                        Err(e) => {
                            if e.code == "NATIVE_TURN_TIMEOUT" {
                                return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                    .with_public_message(format_media_timeout_message(
                                        "video", &diag,
                                    ))
                                    .with_media_diagnostics(diag.snapshot()));
                            }
                            return Err(e);
                        }
                    };

                    diag.record_headers();
                    let resp_headers = stream.headers.clone();
                    acc = VideoBlockAccumulator::default();
                    conv_id = None;
                    req_id = None;
                    resp_id = None;
                    unexpected_tool = false;
                    committed = false;
                    let frames_before = diag.frame_count;
                    let mut raw_buf = Vec::new();

                    // Stream Phase-1 frames incrementally so conv_id/cleanup_conv_id/committed are
                    // recorded immediately on frame 1 even if a later chunk or trailer fails.
                    let mut retry_stale = false;
                    loop {
                        if remaining_budget(deadline).is_err() {
                            if committed {
                                diag.mark_committed();
                            }
                            return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                .with_public_message(format_media_timeout_message("video", &diag))
                                .with_media_diagnostics(diag.snapshot())
                                .with_generation_committed(committed));
                        }
                        match stream.next_chunk(None).await {
                            Ok(H2ChunkPoll::Data(chunk)) => {
                                if raw_buf.len().saturating_add(chunk.len())
                                    > MAX_VIDEO_STREAM_BUFFER_BYTES
                                {
                                    return Err(GatewayFault::new("NATIVE_STREAM_FAILED", 502)
                                        .with_generation_committed(committed));
                                }
                                raw_buf.extend_from_slice(&chunk);
                                let frames = decode_grpc_frames(&mut raw_buf).map_err(|_| {
                                    GatewayFault::new("NATIVE_VIDEO_RESPONSE_INVALID", 502)
                                        .with_generation_committed(committed)
                                })?;
                                for frame in &frames {
                                    diag.record_frame();
                                    match inspect_unexpected_video_tools(frame) {
                                        Ok(true) => unexpected_tool = true,
                                        Ok(false) => {}
                                        Err(_) => acc.malformed = true,
                                    }
                                    match extract_turn_identifiers_strict(frame) {
                                        Ok(Some(ids)) => {
                                            if ids.malformed {
                                                conv_ambiguous = true;
                                                cleanup_guard.set(None);
                                            }
                                            if let Some(cid) = ids.conversation_id {
                                                if let Some(ref existing) = conv_id
                                                    && existing != &cid
                                                {
                                                    conv_ambiguous = true;
                                                    cleanup_guard.set(None);
                                                } else {
                                                    if !conv_ambiguous {
                                                        cleanup_guard.set(Some(&cid));
                                                    }
                                                    conv_id = Some(cid);
                                                }
                                            }
                                            if let Some(rid) = ids.request_id {
                                                if let Some(ref existing) = req_id
                                                    && existing != &rid
                                                {
                                                    conv_ambiguous = true;
                                                    cleanup_guard.set(None);
                                                } else {
                                                    req_id = Some(rid);
                                                }
                                            }
                                            if ids.response_id.is_some() {
                                                resp_id = ids.response_id;
                                            }
                                        }
                                        Ok(None) => {}
                                        Err(_) => acc.malformed = true,
                                    }
                                    match decode_generated_videos_detailed(frame) {
                                        Ok(Some(decoded)) => {
                                            if decoded.completed {
                                                diag.record_model_completed();
                                            }
                                            acc.apply(decoded, is_gif);
                                            if acc.has_target_asset(is_gif) {
                                                diag.record_asset();
                                            }
                                        }
                                        Ok(None) => {}
                                        Err(_) => acc.malformed = true,
                                    }
                                    if !committed
                                        && ((conv_id.is_some() && req_id.is_some())
                                            || acc.has_evidence)
                                    {
                                        committed = true;
                                        diag.mark_committed();
                                    }
                                }
                            }
                            Ok(H2ChunkPoll::Eof | H2ChunkPoll::IdleTimeout) => {
                                diag.record_wire_end();
                                break;
                            }
                            Err(e) => {
                                if e.code == "NATIVE_TURN_TIMEOUT" {
                                    if committed {
                                        diag.mark_committed();
                                    }
                                    return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                        .with_public_message(format_media_timeout_message(
                                            "video", &diag,
                                        ))
                                        .with_media_diagnostics(diag.snapshot())
                                        .with_generation_committed(committed));
                                }
                                if !committed
                                    && diag.frame_count == frames_before
                                    && !stale_blob_retried
                                    && !uploaded_resolved.used_cached_keys.is_empty()
                                    && is_stale_blob_rejection(&e.code)
                                {
                                    retry_stale = true;
                                    break;
                                }
                                return Err(e.with_generation_committed(committed));
                            }
                        }
                    }
                    if !retry_stale {
                        if !raw_buf.is_empty() {
                            return Err(GatewayFault::new("NATIVE_VIDEO_RESPONSE_INVALID", 502)
                                .with_generation_committed(committed));
                        }
                        let trailers = stream.trailers().await.map_err(|e| {
                            if e.code == "NATIVE_TURN_TIMEOUT" {
                                if committed {
                                    diag.mark_committed();
                                }
                                GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                    .with_public_message(format_media_timeout_message(
                                        "video", &diag,
                                    ))
                                    .with_media_diagnostics(diag.snapshot())
                                    .with_generation_committed(committed)
                            } else {
                                e.with_generation_committed(committed)
                            }
                        })?;
                        let grpc_code =
                            extract_grpc_status_strict(&resp_headers, trailers.as_ref())
                                .map_err(|e| e.with_generation_committed(committed))?;
                        let Some(grpc_code) = grpc_code else {
                            return Err(GatewayFault::new("NATIVE_INVALID_STATUS", 502)
                                .with_generation_committed(committed));
                        };
                        if grpc_code != 0 {
                            let msg = extract_grpc_message(&resp_headers, trailers.as_ref());
                            let mapped = map_grpc_status_with_message(
                                grpc_code,
                                msg.as_deref(),
                                UpstreamLogCtx {
                                    request_id,
                                    account_id: &candidate.id,
                                    model: VIDEO_NATIVE_MODEL,
                                },
                            );
                            if !committed
                                && diag.frame_count == frames_before
                                && !stale_blob_retried
                                && !uploaded_resolved.used_cached_keys.is_empty()
                                && is_stale_blob_rejection(&mapped.code)
                            {
                                retry_stale = true;
                            } else {
                                return Err(mapped.with_generation_committed(committed));
                            }
                        }
                    }
                    if retry_stale {
                        if let Ok(accts) = accounts_mu.lock() {
                            accts
                                .blob_cache()
                                .evict_keys(&uploaded_resolved.used_cached_keys);
                        }
                        stale_blob_retried = true;
                        diag.start_upload();
                        let up_budget = remaining_budget(deadline)
                            .map_err(|_| {
                                GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                    .with_public_message(format_media_timeout_message(
                                        "video", &diag,
                                    ))
                                    .with_media_diagnostics(diag.snapshot())
                            })?
                            .min(VIDEO_UPLOAD_CAP);
                        uploaded_resolved = upload_turn_media_for_candidate_detailed(
                            accounts_mu,
                            profile.as_ref(),
                            candidate,
                            &endpoints.token_endpoint,
                            endpoints.allow_insecure_test_downloads,
                            &ref_media_items,
                            true,
                            up_budget,
                            env,
                        )
                        .await
                        .map_err(|err| {
                            if err.code == "NATIVE_TURN_TIMEOUT" {
                                GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                    .with_public_message(format_media_timeout_message(
                                        "video", &diag,
                                    ))
                                    .with_media_diagnostics(diag.snapshot())
                            } else {
                                err
                            }
                        })?;
                        diag.finish_upload();
                        continue;
                    }
                    break;
                }

                if !conv_ambiguous {
                    cleanup_guard.set(conv_id.as_deref());
                }
                if unexpected_tool {
                    return Err(GatewayFault::new("NATIVE_VIDEO_UNEXPECTED_TOOL", 502)
                        .with_generation_committed(conv_id.is_some() || acc.has_evidence));
                }
                if conv_ambiguous {
                    return Err(GatewayFault::new("NATIVE_VIDEO_RESPONSE_INVALID", 502)
                        .with_generation_committed(committed));
                }
                if !committed {
                    match acc.downgrade_reason {
                        Some(8) => return Err(GatewayFault::new("NATIVE_QUOTA_INSUFFICIENT", 429)),
                        Some(2 | 3 | 6) => {
                            return Err(GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429));
                        }
                        _ => {}
                    }
                }
                if let Some(ref err) = acc.error {
                    return Err(map_video_error(err));
                }

                // Phase 2: Async GetConversationTurn polling when asset is still pending.
                if !acc.has_target_asset(is_gif) && acc.pending {
                    let (Some(cid), Some(rid)) = (conv_id.as_deref(), req_id.as_deref()) else {
                        return Err(GatewayFault::new("NATIVE_VIDEO_RESPONSE_INVALID", 502)
                            .with_generation_committed(committed));
                    };
                    diag.set_phase(MediaPhase::Generating);
                    diag.mark_committed();
                    let mut transient_errs = 0usize;
                    loop {
                        let rem = remaining_budget(deadline).map_err(|_| {
                            GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                .with_public_message(format_media_timeout_message("video", &diag))
                                .with_media_diagnostics(diag.snapshot())
                                .with_generation_committed(true)
                        })?;
                        let sleep_for = POLL_INTERVAL.min(rem);
                        tokio::time::sleep(sleep_for).await;
                        let poll_budget = remaining_budget(deadline)
                            .map_err(|_| {
                                GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                    .with_public_message(format_media_timeout_message(
                                        "video", &diag,
                                    ))
                                    .with_media_diagnostics(diag.snapshot())
                                    .with_generation_committed(true)
                            })?
                            .min(PER_POLL_TIMEOUT);
                        let poll_wire = build_get_conversation_turn_wire(
                            cid,
                            rid,
                            resp_id.as_deref(),
                            &client_instance_id,
                        )
                        .map_err(|_| {
                            GatewayFault::new("NATIVE_VIDEO_RESPONSE_INVALID", 502)
                                .with_generation_committed(true)
                        })?;
                        let poll_resp = match send_h2_with_token_retry(
                            accounts_mu,
                            profile.as_ref(),
                            candidate,
                            &endpoints.token_endpoint,
                            &poll_url,
                            &poll_wire,
                            poll_budget,
                            request_id,
                            VIDEO_NATIVE_MODEL,
                            env,
                        )
                        .await
                        {
                            Ok(r) => {
                                transient_errs = 0;
                                r
                            }
                            Err(e)
                                if (matches!(
                                    e.code.as_str(),
                                    "NATIVE_UPSTREAM_UNAVAILABLE"
                                        | "NATIVE_TURN_TIMEOUT"
                                        | "NATIVE_STREAM_FAILED"
                                        | "NATIVE_CONNECTION_FAILED"
                                        | "NATIVE_STREAM_RESET"
                                        | "NATIVE_STREAM_CLOSED_EARLY"
                                ) || (e.code == "NATIVE_HTTP_REJECTED"
                                    && e.upstream_status()
                                        .is_some_and(|s| (500..=504).contains(&s))))
                                    && transient_errs < MAX_CONSECUTIVE_POLL_TRANSIENT
                                    && remaining_budget(deadline).is_ok() =>
                            {
                                transient_errs += 1;
                                continue;
                            }
                            Err(e) => {
                                if e.code == "NATIVE_TURN_TIMEOUT" {
                                    return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                        .with_public_message(format_media_timeout_message(
                                            "video", &diag,
                                        ))
                                        .with_media_diagnostics(diag.snapshot())
                                        .with_generation_committed(true));
                                }
                                return Err(e.with_generation_committed(true));
                            }
                        };
                        let gc = extract_grpc_status_strict(
                            &poll_resp.headers,
                            poll_resp.trailers.as_ref(),
                        )
                        .map_err(|e| e.with_generation_committed(true))?;
                        let Some(gc) = gc else {
                            return Err(GatewayFault::new("NATIVE_INVALID_STATUS", 502)
                                .with_generation_committed(true));
                        };
                        if gc != 0 {
                            let msg = extract_grpc_message(
                                &poll_resp.headers,
                                poll_resp.trailers.as_ref(),
                            );
                            return Err(map_grpc_status_with_message(
                                gc,
                                msg.as_deref(),
                                UpstreamLogCtx {
                                    request_id,
                                    account_id: &candidate.id,
                                    model: VIDEO_NATIVE_MODEL,
                                },
                            )
                            .with_generation_committed(true));
                        }
                        let mut pbuf = poll_resp.body;
                        let pframes = decode_grpc_frames(&mut pbuf).map_err(|_| {
                            GatewayFault::new("NATIVE_VIDEO_RESPONSE_INVALID", 502)
                                .with_generation_committed(true)
                        })?;
                        if !pbuf.is_empty() || pframes.len() != 1 {
                            return Err(GatewayFault::new("NATIVE_VIDEO_RESPONSE_INVALID", 502)
                                .with_generation_committed(true));
                        }
                        let Some(first) = pframes.first() else {
                            return Err(GatewayFault::new("NATIVE_VIDEO_RESPONSE_INVALID", 502)
                                .with_generation_committed(true));
                        };
                        let decoded =
                            decode_conversation_turn_videos_detailed(first).map_err(|_| {
                                GatewayFault::new("NATIVE_VIDEO_RESPONSE_INVALID", 502)
                                    .with_generation_committed(true)
                            })?;
                        if decoded.malformed {
                            return Err(GatewayFault::new("NATIVE_VIDEO_RESPONSE_INVALID", 502)
                                .with_generation_committed(true));
                        }
                        let had_pending_this_poll = !decoded.pending_messages.is_empty();
                        let had_error_this_poll = !decoded.errors.is_empty();
                        let had_target_this_poll = if is_gif {
                            !decoded.gifs.is_empty()
                        } else {
                            !decoded.videos.is_empty()
                        };
                        acc.apply(decoded, is_gif);
                        if let Some(ref err) = acc.error {
                            return Err(map_video_error(err));
                        }
                        if acc.has_target_asset(is_gif) {
                            diag.record_asset();
                            break;
                        }
                        if !had_pending_this_poll && !had_error_this_poll && !had_target_this_poll {
                            return Err(GatewayFault::new("VIDEO_GENERATION_NO_VIDEO", 502)
                                .with_generation_committed(true));
                        }
                    }
                }

                // Phase 3: Download the target MP4 or GIF asset strictly.
                let cap_bytes = max_download_bytes.min(MAX_VIDEO_DOWNLOAD_BYTES);
                let (raw_bytes, mime_type, filename, width, height, duration_ms, thumb_url) =
                    if is_gif {
                        let Some(gif) = acc.gif else {
                            if acc.malformed {
                                return Err(GatewayFault::new(
                                    "NATIVE_VIDEO_RESPONSE_INVALID",
                                    502,
                                )
                                .with_generation_committed(committed));
                            }
                            return Err(video_no_output_fault(committed));
                        };
                        let dl_url = validate_generated_image_url_opts(
                            &gif.url,
                            endpoints.allow_insecure_test_downloads,
                            true,
                        )?;
                        let downloaded = download_lh3_image_committed(
                            accounts_mu,
                            profile.as_ref(),
                            candidate,
                            &endpoints.token_endpoint,
                            &dl_url,
                            cap_bytes,
                            VIDEO_DOWNLOAD_CAP,
                            deadline,
                            Some("image/gif"),
                            "video",
                            Some(&mut diag),
                            env,
                        )
                        .await?;
                        let fname = sanitize_video_filename(gif.filename.as_deref(), "gif");
                        (
                            downloaded.bytes,
                            "image/gif",
                            fname,
                            Some(downloaded.width).or(gif.width),
                            Some(downloaded.height).or(gif.height),
                            gif.duration_ms,
                            gif.thumbnail_url,
                        )
                    } else {
                        let Some(vid) = acc.video else {
                            if acc.malformed {
                                return Err(GatewayFault::new(
                                    "NATIVE_VIDEO_RESPONSE_INVALID",
                                    502,
                                )
                                .with_generation_committed(committed));
                            }
                            return Err(video_no_output_fault(committed));
                        };
                        let dl_url = validate_contribution_download_url(
                            &vid.serving_url,
                            endpoints.allow_insecure_test_downloads,
                        )?;
                        let query_fname = dl_url
                            .query_pairs()
                            .find(|(k, _)| k == "filename")
                            .map(|(_, v)| v.into_owned());
                        let bytes = download_contribution_media_committed(
                            accounts_mu,
                            profile.as_ref(),
                            candidate,
                            &endpoints.token_endpoint,
                            &dl_url,
                            "video/mp4",
                            cap_bytes,
                            VIDEO_DOWNLOAD_CAP,
                            deadline,
                            "video",
                            Some(&mut diag),
                            env,
                        )
                        .await?;
                        (
                            bytes,
                            "video/mp4",
                            sanitize_video_filename(query_fname.as_deref(), "mp4"),
                            vid.width,
                            vid.height,
                            vid.duration_ms,
                            vid.thumbnail_url,
                        )
                    };

                // Optional best-effort thumbnail download (MP4 and GIF animated_image).
                let mut thumbnail_b64_json = None;
                let mut thumbnail_mime_type = None;
                let mut thumbnail_width = None;
                let mut thumbnail_height = None;
                if req.include_thumbnail
                    && let Some(ref t_raw) = thumb_url
                    && let Ok(rem) = remaining_budget(deadline)
                    && rem > MIN_SUPPLEMENTAL_BUDGET
                    && let Ok(t_url) = validate_generated_image_url_opts(
                        t_raw,
                        endpoints.allow_insecure_test_downloads,
                        true,
                    )
                {
                    let t_cap = (rem / 2)
                        .min(THUMBNAIL_SUPPLEMENTAL_CAP)
                        .max(MIN_SUPPLEMENTAL_BUDGET);
                    let t_deadline = Instant::now() + t_cap;
                    if let Ok(thumb) = download_lh3_image_committed(
                        accounts_mu,
                        profile.as_ref(),
                        candidate,
                        &endpoints.token_endpoint,
                        &t_url,
                        MAX_VIDEO_THUMBNAIL_BYTES,
                        t_cap,
                        t_deadline,
                        None,
                        "video",
                        None,
                        env,
                    )
                    .await
                    {
                        thumbnail_b64_json =
                            Some(base64::engine::general_purpose::STANDARD.encode(&thumb.bytes));
                        thumbnail_mime_type = Some(thumb.mime_type);
                        thumbnail_width = Some(thumb.width);
                        thumbnail_height = Some(thumb.height);
                    }
                }

                let created = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs());
                let final_attr = acc
                    .attribution
                    .or_else(|| acc.model_display.map(|d| format!("Used {d} model")));
                Ok(GeneratedVideo {
                    account_id: candidate.id.clone(),
                    created,
                    b64_json: base64::engine::general_purpose::STANDARD.encode(&raw_bytes),
                    format: req.format.clone(),
                    aspect_ratio: req.aspect_ratio.clone(),
                    mime_type,
                    filename,
                    bytes_len: raw_bytes.len(),
                    width,
                    height,
                    duration_ms,
                    thumbnail_b64_json,
                    thumbnail_mime_type,
                    thumbnail_width,
                    thumbnail_height,
                    model: req.model.clone(),
                    attribution: final_attr,
                    conversation_cleaned_up: None,
                })
            }
            .await;

            // Always run best-effort DeleteConversation cleanup whenever a valid unambiguous conversationId was observed.
            let cleaned_up = cleanup_guard.finish_now().await;

            match attempt_res {
                Ok(mut vid) => {
                    vid.conversation_cleaned_up = cleaned_up;
                    record_account_turn_success(
                        store_mu,
                        accounts_mu,
                        &candidate.id,
                        &candidate.refresh_token,
                    );
                    return Ok(vid);
                }
                Err(e) => {
                    if !e.is_generation_committed() {
                        record_account_turn_failure(store_mu, accounts_mu, &candidate.id, &e);
                    }
                    let retryable = should_failover_fault(&pool.policy, &e);
                    prev_failed = Some((candidate.id.clone(), e.code.clone()));
                    last_err = e;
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
            && selected.iter().any(|c| !tried_failed.contains(&c.id))
            && let Ok(rem) = remaining_budget(deadline)
        {
            let _ = tokio::time::timeout(rem, slot_rx.changed()).await;
            continue;
        }
        break;
    }

    if !any_attempted && saw_busy_ever {
        return Err(GatewayFault::new("ACCOUNT_BUSY", 409));
    }

    Err(last_err)
}
