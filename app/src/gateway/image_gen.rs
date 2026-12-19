//! Native Gemini Nano Banana image generation & reference-image editing:
//! - Streaming `consume_native_media_turn()` with 2s `complete_grace` & 15s `asset_idle` recovery
//! - Shared `resolve_native_image_attachments()` I2I reference upload with per-account LRU `blobCache`,
//!   intra-batch deduplication, bounded `NATIVE_IMAGE_UPLOAD_RESET` retry, and pre-frame stale-blob eviction
//! - Strict `https://lh3.googleusercontent.com/gg-dl/*` download verification, structural image
//!   validation (`width`, `height`), and irreversible `generation_committed` retry boundaries.

use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use bytes::Bytes;
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::contribution_download::{
    download_lh3_image_committed, validate_generated_image_url_opts,
};
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::failover_select::FailedAttemptRetention;
use crate::gateway::media_turn::{
    DEFAULT_MEDIA_POST_ASSET_IDLE, DEFAULT_MEDIA_POST_COMPLETE_GRACE, MediaDiagnostics,
    MediaExitReason, MediaFrameState, MediaPhase, consume_native_media_turn,
    format_media_timeout_message, strip_placeholder_urls,
};
use crate::gateway::media_upload::{
    ExtractedMediaItem, MediaSource, ResolvedAttachments, ScottyCacheKey, is_stale_blob_rejection,
};
use crate::gateway::pool::{AccountPool, CandidateSelectionOpts, TierOrder};
use crate::gateway::provider::{
    CandidateAccount, UpstreamEndpoints, UpstreamLogCtx, extract_grpc_message,
    extract_grpc_status_strict, map_grpc_status_with_message, open_h2_with_token_retry,
    record_account_turn_failure, record_account_turn_success, remaining_budget,
    should_failover_fault, upload_turn_media_for_candidate_detailed,
};
use crate::gateway::provider_pool::eligible_candidates_with_opts;
use crate::gateway::state::StateStore;
use crate::gateway::telemetry::TelemetryStore;
use crate::openai::contract::{ImageQuality, NormalizedImageGenRequest};
use crate::wire::oauth::OAuthProfile;
use crate::wire::robin::{NATIVE_RPC_PATH, attachment_extension_for_mime};
use crate::wire::robin_media::{
    ImageGenWireOptions, build_image_generation_wire, decode_generated_images_detailed,
};
use crate::wire::terms::sanitize_upstream_message;

pub const MAX_GENERATED_IMAGE_BYTES: usize = 20 * 1024 * 1024;
const MAX_WRAPPED_PROMPT_BYTES: usize = 4 * 1024 * 1024;
const IMAGE_DOWNLOAD_CAP: Duration = Duration::from_secs(30);
const IMAGE_UPLOAD_CAP: Duration = Duration::from_secs(60);

const IMAGE_PLACEHOLDER_PREFIXES: [&str; 4] = [
    "http://googleusercontent.com/image_generation_content/",
    "https://googleusercontent.com/image_generation_content/",
    "http://googleusercontent.com/generated_image_content/",
    "https://googleusercontent.com/generated_image_content/",
];

#[derive(Debug, Clone)]
pub struct GeneratedImage {
    pub account_id: String,
    pub created: u64,
    pub b64_json: String,
    pub mime_type: &'static str,
    pub width: u32,
    pub height: u32,
    pub bytes_len: usize,
    pub model: String,
    pub quality: ImageQuality,
    pub routing_label: &'static str,
    pub attribution: Option<String>,
}

/// Validates an upstream generated image URL strictly (`https://lh3.googleusercontent.com/gg-dl/<id>[=<opt>]`).
pub fn validate_generated_image_url(
    raw_url: &str,
    allow_test_loopback: bool,
) -> Result<Url, GatewayFault> {
    validate_generated_image_url_opts(raw_url, allow_test_loopback, false)
}

fn image_model_spec(model: &str) -> (&'static str, Option<u8>, Option<u8>, bool) {
    match model {
        "gemini-neon" | "nano-banana-pro" => ("gemini-neon", Some(3), Some(2), false),
        "gemini-auto" => ("gemini-auto", None, None, true),
        _ => ("gemini-helium", Some(1), Some(0), false),
    }
}

/// Native chat model an image request runs on; per-key model allowlists apply to it.
pub(crate) fn image_native_model(model: &str) -> &'static str {
    image_model_spec(model).0
}

fn strip_image_placeholders(text: &str) -> String {
    strip_placeholder_urls(text, &IMAGE_PLACEHOLDER_PREFIXES)
}

#[expect(
    clippy::too_many_arguments,
    reason = "evicts stale cached blobs and re-uploads turn media with full attempt context"
)]
async fn retry_stale_blob_upload(
    accounts_mu: &Mutex<AccountManager>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    endpoints: &UpstreamEndpoints,
    ref_media_items: &[ExtractedMediaItem],
    used_cached_keys: &[ScottyCacheKey],
    deadline: Instant,
    diag: &mut MediaDiagnostics,
    env: &EnvSnapshot,
) -> Result<ResolvedAttachments, GatewayFault> {
    if let Ok(accts) = accounts_mu.lock() {
        accts.blob_cache().evict_keys(used_cached_keys);
    }
    diag.start_upload();
    let up_budget = remaining_budget(deadline)
        .map_err(|_| {
            GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                .with_public_message(format_media_timeout_message("image", diag))
                .with_media_diagnostics(diag.snapshot())
        })?
        .min(IMAGE_UPLOAD_CAP);
    upload_turn_media_for_candidate_detailed(
        accounts_mu,
        profile,
        candidate,
        &endpoints.token_endpoint,
        endpoints.allow_insecure_test_downloads,
        ref_media_items,
        true,
        up_budget,
        env,
    )
    .await
    .map_err(|e| {
        if e.code == "NATIVE_TURN_TIMEOUT" {
            GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                .with_public_message(format_media_timeout_message("image", diag))
                .with_media_diagnostics(diag.snapshot())
        } else {
            e
        }
    })
}

/// Executes `/v1/images/generations` and MCP `gemini_generate_image` via streaming HTTP/2
/// `ProcessQuery`, with `complete_grace`/`asset_idle` stall recovery, shared I2I upload cache,
/// and strict `generation_committed` retry boundaries.
#[expect(
    clippy::too_many_arguments,
    reason = "media pipeline threads the HTTP request id into structured upstream logs"
)]
pub async fn execute_image_generation(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    telemetry_mu: Option<&Mutex<TelemetryStore>>,
    pool: &AccountPool,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    req: &NormalizedImageGenRequest,
    request_id: &str,
) -> Result<GeneratedImage, GatewayFault> {
    let (routing_model, mode_category, thinking_level, smart_model_selection) =
        image_model_spec(&req.model);
    let (require_high_res, prefer_tier_order) = match req.quality {
        ImageQuality::High => (true, TierOrder::HighFirst),
        ImageQuality::Standard => (false, TierOrder::StandardFirst),
        ImageQuality::Auto => (false, TierOrder::HighFirst),
    };
    let (candidates, profile, timeout_ms) = {
        let store = store_mu.lock()?;
        let model_filter = if routing_model == "gemini-auto" {
            None
        } else {
            Some(routing_model)
        };
        let list = eligible_candidates_with_opts(
            &store,
            pool,
            model_filter,
            None,
            CandidateSelectionOpts {
                require_confirmed_high_res: require_high_res,
                prefer_tier_order: Some(prefer_tier_order),
                ..Default::default()
            },
        );
        let prof = AccountManager::profile_from_store(&store).ok();
        let settings = store.settings();
        (list, prof, settings.timeout_ms)
    };
    if candidates.is_empty() {
        return Err(GatewayFault::new("NO_AVAILABLE_ACCOUNTS", 503));
    }

    let lead = if req.images.is_empty() {
        "Generate an image matching this description:"
    } else {
        "Generate a new edited image based on the attached reference image(s) and this instruction:"
    };
    let mut prompt_text = format!("{lead}\n\n{}", req.prompt);
    if let Some(ref ratio) = req.aspect_ratio {
        prompt_text.extend(["\n\nAspect ratio: ", ratio.as_str(), "."]);
    }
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

    let max_accounts = if pool.policy.allow_failover
        || pool.policy.allow_quota_failover
        || pool.policy.allow_automatic_recovery
    {
        candidates.len()
    } else {
        1
    };
    let deadline = Instant::now() + Duration::from_millis(timeout_ms.max(1000));
    let mut retained = FailedAttemptRetention::new();
    let mut prev_failed: Option<(String, String)> = None;

    let selected: Vec<&CandidateAccount> = candidates.iter().take(max_accounts).collect();
    let mut tried_failed: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut saw_busy_ever = false;
    let mut any_attempted = false;

    loop {
        let mut slot_rx = pool.subscribe_slot_release();
        let mut saw_busy = false;
        let mut stop_all = false;

        for candidate in &selected {
            if tried_failed.contains(&candidate.id) {
                continue;
            }
            if remaining_budget(deadline).is_err() {
                let mut d = MediaDiagnostics::new();
                d.set_phase(MediaPhase::Init);
                return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                    .with_public_message(format_media_timeout_message("image", &d))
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
                    .record_failover(&from_id, &candidate.id, &reason, "image_gen");
            }

            let attempt_res: Result<GeneratedImage, GatewayFault> = async {
                let mut diag = MediaDiagnostics::new();
                let mut uploaded_resolved = if ref_media_items.is_empty() {
                    ResolvedAttachments::default()
                } else {
                    diag.start_upload();
                    let up_budget = remaining_budget(deadline)
                        .map_err(|_| {
                            GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                .with_public_message(format_media_timeout_message("image", &diag))
                                .with_media_diagnostics(diag.snapshot())
                        })?
                        .min(IMAGE_UPLOAD_CAP);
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
                                .with_public_message(format_media_timeout_message("image", &diag))
                                .with_media_diagnostics(diag.snapshot())
                        } else {
                            e
                        }
                    })?;
                    diag.finish_upload();
                    res
                };

                let mut stale_blob_retried = false;
                let mut image_url: Option<String>;
                let mut malformed: bool;
                let mut downgrade_reason: Option<u64>;
                let mut latest_text: String;
                let mut attribution: Option<String>;
                let mut model_display: Option<String>;
                let committed: bool;

                loop {
                    let wire_bytes = build_image_generation_wire(&ImageGenWireOptions {
                        prompt: prompt_text.clone(),
                        images: uploaded_resolved.attachments.clone(),
                        mode_category,
                        thinking_level,
                        smart_model_selection,
                        client_instance_id: None,
                    })
                    .map_err(|_| GatewayFault::new("PROMPT_TOO_LARGE", 413))?;

                    diag.set_phase(MediaPhase::Open);
                    let open_budget = remaining_budget(deadline).map_err(|_| {
                        GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                            .with_public_message(format_media_timeout_message("image", &diag))
                            .with_media_diagnostics(diag.snapshot())
                    })?;
                    let stream_res = open_h2_with_token_retry(
                        accounts_mu,
                        profile.as_ref(),
                        candidate,
                        &endpoints.token_endpoint,
                        &rpc_url,
                        &wire_bytes,
                        open_budget,
                        request_id,
                        routing_model,
                        env,
                    )
                    .await;

                    let stream = match stream_res {
                        Ok(s) => s,
                        Err(e)
                            if !stale_blob_retried
                                && !uploaded_resolved.used_cached_keys.is_empty()
                                && is_stale_blob_rejection(&e.code) =>
                        {
                            stale_blob_retried = true;
                            uploaded_resolved = retry_stale_blob_upload(
                                accounts_mu,
                                profile.as_ref(),
                                candidate,
                                endpoints,
                                &ref_media_items,
                                &uploaded_resolved.used_cached_keys,
                                deadline,
                                &mut diag,
                                env,
                            )
                            .await?;
                            diag.finish_upload();
                            continue;
                        }
                        Err(e) => {
                            if e.code == "NATIVE_TURN_TIMEOUT" {
                                return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                                    .with_public_message(format_media_timeout_message(
                                        "image", &diag,
                                    ))
                                    .with_media_diagnostics(diag.snapshot()));
                            }
                            return Err(e);
                        }
                    };

                    let resp_headers = stream.headers.clone();
                    image_url = None;
                    malformed = false;
                    downgrade_reason = None;
                    latest_text = String::new();
                    attribution = None;
                    model_display = None;
                    let frames_before = diag.frame_count;

                    let consumed = match consume_native_media_turn(
                        stream,
                        deadline,
                        "image",
                        Some(DEFAULT_MEDIA_POST_COMPLETE_GRACE),
                        Some(DEFAULT_MEDIA_POST_ASSET_IDLE),
                        &mut diag,
                        |frame| {
                            let decoded = match decode_generated_images_detailed(frame) {
                                Ok(Some(d)) => d,
                                Ok(None) => return Ok(MediaFrameState::default()),
                                Err(_) => {
                                    malformed = true;
                                    return Ok(MediaFrameState::default());
                                }
                            };
                            if decoded.malformed {
                                malformed = true;
                            }
                            if decoded.downgrade_reason.is_some() {
                                downgrade_reason = decoded.downgrade_reason;
                            }
                            if decoded.attribution.is_some() {
                                attribution = decoded.attribution;
                            }
                            if decoded.model_display_name.is_some() {
                                model_display = decoded.model_display_name;
                            }
                            let saw_text = decoded.text.is_some();
                            if let Some(text) = decoded.text {
                                latest_text = text;
                            }
                            if let Some(first_url) = decoded
                                .images
                                .into_iter()
                                .find_map(|img| img.url.or(img.alt_download_url))
                            {
                                image_url = Some(first_url);
                            }
                            let cleaned = strip_image_placeholders(&latest_text);
                            let has_terminal_text = saw_text.then_some(!cleaned.is_empty());
                            Ok(MediaFrameState {
                                has_evidence: decoded.has_generated_image_evidence,
                                has_asset: image_url.is_some(),
                                asset_signature: image_url.clone(),
                                has_terminal_text,
                                model_completed: decoded.completed,
                            })
                        },
                    )
                    .await
                    {
                        Ok(c) => c,
                        Err(e)
                            if !e.is_generation_committed()
                                && diag.frame_count == frames_before
                                && !stale_blob_retried
                                && !uploaded_resolved.used_cached_keys.is_empty()
                                && is_stale_blob_rejection(&e.code) =>
                        {
                            stale_blob_retried = true;
                            uploaded_resolved = retry_stale_blob_upload(
                                accounts_mu,
                                profile.as_ref(),
                                candidate,
                                endpoints,
                                &ref_media_items,
                                &uploaded_resolved.used_cached_keys,
                                deadline,
                                &mut diag,
                                env,
                            )
                            .await?;
                            diag.finish_upload();
                            continue;
                        }
                        Err(e) => return Err(e),
                    };

                    let turn_committed = consumed.committed;
                    if consumed.exit_reason == MediaExitReason::WireEnd {
                        let grpc_code =
                            extract_grpc_status_strict(&resp_headers, consumed.trailers.as_ref())
                                .map_err(|e| e.with_generation_committed(turn_committed))?;
                        let Some(grpc_code) = grpc_code else {
                            return Err(GatewayFault::new("NATIVE_INVALID_STATUS", 502)
                                .with_generation_committed(turn_committed));
                        };
                        if grpc_code != 0 {
                            let msg =
                                extract_grpc_message(&resp_headers, consumed.trailers.as_ref());
                            let mapped = map_grpc_status_with_message(
                                grpc_code,
                                msg.as_deref(),
                                UpstreamLogCtx {
                                    request_id,
                                    account_id: &candidate.id,
                                    model: routing_model,
                                },
                            );
                            // Pre-frame gRPC trailer stale-blob rejection -> evict cache and retry upload once.
                            if !turn_committed
                                && diag.frame_count == frames_before
                                && !stale_blob_retried
                                && !uploaded_resolved.used_cached_keys.is_empty()
                                && is_stale_blob_rejection(&mapped.code)
                            {
                                stale_blob_retried = true;
                                uploaded_resolved = retry_stale_blob_upload(
                                    accounts_mu,
                                    profile.as_ref(),
                                    candidate,
                                    endpoints,
                                    &ref_media_items,
                                    &uploaded_resolved.used_cached_keys,
                                    deadline,
                                    &mut diag,
                                    env,
                                )
                                .await?;
                                diag.finish_upload();
                                continue;
                            }
                            return Err(if turn_committed {
                                mapped.with_generation_committed(true)
                            } else {
                                mapped
                            });
                        }
                    }
                    committed = turn_committed;
                    break;
                }
                if !committed {
                    match downgrade_reason {
                        Some(8) => return Err(GatewayFault::new("NATIVE_QUOTA_INSUFFICIENT", 429)),
                        Some(2 | 3 | 6) => {
                            return Err(GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429));
                        }
                        _ => {}
                    }
                }
                let Some(dl_url_str) = image_url else {
                    if malformed {
                        return Err(GatewayFault::new("NATIVE_IMAGE_RESPONSE_INVALID", 502)
                            .with_generation_committed(committed));
                    }
                    let cleaned = strip_image_placeholders(&latest_text);
                    if let Some(refusal) = sanitize_upstream_message(Some(&cleaned)) {
                        return Err(GatewayFault::new("IMAGE_GENERATION_NO_IMAGE", 422)
                            .with_public_message(refusal)
                            .with_generation_committed(committed));
                    }
                    return Err(GatewayFault::new("IMAGE_GENERATION_NO_IMAGE", 502)
                        .with_generation_committed(committed));
                };

                let dl_url = validate_generated_image_url(
                    &dl_url_str,
                    endpoints.allow_insecure_test_downloads,
                )?;
                let downloaded = download_lh3_image_committed(
                    accounts_mu,
                    profile.as_ref(),
                    candidate,
                    &endpoints.token_endpoint,
                    &dl_url,
                    MAX_GENERATED_IMAGE_BYTES,
                    IMAGE_DOWNLOAD_CAP,
                    deadline,
                    None,
                    "image",
                    Some(&mut diag),
                    env,
                )
                .await?;

                let b64 = base64::engine::general_purpose::STANDARD.encode(&downloaded.bytes);
                let created = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs());
                let final_attr =
                    attribution.or_else(|| model_display.map(|d| format!("Used {d} model")));
                Ok(GeneratedImage {
                    account_id: candidate.id.clone(),
                    created,
                    b64_json: b64,
                    mime_type: downloaded.mime_type,
                    width: downloaded.width,
                    height: downloaded.height,
                    bytes_len: downloaded.bytes.len(),
                    model: req.model.clone(),
                    quality: req.quality,
                    routing_label: req.quality.routing_label(),
                    attribution: final_attr,
                })
            }
            .await;

            match attempt_res {
                Ok(img) => {
                    record_account_turn_success(
                        store_mu,
                        accounts_mu,
                        &candidate.id,
                        &candidate.refresh_token,
                    );
                    return Ok(img);
                }
                Err(e) => {
                    if !e.is_generation_committed() {
                        record_account_turn_failure(store_mu, accounts_mu, &candidate.id, &e);
                    }
                    let retryable = should_failover_fault(&pool.policy, &e);
                    prev_failed = Some((candidate.id.clone(), e.code.clone()));
                    let opened = e.is_generation_committed() || e.is_upstream_response();
                    retained.record(e, None, opened);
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

    Err(retained.into_fault())
}
