//! Native Lyria 3.5 music generation (`POST /v1/music/generations`, MCP `gemini_generate_music`,
//! CLI `gemini-gateway music`).

use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use serde_json::Value;
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::contribution_download::{
    download_contribution_media_committed, download_lh3_image_committed,
    validate_contribution_download_url, validate_generated_image_url_opts,
};
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::media_turn::{
    DEFAULT_MEDIA_POST_ASSET_IDLE, DEFAULT_MEDIA_POST_COMPLETE_GRACE, MediaDiagnostics,
    MediaExitReason, MediaFrameState, MediaPhase, consume_native_media_turn,
    format_media_timeout_message, strip_placeholder_urls,
};
use crate::gateway::pool::AccountPool;
use crate::gateway::provider::{
    UpstreamEndpoints, UpstreamLogCtx, extract_grpc_message, extract_grpc_status_strict,
    map_grpc_status_with_message, open_h2_with_token_retry, record_account_turn_failure,
    record_account_turn_success, remaining_budget, should_failover_fault,
};
use crate::gateway::state::StateStore;
use crate::gateway::telemetry::TelemetryStore;
use crate::wire::robin::NATIVE_RPC_PATH;
use crate::wire::robin_media::{
    DecodedMusicTrack, MusicGenWireOptions, build_music_generation_wire,
    decode_generated_music_detailed,
};
use crate::wire::terms::sanitize_upstream_message;

pub const MAX_MUSIC_PROMPT_BYTES: usize = 32 * 1024;
pub const MAX_MUSIC_MP3_BYTES: usize = 30 * 1024 * 1024;
pub const MAX_MUSIC_MP4_BYTES: usize = 50 * 1024 * 1024;
pub const MAX_MUSIC_COVER_BYTES: usize = 20 * 1024 * 1024;
const MUSIC_DOWNLOAD_CAP: Duration = Duration::from_secs(60);
const COVER_SUPPLEMENTAL_CAP: Duration = Duration::from_secs(15);
const MIN_SUPPLEMENTAL_BUDGET: Duration = Duration::from_millis(500);

const MUSIC_PLACEHOLDER_PREFIXES: [&str; 4] = [
    "http://googleusercontent.com/generated_music_content/",
    "https://googleusercontent.com/generated_music_content/",
    "http://googleusercontent.com/music_generation_content/",
    "https://googleusercontent.com/music_generation_content/",
];

fn strip_music_placeholders(text: &str) -> String {
    strip_placeholder_urls(text, &MUSIC_PLACEHOLDER_PREFIXES)
}

#[derive(Debug, Clone)]
pub struct NormalizedMusicGenRequest {
    pub prompt: String,
    pub model: String,
    pub format: String,
    pub include_cover: bool,
}

#[derive(Debug, Clone)]
pub struct GeneratedMusic {
    pub account_id: String,
    pub created: u64,
    pub b64_json: String,
    pub format: String,
    pub mime_type: &'static str,
    pub filename: String,
    pub bytes_len: usize,
    pub duration_ms: Option<u64>,
    pub cover_b64_json: Option<String>,
    pub cover_mime_type: Option<&'static str>,
    pub cover_width: Option<u32>,
    pub cover_height: Option<u32>,
    pub model: String,
    pub attribution: Option<String>,
}

/// Validates `/v1/music/generations` request payloads.
pub fn normalize_music_generation_request(
    body: &Value,
    max_prompt_bytes: usize,
) -> Result<NormalizedMusicGenRequest, GatewayFault> {
    let Some(obj) = body.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_REQUEST_BODY")
            .with_public_message("Request body must be a JSON object."));
    };
    for key in obj.keys() {
        if !matches!(
            key.as_str(),
            "prompt" | "model" | "format" | "include_cover"
        ) {
            return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER").with_param(key));
        }
    }
    let effective_limit = if max_prompt_bytes > 0 {
        max_prompt_bytes.min(MAX_MUSIC_PROMPT_BYTES)
    } else {
        MAX_MUSIC_PROMPT_BYTES
    };
    let prompt = obj
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            GatewayFault::bad_request("INVALID_PROMPT")
                .with_public_message("`prompt` must be a non-empty string.")
        })?;
    if prompt.len() > effective_limit {
        return Err(GatewayFault::new("PROMPT_TOO_LARGE", 413));
    }
    let raw_model = match obj.get("model") {
        None | Some(Value::Null) => "lyria",
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim(),
        _ => return Err(GatewayFault::bad_request("UNSUPPORTED_MODEL")),
    };
    let model_lc = raw_model.to_ascii_lowercase();
    if !matches!(model_lc.as_str(), "lyria" | "lyria-3.5" | "gemini-auto") {
        return Err(GatewayFault::bad_request("UNSUPPORTED_MODEL").with_public_message(format!(
            "Unsupported music generation model \"{raw_model}\". Supported: lyria, lyria-3.5, gemini-auto"
        )));
    }
    let format = match obj.get("format") {
        None | Some(Value::Null) => "mp3".to_string(),
        Some(Value::String(s)) => {
            let trimmed = s.trim().to_ascii_lowercase();
            if trimmed.is_empty() {
                "mp3".to_string()
            } else if matches!(trimmed.as_str(), "mp3" | "mp4") {
                trimmed
            } else {
                return Err(GatewayFault::bad_request("UNSUPPORTED_MUSIC_FORMAT")
                    .with_public_message("`format` must be \"mp3\" or \"mp4\"."));
            }
        }
        _ => return Err(GatewayFault::bad_request("UNSUPPORTED_MUSIC_FORMAT")),
    };
    let include_cover = match obj.get("include_cover") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        _ => return Err(GatewayFault::bad_request("INVALID_INCLUDE_COVER")),
    };
    Ok(NormalizedMusicGenRequest {
        prompt: prompt.to_string(),
        model: model_lc,
        format,
        include_cover,
    })
}

fn sanitize_music_filename(raw: Option<&str>, format: &str) -> String {
    let default = format!("gemini-music.{format}");
    let Some(base) = raw
        .map(str::trim)
        .and_then(|s| s.rsplit(['/', '\\']).next())
        .filter(|s| !s.is_empty() && s.len() <= 80)
    else {
        return default;
    };
    let valid = base
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphanumeric)
        && !base.contains("..")
        && base
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !valid {
        return default;
    }
    let suffix = format!(".{format}");
    if base.to_ascii_lowercase().ends_with(&suffix) {
        return base.to_string();
    }
    let stem = base
        .rsplit_once('.')
        .filter(|(_, ext)| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "mp3" | "mp4" | "wav" | "m4a"
            )
        })
        .map_or(base, |(s, _)| s);
    let candidate = format!("{stem}{suffix}");
    if !stem.is_empty() && candidate.len() <= 80 {
        candidate
    } else {
        default
    }
}

fn music_model_spec(model: &str) -> (Option<&'static str>, Option<u8>, Option<u8>, bool) {
    if model == "gemini-auto" {
        (None, None, None, true)
    } else {
        (Some("gemini-helium"), Some(1), Some(0), false)
    }
}

/// Native chat model a music request runs on; per-key model allowlists apply to it.
pub(crate) fn music_native_model(model: &str) -> &'static str {
    music_model_spec(model).0.unwrap_or("gemini-auto")
}

/// Executes Lyria 3.5 music generation via streaming `ProcessQuery`, verifying requested
/// `mp3`/`mp4` readiness, enforcing strict `contribution.usercontent.google.com/download`
/// allowlists + container checks, and optionally fetching best-effort cover art.
#[expect(
    clippy::too_many_arguments,
    reason = "media pipeline threads the HTTP request id into structured upstream logs"
)]
pub async fn execute_music_generation(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    telemetry_mu: Option<&Mutex<TelemetryStore>>,
    pool: &AccountPool,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    req: &NormalizedMusicGenRequest,
    request_id: &str,
) -> Result<GeneratedMusic, GatewayFault> {
    execute_music_generation_with_limit(
        store_mu,
        accounts_mu,
        telemetry_mu,
        pool,
        endpoints,
        env,
        req,
        None,
        request_id,
    )
    .await
}

/// Executes Lyria 3.5 music generation with an explicit download byte cap (used by HTTP `/mcp`
/// to enforce the 5 MiB inline ceiling before downloading into memory).
#[expect(clippy::too_many_arguments, reason = "Lyria generation pipeline")]
pub async fn execute_music_generation_with_limit(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    telemetry_mu: Option<&Mutex<TelemetryStore>>,
    pool: &AccountPool,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    req: &NormalizedMusicGenRequest,
    max_download_bytes: Option<usize>,
    request_id: &str,
) -> Result<GeneratedMusic, GatewayFault> {
    let (routing_model, mode_category, thinking_level, smart_model_selection) =
        music_model_spec(&req.model);
    let log_model = routing_model.unwrap_or("gemini-auto");
    let (candidates, profile, timeout_ms) = {
        let store = store_mu.lock()?;
        let list = crate::gateway::provider_pool::eligible_candidates_with_opts(
            &store,
            pool,
            routing_model,
            None,
            crate::gateway::pool::CandidateSelectionOpts {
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
    let wire_bytes = build_music_generation_wire(&MusicGenWireOptions {
        prompt: req.prompt.clone(),
        mode_category,
        thinking_level,
        smart_model_selection,
        client_instance_id: None,
    })
    .map_err(|_| GatewayFault::new("PROMPT_TOO_LARGE", 413))?;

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

        for candidate in &selected {
            if tried_failed.contains(&candidate.id) {
                continue;
            }
            if remaining_budget(deadline).is_err() {
                let d = MediaDiagnostics::new();
                return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                    .with_public_message(format_media_timeout_message("music", &d))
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
                    .record_failover(&from_id, &candidate.id, &reason, "music_gen");
            }

            let attempt_res: Result<GeneratedMusic, GatewayFault> = async {
                let mut diag = MediaDiagnostics::new();
                diag.set_phase(MediaPhase::Open);
                let open_budget = remaining_budget(deadline).map_err(|_| {
                    GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                        .with_public_message(format_media_timeout_message("music", &diag))
                        .with_media_diagnostics(diag.snapshot())
                })?;
                let stream = open_h2_with_token_retry(
                    accounts_mu,
                    profile.as_ref(),
                    candidate,
                    &endpoints.token_endpoint,
                    &rpc_url,
                    &wire_bytes,
                    open_budget,
                    request_id,
                    log_model,
                    env,
                )
                .await
                .map_err(|e| {
                    if e.code == "NATIVE_TURN_TIMEOUT" {
                        GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)
                            .with_public_message(format_media_timeout_message("music", &diag))
                            .with_media_diagnostics(diag.snapshot())
                    } else {
                        e
                    }
                })?;

                let resp_headers = stream.headers.clone();
                let mut latest_track: Option<DecodedMusicTrack> = None;
                let mut malformed = false;
                let mut downgrade_reason: Option<u64> = None;
                let mut latest_text = String::new();
                let mut attribution: Option<String> = None;
                let mut model_display: Option<String> = None;
                let want_mp4 = req.format == "mp4";

                let consumed = consume_native_media_turn(
                    stream,
                    deadline,
                    "music",
                    Some(DEFAULT_MEDIA_POST_COMPLETE_GRACE),
                    Some(DEFAULT_MEDIA_POST_ASSET_IDLE),
                    &mut diag,
                    |frame| {
                        let decoded = match decode_generated_music_detailed(frame) {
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
                        if let Some(track) = decoded.tracks.into_iter().last() {
                            latest_track = Some(track);
                        }
                        let req_url = latest_track.as_ref().and_then(|t| {
                            if want_mp4 {
                                t.video_url.as_ref()
                            } else {
                                t.audio_url.as_ref()
                            }
                        });
                        let asset_sig = req_url.map(|u| {
                            let cov = latest_track
                                .as_ref()
                                .and_then(|t| t.cover_url.as_deref())
                                .unwrap_or("");
                            format!("{u}|{cov}")
                        });
                        let cleaned = strip_music_placeholders(&latest_text);
                        let has_terminal_text = saw_text.then_some(!cleaned.is_empty());
                        Ok(MediaFrameState {
                            has_evidence: decoded.has_generated_track_evidence,
                            has_asset: req_url.is_some(),
                            asset_signature: asset_sig,
                            has_terminal_text,
                            model_completed: decoded.completed,
                        })
                    },
                )
                .await?;

                let committed = consumed.committed;
                if consumed.exit_reason == MediaExitReason::WireEnd {
                    let grpc_code =
                        extract_grpc_status_strict(&resp_headers, consumed.trailers.as_ref())
                            .map_err(|e| e.with_generation_committed(committed))?;
                    let Some(grpc_code) = grpc_code else {
                        return Err(GatewayFault::new("NATIVE_INVALID_STATUS", 502)
                            .with_generation_committed(committed));
                    };
                    if grpc_code != 0 {
                        let msg = extract_grpc_message(&resp_headers, consumed.trailers.as_ref());
                        let mapped = map_grpc_status_with_message(
                            grpc_code,
                            msg.as_deref(),
                            UpstreamLogCtx {
                                request_id,
                                account_id: &candidate.id,
                                model: log_model,
                            },
                        );
                        return Err(if committed {
                            mapped.with_generation_committed(true)
                        } else {
                            mapped
                        });
                    }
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
                let Some(track) = latest_track else {
                    if malformed {
                        return Err(GatewayFault::new("NATIVE_MUSIC_RESPONSE_INVALID", 502)
                            .with_generation_committed(committed));
                    }
                    let cleaned = strip_music_placeholders(&latest_text);
                    if let Some(refusal) = sanitize_upstream_message(Some(&cleaned)) {
                        return Err(GatewayFault::new("MUSIC_GENERATION_NO_TRACK", 422)
                            .with_public_message(refusal)
                            .with_generation_committed(committed));
                    }
                    return Err(GatewayFault::new("MUSIC_GENERATION_NO_TRACK", 502)
                        .with_generation_committed(committed));
                };
                let (raw_url, raw_filename, expected_mime, default_cap) = if want_mp4 {
                    (
                        track.video_url.as_deref(),
                        track.video_filename.as_deref(),
                        "video/mp4",
                        MAX_MUSIC_MP4_BYTES,
                    )
                } else {
                    (
                        track.audio_url.as_deref(),
                        track.audio_filename.as_deref(),
                        "audio/mpeg",
                        MAX_MUSIC_MP3_BYTES,
                    )
                };
                let max_bytes = max_download_bytes.map_or(default_cap, |lim| lim.min(default_cap));
                let Some(raw_url) = raw_url else {
                    return Err(GatewayFault::new("MUSIC_FORMAT_UNAVAILABLE", 502)
                        .with_generation_committed(true));
                };
                let dl_url = validate_contribution_download_url(
                    raw_url,
                    endpoints.allow_insecure_test_downloads,
                )?;
                let track_bytes = download_contribution_media_committed(
                    accounts_mu,
                    profile.as_ref(),
                    candidate,
                    &endpoints.token_endpoint,
                    &dl_url,
                    expected_mime,
                    max_bytes,
                    MUSIC_DOWNLOAD_CAP,
                    deadline,
                    "music",
                    Some(&mut diag),
                    env,
                )
                .await?;

                // Optional cover art: strictly bounded supplemental budget; never discards committed track.
                let mut cover_b64_json = None;
                let mut cover_mime_type = None;
                let mut cover_width = None;
                let mut cover_height = None;
                if req.include_cover
                    && let Some(ref cov_raw) = track.cover_url
                    && let Ok(rem) = remaining_budget(deadline)
                    && rem > MIN_SUPPLEMENTAL_BUDGET
                    && let Ok(cov_url) = validate_generated_image_url_opts(
                        cov_raw,
                        endpoints.allow_insecure_test_downloads,
                        false,
                    )
                {
                    let cov_cap = (rem / 2)
                        .min(COVER_SUPPLEMENTAL_CAP)
                        .max(MIN_SUPPLEMENTAL_BUDGET);
                    let cov_deadline = Instant::now() + cov_cap;
                    if let Ok(cov) = download_lh3_image_committed(
                        accounts_mu,
                        profile.as_ref(),
                        candidate,
                        &endpoints.token_endpoint,
                        &cov_url,
                        MAX_MUSIC_COVER_BYTES,
                        cov_cap,
                        cov_deadline,
                        None,
                        "music",
                        None,
                        env,
                    )
                    .await
                    {
                        cover_b64_json =
                            Some(base64::engine::general_purpose::STANDARD.encode(&cov.bytes));
                        cover_mime_type = Some(cov.mime_type);
                        cover_width = Some(cov.width);
                        cover_height = Some(cov.height);
                    }
                }

                let created = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs());
                let final_attr =
                    attribution.or_else(|| model_display.map(|d| format!("Used {d} model")));
                Ok(GeneratedMusic {
                    account_id: candidate.id.clone(),
                    created,
                    b64_json: base64::engine::general_purpose::STANDARD.encode(&track_bytes),
                    format: req.format.clone(),
                    mime_type: expected_mime,
                    filename: sanitize_music_filename(raw_filename, &req.format),
                    bytes_len: track_bytes.len(),
                    duration_ms: track.duration_ms,
                    cover_b64_json,
                    cover_mime_type,
                    cover_width,
                    cover_height,
                    model: req.model.clone(),
                    attribution: final_attr,
                })
            }
            .await;

            match attempt_res {
                Ok(music) => {
                    record_account_turn_success(
                        store_mu,
                        accounts_mu,
                        &candidate.id,
                        &candidate.refresh_token,
                    );
                    return Ok(music);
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
