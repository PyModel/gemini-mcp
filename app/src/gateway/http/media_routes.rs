//! HTTP route handlers for native media generation endpoints:
//! - `POST /v1/images/generations` (Nano Banana image gen & I2I editing)
//! - `POST /v1/music/generations` (Lyria 3.5 MP3/MP4 + optional cover art)
//! - `POST /v1/videos/generations` (Veo MP4 video & animated GIF + I2V/R2V)

use std::sync::atomic::Ordering;
use std::time::Instant;

use axum::body::Body;
use axum::http::HeaderMap;
use axum::response::Response;
use serde_json::{Map, Value, json};

use crate::gateway::api_auth::ApiGrant;
use crate::gateway::error::GatewayFault;
use crate::gateway::http::GatewayApp;
use crate::gateway::http::helpers::{fault_response_headers, json_response, json_response_owned};
use crate::gateway::image_gen::image_native_model;
use crate::gateway::music_gen::{
    execute_music_generation, music_native_model, normalize_music_generation_request,
};
use crate::gateway::provider::execute_image_generation;
use crate::gateway::telemetry::{RequestSample, now_iso};
use crate::gateway::video_gen::{
    MAX_HTTP_JSON_VIDEO_BYTES, VIDEO_NATIVE_MODEL, execute_video_generation,
    normalize_video_generation_request,
};
use crate::openai::contract::normalize_image_generation_request_with_limits;

fn media_error_response(req_id: &str, err: &GatewayFault) -> Response {
    let mut hdrs = fault_response_headers(err, None, None);
    hdrs.push(("X-Request-ID", req_id.to_string()));
    json_response_owned(err.http_status(), &err.to_error_payload(), &hdrs)
}

impl GatewayApp {
    pub(super) async fn handle_image_generations(
        &self,
        headers: &HeaderMap,
        body: &mut Option<Body>,
        grant: &ApiGrant,
    ) -> Result<Response, GatewayFault> {
        let settings = self.store.lock()?.settings();
        let limit = usize::try_from(settings.max_body_bytes).unwrap_or(usize::MAX);
        let (parsed, raw_len) = self
            .read_json_body_with_len(headers, body, limit, false)
            .await?;
        let (parsed, echo) = self.map_media_body(parsed)?;
        let max_prompt = usize::try_from(settings.max_prompt_bytes).unwrap_or(0);
        let max_images = usize::try_from(settings.max_request_images).unwrap_or(24);
        let req = normalize_image_generation_request_with_limits(&parsed, max_prompt, max_images)?;
        let native_model = image_native_model(&req.model);
        grant.check_model(native_model)?;
        let pool = grant.pool(&self.pool);
        let _slot = self
            .acquire_concurrency_slot_with_settings(
                grant.owner(),
                raw_len,
                crate::gateway::admission::DispatchTarget {
                    model: Some(native_model.to_string()),
                    bound_accounts: grant.bound_account_ids().cloned(),
                    forced_account: None,
                    session_limit: None,
                },
                crate::gateway::session_affinity::resolve_concurrency_group(headers, &parsed),
                &settings,
            )
            .await?;
        let started = Instant::now();
        let req_id = format!("req_{}", crate::gateway::state::random_hex(10));
        let mut abort_guard = self.unary_abort_guard(
            "/v1/images/generations",
            &req.model,
            started,
            grant.usage_credit().key_id(),
        );
        let img = match execute_image_generation(
            &self.store,
            &self.accounts,
            Some(&self.telemetry),
            &pool,
            &self.endpoints,
            &self.env,
            &req,
            &req_id,
        )
        .await
        {
            Ok(img) => {
                abort_guard.recorded = true;
                img
            }
            Err(err) => {
                abort_guard.recorded = true;
                self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
                let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                self.telemetry
                    .lock()?
                    .record_request_with_media_diagnostics(
                        RequestSample {
                            id: req_id.clone(),
                            at: now_iso(),
                            path: "/v1/images/generations".into(),
                            model: req.model,
                            account_id: None,
                            status: err.http_status(),
                            duration_ms: elapsed_ms,
                            error_code: Some(err.code.clone()),
                            key_id: grant.usage_credit().key_id().map(Box::from),
                            ..Default::default()
                        },
                        err.media_diagnostics().cloned(),
                    );
                return Ok(media_error_response(&req_id, &err));
            }
        };
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.telemetry.lock()?.record_request_with_metrics(
            RequestSample {
                id: req_id.clone(),
                at: now_iso(),
                path: "/v1/images/generations".into(),
                model: req.model,
                account_id: Some(img.account_id),
                status: 200,
                duration_ms: elapsed_ms,
                error_code: None,
                key_id: grant.usage_credit().key_id().map(Box::from),
                ..Default::default()
            },
            u64::try_from(img.bytes_len).unwrap_or(u64::MAX),
            0,
        );
        let mut out = Map::new();
        out.insert("created".into(), Value::from(img.created));
        out.insert("model".into(), Value::String(echo.unwrap_or(img.model)));
        if let Some(attr) = img.attribution {
            out.insert("attribution".into(), Value::String(attr));
        }
        out.insert(
            "data".into(),
            json!([{
                "b64_json": img.b64_json,
                "mime_type": img.mime_type,
                "width": img.width,
                "height": img.height,
            }]),
        );
        Ok(json_response(
            200,
            &Value::Object(out),
            &[
                ("X-Request-ID", req_id.as_str()),
                ("X-Gemini-Image-Quality", img.quality.as_str()),
                ("X-Gemini-Image-Quality-Routing", img.routing_label),
            ],
        ))
    }

    pub(super) async fn handle_music_generations(
        &self,
        headers: &HeaderMap,
        body: &mut Option<Body>,
        grant: &ApiGrant,
    ) -> Result<Response, GatewayFault> {
        let settings = self.store.lock()?.settings();
        let limit = usize::try_from(settings.max_body_bytes).unwrap_or(usize::MAX);
        let (parsed, raw_len) = self
            .read_json_body_with_len(headers, body, limit, false)
            .await?;
        let (parsed, echo) = self.map_media_body(parsed)?;
        let max_prompt = usize::try_from(settings.max_prompt_bytes).unwrap_or(0);
        let req = normalize_music_generation_request(&parsed, max_prompt)?;
        let native_model = music_native_model(&req.model);
        grant.check_model(native_model)?;
        let pool = grant.pool(&self.pool);
        let _slot = self
            .acquire_concurrency_slot_with_settings(
                grant.owner(),
                raw_len,
                crate::gateway::admission::DispatchTarget {
                    model: Some(native_model.to_string()),
                    bound_accounts: grant.bound_account_ids().cloned(),
                    forced_account: None,
                    session_limit: None,
                },
                crate::gateway::session_affinity::resolve_concurrency_group(headers, &parsed),
                &settings,
            )
            .await?;
        let started = Instant::now();
        let req_id = format!("req_{}", crate::gateway::state::random_hex(10));
        let mut abort_guard = self.unary_abort_guard(
            "/v1/music/generations",
            &req.model,
            started,
            grant.usage_credit().key_id(),
        );
        let music = match execute_music_generation(
            &self.store,
            &self.accounts,
            Some(&self.telemetry),
            &pool,
            &self.endpoints,
            &self.env,
            &req,
            &req_id,
        )
        .await
        {
            Ok(m) => {
                abort_guard.recorded = true;
                m
            }
            Err(err) => {
                abort_guard.recorded = true;
                self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
                let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                self.telemetry
                    .lock()?
                    .record_request_with_media_diagnostics(
                        RequestSample {
                            id: req_id.clone(),
                            at: now_iso(),
                            path: "/v1/music/generations".into(),
                            model: req.model,
                            account_id: None,
                            status: err.http_status(),
                            duration_ms: elapsed_ms,
                            error_code: Some(err.code.clone()),
                            key_id: grant.usage_credit().key_id().map(Box::from),
                            ..Default::default()
                        },
                        err.media_diagnostics().cloned(),
                    );
                return Ok(media_error_response(&req_id, &err));
            }
        };
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.telemetry.lock()?.record_request_with_metrics(
            RequestSample {
                id: req_id.clone(),
                at: now_iso(),
                path: "/v1/music/generations".into(),
                model: req.model,
                account_id: Some(music.account_id),
                status: 200,
                duration_ms: elapsed_ms,
                error_code: None,
                key_id: grant.usage_credit().key_id().map(Box::from),
                ..Default::default()
            },
            u64::try_from(music.bytes_len).unwrap_or(u64::MAX),
            0,
        );
        let mut item = Map::new();
        item.insert("b64_json".into(), Value::String(music.b64_json));
        item.insert("format".into(), Value::String(music.format));
        item.insert("mime_type".into(), Value::String(music.mime_type.into()));
        item.insert("filename".into(), Value::String(music.filename));
        item.insert("bytes".into(), Value::from(music.bytes_len));
        if let Some(d) = music.duration_ms {
            item.insert("duration_ms".into(), Value::from(d));
        }
        if let Some(cb) = music.cover_b64_json {
            item.insert("cover_b64_json".into(), Value::String(cb));
        }
        if let Some(cm) = music.cover_mime_type {
            item.insert("cover_mime_type".into(), Value::String(cm.into()));
        }
        if let Some(cw) = music.cover_width {
            item.insert("cover_width".into(), Value::from(cw));
        }
        if let Some(ch) = music.cover_height {
            item.insert("cover_height".into(), Value::from(ch));
        }
        let mut out = Map::new();
        out.insert("created".into(), Value::from(music.created));
        out.insert("model".into(), Value::String(echo.unwrap_or(music.model)));
        if let Some(attr) = music.attribution {
            out.insert("attribution".into(), Value::String(attr));
        }
        out.insert("data".into(), Value::Array(vec![Value::Object(item)]));
        Ok(json_response(
            200,
            &Value::Object(out),
            &[("X-Request-ID", req_id.as_str())],
        ))
    }

    pub(super) async fn handle_video_generations(
        &self,
        headers: &HeaderMap,
        body: &mut Option<Body>,
        grant: &ApiGrant,
    ) -> Result<Response, GatewayFault> {
        let settings = self.store.lock()?.settings();
        let limit = usize::try_from(settings.max_body_bytes).unwrap_or(usize::MAX);
        let (parsed, raw_len) = self
            .read_json_body_with_len(headers, body, limit, false)
            .await?;
        let (parsed, echo) = self.map_media_body(parsed)?;
        let max_prompt = usize::try_from(settings.max_prompt_bytes).unwrap_or(0);
        let max_images = usize::try_from(settings.max_request_images).unwrap_or(24);
        let req = normalize_video_generation_request(&parsed, max_prompt, max_images)?;
        grant.check_model(VIDEO_NATIVE_MODEL)?;
        let pool = grant.pool(&self.pool);
        let _slot = self
            .acquire_concurrency_slot_with_settings(
                grant.owner(),
                raw_len,
                crate::gateway::admission::DispatchTarget {
                    model: Some(VIDEO_NATIVE_MODEL.to_string()),
                    bound_accounts: grant.bound_account_ids().cloned(),
                    forced_account: None,
                    session_limit: None,
                },
                crate::gateway::session_affinity::resolve_concurrency_group(headers, &parsed),
                &settings,
            )
            .await?;
        let started = Instant::now();
        let req_id = format!("req_{}", crate::gateway::state::random_hex(10));
        let mut abort_guard = self.unary_abort_guard(
            "/v1/videos/generations",
            &req.model,
            started,
            grant.usage_credit().key_id(),
        );
        let vid = match execute_video_generation(
            &self.store,
            &self.accounts,
            Some(&self.telemetry),
            &pool,
            &self.endpoints,
            &self.env,
            &req,
            MAX_HTTP_JSON_VIDEO_BYTES,
            &req_id,
        )
        .await
        {
            Ok(v) => {
                abort_guard.recorded = true;
                v
            }
            Err(err) => {
                abort_guard.recorded = true;
                self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
                let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                self.telemetry
                    .lock()?
                    .record_request_with_media_diagnostics(
                        RequestSample {
                            id: req_id.clone(),
                            at: now_iso(),
                            path: "/v1/videos/generations".into(),
                            model: req.model,
                            account_id: None,
                            status: err.http_status(),
                            duration_ms: elapsed_ms,
                            error_code: Some(err.code.clone()),
                            key_id: grant.usage_credit().key_id().map(Box::from),
                            ..Default::default()
                        },
                        err.media_diagnostics().cloned(),
                    );
                return Ok(media_error_response(&req_id, &err));
            }
        };
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.telemetry.lock()?.record_request_with_metrics(
            RequestSample {
                id: req_id.clone(),
                at: now_iso(),
                path: "/v1/videos/generations".into(),
                model: req.model,
                account_id: Some(vid.account_id),
                status: 200,
                duration_ms: elapsed_ms,
                error_code: None,
                key_id: grant.usage_credit().key_id().map(Box::from),
                ..Default::default()
            },
            u64::try_from(vid.bytes_len).unwrap_or(u64::MAX),
            0,
        );
        let mut item = Map::new();
        item.insert("b64_json".into(), Value::String(vid.b64_json));
        item.insert("format".into(), Value::String(vid.format));
        item.insert("aspect_ratio".into(), Value::String(vid.aspect_ratio));
        item.insert("mime_type".into(), Value::String(vid.mime_type.into()));
        item.insert("filename".into(), Value::String(vid.filename));
        item.insert("bytes".into(), Value::from(vid.bytes_len));
        if let Some(w) = vid.width {
            item.insert("width".into(), Value::from(w));
        }
        if let Some(h) = vid.height {
            item.insert("height".into(), Value::from(h));
        }
        if let Some(d) = vid.duration_ms {
            item.insert("duration_ms".into(), Value::from(d));
        }
        if let Some(tb) = vid.thumbnail_b64_json {
            item.insert("thumbnail_b64_json".into(), Value::String(tb));
        }
        if let Some(tm) = vid.thumbnail_mime_type {
            item.insert("thumbnail_mime_type".into(), Value::String(tm.into()));
        }
        if let Some(tw) = vid.thumbnail_width {
            item.insert("thumbnail_width".into(), Value::from(tw));
        }
        if let Some(th) = vid.thumbnail_height {
            item.insert("thumbnail_height".into(), Value::from(th));
        }
        let mut out = Map::new();
        out.insert("created".into(), Value::from(vid.created));
        out.insert("model".into(), Value::String(echo.unwrap_or(vid.model)));
        if let Some(attr) = vid.attribution {
            out.insert("attribution".into(), Value::String(attr));
        }
        if let Some(cleaned) = vid.conversation_cleaned_up {
            out.insert("conversation_cleaned_up".into(), Value::Bool(cleaned));
        }
        out.insert("data".into(), Value::Array(vec![Value::Object(item)]));
        Ok(json_response(
            200,
            &Value::Object(out),
            &[("X-Request-ID", req_id.as_str())],
        ))
    }
}
