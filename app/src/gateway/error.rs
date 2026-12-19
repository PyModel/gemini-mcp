//! Structured gateway errors and OpenAI-compatible JSON error payload formatting.

use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};

/// Ownership category of a [`GatewayFault`], preventing client or abandoned faults from failing
/// over across upstream accounts or cooling healthy credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultKind {
    Client,
    Provider,
    Gateway,
    Abandoned,
}

#[derive(Debug, Clone, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent diagnostic flags lazily boxed inside FaultExtra"
)]
pub struct FaultExtra {
    pub param: Option<String>,
    pub public_message: Option<String>,
    pub terminal_no_output: bool,
    pub generation_committed: bool,
    pub rst_code: Option<u32>,
    pub transport_closed_early: bool,
    pub terms_evidence: Option<Value>,
    pub media_diagnostics: Option<Value>,
    pub upstream_code: Option<String>,
    pub upstream_status: Option<u16>,
    pub previous_error_code: Option<String>,
    pub previous_request_id: Option<String>,
    pub quota_reason: Option<String>,
    pub tool_protocol_reason: Option<String>,
    /// Payload-free detail for `tool_protocol_reason`, such as `truncated, 812 bytes`.
    pub tool_protocol_detail: Option<String>,
    pub retry_after_secs: Option<u64>,
    pub upstream_response: bool,
}

/// Compact structured gateway fault carrying an uppercase machine code, HTTP status,
/// ownership [`FaultKind`], and lazily boxed diagnostic metadata (keeps `Result<_, GatewayFault>` small).
#[derive(Debug, Clone)]
pub struct GatewayFault {
    pub code: String,
    pub status: u16,
    pub kind: FaultKind,
    pub extra: Option<Box<FaultExtra>>,
}

impl<T> From<std::sync::PoisonError<T>> for GatewayFault {
    fn from(_: std::sync::PoisonError<T>) -> Self {
        Self::new("INTERNAL_ERROR", 500)
    }
}

impl GatewayFault {
    #[must_use]
    pub fn new(code: impl Into<String>, status: u16) -> Self {
        let code = code.into();
        let kind = infer_fault_kind(&code, status);
        Self {
            code,
            status,
            kind,
            extra: None,
        }
    }

    #[must_use]
    pub const fn with_kind(mut self, kind: FaultKind) -> Self {
        self.kind = kind;
        self
    }

    #[must_use]
    pub const fn kind(&self) -> FaultKind {
        self.kind
    }

    #[must_use]
    pub fn bad_request(code: impl Into<String>) -> Self {
        Self::new(code, 400)
    }

    fn extra_mut(&mut self) -> &mut FaultExtra {
        self.extra
            .get_or_insert_with(|| Box::new(FaultExtra::default()))
    }

    #[must_use]
    pub fn with_param(mut self, param: impl Into<String>) -> Self {
        self.extra_mut().param = Some(param.into());
        self
    }

    #[must_use]
    pub fn with_public_message(mut self, message: impl Into<String>) -> Self {
        self.extra_mut().public_message = Some(message.into());
        self
    }

    #[must_use]
    pub fn with_generation_committed(mut self, committed: bool) -> Self {
        self.extra_mut().generation_committed = committed;
        self
    }

    #[must_use]
    pub fn is_generation_committed(&self) -> bool {
        self.extra
            .as_deref()
            .is_some_and(|e| e.generation_committed)
    }

    #[must_use]
    pub fn with_rst_code(mut self, rst_code: u32) -> Self {
        self.extra_mut().rst_code = Some(rst_code);
        self
    }

    #[must_use]
    pub fn rst_code(&self) -> Option<u32> {
        self.extra.as_deref().and_then(|e| e.rst_code)
    }

    #[must_use]
    pub fn with_transport_closed_early(mut self) -> Self {
        self.extra_mut().transport_closed_early = true;
        self
    }

    #[must_use]
    pub fn is_transport_closed_early(&self) -> bool {
        self.extra
            .as_deref()
            .is_some_and(|e| e.transport_closed_early)
    }

    #[must_use]
    pub fn with_terms_evidence(mut self, evidence: Value) -> Self {
        self.extra_mut().terms_evidence = Some(evidence);
        self
    }

    #[must_use]
    pub fn terms_evidence(&self) -> Option<&Value> {
        self.extra
            .as_deref()
            .and_then(|e| e.terms_evidence.as_ref())
    }

    #[must_use]
    pub fn with_media_diagnostics(mut self, diag: Value) -> Self {
        self.extra_mut().media_diagnostics = Some(diag);
        self
    }

    #[must_use]
    pub fn media_diagnostics(&self) -> Option<&Value> {
        self.extra
            .as_deref()
            .and_then(|e| e.media_diagnostics.as_ref())
    }

    #[must_use]
    pub fn with_upstream_status(mut self, status: u16) -> Self {
        self.extra_mut().upstream_status = Some(status);
        self
    }

    #[must_use]
    pub fn upstream_status(&self) -> Option<u16> {
        self.extra.as_deref().and_then(|e| e.upstream_status)
    }

    #[must_use]
    pub fn with_tool_protocol_reason(mut self, reason: impl Into<String>) -> Self {
        self.extra_mut().tool_protocol_reason = Some(reason.into());
        self
    }

    #[must_use]
    pub fn tool_protocol_reason(&self) -> Option<&str> {
        self.extra
            .as_deref()
            .and_then(|e| e.tool_protocol_reason.as_deref())
    }

    #[must_use]
    pub fn with_tool_protocol_detail(mut self, detail: impl Into<String>) -> Self {
        self.extra_mut().tool_protocol_detail = Some(detail.into());
        self
    }

    #[must_use]
    pub fn tool_protocol_detail(&self) -> Option<&str> {
        self.extra
            .as_deref()
            .and_then(|e| e.tool_protocol_detail.as_deref())
            .filter(|d| is_valid_tool_detail(d))
    }

    #[must_use]
    pub fn with_retry_after_secs(mut self, secs: u64) -> Self {
        self.extra_mut().retry_after_secs = Some(secs);
        self
    }

    #[must_use]
    pub fn retry_after_secs(&self) -> Option<u64> {
        self.extra.as_deref().and_then(|e| e.retry_after_secs)
    }

    #[must_use]
    pub fn with_upstream_response(mut self) -> Self {
        self.extra_mut().upstream_response = true;
        self
    }

    #[must_use]
    pub fn is_upstream_response(&self) -> bool {
        self.extra.as_deref().is_some_and(|e| e.upstream_response)
    }

    #[must_use]
    pub fn is_terminal_no_output(&self) -> bool {
        self.extra.as_deref().is_some_and(|e| e.terminal_no_output)
    }

    #[must_use]
    pub fn with_terminal_no_output(mut self, upstream_code: String, upstream_status: u16) -> Self {
        let extra = self.extra_mut();
        extra.terminal_no_output = true;
        extra.upstream_code = Some(upstream_code);
        extra.upstream_status = Some(upstream_status);
        self
    }

    /// Returns the curated human-readable error message shared across `OpenAI`, Anthropic, Vertex,
    /// and CLI error envelopes.
    #[must_use]
    pub fn public_message_text(&self) -> String {
        let code = if is_valid_code(&self.code) {
            self.code.as_str()
        } else {
            "INTERNAL_ERROR"
        };
        let extra = self.extra.as_deref();
        let prev_code = extra
            .and_then(|e| e.previous_error_code.as_deref())
            .filter(|c| is_valid_code(c));
        let tool_reason = valid_tool_reason(code, prev_code, extra);
        let terminal = code == "GENERATION_FAILED" && extra.is_some_and(|e| e.terminal_no_output);
        let param = extra
            .and_then(|e| e.param.as_deref())
            .filter(|p| is_valid_param(p));
        let public_msg = extra
            .and_then(|e| e.public_message.as_deref())
            .filter(|m| !m.is_empty());
        format_public_message(
            code,
            terminal,
            tool_reason,
            self.tool_protocol_detail(),
            param,
            public_msg,
        )
    }

    /// Formats a deduplicated MCP error message (`[CODE] message` only when `message` does not
    /// already contain `code`, preventing `[NATIVE_TURN_TIMEOUT] NATIVE_TURN_TIMEOUT`).
    #[must_use]
    pub fn format_mcp_error_text(&self) -> String {
        let payload = self.to_error_payload();
        let code = payload
            .pointer("/error/code")
            .and_then(Value::as_str)
            .unwrap_or("INTERNAL_ERROR");
        let msg = payload
            .pointer("/error/message")
            .and_then(Value::as_str)
            .unwrap_or(code)
            .trim();
        if msg.is_empty() || msg == code {
            return code.to_string();
        }
        if let Some(rest) = msg
            .strip_prefix(code)
            .and_then(|r| r.strip_prefix(':'))
            .map(str::trim)
            .filter(|r| !r.is_empty())
        {
            return format!("[{code}] {rest}");
        }
        if msg.contains(code) {
            msg.to_string()
        } else {
            format!("[{code}] {msg}")
        }
    }

    /// Formats the OpenAI-compatible JSON error body for gateway responses.
    #[must_use]
    pub fn to_error_payload(&self) -> Value {
        let code = if is_valid_code(&self.code) {
            self.code.as_str()
        } else {
            "INTERNAL_ERROR"
        };
        let extra = self.extra.as_deref();
        let prev_code = extra
            .and_then(|e| e.previous_error_code.as_deref())
            .filter(|c| is_valid_code(c));
        let prev_req = extra
            .and_then(|e| e.previous_request_id.as_deref())
            .filter(|id| is_valid_request_id(id));
        let tool_reason = valid_tool_reason(code, prev_code, extra);
        let terminal = code == "GENERATION_FAILED" && extra.is_some_and(|e| e.terminal_no_output);
        let param = extra
            .and_then(|e| e.param.as_deref())
            .filter(|p| is_valid_param(p));
        let public_msg = extra
            .and_then(|e| e.public_message.as_deref())
            .filter(|m| !m.is_empty());

        let message = format_public_message(
            code,
            terminal,
            tool_reason,
            self.tool_protocol_detail(),
            param,
            public_msg,
        );

        let err_type = if terminal {
            "server_error"
        } else if self.status == 401 {
            "authentication_error"
        } else if self.status == 429 {
            "rate_limit_error"
        } else if self.status < 500 {
            "invalid_request_error"
        } else {
            "server_error"
        };

        let mut inner = Map::new();
        inner.insert("message".into(), Value::String(message));
        inner.insert("type".into(), Value::String(err_type.into()));
        inner.insert(
            "param".into(),
            param.map_or(Value::Null, |p| Value::String(p.into())),
        );
        inner.insert("code".into(), Value::String(code.into()));
        if terminal {
            inner.insert("terminal".into(), Value::Bool(true));
            inner.insert("retryable".into(), Value::Bool(false));
            inner.insert("client_action".into(), Value::String("stop_turn".into()));
            if let Some(uc) = extra.and_then(|e| e.upstream_code.as_ref()) {
                inner.insert("upstream_code".into(), Value::String(uc.clone()));
            }
            if let Some(us) = extra.and_then(|e| e.upstream_status) {
                inner.insert("upstream_status".into(), Value::from(us));
            }
        } else if code == "NATIVE_TERMS_REQUIRED" || extra.is_some_and(|e| e.generation_committed) {
            inner.insert("retryable".into(), Value::Bool(false));
        }
        if let Some(pc) = prev_code {
            inner.insert("previous_code".into(), Value::String(pc.into()));
        }
        if let Some(pr) = prev_req {
            inner.insert("previous_request_id".into(), Value::String(pr.into()));
        }
        if let Some(qr) = extra.and_then(|e| e.quota_reason.as_ref()) {
            inner.insert("quota_fallback".into(), Value::Bool(true));
            inner.insert("quota_reason".into(), Value::String(qr.clone()));
        }
        if let Some(tr) = tool_reason {
            inner.insert("tool_protocol_reason".into(), Value::String(tr.into()));
        }

        let mut root = Map::new();
        root.insert("error".into(), Value::Object(inner));
        Value::Object(root)
    }

    #[must_use]
    pub fn http_status(&self) -> u16 {
        if (400..=599).contains(&self.status) {
            self.status
        } else {
            500
        }
    }
}

impl fmt::Display for GatewayFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self
            .extra
            .as_deref()
            .and_then(|e| e.public_message.as_deref())
        {
            Some(msg) if !msg.is_empty() => write!(f, "{}: {msg}", self.code),
            _ => write!(f, "{}", self.code),
        }
    }
}

impl std::error::Error for GatewayFault {}

fn infer_fault_kind(code: &str, status: u16) -> FaultKind {
    match code {
        "NATIVE_TERMS_REQUIRED"
        | "NATIVE_PERMISSION_OR_AUTH"
        | "NATIVE_QUOTA_EXHAUSTED"
        | "NATIVE_QUOTA_INSUFFICIENT"
        | "OAUTH_TOKEN_REVOKED"
        | "INTERNAL_AUTH_RETRY" => FaultKind::Provider,
        "MAX_CONCURRENT_REQUESTS" | "SESSION_CONCURRENCY_LIMIT" | "GATEWAY_BUSY" => {
            FaultKind::Gateway
        }
        _ => match status {
            400..=498 => FaultKind::Client,
            499 => FaultKind::Abandoned,
            500 => FaultKind::Gateway,
            _ => FaultKind::Provider,
        },
    }
}

fn valid_tool_reason<'a>(
    code: &str,
    prev_code: Option<&str>,
    extra: Option<&'a FaultExtra>,
) -> Option<&'a str> {
    let is_tool = |c: &str| {
        matches!(
            c,
            "MALFORMED_TOOL_CALL"
                | "UNDECLARED_TOOL_CALL"
                | "TOOL_ARGUMENT_SCHEMA_MISMATCH"
                | "TOOL_CHOICE_VIOLATION"
        )
    };
    if !(is_tool(code) || prev_code.is_some_and(is_tool)) {
        return None;
    }
    extra
        .and_then(|e| e.tool_protocol_reason.as_deref())
        .filter(|r| {
            matches!(
                *r,
                "opening_fence"
                    | "closing_fence"
                    | "hallucinated_caller_result"
                    | "invalid_json"
                    | "non_object_payload"
                    | "missing_name"
                    | "non_object_arguments"
                    | "undeclared_tool"
                    | "schema_mismatch"
                    | "tool_choice_violation"
                    | "parallel_disabled"
            )
        })
}

fn is_valid_tool_detail(detail: &str) -> bool {
    (1..=96).contains(&detail.len())
        && detail
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b' ' | b'_' | b','))
}

fn format_public_message(
    code: &str,
    terminal: bool,
    tool_reason: Option<&str>,
    tool_detail: Option<&str>,
    param: Option<&str>,
    public_msg: Option<&str>,
) -> String {
    if terminal {
        "Generation ended without output. Gateway recovery is exhausted; this turn has failed."
            .to_string()
    } else if code == "MALFORMED_TOOL_CALL" && tool_reason == Some("hallucinated_caller_result") {
        format!(
            "{code}: upstream emitted a synthetic caller tool result marker. No tool call was released."
        )
    } else if code == "MALFORMED_TOOL_CALL"
        && tool_reason == Some("invalid_json")
        && let Some(d) = tool_detail
    {
        format!("{code}: tool call JSON is invalid ({d}). No tool call was released.")
    } else if code == "MALFORMED_TOOL_CALL"
        && let Some(r) = tool_reason
    {
        format!("{code}: invalid {r} layout. No tool call was released.")
    } else if code == "UNSUPPORTED_PARAMETER"
        && let Some(p) = param
    {
        format!("UNSUPPORTED_PARAMETER: {p}")
    } else if code == "UNSUPPORTED_MODEL" {
        match public_msg {
            Some(m) => format!("{code}: {m}"),
            None => "UNSUPPORTED_MODEL: supported models are gemini-neon, gemini-carbon, gemini-helium, gemini-flash-lite (aliases: gemini-argon -> gemini-neon, gemini-hydrogen -> gemini-helium)".to_string(),
        }
    } else if code == "NATIVE_TERMS_REQUIRED" {
        let base = "NATIVE_TERMS_REQUIRED: Gemini Terms of Service must be accepted for this account before serving requests. Click \"Accept terms\" on the account card in the Admin UI or accept in the official Gemini App (https://gemini.google.com/).";
        match public_msg {
            Some(m) if !m.contains("Accept terms") => format!("{base} Upstream: {m}"),
            _ => base.to_string(),
        }
    } else if code == "NATIVE_UPSTREAM_UNAVAILABLE" {
        "NATIVE_UPSTREAM_UNAVAILABLE: upstream Google service temporarily unavailable (HTTP 503 / gRPC UNAVAILABLE)".to_string()
    } else if code == "SERVER_SHUTDOWN" {
        "SERVER_SHUTDOWN: gateway is restarting; retry the request".to_string()
    } else if code == "IMAGE_COUNT_EXCEEDED" {
        "IMAGE_COUNT_EXCEEDED: Request exceeds the context window image/media attachment limit (context_length_exceeded). Reduce attached files or compact conversation history, or raise maxRequestImages in gateway settings.".to_string()
    } else if code == "IMAGES_TOO_LARGE" {
        "IMAGES_TOO_LARGE: Request exceeds the context window image/media payload limit (context_length_exceeded). Reduce attached files or compact conversation history.".to_string()
    } else if code == "PROMPT_TOO_LARGE" {
        "PROMPT_TOO_LARGE: Request exceeds the context window limit (context_length_exceeded). Compact conversation history or reduce prompt size.".to_string()
    } else if code == "PROMPT_SIZE_LIMIT" {
        "PROMPT_SIZE_LIMIT: Request exceeds the context window prompt size limit (context_length_exceeded). Compact conversation history or raise maxPromptBytes in gateway settings.".to_string()
    } else if code == "REQUEST_TOO_LARGE" {
        "REQUEST_TOO_LARGE: Request exceeds the context window payload limit (context_length_exceeded). Compact conversation history or reduce request size.".to_string()
    } else if code == "NATIVE_YOUTUBE_DISABLED" {
        "NATIVE_YOUTUBE_DISABLED: Native YouTube analysis is disabled in gateway settings. Enable nativeYoutubeEnabled in Admin Settings, set GATEWAY_NATIVE_YOUTUBE=1, or run gemini-gateway native-youtube on.".to_string()
    } else if code == "NATIVE_YOUTUBE_URL_REQUIRED" {
        "NATIVE_YOUTUBE_URL_REQUIRED: native_youtube requests must include a public YouTube video URL (youtube.com/watch?v=..., youtu.be/..., youtube.com/shorts/..., or youtube.com/live/...).".to_string()
    } else if let Some(m) = public_msg {
        if m == code || m.starts_with(&format!("{code}:")) || m.starts_with(&format!("[{code}]")) {
            m.to_string()
        } else {
            format!("{code}: {m}")
        }
    } else {
        code.to_string()
    }
}

/// Parses an HTTP `Retry-After` header value (delta-seconds or RFC-9110 IMF-fixdate) into seconds
/// clamped to `1..=300`.
#[must_use]
pub fn parse_retry_after_secs(header_val: &str) -> Option<u64> {
    let trimmed = header_val.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let secs = trimmed.parse::<u64>().ok()?;
        return Some(secs.clamp(1, 300));
    }
    let target_secs = parse_imf_fixdate_secs(trimmed)?;
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    Some(target_secs.saturating_sub(now_secs).clamp(1, 300))
}

fn parse_imf_fixdate_secs(raw: &str) -> Option<u64> {
    // Format: "Sun, 06 Nov 1994 08:49:37 GMT"
    let (_, rest) = raw.split_once(',')?;
    let mut parts = rest.split_whitespace();
    let day: u32 = parts.next()?.parse().ok()?;
    let month: u32 = match parts.next()? {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts.next()?.parse().ok()?;
    let hms = parts.next()?;
    if parts.next()? != "GMT" || parts.next().is_some() {
        return None;
    }
    if !(1970..=9999).contains(&year) || !(1..=31).contains(&day) {
        return None;
    }
    let mut t = hms.split(':');
    let hour: u64 = t.next()?.parse().ok()?;
    let min: u64 = t.next()?.parse().ok()?;
    let sec: u64 = t.next()?.parse().ok()?;
    if t.next().is_some() || hour > 23 || min > 59 || sec > 59 {
        return None;
    }
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = u64::try_from(y.rem_euclid(400)).ok()?;
    let m = u64::from(month);
    let d = u64::from(day);
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + i64::try_from(doe).ok()? - 719_468;
    let days_u = u64::try_from(days).ok()?;
    Some(days_u * 86_400 + hour * 3_600 + min * 60 + sec)
}

fn is_valid_code(s: &str) -> bool {
    (1..=80).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

fn is_valid_request_id(s: &str) -> bool {
    s.strip_prefix("req_").is_some_and(|rest| {
        (1..=80).contains(&rest.len())
            && rest
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    })
}

fn is_valid_param(s: &str) -> bool {
    (1..=160).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'[' | b']' | b'-'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn formats_unsupported_model_and_auth_payloads() {
        let model = GatewayFault::bad_request("UNSUPPORTED_MODEL").with_param("model");
        assert_eq!(
            model.to_error_payload(),
            json!({
                "error": {
                    "message": "UNSUPPORTED_MODEL: supported models are gemini-neon, gemini-carbon, gemini-helium, gemini-flash-lite (aliases: gemini-argon -> gemini-neon, gemini-hydrogen -> gemini-helium)",
                    "type": "invalid_request_error",
                    "param": "model",
                    "code": "UNSUPPORTED_MODEL"
                }
            })
        );
        let auth = GatewayFault::new("INVALID_API_KEY", 401);
        assert_eq!(
            auth.to_error_payload()["error"]["type"],
            json!("authentication_error")
        );
    }
}
