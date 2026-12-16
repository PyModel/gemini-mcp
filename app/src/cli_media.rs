//! CLI media generation subcommands (`gemini-gateway image`, `gemini-gateway music`,
//! `gemini-gateway video`) targeting the local gateway's `/v1/images/generations`,
//! `/v1/music/generations`, and `/v1/videos/generations` endpoints.

use std::fs;
use std::io::{IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method};
use serde_json::{Map, Value, json};
use url::Url;

use crate::cli::{CliOutcome, write_cli_output};
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::media_upload::{MAX_MEDIA_ITEM_BYTES, sniff_mime_type};
use crate::gateway::state::{OpenMode, StateStore};
use crate::openai::media_validate::{
    decode_inline_image_data_url, is_supported_image_mime, validate_image_bytes,
};
use crate::wire::transport::send_http1_request;

const MAX_MEDIA_CLI_RESPONSE_BYTES: usize = 96 * 1024 * 1024;
const MAX_STDIN_PROMPT_BYTES: u64 = 64 * 1024;

fn resolve_gateway_origin(env: &EnvSnapshot, data_dir: &Path) -> String {
    if let Some(url) = env
        .get("GEMINI_GATEWAY_URL")
        .filter(|s| !s.trim().is_empty())
    {
        return url;
    }
    if let Some(pub_origin) = env
        .get("GATEWAY_PUBLIC_ORIGIN")
        .filter(|s| !s.trim().is_empty())
    {
        return pub_origin;
    }
    let port = env
        .get("PORT")
        .and_then(|s| s.trim().parse::<u16>().ok())
        .filter(|&p| p > 0)
        .unwrap_or_else(|| {
            StateStore::open(data_dir, None, OpenMode::OpenExisting)
                .ok()
                .map_or(47821, |s| s.settings().port)
        });
    let raw_host = env
        .get("GATEWAY_HOST")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let host = match raw_host.as_str() {
        "0.0.0.0" => "127.0.0.1",
        "::" | "[::]" => "[::1]",
        other if other.contains(':') && !other.starts_with('[') => {
            return format!("http://[{other}]:{port}");
        }
        other => other,
    };
    format!("http://{host}:{port}")
}

fn load_reference_image_as_data_url(raw: &str) -> Result<String, GatewayFault> {
    let trimmed = raw.trim();
    if trimmed.starts_with("data:") {
        let _ = decode_inline_image_data_url(trimmed)?;
        return Ok(trimmed.to_string());
    }
    let path = Path::new(trimmed);
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(|_| GatewayFault::bad_request("REFERENCE_IMAGE_NOT_FOUND"))?
    };
    #[cfg(not(unix))]
    let file =
        fs::File::open(path).map_err(|_| GatewayFault::bad_request("REFERENCE_IMAGE_NOT_FOUND"))?;
    let meta = file
        .metadata()
        .map_err(|_| GatewayFault::bad_request("REFERENCE_IMAGE_UNREADABLE"))?;
    if !meta.is_file() {
        return Err(GatewayFault::bad_request("REFERENCE_IMAGE_UNREADABLE"));
    }
    let max_bytes_u64 = u64::try_from(MAX_MEDIA_ITEM_BYTES).unwrap_or(u64::MAX);
    if meta.len() > max_bytes_u64 {
        return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
    }
    let mut bytes = Vec::new();
    file.take(max_bytes_u64.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|_| GatewayFault::bad_request("REFERENCE_IMAGE_UNREADABLE"))?;
    if bytes.len() > MAX_MEDIA_ITEM_BYTES {
        return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
    }
    let mime = sniff_mime_type(&bytes)
        .filter(|m| is_supported_image_mime(m))
        .ok_or_else(|| GatewayFault::bad_request("UNSUPPORTED_IMAGE_FORMAT"))?;
    let _ = validate_image_bytes(&bytes, mime)?;
    Ok(format!("data:{mime};base64,{}", STANDARD.encode(&bytes)))
}

fn normalize_path_for_compare(raw: &str) -> PathBuf {
    let p = Path::new(raw);
    if let Ok(canon) = p.canonicalize() {
        return canon;
    }
    if p.is_absolute() {
        return p.to_path_buf();
    }
    std::env::current_dir().map_or_else(|_| p.to_path_buf(), |cwd| cwd.join(p))
}

/// Validates output and auxiliary (`--cover` / `--thumbnail`) paths before spending upstream quota.
pub fn preflight_media_outputs(
    output_path: Option<&str>,
    aux_path: Option<&str>,
    json_mode: bool,
    force: bool,
    stdout_is_tty: bool,
) -> Result<(), GatewayFault> {
    if let Some(aux) = aux_path {
        if aux == "-" || aux.trim().is_empty() {
            return Err(GatewayFault::bad_request("INVALID_OUTPUT_PATH"));
        }
        if !force && Path::new(aux).exists() {
            return Err(GatewayFault::bad_request("OUTPUT_FILE_EXISTS"));
        }
    }
    if let Some(out) = output_path {
        if out.trim().is_empty() {
            return Err(GatewayFault::bad_request("INVALID_OUTPUT_PATH"));
        }
        if out == "-" {
            if json_mode {
                return Err(GatewayFault::bad_request("OUTPUT_CONFLICT"));
            }
            if stdout_is_tty {
                return Err(GatewayFault::bad_request("BINARY_STDOUT_TTY"));
            }
        } else {
            if !force && Path::new(out).exists() {
                return Err(GatewayFault::bad_request("OUTPUT_FILE_EXISTS"));
            }
            if let Some(aux) = aux_path
                && normalize_path_for_compare(out) == normalize_path_for_compare(aux)
            {
                return Err(GatewayFault::bad_request("OUTPUT_CONFLICT"));
            }
        }
    }
    Ok(())
}

fn write_output_file(path: &str, bytes: &[u8], force: bool) -> Result<(), GatewayFault> {
    if path == "-" {
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(bytes)
            .and_then(|()| stdout.flush())
            .map_err(|_| GatewayFault::new("CLI_STDOUT_FAILED", 500))?;
        return Ok(());
    }
    let p = Path::new(path);
    if let Some(parent) = p.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .map_err(|_| GatewayFault::bad_request("OUTPUT_PATH_UNWRITABLE"))?;
    }
    let mut opts = fs::OpenOptions::new();
    opts.write(true);
    if force {
        opts.create(true).truncate(true);
    } else {
        opts.create_new(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW).mode(0o600);
    }
    let mut file = opts
        .open(p)
        .map_err(|_| GatewayFault::bad_request("OUTPUT_PATH_UNWRITABLE"))?;
    file.write_all(bytes)
        .and_then(|()| file.flush())
        .map_err(|_| GatewayFault::new("OUTPUT_WRITE_FAILED", 500))
}

fn resolve_prompt(prompt_parts: &[String]) -> Result<String, GatewayFault> {
    let joined = prompt_parts.join(" ");
    if !joined.trim().is_empty() {
        return Ok(joined);
    }
    if !std::io::stdin().is_terminal() {
        let mut buf = String::new();
        std::io::stdin()
            .take(MAX_STDIN_PROMPT_BYTES)
            .read_to_string(&mut buf)
            .map_err(|_| GatewayFault::bad_request("INVALID_PROMPT"))?;
        let trimmed = buf.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    Err(GatewayFault::bad_request("INVALID_PROMPT"))
}

fn expand_equals_flag(arg: &str) -> Option<(&str, &str)> {
    if !arg.starts_with("--") || arg == "--" {
        return None;
    }
    arg.split_once('=')
}

async fn post_media_json(
    origin: &str,
    path: &str,
    api_key: &str,
    payload: &Value,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<(u16, Value), GatewayFault> {
    let url = Url::parse(&format!("{}{path}", origin.trim_end_matches('/')))
        .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(GatewayFault::bad_request("INVALID_GATEWAY_URL"));
    }
    let host = url.host_str().unwrap_or("");
    let is_loopback = matches!(host, "127.0.0.1" | "localhost" | "[::1]");
    if url.scheme() == "http" && !is_loopback {
        return Err(GatewayFault::bad_request("INSECURE_GATEWAY_URL"));
    }
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(
        http::header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {api_key}"))
            .map_err(|_| GatewayFault::new("INVALID_API_KEY", 401))?,
    );
    let body = serde_json::to_vec(payload).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    // Bypass outbound proxy variables when talking to a local loopback gateway.
    let no_proxy_env = EnvSnapshot::from_pairs([("NO_PROXY", "*")]);
    let transport_env = if is_loopback { &no_proxy_env } else { env };
    let resp = send_http1_request(
        &url,
        Method::POST,
        headers,
        Bytes::from(body),
        timeout,
        MAX_MEDIA_CLI_RESPONSE_BYTES,
        transport_env,
    )
    .await?;
    let parsed: Value = serde_json::from_slice(&resp.body)
        .map_err(|_| GatewayFault::new("INVALID_GATEWAY_RESPONSE", 502))?;
    Ok((resp.status.as_u16(), parsed))
}

fn parse_timeout_secs(v: &str) -> Result<u64, GatewayFault> {
    v.parse::<u64>()
        .ok()
        .filter(|&n| (1..=600).contains(&n))
        .ok_or_else(|| GatewayFault::bad_request("INVALID_TIMEOUT"))
}

fn take_flag_value<'a>(
    inline: Option<&'a str>,
    tail: &'a [String],
) -> Result<(String, &'a [String]), GatewayFault> {
    if let Some(v) = inline {
        return Ok((v.to_string(), tail));
    }
    let Some((v, next)) = tail.split_first() else {
        return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
    };
    Ok((v.clone(), next))
}

/// Executes `gemini-gateway image [PROMPT] [-r|-i REF]... [-a RATIO] [-m MODEL] [-o PATH|-] [--force] [--json] [--timeout SECS]`.
pub async fn run_image_cmd(
    args: &[String],
    env: &EnvSnapshot,
    data_dir: &Path,
) -> Result<CliOutcome, GatewayFault> {
    let mut model: Option<String> = None;
    let mut aspect_ratio: Option<String> = None;
    let mut refs: Vec<String> = Vec::new();
    let mut output_path: Option<String> = None;
    let mut force = false;
    let mut json_mode = false;
    let mut timeout_secs: u64 = 180;
    let mut origin = resolve_gateway_origin(env, data_dir);
    let mut api_key = env
        .get("GEMINI_GATEWAY_API_KEY")
        .filter(|s| !s.trim().is_empty());
    let mut prompt_parts: Vec<String> = Vec::new();
    let mut positional_only = false;

    let mut rest = args;
    while let Some((arg, tail)) = rest.split_first() {
        if positional_only {
            prompt_parts.push(arg.clone());
            rest = tail;
            continue;
        }
        if arg == "--" {
            positional_only = true;
            rest = tail;
            continue;
        }
        let (flag, inline) =
            expand_equals_flag(arg).map_or((arg.as_str(), None), |(f, v)| (f, Some(v)));
        rest = match flag {
            "-m" | "--model" => {
                let (v, next) = take_flag_value(inline, tail)?;
                model = Some(v);
                next
            }
            "-a" | "--aspect-ratio" => {
                let (v, next) = take_flag_value(inline, tail)?;
                aspect_ratio = Some(v);
                next
            }
            "-r" | "--reference" | "-i" | "--image" => {
                let (v, next) = take_flag_value(inline, tail)?;
                refs.push(v);
                next
            }
            "-o" | "--output" => {
                let (v, next) = take_flag_value(inline, tail)?;
                output_path = Some(v);
                next
            }
            "--timeout" => {
                let (v, next) = take_flag_value(inline, tail)?;
                timeout_secs = parse_timeout_secs(&v)?;
                next
            }
            "--url" => {
                let (v, next) = take_flag_value(inline, tail)?;
                origin = v;
                next
            }
            "--key" => {
                let (v, next) = take_flag_value(inline, tail)?;
                api_key = Some(v);
                next
            }
            "--force" if inline.is_none() => {
                force = true;
                tail
            }
            "--json" if inline.is_none() => {
                json_mode = true;
                tail
            }
            a if a.starts_with('-') => {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
            }
            _ => {
                prompt_parts.push(arg.clone());
                tail
            }
        };
    }
    let prompt = resolve_prompt(&prompt_parts)?;
    preflight_media_outputs(
        output_path.as_deref(),
        None,
        json_mode,
        force,
        std::io::stdout().is_terminal(),
    )?;
    let key = api_key
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| GatewayFault::new("API_KEY_REQUIRED", 401))?;
    let mut body = Map::new();
    body.insert("prompt".into(), Value::String(prompt));
    if let Some(m) = model {
        body.insert("model".into(), Value::String(m));
    }
    if let Some(a) = aspect_ratio {
        body.insert("aspect_ratio".into(), Value::String(a));
    }
    if !refs.is_empty() {
        let mut imgs = Vec::with_capacity(refs.len());
        for r in &refs {
            imgs.push(Value::String(load_reference_image_as_data_url(r)?));
        }
        body.insert("images".into(), Value::Array(imgs));
    }
    let (status, parsed) = post_media_json(
        &origin,
        "/v1/images/generations",
        &key,
        &Value::Object(body),
        Duration::from_secs(timeout_secs),
        env,
    )
    .await?;
    if !(200..300).contains(&status) {
        let _ = writeln!(std::io::stderr(), "{parsed}");
        return Ok(CliOutcome::ExitFailed);
    }
    if let Some(ref out_p) = output_path {
        let b64 = parsed
            .pointer("/data/0/b64_json")
            .and_then(Value::as_str)
            .ok_or_else(|| GatewayFault::new("INVALID_GATEWAY_RESPONSE", 502))?;
        let raw = STANDARD
            .decode(b64)
            .map_err(|_| GatewayFault::new("INVALID_GATEWAY_RESPONSE", 502))?;
        write_output_file(out_p, &raw, force)?;
        if out_p == "-" {
            return Ok(CliOutcome::ExitOk);
        }
    }
    if json_mode || output_path.is_none() {
        write_cli_output(parsed)?;
    } else if let Some(ref out_p) = output_path {
        write_cli_output(json!({ "ok": true, "output": out_p }))?;
    }
    Ok(CliOutcome::ExitOk)
}

/// Executes `gemini-gateway music [PROMPT] [--format mp3|mp4] [--cover PATH] [-m MODEL] [-o PATH|-] [--force] [--json]`.
pub async fn run_music_cmd(
    args: &[String],
    env: &EnvSnapshot,
    data_dir: &Path,
) -> Result<CliOutcome, GatewayFault> {
    let mut model: Option<String> = None;
    let mut format = "mp3".to_string();
    let mut cover_path: Option<String> = None;
    let mut output_path: Option<String> = None;
    let mut force = false;
    let mut json_mode = false;
    let mut timeout_secs: u64 = 180;
    let mut origin = resolve_gateway_origin(env, data_dir);
    let mut api_key = env
        .get("GEMINI_GATEWAY_API_KEY")
        .filter(|s| !s.trim().is_empty());
    let mut prompt_parts: Vec<String> = Vec::new();
    let mut positional_only = false;

    let mut rest = args;
    while let Some((arg, tail)) = rest.split_first() {
        if positional_only {
            prompt_parts.push(arg.clone());
            rest = tail;
            continue;
        }
        if arg == "--" {
            positional_only = true;
            rest = tail;
            continue;
        }
        let (flag, inline) =
            expand_equals_flag(arg).map_or((arg.as_str(), None), |(f, v)| (f, Some(v)));
        rest = match flag {
            "-m" | "--model" => {
                let (v, next) = take_flag_value(inline, tail)?;
                model = Some(v);
                next
            }
            "--format" => {
                let (v, next) = take_flag_value(inline, tail)?;
                format = v;
                next
            }
            "--cover" => {
                let (v, next) = take_flag_value(inline, tail)?;
                cover_path = Some(v);
                next
            }
            "-o" | "--output" => {
                let (v, next) = take_flag_value(inline, tail)?;
                output_path = Some(v);
                next
            }
            "--timeout" => {
                let (v, next) = take_flag_value(inline, tail)?;
                timeout_secs = parse_timeout_secs(&v)?;
                next
            }
            "--url" => {
                let (v, next) = take_flag_value(inline, tail)?;
                origin = v;
                next
            }
            "--key" => {
                let (v, next) = take_flag_value(inline, tail)?;
                api_key = Some(v);
                next
            }
            "--force" if inline.is_none() => {
                force = true;
                tail
            }
            "--json" if inline.is_none() => {
                json_mode = true;
                tail
            }
            a if a.starts_with('-') => {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
            }
            _ => {
                prompt_parts.push(arg.clone());
                tail
            }
        };
    }
    let prompt = resolve_prompt(&prompt_parts)?;
    preflight_media_outputs(
        output_path.as_deref(),
        cover_path.as_deref(),
        json_mode,
        force,
        std::io::stdout().is_terminal(),
    )?;
    let key = api_key
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| GatewayFault::new("API_KEY_REQUIRED", 401))?;
    let mut body = Map::new();
    body.insert("prompt".into(), Value::String(prompt));
    body.insert("format".into(), Value::String(format));
    if let Some(m) = model {
        body.insert("model".into(), Value::String(m));
    }
    if cover_path.is_some() {
        body.insert("include_cover".into(), Value::Bool(true));
    }
    let (status, parsed) = post_media_json(
        &origin,
        "/v1/music/generations",
        &key,
        &Value::Object(body),
        Duration::from_secs(timeout_secs),
        env,
    )
    .await?;
    if !(200..300).contains(&status) {
        let _ = writeln!(std::io::stderr(), "{parsed}");
        return Ok(CliOutcome::ExitFailed);
    }
    // Always write primary asset before optional cover art.
    if let Some(ref out_p) = output_path {
        let b64 = parsed
            .pointer("/data/0/b64_json")
            .and_then(Value::as_str)
            .ok_or_else(|| GatewayFault::new("INVALID_GATEWAY_RESPONSE", 502))?;
        let raw = STANDARD
            .decode(b64)
            .map_err(|_| GatewayFault::new("INVALID_GATEWAY_RESPONSE", 502))?;
        write_output_file(out_p, &raw, force)?;
    }
    if let Some(ref cov_p) = cover_path
        && let Some(cb64) = parsed
            .pointer("/data/0/cover_b64_json")
            .and_then(Value::as_str)
        && let Ok(cbytes) = STANDARD.decode(cb64)
    {
        write_output_file(cov_p, &cbytes, force)?;
    }
    if output_path.as_deref() == Some("-") {
        return Ok(CliOutcome::ExitOk);
    }
    if json_mode || output_path.is_none() {
        write_cli_output(parsed)?;
    } else if let Some(ref out_p) = output_path {
        write_cli_output(json!({ "ok": true, "output": out_p, "cover": cover_path }))?;
    }
    Ok(CliOutcome::ExitOk)
}

/// Executes `gemini-gateway video [PROMPT] [--format mp4|gif] [-r|-i REF]... [-a 16:9|9:16] [--thumbnail PATH] [-o PATH|-] [--force] [--json]`.
pub async fn run_video_cmd(
    args: &[String],
    env: &EnvSnapshot,
    data_dir: &Path,
) -> Result<CliOutcome, GatewayFault> {
    let mut model: Option<String> = None;
    let mut format = "mp4".to_string();
    let mut aspect_ratio: Option<String> = None;
    let mut refs: Vec<String> = Vec::new();
    let mut thumb_path: Option<String> = None;
    let mut output_path: Option<String> = None;
    let mut force = false;
    let mut json_mode = false;
    let mut timeout_secs: u64 = 300;
    let mut origin = resolve_gateway_origin(env, data_dir);
    let mut api_key = env
        .get("GEMINI_GATEWAY_API_KEY")
        .filter(|s| !s.trim().is_empty());
    let mut prompt_parts: Vec<String> = Vec::new();
    let mut positional_only = false;

    let mut rest = args;
    while let Some((arg, tail)) = rest.split_first() {
        if positional_only {
            prompt_parts.push(arg.clone());
            rest = tail;
            continue;
        }
        if arg == "--" {
            positional_only = true;
            rest = tail;
            continue;
        }
        let (flag, inline) =
            expand_equals_flag(arg).map_or((arg.as_str(), None), |(f, v)| (f, Some(v)));
        rest = match flag {
            "-m" | "--model" => {
                let (v, next) = take_flag_value(inline, tail)?;
                model = Some(v);
                next
            }
            "--format" => {
                let (v, next) = take_flag_value(inline, tail)?;
                format = v;
                next
            }
            "-a" | "--aspect-ratio" => {
                let (v, next) = take_flag_value(inline, tail)?;
                aspect_ratio = Some(v);
                next
            }
            "-r" | "--reference" | "-i" | "--image" => {
                let (v, next) = take_flag_value(inline, tail)?;
                refs.push(v);
                next
            }
            "--thumbnail" => {
                let (v, next) = take_flag_value(inline, tail)?;
                thumb_path = Some(v);
                next
            }
            "-o" | "--output" => {
                let (v, next) = take_flag_value(inline, tail)?;
                output_path = Some(v);
                next
            }
            "--timeout" => {
                let (v, next) = take_flag_value(inline, tail)?;
                timeout_secs = parse_timeout_secs(&v)?;
                next
            }
            "--url" => {
                let (v, next) = take_flag_value(inline, tail)?;
                origin = v;
                next
            }
            "--key" => {
                let (v, next) = take_flag_value(inline, tail)?;
                api_key = Some(v);
                next
            }
            "--force" if inline.is_none() => {
                force = true;
                tail
            }
            "--json" if inline.is_none() => {
                json_mode = true;
                tail
            }
            a if a.starts_with('-') => {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
            }
            _ => {
                prompt_parts.push(arg.clone());
                tail
            }
        };
    }
    let prompt = resolve_prompt(&prompt_parts)?;
    preflight_media_outputs(
        output_path.as_deref(),
        thumb_path.as_deref(),
        json_mode,
        force,
        std::io::stdout().is_terminal(),
    )?;
    let key = api_key
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| GatewayFault::new("API_KEY_REQUIRED", 401))?;
    let mut body = Map::new();
    body.insert("prompt".into(), Value::String(prompt));
    body.insert("format".into(), Value::String(format));
    if let Some(m) = model {
        body.insert("model".into(), Value::String(m));
    }
    if let Some(a) = aspect_ratio {
        body.insert("aspect_ratio".into(), Value::String(a));
    }
    if thumb_path.is_some() {
        body.insert("include_thumbnail".into(), Value::Bool(true));
    }
    if !refs.is_empty() {
        let mut imgs = Vec::with_capacity(refs.len());
        for r in &refs {
            imgs.push(Value::String(load_reference_image_as_data_url(r)?));
        }
        body.insert("images".into(), Value::Array(imgs));
    }
    let (status, parsed) = post_media_json(
        &origin,
        "/v1/videos/generations",
        &key,
        &Value::Object(body),
        Duration::from_secs(timeout_secs),
        env,
    )
    .await?;
    if !(200..300).contains(&status) {
        let _ = writeln!(std::io::stderr(), "{parsed}");
        return Ok(CliOutcome::ExitFailed);
    }
    // Always write primary asset before optional thumbnail.
    if let Some(ref out_p) = output_path {
        let b64 = parsed
            .pointer("/data/0/b64_json")
            .and_then(Value::as_str)
            .ok_or_else(|| GatewayFault::new("INVALID_GATEWAY_RESPONSE", 502))?;
        let raw = STANDARD
            .decode(b64)
            .map_err(|_| GatewayFault::new("INVALID_GATEWAY_RESPONSE", 502))?;
        write_output_file(out_p, &raw, force)?;
    }
    if let Some(ref tp) = thumb_path
        && let Some(tb64) = parsed
            .pointer("/data/0/thumbnail_b64_json")
            .and_then(Value::as_str)
        && let Ok(tbytes) = STANDARD.decode(tb64)
    {
        write_output_file(tp, &tbytes, force)?;
    }
    if output_path.as_deref() == Some("-") {
        return Ok(CliOutcome::ExitOk);
    }
    if json_mode || output_path.is_none() {
        write_cli_output(parsed)?;
    } else if let Some(ref out_p) = output_path {
        write_cli_output(json!({ "ok": true, "output": out_p, "thumbnail": thumb_path }))?;
    }
    Ok(CliOutcome::ExitOk)
}
