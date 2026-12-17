//! Native Gemini HTTP/2 ROBIN wire codec.

use bytes::{Buf, Bytes, BytesMut};

use crate::gateway::native_tool_diag::is_thought_summary_status;
use crate::gateway::state::random_hex;
use crate::wire::protobuf::{
    MAX_MESSAGE_BYTES, ProtoError, encode_varint, length_delimited, parse, read_varint,
    varint_field,
};

fn varint_len(mut n: u64) -> usize {
    let mut len = 1usize;
    while n >= 0x80 {
        n >>= 7;
        len += 1;
    }
    len
}

fn push_varint(buf: &mut Vec<u8>, mut n: u64) {
    loop {
        let byte = (n & 0x7f) as u8;
        n >>= 7;
        if n != 0 {
            buf.push(byte | 0x80);
        } else {
            buf.push(byte);
            break;
        }
    }
}

fn push_grpc_frame(out: &mut Vec<u8>, payload: &[u8]) -> Result<(), ProtoError> {
    if payload.len() > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds 16 MiB"));
    }
    let len =
        u32::try_from(payload.len()).map_err(|_| ProtoError::new("Message exceeds 16 MiB"))?;
    out.push(0);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(payload);
    Ok(())
}

pub const NATIVE_VERSION: &str = "1.135.1.1291";
pub const GATEWAY_USER_AGENT: &str = crate::wire::user_agent::DEFAULT_OUTBOUND_USER_AGENT;
pub const NATIVE_ORIGIN: &str = "https://robinfrontend-pa.googleapis.com";
pub const NATIVE_RPC_PATH: &str = "/assistant.mobile.robin.RobinService/ProcessQuery";
pub const NATIVE_USER_STATUS_PATH: &str = "/assistant.mobile.robin.RobinService/GetUserStatus";
pub const NATIVE_USAGE_INFO_PATH: &str = "/assistant.mobile.robin.RobinService/GetUsageInfo";
pub const NATIVE_CONVERSATION_TURN_PATH: &str =
    "/assistant.mobile.robin.RobinService/GetConversationTurn";
pub const NATIVE_DELETE_CONVERSATION_PATH: &str =
    "/assistant.mobile.robin.RobinService/DeleteConversation";
pub const IMAGE_GENERATION_CAPABILITIES: [u64; 3] = [1, 374, 579];
pub const MUSIC_GENERATION_CAPABILITIES: [u64; 5] = [1, 374, 579, 615, 647];
pub const VIDEO_GENERATION_CAPABILITIES: [u64; 21] = [
    1, 346, 363, 374, 418, 429, 430, 435, 455, 529, 550, 579, 591, 639, 641, 667, 705, 732, 738,
    822, 824,
];
pub const MAX_NATIVE_IMAGE_ATTACHMENTS: usize = 256;

#[derive(Debug, Clone, PartialEq)]
pub struct DecodedSubscription {
    pub tier: String,
    pub policy: Option<String>,
    pub native_tier: Option<u64>,
    pub native_tier_name: Option<&'static str>,
    pub is_forced: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DecodedUsageRow {
    pub label: String,
    pub used_percent: f64,
    pub window_refresh_secs: Option<u64>,
    pub remaining: Option<u64>,
    pub max_units: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct DecodedUsageInfo {
    pub plan_tier: Option<String>,
    pub rows: Vec<DecodedUsageRow>,
}

#[derive(Debug, Clone, Default)]
pub struct RequestMetadataOptions {
    pub client_type: u8,
    pub language_code: Option<String>,
    pub interface_language_code: Option<String>,
    pub client_version: Option<String>,
    pub client_instance_id: Option<String>,
    pub trigger_type: Option<u64>,
    pub ui_source: Option<u64>,
    pub client_function_capabilities: bool,
    pub subscription_tier_capability: bool,
    pub image_generation_capabilities: bool,
    pub extra_capabilities: Vec<u64>,
}

#[derive(Debug, Clone)]
pub struct NativeAttachment {
    pub blob_id: String,
    pub mime_type: String,
}

#[derive(Debug, Clone)]
pub struct TurnWireOptions {
    pub user_text: String,
    pub system_text: Option<String>,
    pub images: Vec<NativeAttachment>,
    pub mode_category: u8,
    pub thinking_level: u8,
    pub temporary_chat: bool,
    pub allow_native_tools: bool,
    pub image_generation: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedGenerateFrame {
    pub response_id: Option<String>,
    pub text: Option<String>,
    /// Decoded thought/reasoning text fragments carried by ROBIN `ModelResponse` (`G-04`).
    pub thoughts: Vec<String>,
    pub completed: bool,
    pub candidate_finished: bool,
    pub fallback: Option<u64>,
    pub attribution: Option<String>,
    pub downgrade_reason: Option<u64>,
    pub resolved_mode_category: Option<u64>,
    pub thinking_level: Option<u64>,
    pub generated_image_urls: Vec<String>,
}

#[must_use]
pub fn attachment_extension_for_mime(mime: &str) -> Option<&'static str> {
    match mime {
        "image/png" => Some("png"),
        "image/jpeg" => Some("jpg"),
        "image/webp" => Some("webp"),
        "image/gif" => Some("gif"),
        "application/pdf" => Some("pdf"),
        "audio/mpeg" => Some("mp3"),
        "audio/wav" => Some("wav"),
        "audio/mp4" => Some("m4a"),
        "audio/aac" => Some("aac"),
        "audio/ogg" => Some("ogg"),
        "audio/flac" => Some("flac"),
        "audio/webm" | "video/webm" => Some("webm"),
        "video/mp4" => Some("mp4"),
        "video/quicktime" => Some("mov"),
        "video/mpeg" => Some("mpeg"),
        _ => None,
    }
}

#[must_use]
pub fn attachment_kind_for_mime(mime: &str) -> Option<&'static str> {
    attachment_extension_for_mime(mime)?;
    if mime.starts_with("image/") {
        Some("image")
    } else if mime == "application/pdf" {
        Some("document")
    } else if mime.starts_with("audio/") {
        Some("audio")
    } else if mime.starts_with("video/") {
        Some("video")
    } else {
        None
    }
}

pub fn build_request_metadata(opts: &RequestMetadataOptions) -> Result<Vec<u8>, ProtoError> {
    let mut out = Vec::new();
    if let Some(trigger) = opts.trigger_type {
        let inner = varint_field(1, trigger)?;
        out.extend_from_slice(&length_delimited(1, &inner)?);
    }
    if let Some(ref lang) = opts.interface_language_code {
        let inner = length_delimited(1, lang.as_bytes())?;
        out.extend_from_slice(&length_delimited(2, &inner)?);
    }
    if let Some(ref ver) = opts.client_version {
        let inner = length_delimited(1, ver.as_bytes())?;
        out.extend_from_slice(&length_delimited(3, &inner)?);
    }
    out.extend_from_slice(&varint_field(4, u64::from(opts.client_type))?);
    if let Some(ref lang) = opts.language_code {
        out.extend_from_slice(&length_delimited(7, lang.as_bytes())?);
    }
    if let Some(ui) = opts.ui_source {
        out.extend_from_slice(&varint_field(5, ui)?);
    }
    let mut caps = Vec::new();
    if opts.image_generation_capabilities {
        caps.extend_from_slice(&IMAGE_GENERATION_CAPABILITIES);
    }
    if opts.subscription_tier_capability {
        caps.push(529);
    }
    if opts.client_function_capabilities {
        caps.extend_from_slice(&[668, 669]);
    }
    for &cap in &opts.extra_capabilities {
        if !caps.contains(&cap) {
            caps.push(cap);
        }
    }
    if !caps.is_empty() {
        let mut packed = Vec::new();
        for cap in caps {
            packed.extend_from_slice(&encode_varint(cap));
        }
        let inner = length_delimited(2, &packed)?;
        out.extend_from_slice(&length_delimited(6, &inner)?);
    }
    if let Some(ref instance_id) = opts.client_instance_id {
        out.extend_from_slice(&length_delimited(23, instance_id.as_bytes())?);
    }
    Ok(out)
}

/// Constructs an inner `ClientGenerateRequest` protobuf payload.
pub fn build_client_generate(
    opts: &TurnWireOptions,
    metadata: &RequestMetadataOptions,
) -> Result<Vec<u8>, ProtoError> {
    if opts.images.len() > MAX_NATIVE_IMAGE_ATTACHMENTS {
        return Err(ProtoError::new("Invalid native images"));
    }
    let mut query = length_delimited(1, opts.user_text.as_bytes())?;
    for (idx, img) in opts.images.iter().enumerate() {
        if img.blob_id.is_empty()
            || img.blob_id.len() > 4096
            || img.blob_id.bytes().any(|b| b <= 0x20 || b == 0x7f)
        {
            return Err(ProtoError::new("Invalid native attachment blob_id"));
        }
        let ext = attachment_extension_for_mime(&img.mime_type)
            .ok_or_else(|| ProtoError::new("Invalid native image"))?;
        let kind = attachment_kind_for_mime(&img.mime_type)
            .ok_or_else(|| ProtoError::new("Invalid native image"))?;
        let file_type: u64 = if img.mime_type == "application/pdf" {
            11
        } else {
            1
        };
        let mut blob = length_delimited(1, img.blob_id.as_bytes())?;
        blob.extend_from_slice(&varint_field(2, file_type)?);
        blob.extend_from_slice(&length_delimited(3, img.mime_type.as_bytes())?);
        blob.extend_from_slice(&varint_field(4, 1)?);
        let mut att = length_delimited(1, &blob)?;
        att.extend_from_slice(&length_delimited(
            2,
            format!("{kind}-{}.{ext}", idx + 1).as_bytes(),
        )?);
        query.extend_from_slice(&length_delimited(3, &att)?);
    }

    let mut out = length_delimited(1, &query)?;
    out.extend_from_slice(&varint_field(5, 1)?);
    if opts.image_generation {
        out.extend_from_slice(&length_delimited(8, &varint_field(1, 1)?)?);
    }
    out.extend_from_slice(&length_delimited(13, &build_request_metadata(metadata)?)?);
    out.extend_from_slice(&varint_field(15, u64::from(!opts.allow_native_tools))?);
    if let Some(ref sys) = opts.system_text {
        out.extend_from_slice(&length_delimited(
            29,
            &length_delimited(4, sys.as_bytes())?,
        )?);
    }
    if opts.temporary_chat {
        out.extend_from_slice(&varint_field(31, 1)?);
    }
    out.extend_from_slice(&varint_field(55, 0)?);
    out.extend_from_slice(&varint_field(56, 0)?);
    if out.len() > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds budget"));
    }
    Ok(out)
}

/// Builds the complete 3-frame gRPC `ProcessQuery` request payload.
pub fn build_turn_wire(opts: &TurnWireOptions) -> Result<Vec<u8>, ProtoError> {
    let instance_id = format!(
        "{}-{}-{}-{}-{}",
        random_hex(4),
        random_hex(2),
        random_hex(2),
        random_hex(2),
        random_hex(6)
    );
    build_turn_wire_with_instance_id(opts, &instance_id)
}

/// Deterministic variant of [`build_turn_wire`] accepting an explicit `client_instance_id` for testing.
pub fn build_turn_wire_with_instance_id(
    opts: &TurnWireOptions,
    client_instance_id: &str,
) -> Result<Vec<u8>, ProtoError> {
    let metadata = RequestMetadataOptions {
        client_type: 21,
        language_code: Some("en".into()),
        interface_language_code: Some("en".into()),
        client_version: Some(NATIVE_VERSION.into()),
        client_instance_id: Some(client_instance_id.to_string()),
        trigger_type: Some(1),
        ui_source: Some(1),
        image_generation_capabilities: opts.image_generation,
        ..Default::default()
    };

    let mut template = if !opts.image_generation && opts.user_text.len() > 8192 {
        let mut slim = opts.clone();
        slim.user_text.clear();
        build_client_generate(&slim, &metadata)?
    } else {
        build_client_generate(opts, &metadata)?
    };
    template.extend_from_slice(&varint_field(47, u64::from(opts.mode_category))?);
    template.extend_from_slice(&varint_field(48, u64::from(opts.thinking_level))?);

    let mut initial_inner = length_delimited(1, &build_request_metadata(&metadata)?)?;
    initial_inner.extend_from_slice(&length_delimited(1001, &length_delimited(1, &template)?)?);
    initial_inner.extend_from_slice(&length_delimited(1004, &[])?);

    let mut frame1_body = varint_field(1, 1)?;
    frame1_body.extend_from_slice(&length_delimited(1000, &initial_inner)?);

    // Frame 2 carries the full prompt (`1=1, 1007={1=user_text}`). Write it directly into
    // the final wire buffer in one pass instead of copying multi-MiB prompts 5 times.
    let user_bytes = opts.user_text.as_bytes();
    if user_bytes.len() > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds budget"));
    }
    let inner1_tag = (1u64 << 3) | 2;
    let inner1_len =
        varint_len(inner1_tag) + varint_len(user_bytes.len() as u64) + user_bytes.len();
    if inner1_len > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds budget"));
    }
    let f1007_tag = (1007u64 << 3) | 2;
    let f1007_len = varint_len(f1007_tag) + varint_len(inner1_len as u64) + inner1_len;
    if f1007_len > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds budget"));
    }
    let frame2_body_len = 2 + f1007_len; // varint_field(1, 1) is 2 bytes: [0x08, 0x01]
    if frame2_body_len > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds budget"));
    }

    let mut frame3_body = varint_field(1, 1)?;
    frame3_body.extend_from_slice(&length_delimited(1007, &length_delimited(2, &[])?)?);

    let total = (5 + frame1_body.len()) + (5 + frame2_body_len) + (5 + frame3_body.len());
    if total > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds budget"));
    }
    let mut wire = Vec::with_capacity(total);
    push_grpc_frame(&mut wire, &frame1_body)?;

    let f2_u32 =
        u32::try_from(frame2_body_len).map_err(|_| ProtoError::new("Message exceeds budget"))?;
    wire.push(0);
    wire.extend_from_slice(&f2_u32.to_be_bytes());
    wire.extend_from_slice(&[0x08, 0x01]);
    push_varint(&mut wire, f1007_tag);
    push_varint(&mut wire, inner1_len as u64);
    push_varint(&mut wire, inner1_tag);
    push_varint(&mut wire, user_bytes.len() as u64);
    wire.extend_from_slice(user_bytes);

    push_grpc_frame(&mut wire, &frame3_body)?;
    Ok(wire)
}

/// Decodes a single outer `ProcessQuery` gRPC frame (`outer.1003.1` -> `ClientGenerateResponse`).
/// Returns `Ok(None)` for non-generate extension frames (e.g., continuation handles).
pub fn decode_process_query_frame(
    bytes: &[u8],
) -> Result<Option<DecodedGenerateFrame>, ProtoError> {
    let outer = parse(bytes)?;
    let Some(wrapper) = outer.iter().find(|f| f.number == 1003 && f.wire == 2) else {
        return Ok(None);
    };
    let wrapper_fields = parse(wrapper.payload)?;
    let has_done_marker = wrapper_fields.iter().any(|f| f.number == 2 && f.wire == 2);
    let Some(client) = wrapper_fields.iter().find(|f| f.number == 1 && f.wire == 2) else {
        if has_done_marker {
            return Ok(Some(DecodedGenerateFrame {
                completed: true,
                ..Default::default()
            }));
        }
        return Ok(None);
    };
    let fields = parse(client.payload)?;
    let mut out = DecodedGenerateFrame {
        completed: has_done_marker || decode_scalar_from_fields(&fields, 9)? == Some(1),
        candidate_finished: false,
        fallback: decode_scalar_from_fields(&fields, 11)?,
        attribution: fields
            .iter()
            .find(|f| f.number == 30 && f.wire == 2)
            .and_then(|f| std::str::from_utf8(f.payload).ok())
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        downgrade_reason: decode_scalar_from_fields(&fields, 31)?,
        resolved_mode_category: decode_scalar_from_fields(&fields, 41)?,
        thinking_level: decode_scalar_from_fields(&fields, 42)?,
        ..Default::default()
    };

    // Live ROBIN models emit thought summaries in `ClientGenerateResponse.6` (streaming status)
    // and `ClientGenerateResponse.8` (final status) matching the benign thought-summary schema
    // (`{1: label_utf8, 6: {1: label_utf8}}`), in addition to `ModelResponse.37`.
    for sf in fields
        .iter()
        .filter(|f| matches!(f.number, 6 | 8) && f.wire == 2)
    {
        if let Ok(sub) = parse(sf.payload)
            && is_thought_summary_status(&sub)
            && let Some(label) = sub.iter().find(|f| f.number == 1 && f.wire == 2)
            && let Ok(text) = std::str::from_utf8(label.payload)
            && !out.thoughts.iter().any(|existing| existing == text)
        {
            out.thoughts.push(text.to_string());
        }
    }

    for model in fields.iter().filter(|f| f.number == 1 && f.wire == 2) {
        let model_fields = parse(model.payload)?;
        if out.response_id.is_none()
            && let Some(rid) = model_fields.iter().find(|f| f.number == 1 && f.wire == 2)
        {
            out.response_id = std::str::from_utf8(rid.payload).ok().map(str::to_string);
        }
        if decode_scalar_from_fields(&model_fields, 19).ok().flatten() == Some(2) {
            out.candidate_finished = true;
        }
        if out.text.is_none()
            && let Some(disp) = model_fields.iter().find(|f| f.number == 2 && f.wire == 2)
            && let Ok(disp_fields) = parse(disp.payload)
            && let Some(txt) = disp_fields.iter().find(|f| f.number == 1 && f.wire == 2)
            && let Ok(s) = std::str::from_utf8(txt.payload)
            && !s.is_empty()
        {
            out.text = Some(s.to_string());
        }
        if out.text.is_none()
            && let Some(plain) = model_fields.iter().find(|f| f.number == 7 && f.wire == 2)
            && let Ok(txt) = std::str::from_utf8(plain.payload)
            && !txt.is_empty()
        {
            out.text = Some(txt.to_string());
        }
        // G-04: decode ROBIN thought summary / reasoning text (`ModelResponse.37`, direct UTF-8 or nested sub-fields 1/2).
        for th in model_fields
            .iter()
            .filter(|f| f.number == 37 && f.wire == 2)
        {
            extract_thought_field(th.payload, &mut out.thoughts);
        }
        // Extract generated image URLs: ModelResponse.5 -> Node.1 -> ImageBlock.21 -> GeneratedImage.1 -> url(1)
        for tree in model_fields.iter().filter(|f| f.number == 5 && f.wire == 2) {
            if let Ok(tf) = parse(tree.payload) {
                for node in tf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                    if let Ok(nf) = parse(node.payload) {
                        for block in nf.iter().filter(|f| f.number == 21 && f.wire == 2) {
                            if let Ok(bf) = parse(block.payload) {
                                for img in bf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                                    if let Ok(img_f) = parse(img.payload)
                                        && let Some(u) =
                                            img_f.iter().find(|f| f.number == 1 && f.wire == 2)
                                        && let Ok(url_str) = std::str::from_utf8(u.payload)
                                        && !url_str.is_empty()
                                        && !out.generated_image_urls.iter().any(|x| x == url_str)
                                    {
                                        out.generated_image_urls.push(url_str.to_string());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(Some(out))
}

fn extract_thought_field(payload: &[u8], out: &mut Vec<String>) {
    // Prefer nested protobuf thought message (`f1` = text/header, `f2` = body) when parseable
    // with string fields (tolerating sibling metadata fields with any field number),
    // falling back to direct printable UTF-8 text.
    if let Ok(sub) = parse(payload)
        && !sub.is_empty()
        && sub.iter().all(|f| matches!(f.wire, 0 | 1 | 2 | 5))
    {
        let mut extracted_any = false;
        for f in &sub {
            if f.wire == 2
                && matches!(f.number, 1 | 2)
                && let Ok(s) = std::str::from_utf8(f.payload)
                && !s.trim().is_empty()
                && !s
                    .chars()
                    .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
            {
                if !out.iter().any(|existing| existing == s) {
                    out.push(s.to_string());
                }
                extracted_any = true;
            }
        }
        if extracted_any {
            return;
        }
    }
    if let Ok(s) = std::str::from_utf8(payload)
        && !s.trim().is_empty()
        && !s
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
        && !out.iter().any(|existing| existing == s)
    {
        out.push(s.to_string());
    }
}

/// Frames a single protobuf payload into a 5-byte uncompressed gRPC message header + body.
pub fn encode_grpc_frame(payload: &[u8]) -> Result<Vec<u8>, ProtoError> {
    if payload.len() > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds 16 MiB"));
    }
    let len =
        u32::try_from(payload.len()).map_err(|_| ProtoError::new("Message exceeds 16 MiB"))?;
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(0);
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Decodes sequential uncompressed gRPC frames from a buffered byte stream.
pub fn decode_grpc_frames(buf: &mut Vec<u8>) -> Result<Vec<Vec<u8>>, ProtoError> {
    let mut frames = Vec::new();
    let mut offset = 0usize;
    while let Some(&[compressed, l0, l1, l2, l3, ref rest @ ..]) = buf.get(offset..) {
        if compressed != 0 {
            return Err(ProtoError::new("Compressed gRPC frames are unsupported"));
        }
        let len = u32::from_be_bytes([l0, l1, l2, l3]) as usize;
        if len > MAX_MESSAGE_BYTES {
            return Err(ProtoError::new("Oversized gRPC frame"));
        }
        let Some(body) = rest.get(..len) else {
            break;
        };
        frames.push(body.to_vec());
        offset += 5 + len;
    }
    if offset > 0 {
        buf.drain(..offset);
    }
    Ok(frames)
}

/// Zero-memmove streaming gRPC frame decoder over a [`BytesMut`] buffer.
pub fn decode_grpc_frames_bytes(buf: &mut BytesMut) -> Result<Vec<Bytes>, ProtoError> {
    let mut frames = Vec::new();
    while let Some(&[compressed, l0, l1, l2, l3, ..]) = buf.get(..) {
        if compressed != 0 {
            return Err(ProtoError::new("Compressed gRPC frames are unsupported"));
        }
        let len = u32::from_be_bytes([l0, l1, l2, l3]) as usize;
        if len > MAX_MESSAGE_BYTES {
            return Err(ProtoError::new("Oversized gRPC frame"));
        }
        if buf.len() < 5 + len {
            break;
        }
        buf.advance(5);
        frames.push(buf.split_to(len).freeze());
    }
    Ok(frames)
}

fn decode_scalar_from_fields(
    fields: &[crate::wire::protobuf::WireField<'_>],
    number: u32,
) -> Result<Option<u64>, ProtoError> {
    let mut found = None;
    for f in fields {
        if f.number == number {
            if found.is_some() {
                return Err(ProtoError::new(format!("Duplicate scalar {number}")));
            }
            found = Some(f);
        }
    }
    let Some(first) = found else {
        return Ok(None);
    };
    if first.wire != 0 {
        return Err(ProtoError::new(format!(
            "Invalid scalar wire type {number}"
        )));
    }
    let (v, _) = read_varint(first.payload, 0)?;
    Ok(Some(v))
}

pub fn decode_scalar_field(data: &[u8], number: u32) -> Result<Option<u64>, ProtoError> {
    let fields = parse(data)?;
    decode_scalar_from_fields(&fields, number)
}

/// Builds a gRPC `GetUserStatus` request payload (requesting capability `529` for subscription tier).
pub fn build_user_status_wire() -> Result<Vec<u8>, ProtoError> {
    let meta = build_request_metadata(&RequestMetadataOptions {
        client_type: 21,
        language_code: Some("en".into()),
        interface_language_code: Some("en".into()),
        ui_source: Some(1),
        subscription_tier_capability: true,
        ..Default::default()
    })?;
    let body = length_delimited(1, &meta)?;
    encode_grpc_frame(&body)
}

/// Builds a gRPC `GetUsageInfo` request payload (empty framed protobuf).
pub fn build_usage_info_wire() -> Result<Vec<u8>, ProtoError> {
    encode_grpc_frame(&[])
}

fn native_tier_name(code: u64) -> Option<&'static str> {
    match code {
        0 => Some("TIER_UNSPECIFIED"),
        1 => Some("BASIC_USER"),
        2 => Some("TIER1"),
        3 => Some("TIER2"),
        4 => Some("LITE_USER"),
        5 => Some("TIER_NEON"),
        _ => None,
    }
}

fn map_plan_tier(code: u64, policy: Option<&str>) -> String {
    if let Some(p) = policy {
        let lc = p.to_ascii_lowercase();
        if lc.contains("ultra") && lc.contains("neon") && matches!(code, 0 | 3 | 5) {
            return "ultra_neon".into();
        }
    }
    match code {
        1 => return "free".into(),
        2 => return "pro".into(),
        3 => return "ultra".into(),
        4 => return "plus".into(),
        5 => return "ultra_neon".into(),
        _ => {}
    }
    if let Some(p) = policy {
        let lc = p.to_ascii_lowercase();
        if lc.contains("ultra") && lc.contains("neon") {
            return "ultra_neon".into();
        }
        if lc.contains("ultra") {
            return "ultra".into();
        }
        if lc.contains("pro") {
            return "pro".into();
        }
        if lc.contains("plus") {
            return "plus".into();
        }
    }
    "unknown".into()
}

/// Decodes a `GetUserStatus` protobuf response into the normalized subscription tier.
pub fn decode_user_status(bytes: &[u8]) -> Result<DecodedSubscription, ProtoError> {
    let fields = parse(bytes)?;
    let tier_code = decode_scalar_from_fields(&fields, 21)?;
    let is_forced = decode_scalar_from_fields(&fields, 29)?.is_some_and(|v| v != 0);
    let mut policy = None;
    for f in fields.iter().filter(|f| f.number == 34 && f.wire == 2) {
        if let Ok(sub) = parse(f.payload)
            && let Some(p) = sub.iter().find(|sf| sf.number == 1 && sf.wire == 2)
            && let Ok(s) = std::str::from_utf8(p.payload)
            && !s.is_empty()
        {
            policy = Some(s.to_string());
            break;
        }
    }
    let code = tier_code.unwrap_or(0);
    let tier = map_plan_tier(code, policy.as_deref());
    Ok(DecodedSubscription {
        tier,
        policy,
        native_tier: tier_code,
        native_tier_name: tier_code.and_then(native_tier_name),
        is_forced,
    })
}

/// Decodes a `GetUsageInfo` protobuf response into live usage percentage & refresh-window rows.
pub fn decode_usage_info(bytes: &[u8]) -> Result<DecodedUsageInfo, ProtoError> {
    let fields = parse(bytes)?;
    let plan_tier = decode_scalar_from_fields(&fields, 2)?
        .map(|code| map_plan_tier(code, None))
        .filter(|t| t != "unknown");
    let mut rows = Vec::new();
    for entry in fields.iter().filter(|f| f.number == 3 && f.wire == 2) {
        let Ok(ef) = parse(entry.payload) else {
            continue;
        };
        let Some(window) = ef.iter().find(|f| f.number == 2 && f.wire == 2) else {
            continue;
        };
        let Ok(wf) = parse(window.payload) else {
            continue;
        };
        let label = wf
            .iter()
            .find(|f| f.number == 3 && f.wire == 2)
            .and_then(|f| std::str::from_utf8(f.payload).ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let used_frac = wf
            .iter()
            .filter(|f| f.number == 2 && f.wire == 5)
            .find_map(|f| <[u8; 4]>::try_from(f.payload).ok())
            .map(|arr| f64::from(f32::from_le_bytes(arr)))
            .filter(|v| v.is_finite() && *v >= 0.0);
        let refresh_secs = wf
            .iter()
            .find(|f| f.number == 1 && f.wire == 2)
            .and_then(|f| parse(f.payload).ok())
            .and_then(|tf| decode_scalar_from_fields(&tf, 1).ok().flatten());
        let remaining = decode_scalar_from_fields(&wf, 5).ok().flatten();
        let max_units = decode_scalar_from_fields(&wf, 6).ok().flatten();
        if let (Some(label), Some(frac)) = (label, used_frac) {
            let pct = ((frac * 1000.0).round() / 10.0).clamp(0.0, 100.0);
            rows.push(DecodedUsageRow {
                label,
                used_percent: pct,
                window_refresh_secs: refresh_secs,
                remaining,
                max_units,
            });
        }
    }
    rows.sort_by_key(|r| match r.label.to_ascii_lowercase().as_str() {
        "current usage" => 0u8,
        "weekly limit" => 1u8,
        _ => 2u8,
    });
    Ok(DecodedUsageInfo { plan_tier, rows })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_3frame_turn_wire_and_decodes_response_frame() {
        let mut wire = build_turn_wire(&TurnWireOptions {
            user_text: "Hello Gemini".into(),
            system_text: Some("Be brief".into()),
            images: Vec::new(),
            mode_category: 3,
            thinking_level: 2,
            temporary_chat: true,
            allow_native_tools: false,
            image_generation: false,
        })
        .unwrap();
        let req_frames = decode_grpc_frames(&mut wire).unwrap();
        assert_eq!(req_frames.len(), 3);

        // Construct a synthetic outer.1003.1 ClientGenerateResponse frame
        let display = length_delimited(1, b"OK from Gemini").unwrap();
        let mut model = length_delimited(1, b"resp_1").unwrap();
        model.extend_from_slice(&length_delimited(2, &display).unwrap());
        let mut client = length_delimited(1, &model).unwrap();
        client.extend_from_slice(&varint_field(9, 1).unwrap());
        client.extend_from_slice(&varint_field(41, 3).unwrap());
        client.extend_from_slice(&varint_field(42, 2).unwrap());
        let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();

        let decoded = decode_process_query_frame(&outer).unwrap().unwrap();
        assert_eq!(decoded.text.as_deref(), Some("OK from Gemini"));
        assert!(decoded.completed);
        assert_eq!(decoded.resolved_mode_category, Some(3));
        assert_eq!(decoded.thinking_level, Some(2));
    }

    #[test]
    fn decodes_done_marker_candidate_finish_subscription_and_usage() {
        // Explicit f1003.f2 = empty stream-completion frame (0xda 0x3e 0x02 0x12 0x00)
        let done_frame = length_delimited(1003, &length_delimited(2, &[]).unwrap()).unwrap();
        let done = decode_process_query_frame(&done_frame).unwrap().unwrap();
        assert!(done.completed);
        assert!(done.text.is_none());

        // Candidate finished (f19 == 2) with f7 plain text fallback
        let mut model = length_delimited(1, b"rc_1").unwrap();
        model.extend_from_slice(&length_delimited(7, b"Streamed text").unwrap());
        model.extend_from_slice(&varint_field(19, 2).unwrap());
        let client = length_delimited(1, &model).unwrap();
        let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
        let dec = decode_process_query_frame(&outer).unwrap().unwrap();
        assert_eq!(dec.text.as_deref(), Some("Streamed text"));
        assert!(dec.candidate_finished);

        // GetUserStatus -> ultra_neon
        let mut status_msg = varint_field(21, 3).unwrap();
        status_msg.extend_from_slice(
            &length_delimited(
                34,
                &length_delimited(1, b"neon_launch_ultra_mode_quota_ultra_policy").unwrap(),
            )
            .unwrap(),
        );
        let sub = decode_user_status(&status_msg).unwrap();
        assert_eq!(sub.tier, "ultra_neon");

        // GetUsageInfo -> sorted Current usage then Weekly limit
        let mut win_weekly = length_delimited(1, &varint_field(1, 1_797_464_212).unwrap()).unwrap();
        win_weekly.push((2 << 3) | 5);
        win_weekly.extend_from_slice(&0.004_f32.to_le_bytes());
        win_weekly.extend_from_slice(&length_delimited(3, b"Weekly limit").unwrap());
        win_weekly.extend_from_slice(&varint_field(5, 964_155).unwrap());
        win_weekly.extend_from_slice(&varint_field(6, 967_680).unwrap());

        let mut win_cur = length_delimited(1, &varint_field(1, 1_797_320_212).unwrap()).unwrap();
        win_cur.push((2 << 3) | 5);
        win_cur.extend_from_slice(&0.05_f32.to_le_bytes());
        win_cur.extend_from_slice(&length_delimited(3, b"Current usage").unwrap());
        win_cur.extend_from_slice(&varint_field(5, 45_695).unwrap());
        win_cur.extend_from_slice(&varint_field(6, 48_000).unwrap());

        let mut usage_msg = varint_field(2, 3).unwrap();
        usage_msg.extend_from_slice(
            &length_delimited(3, &length_delimited(2, &win_weekly).unwrap()).unwrap(),
        );
        usage_msg.extend_from_slice(
            &length_delimited(3, &length_delimited(2, &win_cur).unwrap()).unwrap(),
        );
        let usage = decode_usage_info(&usage_msg).unwrap();
        assert_eq!(usage.plan_tier.as_deref(), Some("ultra"));
        assert_eq!(usage.rows.len(), 2);
        assert_eq!(usage.rows[0].label, "Current usage");
        assert!((usage.rows[0].used_percent - 5.0).abs() < 0.01);
        assert_eq!(usage.rows[1].label, "Weekly limit");
        assert!((usage.rows[1].used_percent - 0.4).abs() < 0.01);
    }

    #[test]
    fn encodes_slim_frame1_over_8kib_and_decodes_downgrade_and_mode_fields() {
        let big_prompt = "x".repeat(9_000);
        let mut wire = build_turn_wire_with_instance_id(
            &TurnWireOptions {
                user_text: big_prompt,
                system_text: None,
                images: Vec::new(),
                mode_category: 3,
                thinking_level: 2,
                temporary_chat: true,
                allow_native_tools: false,
                image_generation: false,
            },
            "11111111-2222-3333-4444-555555555555",
        )
        .unwrap();
        let frames = decode_grpc_frames(&mut wire).unwrap();
        assert_eq!(frames.len(), 3);
        assert!(
            frames[0].len() < 512,
            "Frame 1 should omit duplicate >8KiB prompt"
        );
        assert!(
            frames[1].len() > 9_000,
            "Frame 2 must carry the full prompt"
        );

        // Downgrade reason 8 + resolved mode 1 on a 4 Neon (mode 3) request
        let mut model = length_delimited(1, b"rc_dg").unwrap();
        model.extend_from_slice(&length_delimited(7, b"Fallback answer").unwrap());
        let mut client = length_delimited(1, &model).unwrap();
        client.extend_from_slice(&varint_field(11, 1).unwrap());
        client.extend_from_slice(&varint_field(31, 8).unwrap());
        client.extend_from_slice(&varint_field(41, 1).unwrap());
        client.extend_from_slice(&varint_field(42, 0).unwrap());
        let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
        let decoded = decode_process_query_frame(&outer).unwrap().unwrap();
        assert_eq!(decoded.fallback, Some(1));
        assert_eq!(decoded.downgrade_reason, Some(8));
        assert_eq!(decoded.resolved_mode_category, Some(1));
        assert_eq!(decoded.thinking_level, Some(0));
    }

    #[test]
    fn grpc_frame_decoder_buffers_partial_frames_and_rejects_bad_headers() {
        // A short header or a partial body stays buffered for the next read.
        for partial in [vec![0, 0, 0, 0], vec![0, 0, 0, 0, 3, 1, 2]] {
            let mut buf = partial.clone();
            assert_eq!(decode_grpc_frames(&mut buf), Ok(Vec::new()));
            assert_eq!(buf, partial);
        }
        let mut compressed = vec![1, 0, 0, 0, 0];
        assert_eq!(
            decode_grpc_frames(&mut compressed),
            Err(ProtoError::new("Compressed gRPC frames are unsupported"))
        );
        let mut oversized = vec![0];
        oversized.extend_from_slice(&u32::try_from(MAX_MESSAGE_BYTES + 1).unwrap().to_be_bytes());
        assert_eq!(
            decode_grpc_frames(&mut oversized),
            Err(ProtoError::new("Oversized gRPC frame"))
        );
        let mut stream = encode_grpc_frame(b"ab").unwrap();
        stream.extend_from_slice(&encode_grpc_frame(b"").unwrap());
        stream.extend_from_slice(&[0, 0, 0, 0, 2, 9]);
        assert_eq!(
            decode_grpc_frames(&mut stream),
            Ok(vec![b"ab".to_vec(), Vec::new()])
        );
        assert_eq!(stream, [0, 0, 0, 0, 2, 9]);
    }
}
