//! ROBIN HTTP/2 protobuf wire builders and decoders for native media generation:
//! Nano Banana images/I2I, Lyria 3.5 music, Veo video & animated GIFs,
//! `GetConversationTurn`, and `DeleteConversation`.

use crate::gateway::state::random_hex;
use crate::wire::protobuf::{
    MAX_MESSAGE_BYTES, ProtoError, WireField, encode_varint, length_delimited, parse, read_varint,
    varint_field,
};
use crate::wire::robin::{
    IMAGE_GENERATION_CAPABILITIES, MAX_NATIVE_IMAGE_ATTACHMENTS, MUSIC_GENERATION_CAPABILITIES,
    NATIVE_VERSION, NativeAttachment, RequestMetadataOptions, VIDEO_GENERATION_CAPABILITIES,
    attachment_extension_for_mime, attachment_kind_for_mime, build_request_metadata,
    encode_grpc_frame,
};
pub use crate::wire::robin_video::{
    DecodedGeneratedGif, DecodedGeneratedVideo, DecodedVideoError, DecodedVideoState,
    TurnIdentifiers, decode_conversation_turn_videos_detailed, decode_generated_videos_detailed,
    extract_turn_identifiers_strict, inspect_unexpected_video_tools,
};

pub const FEATURE_MODE_MUSIC_GENERATION: u64 = 21;
pub const MUSIC_DESKTOP_CAPABILITIES: [u64; 2] = [362, 373];
pub const VIDEO_AUTO_MODEL_ID: &str = "8c46e95b1a07cecc";
pub const VIDEO_COMPANION_LANDSCAPE: u64 = 16;
pub const VIDEO_COMPANION_PORTRAIT: u64 = 17;
pub const VIDEO_COMPANION_GIF: u64 = 66;
pub const MAX_CONVERSATION_ID_BYTES: usize = 256;

/// Generates a random UUID-like `clientInstanceId` string for ROBIN metadata.
#[must_use]
pub fn new_client_instance_id() -> String {
    format!(
        "{}-{}-{}-{}-{}",
        random_hex(4),
        random_hex(2),
        random_hex(2),
        random_hex(2),
        random_hex(6)
    )
}

/// Validates a ROBIN `conversationId` or `requestId` (`1..=256` bytes, no whitespace/control chars).
#[must_use]
pub fn is_valid_conversation_id(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= MAX_CONVERSATION_ID_BYTES
        && !raw.bytes().any(|b| b <= 0x20 || b == 0x7f)
}

fn encode_packed_varints(values: &[u64]) -> Vec<u8> {
    let mut out = Vec::new();
    for &v in values {
        out.extend_from_slice(&encode_varint(v));
    }
    out
}

fn encode_attachments(images: &[NativeAttachment]) -> Result<Vec<u8>, ProtoError> {
    if images.len() > MAX_NATIVE_IMAGE_ATTACHMENTS {
        return Err(ProtoError::new("Invalid native attachments"));
    }
    let mut out = Vec::new();
    for (idx, img) in images.iter().enumerate() {
        if img.blob_id.is_empty()
            || img.blob_id.len() > 4096
            || img.blob_id.bytes().any(|b| b <= 0x20 || b == 0x7f)
        {
            return Err(ProtoError::new("Invalid native attachment blob_id"));
        }
        let ext = attachment_extension_for_mime(&img.mime_type)
            .ok_or_else(|| ProtoError::new("Invalid native attachment mime"))?;
        let kind = attachment_kind_for_mime(&img.mime_type)
            .ok_or_else(|| ProtoError::new("Invalid native attachment kind"))?;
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
        out.extend_from_slice(&length_delimited(3, &att)?);
    }
    Ok(out)
}

fn wrap_three_frames(
    metadata_bytes: &[u8],
    prompt: &str,
    client_gen: &[u8],
    mode_category: Option<u8>,
    thinking_level: Option<u8>,
    extra_template_fields: &[u8],
) -> Result<Vec<u8>, ProtoError> {
    let mut template = client_gen.to_vec();
    if let Some(m) = mode_category {
        template.extend_from_slice(&varint_field(47, u64::from(m))?);
    }
    if let Some(t) = thinking_level {
        template.extend_from_slice(&varint_field(48, u64::from(t))?);
    }
    template.extend_from_slice(extra_template_fields);
    if template.len() > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds budget"));
    }

    let mut initial_inner = length_delimited(1, metadata_bytes)?;
    initial_inner.extend_from_slice(&length_delimited(1001, &length_delimited(1, &template)?)?);
    initial_inner.extend_from_slice(&length_delimited(1004, &[])?);

    let mut frame1_body = varint_field(1, 1)?;
    frame1_body.extend_from_slice(&length_delimited(1000, &initial_inner)?);

    // 3-frame ProcessQuery wire framing:
    // Frame 2: [v(1, 1), m(1007, m(1, prompt_utf8))]
    // Frame 3: [v(1, 1), m(1007, m(2, []))]
    let mut frame2_body = varint_field(1, 1)?;
    frame2_body.extend_from_slice(&length_delimited(
        1007,
        &length_delimited(1, prompt.as_bytes())?,
    )?);

    let mut frame3_body = varint_field(1, 1)?;
    frame3_body.extend_from_slice(&length_delimited(1007, &length_delimited(2, &[])?)?);

    let f1 = encode_grpc_frame(&frame1_body)?;
    let f2 = encode_grpc_frame(&frame2_body)?;
    let f3 = encode_grpc_frame(&frame3_body)?;
    let total = f1.len().saturating_add(f2.len()).saturating_add(f3.len());
    if total > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Wire payload exceeds budget"));
    }
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&f1);
    out.extend_from_slice(&f2);
    out.extend_from_slice(&f3);
    Ok(out)
}

/// Wire parameters for Nano Banana image generation & reference-image editing.
#[derive(Debug, Clone)]
pub struct ImageGenWireOptions {
    pub prompt: String,
    pub images: Vec<NativeAttachment>,
    pub mode_category: Option<u8>,
    pub thinking_level: Option<u8>,
    pub smart_model_selection: bool,
    pub client_instance_id: Option<String>,
}

/// Builds a 3-frame `ProcessQuery` wire payload for Nano Banana image generation/editing.
pub fn build_image_generation_wire(opts: &ImageGenWireOptions) -> Result<Vec<u8>, ProtoError> {
    let instance_id = opts
        .client_instance_id
        .clone()
        .unwrap_or_else(new_client_instance_id);
    let meta = build_request_metadata(&RequestMetadataOptions {
        client_type: 21,
        language_code: Some("en".into()),
        interface_language_code: Some("en".into()),
        client_version: Some(NATIVE_VERSION.into()),
        client_instance_id: Some(instance_id),
        trigger_type: Some(1),
        ui_source: Some(1),
        extra_capabilities: IMAGE_GENERATION_CAPABILITIES.to_vec(),
        ..Default::default()
    })?;
    let mut query = length_delimited(1, opts.prompt.as_bytes())?;
    query.extend_from_slice(&encode_attachments(&opts.images)?);

    let mut client = length_delimited(1, &query)?;
    client.extend_from_slice(&varint_field(5, 1)?);
    client.extend_from_slice(&length_delimited(8, &varint_field(1, 1)?)?);
    client.extend_from_slice(&length_delimited(13, &meta)?);
    client.extend_from_slice(&varint_field(15, 0)?);
    client.extend_from_slice(&varint_field(31, 1)?);
    client.extend_from_slice(&varint_field(55, 0)?);
    client.extend_from_slice(&varint_field(56, u64::from(opts.smart_model_selection))?);

    wrap_three_frames(
        &meta,
        &opts.prompt,
        &client,
        opts.mode_category,
        opts.thinking_level,
        &[],
    )
}

/// Wire parameters for Lyria 3.5 music generation.
#[derive(Debug, Clone)]
pub struct MusicGenWireOptions {
    pub prompt: String,
    pub mode_category: Option<u8>,
    pub thinking_level: Option<u8>,
    pub smart_model_selection: bool,
    pub client_instance_id: Option<String>,
}

/// Builds a 3-frame `ProcessQuery` wire payload for Lyria 3.5 music generation.
pub fn build_music_generation_wire(opts: &MusicGenWireOptions) -> Result<Vec<u8>, ProtoError> {
    let instance_id = opts
        .client_instance_id
        .clone()
        .unwrap_or_else(new_client_instance_id);
    let meta = build_request_metadata(&RequestMetadataOptions {
        client_type: 21,
        language_code: Some("en".into()),
        interface_language_code: Some("en".into()),
        client_version: Some(NATIVE_VERSION.into()),
        client_instance_id: Some(instance_id),
        trigger_type: Some(1),
        ui_source: Some(1),
        extra_capabilities: MUSIC_GENERATION_CAPABILITIES.to_vec(),
        ..Default::default()
    })?;

    // Query.user_query_attached_context (5) -> media_gen_context (5) -> music_gen (3: empty)
    let media_gen_ctx = length_delimited(3, &[])?;
    let attached_ctx = length_delimited(5, &media_gen_ctx)?;
    let mut query = length_delimited(1, opts.prompt.as_bytes())?;
    query.extend_from_slice(&length_delimited(5, &attached_ctx)?);

    let mut client = length_delimited(1, &query)?;
    client.extend_from_slice(&varint_field(5, 1)?);
    client.extend_from_slice(&length_delimited(8, &varint_field(1, 1)?)?);
    client.extend_from_slice(&length_delimited(13, &meta)?);
    client.extend_from_slice(&varint_field(15, 0)?);
    client.extend_from_slice(&varint_field(26, FEATURE_MODE_MUSIC_GENERATION)?);
    client.extend_from_slice(&varint_field(31, 1)?);
    client.extend_from_slice(&varint_field(55, 0)?);
    client.extend_from_slice(&varint_field(56, u64::from(opts.smart_model_selection))?);

    // Field 51 (musicDesktopInfo) follows fields 47/48 in the template.
    let desktop_caps = length_delimited(7, &encode_packed_varints(&MUSIC_DESKTOP_CAPABILITIES))?;
    let desktop_wrapper = length_delimited(3, &desktop_caps)?;
    let extra_template = length_delimited(51, &desktop_wrapper)?;

    wrap_three_frames(
        &meta,
        &opts.prompt,
        &client,
        opts.mode_category,
        opts.thinking_level,
        &extra_template,
    )
}

/// Wire parameters for Veo video & animated GIF generation + I2V/R2V.
#[derive(Debug, Clone)]
pub struct VideoGenWireOptions {
    pub prompt: String,
    pub images: Vec<NativeAttachment>,
    pub aspect_ratio: String,
    pub format: String,
    pub client_instance_id: String,
}

/// Builds a 3-frame `ProcessQuery` wire payload for Veo video or animated GIF generation.
pub fn build_video_generation_wire(opts: &VideoGenWireOptions) -> Result<Vec<u8>, ProtoError> {
    let meta = build_request_metadata(&RequestMetadataOptions {
        client_type: 21,
        language_code: Some("en".into()),
        interface_language_code: Some("en".into()),
        client_version: Some(NATIVE_VERSION.into()),
        client_instance_id: Some(opts.client_instance_id.clone()),
        trigger_type: Some(1),
        ui_source: Some(1),
        extra_capabilities: VIDEO_GENERATION_CAPABILITIES.to_vec(),
        ..Default::default()
    })?;

    // MediaGenContext: video_gen (1: empty) + source (11: 3)
    let mut media_gen_ctx = length_delimited(1, &[])?;
    media_gen_ctx.extend_from_slice(&varint_field(11, 3)?);
    let attached_ctx = length_delimited(5, &media_gen_ctx)?;

    let mut query = length_delimited(1, opts.prompt.as_bytes())?;
    query.extend_from_slice(&encode_attachments(&opts.images)?);
    query.extend_from_slice(&length_delimited(5, &attached_ctx)?);

    let mut companion_ids = vec![if opts.aspect_ratio == "9:16" {
        VIDEO_COMPANION_PORTRAIT
    } else {
        VIDEO_COMPANION_LANDSCAPE
    }];
    if opts.format == "gif" {
        companion_ids.push(VIDEO_COMPANION_GIF);
    }
    let companion_sel = length_delimited(1, &encode_packed_varints(&companion_ids))?;

    let mut client = length_delimited(1, &query)?;
    client.extend_from_slice(&length_delimited(
        3,
        &length_delimited(2, VIDEO_AUTO_MODEL_ID.as_bytes())?,
    )?);
    client.extend_from_slice(&varint_field(5, 1)?);
    client.extend_from_slice(&length_delimited(8, &varint_field(1, 1)?)?);
    client.extend_from_slice(&length_delimited(13, &meta)?);
    client.extend_from_slice(&varint_field(15, 0)?);
    client.extend_from_slice(&varint_field(17, 2)?);
    client.extend_from_slice(&varint_field(18, 1)?);
    // Field 26 (feature_mode) and field 31 (temporary_chat) are deliberately OMITTED for Veo!
    client.extend_from_slice(&length_delimited(35, &companion_sel)?);
    client.extend_from_slice(&varint_field(55, 0)?);
    client.extend_from_slice(&varint_field(56, 1)?);

    wrap_three_frames(&meta, &opts.prompt, &client, Some(6), Some(1), &[])
}

/// Builds a gRPC `GetConversationTurn` request payload for Veo async polling.
pub fn build_get_conversation_turn_wire(
    conversation_id: &str,
    request_id: &str,
    response_id: Option<&str>,
    client_instance_id: &str,
) -> Result<Vec<u8>, ProtoError> {
    let meta = build_request_metadata(&RequestMetadataOptions {
        client_type: 21,
        language_code: Some("en".into()),
        interface_language_code: Some("en".into()),
        client_version: Some(NATIVE_VERSION.into()),
        client_instance_id: Some(client_instance_id.to_string()),
        trigger_type: Some(1),
        ui_source: Some(1),
        extra_capabilities: VIDEO_GENERATION_CAPABILITIES.to_vec(),
        ..Default::default()
    })?;
    let mut body = length_delimited(1, conversation_id.as_bytes())?;
    body.extend_from_slice(&length_delimited(2, request_id.as_bytes())?);
    if let Some(rid) = response_id.filter(|s| !s.is_empty()) {
        body.extend_from_slice(&length_delimited(3, rid.as_bytes())?);
    }
    body.extend_from_slice(&length_delimited(4, &varint_field(1, 1)?)?);
    body.extend_from_slice(&length_delimited(6, &meta)?);
    encode_grpc_frame(&body)
}

/// Builds a gRPC `DeleteConversation` request payload.
pub fn build_delete_conversation_wire(conversation_id: &str) -> Result<Vec<u8>, ProtoError> {
    if !is_valid_conversation_id(conversation_id) {
        return Err(ProtoError::new("Invalid conversation_id"));
    }
    let body = length_delimited(1, conversation_id.as_bytes())?;
    encode_grpc_frame(&body)
}

pub(crate) fn scalar_from_fields(fields: &[WireField<'_>], num: u32) -> Option<u64> {
    let f = fields.iter().find(|f| f.number == num && f.wire == 0)?;
    read_varint(f.payload, 0).ok().map(|(v, _)| v)
}

pub(crate) fn strict_utf8_field(fields: &[WireField<'_>], num: u32) -> Option<String> {
    let f = fields.iter().find(|f| f.number == num && f.wire == 2)?;
    std::str::from_utf8(f.payload)
        .ok()
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub(crate) fn decode_duration_ms(payload: &[u8]) -> Option<u64> {
    let fields = parse(payload).ok()?;
    let secs = scalar_from_fields(&fields, 1).unwrap_or(0);
    let nanos = scalar_from_fields(&fields, 2).unwrap_or(0);
    let rounded_ms = nanos.saturating_add(500_000) / 1_000_000;
    let total = secs.saturating_mul(1000).saturating_add(rounded_ms);
    (total > 0).then_some(total)
}

pub(crate) fn unwrap_client_generate_response(
    frame: &[u8],
) -> Result<Option<Vec<WireField<'_>>>, ProtoError> {
    let outer = parse(frame)?;
    let Some(ext) = outer.iter().find(|f| f.number == 1003 && f.wire == 2) else {
        return Ok(None);
    };
    let ext_fields = parse(ext.payload)?;
    let Some(resp) = ext_fields.iter().find(|f| f.number == 1 && f.wire == 2) else {
        return Ok(None);
    };
    Ok(Some(parse(resp.payload)?))
}

/// Detailed decoded image entry from `MessageNode` field `21`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedGeneratedImage {
    pub url: Option<String>,
    pub alt_download_url: Option<String>,
    pub mime_type: Option<String>,
    pub image_id: Option<String>,
    pub generator: Option<String>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub file_size: Option<u64>,
}

/// Detailed decode result for a `ProcessQuery` image generation frame.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedImageFrame {
    pub images: Vec<DecodedGeneratedImage>,
    pub malformed: bool,
    pub has_generated_image_evidence: bool,
    pub text: Option<String>,
    pub completed: bool,
    pub downgrade_reason: Option<u64>,
    pub attribution: Option<String>,
    pub model_display_name: Option<String>,
}

/// Decodes a `ProcessQuery` frame for Nano Banana image generation, separating
/// `has_generated_image_evidence` and `malformed` from downloadable `url`.
pub fn decode_generated_images_detailed(
    frame: &[u8],
) -> Result<Option<DecodedImageFrame>, ProtoError> {
    let Some(resp_fields) = unwrap_client_generate_response(frame)? else {
        return Ok(None);
    };
    let mut out = DecodedImageFrame {
        completed: scalar_from_fields(&resp_fields, 9) == Some(1),
        downgrade_reason: scalar_from_fields(&resp_fields, 31),
        attribution: strict_utf8_field(&resp_fields, 30),
        model_display_name: strict_utf8_field(&resp_fields, 52),
        ..Default::default()
    };

    for mr in resp_fields.iter().filter(|f| f.number == 1 && f.wire == 2) {
        let Ok(model_resp_fields) = parse(mr.payload) else {
            out.malformed = true;
            continue;
        };
        if let Some(disp) = model_resp_fields
            .iter()
            .find(|f| f.number == 2 && f.wire == 2)
        {
            match parse(disp.payload) {
                Ok(df) => {
                    if out.text.is_none()
                        && let Some(tf) = df.iter().find(|f| f.number == 1 && f.wire == 2)
                    {
                        out.text = Some(
                            std::str::from_utf8(tf.payload)
                                .unwrap_or_default()
                                .to_string(),
                        );
                    }
                }
                Err(_) => out.malformed = true,
            }
        }
        for mt in model_resp_fields
            .iter()
            .filter(|f| f.number == 5 && f.wire == 2)
        {
            let Ok(turn_fields) = parse(mt.payload) else {
                out.malformed = true;
                continue;
            };
            for node in turn_fields.iter().filter(|f| f.number == 1 && f.wire == 2) {
                let Ok(nf) = parse(node.payload) else {
                    out.malformed = true;
                    continue;
                };
                for block in nf.iter().filter(|f| f.number == 21 && f.wire == 2) {
                    let Ok(bf) = parse(block.payload) else {
                        out.malformed = true;
                        continue;
                    };
                    for img in bf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                        let Ok(imf) = parse(img.payload) else {
                            out.malformed = true;
                            continue;
                        };
                        let mut item = DecodedGeneratedImage {
                            url: strict_utf8_field(&imf, 1),
                            alt_download_url: strict_utf8_field(&imf, 2),
                            image_id: strict_utf8_field(&imf, 10),
                            ..Default::default()
                        };
                        if let Some(f8) = imf.iter().find(|f| f.number == 8 && f.wire == 2) {
                            match parse(f8.payload) {
                                Ok(f8f) => item.mime_type = strict_utf8_field(&f8f, 12),
                                Err(_) => out.malformed = true,
                            }
                        }
                        if let Some(f3) = imf.iter().find(|f| f.number == 3 && f.wire == 2) {
                            match parse(f3.payload) {
                                Ok(f3f) => {
                                    if let Some(f31) =
                                        f3f.iter().find(|f| f.number == 1 && f.wire == 2)
                                    {
                                        match parse(f31.payload) {
                                            Ok(meta_fields) => {
                                                if item.image_id.is_none() {
                                                    item.image_id =
                                                        strict_utf8_field(&meta_fields, 9);
                                                }
                                                if let Some(f4) = meta_fields
                                                    .iter()
                                                    .find(|f| f.number == 4 && f.wire == 2)
                                                {
                                                    match parse(f4.payload) {
                                                        Ok(f4f) => {
                                                            item.generator =
                                                                strict_utf8_field(&f4f, 19);
                                                        }
                                                        Err(_) => out.malformed = true,
                                                    }
                                                }
                                                if let Some(f1) = meta_fields
                                                    .iter()
                                                    .find(|f| f.number == 1 && f.wire == 2)
                                                {
                                                    match parse(f1.payload) {
                                                        Ok(f1f) => {
                                                            if let Some(asset) =
                                                                f1f.iter().find(|f| {
                                                                    f.number == 4 && f.wire == 2
                                                                })
                                                            {
                                                                match parse(asset.payload) {
                                                                    Ok(af) => {
                                                                        if item.url.is_none() {
                                                                            item.url =
                                                                                strict_utf8_field(
                                                                                    &af, 4,
                                                                                );
                                                                        }
                                                                        if item.mime_type.is_none()
                                                                        {
                                                                            item.mime_type =
                                                                                strict_utf8_field(
                                                                                    &af, 12,
                                                                                );
                                                                        }
                                                                        if let Some(dims) =
                                                                            af.iter().find(|f| {
                                                                                f.number == 16
                                                                                    && f.wire == 2
                                                                            })
                                                                        {
                                                                            match parse(
                                                                                dims.payload,
                                                                            ) {
                                                                                Ok(df) => {
                                                                                    item.width =
                                                                                        scalar_from_fields(&df, 1)
                                                                                            .and_then(|v| u32::try_from(v).ok())
                                                                                            .filter(|&v| v > 0);
                                                                                    item.height =
                                                                                        scalar_from_fields(&df, 2)
                                                                                            .and_then(|v| u32::try_from(v).ok())
                                                                                            .filter(|&v| v > 0);
                                                                                    item.file_size =
                                                                                        scalar_from_fields(&df, 3)
                                                                                            .filter(|&v| v > 0);
                                                                                }
                                                                                Err(_) => {
                                                                                    out.malformed =
                                                                                        true;
                                                                                }
                                                                            }
                                                                        }
                                                                    }
                                                                    Err(_) => out.malformed = true,
                                                                }
                                                            }
                                                        }
                                                        Err(_) => out.malformed = true,
                                                    }
                                                }
                                            }
                                            Err(_) => out.malformed = true,
                                        }
                                    }
                                }
                                Err(_) => out.malformed = true,
                            }
                        }
                        if item.url.is_some()
                            || item.alt_download_url.is_some()
                            || item.image_id.is_some()
                            || item.generator.is_some()
                            || item.mime_type.is_some()
                            || item.width.is_some()
                            || item.height.is_some()
                            || item.file_size.is_some()
                        {
                            out.has_generated_image_evidence = true;
                        }
                        if item.url.is_some() || item.alt_download_url.is_some() {
                            out.images.push(item);
                        }
                    }
                }
            }
        }
    }
    Ok(Some(out))
}

/// Decoded Lyria 3.5 track metadata (`MessageNode` field `38 -> 1 -> 1`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedMusicTrack {
    pub audio_url: Option<String>,
    pub audio_filename: Option<String>,
    pub video_url: Option<String>,
    pub video_filename: Option<String>,
    pub cover_url: Option<String>,
    pub duration_ms: Option<u64>,
    pub cover_width: Option<u32>,
    pub cover_height: Option<u32>,
}

/// Detailed decode result for a Lyria 3.5 music generation frame.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedMusicFrame {
    pub tracks: Vec<DecodedMusicTrack>,
    pub malformed: bool,
    pub has_generated_track_evidence: bool,
    pub text: Option<String>,
    pub completed: bool,
    pub downgrade_reason: Option<u64>,
    pub attribution: Option<String>,
    pub model_display_name: Option<String>,
}

/// Decodes a `ProcessQuery` frame for Lyria 3.5 music generation (`MessageNode` field `38`).
pub fn decode_generated_music_detailed(
    frame: &[u8],
) -> Result<Option<DecodedMusicFrame>, ProtoError> {
    let Some(resp_fields) = unwrap_client_generate_response(frame)? else {
        return Ok(None);
    };
    let mut out = DecodedMusicFrame {
        completed: scalar_from_fields(&resp_fields, 9) == Some(1),
        downgrade_reason: scalar_from_fields(&resp_fields, 31),
        attribution: strict_utf8_field(&resp_fields, 30),
        model_display_name: strict_utf8_field(&resp_fields, 52),
        ..Default::default()
    };

    for mr in resp_fields.iter().filter(|f| f.number == 1 && f.wire == 2) {
        let Ok(model_resp_fields) = parse(mr.payload) else {
            out.malformed = true;
            continue;
        };
        if let Some(disp) = model_resp_fields
            .iter()
            .find(|f| f.number == 2 && f.wire == 2)
        {
            match parse(disp.payload) {
                Ok(df) => {
                    if out.text.is_none()
                        && let Some(tf) = df.iter().find(|f| f.number == 1 && f.wire == 2)
                    {
                        out.text = Some(
                            std::str::from_utf8(tf.payload)
                                .unwrap_or_default()
                                .to_string(),
                        );
                    }
                }
                Err(_) => out.malformed = true,
            }
        }
        for mt in model_resp_fields
            .iter()
            .filter(|f| f.number == 5 && f.wire == 2)
        {
            let Ok(turn_fields) = parse(mt.payload) else {
                out.malformed = true;
                continue;
            };
            for node in turn_fields.iter().filter(|f| f.number == 1 && f.wire == 2) {
                let Ok(nf) = parse(node.payload) else {
                    out.malformed = true;
                    continue;
                };
                for block in nf.iter().filter(|f| f.number == 38 && f.wire == 2) {
                    let Ok(bf) = parse(block.payload) else {
                        out.malformed = true;
                        continue;
                    };
                    for wrap in bf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                        let Ok(wf) = parse(wrap.payload) else {
                            out.malformed = true;
                            continue;
                        };
                        for track_f in wf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                            let Ok(tf) = parse(track_f.payload) else {
                                out.malformed = true;
                                continue;
                            };
                            let primary_url = strict_utf8_field(&tf, 1);
                            let cover_url = strict_utf8_field(&tf, 2);
                            let mut track = DecodedMusicTrack {
                                cover_url: cover_url.clone(),
                                ..Default::default()
                            };
                            if let Some(meta3) = tf.iter().find(|f| f.number == 3 && f.wire == 2) {
                                match parse(meta3.payload) {
                                    Ok(mf) => {
                                        if let Some(dur) =
                                            mf.iter().find(|f| f.number == 1 && f.wire == 2)
                                        {
                                            track.duration_ms = decode_duration_ms(dur.payload);
                                        }
                                        track.cover_width = scalar_from_fields(&mf, 2)
                                            .and_then(|v| u32::try_from(v).ok())
                                            .filter(|&v| v > 0);
                                        track.cover_height = scalar_from_fields(&mf, 3)
                                            .and_then(|v| u32::try_from(v).ok())
                                            .filter(|&v| v > 0);
                                    }
                                    Err(_) => out.malformed = true,
                                }
                            }
                            let mut saw_any_opt = false;
                            let mut exact_audio = false;
                            let mut exact_video = false;
                            if let Some(opts8) = tf.iter().find(|f| f.number == 8 && f.wire == 2) {
                                match parse(opts8.payload) {
                                    Ok(of) => {
                                        for opt in
                                            of.iter().filter(|f| f.number == 1 && f.wire == 2)
                                        {
                                            saw_any_opt = true;
                                            let Ok(optf) = parse(opt.payload) else {
                                                out.malformed = true;
                                                continue;
                                            };
                                            let url = strict_utf8_field(&optf, 1);
                                            let mime = strict_utf8_field(&optf, 6)
                                                .map(|m| m.trim().to_ascii_lowercase());
                                            let kind = scalar_from_fields(&optf, 7);
                                            let file_name = strict_utf8_field(&optf, 8);
                                            let Some(url) = url else {
                                                continue;
                                            };
                                            // Keep first exact-MIME option and never mix kind-fallback filename.
                                            match mime.as_deref() {
                                                Some("audio/mpeg") if !exact_audio => {
                                                    exact_audio = true;
                                                    track.audio_url = Some(url);
                                                    track.audio_filename = file_name;
                                                }
                                                Some("video/mp4") if !exact_video => {
                                                    exact_video = true;
                                                    track.video_url = Some(url);
                                                    track.video_filename = file_name;
                                                }
                                                Some(_) => {}
                                                None => match kind {
                                                    Some(2) if track.audio_url.is_none() => {
                                                        track.audio_url = Some(url);
                                                        track.audio_filename = file_name;
                                                    }
                                                    Some(1) if track.video_url.is_none() => {
                                                        track.video_url = Some(url);
                                                        track.video_filename = file_name;
                                                    }
                                                    _ => {}
                                                },
                                            }
                                        }
                                    }
                                    Err(_) => out.malformed = true,
                                }
                            }
                            if track.video_url.is_none()
                                && let Some(ref pu) = primary_url
                            {
                                track.video_url = Some(pu.clone());
                            }
                            if primary_url.is_some()
                                || cover_url.is_some()
                                || track.duration_ms.is_some()
                                || track.cover_width.is_some()
                                || track.cover_height.is_some()
                                || saw_any_opt
                            {
                                out.has_generated_track_evidence = true;
                            }
                            if track.audio_url.is_some() || track.video_url.is_some() {
                                out.tracks.push(track);
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(Some(out))
}
