//! ROBIN HTTP/2 protobuf decoders for Veo MP4 video & animated GIF generation,
//! `GetConversationTurn` polling, turn-ID extraction, and foreign-tool inspection.

use crate::wire::protobuf::{ProtoError, WireField, parse};
use crate::wire::robin_media::{
    decode_duration_ms, is_valid_conversation_id, scalar_from_fields, strict_utf8_field,
    unwrap_client_generate_response,
};

const MAX_VIDEO_TOOL_STATUS_FIELDS: usize = 256;

const ALLOWED_VIDEO_TOOL_IDS: [&str; 4] = ["video_generation", "veo", "veo_tool", "generate_video"];

/// Decoded Veo MP4 video artifact (`MessageNode` field `38 -> 1 -> 1`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedGeneratedVideo {
    pub serving_url: String,
    pub thumbnail_url: Option<String>,
    pub duration_ms: Option<u64>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub veo_mode: Option<u64>,
}

/// Decoded Veo animated GIF artifact (`MessageNode` field `21` or `VideoAvailable.animated_image` field `9`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedGeneratedGif {
    pub url: String,
    pub filename: Option<String>,
    pub thumbnail_url: Option<String>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub duration_ms: Option<u64>,
}

/// Decoded Veo error block (`MessageNode` field `38 -> 1 -> 3`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedVideoError {
    pub error_type: u64,
    pub user_message: Option<String>,
}

/// Detailed decoded Veo video/GIF state from `ProcessQuery` or `GetConversationTurn`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedVideoState {
    pub videos: Vec<DecodedGeneratedVideo>,
    pub gifs: Vec<DecodedGeneratedGif>,
    pub pending_messages: Vec<String>,
    pub errors: Vec<DecodedVideoError>,
    pub malformed: bool,
    pub has_generated_video_evidence: bool,
    pub text: Option<String>,
    pub attribution: Option<String>,
    pub model_display_name: Option<String>,
    pub completed: bool,
    pub downgrade_reason: Option<u64>,
}

/// Pinned turn identifiers extracted strictly from `ClientGenerateResponse`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TurnIdentifiers {
    pub conversation_id: Option<String>,
    pub request_id: Option<String>,
    pub response_id: Option<String>,
    pub malformed: bool,
}

/// Extracts `conversationId` (`2.1`), `requestId` (`2.2`), and `responseId` (`1.1`) strictly.
pub fn extract_turn_identifiers_strict(
    frame: &[u8],
) -> Result<Option<TurnIdentifiers>, ProtoError> {
    let Some(resp_fields) = unwrap_client_generate_response(frame)? else {
        return Ok(None);
    };
    let mut ids = TurnIdentifiers::default();
    if let Some(id_f) = resp_fields.iter().find(|f| f.number == 2 && f.wire == 2) {
        if let Ok(sub) = parse(id_f.payload) {
            if let Some(cid) = strict_utf8_field(&sub, 1) {
                if is_valid_conversation_id(&cid) {
                    ids.conversation_id = Some(cid);
                } else {
                    ids.malformed = true;
                }
            }
            if let Some(rid) = strict_utf8_field(&sub, 2) {
                if is_valid_conversation_id(&rid) {
                    ids.request_id = Some(rid);
                } else {
                    ids.malformed = true;
                }
            }
        } else {
            ids.malformed = true;
        }
    }
    for mr in resp_fields.iter().filter(|f| f.number == 1 && f.wire == 2) {
        let Ok(mrf) = parse(mr.payload) else {
            continue;
        };
        if let Some(rid) = strict_utf8_field(&mrf, 1)
            && is_valid_conversation_id(&rid)
        {
            ids.response_id = Some(rid);
            break;
        }
    }
    Ok(Some(ids))
}

/// Verifies `ClientGenerateResponse` fields `6` and `8` contain no foreign native tools during Veo.
/// Returns `Ok(true)` if an unexpected foreign tool was observed.
pub fn inspect_unexpected_video_tools(frame: &[u8]) -> Result<bool, ProtoError> {
    let Some(resp_fields) = unwrap_client_generate_response(frame)? else {
        return Ok(false);
    };
    let mut count = 0usize;
    for sf in resp_fields.iter().filter(|f| matches!(f.number, 6 | 8)) {
        count += 1;
        if sf.wire != 2 || count > MAX_VIDEO_TOOL_STATUS_FIELDS {
            return Ok(true);
        }
        let Ok(sub) = parse(sf.payload) else {
            return Ok(true);
        };
        let proc_f = sub.iter().find(|f| f.number == 2);
        let Some(pf) = proc_f else {
            if sf.number == 8 {
                let benign_thought = sub
                    .iter()
                    .find(|f| f.number == 1 && f.wire == 2)
                    .and_then(|f| parse(f.payload).ok())
                    .is_some_and(|inner| inner.iter().any(|x| x.number == 1 && x.wire == 2));
                if !benign_thought {
                    return Ok(true);
                }
            }
            continue;
        };
        if pf.wire != 2 {
            return Ok(true);
        }
        let Ok(tool_fields) = parse(pf.payload) else {
            return Ok(true);
        };
        let Some(tid) = strict_utf8_field(&tool_fields, 1) else {
            return Ok(true);
        };
        if tid.len() > 128 || !ALLOWED_VIDEO_TOOL_IDS.contains(&tid.as_str()) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn decode_video_blocks_from_model_responses(
    resp_fields: &[WireField<'_>],
    out: &mut DecodedVideoState,
) {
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
                        && let Some(text) = strict_utf8_field(&df, 1)
                    {
                        out.text = Some(text);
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
                // MessageNode field 38: VideoGenerationBlock
                for block in nf.iter().filter(|f| f.number == 38 && f.wire == 2) {
                    let Ok(bf) = parse(block.payload) else {
                        out.malformed = true;
                        continue;
                    };
                    for gv in bf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                        out.has_generated_video_evidence = true;
                        let Ok(gvf) = parse(gv.payload) else {
                            out.malformed = true;
                            continue;
                        };
                        if let Some(avail) = gvf.iter().find(|f| f.number == 1 && f.wire == 2) {
                            let Ok(af) = parse(avail.payload) else {
                                out.malformed = true;
                                continue;
                            };
                            let thumb = strict_utf8_field(&af, 2);
                            let (mut dur_ms, mut width, mut height) = (None, None, None);
                            if let Some(vm) = af.iter().find(|f| f.number == 3 && f.wire == 2) {
                                match parse(vm.payload) {
                                    Ok(vmf) => {
                                        if let Some(dur) =
                                            vmf.iter().find(|f| f.number == 1 && f.wire == 2)
                                        {
                                            dur_ms = decode_duration_ms(dur.payload);
                                        }
                                        width = scalar_from_fields(&vmf, 2)
                                            .and_then(|v| u32::try_from(v).ok())
                                            .filter(|&v| v > 0);
                                        height = scalar_from_fields(&vmf, 3)
                                            .and_then(|v| u32::try_from(v).ok())
                                            .filter(|&v| v > 0);
                                    }
                                    Err(_) => out.malformed = true,
                                }
                            }
                            if let Some(url) = strict_utf8_field(&af, 1) {
                                let mut vid = DecodedGeneratedVideo {
                                    serving_url: url,
                                    thumbnail_url: thumb.clone(),
                                    duration_ms: dur_ms,
                                    width,
                                    height,
                                    veo_mode: None,
                                };
                                if let Some(gvm) = af.iter().find(|f| f.number == 4 && f.wire == 2)
                                {
                                    match parse(gvm.payload) {
                                        Ok(gen_meta) => {
                                            vid.veo_mode = scalar_from_fields(&gen_meta, 2);
                                        }
                                        Err(_) => out.malformed = true,
                                    }
                                }
                                out.videos.push(vid);
                            }
                            // VideoAvailable.animated_image (field 9 -> 1)
                            if let Some(anim) = af.iter().find(|f| f.number == 9 && f.wire == 2) {
                                match parse(anim.payload) {
                                    Ok(anf) => {
                                        if let Some(inner) =
                                            anf.iter().find(|f| f.number == 1 && f.wire == 2)
                                        {
                                            match parse(inner.payload) {
                                                Ok(inf) => {
                                                    let mime = strict_utf8_field(&inf, 12)
                                                        .map(|m| m.trim().to_ascii_lowercase());
                                                    if mime
                                                        .as_deref()
                                                        .is_none_or(|m| m == "image/gif")
                                                        && let Some(url) =
                                                            strict_utf8_field(&inf, 4)
                                                    {
                                                        out.gifs.push(DecodedGeneratedGif {
                                                            url,
                                                            filename: strict_utf8_field(&inf, 3),
                                                            thumbnail_url: thumb,
                                                            width,
                                                            height,
                                                            duration_ms: dur_ms,
                                                        });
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
                        if let Some(pend) = gvf.iter().find(|f| f.number == 2 && f.wire == 2) {
                            match parse(pend.payload) {
                                Ok(pf) => out
                                    .pending_messages
                                    .push(strict_utf8_field(&pf, 1).unwrap_or_default()),
                                Err(_) => out.malformed = true,
                            }
                        }
                        if let Some(err_f) = gvf.iter().find(|f| f.number == 3 && f.wire == 2) {
                            if let Ok(ef) = parse(err_f.payload) {
                                out.errors.push(DecodedVideoError {
                                    error_type: scalar_from_fields(&ef, 1).unwrap_or(0),
                                    user_message: strict_utf8_field(&ef, 2),
                                });
                            } else {
                                out.malformed = true;
                            }
                        }
                    }
                }
                // MessageNode field 21: ImageGenerationBlock -> GIF artifacts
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
                        let preview_url = strict_utf8_field(&imf, 1);
                        let download_url = strict_utf8_field(&imf, 2);
                        let mut f8_url = None;
                        let mut f8_fname = None;
                        let mut f8_mime = None;
                        if let Some(f8) = imf.iter().find(|f| f.number == 8 && f.wire == 2) {
                            match parse(f8.payload) {
                                Ok(f8f) => {
                                    f8_fname = strict_utf8_field(&f8f, 3);
                                    f8_url = strict_utf8_field(&f8f, 4);
                                    f8_mime = strict_utf8_field(&f8f, 12)
                                        .map(|m| m.trim().to_ascii_lowercase());
                                }
                                Err(_) => out.malformed = true,
                            }
                        }
                        let mut f13_url = None;
                        let mut f13_fname = None;
                        let mut f13_mime = None;
                        if let Some(f13) = imf.iter().find(|f| f.number == 13 && f.wire == 2) {
                            match parse(f13.payload) {
                                Ok(f13f) => {
                                    if let Some(f13_2) =
                                        f13f.iter().find(|f| f.number == 2 && f.wire == 2)
                                    {
                                        match parse(f13_2.payload) {
                                            Ok(f13_2f) => {
                                                if let Some(f13_2_4) = f13_2f
                                                    .iter()
                                                    .find(|f| f.number == 4 && f.wire == 2)
                                                {
                                                    match parse(f13_2_4.payload) {
                                                        Ok(af) => {
                                                            f13_fname = strict_utf8_field(&af, 3);
                                                            f13_url = strict_utf8_field(&af, 4);
                                                            f13_mime = strict_utf8_field(&af, 12)
                                                                .map(|m| {
                                                                    m.trim().to_ascii_lowercase()
                                                                });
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
                        let mut content_uri = None;
                        if let Some(f11) = imf.iter().find(|f| f.number == 11 && f.wire == 2) {
                            match parse(f11.payload) {
                                Ok(cf) => content_uri = strict_utf8_field(&cf, 1),
                                Err(_) => out.malformed = true,
                            }
                        }
                        let mime_raw = f8_mime.or(f13_mime);
                        let is_gif = mime_raw.as_deref() == Some("image/gif")
                            || content_uri.as_deref().is_some_and(|u| {
                                u.starts_with(
                                    "http://googleusercontent.com/generated_animated_image/",
                                ) || u.starts_with(
                                    "https://googleusercontent.com/generated_animated_image/",
                                )
                            });
                        if !is_gif {
                            continue;
                        }
                        out.has_generated_video_evidence = true;
                        let chosen_url = download_url.or(f8_url).or(f13_url).or(preview_url);
                        if let Some(url) = chosen_url {
                            let (mut w, mut h) = (None, None);
                            if let Some(sz) = imf.iter().find(|f| f.number == 14 && f.wire == 2) {
                                match parse(sz.payload) {
                                    Ok(sf) => {
                                        w = scalar_from_fields(&sf, 1)
                                            .and_then(|v| u32::try_from(v).ok())
                                            .filter(|&v| v > 0);
                                        h = scalar_from_fields(&sf, 2)
                                            .and_then(|v| u32::try_from(v).ok())
                                            .filter(|&v| v > 0);
                                    }
                                    Err(_) => out.malformed = true,
                                }
                            }
                            out.gifs.push(DecodedGeneratedGif {
                                url,
                                filename: f8_fname.or(f13_fname),
                                thumbnail_url: None,
                                width: w,
                                height: h,
                                duration_ms: None,
                            });
                        }
                    }
                }
            }
        }
    }
}

/// Decodes a `ProcessQuery` frame for Veo video/GIF blocks.
pub fn decode_generated_videos_detailed(
    frame: &[u8],
) -> Result<Option<DecodedVideoState>, ProtoError> {
    let Some(resp_fields) = unwrap_client_generate_response(frame)? else {
        return Ok(None);
    };
    let mut out = DecodedVideoState {
        completed: scalar_from_fields(&resp_fields, 9) == Some(1),
        downgrade_reason: scalar_from_fields(&resp_fields, 31),
        attribution: strict_utf8_field(&resp_fields, 30),
        model_display_name: strict_utf8_field(&resp_fields, 52),
        ..Default::default()
    };
    decode_video_blocks_from_model_responses(&resp_fields, &mut out);
    Ok(Some(out))
}

/// Decodes a `GetConversationTurn` unary protobuf payload (`field 1 -> field 4`).
pub fn decode_conversation_turn_videos_detailed(
    payload: &[u8],
) -> Result<DecodedVideoState, ProtoError> {
    let top = parse(payload)?;
    let mut out = DecodedVideoState::default();
    let Some(turn) = top.iter().find(|f| f.number == 1 && f.wire == 2) else {
        return Ok(out);
    };
    let turn_fields = parse(turn.payload)?;
    let Some(resp) = turn_fields.iter().find(|f| f.number == 4 && f.wire == 2) else {
        return Ok(out);
    };
    let resp_fields = parse(resp.payload)?;
    // On GetConversationTurn, attribution is field 17 and modelDisplayName is field 30.
    out.attribution = strict_utf8_field(&resp_fields, 17);
    out.model_display_name = strict_utf8_field(&resp_fields, 30);
    decode_video_blocks_from_model_responses(&resp_fields, &mut out);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use crate::wire::robin::decode_grpc_frames;
    use crate::wire::robin_media::{
        MusicGenWireOptions, VIDEO_AUTO_MODEL_ID, VideoGenWireOptions,
        build_delete_conversation_wire, build_music_generation_wire, build_video_generation_wire,
        new_client_instance_id,
    };

    #[test]
    fn encodes_music_video_gif_and_decodes_blocks() {
        let music_wire = build_music_generation_wire(&MusicGenWireOptions {
            prompt: "upbeat lo-fi".into(),
            mode_category: Some(1),
            thinking_level: Some(0),
            smart_model_selection: false,
            client_instance_id: None,
        })
        .unwrap();
        let mut mb = music_wire;
        let mframes = decode_grpc_frames(&mut mb).unwrap();
        assert_eq!(mframes.len(), 3);
        assert!(String::from_utf8_lossy(&mframes[1]).contains("upbeat lo-fi"));

        let gif_wire = build_video_generation_wire(&VideoGenWireOptions {
            prompt: "a dancing cat".into(),
            images: Vec::new(),
            aspect_ratio: "16:9".into(),
            format: "gif".into(),
            client_instance_id: new_client_instance_id(),
        })
        .unwrap();
        let mut gb = gif_wire;
        let gframes = decode_grpc_frames(&mut gb).unwrap();
        assert_eq!(gframes.len(), 3);
        assert!(String::from_utf8_lossy(&gframes[0]).contains(VIDEO_AUTO_MODEL_ID));
        assert!(String::from_utf8_lossy(&gframes[1]).contains("a dancing cat"));
        assert_eq!(gframes[2], vec![0x08, 0x01, 0xfa, 0x3e, 0x02, 0x12, 0x00]);

        let del = build_delete_conversation_wire("c_abc123").unwrap();
        assert!(del.len() > 5);
        assert!(build_delete_conversation_wire("bad id with spaces").is_err());
    }
}
