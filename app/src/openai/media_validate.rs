//! Bounded zero-dependency structural validation for images (`PNG`, `JPEG`, `WebP`, `GIF87a`/`GIF89a`),
//! audio/video containers (11 formats), `PDF` documents, and strict canonical base64.
//!
//! Never decompresses pixels, transcodes media, or parses external PDF streams.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::gateway::error::GatewayFault;
pub use crate::openai::media_parts::{
    MediaContractSummary, ValidatedReferenceImage, decode_inline_image_data_url,
    decode_inline_pdf_data_url, decode_inline_video_data_url, matches_attachment_kind,
    normalize_reference_images, validate_chat_media_parts, validate_responses_media_parts,
};

pub use crate::openai::media_validate_img::{validate_and_trim_image_bytes, validate_image_bytes};

pub const MAX_MEDIA_ATTACHMENTS: usize = 256;
pub const MAX_MEDIA_BYTES: usize = 20 * 1024 * 1024;
pub const MAX_TOTAL_MEDIA_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_IMAGE_URL_BYTES: usize = MAX_MEDIA_BYTES.div_ceil(3) * 4 + 1024;
pub const MAX_TOTAL_IMAGE_URL_BYTES: usize =
    MAX_TOTAL_MEDIA_BYTES.div_ceil(3) * 4 + MAX_MEDIA_ATTACHMENTS * 1024;

pub const SUPPORTED_IMAGE_MIMES: [&str; 4] = ["image/png", "image/jpeg", "image/webp", "image/gif"];

pub const MAX_IMAGE_DIMENSION: u32 = 32_768;
pub const MAX_IMAGE_PIXELS: u64 = 40_000_000;
pub const MAX_GIF_BLOCKS: usize = 16_384;
pub const MAX_GIF_SUBBLOCKS: usize = 262_144;
pub(super) const MAX_PNG_WEBP_CHUNKS: usize = 2048;

const fn crc32_entry(i: u32) -> u32 {
    let mut c = i;
    let mut bit = 0;
    while bit < 8 {
        c = if (c & 1) != 0 {
            (c >> 1) ^ 0xedb8_8320
        } else {
            c >> 1
        };
        bit += 1;
    }
    c
}

macro_rules! crc32_row {
    ($b:expr) => {
        [
            crc32_entry($b),
            crc32_entry($b + 1),
            crc32_entry($b + 2),
            crc32_entry($b + 3),
            crc32_entry($b + 4),
            crc32_entry($b + 5),
            crc32_entry($b + 6),
            crc32_entry($b + 7),
            crc32_entry($b + 8),
            crc32_entry($b + 9),
            crc32_entry($b + 10),
            crc32_entry($b + 11),
            crc32_entry($b + 12),
            crc32_entry($b + 13),
            crc32_entry($b + 14),
            crc32_entry($b + 15),
        ]
    };
}

const CRC32_TABLE: [[u32; 16]; 16] = [
    crc32_row!(0x00),
    crc32_row!(0x10),
    crc32_row!(0x20),
    crc32_row!(0x30),
    crc32_row!(0x40),
    crc32_row!(0x50),
    crc32_row!(0x60),
    crc32_row!(0x70),
    crc32_row!(0x80),
    crc32_row!(0x90),
    crc32_row!(0xa0),
    crc32_row!(0xb0),
    crc32_row!(0xc0),
    crc32_row!(0xd0),
    crc32_row!(0xe0),
    crc32_row!(0xf0),
];

/// Computes IEEE 802.3 CRC-32 matching PNG chunk verification.
#[must_use]
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut value = 0xffff_ffffu32;
    for &byte in bytes {
        let idx = (value ^ u32::from(byte)) & 0xff;
        let hi = usize::try_from(idx >> 4).unwrap_or(0);
        let lo = usize::try_from(idx & 0x0f).unwrap_or(0);
        let entry = CRC32_TABLE
            .get(hi)
            .and_then(|row| row.get(lo))
            .copied()
            .unwrap_or(0);
        value = entry ^ (value >> 8);
    }
    !value
}

#[must_use]
pub fn is_supported_image_mime(mime: &str) -> bool {
    SUPPORTED_IMAGE_MIMES.contains(&mime)
}

/// Maps Chat Completions `input_audio.format` strictly to canonical audio MIME.
pub fn audio_format_to_mime(raw: &str) -> Result<&'static str, GatewayFault> {
    if raw != raw.trim() || raw.is_empty() {
        return Err(GatewayFault::bad_request("UNSUPPORTED_AUDIO_FORMAT"));
    }
    match raw.to_ascii_lowercase().as_str() {
        "mp3" => Ok("audio/mpeg"),
        "wav" => Ok("audio/wav"),
        "m4a" => Ok("audio/mp4"),
        "aac" => Ok("audio/aac"),
        "ogg" | "opus" => Ok("audio/ogg"),
        "flac" => Ok("audio/flac"),
        "webm" => Ok("audio/webm"),
        _ => Err(GatewayFault::bad_request("UNSUPPORTED_AUDIO_FORMAT")),
    }
}

/// Canonicalizes a `video_url` MIME alias (`video/mov` -> `video/quicktime`).
#[must_use]
pub fn canonical_video_mime(mime: &str) -> Option<&'static str> {
    match mime {
        "video/mp4" => Some("video/mp4"),
        "video/webm" => Some("video/webm"),
        "video/quicktime" | "video/mov" => Some("video/quicktime"),
        "video/mpeg" => Some("video/mpeg"),
        _ => None,
    }
}

/// Validates an optional PDF `filename` field (trimmed non-empty, `<= 255` UTF-8 bytes,
/// no ASCII control chars `0x00..=0x1F` or `0x7F`).
pub fn validate_document_filename(name: &str) -> Result<(), GatewayFault> {
    let trimmed = name.trim();
    if trimmed.is_empty() || name.len() > 255 {
        return Err(GatewayFault::bad_request("INVALID_DOCUMENT_FILENAME"));
    }
    if name.bytes().any(|b| b <= 0x1f || b == 0x7f) {
        return Err(GatewayFault::bad_request("INVALID_DOCUMENT_FILENAME"));
    }
    Ok(())
}

fn base64_sextet(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

/// Returns true iff `b64` is canonical padded standard base64 with zero unused trailing bits.
#[must_use]
pub fn has_canonical_base64_tail(b64: &str) -> bool {
    let bytes = b64.as_bytes();
    let len = bytes.len();
    if len == 0 || (len & 3) != 0 {
        return false;
    }
    let Some(&last) = bytes.last() else {
        return false;
    };
    if last != b'=' {
        return true;
    }
    let prev1 = bytes.get(len.saturating_sub(2)).copied().unwrap_or(0);
    if prev1 == b'=' {
        let prev2 = bytes.get(len.saturating_sub(3)).copied().unwrap_or(0);
        return base64_sextet(prev2).is_some_and(|s| s.trailing_zeros() >= 4);
    }
    base64_sextet(prev1).is_some_and(|s| s.trailing_zeros() >= 2)
}

/// Decodes strict canonical standard base64 bounded to `MAX_MEDIA_BYTES`.
pub fn decode_strict_base64(
    b64: &str,
    invalid_code: &str,
    too_large_code: &str,
) -> Result<Vec<u8>, GatewayFault> {
    if b64.is_empty() {
        return Err(GatewayFault::bad_request(invalid_code));
    }
    if b64.len() > MAX_IMAGE_URL_BYTES {
        return Err(GatewayFault::new(too_large_code, 413));
    }
    let raw = b64.as_bytes();
    if (raw.len() & 3) != 0 {
        return Err(GatewayFault::bad_request(invalid_code));
    }
    let pad = if raw.ends_with(b"==") {
        2usize
    } else {
        usize::from(raw.ends_with(b"="))
    };
    let body_len = raw.len().saturating_sub(pad);
    let Some(body) = raw.get(..body_len) else {
        return Err(GatewayFault::bad_request(invalid_code));
    };
    if body.is_empty() || !body.iter().all(|&b| base64_sextet(b).is_some()) {
        return Err(GatewayFault::bad_request(invalid_code));
    }
    if !has_canonical_base64_tail(b64) {
        return Err(GatewayFault::bad_request(invalid_code));
    }
    let expected = (raw.len() / 4).saturating_mul(3).saturating_sub(pad);
    if expected == 0 {
        return Err(GatewayFault::bad_request(invalid_code));
    }
    if expected > MAX_MEDIA_BYTES {
        return Err(GatewayFault::new(too_large_code, 413));
    }
    let decoded = STANDARD
        .decode(raw)
        .map_err(|_| GatewayFault::bad_request(invalid_code))?;
    if decoded.len() != expected {
        return Err(GatewayFault::bad_request(invalid_code));
    }
    Ok(decoded)
}

pub(super) fn read_u16_be(bytes: &[u8], off: usize) -> Option<u16> {
    let slice = bytes.get(off..off.checked_add(2)?)?;
    <[u8; 2]>::try_from(slice).ok().map(u16::from_be_bytes)
}

pub(super) fn read_u16_le(bytes: &[u8], off: usize) -> Option<u16> {
    let slice = bytes.get(off..off.checked_add(2)?)?;
    <[u8; 2]>::try_from(slice).ok().map(u16::from_le_bytes)
}

pub(super) fn read_u32_be(bytes: &[u8], off: usize) -> Option<u32> {
    let slice = bytes.get(off..off.checked_add(4)?)?;
    <[u8; 4]>::try_from(slice).ok().map(u32::from_be_bytes)
}

pub(super) fn read_u32_le(bytes: &[u8], off: usize) -> Option<u32> {
    let slice = bytes.get(off..off.checked_add(4)?)?;
    <[u8; 4]>::try_from(slice).ok().map(u32::from_le_bytes)
}

fn read_u64_be(bytes: &[u8], off: usize) -> Option<u64> {
    let slice = bytes.get(off..off.checked_add(8)?)?;
    <[u8; 8]>::try_from(slice).ok().map(u64::from_be_bytes)
}

pub(super) fn read_u24_le(bytes: &[u8], off: usize) -> Option<u32> {
    let b0 = u32::from(*bytes.get(off)?);
    let b1 = u32::from(*bytes.get(off.checked_add(1)?)?);
    let b2 = u32::from(*bytes.get(off.checked_add(2)?)?);
    Some(b0 | (b1 << 8) | (b2 << 16))
}

/// Lightweight, bounded binary container & magic-byte validation for audio (7), video (4),
/// and PDF (`application/pdf`).
pub fn validate_media_container(bytes: &[u8], mime: &str) -> Result<(), GatewayFault> {
    if bytes.is_empty() {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    match mime {
        "audio/wav" => validate_wav(bytes),
        "audio/flac" => validate_flac(bytes),
        "audio/ogg" => validate_ogg(bytes),
        "audio/webm" | "video/webm" => {
            if bytes.len() < 16 || !bytes.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]) {
                return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
            }
            Ok(())
        }
        "audio/mp4" | "video/mp4" => validate_mp4(bytes, mime == "video/mp4"),
        "video/quicktime" => validate_quicktime(bytes),
        "audio/mpeg" => validate_mp3(bytes),
        "audio/aac" => validate_aac(bytes),
        "video/mpeg" => validate_mpeg_video(bytes),
        "application/pdf" => validate_pdf(bytes),
        _ => Err(GatewayFault::bad_request("UNSUPPORTED_MEDIA_FORMAT")),
    }
}

fn validate_wav(bytes: &[u8]) -> Result<(), GatewayFault> {
    if bytes.len() < 44
        || bytes.get(0..4) != Some(b"RIFF".as_slice())
        || bytes.get(8..12) != Some(b"WAVE".as_slice())
        || read_u32_le(bytes, 4).is_none_or(|n| n < 36)
    {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    let mut offset = 12usize;
    let mut chunks = 0usize;
    let mut has_fmt = false;
    let mut has_data = false;
    while offset.saturating_add(8) <= bytes.len() && chunks < 256 {
        chunks += 1;
        let Some(id) = bytes.get(offset..offset + 4) else {
            break;
        };
        let Some(size) = read_u32_le(bytes, offset + 4).and_then(|s| usize::try_from(s).ok())
        else {
            break;
        };
        let Some(data_end) = offset.checked_add(8).and_then(|o| o.checked_add(size)) else {
            break;
        };
        let Some(next) = data_end.checked_add(size & 1) else {
            break;
        };
        if data_end > bytes.len() || next <= offset {
            break;
        }
        if id == b"fmt " && size >= 16 {
            has_fmt = true;
        } else if id == b"data" && size > 0 {
            has_data = true;
        }
        if has_fmt && has_data {
            return Ok(());
        }
        offset = next;
    }
    Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"))
}

fn validate_flac(bytes: &[u8]) -> Result<(), GatewayFault> {
    if bytes.len() < 42 || bytes.get(0..4) != Some(b"fLaC".as_slice()) {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    let b4 = bytes.get(4).copied().unwrap_or(0xff);
    let b5 = usize::from(bytes.get(5).copied().unwrap_or(0));
    let b6 = usize::from(bytes.get(6).copied().unwrap_or(0));
    let b7 = usize::from(bytes.get(7).copied().unwrap_or(0));
    let block_type = b4 & 0x7f;
    let block_len = (b5 << 16) | (b6 << 8) | b7;
    if block_type != 0 || block_len != 34 {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    Ok(())
}

fn validate_ogg(bytes: &[u8]) -> Result<(), GatewayFault> {
    let segs = usize::from(bytes.get(26).copied().unwrap_or(0));
    if bytes.len() < 27
        || bytes.get(0..4) != Some(b"OggS".as_slice())
        || bytes.get(4) != Some(&0)
        || 27usize.saturating_add(segs) > bytes.len()
    {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    Ok(())
}

fn validate_mp4(bytes: &[u8], reject_audio_only_brand: bool) -> Result<(), GatewayFault> {
    if bytes.len() < 16 || bytes.get(4..8) != Some(b"ftyp".as_slice()) {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    let box_size = read_u32_be(bytes, 0).unwrap_or(0);
    let brand_offset = if box_size == 1 {
        if bytes.len() < 24 {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
        let large = read_u64_be(bytes, 8).unwrap_or(0);
        if large < 24 || large > u64::try_from(bytes.len()).unwrap_or(u64::MAX) {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
        16usize
    } else {
        let bs = usize::try_from(box_size).unwrap_or(0);
        if bs < 16 || bs > bytes.len() {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
        8usize
    };
    if reject_audio_only_brand {
        let brand = bytes.get(brand_offset..brand_offset + 4);
        if matches!(brand, Some(b"M4A " | b"M4B " | b"M4P ")) {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
    }
    Ok(())
}

fn validate_quicktime(bytes: &[u8]) -> Result<(), GatewayFault> {
    if bytes.len() < 12 {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    let atom = bytes.get(4..8);
    if !matches!(
        atom,
        Some(b"ftyp" | b"moov" | b"mdat" | b"wide" | b"free" | b"skip" | b"pnot")
    ) {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    let box_size = read_u32_be(bytes, 0).unwrap_or(0);
    if box_size == 1 {
        if bytes.len() < 16 {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
        let large = read_u64_be(bytes, 8).unwrap_or(0);
        if large < 16 || large > u64::try_from(bytes.len()).unwrap_or(u64::MAX) {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
    } else if box_size != 0 {
        let bs = usize::try_from(box_size).unwrap_or(0);
        if bs < 8 || bs > bytes.len() {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
    }
    Ok(())
}

fn has_mpeg_sync(bytes: &[u8], off: usize) -> bool {
    let Some(b0) = bytes.get(off).copied() else {
        return false;
    };
    let Some(b1) = bytes.get(off + 1).copied() else {
        return false;
    };
    let Some(b2) = bytes.get(off + 2).copied() else {
        return false;
    };
    b0 == 0xff
        && (b1 & 0xe0) == 0xe0
        && (b1 & 0x18) != 0x08
        && (b1 & 0x06) != 0x00
        && (b2 & 0xf0) != 0xf0
        && (b2 & 0x0c) != 0x0c
}

fn validate_mp3(bytes: &[u8]) -> Result<(), GatewayFault> {
    if bytes.len() < 4 {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    if bytes.starts_with(b"ID3") {
        if bytes.len() < 10 {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
        let b3 = bytes.get(3).copied().unwrap_or(0xff);
        let b4 = bytes.get(4).copied().unwrap_or(0xff);
        let b5 = bytes.get(5).copied().unwrap_or(0xff);
        let b6 = bytes.get(6).copied().unwrap_or(0xff);
        let b7 = bytes.get(7).copied().unwrap_or(0xff);
        let b8 = bytes.get(8).copied().unwrap_or(0xff);
        let b9 = bytes.get(9).copied().unwrap_or(0xff);
        if b3 > 4 || b4 == 0xff || b5 == 0xff || ((b6 | b7 | b8 | b9) & 0x80) != 0 {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
        let tag_size = (usize::from(b6) << 21)
            | (usize::from(b7) << 14)
            | (usize::from(b8) << 7)
            | usize::from(b9);
        let footer = if (b5 & 0x10) != 0 { 10usize } else { 0usize };
        let mut off = 10usize.saturating_add(tag_size).saturating_add(footer);
        if off.saturating_add(3) > bytes.len() {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
        let limit = bytes.len().saturating_sub(3).min(off.saturating_add(4096));
        while off < limit && bytes.get(off) == Some(&0) {
            off += 1;
        }
        if !has_mpeg_sync(bytes, off) {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
        return Ok(());
    }
    if !has_mpeg_sync(bytes, 0) {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    Ok(())
}

fn validate_aac(bytes: &[u8]) -> Result<(), GatewayFault> {
    if bytes.len() < 7 {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    let b0 = bytes.first().copied().unwrap_or(0);
    let b1 = bytes.get(1).copied().unwrap_or(0);
    let b2 = bytes.get(2).copied().unwrap_or(0);
    let is_adts = b0 == 0xff && (b1 & 0xf6) == 0xf0 && ((b2 >> 2) & 0x0f) < 13;
    let is_adif = bytes.starts_with(b"ADIF");
    if !is_adts && !is_adif {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    Ok(())
}

fn validate_mpeg_video(bytes: &[u8]) -> Result<(), GatewayFault> {
    if bytes.len() < 16 {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    let is_program_stream = bytes.get(0..3) == Some(&[0x00, 0x00, 0x01][..])
        && matches!(bytes.get(3), Some(0xba | 0xb3 | 0xbb));
    let is_transport_stream =
        bytes.len() >= 192 && bytes.first() == Some(&0x47) && bytes.get(188) == Some(&0x47);
    if !is_program_stream && !is_transport_stream {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    Ok(())
}

fn find_pdf_header(head: &[u8]) -> Option<usize> {
    for (idx, win) in head.windows(8).enumerate() {
        if win.starts_with(b"%PDF-")
            && matches!(win.get(5), Some(b'1' | b'2'))
            && win.get(6) == Some(&b'.')
            && matches!(win.get(7), Some(b'0'..=b'7'))
        {
            return Some(idx);
        }
    }
    None
}

fn rfind_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).rposition(|w| w == needle)
}

fn validate_pdf(bytes: &[u8]) -> Result<(), GatewayFault> {
    if bytes.len() < 24 {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    let head_len = bytes.len().min(1024);
    let head = bytes
        .get(..head_len)
        .ok_or_else(|| GatewayFault::bad_request("INVALID_MEDIA_BYTES"))?;
    let head_idx =
        find_pdf_header(head).ok_or_else(|| GatewayFault::bad_request("INVALID_MEDIA_BYTES"))?;
    let tail_start = bytes.len().saturating_sub(4096);
    let tail = bytes
        .get(tail_start..)
        .ok_or_else(|| GatewayFault::bad_request("INVALID_MEDIA_BYTES"))?;
    let eof_idx = rfind_bytes(tail, b"%%EOF")
        .ok_or_else(|| GatewayFault::bad_request("INVALID_MEDIA_BYTES"))?;
    if tail_start.saturating_add(eof_idx) <= head_idx.saturating_add(8) {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
    }
    Ok(())
}
