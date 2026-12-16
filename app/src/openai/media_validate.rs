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
const MAX_PNG_WEBP_CHUNKS: usize = 2048;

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

fn read_u16_be(bytes: &[u8], off: usize) -> Option<u16> {
    let slice = bytes.get(off..off.checked_add(2)?)?;
    <[u8; 2]>::try_from(slice).ok().map(u16::from_be_bytes)
}

fn read_u16_le(bytes: &[u8], off: usize) -> Option<u16> {
    let slice = bytes.get(off..off.checked_add(2)?)?;
    <[u8; 2]>::try_from(slice).ok().map(u16::from_le_bytes)
}

fn read_u32_be(bytes: &[u8], off: usize) -> Option<u32> {
    let slice = bytes.get(off..off.checked_add(4)?)?;
    <[u8; 4]>::try_from(slice).ok().map(u32::from_be_bytes)
}

fn read_u32_le(bytes: &[u8], off: usize) -> Option<u32> {
    let slice = bytes.get(off..off.checked_add(4)?)?;
    <[u8; 4]>::try_from(slice).ok().map(u32::from_le_bytes)
}

fn read_u64_be(bytes: &[u8], off: usize) -> Option<u64> {
    let slice = bytes.get(off..off.checked_add(8)?)?;
    <[u8; 8]>::try_from(slice).ok().map(u64::from_be_bytes)
}

fn read_u24_le(bytes: &[u8], off: usize) -> Option<u32> {
    let b0 = u32::from(*bytes.get(off)?);
    let b1 = u32::from(*bytes.get(off.checked_add(1)?)?);
    let b2 = u32::from(*bytes.get(off.checked_add(2)?)?);
    Some(b0 | (b1 << 8) | (b2 << 16))
}

fn check_dimensions(width: u32, height: u32) -> Result<(u32, u32), GatewayFault> {
    if width == 0 || height == 0 {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    if width > MAX_IMAGE_DIMENSION
        || height > MAX_IMAGE_DIMENSION
        || u64::from(width).saturating_mul(u64::from(height)) > MAX_IMAGE_PIXELS
    {
        return Err(GatewayFault::new("IMAGE_DIMENSIONS_TOO_LARGE", 413));
    }
    Ok((width, height))
}

/// Structurally validates image bytes (`image/png`, `image/jpeg`, `image/webp`, `image/gif`)
/// and returns `(width, height)` without decoding pixels.
pub fn validate_image_bytes(bytes: &[u8], mime: &str) -> Result<(u32, u32), GatewayFault> {
    if bytes.is_empty() {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    if bytes.len() > MAX_MEDIA_BYTES {
        return Err(GatewayFault::new("IMAGE_TOO_LARGE", 413));
    }
    let (w, h) = match mime {
        "image/png" => validate_png(bytes)?,
        "image/jpeg" => validate_jpeg(bytes)?,
        "image/webp" => validate_webp(bytes)?,
        "image/gif" => validate_gif(bytes)?,
        _ => return Err(GatewayFault::bad_request("UNSUPPORTED_IMAGE_FORMAT")),
    };
    check_dimensions(w, h)
}

fn validate_png(bytes: &[u8]) -> Result<(u32, u32), GatewayFault> {
    const PNG_MAGIC: &[u8] = b"\x89PNG\r\n\x1a\n";
    if bytes.len() < 57
        || !bytes.starts_with(PNG_MAGIC)
        || read_u32_be(bytes, 8) != Some(13)
        || bytes.get(12..16) != Some(b"IHDR".as_slice())
    {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let mut offset = 8usize;
    let mut ended = false;
    let mut chunks = 0usize;
    let mut has_data = false;
    while offset.saturating_add(12) <= bytes.len() {
        chunks += 1;
        if chunks > MAX_PNG_WEBP_CHUNKS {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        let len_u32 = read_u32_be(bytes, offset)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        let length = usize::try_from(len_u32)
            .map_err(|_| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        let ctype = bytes
            .get(offset + 4..offset + 8)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        if !ctype.iter().all(u8::is_ascii_alphabetic)
            || length > bytes.len().saturating_sub(offset + 12)
        {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        if matches!(ctype, b"acTL" | b"fcTL" | b"fdAT") {
            return Err(GatewayFault::bad_request("UNSUPPORTED_ANIMATED_IMAGE"));
        }
        if ctype == b"IHDR" && offset != 8 {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        let crc_end = offset + 8 + length;
        let crc_slice = bytes
            .get(offset + 4..crc_end)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        let expected_crc = read_u32_be(bytes, crc_end)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        if expected_crc != crc32(crc_slice) {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        if ctype == b"IDAT" && length > 0 {
            has_data = true;
        }
        offset = crc_end + 4;
        if ctype == b"IEND" {
            if length != 0 || offset != bytes.len() || !has_data {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            ended = true;
            break;
        }
    }
    if !ended {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let w =
        read_u32_be(bytes, 16).ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
    let h =
        read_u32_be(bytes, 20).ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
    Ok((w, h))
}

fn validate_jpeg(bytes: &[u8]) -> Result<(u32, u32), GatewayFault> {
    if bytes.len() < 12
        || bytes.first() != Some(&0xff)
        || bytes.get(1) != Some(&0xd8)
        || bytes.get(bytes.len() - 2) != Some(&0xff)
        || bytes.last() != Some(&0xd9)
    {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let mut offset = 2usize;
    let mut result: Option<(u32, u32)> = None;
    while offset.saturating_add(4) <= bytes.len() {
        if bytes.get(offset) != Some(&0xff) {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        offset += 1;
        while bytes.get(offset) == Some(&0xff) {
            offset += 1;
        }
        let Some(&marker) = bytes.get(offset) else {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        };
        offset += 1;
        if marker == 0xd9 {
            break;
        }
        if marker == 0x01 || (0xd0..=0xd7).contains(&marker) {
            continue;
        }
        let seg_len = usize::from(
            read_u16_be(bytes, offset)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
        );
        if seg_len < 2 || seg_len > bytes.len().saturating_sub(offset) {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        if marker == 0xda {
            let Some(dims) = result else {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            };
            if seg_len < 6 || offset + seg_len >= bytes.len() - 2 {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            return Ok(dims);
        }
        if matches!(
            marker,
            0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf
        ) {
            let comps = usize::from(
                *bytes
                    .get(offset + 7)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
            );
            if result.is_some() || seg_len < 8 || comps == 0 || seg_len != 8 + 3 * comps {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            let h = u32::from(
                read_u16_be(bytes, offset + 3)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
            );
            let w = u32::from(
                read_u16_be(bytes, offset + 5)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
            );
            result = Some((w, h));
        }
        offset += seg_len;
    }
    Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"))
}

fn validate_webp(bytes: &[u8]) -> Result<(u32, u32), GatewayFault> {
    if bytes.len() < 26
        || bytes.get(0..4) != Some(b"RIFF".as_slice())
        || bytes.get(8..12) != Some(b"WEBP".as_slice())
    {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let riff_size = read_u32_le(bytes, 4)
        .and_then(|s| usize::try_from(s).ok())
        .and_then(|s| s.checked_add(8))
        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
    if riff_size != bytes.len() {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let mut offset = 12usize;
    let mut chunks = 0usize;
    let mut canvas: Option<(u32, u32)> = None;
    let mut pixels: Option<(u32, u32)> = None;
    while offset.saturating_add(8) <= bytes.len() {
        chunks += 1;
        if chunks > MAX_PNG_WEBP_CHUNKS {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        let kind = bytes
            .get(offset..offset + 4)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        let size = read_u32_le(bytes, offset + 4)
            .and_then(|s| usize::try_from(s).ok())
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        let start = offset + 8;
        let padded = size
            .checked_add(size & 1)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        let next = start
            .checked_add(padded)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        if size > bytes.len().saturating_sub(start) || next > bytes.len() {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        if kind == b"ANIM" || kind == b"ANMF" {
            return Err(GatewayFault::bad_request("UNSUPPORTED_ANIMATED_IMAGE"));
        }
        if kind == b"VP8X" {
            if offset != 12 || size != 10 {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            let flags = *bytes
                .get(start)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
            if (flags & 2) != 0 {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ANIMATED_IMAGE"));
            }
            let cw = read_u24_le(bytes, start + 4)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?
                .saturating_add(1);
            let ch = read_u24_le(bytes, start + 7)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?
                .saturating_add(1);
            canvas = Some((cw, ch));
        } else if kind == b"VP8 " || kind == b"VP8L" {
            if pixels.is_some() || (canvas.is_none() && offset != 12) {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            if kind == b"VP8 "
                && size >= 10
                && bytes.get(start).is_some_and(|&b| (b & 1) == 0)
                && bytes.get(start + 3..start + 6) == Some(&[0x9d, 0x01, 0x2a][..])
            {
                let pw = u32::from(
                    read_u16_le(bytes, start + 6)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?
                        & 0x3fff,
                );
                let ph = u32::from(
                    read_u16_le(bytes, start + 8)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?
                        & 0x3fff,
                );
                pixels = Some((pw, ph));
            } else if kind == b"VP8L" && size >= 5 && bytes.get(start) == Some(&0x2f) {
                let b1 = u32::from(
                    *bytes
                        .get(start + 1)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let b2 = u32::from(
                    *bytes
                        .get(start + 2)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let b3 = u32::from(
                    *bytes
                        .get(start + 3)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let b4 = u32::from(
                    *bytes
                        .get(start + 4)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let pw = 1 + b1 + ((b2 & 0x3f) << 8);
                let ph = 1 + (b2 >> 6) + (b3 << 2) + ((b4 & 0x0f) << 10);
                pixels = Some((pw, ph));
            } else {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
        }
        offset = next;
    }
    let Some(px) = pixels else {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    };
    if offset != bytes.len() || canvas.is_some_and(|c| c != px) {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    Ok(px)
}

/// Bounded zero-dependency GIF87a/GIF89a structural validator.
fn validate_gif(bytes: &[u8]) -> Result<(u32, u32), GatewayFault> {
    if bytes.len() < 26 {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let header = bytes.get(0..6);
    if header != Some(b"GIF87a".as_slice()) && header != Some(b"GIF89a".as_slice()) {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let width = u32::from(
        read_u16_le(bytes, 6).ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
    );
    let height = u32::from(
        read_u16_le(bytes, 8).ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
    );
    let packed = *bytes
        .get(10)
        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
    if width == 0 || height == 0 {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let gct_bytes = if (packed & 0x80) != 0 {
        3usize << usize::from((packed & 0x07) + 1)
    } else {
        0
    };
    let mut offset = 13usize.saturating_add(gct_bytes);
    if offset >= bytes.len() {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let mut blocks = 0usize;
    let mut sub_blocks = 0usize;
    let mut frame_count = 0usize;
    let mut ended = false;

    while offset < bytes.len() {
        blocks += 1;
        if blocks > MAX_GIF_BLOCKS {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        let introducer = *bytes
            .get(offset)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        offset += 1;
        match introducer {
            0x3b => {
                if frame_count == 0 || offset != bytes.len() {
                    return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
                }
                ended = true;
                break;
            }
            0x2c => {
                if offset.saturating_add(9) > bytes.len() {
                    return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
                }
                let left = u32::from(
                    read_u16_le(bytes, offset)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let top = u32::from(
                    read_u16_le(bytes, offset + 2)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let img_w = u32::from(
                    read_u16_le(bytes, offset + 4)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let img_h = u32::from(
                    read_u16_le(bytes, offset + 6)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let img_packed = *bytes
                    .get(offset + 8)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
                offset += 9;
                if img_w == 0
                    || img_h == 0
                    || left.saturating_add(img_w) > width
                    || top.saturating_add(img_h) > height
                {
                    return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
                }
                if (img_packed & 0x80) != 0 {
                    offset = offset.saturating_add(3usize << usize::from((img_packed & 0x07) + 1));
                }
                let Some(&min_code_size) = bytes.get(offset) else {
                    return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
                };
                offset += 1;
                if !(2..=8).contains(&min_code_size) {
                    return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
                }
                skip_gif_sub_blocks(bytes, &mut offset, &mut sub_blocks, true)?;
                frame_count += 1;
            }
            0x21 => {
                let Some(&label) = bytes.get(offset) else {
                    return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
                };
                offset += 1;
                if label == 0xf9 {
                    if offset.saturating_add(6) > bytes.len()
                        || bytes.get(offset) != Some(&4)
                        || bytes.get(offset + 5) != Some(&0)
                    {
                        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
                    }
                    offset += 6;
                } else {
                    skip_gif_sub_blocks(bytes, &mut offset, &mut sub_blocks, false)?;
                }
            }
            _ => return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES")),
        }
    }
    if !ended {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    Ok((width, height))
}

fn skip_gif_sub_blocks(
    bytes: &[u8],
    offset: &mut usize,
    sub_blocks: &mut usize,
    require_non_empty: bool,
) -> Result<(), GatewayFault> {
    let mut has_data = false;
    while *offset < bytes.len() {
        *sub_blocks += 1;
        if *sub_blocks > MAX_GIF_SUBBLOCKS {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        let sub_len = usize::from(
            *bytes
                .get(*offset)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
        );
        *offset += 1;
        if sub_len == 0 {
            if require_non_empty && !has_data {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            return Ok(());
        }
        let next = offset
            .checked_add(sub_len)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        if next > bytes.len() {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        has_data = true;
        *offset = next;
    }
    Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"))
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
