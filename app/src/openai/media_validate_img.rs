//! Bounded zero-dependency structural image validators (`PNG`, `JPEG`, `WebP`, `GIF87a`/`GIF89a`)
//! with safe trailing vendor-byte trimming for `PNG` (after `IEND`), `JPEG` (after `EOI`),
//! and `WebP` (after `RIFF` size). `GIF` remains strictly bounded with no trailing bytes.

use crate::gateway::error::GatewayFault;
use crate::openai::media_validate::{
    MAX_GIF_BLOCKS, MAX_GIF_SUBBLOCKS, MAX_IMAGE_DIMENSION, MAX_IMAGE_PIXELS, MAX_MEDIA_BYTES,
    MAX_PNG_WEBP_CHUNKS, crc32, read_u16_be, read_u16_le, read_u24_le, read_u32_be, read_u32_le,
};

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
/// and returns `(width, height, trimmed_byte_len)` without decoding pixels.
/// Harmless trailing vendor bytes after `PNG` `IEND`, `JPEG` `EOI`, or `WebP` `RIFF` end are
/// excluded from `trimmed_byte_len` so callers can truncate cleanly before upload.
pub fn validate_and_trim_image_bytes(
    bytes: &[u8],
    mime: &str,
) -> Result<(u32, u32, usize), GatewayFault> {
    if bytes.is_empty() {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    if bytes.len() > MAX_MEDIA_BYTES {
        return Err(GatewayFault::new("IMAGE_TOO_LARGE", 413));
    }
    let (w, h, end) = match mime {
        "image/png" => validate_png(bytes)?,
        "image/jpeg" => validate_jpeg(bytes)?,
        "image/webp" => validate_webp(bytes)?,
        "image/gif" => validate_gif(bytes)?,
        _ => return Err(GatewayFault::bad_request("UNSUPPORTED_IMAGE_FORMAT")),
    };
    let (w, h) = check_dimensions(w, h)?;
    Ok((w, h, end))
}

/// Structurally validates image bytes (`image/png`, `image/jpeg`, `image/webp`, `image/gif`)
/// strictly with no trailing bytes and returns `(width, height)` without decoding pixels.
pub fn validate_image_bytes(bytes: &[u8], mime: &str) -> Result<(u32, u32), GatewayFault> {
    let (w, h, end) = validate_and_trim_image_bytes(bytes, mime)?;
    if end != bytes.len() {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    Ok((w, h))
}

fn validate_png(bytes: &[u8]) -> Result<(u32, u32, usize), GatewayFault> {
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
            if length != 0 || !has_data {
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
    Ok((w, h, offset))
}

fn validate_jpeg(bytes: &[u8]) -> Result<(u32, u32, usize), GatewayFault> {
    if bytes.len() < 12 || bytes.first() != Some(&0xff) || bytes.get(1) != Some(&0xd8) {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let mut offset = 2usize;
    let mut result: Option<(u32, u32)> = None;
    let mut saw_sos = false;
    while offset < bytes.len() {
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
            let Some((w, h)) = result else {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            };
            if !saw_sos {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            return Ok((w, h, offset));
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
            if result.is_none() || seg_len < 6 {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            offset += seg_len;
            // Scan entropy-coded scan stream until the next non-stuffed, non-restart marker.
            let mut found_next_marker = false;
            let mut has_scan_data = false;
            while offset < bytes.len() {
                if bytes.get(offset) != Some(&0xff) {
                    has_scan_data = true;
                    offset += 1;
                    continue;
                }
                let marker_pos = offset;
                offset += 1;
                while bytes.get(offset) == Some(&0xff) {
                    offset += 1;
                }
                let Some(&m) = bytes.get(offset) else {
                    return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
                };
                if m == 0x00 {
                    has_scan_data = true;
                    offset += 1;
                    continue;
                }
                if (0xd0..=0xd7).contains(&m) {
                    offset += 1;
                    continue;
                }
                offset = marker_pos;
                found_next_marker = true;
                break;
            }
            if !found_next_marker || (!saw_sos && !has_scan_data) {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            if has_scan_data {
                saw_sos = true;
            }
            continue;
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

fn validate_webp(bytes: &[u8]) -> Result<(u32, u32, usize), GatewayFault> {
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
    if riff_size < 26 || riff_size > bytes.len() {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    let Some(container) = bytes.get(..riff_size) else {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    };
    let mut offset = 12usize;
    let mut chunks = 0usize;
    let mut canvas: Option<(u32, u32)> = None;
    let mut pixels: Option<(u32, u32)> = None;
    while offset.saturating_add(8) <= container.len() {
        chunks += 1;
        if chunks > MAX_PNG_WEBP_CHUNKS {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        let kind = container
            .get(offset..offset + 4)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        let size = read_u32_le(container, offset + 4)
            .and_then(|s| usize::try_from(s).ok())
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        let start = offset + 8;
        let padded = size
            .checked_add(size & 1)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        let next = start
            .checked_add(padded)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
        if size > container.len().saturating_sub(start) || next > container.len() {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
        }
        if kind == b"ANIM" || kind == b"ANMF" {
            return Err(GatewayFault::bad_request("UNSUPPORTED_ANIMATED_IMAGE"));
        }
        if kind == b"VP8X" {
            if offset != 12 || size != 10 {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            let flags = *container
                .get(start)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?;
            if (flags & 2) != 0 {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ANIMATED_IMAGE"));
            }
            let cw = read_u24_le(container, start + 4)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?
                .saturating_add(1);
            let ch = read_u24_le(container, start + 7)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?
                .saturating_add(1);
            canvas = Some((cw, ch));
        } else if kind == b"VP8 " || kind == b"VP8L" {
            if pixels.is_some() || (canvas.is_none() && offset != 12) {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
            }
            if kind == b"VP8 "
                && size >= 10
                && container.get(start).is_some_and(|&b| (b & 1) == 0)
                && container.get(start + 3..start + 6) == Some(&[0x9d, 0x01, 0x2a][..])
            {
                let pw = u32::from(
                    read_u16_le(container, start + 6)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?
                        & 0x3fff,
                );
                let ph = u32::from(
                    read_u16_le(container, start + 8)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?
                        & 0x3fff,
                );
                pixels = Some((pw, ph));
            } else if kind == b"VP8L" && size >= 5 && container.get(start) == Some(&0x2f) {
                let b1 = u32::from(
                    *container
                        .get(start + 1)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let b2 = u32::from(
                    *container
                        .get(start + 2)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let b3 = u32::from(
                    *container
                        .get(start + 3)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_BYTES"))?,
                );
                let b4 = u32::from(
                    *container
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
    let Some((pw, ph)) = pixels else {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    };
    if offset != container.len() || canvas.is_some_and(|c| c != (pw, ph)) {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_BYTES"));
    }
    Ok((pw, ph, riff_size))
}

/// Bounded zero-dependency GIF87a/GIF89a structural validator (strict trailing bytes).
fn validate_gif(bytes: &[u8]) -> Result<(u32, u32, usize), GatewayFault> {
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
    Ok((width, height, bytes.len()))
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
