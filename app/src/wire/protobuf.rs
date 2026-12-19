//! Wire-only protobuf encoder and decoder.

use std::fmt;

pub const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const MAX_FIELDS: usize = 100_000;
const MAX_DEPTH: usize = 32;
const MAX_FIELD_NUM: u32 = 0x1fff_ffff;

/// Whether a singular protobuf field must be present during decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldRequirement {
    Optional,
    Required,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtoError {
    message: String,
}

impl ProtoError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ProtoError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireField<'a> {
    pub number: u32,
    pub wire: u8,
    pub raw: &'a [u8],
    pub payload: &'a [u8],
}

#[must_use]
pub fn encode_varint(mut n: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(10);
    loop {
        let byte = (n & 0x7f) as u8;
        n >>= 7;
        if n != 0 {
            out.push(byte | 0x80);
        } else {
            out.push(byte);
            break;
        }
    }
    out
}

pub fn read_varint(input: &[u8], start: usize) -> Result<(u64, usize), ProtoError> {
    let mut n = 0u64;
    for i in 0..10 {
        let Some(&b) = input.get(start + i) else {
            return Err(ProtoError::new("Truncated varint"));
        };
        if i == 9 && b > 1 {
            return Err(ProtoError::new("Varint overflows uint64"));
        }
        n |= u64::from(b & 0x7f) << (i * 7);
        if (b & 0x80) == 0 {
            return Ok((n, start + i + 1));
        }
    }
    Err(ProtoError::new("Invalid varint"))
}

pub fn length_delimited(number: u32, value: &[u8]) -> Result<Vec<u8>, ProtoError> {
    if value.len() > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds 16 MiB"));
    }
    if !(1..=MAX_FIELD_NUM).contains(&number) {
        return Err(ProtoError::new("Invalid field number"));
    }
    let tag = encode_varint((u64::from(number) << 3) | 2);
    let len = encode_varint(value.len() as u64);
    let total = tag.len() + len.len() + value.len();
    if total > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds 16 MiB"));
    }
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&tag);
    out.extend_from_slice(&len);
    out.extend_from_slice(value);
    Ok(out)
}

pub fn varint_field(number: u32, value: u64) -> Result<Vec<u8>, ProtoError> {
    if !(1..=MAX_FIELD_NUM).contains(&number) {
        return Err(ProtoError::new("Invalid field number"));
    }
    let mut out = encode_varint(u64::from(number) << 3);
    out.extend_from_slice(&encode_varint(value));
    Ok(out)
}

pub fn parse(input: &[u8]) -> Result<Vec<WireField<'_>>, ProtoError> {
    if input.len() > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds 16 MiB"));
    }
    let mut count = 0usize;
    let (fields, _, _) = parse_sequence(input, 0, None, 0, &mut count)?;
    Ok(fields)
}

fn parse_sequence<'a>(
    input: &'a [u8],
    start: usize,
    group: Option<u32>,
    depth: usize,
    count: &mut usize,
) -> Result<(Vec<WireField<'a>>, usize, usize), ProtoError> {
    if depth > MAX_DEPTH {
        return Err(ProtoError::new("Group nesting exceeds limit"));
    }
    let mut fields = Vec::with_capacity(8);
    let mut pos = start;
    while pos < input.len() {
        *count += 1;
        if *count > MAX_FIELDS {
            return Err(ProtoError::new("Too many fields"));
        }
        let begin = pos;
        let (key, next_pos) = read_varint(input, pos)?;
        pos = next_pos;
        let wire = (key & 7) as u8;
        let number = u32::try_from(key >> 3)
            .ok()
            .filter(|n| (1..=MAX_FIELD_NUM).contains(n))
            .ok_or_else(|| ProtoError::new("Invalid field number"))?;
        if wire == 4 {
            if group != Some(number) {
                return Err(ProtoError::new("Unmatched end group"));
            }
            return Ok((fields, pos, begin));
        }
        let mut payload_start = pos;
        let mut payload_end: Option<usize> = None;
        match wire {
            0 => {
                let (_, end) = read_varint(input, pos)?;
                pos = end;
            }
            1 => pos = pos.saturating_add(8),
            5 => pos = pos.saturating_add(4),
            2 => {
                let (size, after_len) = read_varint(input, pos)?;
                let size = usize::try_from(size)
                    .ok()
                    .filter(|&s| s <= MAX_MESSAGE_BYTES)
                    .ok_or_else(|| ProtoError::new("Oversized length"))?;
                payload_start = after_len;
                pos = payload_start.saturating_add(size);
            }
            3 => {
                let (_, end, content_end) =
                    parse_sequence(input, pos, Some(number), depth + 1, count)?;
                payload_end = Some(content_end);
                pos = end;
            }
            _ => return Err(ProtoError::new("Unsupported wire type")),
        }
        let end = payload_end.unwrap_or(pos);
        let (Some(raw), Some(payload)) = (input.get(begin..pos), input.get(payload_start..end))
        else {
            return Err(ProtoError::new("Truncated field"));
        };
        fields.push(WireField {
            number,
            wire,
            raw,
            payload,
        });
    }
    if group.is_some() {
        return Err(ProtoError::new("Unterminated group"));
    }
    Ok((fields, pos, pos))
}

pub fn singular(
    input: &[u8],
    number: u32,
    requirement: FieldRequirement,
) -> Result<Option<&[u8]>, ProtoError> {
    let fields = parse(input)?;
    let found: Vec<_> = fields.into_iter().filter(|f| f.number == number).collect();
    if found.len() > 1 {
        return Err(ProtoError::new(format!(
            "Ambiguous duplicate singular field {number}"
        )));
    }
    let Some(first) = found.first() else {
        if requirement == FieldRequirement::Required {
            return Err(ProtoError::new(format!(
                "Missing required existing field {number}"
            )));
        }
        return Ok(None);
    };
    if first.wire != 2 {
        return Err(ProtoError::new(format!(
            "Field {number} must be length-delimited"
        )));
    }
    Ok(Some(first.payload))
}

pub fn replace_fields(input: &[u8], number: u32, values: &[&[u8]]) -> Result<Vec<u8>, ProtoError> {
    if !(1..=MAX_FIELD_NUM).contains(&number) {
        return Err(ProtoError::new("Invalid field number"));
    }
    let mut replacements = Vec::with_capacity(values.len());
    let mut rep_size = 0usize;
    for val in values {
        let encoded = length_delimited(number, val)?;
        rep_size += encoded.len();
        if rep_size > MAX_MESSAGE_BYTES {
            return Err(ProtoError::new("Replacements exceed 16 MiB"));
        }
        replacements.push(encoded);
    }
    let fields = parse(input)?;
    let mut out = Vec::new();
    let mut inserted = false;
    for f in fields {
        if f.number == number {
            if f.wire != 2 {
                return Err(ProtoError::new(format!(
                    "Field {number} must be length-delimited"
                )));
            }
            if !inserted {
                for r in &replacements {
                    out.extend_from_slice(r);
                }
                inserted = true;
            }
        } else {
            out.extend_from_slice(f.raw);
        }
    }
    if !inserted {
        for r in &replacements {
            out.extend_from_slice(r);
        }
    }
    if out.len() > MAX_MESSAGE_BYTES {
        return Err(ProtoError::new("Message exceeds 16 MiB"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_parses_and_replaces_fields() {
        let mut msg = varint_field(1, 300).unwrap();
        msg.extend_from_slice(&length_delimited(2, b"hello").unwrap());
        let fields = parse(&msg).unwrap();
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].number, 1);
        assert_eq!(read_varint(fields[0].payload, 0).unwrap().0, 300);
        assert_eq!(
            singular(&msg, 2, FieldRequirement::Required).unwrap(),
            Some(b"hello".as_slice())
        );

        let replaced = replace_fields(&msg, 2, &[b"world"]).unwrap();
        assert_eq!(
            singular(&replaced, 2, FieldRequirement::Required).unwrap(),
            Some(b"world".as_slice())
        );
    }

    #[test]
    fn rejects_truncated_oversized_and_unbalanced_fields() {
        let err = |m: &str| Err(ProtoError::new(m));
        // Fixed64, fixed32 and length-delimited payloads that run past the input end.
        assert_eq!(parse(&[0x09, 1, 2, 3]), err("Truncated field"));
        assert_eq!(parse(&[0x0d, 1, 2]), err("Truncated field"));
        assert_eq!(parse(&[0x12, 5, b'a', b'b']), err("Truncated field"));
        let mut oversized = vec![0x12];
        oversized.extend_from_slice(&encode_varint(MAX_MESSAGE_BYTES as u64 + 1));
        assert_eq!(parse(&oversized), err("Oversized length"));
        // Field numbers 0 and 2^29 are outside the protobuf range.
        assert_eq!(parse(&[0x02, 0]), err("Invalid field number"));
        assert_eq!(
            parse(&encode_varint((u64::from(MAX_FIELD_NUM) + 1) << 3)),
            err("Invalid field number")
        );
        // Start group 1 without an end, and closed by the end tag of field 2.
        assert_eq!(parse(&[0x0b, 0x08, 1]), err("Unterminated group"));
        assert_eq!(parse(&[0x0b, 0x14]), err("Unmatched end group"));
        let group = parse(&[0x0b, 0x08, 1, 0x0c]).unwrap();
        assert_eq!(group.len(), 1);
        assert_eq!((group[0].number, group[0].wire), (1, 3));
        assert_eq!(group[0].raw, [0x0b, 0x08, 1, 0x0c]);
        assert_eq!(group[0].payload, [0x08, 1]);
    }
}
