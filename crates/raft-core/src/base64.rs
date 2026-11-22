//! Standard padded base64 for `InstallSnapshot` chunk payloads.

fn digit(value: u32) -> char {
    let value = u8::try_from(value & 63).unwrap_or_default();
    char::from(match value {
        0..=25 => b'A' + value,
        26..=51 => b'a' + value - 26,
        52..=61 => b'0' + value - 52,
        62 => b'+',
        _ => b'/',
    })
}

fn value(digit: u8) -> Option<u32> {
    let value = match digit {
        b'A'..=b'Z' => digit - b'A',
        b'a'..=b'z' => digit - b'a' + 26,
        b'0'..=b'9' => digit - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => return None,
    };
    Some(u32::from(value))
}

#[must_use]
pub fn encode(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for group in bytes.chunks(3) {
        let byte = |i: usize| u32::from(group.get(i).copied().unwrap_or_default());
        let bits = (byte(0) << 16) | (byte(1) << 8) | byte(2);
        for (position, shift) in [18, 12, 6, 0].into_iter().enumerate() {
            text.push(if position <= group.len() {
                digit(bits >> shift)
            } else {
                '='
            });
        }
    }
    text
}

/// `None` for anything but canonical padded base64.
#[must_use]
pub fn decode(text: &str) -> Option<Vec<u8>> {
    let text = text.as_bytes();
    if !text.len().is_multiple_of(4) {
        return None;
    }
    let groups = text.len() / 4;
    let mut bytes = Vec::with_capacity(groups * 3);
    for (index, group) in text.chunks(4).enumerate() {
        let padding = group
            .iter()
            .rev()
            .take_while(|digit| **digit == b'=')
            .count();
        if padding > 2 || (padding > 0 && index + 1 != groups) {
            return None;
        }
        let mut bits = 0u32;
        for digit in group.get(..4 - padding)? {
            bits = (bits << 6) | value(*digit)?;
        }
        bits <<= 6 * (u32::from(padding == 1) + 2 * u32::from(padding == 2));
        let [_, a, b, c] = bits.to_be_bytes();
        let decoded = [a, b, c];
        let kept = decoded.get(..3 - padding)?;
        // Reject non-zero bits hidden under the padding.
        if decoded.get(3 - padding..)?.iter().any(|byte| *byte != 0) {
            return None;
        }
        bytes.extend_from_slice(kept);
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::{decode, encode};

    #[test]
    fn round_trips_every_padding_length_and_rejects_noncanonical_text() {
        for (raw, text) in [
            (&b""[..], ""),
            (b"f", "Zg=="),
            (b"fo", "Zm8="),
            (b"foo", "Zm9v"),
            (b"efgh", "ZWZnaA=="),
            (&[0xff, 0xfe, 0x00], "//4A"),
        ] {
            assert_eq!(encode(raw), text);
            assert_eq!(decode(text).as_deref(), Some(raw));
        }
        for bad in ["Zg", "Zg=a", "Z===", "Zh==", "Zg==Zg==", "Zm9*", "Zm8=Zm9v"] {
            assert_eq!(decode(bad), None, "{bad}");
        }
    }
}
