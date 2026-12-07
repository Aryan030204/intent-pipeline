//! `pipeline.utm.extract_utm`: the utm_* parameters of a page URL, with `urllib.parse.urlsplit` + `parse_qsl`
//! semantics (Python 3.11). Handles the URLs production sends (ASCII, no control characters, no IPv6 brackets);
//! anything else returns `None` so the caller runs the Python implementation, which stays the reference.

use crate::pystr::{py_prefix, py_strip};

pub const UTM_COLUMNS: [&str; 5] = ["utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content"];
const UTM_MAX_LEN: usize = 255;

pub type Utm = [Option<String>; 5];

fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// `urllib.parse.unquote(s.replace('+', ' '))` with encoding utf-8. None when the bytes are not valid UTF-8
/// (Python would substitute U+FFFD; that path is left to Python).
fn unquote_plus(s: &str) -> Option<String> {
    if !s.contains(['%', '+']) {
        return Some(s.to_string());
    }
    let src = s.as_bytes();
    let mut out = Vec::with_capacity(src.len());
    let mut i = 0;
    while i < src.len() {
        match src[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            // `_hextobyte` only decodes a '%' followed by two hex digits; anything else is kept as it is.
            // `_hextobyte` only decodes a '%' followed by two hex digits; anything else is kept as it is.
            b'%' => match (src.get(i + 1).and_then(|b| hex(*b)), src.get(i + 2).and_then(|b| hex(*b))) {
                (Some(h), Some(l)) => {
                    out.push(h * 16 + l);
                    i += 3;
                }
                _ => {
                    out.push(b'%');
                    i += 1;
                }
            },
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

/// Adds the utm values of one query string (`parse_qsl(qs, keep_blank_values=True)`) to `found`. The first
/// occurrence of a key wins even when its value is blank (`seen` marks keys already taken).
fn scan_query(qs: &str, found: &mut Utm, seen: &mut [bool; 5]) -> Option<()> {
    for name_value in qs.split('&') {
        if name_value.is_empty() {
            continue;
        }
        let (name, value) = name_value.split_once('=').unwrap_or((name_value, ""));
        let name = unquote_plus(name)?;
        let key = py_strip(&name).to_lowercase();
        let Some(slot) = UTM_COLUMNS.iter().position(|c| *c == key) else {
            continue;
        };
        if seen[slot] {
            continue;
        }
        let value = unquote_plus(value)?;
        let cleaned = py_strip(&value);
        seen[slot] = true;
        found[slot] = if cleaned.is_empty() { None } else { Some(py_prefix(cleaned, UTM_MAX_LEN).to_string()) };
    }
    Some(())
}

/// `extract_utm(url)` for a str. None = let Python do it.
pub fn extract(url: &str) -> Option<Utm> {
    let empty: Utm = Default::default();
    if !url.is_ascii() || url.bytes().any(|b| b < 0x20 || b == 0x7f) || url.contains(['[', ']']) {
        return None;
    }
    if !url.to_ascii_lowercase().contains("utm_") {
        return Some(empty);
    }
    let url = py_strip(url);
    // urlsplit: the fragment starts at the first '#', the query at the first '?' before it (the netloc and the scheme
    // cannot contain either character).
    let (before_fragment, fragment) = match url.split_once('#') {
        Some((a, b)) => (a, Some(b)),
        None => (url, None),
    };
    let query = before_fragment.split_once('?').map(|(_, q)| q).unwrap_or("");
    let mut found: Utm = Default::default();
    let mut seen = [false; 5];
    scan_query(query, &mut found, &mut seen)?;
    if let Some(fragment) = fragment {
        if let Some((_, fq)) = fragment.split_once('?') {
            scan_query(fq, &mut found, &mut seen)?;
        }
    }
    Some(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[Option<&str>; 5]) -> Utm {
        v.map(|x| x.map(str::to_string))
    }

    #[test]
    fn basic_cases() {
        assert_eq!(extract("https://a.b/x"), Some(Default::default()));
        assert_eq!(
            extract("https://a.b/x?UTM_Source=+ig+&utm_campaign=Winter%20Sale&utm_source=fb#/p?utm_medium=cpc"),
            Some(s(&[Some("ig"), Some("cpc"), Some("Winter Sale"), None, None]))
        );
        assert_eq!(extract("https://a.b/?utm_source=&utm_source=fb"), Some(s(&[None, None, None, None, None])));
        assert_eq!(extract("https://a.b/?utm_term=%zz%4"), Some(s(&[None, None, None, Some("%zz%4"), None])));
        assert_eq!(extract("https://a.b/?utm_term=%ff"), None); // invalid UTF-8: Python's 'replace' path
        assert_eq!(extract("https://[::1]/?utm_source=x"), None);
    }
}
