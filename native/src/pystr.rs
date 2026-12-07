//! Python `str` semantics that the worker relies on.

/// `str.isspace()` for one character. Rust's `char::is_whitespace` is the Unicode White_Space property; Python also
/// treats the ASCII information separators U+001C..U+001F as whitespace.
#[inline]
pub fn py_isspace(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

/// `s.strip()`
#[inline]
pub fn py_strip(s: &str) -> &str {
    s.trim_matches(py_isspace)
}

/// `len(s)`: code points, not bytes.
#[inline]
pub fn py_len(s: &str) -> usize {
    if s.is_ascii() {
        s.len()
    } else {
        s.chars().count()
    }
}

/// `s[:n]` in code points.
pub fn py_prefix(s: &str, n: usize) -> &str {
    if s.is_ascii() {
        return &s[..s.len().min(n)];
    }
    match s.char_indices().nth(n) {
        Some((byte, _)) => &s[..byte],
        None => s,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_matches_python() {
        assert_eq!(py_strip("\u{1c} a b \u{a0}\u{3000}"), "a b");
        assert_eq!(py_strip("\u{200b}x"), "\u{200b}x"); // zero width space is not whitespace in Python either
        assert_eq!(py_prefix("héllo", 2), "hé");
        assert_eq!(py_len("héllo"), 5);
    }
}
