//! Display escaping for untrusted fields in operator presence prompts.

/// Whether a scalar is a control, line separator or bidi formatting character.
pub fn is_invisible(ch: char) -> bool {
    ch.is_control()
        || matches!(
            ch,
            '\u{061c}'
                | '\u{200e}'..='\u{200f}'
                | '\u{2028}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
        )
}

fn push_escaped(text: &mut String, ch: char) {
    match ch {
        '\\' => text.push_str("\\\\"),
        ch if is_invisible(ch) => text.extend(ch.escape_unicode()),
        ch => text.push(ch),
    }
}

/// Escape raw text once, before interpolating it into a prompt. Literal
/// backslashes are doubled so they cannot impersonate a generated escape.
pub fn escape_untrusted(raw: &str) -> String {
    let mut text = String::with_capacity(raw.len());
    for ch in raw.chars() {
        push_escaped(&mut text, ch);
    }
    text
}

/// Fit a raw field into a character budget without keeping a partial escape.
pub fn escape_prefix(raw: &str, limit: usize) -> String {
    let mut text = String::new();
    let mut used = 0;
    for ch in raw.chars() {
        let start = text.len();
        push_escaped(&mut text, ch);
        used += text[start..].chars().count();
        if used > limit {
            text.truncate(start);
            break;
        }
    }
    text
}

/// Quote a raw field, keeping literal quotes distinguishable from the delimiters.
pub fn quote_untrusted(raw: &str) -> String {
    quote_with(raw, push_escaped)
}

/// Preserve the non-printable escapes of Rust's Debug-quoted fields, but use
/// the same Unicode spelling for controls and bidi formatting as other prompts.
pub fn quote_debug(raw: &str) -> String {
    quote_with(raw, |text, ch| {
        if ch.is_ascii() || is_invisible(ch) {
            push_escaped(text, ch);
        } else {
            text.extend(ch.escape_debug());
        }
    })
}

fn quote_with(raw: &str, push: impl Fn(&mut String, char)) -> String {
    let mut text = String::with_capacity(raw.len() + 2);
    text.push('"');
    for ch in raw.chars() {
        if ch == '"' {
            text.push_str("\\\"");
        } else {
            push(&mut text, ch);
        }
    }
    text.push('"');
    text
}

/// Escape a raw label that the prompt encloses in `‹` and `›`.
pub fn escape_label(raw: &str) -> String {
    let mut text = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if matches!(ch, '‹' | '›') {
            text.extend(ch.escape_unicode());
        } else {
            push_escaped(&mut text, ch);
        }
    }
    text
}

#[cfg(any(test, feature = "test-fixtures"))]
#[doc(hidden)]
pub mod fixtures {
    pub const NAME: &str = "Sample Name";
    pub const RAW: &str = "Sample\u{2028}\u{2029}\u{202e}\n Name";
    pub const ESCAPED: &str = r"Sample\u{2028}\u{2029}\u{202e}\u{a} Name";

    pub fn assert_prompt(plain: &str, render: impl Fn(&str) -> String) {
        assert!(plain.contains(NAME));
        assert_eq!(render(NAME), plain);
        assert_eq!(render(RAW), plain.replace(NAME, ESCAPED));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prompt_text_debug_quoting_preserves_private_use_and_normalizes_controls() {
        assert_eq!(
            quote_debug("L'été\u{e000}\\n\n\t\r\0\u{202e}"),
            r#""L'été\u{e000}\\n\u{a}\u{9}\u{d}\u{0}\u{202e}""#,
        );
    }

    #[test]
    fn prompt_text_escape_distinguishes_all_unicode_scalars_from_literal_escapes() {
        let must_escape = [
            0..=0x1f,
            0x7f..=0x9f,
            0x61c..=0x61c,
            0x200e..=0x200f,
            0x2028..=0x202e,
            0x2066..=0x2069,
        ];
        for ch in (0..=0x10ffff).filter_map(char::from_u32) {
            let escaped = escape_untrusted(ch.encode_utf8(&mut [0; 4]));
            if must_escape.iter().any(|range| range.contains(&(ch as u32))) {
                assert_eq!(escaped, format!("\\u{{{:x}}}", ch as u32));
                assert_eq!(escape_untrusted(&escaped), format!("\\{escaped}"));
            } else if ch == '\\' {
                assert_eq!(escaped, r"\\");
            } else {
                assert!(escaped.starts_with(ch) && escaped.len() == ch.len_utf8());
            }
        }
        assert_eq!(quote_untrusted("a\"b"), r#""a\"b""#);
        assert_eq!(escape_label("‹name›"), r"\u{2039}name\u{203a}");
        assert_eq!(escape_prefix("abc\u{202e}d", 10), "abc");
        assert_eq!(escape_prefix("abc\u{202e}d", 11), r"abc\u{202e}");
    }
}
