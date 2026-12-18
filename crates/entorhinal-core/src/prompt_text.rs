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

fn push_visible(text: &mut String, ch: char) {
    if is_invisible(ch) {
        text.extend(ch.escape_unicode());
    } else {
        text.push(ch);
    }
}

fn push_escaped(text: &mut String, ch: char) {
    if ch == '\\' {
        text.push_str("\\\\");
    } else {
        push_visible(text, ch);
    }
}

/// Show invisible characters as Unicode escapes without changing literal backslashes.
pub fn escape_untrusted(raw: &str) -> String {
    let mut text = String::with_capacity(raw.len());
    for ch in raw.chars() {
        push_visible(&mut text, ch);
    }
    text
}

/// Fit a raw field into a character budget without keeping a partial escape.
pub fn escape_prefix(raw: &str, limit: usize) -> String {
    let mut text = String::new();
    let mut used = 0;
    for ch in raw.chars() {
        let start = text.len();
        push_visible(&mut text, ch);
        used += text[start..].chars().count();
        if used > limit {
            text.truncate(start);
            break;
        }
    }
    text
}

/// Quote a raw field that traditionally escapes literal backslashes.
pub fn quote_untrusted(raw: &str) -> String {
    quote_with(raw, push_escaped)
}

/// Quote display text while preserving literal backslashes, such as Windows path separators.
pub fn quote_verbatim(raw: &str) -> String {
    quote_with(raw, push_visible)
}

/// Quote a filesystem path, marking each component's leading and trailing ASCII
/// spaces with `␠`. Both separator spellings are recognized so a prompt can show
/// a foreign path.
pub fn quote_path(raw: &str) -> String {
    let mut marked = String::with_capacity(raw.len());
    for segment in raw.split_inclusive(['/', '\\']) {
        let (component, separator) = match segment.chars().last() {
            Some('/' | '\\') => (&segment[..segment.len() - 1], &segment[segment.len() - 1..]),
            _ => (segment, ""),
        };
        push_marked_path_component(&mut marked, component);
        marked.push_str(separator);
    }
    quote_verbatim(&marked)
}

fn push_marked_path_component(text: &mut String, component: &str) {
    let leading_end = component.len() - component.trim_start_matches(' ').len();
    let trailing_start = component.trim_end_matches(' ').len();
    for (offset, ch) in component.char_indices() {
        if ch == ' ' && (offset < leading_end || offset >= trailing_start) {
            text.push('␠');
        } else {
            text.push(ch);
        }
    }
}

/// Preserve the non-printable escapes of Rust's Debug-quoted fields, but use
/// the same Unicode spelling for controls and bidirectional formatting as other prompts.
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

/// Escape delimiters and literal backslashes in a label enclosed in `‹` and `›`.
pub fn escape_label(raw: &str) -> String {
    escape_label_with(raw, push_escaped)
}

/// Escape delimiters in a label enclosed in `‹` and `›`, leaving backslashes as typed.
pub fn escape_verbatim_label(raw: &str) -> String {
    escape_label_with(raw, push_visible)
}

fn escape_label_with(raw: &str, push: impl Fn(&mut String, char)) -> String {
    let mut text = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if matches!(ch, '‹' | '›') {
            text.extend(ch.escape_unicode());
        } else {
            push(&mut text, ch);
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
    fn prompt_text_escape_renders_invisible_scalars_and_preserves_all_others() {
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
            } else {
                assert!(escaped.starts_with(ch) && escaped.len() == ch.len_utf8());
            }
        }
        assert_eq!(escape_untrusted("A\\B\n"), r"A\B\u{a}");
        assert_eq!(escape_prefix("A\\B\n", 3), r"A\B");
        assert_eq!(quote_untrusted("a\"b"), r#""a\"b""#);
        assert_eq!(
            quote_untrusted("\\u{202e}\u{202e}"),
            r#""\\u{202e}\u{202e}""#
        );
        assert_eq!(quote_verbatim("\\u{202e}\u{202e}"), r#""\u{202e}\u{202e}""#);
        assert_eq!(escape_label("‹name›"), r"\u{2039}name\u{203a}");
        assert_eq!(escape_prefix("abc\u{202e}d", 10), "abc");
        assert_eq!(escape_prefix("abc\u{202e}d", 11), r"abc\u{202e}");
    }
}
