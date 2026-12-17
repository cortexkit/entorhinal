//! RFC 8785 serialization with strict, recursive duplicate-key detection.
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256};
use std::{fmt, ops::Range};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonError {
    InvalidJson,
    NumberOutOfRange,
}
impl fmt::Display for JsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for JsonError {}

/// Hashes a canonical JSON array in order without retaining its elements.
pub struct ArrayDigest {
    hash: Sha256,
    nonempty: bool,
}

impl Default for ArrayDigest {
    fn default() -> Self {
        Self {
            hash: Sha256::new_with_prefix(b"["),
            nonempty: false,
        }
    }
}

impl ArrayDigest {
    pub fn push(&mut self, value: &Value) -> Result<(), JsonError> {
        let canonical = to_string(value)?;
        if self.nonempty {
            self.hash.update(b",");
        }
        self.hash.update(canonical.as_bytes());
        self.nonempty = true;
        Ok(())
    }

    pub fn finish(mut self) -> String {
        self.hash.update(b"]");
        format!("{:x}", self.hash.finalize())
    }
}
struct Strict(Value, Vec<String>);
impl<'de> Deserialize<'de> for Strict {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct StrictVisitor;
        impl<'de> Visitor<'de> for StrictVisitor {
            type Value = Strict;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("JSON without duplicate keys")
            }
            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Strict, E> {
                Ok(Strict(Value::Bool(v), Vec::new()))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Strict, E> {
                Ok(Strict(Value::Null, Vec::new()))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Strict, E> {
                Ok(Strict(v.into(), Vec::new()))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Strict, E> {
                Ok(Strict(v.into(), Vec::new()))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Strict, E> {
                Number::from_f64(v)
                    .map(|n| Strict(Value::Number(n), Vec::new()))
                    .ok_or_else(|| E::custom("nonfinite number"))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Strict, E> {
                Ok(Strict(v.into(), Vec::new()))
            }
            fn visit_string<E: de::Error>(self, v: String) -> Result<Strict, E> {
                Ok(Strict(v.into(), Vec::new()))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Strict, A::Error> {
                let mut v = Vec::new();
                while let Some(Strict(x, _)) = a.next_element()? {
                    v.push(x);
                }
                Ok(Strict(Value::Array(v), Vec::new()))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Strict, A::Error> {
                let mut m = Map::new();
                let mut source_keys = Vec::new();
                while let Some(k) = a.next_key::<String>()? {
                    if m.contains_key(&k) {
                        return Err(de::Error::custom("duplicate key"));
                    }
                    let Strict(v, _) = a.next_value()?;
                    source_keys.push(k.clone());
                    m.insert(k, v);
                }
                Ok(Strict(Value::Object(m), source_keys))
            }
        }
        d.deserialize_any(StrictVisitor)
    }
}
pub fn parse(text: &str) -> Result<Value, JsonError> {
    serde_json::from_str::<Strict>(text)
        .map(|v| v.0)
        .map_err(|_| JsonError::InvalidJson)
}
/// Parse a signed document, accepting only plain integers in the safe range.
/// General JSON and RFC 8785 canonicalization still use `parse`.
pub fn parse_signed(text: &str) -> Result<Value, JsonError> {
    parse_signed_ordered(text).map(|v| v.0)
}
pub(crate) fn parse_signed_ordered(text: &str) -> Result<(Value, Vec<String>), JsonError> {
    if number_spans(text).any(|span| !plain_safe_integer(&text[span])) {
        return Err(JsonError::InvalidJson);
    }
    serde_json::from_str::<Strict>(text)
        .map(|v| (v.0, v.1))
        .map_err(|_| JsonError::InvalidJson)
}
fn plain_safe_integer(token: &str) -> bool {
    token != "-0"
        && token
            .parse::<i64>()
            .is_ok_and(|n| n.unsigned_abs() <= crate::MAX_SAFE_INTEGER)
}

fn string_end(bytes: &[u8], start: usize) -> usize {
    let mut i = start + 1;
    while i < bytes.len() && bytes[i] != b'"' {
        if bytes[i] == b'\\' {
            i += 1;
        }
        i += 1;
    }
    i + 1
}

fn number_spans(text: &str) -> impl Iterator<Item = Range<usize>> + '_ {
    let bytes = text.as_bytes();
    let mut i = 0;
    std::iter::from_fn(move || {
        while i < bytes.len() {
            match bytes[i] {
                b'"' => i = string_end(bytes, i),
                b'-' | b'0'..=b'9' => {
                    let start = i;
                    i += 1;
                    while i < bytes.len()
                        && matches!(bytes[i], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
                    {
                        i += 1;
                    }
                    return Some(start..i);
                }
                _ => i += 1,
            }
        }
        None
    })
}

/// Recover the field path even for a JSON number that overflows binary64.
/// Replace only valid number tokens with a float marker that manifest validation
/// will refuse. The strict parser still checks syntax and duplicate keys.
pub(crate) fn parse_with_overflow_markers(text: &str) -> Result<Value, JsonError> {
    parse_recording_overflows(text, |_| {})
}

pub(crate) fn parse_recording_overflows(
    text: &str,
    mut record: impl FnMut(Range<usize>),
) -> Result<Value, JsonError> {
    let mut rewritten = String::new();
    let mut end = 0;
    for span in number_spans(text) {
        let token = &text[span.clone()];
        if !plain_safe_integer(token)
            && serde_json::from_str::<de::IgnoredAny>(token).is_ok()
            && serde_json::from_str::<Number>(token).is_err()
        {
            record(span.clone());
            rewritten.push_str(&text[end..span.start]);
            rewritten.push_str("0.0");
            end = span.end;
        }
    }
    if end == 0 {
        return Err(JsonError::InvalidJson);
    }
    rewritten.push_str(&text[end..]);
    parse(&rewritten)
}

/// Visit overflow pointers in the original document. Use only after the strict
/// reparse succeeded: replacing valid number tokens leaves the structure intact.
pub(crate) fn visit_overflow_paths(
    bytes: &[u8],
    overflows: &[Range<usize>],
    mut visit: impl FnMut(&str),
) {
    struct Container {
        path_len: usize,
        index: Option<usize>,
    }

    let mut path = String::new();
    let mut stack: Vec<Container> = Vec::new();
    let mut i = 0;
    for overflow in overflows {
        while i < overflow.start {
            match bytes[i] {
                b'{' | b'[' => {
                    let index = (bytes[i] == b'[').then_some(0);
                    stack.push(Container {
                        path_len: path.len(),
                        index,
                    });
                    if index.is_some() {
                        path.push_str("/0");
                    }
                }
                b'}' | b']' => path.truncate(stack.pop().expect("validated container").path_len),
                b',' => {
                    let container = stack.last_mut().expect("validated container");
                    path.truncate(container.path_len);
                    if let Some(index) = &mut container.index {
                        *index += 1;
                        path.push('/');
                        path.push_str(&index.to_string());
                    }
                }
                b'"' => {
                    let end = string_end(bytes, i);
                    let after = bytes[end..].iter().find(|byte| !byte.is_ascii_whitespace());
                    if after == Some(&b':') {
                        let key: String =
                            serde_json::from_slice(&bytes[i..end]).expect("validated object key");
                        path.push('/');
                        path.push_str(&key.replace('~', "~0").replace('/', "~1"));
                    }
                    i = end;
                    continue;
                }
                _ => {}
            }
            i += 1;
        }
        visit(&path);
        i = overflow.end;
    }
}

pub fn canonicalize(text: &str) -> Result<String, JsonError> {
    to_string(&parse(text)?)
}
pub fn to_string(v: &Value) -> Result<String, JsonError> {
    let mut out = String::new();
    emit(v, &mut out)?;
    Ok(out)
}
fn emit(v: &Value, out: &mut String) -> Result<(), JsonError> {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::String(s) => {
            out.push_str(&serde_json::to_string(s).map_err(|_| JsonError::InvalidJson)?)
        }
        Value::Number(n) => out.push_str(&number(n.as_f64().ok_or(JsonError::NumberOutOfRange)?)?),
        Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i != 0 {
                    out.push(',');
                }
                emit(x, out)?;
            }
            out.push(']');
        }
        Value::Object(m) => {
            let mut keys: Vec<_> = m.keys().collect();
            keys.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
            out.push('{');
            for (i, k) in keys.iter().enumerate() {
                if i != 0 {
                    out.push(',');
                }
                emit(&Value::String((*k).clone()), out)?;
                out.push(':');
                emit(&m[*k], out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}
// Find the shortest rounded decimal that round-trips to the binary64 input,
// then apply ECMAScript's fixed/exponential cutoffs (not Rust's Display cutoffs).
fn number(v: f64) -> Result<String, JsonError> {
    if !v.is_finite() {
        return Err(JsonError::NumberOutOfRange);
    }
    if v == 0.0 {
        return Ok("0".into());
    }
    let x = v.abs();
    let mut chosen = None;
    for precision in 0..17 {
        let s = format!("{x:.precision$e}");
        if s.parse::<f64>().ok() == Some(x) {
            chosen = Some(s);
            break;
        }
    }
    let s = chosen.ok_or(JsonError::NumberOutOfRange)?;
    let (mantissa, exponent) = s.split_once('e').ok_or(JsonError::NumberOutOfRange)?;
    let exponent: i32 = exponent.parse().map_err(|_| JsonError::NumberOutOfRange)?;
    let digits = mantissa.replace('.', "");
    let digits = digits.trim_end_matches('0');
    let k = digits.len() as i32;
    let n = exponent + 1;
    let body = if k <= n && n <= 21 {
        format!("{digits}{}", "0".repeat((n - k) as usize))
    } else if 0 < n && n <= 21 {
        format!("{}.{}", &digits[..n as usize], &digits[n as usize..])
    } else if -6 < n && n <= 0 {
        format!("0.{}{digits}", "0".repeat((-n) as usize))
    } else {
        let mantissa = if k == 1 {
            digits.to_string()
        } else {
            format!("{}.{}", &digits[..1], &digits[1..])
        };
        format!(
            "{mantissa}e{}{exponent}",
            if exponent >= 0 { "+" } else { "" }
        )
    };
    Ok(format!(
        "{}{body}",
        if v.is_sign_negative() { "-" } else { "" }
    ))
}
