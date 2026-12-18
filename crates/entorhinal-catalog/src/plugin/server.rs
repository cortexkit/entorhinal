use super::{child, key_provider_pattern, Document, Reason, KEY_PROVIDER_MAX_BYTES};
use crate::{jcs, Refusal};
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
};

const DOC: Document<'_> = Document("mcp.json");

pub(super) fn check(bytes: &[u8]) -> Result<(), Refusal> {
    let mut overflows = Vec::new();
    let value = DOC.parse_with_recovery(
        Some(bytes),
        "https://agent-plugins.org/schemas/1.1.0/mcp.schema.json",
        |text| jcs::parse_recording_overflows(text, |span| overflows.push(span)),
    )?;
    let root = DOC.object(&value, "")?;
    DOC.closed(root, "", &["$schema", "mcpServers"])?;
    let servers_path = "/mcpServers";
    let servers = DOC.object(DOC.required(root, "", "mcpServers")?, servers_path)?;
    let Some((name, value)) = servers.iter().next().filter(|_| servers.len() == 1) else {
        return Err(DOC.invalid(servers_path, Reason::CountOutOfRange));
    };
    let path = child(servers_path, name);
    let server = DOC.object(value, &path)?;
    let transport_path = child(&path, "type");
    match DOC.string(DOC.required(server, &path, "type")?, &transport_path)? {
        "streamable-http" => {}
        "stdio" | "sse" => return Err(DOC.invalid(transport_path, Reason::Unsupported)),
        _ => return Err(DOC.invalid(transport_path, Reason::ValueUnknown)),
    }
    if server.contains_key("headers") {
        return Err(DOC.invalid(child(&path, "headers"), Reason::Unsupported));
    }
    DOC.closed(server, &path, &["type", "url", "extensions"])?;
    let url_path = child(&path, "url");
    let url = DOC.string(DOC.required(server, &path, "url")?, &url_path)?;
    if !valid_url(url) {
        return Err(DOC.invalid(url_path, Reason::UrlInvalid));
    }
    let extensions_path = child(&path, "extensions");
    let extensions =
        DOC.extensions(DOC.required(server, &path, "extensions")?, &extensions_path)?;
    let extension_path = child(&extensions_path, "io.cortexkit");
    let extension = DOC.object(
        DOC.required(extensions, &extensions_path, "io.cortexkit")?,
        &extension_path,
    )?;
    DOC.closed(extension, &extension_path, &["auth", "tools"])?;
    auth(
        DOC.required(extension, &extension_path, "auth")?,
        &child(&extension_path, "auth"),
    )?;
    if let Some(value) = extension.get("tools") {
        let tools_path = child(&extension_path, "tools");
        let overflowed = overflowed_fixed_args(bytes, &overflows, &tools_path);
        tools(value, &tools_path, &overflowed)?;
    }
    Ok(())
}

fn overflowed_fixed_args(
    bytes: &[u8],
    overflows: &[Range<usize>],
    tools_path: &str,
) -> BTreeMap<String, BTreeSet<String>> {
    let mut fixed = BTreeMap::<_, BTreeSet<_>>::new();
    if !overflows.is_empty() {
        let prefix = format!("{tools_path}/");
        jcs::visit_overflow_paths(bytes, overflows, |pointer| {
            let Some(suffix) = pointer.strip_prefix(&prefix) else {
                return;
            };
            let mut tokens = suffix.split('/');
            if let (Some(tool), Some("args_fixed"), Some(key)) =
                (tokens.next(), tokens.next(), tokens.next())
            {
                // Every nested overflow belongs to the enclosing fixed value.
                fixed
                    .entry(tool.to_owned())
                    .or_default()
                    .insert(key.to_owned());
            }
        });
    }
    fixed
}

fn valid_url(value: &str) -> bool {
    // URL parsers can normalize away an empty username/password section or
    // treat a path as the host if the authority is missing.
    let Some((scheme, rest)) = value.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    scheme.eq_ignore_ascii_case("https")
        && !authority.is_empty()
        && !authority.contains('@')
        && !value.contains(|c: char| c == '\\' || c.is_control() || c.is_whitespace())
        && url::Url::parse(value).is_ok_and(|url| url.has_host() && url.fragment().is_none())
}

fn auth(value: &Value, path: &str) -> Result<(), Refusal> {
    let auth = DOC.object(value, path)?;
    let method_path = child(path, "method");
    let method = DOC.string(DOC.required(auth, path, "method")?, &method_path)?;
    let keys: &[&str] = match method {
        "oauth" => &["method", "oauth_profile", "scopes"],
        "api_key" => &["method", "key_provider", "header", "prefix"],
        "none" => &["method"],
        _ => return Err(DOC.invalid(method_path, Reason::ValueUnknown)),
    };
    if method != "oauth" && auth.contains_key("scopes") {
        return Err(DOC.invalid(child(path, "scopes"), Reason::ValueUnknown));
    }
    DOC.closed(auth, path, keys)?;
    let required_string = |key| -> Result<_, Refusal> {
        DOC.string(DOC.required(auth, path, key)?, &child(path, key))
    };
    match method {
        "oauth" => {
            required_string("oauth_profile")?;
            if let Some(value) = auth.get("scopes") {
                scopes(value, &child(path, "scopes"))?;
            }
        }
        "api_key" => {
            let provider = required_string("key_provider")?;
            let provider_path = child(path, "key_provider");
            check_length(provider, &provider_path, 0, KEY_PROVIDER_MAX_BYTES)?;
            if !key_provider_pattern(provider) {
                return Err(DOC.invalid(provider_path, Reason::PatternMismatch));
            }
            let header = required_string("header")?;
            let header_path = child(path, "header");
            check_length(header, &header_path, 1, 64)?;
            if !header.bytes().all(is_tchar)
                || ["Host", "Content-Length", "Transfer-Encoding", "Connection"]
                    .iter()
                    .any(|name| header.eq_ignore_ascii_case(name))
            {
                return Err(DOC.invalid(header_path, Reason::PatternMismatch));
            }
            let prefix = required_string("prefix")?;
            let prefix_path = child(path, "prefix");
            check_length(prefix, &prefix_path, 0, 64)?;
            if !prefix.bytes().all(|byte| matches!(byte, b' '..=b'~')) {
                return Err(DOC.invalid(prefix_path, Reason::PatternMismatch));
            }
        }
        _ => {}
    }
    Ok(())
}

fn is_tchar(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

fn check_length(value: &str, path: &str, min: usize, max: usize) -> Result<(), Refusal> {
    if !(min..=max).contains(&value.len()) {
        return Err(DOC.invalid(path, Reason::LengthOutOfRange));
    }
    Ok(())
}

fn scopes(value: &Value, path: &str) -> Result<(), Refusal> {
    let scopes = DOC.array(value, path)?;
    if !(1..=64).contains(&scopes.len()) {
        return Err(DOC.invalid(path, Reason::CountOutOfRange));
    }
    let mut seen = BTreeSet::new();
    let mut duplicate = None;
    for (i, entry) in scopes.iter().enumerate() {
        let entry_path = format!("{path}/{i}");
        let scope = DOC.string(entry, &entry_path)?;
        check_length(scope, &entry_path, 1, 256)?;
        if !scope
            .bytes()
            .all(|byte| matches!(byte, 0x21 | 0x23..=0x5b | 0x5d..=0x7e))
        {
            return Err(DOC.invalid(entry_path, Reason::PatternMismatch));
        }
        if !seen.insert(scope) && duplicate.is_none() {
            duplicate = Some(entry_path);
        }
    }
    if let Some(path) = duplicate {
        return Err(DOC.invalid(path, Reason::NotUnique));
    }
    Ok(())
}

fn tools(
    value: &Value,
    path: &str,
    overflowed: &BTreeMap<String, BTreeSet<String>>,
) -> Result<(), Refusal> {
    let tools = DOC.object(value, path)?;
    if tools.len() > 256 {
        return Err(DOC.invalid(path, Reason::CountOutOfRange));
    }
    for (name, value) in tools {
        if !(1..=64).contains(&name.len()) || !name_pattern(name) {
            return Err(DOC.invalid(path, Reason::PatternMismatch));
        }
        tool(value, &child(path, name), overflowed.get(name))?;
    }
    Ok(())
}

fn name_pattern(name: &str) -> bool {
    name.bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn tool(value: &Value, path: &str, overflowed: Option<&BTreeSet<String>>) -> Result<(), Refusal> {
    let tool = DOC.object(value, path)?;
    DOC.closed(
        tool,
        path,
        &[
            "risk",
            "ask_first",
            "transient_preview",
            "returns_credentials",
            "targets",
            "words",
            "args_allowed",
            "args_fixed",
            "email_send",
            "unavailable",
        ],
    )?;
    if let Some(value) = tool.get("risk") {
        let risk_path = child(path, "risk");
        if !matches!(
            DOC.string(value, &risk_path)?,
            "read" | "write" | "destructive"
        ) {
            return Err(DOC.invalid(risk_path, Reason::ValueUnknown));
        }
    }
    check_booleans(
        tool,
        path,
        &[
            "ask_first",
            "transient_preview",
            "returns_credentials",
            "email_send",
        ],
    )?;
    if let Some(value) = tool.get("targets") {
        targets(value, &child(path, "targets"))?;
    }
    if let Some(value) = tool.get("words") {
        let words_path = child(path, "words");
        let words = DOC.object(value, &words_path)?;
        DOC.closed(words, &words_path, &["to", "does"])?;
        for key in ["to", "does"] {
            let word_path = child(&words_path, key);
            let word = DOC.string(DOC.required(words, &words_path, key)?, &word_path)?;
            check_length(word, &word_path, 1, 64)?;
            if word.chars().any(char::is_control) {
                return Err(DOC.invalid(word_path, Reason::PatternMismatch));
            }
        }
    }
    let allowed = tool
        .get("args_allowed")
        .map(|value| args_allowed(value, &child(path, "args_allowed")))
        .transpose()?;
    let fixed = tool
        .get("args_fixed")
        .map(|value| args_fixed(value, &child(path, "args_fixed"), overflowed))
        .transpose()?;
    let email_send = tool.get("email_send").and_then(Value::as_bool);
    if email_send == Some(false) {
        return Err(DOC.invalid(child(path, "email_send"), Reason::ValueUnknown));
    }
    if let Some(value) = tool.get("unavailable") {
        let code_path = child(path, "unavailable");
        let code = DOC.string(value, &code_path)?;
        check_length(code, &code_path, 1, 64)?;
        if !code
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_'))
        {
            return Err(DOC.invalid(code_path, Reason::PatternMismatch));
        }
    }

    if tool.contains_key("unavailable") {
        DOC.closed(tool, path, &["risk", "words", "unavailable"])?;
    }
    let ask_first = tool.get("ask_first").and_then(Value::as_bool);
    let risk = tool.get("risk").and_then(Value::as_str);
    let has_targets = tool.contains_key("targets");
    if email_send == Some(true) && (ask_first == Some(false) || risk == Some("read") || has_targets)
    {
        return Err(DOC.invalid(child(path, "email_send"), Reason::ValueUnknown));
    }
    if ask_first == Some(false) && (risk != Some("write") || has_targets) {
        return Err(DOC.invalid(child(path, "ask_first"), Reason::ValueUnknown));
    }
    if has_targets {
        DOC.required(tool, path, "words")?;
    }
    if let (Some(allowed), Some(fixed)) = (allowed, fixed) {
        for key in fixed.keys() {
            if !allowed.contains(key.as_str()) {
                return Err(
                    DOC.invalid(child(&child(path, "args_fixed"), key), Reason::ValueUnknown)
                );
            }
        }
    }
    Ok(())
}

fn args_allowed<'a>(value: &'a Value, path: &str) -> Result<BTreeSet<&'a str>, Refusal> {
    let entries = DOC.array(value, path)?;
    if !(1..=64).contains(&entries.len()) {
        return Err(DOC.invalid(path, Reason::CountOutOfRange));
    }
    let mut names = BTreeSet::new();
    let mut duplicate = None;
    for (i, entry) in entries.iter().enumerate() {
        let entry_path = format!("{path}/{i}");
        let name = DOC.string(entry, &entry_path)?;
        check_length(name, &entry_path, 1, 64)?;
        if !name_pattern(name) {
            return Err(DOC.invalid(entry_path, Reason::PatternMismatch));
        }
        if !names.insert(name) && duplicate.is_none() {
            duplicate = Some(entry_path);
        }
    }
    if let Some(path) = duplicate {
        return Err(DOC.invalid(path, Reason::NotUnique));
    }
    Ok(names)
}

fn args_fixed<'a>(
    value: &'a Value,
    path: &str,
    overflowed: Option<&BTreeSet<String>>,
) -> Result<&'a Map<String, Value>, Refusal> {
    let fixed = DOC.object(value, path)?;
    if !(1..=16).contains(&fixed.len()) {
        return Err(DOC.invalid(path, Reason::CountOutOfRange));
    }
    for (key, value) in fixed {
        if !(1..=64).contains(&key.len()) || !name_pattern(key) {
            return Err(DOC.invalid(path, Reason::PatternMismatch));
        }
        let value_path = child(path, key);
        // The parser's numeric placeholder keeps type checks working; only
        // the recorded overflow path identifies a replaced number.
        if overflowed.is_some_and(|keys| keys.contains(key)) {
            return Err(DOC.invalid(value_path, Reason::ValueUnknown));
        }
        if !within_depth(value, 8) {
            return Err(DOC.invalid(value_path, Reason::LengthOutOfRange));
        }
        let canonical =
            jcs::to_string(value).map_err(|_| DOC.invalid(&value_path, Reason::ValueUnknown))?;
        check_length(&canonical, &value_path, 0, 1_024)?;
    }
    Ok(fixed)
}

fn within_depth(value: &Value, remaining: usize) -> bool {
    match value {
        Value::Array(values) => {
            remaining > 0
                && values
                    .iter()
                    .all(|value| within_depth(value, remaining - 1))
        }
        Value::Object(object) => {
            remaining > 0
                && object
                    .values()
                    .all(|value| within_depth(value, remaining - 1))
        }
        _ => true,
    }
}

fn check_booleans(object: &Map<String, Value>, path: &str, keys: &[&str]) -> Result<(), Refusal> {
    for key in keys {
        if object.get(*key).is_some_and(|value| !value.is_boolean()) {
            return Err(DOC.invalid(child(path, key), Reason::WrongType));
        }
    }
    Ok(())
}

fn targets(value: &Value, path: &str) -> Result<(), Refusal> {
    let targets = DOC.array(value, path)?;
    if !(1..=8).contains(&targets.len()) {
        return Err(DOC.invalid(path, Reason::CountOutOfRange));
    }
    let mut seen = BTreeSet::new();
    for (i, entry) in targets.iter().enumerate() {
        let entry_path = format!("{path}/{i}");
        let target = DOC.object(entry, &entry_path)?;
        DOC.closed(target, &entry_path, &["pointer", "kind", "optional"])?;
        let pointer_path = child(&entry_path, "pointer");
        let pointer = DOC.string(DOC.required(target, &entry_path, "pointer")?, &pointer_path)?;
        check_length(pointer, &pointer_path, 2, 256)?;
        if !valid_pointer(pointer) {
            return Err(DOC.invalid(pointer_path, Reason::PatternMismatch));
        }
        if !seen.insert(pointer) {
            return Err(DOC.invalid(pointer_path, Reason::NotUnique));
        }
        let kind_path = child(&entry_path, "kind");
        let kind = DOC.string(DOC.required(target, &entry_path, "kind")?, &kind_path)?;
        if !matches!(kind, "email" | "web.host") {
            return Err(DOC.invalid(kind_path, Reason::ValueUnknown));
        }
        check_booleans(target, &entry_path, &["optional"])?;
    }
    Ok(())
}

fn valid_pointer(pointer: &str) -> bool {
    let Some(tokens) = pointer.strip_prefix('/') else {
        return false;
    };
    let mut tokens = tokens.split('/');
    while let Some(token) = tokens.next() {
        if token.contains('*') && (token != "*" || tokens.clone().count() != 1) {
            return false;
        }
        if token
            .split('~')
            .skip(1)
            .any(|escape| !escape.starts_with(['0', '1']))
        {
            return false;
        }
    }
    true
}
