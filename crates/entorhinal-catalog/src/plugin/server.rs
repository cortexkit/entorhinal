use super::{child, key_provider_pattern, Document, Reason, KEY_PROVIDER_MAX_BYTES};
use crate::Refusal;
use serde_json::{Map, Value};
use std::collections::BTreeSet;

const DOC: Document<'_> = Document("mcp.json");

pub(super) fn check(bytes: &[u8]) -> Result<(), Refusal> {
    let value = DOC.parse(
        Some(bytes),
        "https://agent-plugins.org/schemas/1.1.0/mcp.schema.json",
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
        tools(value, &child(&extension_path, "tools"))?;
    }
    Ok(())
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

fn tools(value: &Value, path: &str) -> Result<(), Refusal> {
    let tools = DOC.object(value, path)?;
    if tools.len() > 256 {
        return Err(DOC.invalid(path, Reason::CountOutOfRange));
    }
    for (name, value) in tools {
        if !(1..=64).contains(&name.len())
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(DOC.invalid(path, Reason::PatternMismatch));
        }
        tool(value, &child(path, name))?;
    }
    Ok(())
}

fn tool(value: &Value, path: &str) -> Result<(), Refusal> {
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
        &["ask_first", "transient_preview", "returns_credentials"],
    )?;
    if tool.get("ask_first").and_then(Value::as_bool) == Some(false)
        && (tool.get("risk").and_then(Value::as_str) != Some("write")
            || tool.contains_key("targets"))
    {
        return Err(DOC.invalid(child(path, "ask_first"), Reason::ValueUnknown));
    }
    if let Some(value) = tool.get("targets") {
        targets(value, &child(path, "targets"))?;
        DOC.required(tool, path, "words")?;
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
    Ok(())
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
