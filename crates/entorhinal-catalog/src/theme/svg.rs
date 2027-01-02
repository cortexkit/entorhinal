use super::Rules;
use quick_xml::{
    escape::resolve_xml_entity,
    events::{attributes::Attributes, BytesDecl, BytesStart, Event},
    name::{NamespaceResolver, ResolveResult},
    NsReader, XmlVersion,
};
use serde_json::json;
use std::collections::{BTreeMap, HashSet};

const SVG_NS: &str = "http://www.w3.org/2000/svg";

type Findings = BTreeMap<&'static str, &'static str>;

pub(super) fn rules(bytes: &[u8]) -> Rules {
    let mut findings = Findings::new();
    if std::str::from_utf8(bytes)
        .ok()
        .and_then(|text| scan(text, &mut findings))
        .is_none()
    {
        findings.insert("theme_svg_xml", "well-formed UTF-8 SVG");
    }
    findings
        .into_iter()
        .map(|(rule, limit)| (rule, json!(limit)))
        .collect()
}

fn scan(text: &str, findings: &mut Findings) -> Option<()> {
    if !xml_chars(text) {
        return None;
    }
    let mut reader = NsReader::from_str(text);
    reader.config_mut().check_comments = true;
    reader.config_mut().expand_empty_elements = true;
    let mut version = XmlVersion::Implicit1_0;
    let mut depth = 0usize;
    let mut root = false;
    let mut style = None::<(usize, String)>;
    loop {
        let before = reader.buffer_position();
        match reader.read_event().ok()? {
            Event::Start(tag) => {
                if !qname(tag.name().as_ref()) {
                    return None;
                }
                let resolver = reader.resolver();
                let (namespace, name) = resolver.resolve(tag.name(), true);
                let name = name.as_ref();
                let svg_namespace = match namespace {
                    ResolveResult::Bound(ns) => ns.0 == SVG_NS,
                    ResolveResult::Unbound => false,
                    ResolveResult::Unknown(_) => return None,
                };
                if depth == 0 {
                    if root {
                        return None;
                    }
                    root = true;
                }
                if !svg_namespace
                    || !element_allowed(name)
                    || (depth == 0 && !name.eq_ignore_ascii_case("svg"))
                {
                    findings.insert("theme_svg_element", "SVG element allowlist");
                }
                depth += 1;
                if style.is_none() && name.eq_ignore_ascii_case("style") {
                    style = Some((depth, String::new()));
                }
                attributes(&tag, name, resolver, version, findings)?;
            }
            Event::End(_) => {
                if style.as_ref().is_some_and(|(level, _)| *level == depth) {
                    if let Some((_, css)) = style.take() {
                        check_css(&css, true, findings);
                    }
                }
                depth = depth.checked_sub(1)?;
            }
            Event::Text(text) => {
                let text = text.xml10_content();
                if text.contains("]]>") || (depth == 0 && !text.bytes().all(xml_space)) {
                    return None;
                }
                if let Some((_, css)) = &mut style {
                    css.push_str(&text);
                }
            }
            Event::CData(text) => {
                if depth == 0 {
                    return None;
                }
                if let Some((_, css)) = &mut style {
                    css.push_str(&text.xml10_content());
                }
            }
            Event::GeneralRef(reference) => {
                if depth == 0 {
                    return None;
                }
                let resolved = reference.resolve_char_ref().ok()?;
                let mut buf = [0; 4];
                let text = match resolved {
                    Some(c) => c.encode_utf8(&mut buf),
                    None => resolve_xml_entity(&reference.xml10_content())?,
                };
                if !xml_chars(text) {
                    return None;
                }
                if let Some((_, css)) = &mut style {
                    css.push_str(text);
                }
            }
            Event::Decl(decl) if before == 0 => {
                version = declaration(&decl)?;
            }
            Event::PI(_) | Event::Decl(_) => {
                findings.insert("theme_svg_processing_instruction", "XML declaration only");
            }
            Event::DocType(_) => {
                findings.insert("theme_svg_doctype", "no document type");
            }
            Event::Comment(_) => {}
            Event::Eof => return (root && depth == 0).then_some(()),
            Event::Empty(_) => return None,
        }
    }
}

fn declaration(decl: &BytesDecl<'_>) -> Option<XmlVersion> {
    let version = decl.xml_version().ok()?;
    let mut attrs = Attributes::new(decl, 3);
    attrs.next()?.ok()?;
    let mut last = 0;
    for attr in attrs {
        let attr = attr.ok()?;
        let order = match attr.key.as_ref() {
            "encoding" if attr.value.eq_ignore_ascii_case("utf-8") => 1,
            "standalone" if matches!(attr.value.as_ref(), "yes" | "no") => 2,
            _ => return None,
        };
        if order <= last {
            return None;
        }
        last = order;
    }
    Some(version)
}

fn xml_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r')
}

fn xml_chars(s: &str) -> bool {
    s.chars().all(|c| matches!(c, '\t' | '\r' | '\n' | '\u{20}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}'))
}

fn qname(name: &str) -> bool {
    fn start(c: char) -> bool {
        matches!(c, 'A'..='Z' | 'a'..='z' | '_' | '\u{c0}'..='\u{d6}' | '\u{d8}'..='\u{f6}'
            | '\u{f8}'..='\u{2ff}' | '\u{370}'..='\u{37d}' | '\u{37f}'..='\u{1fff}'
            | '\u{200c}'..='\u{200d}' | '\u{2070}'..='\u{218f}' | '\u{2c00}'..='\u{2fef}'
            | '\u{3001}'..='\u{d7ff}' | '\u{f900}'..='\u{fdcf}' | '\u{fdf0}'..='\u{fffd}'
            | '\u{10000}'..='\u{effff}')
    }
    fn part(s: &str) -> bool {
        let mut chars = s.chars();
        chars.next().is_some_and(start)
            && chars.all(|c| {
                start(c)
                    || matches!(c,
            '-' | '.' | '0'..='9' | '\u{b7}' | '\u{300}'..='\u{36f}' | '\u{203f}'..='\u{2040}')
            })
    }
    name.split_once(':')
        .map_or_else(|| part(name), |(prefix, local)| part(prefix) && part(local))
}

fn attributes(
    tag: &BytesStart<'_>,
    name: &str,
    resolver: &NamespaceResolver,
    version: XmlVersion,
    findings: &mut Findings,
) -> Option<()> {
    let mut expanded_names = HashSet::new();
    for attr in tag.attributes() {
        let attr = attr.ok()?;
        if !qname(attr.key.as_ref()) || attr.value.contains('<') {
            return None;
        }
        let value = attr.normalized_value(version).ok()?;
        if !xml_chars(&value) {
            return None;
        }
        if attr.key.as_ref() == "xmlns" || attr.key.as_ref().starts_with("xmlns:") {
            check_css(&value, false, findings);
            continue;
        }
        let (namespace, key) = resolver.resolve(attr.key, false);
        let key = key.into_inner();
        let namespace = match namespace {
            ResolveResult::Bound(ns) => Some(ns.0),
            ResolveResult::Unbound => None,
            ResolveResult::Unknown(_) => return None,
        };
        if !expanded_names.insert((namespace, key)) {
            return None;
        }
        if key.get(..2).is_some_and(|p| p.eq_ignore_ascii_case("on")) {
            findings.insert("theme_svg_event_handler", "no event handlers");
        }
        if [
            "base",
            "srcset",
            "ping",
            "action",
            "formaction",
            "poster",
            "data",
        ]
        .iter()
        .any(|a| key.eq_ignore_ascii_case(a))
        {
            findings.insert(
                "theme_svg_attribute",
                "no base, srcset, ping, action, formaction, poster or data",
            );
        } else if (key.eq_ignore_ascii_case("href") || key.eq_ignore_ascii_case("src"))
            && !address(&value, name.eq_ignore_ascii_case("image"))
        {
            findings.insert("theme_svg_address", "fragment or raster data picture");
        }
        check_css(&value, key.eq_ignore_ascii_case("style"), findings);
    }
    Some(())
}

fn element_allowed(name: &str) -> bool {
    [
        "svg",
        "g",
        "defs",
        "symbol",
        "use",
        "title",
        "desc",
        "style",
        "image",
        "path",
        "rect",
        "circle",
        "ellipse",
        "line",
        "polyline",
        "polygon",
        "text",
        "tspan",
        "textPath",
        "linearGradient",
        "radialGradient",
        "stop",
        "pattern",
        "clipPath",
        "mask",
        "marker",
        "filter",
        "feBlend",
        "feColorMatrix",
        "feComponentTransfer",
        "feComposite",
        "feConvolveMatrix",
        "feDiffuseLighting",
        "feDisplacementMap",
        "feDistantLight",
        "feDropShadow",
        "feFlood",
        "feFuncA",
        "feFuncB",
        "feFuncG",
        "feFuncR",
        "feGaussianBlur",
        "feImage",
        "feMerge",
        "feMergeNode",
        "feMorphology",
        "feOffset",
        "fePointLight",
        "feSpecularLighting",
        "feSpotLight",
        "feTile",
        "feTurbulence",
    ]
    .iter()
    .any(|tag| name.eq_ignore_ascii_case(tag))
}

fn address(value: &str, allow_raster: bool) -> bool {
    let value = value.trim_ascii();
    value
        .strip_prefix('#')
        .is_some_and(|fragment| !fragment.is_empty())
        || (allow_raster && raster_data(value))
}

fn raster_data(value: &str) -> bool {
    let Some((mime, payload)) = value.split_once(',') else {
        return false;
    };
    if !mime.eq_ignore_ascii_case("data:image/png;base64")
        && !mime.eq_ignore_ascii_case("data:image/jpeg;base64")
    {
        return false;
    }
    let data = payload.trim_end_matches('=');
    !data.is_empty()
        && payload.len() % 4 == 0
        && payload.len() - data.len() <= 2
        && data
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
}

fn check_css(value: &str, style: bool, findings: &mut Findings) {
    if !value.bytes().any(|b| matches!(b, b'(' | b'@' | b'\\')) {
        return;
    }
    if value.contains('\\') {
        findings.insert("theme_svg_css_escape", "no backslash");
    }
    let css = value.to_ascii_lowercase();
    if style
        && css.match_indices('@').any(|(i, _)| {
            css.as_bytes()
                .get(i + 1)
                .is_some_and(|b| b.is_ascii_alphabetic() || *b >= 0x80 || matches!(b, b'-' | b'_'))
        })
    {
        findings.insert("theme_svg_css_at_rule", "no CSS at-rules");
    }
    if ["image-set(", "image(", "src("]
        .iter()
        .any(|f| css.contains(f))
    {
        findings.insert("theme_svg_css_function", "no image-set(), image() or src()");
    }
    let mut tail = css.as_str();
    while let Some((_, rest)) = tail.split_once("url(") {
        let Some((value, next)) = url_argument(rest) else {
            findings.insert("theme_svg_style_url", "fragment or raster data picture");
            break;
        };
        if !address(value, true) {
            findings.insert("theme_svg_style_url", "fragment or raster data picture");
            break;
        }
        tail = next;
    }
}

fn url_argument(value: &str) -> Option<(&str, &str)> {
    let value = value.trim_ascii_start();
    if let Some(quote @ ('\'' | '"')) = value.chars().next() {
        let (url, rest) = value.get(1..)?.split_once(quote)?;
        Some((url, rest.trim_ascii_start().strip_prefix(')')?))
    } else {
        value.split_once(')')
    }
}
