//! Independent test oracle for the JSON bodies sent to Cingulate. The upstream
//! decoder is not published as a dependency, so this ports its generic-consent
//! rules from cingulate-decode 0.4.0 at Cingulate commit 7a1c32c. The source is
//! `crates/cingulate-decode/src/lib.rs` in the cortexkit/cingulate repository;
//! all `lib.rs` citations below refer to that file at that revision, except
//! that `at_console` follows commit 99bd6c2, which removed it: a body that
//! carries it is now an unknown member and is refused. Requester
//! identity admission, phone answering and permission-ask kinds are outside the
//! generic JSON decoder and are not part of this oracle.
//!
//! A pick section's `grant` follows Approvals' `option-grant/v1`: the
//! published `cingulate-grant` crate checks the offer itself, and this file
//! checks how the offers fit their card.

use serde::Deserialize;
use serde_json::Value;

// Cingulate decoder lib.rs:17-46: nested objects reject unknown fields,
// and their members must be strings.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OptionBody {
    id: String,
    label: String,
    effect: String,
    detail: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    kind: String,
    label: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fact {
    label: String,
    value: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Preview {
    label: String,
    text: String,
}

// Cingulate decoder lib.rs:62-117: reject unknown request fields; accept
// optional uninterpreted JSON and default-empty facts. The 0.34.0 decoder
// accepts an optional i64 expiry in milliseconds.
// Retain package/flow payload fields so their use on a consent card is rejected
// by the same semantic rule as upstream, not by an unknown-field check.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    package: Option<Value>,
    flow_install: Option<serde_json::Map<String, Value>>,
    flow_decision: Option<serde_json::Map<String, Value>>,
    kind: String,
    title: String,
    prompt: String,
    options: Vec<OptionBody>,
    default: String,
    urgency: String,
    dedup_key: Option<String>,
    requester_ref: Option<Value>,
    on_expiry: String,
    material_damage: bool,
    scope: Option<Value>,
    duration: Option<Value>,
    args_digest: Option<String>,
    late_execution: String,
    session_ref: Option<String>,
    parent_session_ref: Option<String>,
    target: Target,
    #[serde(default)]
    facts: Vec<Fact>,
    preview: Option<Preview>,
    expires_in_ms: Option<i64>,
    #[serde(rename = "requestedSchema")]
    requested_schema: Option<Value>,
    binding: Option<Value>,
    card_picks: Option<Value>,
    picks_digest: Option<String>,
    require_presence: Option<bool>,
    applies_to: Option<String>,
    everyday: Option<bool>,
}

pub(crate) fn decode(body: Value) -> Result<Value, &'static str> {
    validate_applies_to(body.get("applies_to"))?;
    // Cingulate decoder lib.rs:119-145: a present requester_ref, including null, is strictly
    // printable ASCII.
    if let Some(reference) = body.get("requester_ref") {
        if !reference.as_str().is_some_and(|s| {
            (1..=128).contains(&s.len()) && s.bytes().all(|b| (b' '..=b'~').contains(&b))
        }) {
            return Err("elicitation_invalid_request");
        }
    }
    let request: Request =
        serde_json::from_value(body.clone()).map_err(|_| "elicitation_invalid_request")?;
    decode_picks(&body, &request)?;
    // Cingulate decoder lib.rs:216-235,255-261: foreign bodies and choose effects are forbidden
    // on consent; this port deliberately handles only kind consent.
    if request.kind != "consent" {
        return Err("elicitation_unknown_kind");
    }
    if request.package.is_some()
        || request.flow_install.is_some()
        || request.flow_decision.is_some()
        || request.options.iter().any(|o| o.effect == "choose")
    {
        return Err("elicitation_invalid_request");
    }
    // Cingulate decoder lib.rs:296-312: nonblank title/prompt and option labels;
    // nonempty option ids that are unique within the card.
    if request.title.trim().is_empty()
        || request.prompt.trim().is_empty()
        || request.options.is_empty()
    {
        return Err("elicitation_invalid_request");
    }
    let mut ids = std::collections::HashSet::new();
    for option in &request.options {
        if option.id.trim().is_empty()
            || option.label.trim().is_empty()
            || !ids.insert(option.id.as_str())
        {
            return Err("elicitation_invalid_request");
        }
    }
    // Cingulate decoder lib.rs:313-333: the optional requestedSchema must
    // enumerate exactly the offered option ids.
    if let Some(schema) = request.requested_schema {
        let mut schema_ids = schema
            .pointer("/properties/decision/enum")
            .and_then(Value::as_array)
            .and_then(|a| a.iter().map(Value::as_str).collect::<Option<Vec<_>>>())
            .ok_or("elicitation_invalid_request")?;
        let mut offered = request
            .options
            .iter()
            .map(|o| o.id.as_str())
            .collect::<Vec<_>>();
        schema_ids.sort_unstable();
        offered.sort_unstable();
        if schema_ids != offered {
            return Err("elicitation_invalid_request");
        }
    }
    // Cingulate decoder lib.rs:334-353: the default must decline, expiry must
    // deny, urgency is low/normal/high, late_execution is execute/notify_only,
    // and any supplied expiry is between one millisecond and 24 hours.
    let default = request
        .options
        .iter()
        .find(|o| o.id == request.default)
        .ok_or("elicitation_invalid_request")?;
    if default.effect != "decline" || request.on_expiry != "deny" {
        return Err("elicitation_fail_closed_required");
    }
    if !matches!(request.urgency.as_str(), "low" | "normal" | "high")
        || !matches!(request.late_execution.as_str(), "execute" | "notify_only")
        || request
            .expires_in_ms
            .is_some_and(|expiry| !(1..=86_400_000).contains(&expiry))
    {
        return Err("elicitation_invalid_request");
    }
    // Cingulate decoder lib.rs:355-365: require either scope or nonblank
    // args_digest, plus nonblank target kind and label.
    if request.scope.is_none()
        && request
            .args_digest
            .as_ref()
            .is_none_or(|s| s.trim().is_empty())
        || request.target.kind.trim().is_empty()
        || request.target.label.trim().is_empty()
    {
        return Err("elicitation_invalid_request");
    }
    // These fields are shape-checked, not semantically restricted by the decoder.
    let _ = (
        request.dedup_key,
        request.requester_ref,
        request.material_damage,
        request.duration,
        request.session_ref,
        request.parent_session_ref,
        request.binding,
        request.applies_to,
        request.everyday,
    );
    for option in request.options {
        let _ = option.detail;
    }
    for fact in request.facts {
        let _ = (fact.label, fact.value);
    }
    if let Some(preview) = request.preview {
        let _ = (preview.label, preview.text);
    }
    // Cingulate decoder lib.rs:178-183: requestedSchema is checked then removed,
    // so an answer-schema change does not replace an otherwise identical card.
    let mut result = body;
    result.as_object_mut().unwrap().remove("requestedSchema");
    Ok(result)
}

// Cingulate 0.41.0 accepts any token of this shape, not just "every_computer".
fn validate_applies_to(value: Option<&Value>) -> Result<Option<&str>, &'static str> {
    let Some(value) = value else { return Ok(None) };
    let token = value.as_str().filter(|token| {
        (1..=64).contains(&token.len())
            && token
                .bytes()
                .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_'))
    });
    token.map(Some).ok_or("elicitation_invalid_request")
}

// Requester contract 0.34.0: the digest is opaque and presence is independent
// of picks. Keep these checks separate from Entorhinal's consumer parser.
fn decode_picks(body: &Value, request: &Request) -> Result<(), &'static str> {
    let invalid = "elicitation_invalid_request";
    let large = "elicitation_card_picks_too_large";
    if request.kind != "consent"
        && ["require_presence", "card_picks", "picks_digest"]
            .into_iter()
            .any(|field| body.get(field).is_some())
    {
        return Err(invalid);
    }
    if body.get("require_presence").is_some() && request.require_presence.is_none() {
        return Err(invalid);
    }
    let Some(picks) = &request.card_picks else {
        return if body.get("card_picks").is_none() && body.get("picks_digest").is_none() {
            Ok(())
        } else {
            Err(invalid)
        };
    };
    if !request.picks_digest.as_deref().is_some_and(|s| {
        (1..=128).contains(&s.len()) && s.bytes().all(|b| (b' '..=b'~').contains(&b))
    }) {
        return Err(invalid);
    }
    check_grants(picks)?;
    let mut picks = picks.clone();
    for section in picks["sections"].as_array_mut().ok_or(invalid)? {
        section.as_object_mut().ok_or(invalid)?.remove("grant");
    }
    let sections = picks["sections"].as_array().ok_or(invalid)?;
    if picks.as_object().is_none_or(|o| o.len() != 1) || sections.is_empty() {
        return Err(invalid);
    }
    if sections.len() > 16 || picks.to_string().len() > 262_144 {
        return Err(large);
    }
    let token = |text: &Value| {
        text.as_str().is_some_and(|s| {
            (1..=64).contains(&s.len())
                && s.bytes()
                    .all(|b| b"abcdefghijklmnopqrstuvwxyz0123456789_-.".contains(&b))
        })
    };
    let label = |text: &Value| -> Result<(), &'static str> {
        let s = text.as_str().ok_or(invalid)?;
        if s.len() > 200 {
            return Err(large);
        }
        if s.is_empty() || s.trim() != s || s.chars().any(char::is_control) {
            return Err(invalid);
        }
        Ok(())
    };
    let mut keys = std::collections::HashSet::new();
    let mut total = 0;
    for section in sections {
        let obj = section.as_object().ok_or(invalid)?;
        if obj.keys().any(|k| {
            ![
                "key",
                "kind",
                "label",
                "provider_module",
                "reads",
                "min",
                "max",
                "options",
            ]
            .contains(&k.as_str())
        }) || !token(&section["key"])
            || !keys.insert(section["key"].as_str().ok_or(invalid)?)
            || !token(&section["kind"])
            || obj.get("provider_module").is_some_and(|v| !token(v))
            || obj.get("reads").is_some_and(|v| !token(v))
        {
            return Err(invalid);
        }
        label(&section["label"])?;
        let options = section["options"].as_array().ok_or(invalid)?;
        total += options.len();
        if total > 500 {
            return Err(large);
        }
        let min = section["min"].as_u64().ok_or(invalid)?;
        let max = section["max"].as_u64().ok_or(invalid)?;
        if options.is_empty() || min > max || max > options.len() as u64 {
            return Err(invalid);
        }
        let mut ids = std::collections::HashSet::new();
        for option in options {
            if option.as_object().is_none_or(|o| o.len() != 2)
                || !token(&option["id"])
                || !ids.insert(option["id"].as_str().ok_or(invalid)?)
            {
                return Err(invalid);
            }
            label(&option["label"])?;
        }
    }
    Ok(())
}

/// Every holder of an offer stands behind an option of its section, and a card
/// offers at most 32 records, each under its own id.
fn check_grants(picks: &Value) -> Result<(), &'static str> {
    let invalid = "elicitation_invalid_request";
    let mut ids = std::collections::HashSet::new();
    for section in picks["sections"].as_array().into_iter().flatten() {
        let Some(grant) = section.get("grant") else {
            continue;
        };
        let offer = cingulate_grant::PickedGrant::decode(grant).map_err(|_| invalid)?;
        let options = section["options"].as_array().ok_or(invalid)?;
        let holders_offered = offer
            .options()
            .flatten()
            .all(|holder| options.iter().any(|option| option["id"] == holder));
        let records = grant["records"].as_array().ok_or(invalid)?;
        if !holders_offered
            || !records
                .iter()
                .all(|record| ids.insert(record["grant_id"].as_str()))
        {
            return Err(invalid);
        }
    }
    if ids.len() > 32 {
        return Err(invalid);
    }
    Ok(())
}
