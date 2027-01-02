//! `catalog_consumer.check` with `review: "compact/v2"` for install review v2.
//!
//! A consumer that serves v2 echoes `review: "compact/v2"` and returns typed
//! facts instead of consent text: the flow consumer returns one `flows` entry
//! per requested flow, any other consumer returns `facts`, one entry per
//! added package. A consumer that ignores the request and answers the old shape
//! keeps its `card_section` text as its section, except a flow consumer, which
//! must serve v2 because the review carries no script text.
use super::{
    check_needs, check_refused, decode_reply, dependency_closure, unavailable, wire_package,
    wire_packages, Consumer, Replacements, MAX_CHECKS_IN_FLIGHT, PICKS_GRANT,
};
use crate::{log_client::TransportError, HandlerError};
use entorhinal_catalog::{jcs, record::Manifest, Kind};
use entorhinal_core::catalog_agent::{
    CardPicks, CatalogPin, ConnectionNeed, ConsumerCheck, PreparedPackage,
};
use futures_util::{stream::FuturesOrdered, StreamExt};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const REVIEW: &str = "compact/v2";
/// Optional display text on a flow's access growth entries.
pub(crate) const FLOW_GROWTH_TEXT: &str = "flow.growth_text";
pub(crate) const FLOW_TEMPLATE_TEXT: &str = "flow.template_text";
pub(crate) const FLOW_TEMPLATE_WORDS: &str = "flow.template_words";

/// Each level also accepts the features of the preceding levels.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TemplateWording {
    #[default]
    None,
    Text,
    Words,
}

impl TemplateWording {
    pub(crate) fn features(self) -> impl Iterator<Item = &'static str> {
        [FLOW_TEMPLATE_TEXT, FLOW_TEMPLATE_WORDS]
            .into_iter()
            .take(self as usize)
    }
}

/// Optional reply features this build accepts, sent sorted as the check
/// request's `accepts`. A consumer adds such a member to its reply only when
/// the request lists it, because older builds refuse it. `picks.note` is the
/// optional note on a pick section, and `picks.preselected` lists option ids
/// an app ticks when it opens the review.
pub(crate) const ACCEPTS: &[&str] = &[FLOW_GROWTH_TEXT, "picks.note", "picks.preselected"];
/// One `card_picks` section that asks about several plugins and names them in
/// `packages`. Unlike `ACCEPTS`, this is sent only when the app that prepared
/// the review listed it, because an app that doesn't know the member would show
/// the question without saying which plugins it covers.
pub(crate) const PICKS_PACKAGES: &str = "picks.packages";

/// The members of `card_picks` sections that a check asks for besides those in
/// `ACCEPTS`, because not every reader of the picks can handle them.
#[derive(Clone, Copy, Default)]
pub(crate) struct AcceptedPicks {
    /// See [`PICKS_PACKAGES`].
    pub packages: bool,
    /// See [`super::PICKS_GRANT`].
    pub grant: bool,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct AcceptedFeatures {
    pub picks: AcceptedPicks,
    pub template: TemplateWording,
    pub card_words: bool,
}

/// Each consumer's whole reply, in canonical JSON.
pub(crate) const MAX_CONSUMER_REPLY: usize = 1_048_576;
pub(crate) const MAX_SCRIPT_BYTES: u64 = 1_048_576;

/// A package sent for review, `present` when this exact version is already
/// installed and is shown only for context.
pub(crate) struct ReviewPackage<'a> {
    pub package: &'a PreparedPackage,
    pub present: bool,
    pub before: Option<&'a CatalogPin>,
}

impl ReviewPackage<'_> {
    fn context_only(&self) -> bool {
        // Automations can supply a structured view for a present flow.
        self.present && self.package.pin.kind != Kind::Flow
    }
}

/// A consumer's typed review content.
pub(crate) enum Content {
    /// The flow consumer's per-flow view, one entry per requested flow.
    Flows(Vec<Value>),
    /// Typed per-package facts from any other v2 consumer.
    Facts(Vec<Value>),
    /// An old-shape consumer's consent text.
    Text(String),
}

pub(crate) struct Section {
    pub module_id: String,
    pub card_words: Option<crate::consent_words::ConsumerWords>,
    pub label: String,
    pub content: Content,
    /// Every package this consumer checked, as `(name, version)`.
    pub packages: Vec<(String, String)>,
    pub picks: Option<Value>,
    /// Connection needs with the package each one belongs to.
    pub needs: Vec<(ConnectionNeed, String, String)>,
    pub proof: ConsumerCheck,
    /// Exact packages the consumer checked and said ask for nothing new.
    pub no_new_asks: BTreeSet<(String, String)>,
    /// A need that is not attributable to a plugin keeping its sign-in.
    pub manual_needs: bool,
}

fn violation(module: &str, field: &str, message: &str) -> HandlerError {
    HandlerError {
        code: "consumer_contract_violation".into(),
        message: format!("{module} {message}"),
        detail: Some(json!({"module_id":module,"field":field})),
    }
}

fn label(consumer: &Consumer, checked: &[&ReviewPackage<'_>]) -> String {
    let mut kinds: Vec<_> = checked
        .iter()
        .map(|pkg| match pkg.package.pin.kind {
            Kind::Skill => "Skills",
            Kind::Persona => "Personas",
            Kind::Role => "Roles",
            Kind::Plugin => "Plugins",
            Kind::Ability => "Abilities",
            Kind::Flow => "Flows",
            Kind::MemoryProfile => "Memory profiles",
        })
        .collect();
    kinds.sort_unstable();
    kinds.dedup();
    format!("{} ({})", kinds.join(", "), consumer.display_name)
}

async fn request<'a>(
    consumer: &Consumer,
    plan_id: &str,
    packages: &'a [ReviewPackage<'a>],
    requires: &BTreeMap<String, Vec<String>>,
    replacements: &Replacements,
    connect_ref: Option<&str>,
    accepted: AcceptedFeatures,
) -> (
    Vec<&'a ReviewPackage<'a>>,
    Result<(Value, bool), HandlerError>,
) {
    let required = dependency_closure(
        packages
            .iter()
            .filter(|pkg| !pkg.present && consumer.kinds.contains(&pkg.package.pin.kind))
            .map(|pkg| pkg.package.pin.name.as_str()),
        requires,
    );
    let checked: Vec<_> = packages
        .iter()
        .filter(|pkg| {
            if pkg.context_only() {
                consumer.declared_kinds.contains(&pkg.package.pin.kind)
                    && required.contains(pkg.package.pin.name.as_str())
            } else {
                consumer.kinds.contains(&pkg.package.pin.kind)
            }
        })
        .collect();
    let prepared: Vec<_> = checked.iter().map(|pkg| pkg.package).collect();
    let mut wire = wire_packages(&prepared);
    for (row, pkg) in wire.iter_mut().zip(&checked) {
        if pkg.present {
            row["status"] = json!("present");
        } else if let Some(held) = consumer.replacement(pkg.package, replacements) {
            row["replaces"] = wire_package(held);
        }
    }
    let mut accepts = ACCEPTS.to_vec();
    if accepted.picks.packages {
        accepts.push(PICKS_PACKAGES);
    }
    if accepted.picks.grant {
        accepts.push(PICKS_GRANT);
    }
    if checked
        .iter()
        .any(|pkg| pkg.package.pin.kind == Kind::Flow && pkg.before.is_some())
    {
        accepts.extend(accepted.template.features());
    }
    accepts.sort_unstable();
    let mut params = json!({"plan_id":plan_id,"packages":wire,"review":REVIEW,"accepts":accepts});
    if let Some(connect_ref) = connect_ref {
        params["connect_ref"] = json!(connect_ref);
    }
    let raw_limit = MAX_CONSUMER_REPLY + 4096;
    let words_limit = raw_limit + crate::consent_words::MAX_WORDS;
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        super::check_wire(consumer, params, accepted.card_words, words_limit),
    )
    .await;
    let reply = match response {
        Ok((Ok(bytes), accepted_words)) => {
            // The transport includes an outer result envelope. Bound that before
            // allocating a JSON tree, then measure the result in canonical JSON.
            let limit = if accepted_words {
                words_limit
            } else {
                raw_limit
            };
            if bytes.len() > limit {
                Err(too_large(&checked, &consumer.module))
            } else {
                decode_reply(consumer, &bytes).map(|reply| (reply, accepted_words))
            }
        }
        Ok((
            Err(TransportError::Refusal {
                code,
                message,
                detail,
                ..
            }),
            _,
        )) => {
            let size = jcs::to_string(&json!({"code":code,"message":message,"detail":detail}))
                .map_or(usize::MAX, |response| response.len());
            if size > MAX_CONSUMER_REPLY {
                Err(too_large(&checked, &consumer.module))
            } else if code == "review_too_large" {
                Err(HandlerError {
                    code,
                    message: message
                        .unwrap_or_else(|| "consumer review exceeds its size limit".into()),
                    detail,
                })
            } else {
                Err(unavailable(
                    &consumer.module,
                    TransportError::Refusal {
                        code,
                        message,
                        detail,
                    },
                ))
            }
        }
        Ok((Err(error), _)) => Err(unavailable(&consumer.module, error)),
        Err(error) => Err(unavailable(&consumer.module, error)),
    };
    (checked, reply)
}

/// Runs every consumer's v2 check in parallel and validates the replies in
/// module order, so the first reported problem is deterministic. A pick section
/// may name several plugins or offer a grant only when `accepted` says so.
pub(crate) async fn check(
    consumers: &[Consumer],
    plan_id: &str,
    packages: &[ReviewPackage<'_>],
    requires: &BTreeMap<String, Vec<String>>,
    replacements: &Replacements,
    connect_ref: Option<&str>,
    accepted: AcceptedFeatures,
) -> Result<Vec<Section>, HandlerError> {
    let mut ordered: Vec<_> = consumers
        .iter()
        .filter(|consumer| {
            packages
                .iter()
                .any(|pkg| !pkg.context_only() && consumer.kinds.contains(&pkg.package.pin.kind))
        })
        .collect();
    ordered.sort_by_key(|consumer| consumer.module.as_str());
    let mut calls = FuturesOrdered::new();
    let mut remaining = ordered.iter().copied();
    let request = |consumer| {
        request(
            consumer,
            plan_id,
            packages,
            requires,
            replacements,
            connect_ref,
            accepted,
        )
    };
    for consumer in remaining.by_ref().take(MAX_CHECKS_IN_FLIGHT) {
        calls.push_back(request(consumer));
    }
    let mut sections = Vec::new();
    let mut has_picks = false;
    let mut retained = 0;
    for consumer in ordered.iter().copied() {
        let (checked, reply) = calls.next().await.expect("queued check for module");
        if let Some(next) = remaining.next() {
            calls.push_back(request(next));
        }
        let (mut reply, accepted_words) = reply?;
        let card_words =
            crate::consent_words::take_consumer_words(&mut reply, &consumer.module, accepted_words);
        let size = check_size(&reply, &checked, &consumer.module)?;
        if reply["ok"] != true {
            return Err(check_refused(consumer, reply["refusals"].clone()));
        }
        retained += size;
        if retained > crate::catalog_install_target::review_v2::MAX_REVIEW {
            return Err(HandlerError {
                code: "review_too_large".into(),
                message: "the consumer sections exceed the install review limit".into(),
                detail: Some(
                    json!({"packages":packages.iter().filter(|pkg| !pkg.context_only()).map(|pkg| json!({
                    "package":pkg.package.pin.name,"version":pkg.package.pin.version,
                })).collect::<Vec<_>>()}),
                ),
            });
        }
        // Present dependencies are context for interpreting the added packages,
        // not owners of consent text, facts, picks or connection needs.
        let displayed: Vec<_> = checked
            .into_iter()
            .filter(|pkg| !pkg.context_only())
            .collect();
        let mut section = validate(consumer, &displayed, replacements, &reply, accepted.picks)?;
        section.card_words = card_words;
        if section.picks.is_some() && std::mem::replace(&mut has_picks, true) {
            return Err(violation(
                &consumer.module,
                "card_picks",
                "supplied install-card picks after another consumer",
            ));
        }
        sections.push(section);
    }
    Ok(sections)
}

fn too_large(checked: &[&ReviewPackage<'_>], module: &str) -> HandlerError {
    HandlerError {
        code: "review_too_large".into(),
        message: format!("{module} returned a review over {MAX_CONSUMER_REPLY} bytes"),
        detail: Some(json!({
            "module_id":module,
            "packages":checked.iter().map(|pkg| json!({"package":pkg.package.pin.name,"version":pkg.package.pin.version})).collect::<Vec<_>>(),
        })),
    }
}

fn check_size(
    reply: &Value,
    checked: &[&ReviewPackage<'_>],
    module: &str,
) -> Result<usize, HandlerError> {
    let size = jcs::to_string(reply)
        .map_err(|_| {
            violation(
                module,
                "result",
                "returned a reply that is not canonical JSON",
            )
        })?
        .len();
    if size > MAX_CONSUMER_REPLY {
        Err(too_large(checked, module))
    } else {
        Ok(size)
    }
}

fn validate(
    consumer: &Consumer,
    checked: &[&ReviewPackage<'_>],
    replacements: &Replacements,
    reply: &Value,
    accepted: AcceptedPicks,
) -> Result<Section, HandlerError> {
    let module = consumer.module.as_str();
    let added: Vec<_> = checked.iter().filter(|pkg| !pkg.present).collect();
    let flows_checked = checked.iter().any(|pkg| pkg.package.pin.kind == Kind::Flow);
    let inline_source = reply["flows"].as_array().is_some_and(|flows| {
        flows
            .iter()
            .any(|entry| entry.pointer("/flow/source/text").is_some())
    });
    let mut content = if reply.get("flows").is_some()
        && !inline_source
        && consumer.declared_kinds.contains(&Kind::Flow)
        && flows_checked
    {
        Content::Flows(validate_flows(module, checked, reply)?)
    } else if flows_checked {
        // Only a v2 flow view names each script without carrying its text.
        return Err(HandlerError {
            detail: Some(json!({"module_id":module,"reason":"review_v2_unsupported"})),
            ..unavailable(module, "review_v2_unsupported")
        });
    } else if reply.get("facts").is_some() {
        Content::Facts(validate_facts(consumer, checked, replacements, reply)?)
    } else {
        match reply.get("card_section") {
            Some(Value::String(text)) if !text.trim().is_empty() => Content::Text(text.clone()),
            None | Some(Value::String(_)) if added.is_empty() => Content::Text(String::new()),
            _ => {
                return Err(violation(
                    module,
                    "card_section",
                    "returned no human card text",
                ))
            }
        }
    };
    let mut no_new_asks = if matches!(&content, Content::Text(_)) {
        reply
            .get("package_asks")
            .map(|rows| validate_package_asks(module, checked, rows))
            .transpose()?
            .unwrap_or_default()
    } else {
        if reply.get("package_asks").is_some() {
            return Err(violation(
                module,
                "package_asks",
                "returned package_asks with structured facts or flows",
            ));
        }
        BTreeSet::new()
    };
    let asks_rows = match &mut content {
        Content::Facts(rows) => Some(("package", rows)),
        Content::Flows(rows) => Some(("name", rows)),
        Content::Text(_) => None,
    };
    if let Some((name_key, rows)) = asks_rows {
        for row in rows {
            let asks = row.as_object_mut().expect("validated fact").remove("asks");
            match asks {
                Some(Value::Bool(false)) => {
                    no_new_asks.insert((
                        row[name_key]
                            .as_str()
                            .expect("validated package name")
                            .into(),
                        row["version"]
                            .as_str()
                            .expect("validated package version")
                            .into(),
                    ));
                }
                None | Some(Value::Bool(true)) => (),
                _ => {
                    return Err(violation(
                        module,
                        "asks",
                        "returned a non-boolean asks fact",
                    ))
                }
            }
        }
    }
    let picks = reply
        .get("card_picks")
        .map(|picks| pick_packages(module, checked, picks, accepted.packages))
        .transpose()?;
    let proof_picks = picks
        .as_ref()
        .map(|picks| {
            if accepted.grant {
                CardPicks::from_review_check_with_grants(picks, module)
            } else {
                CardPicks::from_review_check(picks)
            }
        })
        .transpose()?;
    let mut needs = Vec::new();
    let plugin_facts = matches!(&content, Content::Facts(_))
        && checked
            .iter()
            .all(|pkg| pkg.package.pin.kind == Kind::Plugin);
    let top_level_needs = check_needs(reply, module);
    // Plugin facts already name the owner of each need. The top-level list
    // is for legacy readers and stays out of the review, but an unattributed
    // need there must still prevent an automatic update.
    if !plugin_facts {
        let single = match added.as_slice() {
            [only] => Some(*only),
            _ => None,
        };
        for (index, need) in top_level_needs
            .as_ref()
            .map_err(Clone::clone)?
            .iter()
            .enumerate()
        {
            let (name, version) = owner(module, checked, single, &reply["needs"][index])?;
            needs.push((need.clone(), name, version));
        }
    }
    let mut manual_needs = false;
    let mut unchanged = BTreeSet::new();
    // A provider and resource shared by several facts cannot supply ownership.
    let mut need_owners = BTreeMap::new();
    if let Content::Facts(facts) = &content {
        for fact in facts {
            let name = fact["package"].as_str().expect("validated fact package");
            let version = fact["version"].as_str().expect("validated fact version");
            let identity = (name, version);
            let is_plugin_update = checked.iter().any(|pkg| {
                let pin = &pkg.package.pin;
                pin.kind == Kind::Plugin
                    && pkg.before.is_some()
                    && pin.name == name
                    && pin.version == version
            });
            let keeps_sign_in = unchanged_plugin_sign_in(fact, is_plugin_update);
            if keeps_sign_in {
                unchanged.insert(identity);
            }
            let Some(rows) = fact["needs"].as_array() else {
                continue;
            };
            let wrapped = json!({"needs":rows});
            for (row, need) in rows.iter().zip(check_needs(&wrapped, module)?) {
                manual_needs |= !keeps_sign_in;
                let key = (
                    row["provider"].as_str().expect("validated need provider"),
                    row["resource"].as_str(),
                );
                need_owners
                    .entry(key)
                    .and_modify(|owner| {
                        if *owner != Some(identity) {
                            *owner = None;
                        }
                    })
                    .or_insert(Some(identity));
                needs.push((need, name.to_owned(), version.to_owned()));
            }
        }
    }
    manual_needs |= match top_level_needs {
        Err(_) => true,
        Ok(rows) => rows.iter().enumerate().any(|(index, need)| {
            let row = &reply["needs"][index];
            if row
                .get("consumer")
                .is_some_and(|consumer| consumer != module)
            {
                return true;
            }
            let identity = match (row.get("package"), row.get("version")) {
                (Some(Value::String(name)), Some(Value::String(version))) => {
                    Some((name.as_str(), version.as_str()))
                }
                (None, None) => need_owners
                    .get(&(need.provider.as_str(), need.resource.as_deref()))
                    .copied()
                    .flatten(),
                _ => None,
            };
            !identity.is_some_and(|identity| unchanged.contains(&identity))
        }),
    };
    let label = label(consumer, checked);
    let mut card_facts = reply
        .get("card_facts")
        .map(|facts| {
            facts.as_object().cloned().ok_or_else(|| {
                violation(
                    module,
                    "card_facts",
                    "returned card_facts that is not an object",
                )
            })
        })
        .transpose()?
        .or_else(|| match &content {
            Content::Facts(facts) if !facts.is_empty() => Some(
                facts
                    .iter()
                    .map(|fact| {
                        (
                            fact["package"]
                                .as_str()
                                .expect("validated fact package")
                                .into(),
                            fact.clone(),
                        )
                    })
                    .collect(),
            ),
            _ => None,
        });
    if let Some(facts) = &mut card_facts {
        super::strip_asks(facts);
    }
    let proof = ConsumerCheck {
        module_id: module.into(),
        kinds: consumer
            .kinds
            .iter()
            .copied()
            .filter(|kind| checked.iter().any(|pkg| pkg.package.pin.kind == *kind))
            .collect(),
        card_section: reply["card_section"]
            .as_str()
            .filter(|text| !text.trim().is_empty())
            .unwrap_or(&label)
            .to_owned(),
        card_facts,
        picks: proof_picks,
        needs: needs.iter().map(|(need, _, _)| need.clone()).collect(),
        review_flow: None,
        display_name: (consumer.display_name != consumer.module)
            .then(|| consumer.display_name.clone()),
    };
    Ok(Section {
        module_id: module.to_owned(),
        card_words: None,
        label,
        content,
        packages: checked
            .iter()
            .map(|pkg| {
                (
                    pkg.package.pin.name.clone(),
                    pkg.package.pin.version.clone(),
                )
            })
            .collect(),
        picks,
        needs,
        proof,
        no_new_asks,
        manual_needs,
    })
}

/// Text replies carry automatic-update decisions outside the reviewed text.
/// Only exact non-present packages from this check can make that decision.
fn validate_package_asks(
    module: &str,
    checked: &[&ReviewPackage<'_>],
    rows: &Value,
) -> Result<BTreeSet<(String, String)>, HandlerError> {
    let entries = rows.as_array().ok_or_else(|| {
        violation(
            module,
            "package_asks",
            "returned package_asks that is not an array",
        )
    })?;
    let mut seen = BTreeSet::new();
    let mut no_new_asks = BTreeSet::new();
    for entry in entries {
        let fields = entry.as_object().ok_or_else(|| {
            violation(
                module,
                "package_asks",
                "returned a non-object package_asks entry",
            )
        })?;
        let package = fields.get("package").and_then(Value::as_str);
        let version = fields.get("version").and_then(Value::as_str);
        let asks = fields.get("asks").and_then(Value::as_bool);
        let (Some(package), Some(version), Some(asks)) = (package, version, asks) else {
            return Err(violation(
                module,
                "package_asks",
                "returned a package_asks entry with invalid package, version or asks",
            ));
        };
        if !checked.iter().any(|pkg| {
            !pkg.present && pkg.package.pin.name == package && pkg.package.pin.version == version
        }) {
            return Err(violation(
                module,
                "package_asks",
                "returned package_asks for a package that was not added or updated",
            ));
        }
        let key = (package.to_owned(), version.to_owned());
        if !seen.insert(key.clone()) {
            return Err(violation(
                module,
                "package_asks",
                "returned duplicate package_asks",
            ));
        }
        if !asks {
            no_new_asks.insert(key);
        }
    }
    Ok(no_new_asks)
}

pub(crate) fn unchanged_plugin_sign_in(fact: &Value, is_plugin_update: bool) -> bool {
    let update = &fact["update"];
    is_plugin_update
        && update.is_object()
        && update["rows"].as_array().is_some_and(|rows| {
            rows.iter().all(|row| {
                row["label"]
                    .as_str()
                    .is_some_and(|label| label != "sign_in")
            })
        })
        && update
            .get("added_scopes")
            .is_none_or(|scopes| scopes.as_array().is_some_and(Vec::is_empty))
}

/// The package a top-level need belongs to: the one it names, or the only
/// added package this consumer checked.
fn owner(
    module: &str,
    checked: &[&ReviewPackage<'_>],
    single: Option<&&ReviewPackage<'_>>,
    row: &Value,
) -> Result<(String, String), HandlerError> {
    match (row.get("package"), row.get("version")) {
        (Some(Value::String(name)), Some(Value::String(version)))
            if checked.iter().any(|pkg| {
                pkg.package.pin.name == *name && pkg.package.pin.version == *version
            }) =>
        {
            Ok((name.clone(), version.clone()))
        }
        (None, None) => single
            .map(|pkg| {
                (
                    pkg.package.pin.name.clone(),
                    pkg.package.pin.version.clone(),
                )
            })
            .ok_or_else(|| violation(module, "needs", "returned a need without its package")),
        _ => Err(violation(
            module,
            "needs",
            "returned a need for an unrequested package",
        )),
    }
}

/// Each pick section names its package, or several plugins that share one
/// question; a consumer that checked one added package may leave it out.
fn pick_packages(
    module: &str,
    checked: &[&ReviewPackage<'_>],
    picks: &Value,
    picks_packages: bool,
) -> Result<Value, HandlerError> {
    let added: Vec<_> = checked.iter().filter(|pkg| !pkg.present).collect();
    let plugin = |name: &str, version: &str| {
        checked.iter().any(|pkg| {
            let pin = &pkg.package.pin;
            pin.kind == Kind::Plugin && pin.name == name && pin.version == version
        })
    };
    let mut picks = picks.clone();
    let sections = picks
        .get_mut("sections")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| violation(module, "card_picks", "returned no pick sections"))?;
    // Two questions about the Fonsos of one plugin could be answered
    // differently, and nothing says which answer would count.
    let mut asked = BTreeSet::new();
    for section in sections {
        let pins = if section.get("packages").is_some() {
            if !picks_packages {
                return Err(violation(
                    module,
                    "packages",
                    "returned a pick section for several plugins that the check did not accept",
                ));
            }
            let pins = CardPicks::section_packages(section).map_err(|_| {
                violation(
                    module,
                    "packages",
                    "returned a pick section with invalid packages",
                )
            })?;
            if !pins.iter().all(|(name, version)| plugin(name, version)) {
                return Err(violation(
                    module,
                    "packages",
                    "returned a pick section for a plugin it did not check",
                ));
            }
            pins.into_iter()
                .map(|(name, version)| (name.to_owned(), version.to_owned()))
                .collect()
        } else {
            let (name, version) = owner(
                module,
                checked,
                match added.as_slice() {
                    [only] => Some(*only),
                    _ => None,
                },
                section,
            )
            .map_err(|_| violation(module, "card_picks", "returned a pick without its package"))?;
            let fields = section.as_object_mut().ok_or_else(|| {
                violation(module, "card_picks", "returned an invalid pick section")
            })?;
            fields.insert("package".into(), json!(name));
            fields.insert("version".into(), json!(version));
            vec![(name, version)]
        };
        if section["kind"] == "alfonso" {
            for (name, version) in pins {
                if plugin(&name, &version) && !asked.insert(name) {
                    return Err(violation(
                        module,
                        "card_picks",
                        "asked which Fonsos may use one plugin in several pick sections",
                    ));
                }
            }
        }
    }
    Ok(picks)
}

fn strings(value: &Value) -> bool {
    value
        .as_array()
        .is_some_and(|values| values.iter().all(Value::is_string))
}

fn exact_fields(value: &Value, required: &[&str], optional: &[&str]) -> bool {
    value.as_object().is_some_and(|object| {
        required.iter().all(|field| object.contains_key(*field))
            && object
                .keys()
                .all(|key| required.contains(&key.as_str()) || optional.contains(&key.as_str()))
    })
}

fn valid_v2_flow(flow: &Value) -> bool {
    let text = ["title", "purpose", "explanation", "runs"];
    let lists = ["can_read", "can_change", "warnings"];
    let row = |value: &Value| {
        exact_fields(value, &["label", "value"], &[])
            && value["label"].is_string()
            && value["value"].is_string()
    };
    let source = &flow["source"];
    exact_fields(
        flow,
        &[
            "title",
            "purpose",
            "explanation",
            "runs",
            "can_read",
            "can_change",
            "extra",
            "warnings",
            "source",
        ],
        &["update"],
    ) && text.iter().all(|field| flow[*field].is_string())
        && lists.iter().all(|field| strings(&flow[*field]))
        && flow["extra"]
            .as_array()
            .is_some_and(|rows| rows.iter().all(row))
        && exact_fields(source, &["language", "member", "sha256", "bytes"], &[])
        && source["language"].is_string()
        && source["member"].as_str().is_some_and(|m| !m.is_empty())
        && source["sha256"]
            .as_str()
            .is_some_and(|digest| entorhinal_catalog::is_hex(digest, 64))
        && source["bytes"].is_u64()
        && flow.get("update").is_none_or(|update| {
            exact_fields(update, &["from_version", "changes", "rows"], &[])
                && update["from_version"].is_u64()
                && (update["changes"].is_null() || update["changes"].is_string())
                && update["rows"].as_array().is_some_and(|rows| {
                    rows.iter().all(|row| {
                        exact_fields(row, &["label", "change", "before", "after"], &[])
                            && row["label"].is_string()
                            && matches!(
                                row["change"].as_str(),
                                Some("added" | "removed" | "changed")
                            )
                            && (row["before"].is_null() || row["before"].is_string())
                            && (row["after"].is_null() || row["after"].is_string())
                            && (row["before"].is_string() || row["after"].is_string())
                    })
                })
        })
}

fn validate_flows(
    module: &str,
    checked: &[&ReviewPackage<'_>],
    reply: &Value,
) -> Result<Vec<Value>, HandlerError> {
    let malformed = || violation(module, "flows", "returned an invalid v2 flow view");
    let entries = reply["flows"].as_array().ok_or_else(malformed)?;
    let mut seen = BTreeSet::new();
    for entry in entries {
        let name = entry["name"].as_str().ok_or_else(malformed)?;
        let version = entry["version"].as_str().ok_or_else(malformed)?;
        let requested = checked.iter().find(|pkg| {
            pkg.package.pin.kind == Kind::Flow
                && pkg.package.pin.name == name
                && pkg.package.pin.version == version
        });
        let requested = requested.ok_or_else(malformed)?;
        let status = if requested.present {
            "present"
        } else {
            "added"
        };
        if !exact_fields(entry, &["name", "version", "status", "flow"], &["asks"])
            || entry["status"] != status
            || !valid_v2_flow(&entry["flow"])
            || requested.before.is_some() != entry["flow"].get("update").is_some()
            || !seen.insert((name, version))
        {
            return Err(malformed());
        }
    }
    // A missing entry is a contract violation: `[]` means "checked, none".
    if checked
        .iter()
        .filter(|pkg| pkg.package.pin.kind == Kind::Flow)
        .any(|pkg| {
            !seen.contains(&(
                pkg.package.pin.name.as_str(),
                pkg.package.pin.version.as_str(),
            ))
        })
    {
        return Err(malformed());
    }
    let mut entries = entries.clone();
    entries.sort_by(|a, b| {
        (a["name"].as_str(), a["version"].as_str())
            .cmp(&(b["name"].as_str(), b["version"].as_str()))
    });
    Ok(entries)
}

fn validate_facts(
    consumer: &Consumer,
    checked: &[&ReviewPackage<'_>],
    replacements: &Replacements,
    reply: &Value,
) -> Result<Vec<Value>, HandlerError> {
    let module = &consumer.module;
    let malformed = || violation(module, "facts", "returned invalid v2 facts");
    let facts = reply["facts"].as_array().ok_or_else(malformed)?;
    let mut seen = BTreeSet::new();
    for fact in facts {
        let name = fact["package"].as_str().ok_or_else(malformed)?;
        let version = fact["version"].as_str().ok_or_else(malformed)?;
        let package = checked
            .iter()
            .find(|pkg| pkg.package.pin.name == name && pkg.package.pin.version == version)
            .ok_or_else(malformed)?;
        let typed_lists = ["needs", "warnings", "choices"];
        if !fact.is_object()
            || !seen.insert((name, version))
            || typed_lists
                .iter()
                .any(|field| fact.get(*field).is_some_and(|list| !list.is_array()))
            || fact.get("connector").is_some_and(|connector| {
                !(connector.is_object()
                    || package.package.pin.kind == Kind::Plugin && connector.is_null())
            })
            || fact
                .get("update")
                .is_some_and(|update| !(update.is_null() || update.is_object()))
        {
            return Err(malformed());
        }
        if !package.present && package.package.pin.kind == Kind::Plugin {
            if let Some(held) = consumer.replacement(package.package, replacements) {
                if fact["update"]["from_version"].as_str() != Some(held.pin.version.as_str()) {
                    return Err(violation(
                        module,
                        "facts",
                        "returned a plugin fact without the matching update.from_version",
                    ));
                }
            }
        }
    }
    if checked.iter().any(|pkg| {
        !pkg.present
            && !seen.contains(&(
                pkg.package.pin.name.as_str(),
                pkg.package.pin.version.as_str(),
            ))
    }) {
        return Err(malformed());
    }
    let mut facts = facts.clone();
    facts.sort_by(|a, b| {
        (a["package"].as_str(), a["version"].as_str())
            .cmp(&(b["package"].as_str(), b["version"].as_str()))
    });
    Ok(facts)
}

/// A flow's signed entry point must be the same member shown in the review.
pub(crate) fn source_listed(manifest: &Manifest, source: &Value) -> bool {
    manifest
        .body
        .get("script")
        .or_else(|| manifest.body.get("module"))
        == source.get("member")
        && manifest.files.iter().any(|file| {
            source["member"] == file.path.as_str()
                && source["sha256"] == file.sha256.as_str()
                && source["bytes"] == file.bytes
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log_client::{LogTransport, TransportError};
    use entorhinal_core::catalog_install_target::{InstallPin, InstalledBy};
    use std::sync::Arc;

    struct Unused;

    #[async_trait::async_trait]
    impl LogTransport for Unused {
        async fn call(&self, _: &str, _: Value) -> Result<Vec<u8>, TransportError> {
            unreachable!("validation never calls the consumer")
        }
    }

    struct RecordedReply(&'static str);

    #[async_trait::async_trait]
    impl LogTransport for RecordedReply {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
            assert_eq!(method, "catalog_consumer.check");
            assert_eq!(params["review"], "compact/v2");
            assert_eq!(
                params["accepts"],
                json!(["flow.growth_text", "picks.note", "picks.preselected"])
            );
            let reply: Value = serde_json::from_str(self.0).unwrap();
            if let Some(error) = reply.get("error") {
                // The transport decodes error envelopes before returning to the consumer.
                return Err(TransportError::Refusal {
                    code: error["code"].as_str().unwrap().into(),
                    message: error["message"].as_str().map(str::to_owned),
                    detail: error.get("detail").cloned(),
                });
            }
            Ok(self.0.as_bytes().to_vec())
        }
    }

    fn consumer(module: &str, kind: Kind, declares_flow: bool) -> Consumer {
        let mut declared_kinds = vec![kind];
        if declares_flow && kind != Kind::Flow {
            declared_kinds.push(Kind::Flow);
        }
        Consumer {
            module: module.into(),
            display_name: "Service Connections".into(),
            kinds: vec![kind],
            declared_kinds,
            check_replaces: false,
            route: Arc::new(Unused),
        }
    }

    fn package(name: &str, kind: Kind) -> PreparedPackage {
        let pin = InstallPin {
            name: name.into(),
            version: "1.0.0".into(),
            kind,
            role: None,
            source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                entorhinal_core::catalog_pin_source::CatalogDigests {
                    manifest_sha256: "01".repeat(32),
                    archive_sha256: "02".repeat(32),
                    publisher_fingerprint: "03".repeat(32),
                },
            ),
            installed_by: InstalledBy::Person,
            card_id: None,
            set_at_ms: 100,
        };
        PreparedPackage {
            pin: pin.exact_pin(),
            trust: "first_contact".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        }
    }

    /// Service Connections' per-package facts, as its v2 reply carries them.
    fn plexus_fact() -> Value {
        json!({"package":"@example/plugin-notion","version":"1.0.0",
            "connector":{"name":"Notion","url":"https://mcp.notion.example","tools":"from_server"},
            "needs":[{"provider":"notion","resource":"https://mcp.notion.example"}],
            "update":null,"warnings":[],"choices":[]})
    }

    #[test]
    fn catalog_auto_updates_needs_are_checked_per_fact_and_owner() {
        let notion = package("@example/plugin-notion", Kind::Plugin);
        let other = package("@example/plugin-other", Kind::Plugin);
        let before = |pkg: &PreparedPackage| CatalogPin {
            version: "0.9.0".into(),
            ..pkg.pin.clone()
        };
        let notion_before = before(&notion);
        let other_before = before(&other);
        let notion = ReviewPackage {
            package: &notion,
            present: false,
            before: Some(&notion_before),
        };
        let mut other = ReviewPackage {
            package: &other,
            present: false,
            before: Some(&other_before),
        };
        let mut notion_fact = plexus_fact();
        notion_fact["update"] = json!({"from_version":"0.9.0","rows":[]});
        let mut other_fact = notion_fact.clone();
        other_fact["package"] = json!("@example/plugin-other");
        let mut reply = json!({"facts":[notion_fact, other_fact], "needs":notion_fact["needs"]});
        let plexus = consumer("plexus", Kind::Plugin, false);
        let manual = |reply: &Value, other: &ReviewPackage<'_>| {
            validate(
                &plexus,
                &[&notion, other],
                &Replacements::new(),
                reply,
                AcceptedPicks::default(),
            )
            .unwrap()
            .manual_needs
        };

        // Two unchanged facts list the same provider and resource, so the
        // compatibility need has no unique owner unless it names its package.
        assert!(manual(&reply, &other));
        reply["needs"][0]["package"] = json!("@example/plugin-notion");
        reply["needs"][0]["version"] = json!("1.0.0");
        assert!(!manual(&reply, &other));
        reply["needs"][0]["consumer"] = json!("basal");
        assert!(manual(&reply, &other));
        reply["needs"][0]["consumer"] = json!("plexus");

        // A passing owner of the reply-level need does not excuse a different
        // plugin's need on first install or an update with a new scope.
        other.before = None;
        reply["facts"][1]["update"] = Value::Null;
        assert!(manual(&reply, &other));
        other.before = Some(&other_before);
        reply["facts"][1]["update"] =
            json!({"from_version":"0.9.0","rows":[],"added_scopes":[{"scope":"write"}]});
        assert!(manual(&reply, &other));
    }

    #[tokio::test]
    async fn catalog_review_v2_builds_sections_from_real_plugin_replies() {
        use crate::catalog_install_target::review_v2::assemble;

        macro_rules! case {
            ($file:literal, $pins:expr, $needs:expr) => {
                (
                    $file,
                    include_str!(concat!(
                        "../../tests/fixtures/plugin-review-v2/",
                        $file,
                        ".json"
                    )),
                    $pins,
                    $needs,
                )
            };
        }
        const LINEAR: &str = "@cortexkit/plugin-linear";
        const SERVER: &str = "@cortexkit/plugin-server-listed";
        const ZETA: &str = "@cortexkit/plugin-zeta";
        const ALPHA: &str = "@cortexkit/plugin-alpha";
        const LARGE: &str = "@cortexkit/plugin-large-review";
        const GOOGLE: &str = "@cortexkit/plugin-google-mail";
        const SLACK: &str = "@cortexkit/plugin-slack";
        const API_KEY: &str = "@cortexkit/plugin-api-key";

        let need = |provider, package, version, resource: Option<&str>| {
            let mut row = json!({"provider":provider,"consumer":"plexus",
                "connect_ref":"test-connect-ref","package":package,"version":version});
            if let Some(resource) = resource {
                row["resource"] = json!(resource);
            }
            row
        };
        type Case = (
            &'static str,
            &'static str,
            &'static [(&'static str, &'static str)],
            Vec<Value>,
        );
        let cases: [Case; 20] = [
            case!(
                "reviewed-zero",
                &[("@cortexkit/plugin-reviewed-zero", "1.0.0")],
                vec![]
            ),
            case!(
                "from-server-resource",
                &[(SERVER, "2.3.4")],
                vec![need(
                    "mcp",
                    SERVER,
                    "2.3.4",
                    Some("https://Mcp.example.com/Team-A/mcp")
                ),]
            ),
            case!(
                "connectorless",
                &[("@cortexkit/plugin-skills-only", "1.0.0")],
                vec![]
            ),
            case!(
                "same-provider-resources",
                &[(ZETA, "1.0.0"), (ALPHA, "2.0.0")],
                vec![
                    need(
                        "mcp",
                        ALPHA,
                        "2.0.0",
                        Some("https://alpha.example.com/other")
                    ),
                    need("mcp", ZETA, "1.0.0", Some("https://zeta.example.com/mcp")),
                ]
            ),
            case!("update-keeps-access", &[(LINEAR, "1.1.0")], vec![]),
            case!("update-url", &[(LINEAR, "2.0.0")], vec![]),
            case!("update-action-rows", &[(LINEAR, "2.0.0")], vec![]),
            case!(
                "update-action-rows-keeps-access",
                &[(LINEAR, "2.0.0")],
                vec![]
            ),
            case!(
                "update-sign-in-added",
                &[(LINEAR, "2.0.0")],
                vec![need("linear", LINEAR, "2.0.0", None)]
            ),
            case!(
                "update-sign-in-changed",
                &[(LINEAR, "2.0.0")],
                vec![need(
                    "mcp",
                    LINEAR,
                    "2.0.0",
                    Some("https://mcp.linear.app/mcp")
                )]
            ),
            case!(
                "update-tools-changed",
                &[(LINEAR, "2.0.0")],
                vec![need("linear", LINEAR, "2.0.0", None)]
            ),
            case!(
                "api-key",
                &[(API_KEY, "1.0.0")],
                vec![need("exa", API_KEY, "1.0.0", None)]
            ),
            case!(
                "scopes-first-install",
                &[(GOOGLE, "1.0.0")],
                vec![need("google-workspace", GOOGLE, "1.0.0", None)]
            ),
            case!(
                "scopes-widened",
                &[(GOOGLE, "2.0.0")],
                vec![need("google-workspace", GOOGLE, "2.0.0", None)]
            ),
            case!(
                "scopes-narrowed",
                &[(GOOGLE, "2.0.0")],
                vec![need("google-workspace", GOOGLE, "2.0.0", None)]
            ),
            case!(
                "scopes-dropped",
                &[(GOOGLE, "2.0.0")],
                vec![need("google-workspace", GOOGLE, "2.0.0", None)]
            ),
            case!("scopes-connector-dropped", &[(GOOGLE, "2.0.0")], vec![]),
            case!(
                "slack-first-install",
                &[(SLACK, "1.0.0")],
                vec![need("slack", SLACK, "1.0.0", None)]
            ),
            case!(
                "old-mode",
                &[(LINEAR, "1.0.0")],
                vec![need("linear", LINEAR, "1.0.0", None)]
            ),
            case!("review-too-large", &[(LARGE, "1.0.0")], vec![]),
        ];
        let mut refused = Vec::new();
        for (case, recording, pins, expected_needs) in cases {
            let packages: Vec<_> = pins
                .iter()
                .map(|(name, version)| {
                    let mut prepared = package(name, Kind::Plugin);
                    prepared.pin.version = (*version).into();
                    prepared
                })
                .collect();
            let offered: Vec<_> = packages
                .iter()
                .map(|package| ReviewPackage {
                    package,
                    present: false,
                    before: None,
                })
                .collect();
            let consumer = Consumer {
                route: Arc::new(RecordedReply(recording)),
                ..consumer("plexus", Kind::Plugin, false)
            };
            let built = check(
                &[consumer],
                "real-recording",
                &offered,
                &BTreeMap::new(),
                &Replacements::new(),
                None,
                AcceptedFeatures::default(),
            )
            .await
            .and_then(|checked| assemble(checked, &Default::default(), "test-connect-ref"));
            if case == "review-too-large" {
                let error = built.expect_err("oversized review must refuse");
                assert_eq!(error.code, "review_too_large");
                assert_eq!(error.detail, Some(json!({"packages":[LARGE]})));
                continue;
            }
            let (sections, sources, picks, needs, proofs) = match built {
                Ok(built) => built,
                Err(error) => {
                    refused.push(format!("{case}: {}: {}", error.code, error.message));
                    continue;
                }
            };
            assert_eq!(sections.len(), 1, "{case}");
            assert_eq!(sections[0]["module_id"], "plexus", "{case}");
            assert!(sources.is_empty() && picks.is_none(), "{case}");
            assert_eq!(needs, expected_needs, "{case}");
            assert_eq!(proofs[0].needs.len(), expected_needs.len(), "{case}");
            let returned: Value = serde_json::from_str(recording).unwrap();
            let section = &sections[0];
            if case == "old-mode" {
                assert!(section.get("facts").is_none());
                assert_eq!(section["text"], returned["result"]["card_section"]);
                assert_eq!(
                    section["packages"],
                    json!([{"package":LINEAR,"version":"1.0.0"}])
                );
            } else {
                assert!(section.get("text").is_none(), "{case}");
                let facts = section["facts"].as_array().expect("typed plugin facts");
                assert_eq!(facts.len(), pins.len(), "{case}");
                // Match by package: the review orders facts by name, not request order.
                // Comparing the whole fact preserves zero vs. absent counts and update rows.
                for expected in returned["result"]["facts"].as_array().unwrap() {
                    let actual = facts
                        .iter()
                        .find(|fact| fact["package"] == expected["package"]);
                    assert_eq!(actual, Some(expected), "{case}");
                }
            }
        }
        assert!(refused.is_empty(), "{}", refused.join("\n"));
    }

    #[test]
    fn typed_facts_carry_their_package_and_needs() {
        let plugin = package("@example/plugin-notion", Kind::Plugin);
        let checked = [ReviewPackage {
            package: &plugin,
            present: false,
            before: None,
        }];
        let refs: Vec<_> = checked.iter().collect();
        let consumer = consumer("plexus", Kind::Plugin, false);
        let reply = json!({"ok":true,"review":REVIEW,"facts":[plexus_fact()]});
        let replacements = Replacements::new();
        let section = validate(
            &consumer,
            &refs,
            &replacements,
            &reply,
            AcceptedPicks::default(),
        )
        .unwrap();
        assert!(matches!(&section.content, Content::Facts(facts) if facts[0] == plexus_fact()));
        assert_eq!(section.needs.len(), 1);
        assert_eq!(section.needs[0].1, "@example/plugin-notion");
        assert_eq!(
            section.needs[0].0.resource.as_deref(),
            Some("https://mcp.notion.example")
        );

        // Every added package needs its entry; `[]` alone is not an answer.
        let missing = json!({"ok":true,"review":REVIEW,"facts":[]});
        assert_eq!(
            validate(
                &consumer,
                &refs,
                &replacements,
                &missing,
                AcceptedPicks::default()
            )
            .err()
            .unwrap()
            .code,
            "consumer_contract_violation"
        );
        // An old-shape answer keeps the consumer's text.
        let old = json!({"ok":true,"card_section":"Connects Notion"});
        assert!(matches!(
            validate(&consumer, &refs, &replacements, &old, AcceptedPicks::default()).unwrap().content,
            Content::Text(text) if text == "Connects Notion"
        ));
    }

    #[test]
    fn text_package_asks_are_validated_and_only_false_means_no_new_asks() {
        let memory = package("@example/memory-pack", Kind::MemoryProfile);
        let present = package("@example/memory-present", Kind::MemoryProfile);
        let checked = [
            ReviewPackage {
                package: &memory,
                present: false,
                before: None,
            },
            ReviewPackage {
                package: &present,
                present: true,
                before: None,
            },
        ];
        let refs: Vec<_> = checked.iter().collect();
        let memory_consumer = consumer("magic-context", Kind::MemoryProfile, false);
        let replacements = Replacements::new();
        let text = |package_asks: Option<Value>| {
            let mut reply = json!({"ok":true,"card_section":"Adds project memory"});
            if let Some(rows) = package_asks {
                reply["package_asks"] = rows;
            }
            reply
        };
        let row = || json!({"package":"@example/memory-pack","version":"1.0.0","asks":false});
        let error = |reply: &Value| {
            let error = validate(
                &memory_consumer,
                &refs,
                &replacements,
                reply,
                AcceptedPicks::default(),
            )
            .err()
            .expect("invalid package_asks must refuse");
            assert_eq!(error.code, "consumer_contract_violation");
            assert_eq!(
                error.detail,
                Some(json!({"module_id":"magic-context","field":"package_asks"}))
            );
        };

        let without = validate(
            &memory_consumer,
            &refs,
            &replacements,
            &text(None),
            AcceptedPicks::default(),
        )
        .unwrap();
        assert!(without.no_new_asks.is_empty());
        assert!(matches!(without.content, Content::Text(text) if text == "Adds project memory"));
        for (rows, expected) in [
            (json!([row()]), true),
            (
                json!([{"package":"@example/memory-pack","version":"1.0.0","asks":true}]),
                false,
            ),
            (json!([]), false),
        ] {
            let section = validate(
                &memory_consumer,
                &refs,
                &replacements,
                &text(Some(rows)),
                AcceptedPicks::default(),
            )
            .unwrap();
            assert_eq!(
                section
                    .no_new_asks
                    .contains(&("@example/memory-pack".into(), "1.0.0".into())),
                expected
            );
            assert!(
                matches!(section.content, Content::Text(text) if text == "Adds project memory")
            );
        }

        for rows in [
            json!({"package":"@example/memory-pack"}),
            json!([null]),
            json!([{"package":1,"version":"1.0.0","asks":false}]),
            json!([{"package":"@example/memory-pack","version":1,"asks":false}]),
            json!([{"package":"@example/memory-pack","version":"1.0.0","asks":"no"}]),
            json!([{"package":"@example/memory-pack","version":"1.0.0"}]),
            json!([{"package":"@example/memory-other","version":"1.0.0","asks":false}]),
            json!([{"package":"@example/memory-present","version":"1.0.0","asks":false}]),
            json!([row(), {"package":"@example/memory-pack","version":"1.0.0","asks":true}]),
        ] {
            error(&text(Some(rows)));
        }

        let facts = json!({"ok":true,"review":REVIEW,
            "facts":[{"package":"@example/memory-pack","version":"1.0.0"}],
            "package_asks":[]});
        error(&facts);

        let flow = package("@example/flow-watch", Kind::Flow);
        let checked = [ReviewPackage {
            package: &flow,
            present: false,
            before: None,
        }];
        let refs: Vec<_> = checked.iter().collect();
        let flow_consumer = consumer("basal", Kind::Flow, true);
        let view = json!({"title":"Watch","purpose":"p","explanation":"e","runs":"r",
            "can_read":[],"can_change":[],"extra":[],"warnings":[],
            "source":{"language":"javascript","member":"flow.js","sha256":"0".repeat(64),"bytes":27}});
        let flows = json!({"ok":true,"review":REVIEW,"flows":[{
            "name":"@example/flow-watch","version":"1.0.0","status":"added","flow":view}],
            "package_asks":[]});
        let refusal = validate(
            &flow_consumer,
            &refs,
            &replacements,
            &flows,
            AcceptedPicks::default(),
        )
        .err()
        .expect("flows cannot carry package_asks");
        assert_eq!(refusal.code, "consumer_contract_violation");
        assert_eq!(refusal.detail.unwrap()["field"], "package_asks");
    }

    #[test]
    fn flow_views_must_be_v2_and_cover_every_flow() {
        let flow = package("@example/flow-watch", Kind::Flow);
        let checked = [ReviewPackage {
            package: &flow,
            present: true,
            before: None,
        }];
        let refs: Vec<_> = checked.iter().collect();
        let consumer = consumer("basal", Kind::Flow, true);
        let old = json!({"ok":true,"card_section":"Installs flows"});
        let replacements = Replacements::new();
        let refused = validate(
            &consumer,
            &refs,
            &replacements,
            &old,
            AcceptedPicks::default(),
        )
        .err()
        .unwrap();
        assert_eq!(refused.code, "consumer_unavailable");
        assert_eq!(refused.detail.unwrap()["reason"], "review_v2_unsupported");
        let view = json!({"title":"Watch","purpose":"p","explanation":"e","runs":"r",
            "can_read":[],"can_change":[],"extra":[],"warnings":[],
            "source":{"language":"javascript","member":"flow.js","sha256":"0".repeat(64),"bytes":27}});
        let entry =
            json!({"name":"@example/flow-watch","version":"1.0.0","status":"present","flow":view});
        let reply = json!({"ok":true,"review":REVIEW,"flows":[entry.clone()]});
        assert!(validate(
            &consumer,
            &refs,
            &replacements,
            &reply,
            AcceptedPicks::default()
        )
        .is_ok());
        let mut added = entry;
        added["status"] = json!("added");
        let wrong_status = json!({"ok":true,"review":REVIEW,"flows":[added]});
        assert_eq!(
            validate(
                &consumer,
                &refs,
                &replacements,
                &wrong_status,
                AcceptedPicks::default()
            )
            .err()
            .unwrap()
            .code,
            "consumer_contract_violation"
        );
        let empty = json!({"ok":true,"review":REVIEW,"flows":[]});
        assert_eq!(
            validate(
                &consumer,
                &refs,
                &replacements,
                &empty,
                AcceptedPicks::default()
            )
            .err()
            .unwrap()
            .code,
            "consumer_contract_violation"
        );
    }
}
