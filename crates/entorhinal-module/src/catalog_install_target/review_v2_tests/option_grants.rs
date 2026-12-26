//! Signed permissions behind the picks of an install review: what the app gets
//! to sign, when its signature takes the place of Verify it's you, and when the
//! permissions reach Approvals. The samples under
//! `test-vectors/catalog-option-grants-v1/` are these exchanges, byte for byte.
use super::*;
use crate::catalog_consumer::{
    APPROVALS_OPTION_GRANT, APPROVALS_PUBLISH_NAMES, PICKS_GRANT, SIGNATURE_LIST,
};
use crate::catalog_install_target::review_v2::PICKED_GRANTS;
use crate::consent_client::ConsentClient;
use crate::fake_cingulate::Effect;
use crate::hub_membership::peers::{FleetDevices, FleetKeybook};
use crate::tool_provider::tests::error_code;
use crate::HandlerError;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cortexkit_fleet_records as fleet;
use p256::ecdsa::{signature::Signer as _, Signature, SigningKey};
use std::sync::atomic::{AtomicBool, AtomicU8};

const SAMPLES: &str = "catalog-option-grants-v1";
const PLUGIN: &str = "@cortexkit/plugin-mail";
const OUTSIDE: &str = "@example/plugin-mail";
const ADA: &str = "agent_000000000000000a";
const GRACE: &str = "agent_000000000000000b";
const SAM: &str = "agent_000000000000000c";
const STUDIO: &str = "10000000000000000000000000000000";
const LAPTOP: &str = "20000000000000000000000000000000";
const PHONE: u8 = 7;
const TABLET: u8 = 8;

/// What Service Connections offers in one check. `mint` stands for the ids and
/// times that it makes anew for every check.
fn offer(mint: u8, action: &str, grants: bool) -> Value {
    let grant = |section: u8, deliver: i64, holders: &[&str]| {
        let records: Vec<_> = holders
            .iter()
            .enumerate()
            .map(|(index, agent)| {
                let id = format!("{mint:02x}{section:02x}{index:02x}00").repeat(4);
                json!({"grant_id":id,
                    "holders":{(*agent):{"holder":{"kind":"agent","agent_id":agent}}}})
            })
            .collect();
        json!({
            "issuer":"plexus","fleet_id":"12".repeat(16),"computers":[STUDIO,LAPTOP],
            "issued_at_ms":i64::from(mint),"deliver_until_ms":deliver,"expires_at_ms":null,
            "access":[{"subject":{"kind":"package","id":"mail"},"actions":[{"id":"read",
                "definition_digest":"ab".repeat(32),"label":action,"effect":"read"}]}],
            "records":records,"subject_names":{"mail":"Mail"},
        })
    };
    let options = |agents: &[(&str, &str)]| -> Vec<Value> {
        let options = agents.iter();
        options
            .map(|(id, label)| json!({"id":id,"label":label}))
            .collect()
    };
    let mut sections = json!([
        {"key":"alfonsos","kind":"alfonso","label":"Which Fonsos may use Mail?","min":0,"max":2,
            "options":options(&[(ADA,"Ada"),(GRACE,"Grace")])},
        {"key":"assistants","kind":"assistant","label":"Which assistants may use Mail?",
            "min":0,"max":1,"options":options(&[(SAM,"Sam")])},
    ]);
    if grants {
        sections[0]["grant"] = grant(1, 90_000, &[ADA, GRACE]);
        sections[1]["grant"] = grant(2, 80_000, &[SAM]);
    }
    json!({"ok":true,"card_section":"Mail","card_picks":{"sections":sections}})
}

/// Callosum's answer about the person's devices, and how often it was asked.
#[derive(Default)]
struct Keybook {
    reply: Mutex<Option<Value>>,
    reads: AtomicU8,
}

#[async_trait]
impl FleetKeybook for Keybook {
    async fn devices(&self) -> Result<FleetDevices, HandlerError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        match &*self.reply.lock().unwrap() {
            Some(reply) => FleetDevices::decode(reply),
            None => Err(HandlerError::new("hub_unavailable", "fed_not_authorized")),
        }
    }
}

fn key(device: u8) -> SigningKey {
    SigningKey::from_slice(&[device; 32]).unwrap()
}

fn public_key(device: u8) -> Vec<u8> {
    let point = key(device).verifying_key().to_encoded_point(false);
    point.as_bytes().to_vec()
}

fn device_row(device: u8) -> Value {
    let public = public_key(device);
    json!({"fingerprint":fleet::fingerprint(&public),
        "public_key_b64url":URL_SAFE_NO_PAD.encode(public),"registered_at_ms":1})
}

/// Signs what `catalog.review_picked_grants` returned, the way an app does:
/// one signature for one permission, or one over the list of several.
fn sign(picked: &Value, device: u8) -> Vec<Value> {
    let decode = |text: &Value| URL_SAFE_NO_PAD.decode(text.as_str().unwrap()).unwrap();
    let signer = fleet::Signer::Device {
        fingerprint: fleet::fingerprint(&public_key(device)),
    };
    let grants = picked["grants"].as_array().unwrap();
    let records: Vec<_> = grants
        .iter()
        .map(|grant| fleet::Record::decode(&decode(&grant["record_b64url"])).unwrap())
        .collect();
    let mut digests: Vec<_> = records
        .iter()
        .map(|record| record.canonical_digest().unwrap())
        .collect();
    digests.sort();
    let input = match records.as_slice() {
        [record] => fleet::signing_input(record, &signer),
        _ => fleet::list_signing_input(&digests, &signer).unwrap(),
    };
    let signature: Signature = key(device).sign(&input);
    let signature = signature.to_der();
    let containers = grants.iter().zip(&records).map(|(grant, record)| {
        let payload = decode(&grant["payload_b64url"]);
        let container = if records.len() == 1 {
            fleet::encode_container(record, &signer, signature.as_bytes(), Some(&payload))
        } else {
            fleet::encode_list_container(
                record,
                &signer,
                &digests,
                signature.as_bytes(),
                Some(&payload),
            )
        };
        json!({"section":grant["section"],"grant_id":grant["grant_id"],
            "container_b64url":URL_SAFE_NO_PAD.encode(container.unwrap())})
    });
    containers.collect()
}

struct Signing {
    v2: V2,
    keybook: Arc<Keybook>,
    phone: RouteKey,
    /// The label of the permitted action in every later check.
    action: Arc<Mutex<&'static str>>,
    /// Offer the same ids and times in every check.
    repeats: Arc<AtomicBool>,
}

impl Signing {
    async fn new() -> Self {
        let mut v2 = v2_fixture().await;
        configure_first_party(&mut v2.f);
        for name in [PLUGIN, OUTSIDE] {
            let body = json!({"skills":[],"flows":[]});
            let release =
                section_package(&v2.f.registry, name, "1.0.0", "plugin", "Mail", body, &[]);
            list_section_versions(&v2.f.registry, name, &[release]);
        }
        let action = Arc::new(Mutex::new("Read mail"));
        let next = AtomicU8::new(1);
        let repeats = Arc::new(AtomicBool::new(false));
        let (label, same) = (action.clone(), repeats.clone());
        v2.modules.answer("plexus", move |params| {
            let accepts = params["accepts"].as_array();
            let grants = accepts.is_some_and(|accepts| accepts.contains(&json!(PICKS_GRANT)));
            let step = u8::from(!same.load(Ordering::SeqCst));
            offer(
                next.fetch_add(step, Ordering::SeqCst),
                *label.lock().unwrap(),
                grants,
            )
        });
        let keybook = Arc::new(Keybook::default());
        v2.f.tools.handler.fleet_keybook = keybook.clone();
        v2.f.store()
            .apply_entry("fixture.names", "{}", "fixture", None, |tx| {
                tx.execute("INSERT INTO member_name VALUES(?1,'Studio')", [STUDIO])?;
                Ok(())
            })
            .unwrap();
        let db = rusqlite::Connection::open(v2.f.tools.root.join("store.db")).unwrap();
        for (id, name) in [(ADA, "Ada"), (GRACE, "Grace"), (SAM, "Sam")] {
            crate::served_vectors::seed_agent(&db, id, name, None, false, false);
        }
        let phone = bind(&v2.f, 81, crate::tests::phone_stamp(None)).await;
        let signing = Self {
            v2,
            keybook,
            phone,
            action,
            repeats,
        };
        signing.approvals(&[APPROVALS_OPTION_GRANT, APPROVALS_PUBLISH_NAMES]);
        signing.register(vec![device_row(PHONE), device_row(TABLET)]);
        signing
    }

    /// Lists Approvals with these capabilities, and Callosum. Every module
    /// accepts one signature over a list.
    fn approvals(&self, provides: &[&str]) {
        let row = |module: &str, provides: &[&str]| {
            json!({"module_id":module,"ready":true,"roles":[],"control_ops":[],
                "capabilities":{"provides":provides,"requires":[]}})
        };
        *self.v2.modules.listed.lock().unwrap() = vec![
            row("cingulate", provides),
            row("callosum", &[SIGNATURE_LIST]),
        ];
        *self.v2.modules.plexus_provides.lock().unwrap() = vec![SIGNATURE_LIST];
    }

    fn register(&self, devices: Vec<Value>) {
        *self.keybook.reply.lock().unwrap() = Some(json!({"devices":devices,"computers":[]}));
    }

    async fn phone(&self, method: &str, params: &Value) -> HandlerOutcome {
        on_route(&self.v2.f, self.phone, method, params).await
    }

    async fn prepare(&self, name: &str) -> Value {
        let mut params = add(name);
        params["accepts"] = json!([PICKS_GRANT]);
        result(self.phone(PREPARE, &params).await)
    }

    async fn picked(&self, review: &Value, selections: &Value) -> Value {
        let params = picked_params(review, selections);
        result(self.phone(PICKED_GRANTS, &params).await)
    }

    fn prompts(&self) -> usize {
        self.v2.confirm.calls.lock().unwrap().len()
    }

    /// The parameters of every `fleet.record_publish` call so far.
    fn published(&self) -> Vec<Value> {
        let calls = self.v2.f.cingulate.calls().into_iter();
        calls
            .filter(|call| call.method == "fleet.record_publish")
            .map(|call| call.params)
            .collect()
    }

    async fn card(&self, module: &str) -> Value {
        let card = self.v2.f.store().catalog_pending_install_card().unwrap();
        review_status(&self.v2.f, module, &json!(card.unwrap())).await
    }
}

fn picked_params(review: &Value, selections: &Value) -> Value {
    json!({"review_id":review["review_id"],"review_digest":review["review_digest"],
        "selections":selections})
}

fn ticked(alfonsos: &[&str], assistants: &[&str]) -> Value {
    json!({"alfonsos":alfonsos,"assistants":assistants})
}

fn signed_apply(review: &Value, key: &str, selections: &Value, containers: &[Value]) -> Value {
    let mut params = apply(review, key);
    params["selections"] = selections.clone();
    params["grant_containers"] = json!(containers);
    params
}

/// The containers of an apply the way `catalog.card_status` gives them.
fn same_containers(served: &Value, sent: &[Value]) {
    assert_eq!(served, &json!(sent));
}

#[tokio::test]
async fn option_grant_review_carries_grants_only_to_an_app_that_signs() {
    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let sections = &review["picks"]["sections"];
    let sent = offer(1, "Read mail", true);
    for index in 0..2 {
        assert_eq!(
            sections[index]["grant"], sent["card_picks"]["sections"][index]["grant"],
            "the consumer's own bytes, names included"
        );
    }
    let accepts = |index: usize| s.v2.modules.checks("plexus")[index]["accepts"].clone();
    assert_eq!(
        accepts(0),
        json!([
            "flow.growth_text",
            "picks.grant",
            "picks.note",
            "picks.preselected"
        ])
    );
    let id = json!({"review_id":review["review_id"]});
    let refused = refusal(s.phone(GET, &id).await);
    assert_eq!(refused["code"], "review_requires_newer_app");
    assert_eq!(refused["detail"], json!({"feature":"picks.grant"}));
    let get = json!({"review_id":review["review_id"],"accepts":[PICKS_GRANT]});
    assert_eq!(result(s.phone(GET, &get).await), review);

    // An app that doesn't list the feature, and an Approvals that can't take
    // the permissions, both leave consumers unasked.
    let plain = result(s.phone(PREPARE, &add(PLUGIN)).await);
    s.approvals(&[]);
    let unsupported = s.prepare(PLUGIN).await;
    for (index, review) in [(1, &plain), (2, &unsupported)] {
        assert_eq!(
            accepts(index),
            json!(["flow.growth_text", "picks.note", "picks.preselected"])
        );
        assert!(review["picks"]["sections"][0].get("grant").is_none());
        let id = json!({"review_id":review["review_id"]});
        assert_eq!(result(s.phone(GET, &id).await), *review);
        let none = s.picked(review, &ticked(&[ADA], &[])).await;
        assert_eq!(none["grants"], json!([]));
    }
    assert_eq!(plain["review_digest"], unsupported["review_digest"]);
}

#[tokio::test]
async fn option_grant_ids_of_an_earlier_review_are_refused() {
    let s = Signing::new().await;
    s.repeats.store(true, Ordering::SeqCst);
    s.prepare(PLUGIN).await;
    let mut params = add(PLUGIN);
    params["accepts"] = json!([PICKS_GRANT]);
    let refused = refusal(s.phone(PREPARE, &params).await);
    assert_eq!(refused["code"], "consumer_contract_violation");
    assert_eq!(refused["detail"], json!({"field":"grant"}));
}

#[tokio::test]
async fn option_grant_picked_grants_lists_named_records_and_writes_nothing() {
    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let before = s.v2.f.store().generation().unwrap();
    let checks = s.v2.modules.checks("plexus").len();
    // The order of the reply is that of the review, not that of the ticks.
    let selections = json!({"assistants":[SAM],"alfonsos":[GRACE,ADA]});
    let picked = s.picked(&review, &selections).await;
    let grants = picked["grants"].as_array().unwrap();
    let row = |grant: &Value| {
        let holder = &grant["card"]["rows"][0]["holder"];
        (grant["section"].clone(), holder["name"].clone())
    };
    assert_eq!(
        grants.iter().map(row).collect::<Vec<_>>(),
        [
            (json!("alfonsos"), json!("Ada")),
            (json!("alfonsos"), json!("Grace")),
            (json!("assistants"), json!("Sam")),
        ]
    );
    let card = &grants[0]["card"];
    assert_eq!(card["rows"][0]["holder"]["name_source"], "directory");
    assert_eq!(card["rows"][0]["subject"]["name"], "Mail");
    assert_eq!(card["rows"][0]["subject"]["name_source"], "guard");
    assert_eq!(card["computers"][0]["name"], "Studio");
    assert_eq!(card["computers"][0]["name_source"], "paired");
    assert_eq!(card["computers"][1]["name_source"], "unknown");
    assert!(grants.iter().all(|grant| grant["signing"] == "check"));
    assert_eq!(picked["signatureList"], true);
    assert_eq!(picked["selections"], selections);
    assert_eq!(
        picked["selections_digest"],
        sha256_hex(entorhinal_catalog::jcs::to_string(&selections).unwrap())
    );
    assert_eq!(
        s.picked(&review, &ticked(&[], &[])).await["grants"],
        json!([])
    );
    assert_eq!(s.v2.f.store().generation().unwrap(), before);
    assert_eq!(s.v2.modules.checks("plexus").len(), checks);
    assert_eq!(s.prompts(), 0);

    // Every module that checks these permissions has to take a list.
    s.v2.modules.plexus_provides.lock().unwrap().clear();
    assert_eq!(s.picked(&review, &selections).await["signatureList"], false);

    let code = async |params: Value| error_code(s.phone(PICKED_GRANTS, &params).await);
    let mut other = picked_params(&review, &selections);
    other["review_digest"] = json!("0".repeat(64));
    assert_eq!(code(other).await, "review_changed");
    let unoffered = picked_params(&review, &ticked(&[SAM], &[]));
    assert_eq!(code(unoffered).await, "pick_invalid");
    let mut extra = picked_params(&review, &selections);
    extra["accepts"] = json!([PICKS_GRANT]);
    assert_eq!(code(extra).await, "invalid_params");
    let refused =
        s.v2.f
            .op(
                crate::tests::reserved("prefrontal"),
                PICKED_GRANTS,
                picked_params(&review, &selections),
            )
            .await;
    assert_eq!(error_code(refused), "caller_forbidden");
}

#[tokio::test]
async fn option_grant_live_signatures_replace_the_prompt() {
    // The checks during the apply mint new ids and times; what counts is the
    // permission that the review showed.
    let device = |edit: fn(&mut Value)| {
        let mut row = device_row(PHONE);
        edit(&mut row);
        Some(json!({"devices":[row],"computers":[],"tap_devices":[device_row(PHONE)]}))
    };
    let live = device(|_| ());
    let removed = device(|row| row["removed_after"] = json!(100));
    let removed_equal = device(|row| row["removed_after"] = json!(1));
    // Re-registered after removal (`removed_after < registered_at_ms`): a
    // signature issued at/after `removed_after` counts, while one issued before
    // `removed_after` stays void under `cortexkit_fleet_records::verify`.
    let reregistered_fresh = device(|row| {
        row["registered_at_ms"] = json!(10);
        row["removed_after"] = json!(1);
    });
    let reregistered_old_sig = device(|row| {
        row["registered_at_ms"] = json!(100);
        row["removed_after"] = json!(50);
    });
    let unregistered = device(|row| {
        row["registered_at_ms"] = json!(0);
        row["removed_after"] = json!(300);
    });
    let only_taps = Some(json!({"devices":[],"tap_devices":[device_row(PHONE)]}));
    let other_device = Some(json!({"devices":[device_row(TABLET)]}));
    for (case, name, keybook, signer, prompts) in [
        ("live", PLUGIN, live.clone(), PHONE, 0),
        (
            "reregistered fresh sig",
            PLUGIN,
            reregistered_fresh,
            PHONE,
            0,
        ),
        (
            "reregistered pre-removal sig",
            PLUGIN,
            reregistered_old_sig,
            PHONE,
            1,
        ),
        ("removed", PLUGIN, removed, PHONE, 1),
        (
            "removed equal to registration",
            PLUGIN,
            removed_equal,
            PHONE,
            1,
        ),
        ("unregistered", PLUGIN, unregistered, PHONE, 1),
        ("only answers taps", PLUGIN, only_taps, PHONE, 1),
        ("signed by another device", PLUGIN, other_device, PHONE, 1),
        ("no keybook", PLUGIN, None, PHONE, 1),
        ("third-party package", OUTSIDE, live, PHONE, 1),
    ] {
        for (method, selections) in [
            (APPLY_CHECKED, ticked(&[ADA], &[])),
            (APPLY, ticked(&[ADA, GRACE], &[SAM])),
        ] {
            let s = Signing::new().await;
            s.keybook.reply.lock().unwrap().clone_from(&keybook);
            let review = s.prepare(name).await;
            let containers = sign(&s.picked(&review, &selections).await, signer);
            let params = signed_apply(&review, case, &selections, &containers);
            let outcome = if method == APPLY {
                app(&s.v2.f, method, params).await
            } else {
                s.phone(method, &params).await
            };
            assert_eq!(result(outcome)["state"], "applied", "{case} {method}");
            assert_eq!(s.prompts(), prompts, "{case} {method}");
            same_containers(&s.card("plexus").await["grant_containers"], &containers);
            assert_eq!(s.published().len(), 1, "{case} {method}");
        }
    }
}

#[tokio::test]
async fn option_grant_broken_signature_prompts() {
    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let selections = ticked(&[ADA], &[]);
    let mut containers = sign(&s.picked(&review, &selections).await, PHONE);
    // The record and payload stay as offered, so only the signature is wrong.
    let text = containers[0]["container_b64url"].as_str().unwrap();
    let mut container: Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(text).unwrap()).unwrap();
    container["signature"] = json!("MEUCIQ");
    containers[0]["container_b64url"] = json!(URL_SAFE_NO_PAD.encode(container.to_string()));
    let params = signed_apply(&review, "broken", &selections, &containers);
    assert_eq!(
        result(s.phone(APPLY_CHECKED, &params).await)["state"],
        "applied"
    );
    assert_eq!(s.prompts(), 1);
}

#[tokio::test]
async fn option_grant_apply_without_ticks_prompts_as_before() {
    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let mut params = apply(&review, "no-ticks");
    params["selections"] = ticked(&[], &[]);
    assert_eq!(
        result(s.phone(APPLY_CHECKED, &params).await)["state"],
        "applied"
    );
    assert_eq!(s.prompts(), 1);
    assert_eq!(s.keybook.reads.load(Ordering::SeqCst), 0);
    assert!(s.published().is_empty());
    let card = s.card("plexus").await;
    assert_eq!(card["state"], "approved");
    assert!(card.get("grant_containers").is_none());
    assert!(card.get("grant_publish_pending").is_none());
}

#[tokio::test]
async fn option_grant_containers_must_be_exactly_the_ticked_ones() {
    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let selections = ticked(&[ADA, GRACE], &[]);
    let two = sign(&s.picked(&review, &selections).await, PHONE);
    let three = sign(
        &s.picked(&review, &ticked(&[ADA, GRACE], &[SAM])).await,
        PHONE,
    );
    // Signed by the same device, but for ids the review never showed.
    let other_review = s.prepare(PLUGIN).await;
    let other = sign(&s.picked(&other_review, &selections).await, PHONE);
    let edited = |edit: &dyn Fn(&mut Value)| {
        let mut containers = two.clone();
        edit(&mut containers[1]);
        containers
    };
    let swapped = {
        let mut containers = two.clone();
        containers[1]["container_b64url"] = two[0]["container_b64url"].clone();
        containers
    };
    // The same permission in other bytes is not what the review offers.
    let reworded = edited(&|sent| {
        let text = sent["container_b64url"].as_str().unwrap();
        let bytes = String::from_utf8(URL_SAFE_NO_PAD.decode(text).unwrap()).unwrap();
        let spaced = bytes.replacen(r#""computers":"#, r#""computers": "#, 1);
        assert_ne!(bytes, spaced);
        sent["container_b64url"] = json!(URL_SAFE_NO_PAD.encode(spaced));
    });
    let relabelled = {
        let mut container = other.clone();
        for (container, shown) in container.iter_mut().zip(&two) {
            container["grant_id"] = shown["grant_id"].clone();
        }
        container
    };
    let cases = vec![
        ("none", vec![]),
        ("missing", two[..1].to_vec()),
        ("extra", three),
        ("repeated", vec![two[0].clone(), two[0].clone()]),
        ("repeated beside all", [&two[..], &two[..1]].concat()),
        ("another review's", other),
        ("another review's under these ids", relabelled),
        ("swapped", swapped),
        ("reworded", reworded),
        (
            "another section",
            edited(&|sent| sent["section"] = json!("assistants")),
        ),
        (
            "not base64",
            edited(&|sent| sent["container_b64url"] = json!("%")),
        ),
        (
            "not a container",
            edited(&|sent| sent["container_b64url"] = json!(URL_SAFE_NO_PAD.encode("{}"))),
        ),
    ];
    let mut index = 0;
    let mut refuse = async |case: &str, params: Value| {
        index += 1;
        let mut params = params;
        params["request_key"] = json!(format!("mismatch-{index}"));
        let refused = s.phone(APPLY_CHECKED, &params).await;
        assert_eq!(error_code(refused), "grant_containers_mismatch", "{case}");
    };
    let checks = s.v2.modules.checks("plexus").len();
    for (case, containers) in cases {
        refuse(case, signed_apply(&review, "", &selections, &containers)).await;
    }
    let mut absent = apply(&review, "");
    absent["selections"] = selections.clone();
    refuse("absent", absent).await;
    refuse(
        "unticked",
        signed_apply(&review, "", &ticked(&[], &[]), &two),
    )
    .await;

    assert_eq!(s.prompts(), 0);
    assert_eq!(s.keybook.reads.load(Ordering::SeqCst), 0);
    assert_eq!(s.v2.modules.checks("plexus").len(), checks);
    assert!(installed(&s.v2.f).is_empty());
    assert!(s.published().is_empty());

    // None of the refusals used anything up.
    let params = signed_apply(&review, "exact", &selections, &two);
    assert_eq!(
        result(s.phone(APPLY_CHECKED, &params).await)["state"],
        "applied"
    );
    assert_eq!(s.prompts(), 0);
}

#[tokio::test]
async fn option_grant_used_ids_prompt_and_then_refuse_the_install() {
    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let selections = ticked(&[ADA], &[]);
    let containers = sign(&s.picked(&review, &selections).await, PHONE);
    let db = rusqlite::Connection::open(s.v2.f.tools.root.join("store.db")).unwrap();
    let used = db
        .execute("UPDATE catalog_review_grant_id SET consumed_at_ms=1", [])
        .unwrap();
    assert_eq!(used, 3);
    let params = signed_apply(&review, "used", &selections, &containers);
    assert_eq!(
        error_code(s.phone(APPLY_CHECKED, &params).await),
        "grant_id_used"
    );
    assert_eq!(s.prompts(), 1);
    assert!(installed(&s.v2.f).is_empty());
    assert!(
        s.published().is_empty(),
        "a failed install publishes nothing"
    );
}

#[tokio::test]
async fn option_grant_changed_permission_changes_the_review_before_any_prompt() {
    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let selections = ticked(&[ADA], &[]);
    let containers = sign(&s.picked(&review, &selections).await, PHONE);
    *s.action.lock().unwrap() = "Read and delete mail";
    let params = signed_apply(&review, "changed", &selections, &containers);
    let refused = refusal(s.phone(APPLY_CHECKED, &params).await);
    assert_eq!(refused["code"], "review_changed");
    assert_eq!(s.prompts(), 0);
    // The replacement offers the new permission under ids of its own.
    let next = &refused["detail"];
    let containers = sign(&s.picked(next, &selections).await, PHONE);
    let params = signed_apply(next, "changed-again", &selections, &containers);
    assert_eq!(
        result(s.phone(APPLY_CHECKED, &params).await)["state"],
        "applied"
    );
    assert_eq!(s.prompts(), 0);
}

#[tokio::test]
async fn option_grant_request_key_covers_the_containers() {
    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let selections = ticked(&[ADA], &[]);
    let picked = s.picked(&review, &selections).await;
    let params = |device| signed_apply(&review, "same-key", &selections, &sign(&picked, device));
    let applied = result(s.phone(APPLY_CHECKED, &params(PHONE)).await);
    assert_eq!(
        result(s.phone(APPLY_CHECKED, &params(PHONE)).await),
        applied
    );
    assert_eq!(s.published().len(), 1, "a replay publishes nothing again");
    assert_eq!(
        error_code(s.phone(APPLY_CHECKED, &params(TABLET)).await),
        "request_key_conflict"
    );
    let mut large = params(PHONE);
    large["request_key"] = json!("large");
    large["grant_containers"][0]["container_b64url"] = json!("A".repeat(1_048_576));
    let refused = refusal(s.phone(APPLY_CHECKED, &large).await);
    assert_eq!(refused["code"], "invalid_params");
    assert_eq!(refused["detail"], json!({"field":"grant_containers"}));
}

#[tokio::test]
async fn option_grant_publish_failure_keeps_the_install_and_a_replay_retries() {
    for effect in [
        Effect::FailBefore,
        Effect::LoseReply,
        Effect::Refuse("elicitation_unavailable"),
    ] {
        let s = Signing::new().await;
        s.v2.f.cingulate.script("fleet.record_publish", effect);
        let review = s.prepare(PLUGIN).await;
        let selections = ticked(&[ADA], &[SAM]);
        let containers = sign(&s.picked(&review, &selections).await, PHONE);
        let params = signed_apply(&review, "publish-later", &selections, &containers);
        let applied = result(s.phone(APPLY_CHECKED, &params).await);
        assert_eq!(applied["state"], "applied");
        assert_eq!(installed(&s.v2.f).len(), 1);
        let card = s.card("plexus").await;
        same_containers(&card["grant_containers"], &containers);
        assert_eq!(card["grant_publish_pending"], true);
        let other = s.card("prefrontal").await;
        assert_eq!(other["state"], "approved");
        assert!(other.get("grant_containers").is_none());
        assert!(other.get("grant_publish_pending").is_none());

        assert_eq!(result(s.phone(APPLY_CHECKED, &params).await), applied);
        assert_eq!(s.published().len(), 2);
        assert!(s
            .card("plexus")
            .await
            .get("grant_publish_pending")
            .is_none());
        assert_eq!(s.prompts(), 0);
    }
}

#[tokio::test]
async fn option_grant_64_containers_publish_under_one_list_signature() {
    let s = Signing::new().await;
    let many = |count: usize| {
        let mut reply = offer(1, "Read mail", true);
        let template = reply["card_picks"]["sections"][0].clone();
        let mut selections = json!({});
        let holders: Vec<_> = (1..=count).collect();
        reply["card_picks"]["sections"] = holders
            .chunks(16)
            .enumerate()
            .map(|(index, chunk)| {
                let key = format!("permission-group-{index}");
                let ids: Vec<_> = chunk.iter().map(|n| format!("agent_{n:016x}")).collect();
                let mut section = template.clone();
                section["key"] = json!(key);
                if index != 0 {
                    section["kind"] = json!("assistant");
                    section["label"] =
                        json!(format!("Which assistants in group {index} may use Mail?"));
                }
                section["max"] = json!(ids.len());
                section["options"] = ids.iter().map(|id| json!({"id":id,"label":id})).collect();
                section["grant"]["records"] = chunk
                    .iter()
                    .zip(&ids)
                    .map(|(n, id)| {
                        json!({"grant_id":format!("{n:032x}"),
                    "holders":{(id):{"holder":{"kind":"agent","agent_id":id}}}})
                    })
                    .collect();
                selections[&key] = json!(ids);
                section
            })
            .collect();
        s.v2.modules.answer("plexus", move |_| reply.clone());
        selections
    };

    many(65);
    let mut params = add(PLUGIN);
    params["accepts"] = json!([PICKS_GRANT]);
    let error = refusal(s.phone(PREPARE, &params).await);
    assert_eq!(error["code"], "consumer_contract_violation", "{error}");
    assert_eq!(error["detail"]["field"], "grant", "{error}");
    assert!(
        error["message"]
            .as_str()
            .unwrap()
            .ends_with("too many records"),
        "{error}"
    );

    let selections = many(64);
    let review = s.prepare(PLUGIN).await;
    let picked = s.picked(&review, &selections).await;
    assert_eq!(picked["signatureList"], true);
    let mut containers = sign(&picked, PHONE);
    assert_eq!(containers.len(), 64);
    assert!(serde_json::to_vec(&containers).unwrap().len() < 1_048_576);

    containers.push(containers[0].clone());
    let over = signed_apply(&review, "too-many", &selections, &containers);
    assert_eq!(
        error_code(app(&s.v2.f, APPLY, over).await),
        "grant_containers_mismatch"
    );
    assert!(s.published().is_empty());
    containers.pop();

    let params = signed_apply(&review, "list-limit", &selections, &containers);
    assert_eq!(
        result(app(&s.v2.f, APPLY, params).await)["state"],
        "applied"
    );
    assert_eq!(
        s.prompts(),
        0,
        "the list signature must approve the install"
    );
    let texts: Vec<_> = containers.iter().map(|c| &c["container_b64url"]).collect();
    assert_eq!(
        s.published(),
        [json!({"containers_b64url":texts,"subject_names":{"mail":"Mail"}})]
    );
    let card = s.card("plexus").await;
    same_containers(&card["grant_containers"], &containers);
    assert!(
        card.get("grant_publish_pending").is_none(),
        "Approvals must acknowledge all 64 grants"
    );
}

#[tokio::test]
async fn option_grant_publish_sends_names_only_when_approvals_takes_them() {
    for (provides, names) in [
        (
            &[APPROVALS_OPTION_GRANT, APPROVALS_PUBLISH_NAMES][..],
            json!({"mail":"Mail"}),
        ),
        (&[APPROVALS_OPTION_GRANT][..], Value::Null),
    ] {
        let s = Signing::new().await;
        s.approvals(provides);
        let review = s.prepare(PLUGIN).await;
        let selections = ticked(&[ADA], &[SAM]);
        let containers = sign(&s.picked(&review, &selections).await, PHONE);
        // The app may send them in any order.
        let reversed: Vec<_> = containers.iter().rev().cloned().collect();
        let params = signed_apply(&review, "names", &selections, &reversed);
        result(s.phone(APPLY_CHECKED, &params).await);
        let texts: Vec<_> = containers.iter().map(|c| &c["container_b64url"]).collect();
        let mut expected = json!({"containers_b64url":texts});
        if !names.is_null() {
            expected["subject_names"] = names;
        }
        assert_eq!(s.published(), [expected]);
        same_containers(&s.card("plexus").await["grant_containers"], &containers);
    }
}

/// Hands one container to Approvals before the apply does.
async fn publish_first(s: &Signing, container: &Value) {
    let client = ConsentClient {
        connector: &s.v2.f.cingulate,
        deadline: Instant::now() + std::time::Duration::from_secs(5),
    };
    let container = container["container_b64url"].as_str().unwrap().to_owned();
    client
        .fleet_record_publish(&[container], None)
        .await
        .unwrap();
}

#[tokio::test]
async fn option_grant_container_that_approvals_already_has_wins() {
    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let selections = ticked(&[ADA, GRACE], &[]);
    let picked = s.picked(&review, &selections).await;
    let (mine, earlier) = (sign(&picked, PHONE), sign(&picked, TABLET));
    publish_first(&s, &earlier[1]).await;
    let params = signed_apply(&review, "stays", &selections, &mine);
    result(s.phone(APPLY_CHECKED, &params).await);
    let card = s.card("plexus").await;
    same_containers(
        &card["grant_containers"],
        &[mine[0].clone(), earlier[1].clone()],
    );
    assert!(card.get("grant_publish_pending").is_none());
}

fn publish_samples(name: &str, mut records: Vec<String>) {
    normalize_review_handles(&mut records);
    published_file(SAMPLES, name, records);
}

impl Signing {
    async fn sample(&self, records: &mut Vec<String>, case: &str, method: &str, params: Value) {
        routed(&self.v2.f, self.phone, records, case, method, params).await;
    }

    async fn card_sample(&self, records: &mut Vec<String>, module: &str, case: &str) {
        let card = self.v2.f.store().catalog_pending_install_card().unwrap();
        let params = json!({"card_id":card.unwrap()});
        let method = crate::catalog_card_status::METHOD;
        let principal = crate::tests::reserved(module);
        let outcome = self.v2.f.op(principal, method, params.clone()).await;
        record(case, method, &params, outcome, records);
    }
}

#[tokio::test]
async fn option_grant_served_vectors() {
    let (mut reviews, mut picked, mut applies, mut cards) = (vec![], vec![], vec![], vec![]);

    let s = Signing::new().await;
    let mut params = add(PLUGIN);
    params["accepts"] = json!([PICKS_GRANT]);
    let review = result(on_route(&s.v2.f, s.phone, PREPARE, &params).await);
    let get = json!({"review_id":review["review_id"],"accepts":[PICKS_GRANT]});
    s.sample(&mut reviews, "two-sections-with-grants", GET, get)
        .await;
    let old = json!({"review_id":review["review_id"]});
    s.sample(&mut reviews, "app-that-cannot-sign", GET, old)
        .await;

    let one = ticked(&[ADA], &[]);
    let all = ticked(&[ADA, GRACE], &[SAM]);
    let params = picked_params(&review, &all);
    s.sample(&mut picked, "ticked-fonsos", PICKED_GRANTS, params.clone())
        .await;
    let none = picked_params(&review, &ticked(&[], &[]));
    s.sample(&mut picked, "no-ticks", PICKED_GRANTS, none).await;
    s.v2.modules.plexus_provides.lock().unwrap().clear();
    s.sample(&mut picked, "no-signature-list", PICKED_GRANTS, params)
        .await;

    let single = sign(&s.picked(&review, &one).await, PHONE);
    let mismatch = signed_apply(&review, "mismatch", &all, &single);
    s.sample(
        &mut applies,
        "grant-containers-mismatch",
        APPLY_CHECKED,
        mismatch,
    )
    .await;
    let params = signed_apply(&review, "one-container", &one, &single);
    for case in ["one-container", "one-container-replayed"] {
        s.sample(&mut applies, case, APPLY_CHECKED, params.clone())
            .await;
    }
    s.card_sample(&mut cards, "plexus", "one-container").await;
    s.card_sample(&mut cards, "prefrontal", "another-module")
        .await;

    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let offered = s.picked(&review, &all).await;
    let mine = sign(&offered, PHONE);
    publish_first(&s, &sign(&offered, TABLET)[0]).await;
    let params = signed_apply(&review, "several-containers", &all, &mine);
    let case = "several-containers-from-a-computer";
    local(&s.v2.f, &mut applies, case, APPLY, params).await;
    s.card_sample(&mut cards, "plexus", "earlier-container-stays")
        .await;

    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let single = sign(&s.picked(&review, &one).await, PHONE);
    *s.action.lock().unwrap() = "Read and delete mail";
    let params = signed_apply(&review, "changed", &one, &single);
    s.sample(&mut applies, "review-changed", APPLY_CHECKED, params)
        .await;

    let s = Signing::new().await;
    s.v2.f
        .cingulate
        .script("fleet.record_publish", Effect::FailBefore);
    let review = s.prepare(PLUGIN).await;
    let single = sign(&s.picked(&review, &one).await, PHONE);
    let params = signed_apply(&review, "publish-pending", &one, &single);
    result(s.phone(APPLY_CHECKED, &params).await);
    s.card_sample(&mut cards, "plexus", "publish-pending").await;

    let s = Signing::new().await;
    let review = s.prepare(PLUGIN).await;
    let mut params = apply(&review, "nothing-ticked");
    params["selections"] = ticked(&[], &[]);
    result(s.phone(APPLY_CHECKED, &params).await);
    s.card_sample(&mut cards, "plexus", "no-permissions").await;

    publish_samples("review.json", reviews);
    publish_samples("picked-grants.json", picked);
    publish_samples("apply.json", applies);
    publish_samples("card-status.json", cards);
}
