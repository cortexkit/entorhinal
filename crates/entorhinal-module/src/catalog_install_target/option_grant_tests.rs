//! Signed permissions behind the picks of the `catalog_install` card, from the
//! consumer's check to the `catalog.card_status` its guard reads.

use super::*;
use crate::catalog_card_status::METHOD as STATUS;
use crate::catalog_consumer::APPROVALS_OPTION_GRANT;
use crate::catalog_install_target::{Change, ReviewUse};
use crate::consent::{CARD_APPLIES_TO_CAPABILITY, CARD_PICKS_CAPABILITY};
use crate::tests::reserved;

const OWNER: &str = crate::WRITER_MODULE;
const COMPUTER: &str = "10000000000000000000000000000000";

fn grant(section: &str, agent: &str, mint: u8, deliver_until_ms: i64) -> Value {
    let part = if section == "notes" { 1 } else { 2 };
    json!({
        "issuer":OWNER,"fleet_id":"12".repeat(16),"computers":[COMPUTER],
        "issued_at_ms":i64::from(mint),"deliver_until_ms":deliver_until_ms,"expires_at_ms":null,
        "access":[{"subject":{"kind":"package","id":section},"actions":[{"id":"list",
            "definition_digest":"ab".repeat(32),"label":"List notes","effect":"read"}]}],
        "records":[{"grant_id":format!("{mint:02x}{part:02x}").repeat(8),
            "holders":{(agent):{"holder":{"kind":"agent","agent_id":agent}}}}],
        "subject_names":{(section):"My notes"},
    })
}

/// A check reply with two offers. `mint` stands for the ids and times that a
/// consumer makes anew for every check.
fn offer(mint: u8) -> Value {
    let section = |key: &str, agent: &str, deliver_until_ms: i64| {
        json!({"key":key,"kind":"alfonso","label":"Who may use it?","min":0,"max":1,
            "options":[{"id":agent,"label":"Ada"}],
            "grant":grant(key, agent, mint, deliver_until_ms)})
    };
    json!({"ok":true,"card_section":"Verified skill section","card_picks":{"sections":[
        section("notes","agent_1",90_000),
        section("mail","agent_2",45_100),
    ]}})
}

fn without_grants(mut reply: Value) -> Value {
    for section in reply["card_picks"]["sections"].as_array_mut().unwrap() {
        section.as_object_mut().unwrap().remove("grant");
    }
    reply
}

async fn fixture(approvals: &[&str], reply: Value) -> Fixture {
    let f = Fixture::new().await;
    f.consumers.listed.lock().unwrap().push(json!({
        "module_id":"cingulate","ready":true,"roles":[],"control_ops":[],
        "capabilities":{"provides":approvals,"requires":[]}}));
    answer_checks_with(&f, reply);
    f
}

fn answer_checks_with(f: &Fixture, reply: Value) {
    *f.consumers.consumer.check_reply.lock().unwrap() = reply;
}

const SIGNING: &[&str] = &[
    CARD_PICKS_CAPABILITY,
    CARD_APPLIES_TO_CAPABILITY,
    APPROVALS_OPTION_GRANT,
];

fn checks(f: &Fixture) -> Vec<Value> {
    let calls = f.consumers.consumer.calls.lock().unwrap();
    let checks = calls
        .iter()
        .filter(|(method, _)| method == "catalog_consumer.check");
    checks.map(|(_, params)| params.clone()).collect()
}

/// Files the card and returns its id.
async fn file_card(f: &Fixture) -> String {
    let waiting = tool_result(f.install_package(NAME).await);
    assert_eq!(waiting["state"], "waiting_for_approval", "{waiting}");
    waiting["card_id"].as_str().unwrap().to_owned()
}

async fn status(f: &Fixture, module: &str, card_id: &str) -> Value {
    let params = json!({"card_id":card_id});
    result(f.op(reserved(module), STATUS, params).await)
}

#[tokio::test]
async fn option_grant_card_carries_grants_only_when_approvals_takes_them() {
    let f = fixture(SIGNING, offer(1)).await;
    file_card(&f).await;
    let checked = checks(&f);
    assert!(!checked.is_empty());
    assert!(checked
        .iter()
        .all(|params| params["accepts"] == json!(["picks.grant"])));
    let signing = agent_requests_install_card(&f);
    assert_eq!(
        signing["card_picks"],
        offer(1)["card_picks"],
        "the consumer's sections, grants included"
    );
    assert_eq!(signing["applies_to"], "every_computer");
    // The clock reads 100 and the mail offer can be delivered until 45,100.
    assert_eq!(signing["expires_in_ms"], 45_000);

    let older = &SIGNING[..2];
    let f = fixture(older, without_grants(offer(1))).await;
    file_card(&f).await;
    let checked = checks(&f);
    assert!(!checked.is_empty());
    assert!(checked.iter().all(|params| params.get("accepts").is_none()));
    let plain = agent_requests_install_card(&f);
    assert_eq!(plain["card_picks"], without_grants(offer(1))["card_picks"]);
    assert_eq!(plain["picks_digest"], signing["picks_digest"]);
    assert_eq!(plain["applies_to"], "every_computer");
    assert_eq!(plain["expires_in_ms"], crate::consent::CARD_LIFETIME_MS);
}

#[tokio::test]
async fn option_grant_unasked_or_undeliverable_offer_files_no_card() {
    let f = fixture(&SIGNING[..2], offer(1)).await;
    assert_eq!(
        error_code(f.install_package(NAME).await),
        "consumer_contract_violation"
    );
    assert_eq!(f.cingulate.card_count(), 0);

    let mut late = offer(1);
    late["card_picks"]["sections"][0]["grant"]["deliver_until_ms"] = json!(clock());
    let f = fixture(SIGNING, late).await;
    assert_eq!(error_code(f.install_package(NAME).await), "consent_expired");
    assert_eq!(f.cingulate.card_count(), 0);
    // A retry with the same arguments can use a fresh offer.
    answer_checks_with(&f, offer(2));
    file_card(&f).await;
}

#[tokio::test]
async fn option_grant_card_status_gives_containers_to_their_module_only() {
    let f = fixture(SIGNING, offer(1)).await;
    let card_id = file_card(&f).await;
    assert!(status(&f, OWNER, &card_id)
        .await
        .get("grant_containers")
        .is_none());
    let selections = json!({"notes":["agent_1"],"mail":["agent_2"]});
    f.cingulate
        .answer_picks_signed(&card_id, &selections, 7)
        .unwrap();
    // The check after the approval mints new ids and times.
    answer_checks_with(&f, offer(2));
    let installed = tool_result(f.install_package(NAME).await);
    assert_eq!(installed["state"], "installed", "{installed}");

    let signed = f.cingulate.record(&card_id)["grant_containers"].clone();
    assert_eq!(signed.as_array().unwrap().len(), 2);
    let own = status(&f, OWNER, &card_id).await;
    assert_eq!(own["state"], "approved");
    assert_eq!(own["grant_containers"], signed);

    // Another module that may read the card gets no permission.
    let other = status(&f, "basal", &card_id).await;
    assert_eq!(other["state"], "approved");
    assert!(other.get("grant_containers").is_none(), "{other}");
    assert_eq!(
        status(&f, "plexus", &card_id).await,
        json!({"state":"unknown"})
    );

    // Containers for another module's section, or for none, stay hidden from
    // the owner of the picks too.
    let mut mixed = signed.clone();
    mixed[0]["section"] = json!("calendars");
    let mut loose = signed[1].clone();
    loose.as_object_mut().unwrap().remove("section");
    mixed.as_array_mut().unwrap().push(loose);
    let db = rusqlite::Connection::open(f.store().store_folder().join("store.db")).unwrap();
    let changed = db
        .execute(
            "UPDATE consent_request SET settlement_json=
                 json_set(settlement_json,'$.grant_containers',json(?1)) WHERE elicitation_id=?2",
            [mixed.to_string(), card_id.clone()],
        )
        .unwrap();
    assert_eq!(changed, 1);
    let filtered = status(&f, OWNER, &card_id).await;
    assert_eq!(filtered["grant_containers"], json!([signed[1]]));
}

#[tokio::test]
async fn option_grant_card_status_omits_containers_for_a_choice_on_this_computer() {
    let f = fixture(SIGNING, offer(1)).await;
    let card_id = file_card(&f).await;
    let digest = agent_requests_install_card(&f)["picks_digest"].clone();
    let selections = json!({"notes":["agent_1"],"mail":[]});
    f.cingulate
        .answer_picks(&card_id, digest.as_str().unwrap(), &selections, true)
        .unwrap();
    let installed = tool_result(f.install_package(NAME).await);
    assert_eq!(installed["state"], "installed", "{installed}");
    let own = status(&f, OWNER, &card_id).await;
    assert_eq!(own["state"], "approved");
    assert_eq!(own["selections"], json!({(OWNER):selections}));
    assert!(own.get("grant_containers").is_none(), "{own}");
}

#[tokio::test]
async fn option_grant_proposal_stamp_ignores_minted_fields_only() {
    let f = fixture(SIGNING, offer(1)).await;
    let work = f.tools.handler.install_work();
    let propose = |picks_grant| {
        work.propose(
            Change::decode(json!({"request_key":"stamp","add":[{"name":NAME}]})).unwrap(),
            clock(),
            None,
            Instant::now() + std::time::Duration::from_secs(30),
            ReviewUse::TextCard {
                picks_grant,
                words: false,
            },
        )
    };
    let first = propose(true).await.unwrap();
    assert!(first.picks_grant);
    answer_checks_with(&f, offer(2));
    assert_eq!(propose(true).await.unwrap().stamp, first.stamp);

    let mut wider = offer(2);
    wider["card_picks"]["sections"][0]["grant"]["computers"] = json!([COMPUTER, "20".repeat(16)]);
    answer_checks_with(&f, wider);
    assert_ne!(propose(true).await.unwrap().stamp, first.stamp);

    // A proposal made without grants is checked again without them.
    answer_checks_with(&f, without_grants(offer(1)));
    let plain = propose(false).await.unwrap();
    assert!(!plain.picks_grant);
    assert!(checks(&f).last().unwrap().get("accepts").is_none());
}
