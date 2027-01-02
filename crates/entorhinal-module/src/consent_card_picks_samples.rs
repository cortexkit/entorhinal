use entorhinal_core::{
    agent::consent::{ConsentRequest, RecordedPicks, RequestIdentity, RequestState},
    catalog_agent::{CardPicks, ConsumerCheck},
    RegistryError,
};
use serde_json::{json, Value};
use subc_protocol::scope::ScopeStamp;
use tokio::time::Instant;

use crate::{
    consent::{read_sample_settlement, render_card, CardContext},
    consent_client::{ConsentConnector, CALL_BUDGET},
    fake_cingulate::{decoder, FakeCingulate},
};

fn samples() -> Value {
    serde_json::from_slice(include_bytes!(
        "../tests/fixtures/consent-card-picks-v1/cases.json"
    ))
    .unwrap()
}

fn card_picks(params: &Value) -> CardPicks {
    CardPicks {
        card_picks: params["card_picks"].clone(),
        picks_digest: params["picks_digest"].as_str().unwrap().into(),
        section_grants: Default::default(),
    }
}

fn install_card(picks: CardPicks) -> Value {
    let row = ConsentRequest {
        identity: RequestIdentity {
            agent_id: "agent-alf".into(),
            tool: "catalog_install".into(),
            request_key: "garden-planner".into(),
        },
        args_digest: "argument-digest".into(),
        scope_ref: "head:alf".into(),
        scope_epoch: 7,
        created_at_ms: 0,
        elicitation_id: None,
        settlement: None,
        state: RequestState::Awaiting,
        outcome: None,
    };
    let check = ConsumerCheck {
        module_id: "garden-planner".into(),
        kinds: vec![entorhinal_catalog::Kind::Flow],
        card_section: "Use the selected calendars and chats".into(),
        card_facts: None,
        picks: Some(picks),
        needs: vec![],
        review_flow: None,
        display_name: None,
    };
    let context = CardContext {
        caller_label: "ALF".into(),
        target_kind: "catalog_plan".into(),
        target_label: "Garden Planner".into(),
        target_scope: json!({
            "operation": "install",
            "target": {"prepared": {"packages": [{"root_certified": true}], "checks": [check]}},
        }),
        approves_folder: false,
        applies_to_every_computer: false,
        everyday: false,
        words: false,
        consumer_words: Default::default(),
        kind_title: None,
        policy: Default::default(),
    };
    render_card(&row, &context).unwrap()
}

#[test]
fn install_request_matches_published_pick_fields() {
    let samples = samples();
    for name in ["request", "refresh"] {
        let expected = &samples[name]["params"];
        let actual = install_card(card_picks(expected));
        for field in ["require_presence", "card_picks", "picks_digest"] {
            assert_eq!(actual.get(field), Some(&expected[field]), "{name}: {field}");
        }
        assert!(actual
            .pointer("/scope/target/target/prepared/checks/0/picks")
            .is_none());
        decoder::decode(actual).unwrap();
    }
}

/// A review v2 pick section may carry a `note`; Cingulate's decoder refuses
/// unknown section members, so the agent tool's card leaves it out while the
/// digest still covers the consumer's picks.
#[test]
fn install_card_leaves_out_a_review_pick_note() {
    let samples = samples();
    let expected = &samples["request"]["params"];
    let mut noted = card_picks(expected);
    noted.card_picks["sections"][0]["note"] =
        json!("Fonsos that already use it keep their access.");
    let card = install_card(noted.clone());
    assert_eq!(card["card_picks"], expected["card_picks"]);
    assert_eq!(card["picks_digest"], json!(noted.picks_digest));
    decoder::decode(card).unwrap();

    // The oracle refuses the same card when the note is kept.
    let mut kept = install_card(card_picks(expected));
    kept["card_picks"] = noted.card_picks;
    assert!(decoder::decode(kept).is_err());
}

/// `preselected` is left out of the card like `note`, while the card's digest
/// is the one over the consumer's picks with the list still in them.
#[test]
fn install_card_leaves_out_review_preselected_picks() {
    let samples = samples();
    let expected = &samples["request"]["params"];
    let mut offered = expected["card_picks"].clone();
    offered["sections"][0]["preselected"] =
        json!([offered["sections"][0]["options"][0]["id"].clone()]);
    let picks = CardPicks::from_review_check(&offered).unwrap();
    assert_ne!(json!(picks.picks_digest), expected["picks_digest"]);

    let card = install_card(picks.clone());
    assert_eq!(card["card_picks"], expected["card_picks"]);
    assert_eq!(card["picks_digest"], json!(picks.picks_digest));
    decoder::decode(card).unwrap();

    // Cingulate's decoder refuses the same card when the list is kept.
    let mut kept = install_card(card_picks(expected));
    kept["card_picks"] = offered;
    assert!(decoder::decode(kept).is_err());
}

fn grant(option: &str, grant_id: &str) -> Value {
    json!({
        "issuer":"garden-planner","fleet_id":"12".repeat(16),"computers":["10".repeat(16)],
        "issued_at_ms":1_000,"deliver_until_ms":61_000,"expires_at_ms":null,
        "access":[{"subject":{"kind":"package","id":"garden"},"actions":[{"id":"list",
            "definition_digest":"ab".repeat(32),"label":"List plants","effect":"read"}]}],
        "records":[{"grant_id":grant_id.repeat(16),
            "holders":{(option):{"holder":{"kind":"computer"}}}}],
        "subject_names":{"garden":"Garden Planner"},
    })
}

/// Sections with a `grant` go onto the card with it, unchanged. The card's
/// other pick fields stay as they are without grants.
#[test]
fn install_card_carries_section_grants_unchanged() {
    let samples = samples();
    let expected = &samples["request"]["params"];
    let mut offered = expected["card_picks"].clone();
    for (n, section) in offered["sections"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        let option = section["options"][0]["id"].as_str().unwrap().to_owned();
        section["provider_module"] = json!("garden-planner");
        section["grant"] = grant(&option, &format!("{n:02x}"));
    }
    let picks = CardPicks::from_check_with_grants(&offered, "garden-planner").unwrap();
    assert!(!picks.section_grants.is_empty());
    let card = install_card(picks.clone());
    assert_eq!(card["card_picks"], offered);
    assert_eq!(card["picks_digest"], json!(picks.picks_digest));
    assert!(card
        .pointer("/scope/target/target/prepared/checks/0/picks")
        .is_none());
    decoder::decode(card.clone()).unwrap();

    // Approvals refuses an offer that doesn't fit its card.
    for (pointer, value) in [
        ("/card_picks/sections/0/grant/issuer", json!("Garden")),
        (
            "/card_picks/sections/0/grant/records/0/holders",
            json!({"nobody":{"holder":{"kind":"computer"}}}),
        ),
    ] {
        let mut broken = card.clone();
        *broken.pointer_mut(pointer).unwrap() = value;
        assert!(decoder::decode(broken).is_err(), "{pointer}");
    }
}

#[test]
fn decoder_accepts_published_pick_requests() {
    let samples = samples();
    for name in ["request", "refresh"] {
        let case = &samples[name];
        assert_eq!(case["reply"]["frame_type"], "response");
        let params = &case["params"];
        let decoded = decoder::decode(params.clone());
        assert_eq!(decoded.as_ref(), Ok(params), "{name}");
    }
}

#[test]
fn decoder_matches_published_pick_request_refusals() {
    let samples = samples();
    for (name, case) in samples["request_refusals"].as_object().unwrap() {
        let reply = &case["reply"];
        assert_eq!(reply["frame_type"], "error", "{name}");
        assert_eq!(
            decoder::decode(case["params"].clone()),
            Err(reply["body"]["code"].as_str().unwrap()),
            "{name}"
        );
    }
}

fn bound_install_record(record: &Value, install: &Value) -> Value {
    // The sample is for a generic card. Give the copy Entorhinal's binding and
    // choice IDs; preserve Cingulate's digest, selections, and presence mark.
    let mut bound = record.clone();
    for field in ["binding", "options", "default"] {
        bound[field] = install[field].clone();
    }
    bound["answered_choice_id"] = json!("approve_once");
    bound
}

#[test]
fn install_reads_published_requester_settlement() {
    let samples = samples();
    let record = &samples["requester_settled"]["reply"]["body"]["result"];
    assert!(record.get("binding").is_none());
    assert!(read_sample_settlement(record).is_none());

    let offered = card_picks(&samples["refresh"]["params"]);
    let install = install_card(offered.clone());
    let bound = bound_install_record(record, &install);
    let parsed = read_sample_settlement(&bound).expect("bound requester settlement");
    let answer = &samples["phone_approved"]["params"];
    assert_eq!(parsed.choice.as_deref(), Some("approve_once"));
    assert_eq!(
        parsed.picks.as_deref(),
        Some(&RecordedPicks {
            picks_digest: Some(answer["picksDigest"].as_str().unwrap().into()),
            presence: Some("verified".into()),
            selections: Some(answer["selections"].clone()),
        })
    );
    assert_eq!(offered.verify(&parsed).unwrap(), &answer["selections"]);
}

#[tokio::test]
async fn published_answer_refusals_leave_the_card_pending_and_fail_install_validation() {
    let samples = samples();
    let offered = card_picks(&samples["refresh"]["params"]);
    let install = install_card(offered.clone());
    let settled = &samples["requester_settled"]["reply"]["body"]["result"];
    let settled = read_sample_settlement(&bound_install_record(settled, &install)).unwrap();

    // File the current (refreshed) picks directly; answer refusal does not
    // depend on how the card reached that version.
    let fake = FakeCingulate::new();
    let stamp: ScopeStamp = serde_json::from_value(json!({
        "owner": {"kind": "reserved", "module_id": "prefrontal"},
        "ref": "head:alf",
        "scope_epoch": 7,
        "kind": "head",
        "attributes": {"agent_id": "agent-alf"},
        "owner_authorized": true,
    }))
    .unwrap();
    let deadline = Instant::now() + CALL_BUDGET;
    let route = fake.open(&stamp, deadline).await.unwrap();
    let current = &samples["refresh"];
    let filed = route
        .call(
            current["method"].as_str().unwrap(),
            current["params"].clone(),
            deadline,
        )
        .await
        .unwrap();
    assert_eq!(filed, current["reply"]["body"]["result"]);
    let id = filed["elicitation_id"].as_str().unwrap();
    let pending = fake.record(id);
    assert_eq!(pending["state"], "pending");

    let refusals = samples["answer_refusals"]
        .as_object()
        .unwrap()
        .iter()
        // The helper submits a grant with picks; it cannot send a decline or
        // omit selections, which Cingulate refuses as invalid choices.
        .filter(|(name, _)| !matches!(name.as_str(), "decline-with-picks" | "missing-selections"))
        .map(|(name, case)| (name.as_str(), case))
        .chain(std::iter::once((
            "desktop_cancelled",
            &samples["desktop_cancelled"],
        )));
    for (name, case) in refusals {
        let answer = &case["params"];
        let reply = &case["reply"]["body"]["result"];
        let refusal = reply["code"].as_str().unwrap();
        let digest = answer["picksDigest"].as_str().unwrap();
        let selections = &answer["selections"];
        assert_eq!(reply["ok"], false, "{name}");
        assert_eq!(pending["state"], reply["elicitation"]["state"], "{name}");
        assert_eq!(
            pending["picks_digest"], reply["elicitation"]["picksDigest"],
            "{name}"
        );
        // None of these answers has trusted presence. The fake takes the
        // check's outcome, not the untrusted mark sent in the app payload.
        assert_eq!(
            fake.answer_picks(id, digest, selections, false),
            Err(refusal),
            "{name}"
        );
        assert_eq!(fake.record(id), pending, "{name}");

        // The requester never sees the app's refusal. If it instead received
        // a bad approval, the install boundary would reject it independently.
        let mut candidate = settled.clone();
        let picks = candidate.picks.as_deref_mut().unwrap();
        picks.picks_digest = Some(digest.into());
        picks.selections = Some(selections.clone());
        let expected = match refusal {
            "elicitation_card_changed" => "card_changed",
            "elicitation_pick_invalid" => "pick_invalid",
            "elicitation_presence_required" => {
                picks.presence = None;
                "presence_required"
            }
            _ => panic!("{name}: unexpected refusal {refusal}"),
        };
        let error = offered.verify(&candidate).unwrap_err();
        let RegistryError::Domain { code, detail, .. } = error else {
            panic!("{name}: unexpected error {error}");
        };
        assert_eq!(code, expected, "{name}");
        assert_eq!(detail.as_ref(), reply.get("message"), "{name}");
    }
    route.close().await;
}
