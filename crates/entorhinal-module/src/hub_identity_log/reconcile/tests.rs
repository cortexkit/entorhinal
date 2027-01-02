use super::*;
use crate::fleet_record::Header;
use entorhinal_core::{hub_reconcile::Incident, RegistryError};

const OWN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn local() -> LocalHistory {
    LocalHistory {
        incident: Incident {
            identity: IncidentIdentity {
                incident_id: "cc".repeat(16),
                fleet_id: "dd".repeat(16),
                hub_id: "ee".repeat(32),
                origin: OWN.into(),
            },
            cause: Cause::ListsParted,
            detected_at_ms: 8,
            local_applied_position: 3,
            hub_head_at_detection: Some(5),
            hold_acknowledged: false,
            recovery_id: None,
            witnesses_json: None,
            start_acknowledged: false,
        },
        entries: vec![],
        anchors: vec![],
        pending: json!({}),
        session_agents: vec![],
        roots: vec![
            json!({"project_id":"pj-other","canonical_root":"/local/project","registration_epoch":"binding-1","approved":1}),
        ],
        workspace_roots: vec![],
        member_names: Default::default(),
    }
}

fn classify(op: &str, writer: &str, body: Value, removal_reopened: bool) -> Classified {
    let header = Header {
        kind: op.into(),
        key: LOG_KEY.into(),
        writer: writer.into(),
        writer_ep: 0,
        entry_id: "lost".into(),
    };
    let mut classified = Classified::default();
    classified
        .push(
            &local(),
            &[],
            OWN,
            LostEntry {
                position: 2,
                header: &header,
                body,
                already_landed: false,
                removal_reopened,
                description: describe::States::default().observe(
                    op,
                    writer,
                    &json!({}),
                    &Default::default(),
                ),
            },
        )
        .unwrap();
    classified
}

#[test]
fn hub_reconcile_member_removal_reopened_blocks_and_names_the_rotation_action() {
    let classified = classify("member.removed", OWN, json!({"box_id":OTHER}), true);
    assert!(classified.items.is_empty());
    assert_eq!(
        classified.blockers,
        vec![json!({"kind":"member_removed_reopened","entry_id":"lost",
        "position":2,"writer":OWN,"removed_box_id":OTHER,"action":"remove_again_now","op":"member.removed"})]
    );
    let report = report(local(), &[], 0, vec![], None, classified);
    assert!(
        matches!(hub_reconcile::validate_choices(report["report_digest"].as_str().unwrap(), &report, &Default::default()),
        Err(RegistryError::Domain { code, .. }) if code == "reconcile_blocked")
    );
}

#[test]
fn hub_reconcile_destructive_choice_is_never_preselected_and_dropped_project_names_local_effects() {
    let classified = classify(
        "agent.dispose",
        OWN,
        json!({"agent_id":"local-fonso"}),
        false,
    );
    let item = &classified.items[0];
    assert_eq!(item["category"], "own_destructive");
    assert_eq!(item["default_action"], "require_choice");
    assert_eq!(item["choices"], json!(["apply_again", "leave_untouched"]));
    let report = report(local(), &[], 0, vec![], None, classified);
    assert!(
        matches!(hub_reconcile::validate_choices(report["report_digest"].as_str().unwrap(), &report, &Default::default()),
        Err(RegistryError::Domain { code, .. }) if code == "reconcile_choice_required")
    );

    let item = classify(
        "project.shared",
        OTHER,
        json!({"tables":{"project":{"upsert":[{"project_id":"pj-other"}],"delete":[]}}}),
        false,
    )
    .items
    .remove(0);
    assert_eq!(item["category"], "other_computer_change");
    assert_eq!(item["default_action"], "drop");
    assert_eq!(item["local_effects"]["files_untouched"], true);
    assert_eq!(
        item["local_effects"]["local_root_bindings"][0]["canonical_root"],
        "/local/project"
    );
    assert_eq!(
        item["local_effects"]["local_root_bindings"][0]["registration_epoch"],
        "binding-1"
    );
    assert_eq!(
        item["local_effects"]["local_root_bindings"][0]["approved"],
        1
    );
    let authority = classify(
        entorhinal_core::agent::SET_SUPERVISOR_OP,
        OTHER,
        json!({}),
        false,
    );
    assert_eq!(authority.blockers[0]["kind"], "authority_conflict");
    assert!(authority.items.is_empty());
}

#[test]
fn hub_reconcile_digest_binds_prefix_hub_branch_and_same_count_pending_changes() {
    let make = |prefix: &str, hub: &str, pending: &str| {
        let entry = |bytes: &str| RetainedEntry {
            bytes: bytes.as_bytes().to_vec(),
            signer: None,
            body: None,
        };
        let mut local = local();
        local.entries = vec![entry(prefix), entry("L")];
        local.pending = json!({"pending_entry":[{"entry_id":pending,"expected_head":3}]});
        report(
            local,
            &[entry(prefix), entry(hub)],
            1,
            vec![],
            None,
            Classified::default(),
        )
    };
    let base = make("p", "H", "write-1");
    for changed in [
        make("P", "H", "write-1"),
        make("p", "h", "write-1"),
        make("p", "H", "write-2"),
    ] {
        assert_ne!(base["report_digest"], changed["report_digest"]);
    }
}

#[test]
fn hub_reconcile_witnesses_are_exact_and_bind_the_digest_and_origin_blocker() {
    let house = "cc".repeat(16);
    let only_local = "dd".repeat(16);
    let classify = |removed: BTreeSet<_>| {
        let mut classified = Classified::default();
        classified.set_witnesses(
            BTreeSet::from([OWN.into(), OTHER.into(), only_local.clone()]),
            BTreeSet::from([house.clone(), OWN.into()]),
            &removed,
            OWN,
        );
        report(local(), &[], 0, vec![], None, classified)
    };
    let baseline = classify(BTreeSet::from([OTHER.into()]));
    assert_eq!(baseline["witnesses"], json!([OWN, house, only_local]));
    assert_eq!(baseline["blockers"], json!([]));
    let without_local = classify(BTreeSet::from([OTHER.into(), only_local.clone()]));
    assert_ne!(baseline["report_digest"], without_local["report_digest"]);
    let removed = classify(BTreeSet::from([OWN.into(), OTHER.into()]));
    assert_eq!(removed["witnesses"], json!([house, only_local]));
    assert_eq!(
        removed["blockers"],
        json!([{"kind":"origin_removed_on_surviving_branch","origin":OWN}])
    );
    assert!(
        matches!(hub_reconcile::validate_choices(removed["report_digest"].as_str().unwrap(), &removed, &Default::default()),
        Err(RegistryError::Domain { code, .. }) if code == "reconcile_blocked")
    );
}

#[test]
fn hub_reconcile_bookkeeping_goes_along_without_a_question() {
    for op in [
        entorhinal_core::catalog_use::ENTRY_OP,
        entorhinal_core::catalog_auto_updates::AUDIT_OP,
        entorhinal_core::catalog_auto_updates::TRIED_OP,
    ] {
        let own = classify(op, OWN, json!({}), false);
        assert!(own.items.is_empty() && own.blockers.is_empty(), "{op}");
        assert_eq!(own.automatic[0]["category"], "own_change", "{op}");
        assert_eq!(own.automatic[0]["default_action"], "carry", "{op}");
        assert!(own.automatic[0].get("choices").is_none(), "{op}");
        assert_eq!(own.replay.len(), 1, "{op}");

        let other = classify(op, OTHER, json!({}), false);
        assert!(other.items.is_empty(), "{op}");
        assert_eq!(other.automatic[0]["default_action"], "drop", "{op}");
        assert!(other.replay.is_empty(), "{op}");
    }
}
