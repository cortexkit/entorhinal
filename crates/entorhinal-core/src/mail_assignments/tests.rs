use super::*;

mod end_all;
mod history;
mod lift_limit;
use crate::mutations::tests::{result, Fixture};
use crate::remote_apply::{RemoteEntry, ENVELOPE_VERSION};
use crate::shared_entry::{canonical_bytes, ProjectEntry, SharedState};
use serde_json::json;

const BOX: &str = "01010101010101010101010101010101";
const OTHER_BOX: &str = "02020202020202020202020202020202";
const ALL: &str = r#"{"all_new":true}"#;
const FILTERED: &str = r#"{"from":["a@example.com"]}"#;

fn assert_refusal<T: std::fmt::Debug>(
    result: Result<T, RegistryError>,
    expected: &str,
) -> Option<Value> {
    match result.unwrap_err() {
        RegistryError::Domain { code, detail, .. } => {
            assert_eq!(code, expected);
            detail
        }
        error => panic!("expected {expected}, got {error}"),
    }
}

fn store(name: &str, shared: bool) -> Fixture {
    let mut f = Fixture::new(name);
    f.store.use_sequential_ids();
    f.store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    if shared {
        f.store
            .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
                tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
                Ok(())
            })
            .unwrap();
    }
    f
}

fn agent(f: &Fixture, name: &str) -> String {
    let response = f
        .store
        .with_principal("reserved:prefrontal-core")
        .agent_mutation(
            "agent.create",
            json!({"role":"assistant","name":name,"tag":"mail","request_key":name.replace(' ', "-")}),
            10,
        )
        .unwrap();
    result(&response)["agent"]["agent_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn id(n: usize) -> String {
    format!("{n:032x}")
}

fn assignment(n: usize, agent_id: &str, active: bool) -> AssignmentInput {
    AssignmentInput {
        assignment_id: id(n),
        agent_id: agent_id.into(),
        source: MailSource::Gmail,
        module_id: "plexus".into(),
        computer_id: BOX.into(),
        address_id: format!("address-{n}"),
        address: format!("a{n}@example.com"),
        rule_json: ALL.into(),
        state: if active {
            AssignmentState::Active
        } else {
            AssignmentState::Pending
        },
        effective_ms: active.then_some(20),
        updated_at_ms: 20,
    }
}

fn change(f: &Fixture, mutation: MailMutation) -> Result<Vec<u8>, RegistryError> {
    f.store.apply_mail_mutation(mutation, "test")
}

fn assign(f: &Fixture, a: AssignmentInput) {
    change(f, MailMutation::Assign(a)).unwrap();
}

fn edit_assignment(f: &Fixture, id: &str, revision: i64, rule_json: &str, now_ms: i64) {
    change(
        f,
        MailMutation::Edit {
            assignment_id: id.into(),
            expected_revision: revision,
            rule_json: rule_json.into(),
            now_ms,
        },
    )
    .unwrap();
}

fn ack(agent_id: &str, reason: Option<MailAckReason>, now: i64) -> MailMutation {
    MailMutation::ComputerAck {
        agent_id: agent_id.into(),
        computer_id: BOX.into(),
        restriction_revision: 1,
        status: if reason.is_some() {
            MailAckStatus::Waiting
        } else {
            MailAckStatus::Confirmed
        },
        reason,
        module_id: reason.map(|_| "plexus".to_owned()),
        provider_set_json: r#"["plexus","cerebellum","plexus"]"#.into(),
        updated_at_ms: now,
    }
}

fn snapshot(f: &Fixture, agent_id: &str) -> MailAssignmentsForAgent {
    f.store.mail_assignments_for_agent(agent_id).unwrap()
}

fn shared(f: &Fixture) -> SharedState {
    f.store.read(SharedState::capture).unwrap()
}

fn envelope(position: i64, kind: &str, entry: Vec<u8>) -> RemoteEntry {
    RemoteEntry {
        position,
        entry_id: format!("mail-{position}"),
        author: BOX.into(),
        signer: "signer".into(),
        key_id: "key".into(),
        envelope_version: ENVELOPE_VERSION,
        kind: kind.into(),
        entry,
    }
}

#[test]
fn mail_rule_comparison_and_presence_follow_provider_matching() {
    use RuleChange::{Narrower, None as Same, Wider};
    for (before, after, expect) in [
        (ALL, ALL, Same),
        (
            r#"{"from":["A@EXAMPLE.COM","b@example.com"],"subject_contains":"ΣÉ"}"#,
            r#"{"from":["B@EXAMPLE.COM","a@example.com"],"subject_contains":"ςe\u0301"}"#,
            Same,
        ),
        (
            r#"{"from":["a@example.com","b@example.com"]}"#,
            FILTERED,
            Narrower,
        ),
        (
            r#"{"subject_contains":"Σ"}"#,
            r#"{"subject_contains":"τιμή ς τέλος"}"#,
            Narrower,
        ),
        (
            r#"{"subject_contains":"É"}"#,
            r#"{"subject_contains":"CAFE\u0301 today"}"#,
            Narrower,
        ),
        (
            r#"{"subject_contains":"x"}"#,
            r#"{"subject_contains":"x\u0301"}"#,
            Wider,
        ),
        (
            r#"{"from":["a@example.com","b@example.com"],"subject_contains":"notice"}"#,
            FILTERED,
            Wider,
        ),
        (FILTERED, r#"{"subject_contains":"notice"}"#, Wider),
        (FILTERED, ALL, Wider),
        (ALL, FILTERED, Narrower),
    ] {
        assert_eq!(
            compare_rules(&parse_rule(before).unwrap(), &parse_rule(after).unwrap()),
            expect,
            "{before} -> {after}"
        );
    }
    for rule in [Same, Narrower, Wider] {
        for limits_now in [false, true] {
            assert!(needs_presence(ChangeKind::Assign, rule, limits_now));
            assert!(needs_presence(ChangeKind::Move, rule, limits_now));
            assert!(!needs_presence(ChangeKind::Unassign, rule, limits_now));
            assert_eq!(
                needs_presence(ChangeKind::Edit, rule, limits_now),
                rule == Wider || limits_now
            );
        }
    }
}

#[test]
fn mail_rule_refusals_do_not_erase_duplicate_keys() {
    assert_eq!(
        assert_refusal(
            parse_rule(r#"{"from":["not an address"]}"#),
            "not_an_address"
        ),
        Some(json!({"field":"from"}))
    );
    assert_eq!(
        assert_refusal(
            parse_rule(r#"{"all_new":false,"all_new":true}"#),
            "invalid_params"
        ),
        Some(json!({"code":"invalid_rule_shape"}))
    );
    let long = json!({"subject_contains":"σ".repeat(257)}).to_string();
    assert_eq!(
        assert_refusal(parse_rule(&long), "subject_too_long"),
        Some(json!({"field":"subject_contains"}))
    );
    let senders: Vec<_> = (0..33).map(|i| format!("a{i}@example.com")).collect();
    assert_eq!(
        assert_refusal(parse_rule(&json!({"from":senders}).to_string()), "too_many"),
        Some(json!({"field":"from"}))
    );
    assert_eq!(
        assert_refusal(
            parse_address("Name <a@example.com>", "address"),
            "not_an_address"
        ),
        Some(json!({"field":"address"}))
    );
}

#[test]
fn mail_shared_commands_round_trip_and_keep_restrictions() {
    let f = store("mail-writer", true);
    let a = agent(&f, "One");
    let b = agent(&f, "Two");
    assert_refusal(change(&f, ack(&a, None, 19)), "changed_since_review");
    let first = assignment(1, &a, false);
    assign(&f, first.clone());
    edit_assignment(&f, &id(1), 1, FILTERED, 21);
    let pending = &snapshot(&f, &a).assignments[0];
    assert_eq!(
        (pending.revision.as_str(), pending.effective_ms),
        ("2", None)
    );
    assert!(pending.history.is_empty());
    assert_refusal(
        change(
            &f,
            MailMutation::Activate {
                assignment_id: id(1),
                expected_revision: 1,
                effective_ms: 22,
            },
        ),
        "changed_since_review",
    );

    change(&f, ack(&a, None, 22)).unwrap();
    let activation = MailMutation::Activate {
        assignment_id: id(1),
        expected_revision: 2,
        effective_ms: 23,
    };
    change(&f, activation.clone()).unwrap();
    assert_refusal(change(&f, activation), "changed_since_review");
    edit_assignment(&f, &id(1), 2, ALL, 24);
    let active = &snapshot(&f, &a).assignments[0];
    assert_eq!(
        (active.revision.as_str(), active.effective_ms),
        ("3", Some(24))
    );
    assert_eq!(
        serde_json::to_value(&active.history).unwrap(),
        json!([
            {"revision":"2","effective_ms":23,"until_ms":24,"rule":{"from":["a@example.com"]}}
        ])
    );
    change(&f, ack(&a, Some(MailAckReason::TooOld), 25)).unwrap();
    let a_ack = &snapshot(&f, &a).computer_acks[0];
    assert_eq!(a_ack.status, MailAckStatus::Waiting);
    assert_eq!(a_ack.reason, Some(MailAckReason::TooOld));
    assert_eq!(a_ack.provider_set, ["cerebellum", "plexus"]);

    let mut next = first.clone();
    next.assignment_id = id(2);
    next.agent_id = b.clone();
    let takeover = |expected_previous_revision| MailMutation::Move {
        assignment: next.clone(),
        expected_previous_agent_id: a.clone(),
        expected_previous_assignment_id: id(1),
        expected_previous_revision,
    };
    let before = shared(&f);
    assert_refusal(change(&f, takeover(2)), "changed_since_review");
    assert_eq!(shared(&f), before);
    change(&f, takeover(3)).unwrap();
    assert!(snapshot(&f, &a).assignments.is_empty());
    assert!(
        snapshot(&f, &a)
            .restriction
            .unwrap()
            .broad_access_restricted
    );
    assert_eq!(snapshot(&f, &b).assignments[0].revision, "1");
    assert_eq!(
        shared(&f).rows("mail_assignment_tombstone")[0]["assignment_id"],
        id(1)
    );
    assert!(shared(&f).rows("mail_assignment_history").is_empty());
    assert_refusal(
        change(&f, MailMutation::Assign(first)),
        "changed_since_review",
    );

    change(
        &f,
        MailMutation::Activate {
            assignment_id: id(2),
            expected_revision: 1,
            effective_ms: 27,
        },
    )
    .unwrap();
    edit_assignment(&f, &id(2), 1, FILTERED, 28);
    change(
        &f,
        MailMutation::Unassign {
            assignment_id: id(2),
            expected_revision: 2,
            now_ms: 29,
        },
    )
    .unwrap();
    assert!(snapshot(&f, &b).restriction.is_some());
    assert!(snapshot(&f, &b).assignments.is_empty());
    assert!(shared(&f).rows("mail_assignment_history").is_empty());
    assert_eq!(shared(&f).rows("mail_assignment_tombstone").len(), 2);

    let receiver = store("mail-receiver", true);
    let bytes: Vec<Vec<u8>> = f
        .store
        .read(|conn| {
            conn.prepare("SELECT entry FROM registry_journal WHERE stream='shared' ORDER BY seq")?
                .query_map([], |r| r.get(0))?
                .collect()
        })
        .unwrap();
    assert_eq!(bytes.len(), 12);
    for (i, body) in bytes.into_iter().enumerate() {
        if serde_json::from_slice::<Value>(&body).unwrap()["op"] == "mail.computer_ack" {
            let mut other = envelope(i as i64 + 1, "change", body.clone());
            other.author = OTHER_BOX.into();
            assert_refusal(
                receiver.store.apply_remote_entry(&other, None),
                "apply_failed",
            );
        }
        receiver
            .store
            .apply_remote_entry(&envelope(i as i64 + 1, "change", body), None)
            .unwrap();
    }
    let image = shared(&f);
    for table in TABLES {
        assert_eq!(shared(&receiver).rows(table), image.rows(table), "{table}");
    }
    for fixture in [&f, &receiver] {
        assert!(fixture.store.verify().unwrap().ok);
        assert!(fixture.store.rebuild().unwrap().replay.ok);
        assert!(fixture
            .store
            .journal_tail(0, 100)
            .unwrap()
            .entries
            .iter()
            .all(|e| !OPS.contains(&e.op.as_str())));
        assert!(fixture
            .store
            .agent_changes(0, None)
            .unwrap()
            .entries
            .iter()
            .all(|e| !OPS.contains(&e.op.as_str())));
    }
}

#[test]
fn mail_assignment_ceiling_and_exclusivity_are_atomic() {
    let f = store("mail-limit", false);
    let a = agent(&f, "Owner");
    let b = agent(&f, "Target");
    let first = assignment(1, &a, true);
    assign(&f, first.clone());
    let mut same_address = first.clone();
    same_address.assignment_id = id(2);
    same_address.agent_id = b.clone();
    assert_eq!(
        assert_refusal(
            change(&f, MailMutation::Assign(same_address.clone())),
            "address_taken"
        ),
        Some(json!({"agent_id":a,"assignment_id":id(1),"revision":"1"}))
    );
    assert!(snapshot(&f, &b).restriction.is_none());

    for n in 3..35 {
        assign(&f, assignment(n, &b, false));
    }
    assert_refusal(
        change(&f, MailMutation::Assign(assignment(35, &b, true))),
        "too_many",
    );
    let before = shared(&f);
    assert_refusal(
        change(
            &f,
            MailMutation::Move {
                assignment: same_address,
                expected_previous_agent_id: a.clone(),
                expected_previous_assignment_id: id(1),
                expected_previous_revision: 1,
            },
        ),
        "too_many",
    );
    assert_eq!(shared(&f), before);
    assert_eq!(snapshot(&f, &b).assignments.len(), 32);
}

#[test]
fn mail_restriction_refuses_cross_fleet_join_even_after_stale_review() {
    use crate::hub_join::JoinPlan;

    let f = store("mail-join-local", false);
    let fleet = store("mail-join-target", false);
    let a = agent(&f, "Travelling Fonso");
    let held = json!({"v":1,"gen":1,"holder":BOX,"holder_ep":1,"writer":BOX,"forced":false});
    f.store
        .record_hub_kv(
            &format!("residence.{a}"),
            1,
            Some((b"verified", Some(&held))),
            100,
        )
        .unwrap();
    let plan = || {
        JoinPlan::build(
            "target",
            f.store.capture_hub_join(true).unwrap(),
            fleet.store.capture_hub_join(false).unwrap(),
            BOX,
            "Workshop",
            200,
        )
    };
    let before = json!(plan().unwrap());
    assert_eq!(before["report"]["agents"][0]["agent_id"], a);
    assign(&f, assignment(1, &a, false));
    // Removing the address does not remove the restriction that blocks the move.
    change(
        &f,
        MailMutation::Unassign {
            assignment_id: id(1),
            expected_revision: 1,
            now_ms: 30,
        },
    )
    .unwrap();
    let failure = plan().err().expect("restricted Fonso cannot join");
    assert_eq!(
        assert_refusal::<()>(Err(failure), "join_mail_restricted_agents_present"),
        Some(json!({"agent_ids":[a]}))
    );
    assert_eq!(
        assert_refusal(
            f.store.begin_hub_join("target", "new", "old", &before),
            "join_mail_restricted_agents_present"
        ),
        Some(json!({"agent_ids":[a]}))
    );
    assert!(f.store.pending_hub_join().unwrap().is_none());
}

#[test]
fn mail_retire_and_merge_end_assignments_on_replay_and_remote() {
    let f = store("mail-retire", true);
    let retired = agent(&f, "Retired");
    let merged = agent(&f, "Merged");
    let target = agent(&f, "Survivor");
    for (n, agent_id) in [(1, &retired), (2, &merged)] {
        assign(&f, assignment(n, agent_id, true));
        edit_assignment(&f, &id(n), 1, FILTERED, 22);
        assign(&f, assignment(n + 2, agent_id, false));
    }
    f.store
        .agent_mutation(
            "agent.dispose",
            json!({"agent_id":retired,"request_key":"retire"}),
            30,
        )
        .unwrap();
    f.store
        .with_principal("reserved:prefrontal-core")
        .agent_mutation(
            "agent.merge",
            json!({"agent_id":merged,"into_agent_id":target,"request_key":"merge"}),
            32,
        )
        .unwrap();
    assert_refusal(
        change(&f, MailMutation::Assign(assignment(9, &retired, false))),
        "gone",
    );
    let bytes: Vec<Vec<u8>> = f
        .store
        .read(|conn| {
            conn.prepare("SELECT entry FROM registry_journal WHERE stream='shared' ORDER BY seq")?
                .query_map([], |r| r.get(0))?
                .collect()
        })
        .unwrap();
    let receiver = store("mail-retire-receiver", true);
    for (i, body) in bytes.into_iter().enumerate() {
        receiver
            .store
            .apply_remote_entry(&envelope(i as i64 + 1, "change", body), None)
            .unwrap();
    }
    for fixture in [&f, &receiver] {
        assert!(fixture.store.verify().unwrap().ok);
        assert!(fixture.store.rebuild().unwrap().replay.ok);
        let captured = shared(fixture);
        assert!(captured.rows("mail_assignment_history").is_empty());
        assert!(captured.rows("mail_assignment").is_empty());
        let removed = captured.rows("mail_assignment_tombstone");
        assert_eq!(
            removed
                .iter()
                .map(|r| r["removed_at_ms"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            [30, 32, 30, 32]
        );
        for id in [&retired, &merged] {
            assert!(
                snapshot(fixture, id)
                    .restriction
                    .unwrap()
                    .broad_access_restricted
            );
        }
        assert!(snapshot(fixture, &target).restriction.is_none());
    }
}

#[test]
fn mail_pages_and_provider_access_filter_before_paginating() {
    let f = store("mail-pages", false);
    let a = agent(&f, "Local");
    let b = agent(&f, "Not held");
    let c = agent(&f, "Restriction only");
    let d = agent(&f, "Pending only");
    let e = agent(&f, "Unrestricted");
    assign(&f, assignment(1, &a, true));
    assign(&f, assignment(2, &a, false));
    let mut remote = assignment(3, &a, true);
    remote.computer_id = OTHER_BOX.into();
    assign(&f, remote);
    assign(&f, assignment(4, &b, true));
    let mut apple = assignment(5, &a, true);
    apple.source = MailSource::AppleMail;
    apple.module_id = "cerebellum".into();
    assign(&f, apple);
    assign(&f, assignment(6, &c, false));
    change(
        &f,
        MailMutation::Unassign {
            assignment_id: id(6),
            expected_revision: 1,
            now_ms: 30,
        },
    )
    .unwrap();
    assign(&f, assignment(7, &d, false));

    let first = f
        .store
        .mail_active_page(BOX, &[a.clone(), d.clone()], None, 1)
        .unwrap();
    assert_eq!(first.assignments[0].assignment_id, id(1));
    let second = f
        .store
        .mail_active_page(BOX, &[a.clone(), d.clone()], first.next.as_ref(), 1)
        .unwrap();
    assert_eq!(second.assignments[0].assignment_id, id(5));
    assert!(second.next.is_none());

    let first = f.store.mail_restrictions_page(None, 2).unwrap();
    assert_eq!(
        first
            .restrictions
            .iter()
            .map(|r| &r.agent_id)
            .collect::<Vec<_>>(),
        [&a, &b]
    );
    let second = f
        .store
        .mail_restrictions_page(first.next.as_deref(), 2)
        .unwrap();
    assert_eq!(
        second
            .restrictions
            .iter()
            .map(|r| &r.agent_id)
            .collect::<Vec<_>>(),
        [&c, &d]
    );
    assert!(second.next.is_none());

    let access = f.store.mail_access_for_provider(&a, BOX, "plexus").unwrap();
    assert_eq!(access.restriction_revision, "1");
    assert!(access.broad_access_restricted);
    assert_eq!(
        access
            .assignments
            .iter()
            .map(|a| a.assignment_id.clone())
            .collect::<Vec<_>>(),
        [id(1), id(2)]
    );
    assert!(access.assignments[1].effective_ms.is_none());
    assert_eq!(
        serde_json::to_value(f.store.mail_access_for_provider(&e, BOX, "plexus").unwrap()).unwrap(),
        json!({"restriction_revision":"0","broad_access_restricted":false,"assignments":[]})
    );
}

#[test]
fn mail_prior_intervals_are_bounded_and_stay_constructible_after_clock_changes() {
    let f = store("mail-edit-history", false);
    let a = agent(&f, "Editor");
    let id = id(1);
    assign(&f, assignment(1, &a, true));
    edit_assignment(&f, &id, 1, FILTERED, 20);
    edit_assignment(&f, &id, 2, ALL, 19);
    let row = &snapshot(&f, &a).assignments[0];
    assert_eq!((row.revision.as_str(), row.effective_ms), ("3", Some(20)));
    assert!(row.history.is_empty());
    assert_eq!(row.rule_history().unwrap().unwrap().entries().len(), 1);
    for r in 3..1004 {
        edit_assignment(&f, &id, r, FILTERED, 18 + r);
    }
    let row = &f
        .store
        .mail_access_for_provider(&a, BOX, "plexus")
        .unwrap()
        .assignments[0];
    assert_eq!(row.history.len(), 999);
    assert_eq!(row.history[0].revision, "5");
    assert_eq!(
        row.history.last().unwrap().until_ms,
        row.effective_ms.unwrap()
    );
    assert_eq!(row.rule_history().unwrap().unwrap().entries().len(), 1_000);
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn mail_snapshot_after_images_keep_mail_but_not_local_reviews() {
    let f = store("mail-snapshot-source", false);
    let a = agent(&f, "Snapshot");
    assign(&f, assignment(1, &a, true));
    edit_assignment(&f, &id(1), 1, FILTERED, 22);
    assign(&f, assignment(2, &a, false));
    change(
        &f,
        MailMutation::Unassign {
            assignment_id: id(2),
            expected_revision: 1,
            now_ms: 28,
        },
    )
    .unwrap();
    change(&f, ack(&a, None, 29)).unwrap();
    f.store.save_mail_review(&review(&a)).unwrap();
    let mut agents = f.store.agent_changes(0, None).unwrap().entries;
    agents[0].op = "agent.import".into();
    let after = shared(&f);
    let body = after.snapshot(agents);
    let dest = store("mail-snapshot-dest", true);
    dest.store
        .apply_remote_entry(&envelope(1, "snapshot", canonical_bytes(&body)), None)
        .unwrap();
    assert_eq!(snapshot(&dest, &a), snapshot(&f, &a));
    assert_eq!(
        shared(&dest).rows("mail_assignment_tombstone"),
        after.rows("mail_assignment_tombstone")
    );
    assert_refusal(
        dest.store
            .load_mail_review("review", "operator", "digest", 100),
        "review_ended",
    );
    assert!(dest.store.verify().unwrap().ok);
    assert!(dest.store.rebuild().unwrap().replay.ok);

    let mut malformed = body.clone();
    malformed.tables.get_mut("mail_assignment").unwrap().upsert[0].insert(
        "rule_json".into(),
        json!(r#"{"all_new":false,"all_new":true}"#),
    );
    assert_refusal(
        dest.store
            .apply_remote_entry(&envelope(2, "snapshot", canonical_bytes(&malformed)), None),
        "apply_failed",
    );
    let supersede = |body: &ProjectEntry| {
        let mut value = serde_json::to_value(body).unwrap();
        value["snapshot_id"] = json!("snap-2");
        value["part"] = json!(1);
        value["parts"] = json!(1);
        value["supersedes_through"] = json!(1);
        envelope(2, "snapshot", serde_json::to_vec(&value).unwrap())
    };
    let mut drops_restriction = body.clone();
    for table in [
        "mail_restriction",
        "mail_assignment",
        "mail_assignment_history",
        "mail_computer_ack",
    ] {
        drops_restriction.tables.remove(table);
    }
    let err = dest
        .store
        .apply_remote_snapshot(&[supersede(&drops_restriction)], None)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Snapshot forgets mail restrictions or assignment IDs"),
        "unexpected error: {err}"
    );
    let mut drops_tombstone = body;
    drops_tombstone.tables.remove("mail_assignment_tombstone");
    let err = dest
        .store
        .apply_remote_snapshot(&[supersede(&drops_tombstone)], None)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Snapshot forgets mail restrictions or assignment IDs"),
        "unexpected error: {err}"
    );
    assert_eq!(snapshot(&dest, &a), snapshot(&f, &a));
}

fn review(agent_id: &str) -> MailReview {
    MailReview {
        review_id: "review".into(),
        digest: "digest".into(),
        agent_id: agent_id.into(),
        caller_app: "operator".into(),
        change_kind: ChangeKind::Assign,
        change_json: "{}".into(),
        snapshot_json: "{}".into(),
        needs_presence: true,
        rule_change: RuleChange::None,
        created_at_ms: 100,
        expires_at_ms: 100 + MAIL_REVIEW_TTL_MS,
        consumed_request_id: None,
    }
}

#[test]
fn mail_local_review_receipts_and_provider_ack_are_not_journaled() {
    let f = store("mail-local", false);
    let a = agent(&f, "Operator");
    assign(&f, assignment(1, &a, false));
    let saved = review(&a);
    let head = f.store.journal_tail(0, 100).unwrap().generation;
    f.store.save_mail_review(&saved).unwrap();
    assert_eq!(
        f.store
            .load_mail_review("review", "operator", "digest", 100)
            .unwrap(),
        saved
    );
    for (caller, digest, at) in [
        ("other", "digest", 100),
        ("operator", "different", 100),
        ("operator", "digest", saved.expires_at_ms),
    ] {
        assert_refusal(
            f.store.load_mail_review("review", caller, digest, at),
            "review_ended",
        );
    }
    f.store
        .mark_mail_review_consumed("review", "operator", "digest", "request", 101)
        .unwrap();
    assert_refusal(
        f.store
            .mark_mail_review_consumed("review", "operator", "digest", "other", 102),
        "review_ended",
    );
    assert_refusal(
        f.store
            .load_mail_review("review", "operator", "digest", 102),
        "review_ended",
    );
    assert_eq!(
        f.store
            .prune_expired_mail_reviews(saved.expires_at_ms - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        f.store
            .prune_expired_mail_reviews(saved.expires_at_ms)
            .unwrap(),
        1
    );

    let receipt = MailCommitReceipt {
        request_id: "request".into(),
        caller_app: "operator".into(),
        review_id: "review".into(),
        digest: "digest".into(),
        status: MailReceiptStatus::Done,
        result_json: r#"{"done":true}"#.into(),
        recorded_at_ms: 104,
    };
    assert_eq!(f.store.save_mail_commit_receipt(&receipt).unwrap(), receipt);
    assert_eq!(
        f.store
            .save_mail_commit_receipt(&MailCommitReceipt {
                status: MailReceiptStatus::NotDone,
                recorded_at_ms: 105,
                ..receipt.clone()
            })
            .unwrap(),
        receipt
    );
    assert_eq!(
        f.store
            .load_mail_commit_receipt("request", "operator", Some(("review", "digest")))
            .unwrap(),
        Some(receipt.clone())
    );
    assert_refusal(
        f.store
            .load_mail_commit_receipt("request", "operator", Some(("wrong review", "digest"))),
        "request_key_reused",
    );
    assert_refusal(
        f.store.save_mail_commit_receipt(&MailCommitReceipt {
            digest: "other".into(),
            ..receipt.clone()
        }),
        "request_key_reused",
    );
    assert_refusal(
        f.store.save_mail_commit_receipt(&MailCommitReceipt {
            caller_app: "other".into(),
            ..receipt
        }),
        "request_key_reused",
    );
    assert_eq!(
        f.store
            .load_mail_commit_receipt("request", "other", None)
            .unwrap(),
        None
    );

    let ack = MailLocalProviderAck {
        agent_id: a.clone(),
        module_id: "plexus".into(),
        restriction_revision: 1,
        daemon_incarnation: Some("daemon-1".into()),
        spawn_generation: Some(2),
        acked_at_ms: 108,
    };
    assert!(f.store.record_mail_local_provider_ack(&ack, None).unwrap());
    // Duplicate ack for the same spawn and late ack from an older spawn are no-ops.
    assert!(!f.store.record_mail_local_provider_ack(&ack, None).unwrap());
    assert!(!f
        .store
        .record_mail_local_provider_ack(
            &MailLocalProviderAck {
                spawn_generation: Some(1),
                acked_at_ms: 109,
                ..ack.clone()
            },
            None,
        )
        .unwrap());
    assert_eq!(f.store.list_mail_local_provider_acks(&a).unwrap(), [ack]);
    assert_eq!(f.store.journal_tail(0, 100).unwrap().generation, head);
    assert!(f.store.rebuild().unwrap().replay.ok);
    assert!(f
        .store
        .load_mail_commit_receipt("request", "operator", None)
        .unwrap()
        .is_some());
}
