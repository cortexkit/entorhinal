use super::*;

fn lift(agent_id: &str, expected_restriction_revision: i64) -> MailMutation {
    MailMutation::LiftLimit {
        agent_id: agent_id.into(),
        expected_restriction_revision,
        now_ms: 30,
    }
}

fn remove(n: usize) -> MailMutation {
    MailMutation::Unassign {
        assignment_id: id(n),
        expected_revision: 1,
        now_ms: 25,
    }
}

#[test]
fn mail_lift_limit_writer_rechecks_pending_and_intervening_assign_unassign() {
    let f = store("mail-lift-writer", false);
    let a = agent(&f, "Owner");
    assert_refusal(change(&f, lift(&a, 0)), "not_restricted");
    assign(&f, assignment(1, &a, false));
    change(&f, remove(1)).unwrap();
    let expected = f.store.mail_change_generation().unwrap();
    let mut pending = assignment(2, &a, false);
    pending.computer_id = OTHER_BOX.into();
    pending.address = "z@example.com".into();
    assign(&f, pending);
    assign(&f, assignment(3, &a, true));
    let mut duplicate = assignment(4, &a, false);
    duplicate.address = "z@example.com".into();
    assign(&f, duplicate);
    let reviewed = || {
        f.store
            .with_principal("entorhinal")
            .apply_reviewed_mail_mutation(lift(&a, 1), "test", None, Some(expected), &[])
    };
    let detail = assert_refusal(reviewed(), "assignments_present").unwrap();
    assert_eq!(
        detail["addresses"],
        json!(["a3@example.com", "z@example.com"])
    );
    for n in 2..=4 {
        change(&f, remove(n)).unwrap();
    }
    let head = f.store.mail_change_generation().unwrap();
    assert_refusal(reviewed(), "changed_since_review");
    assert_eq!(f.store.mail_change_generation().unwrap(), head);
    let row = snapshot(&f, &a).restriction.unwrap();
    assert!(row.broad_access_restricted);
    assert_eq!(row.restriction_revision, "1");
    assert_refusal(change(&f, lift(&a, 0)), "changed_since_review");
}

#[test]
fn mail_lift_limit_retains_the_row_and_restricts_again_on_assign_or_move() {
    for moving in [false, true] {
        let f = store("mail-lift-restrict-again", false);
        let a = agent(&f, "Owner");
        let b = agent(&f, "Previous owner");
        assign(&f, assignment(1, &a, false));
        change(&f, remove(1)).unwrap();
        change(&f, lift(&a, 1)).unwrap();
        let lifted = snapshot(&f, &a).restriction.unwrap();
        assert_eq!(lifted.restriction_revision, "2");
        assert!(!lifted.broad_access_restricted);
        assert_refusal(change(&f, lift(&a, 2)), "not_restricted");

        if moving {
            assign(&f, assignment(2, &b, false));
        }
        let reassign = |active| {
            let mut next = assignment(3, &a, active);
            if moving {
                let old = assignment(2, &b, false);
                next.address_id = old.address_id;
                next.address = old.address;
                MailMutation::Move {
                    assignment: next,
                    expected_previous_agent_id: b.clone(),
                    expected_previous_assignment_id: old.assignment_id,
                    expected_previous_revision: 1,
                }
            } else {
                MailMutation::Assign(next)
            }
        };
        assert_refusal(change(&f, reassign(true)), "changed_since_review");
        assert_eq!(snapshot(&f, &a).restriction.unwrap(), lifted);
        change(&f, reassign(false)).unwrap();
        let current = snapshot(&f, &a);
        let row = current.restriction.as_ref().unwrap();
        assert_eq!(row.restriction_revision, "3");
        assert!(row.broad_access_restricted);
        assert_eq!(current.assignments[0].state, AssignmentState::Pending);
        change(&f, remove(3)).unwrap();
        assert_refusal(change(&f, lift(&a, 1)), "changed_since_review");
        assert_eq!(snapshot(&f, &a).restriction.as_ref(), Some(row));
        assert!(f.store.verify().unwrap().ok);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(snapshot(&f, &a).restriction.as_ref(), Some(row));
    }
}

#[test]
fn mail_lift_limit_snapshots_keep_the_highest_restriction_and_exclude_assignments() {
    let f = store("mail-lift-snapshot", false);
    let a = agent(&f, "Owner");
    assign(&f, assignment(1, &a, false));
    let limited = shared(&f);
    let mut agents = f.store.agent_changes(0, None).unwrap().entries;
    agents[0].op = "agent.import".into();
    let mut bad = limited.snapshot(agents.clone());
    let row = &mut bad.tables.get_mut("mail_restriction").unwrap().upsert[0];
    row.insert("broad_access_restricted".into(), json!(0));
    assert!(validate_snapshot_row("mail_restriction", row).is_ok());
    assert!(validate_supersede(&limited, &bad).is_err());
    let bad_dest = store("mail-lift-snapshot-bad", true);
    assert_refusal(
        bad_dest
            .store
            .apply_remote_entry(&envelope(1, "snapshot", canonical_bytes(&bad)), None),
        "apply_failed",
    );

    change(&f, remove(1)).unwrap();
    change(&f, lift(&a, 1)).unwrap();
    let lifted = shared(&f);
    let good = lifted.snapshot(agents);
    assert!(validate_supersede(&limited, &good).is_ok());
    let dest = store("mail-lift-snapshot-dest", true);
    dest.store
        .apply_remote_entry(&envelope(1, "snapshot", canonical_bytes(&good)), None)
        .unwrap();
    assert_eq!(snapshot(&dest, &a), snapshot(&f, &a));
    let mut forgotten = good.clone();
    forgotten.tables.remove("mail_restriction");
    assert!(validate_supersede(&lifted, &forgotten).is_err());
    let mut rollback = good;
    let row = &mut rollback.tables.get_mut("mail_restriction").unwrap().upsert[0];
    row.insert("restriction_revision".into(), json!(1));
    row.insert("broad_access_restricted".into(), json!(1));
    assert!(validate_supersede(&lifted, &rollback).is_err());
}

#[test]
fn mail_lift_limit_shared_revision_is_canonical_decimal_text() {
    let body = json!({"op":"mail.lift_limit","agent_id":"agent","expected_restriction_revision":"1","now_ms":30});
    assert_eq!(
        json!(serde_json::from_value::<MailMutation>(body.clone()).unwrap()),
        body
    );
    for bad in [
        json!(1),
        json!("+1"),
        json!("01"),
        json!("-1"),
        json!("9223372036854775808"),
    ] {
        let mut malformed = body.clone();
        malformed["expected_restriction_revision"] = bad;
        assert!(serde_json::from_value::<MailMutation>(malformed).is_err());
    }
}

#[test]
fn mail_lift_limit_hub_write_records_the_local_result_when_it_lands() {
    use crate::hub_store::{HubAttemptSend, HubAttemptWrite};
    use crate::HubContinuation;

    let f = store("mail-lift-hub-receipt", true);
    let a = agent(&f, "Owner");
    assign(&f, assignment(1, &a, false));
    change(&f, remove(1)).unwrap();
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE identity_log_state SET hub_log_base=0", [])?;
            tx.execute("INSERT INTO self_identity VALUES(1,?1,1)", [BOX])?;
            Ok(())
        })
        .unwrap();
    let mut review = review(&a);
    review.change_kind = ChangeKind::LiftLimit;
    f.store.save_mail_review(&review).unwrap();
    let receipt = MailCommitReceipt {
        request_id: "lift".into(), caller_app: review.caller_app.clone(), review_id: review.review_id.clone(),
        digest: review.digest.clone(), status: MailReceiptStatus::Done,
        result_json: json!({"agent_id":a,"change_kind":"lift_limit","limit":{"restricted":false,"restriction_revision":"2","active":[],"waiting":[]}}).to_string(),
        recorded_at_ms: 101,
    };
    let mut entry = envelope(1, "change", canonical_bytes(&json!(lift(&a, 1))));
    entry.entry_id = id(10);
    let reply: Value = serde_json::from_str(&receipt.result_json).unwrap();
    let mut local = HubContinuation::prepare(
        &f.store,
        &entry.entry_id,
        101,
        json!({"result":reply}),
        None,
        None,
        None,
    )
    .unwrap();
    local.mail_receipt = Some(receipt.clone());
    assert!(f
        .store
        .persist_hub_attempt_with_local(
            &HubAttemptWrite {
                request_key: receipt.request_id.clone(),
                params_digest: "proof".into(),
                key: "ck.fleet.idlog".into(),
                expected: 0,
                value: entry.entry.clone(),
                step: "fixture".into(),
            },
            &HubAttemptSend {
                op_id: entry.entry_id.clone(),
                sent_at_ms: 101,
                process: "fixture".into()
            },
            None,
            Some(&local)
        )
        .unwrap());

    f.store
        .apply_hub_remote_entry(&entry, 0, b"fixture")
        .unwrap();
    assert!(
        !snapshot(&f, &a)
            .restriction
            .unwrap()
            .broad_access_restricted
    );
    assert_eq!(
        f.store
            .load_mail_commit_receipt("lift", "operator", None)
            .unwrap(),
        Some(receipt)
    );
    assert_refusal(
        f.store
            .load_mail_review("review", "operator", "digest", 102),
        "review_ended",
    );
}
