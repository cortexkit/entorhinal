use super::*;
use crate::{
    hub_store::{HubAttemptSend, HubAttemptWrite},
    HubContinuation,
};

fn enabled(f: &Fixture, box_id: &str) {
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE identity_log_state SET hub_log_base=0", [])?;
            tx.execute("INSERT INTO self_identity VALUES(1,?1,1)", [box_id])?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn mail_history_outbox_lands_with_its_receipt_only_on_the_requesting_computer() {
    let f = store("mail-history-author", true);
    let replica = store("mail-history-replica", true);
    let a = agent(&f, "Owner");
    assert_eq!(agent(&replica, "Owner"), a);
    enabled(&f, BOX);
    enabled(&replica, OTHER_BOX);
    let review = review(&a);
    f.store.save_mail_review(&review).unwrap();
    let row = assignment(1, &a, false);
    let receipt = MailCommitReceipt {
        request_id: "assigned".into(),
        caller_app: review.caller_app,
        review_id: review.review_id,
        digest: review.digest,
        status: MailReceiptStatus::Done,
        result_json: "{}".into(),
        recorded_at_ms: 101,
    };
    let report = super::super::history::Report {
        id: receipt.request_id.clone(),
        at_ms: 101,
        press: super::super::history::Press::Assign,
        agent_id: a.clone(),
        assignment_id: row.assignment_id.clone(),
        address_count: 1,
        device: None,
        verified: true,
    };
    let mut entry = envelope(
        1,
        "change",
        canonical_bytes(&json!(MailMutation::Assign(row))),
    );
    entry.entry_id = id(10);
    let mut local = HubContinuation::prepare(
        &f.store,
        &entry.entry_id,
        101,
        json!({"result":{}}),
        None,
        None,
        None,
    )
    .unwrap();
    local.mail_receipt = Some(receipt.clone());
    local.mail_history = vec![report.clone()];
    assert!(f
        .store
        .persist_hub_attempt_with_local(
            &HubAttemptWrite {
                request_key: receipt.request_id.clone(),
                params_digest: "proof".into(),
                key: "ck.fleet.idlog".into(),
                expected: 0,
                value: entry.entry.clone(),
                step: "fixture".into()
            },
            &HubAttemptSend {
                op_id: entry.entry_id.clone(),
                sent_at_ms: 101,
                process: "fixture".into()
            },
            None,
            Some(&local),
        )
        .unwrap());
    assert!(f.store.pending_mail_history(101).unwrap().is_empty());
    assert!(f
        .store
        .load_mail_commit_receipt("assigned", "operator", None)
        .unwrap()
        .is_none());

    f.store
        .apply_hub_remote_entry(&entry, 0, b"fixture")
        .unwrap();
    replica
        .store
        .apply_hub_remote_entry(&entry, 0, b"fixture")
        .unwrap();
    assert_eq!(
        snapshot(&f, &a).assignments,
        snapshot(&replica, &a).assignments
    );
    assert_eq!(snapshot(&f, &a).assignments.len(), 1);
    assert_eq!(f.store.pending_mail_history(101).unwrap(), [report]);
    assert_eq!(
        f.store
            .load_mail_commit_receipt("assigned", "operator", None)
            .unwrap(),
        Some(receipt)
    );
    assert!(replica.store.pending_mail_history(101).unwrap().is_empty());
    assert!(replica
        .store
        .load_mail_commit_receipt("assigned", "operator", None)
        .unwrap()
        .is_none());
}
