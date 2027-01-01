use super::*;
use crate::mutations::tests::Fixture;

fn saved_hold(store: &RegistryStore) -> (Option<i64>, Option<String>) {
    store
        .read(|conn| {
            conn.query_row(
                "SELECT hub_move_hold_until_ms, hub_move_hold_key FROM identity_log_state WHERE id=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap()
}

#[test]
fn hub_move_admission_rechecks_ownership_after_successful_prechecks() {
    let f = Fixture::new("hub-move-admission");
    let store = &f.store;
    for key in ["first", "second"] {
        assert_eq!(store.hub_move_admission_precheck(key, 0).unwrap(), None);
    }

    let (first, second) = std::thread::scope(|scope| {
        let first = scope.spawn(|| store.admit_hub_move("first", 0, None).unwrap());
        let second = store.admit_hub_move("second", 0, None).unwrap();
        (first.join().unwrap(), second)
    });
    let owner = match (first, second) {
        (HubMoveAdmission::Admitted(HOLD_MS), HubMoveAdmission::Held(HOLD_MS)) => "first",
        (HubMoveAdmission::Held(HOLD_MS), HubMoveAdmission::Admitted(HOLD_MS)) => "second",
        other => panic!("expected one winner and one held refusal, got {other:?}"),
    };
    assert_eq!(
        store
            .admit_hub_move(owner, HOLD_MS / 2, Some(vec!["open-cut".into()]))
            .unwrap(),
        HubMoveAdmission::Admitted(HOLD_MS)
    );
    assert_eq!(saved_hold(store), (Some(HOLD_MS), Some(owner.into())));
}

#[test]
fn hub_move_conditional_cancel_preserves_mismatched_or_expired_hold() {
    let f = Fixture::new("hub-move-cancel");
    let store = &f.store;
    let expected_hold = (Some(HOLD_MS), Some("owned".into()));
    store.admit_hub_move("owned", 0, None).unwrap();
    assert!(!store.cancel_hub_move(1, Some("wrong"), false).unwrap());
    assert_eq!(
        saved_hold(store),
        expected_hold,
        "mismatch cleared the hold"
    );
    assert!(store.cancel_hub_move(1, Some("owned"), false).unwrap());
    assert_eq!(saved_hold(store), (None, None));

    store.admit_hub_move("expired", 0, None).unwrap();
    assert!(!store
        .cancel_hub_move(HOLD_MS, Some("expired"), false)
        .unwrap());
    assert_eq!(saved_hold(store), (Some(HOLD_MS), Some("expired".into())));
    assert!(!store.cancel_hub_move(HOLD_MS, None, false).unwrap());
    assert_eq!(saved_hold(store), (None, None));
}

#[test]
fn hub_move_ended_keys_cannot_be_readmitted() {
    let f = Fixture::new("hub-move-ended");
    let store = &f.store;
    store.record_first_hub_id("old").unwrap();

    for key in ["cancelled", "installed", "expired"] {
        assert_eq!(
            store.admit_hub_move(key, 0, None).unwrap(),
            HubMoveAdmission::Admitted(HOLD_MS)
        );
        let now = match key {
            "cancelled" => {
                assert!(store.cancel_hub_move(1, None, false).unwrap());
                1
            }
            "installed" => {
                assert!(store.install_hub_id("old", "new").unwrap());
                assert_eq!(saved_hold(store), (None, None));
                1
            }
            _ => HOLD_MS,
        };
        assert!(!store.hub_move_held(now).unwrap());
        assert_eq!(
            store.admit_hub_move(key, now, None).unwrap(),
            HubMoveAdmission::RequestKeyReused,
            "ended key: {key}"
        );
        assert_eq!(
            store.hub_move_admission_precheck(key, now).unwrap(),
            Some(HubMoveAdmission::RequestKeyReused),
            "ended key before scanning: {key}"
        );
    }
    store.admit_hub_move("next", HOLD_MS, None).unwrap();
    assert_eq!(
        store.admit_hub_move("expired", HOLD_MS, None).unwrap(),
        HubMoveAdmission::RequestKeyReused,
        "an ended key is refused even while another hold is live"
    );
}

const OWN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn targeted<'a>(key: &'a str, target: Option<&'a str>) -> MoveRequest<'a> {
    MoveRequest {
        key,
        target: Some(target),
        own: Some(OWN),
        target_must_be_member: false,
    }
}

fn code(err: RegistryError) -> String {
    match err {
        RegistryError::Domain { code, .. } => code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn hub_move_persistent_supersession_and_bound_handoff() {
    let f = Fixture::new("hub-move-persistent-handoff");
    let store = &f.store;
    let late = HOLD_MS * 10;
    store.record_first_hub_id("old").unwrap();
    assert_eq!(
        store
            .admit_hub_move(targeted("first", None), 0, None)
            .unwrap(),
        HubMoveAdmission::Persistent
    );
    assert!(store.hub_move_held(late).unwrap());
    assert_eq!(
        store
            .admit_hub_move(targeted("first", Some(OWN)), 0, None)
            .unwrap(),
        HubMoveAdmission::RequestKeyReused
    );
    assert_eq!(
        code(store.cancel_hub_move(0, None, false).unwrap_err()),
        "hub_move_held"
    );
    store.install_hub_id("old", "unrelated").unwrap();
    assert!(
        store.hub_move_held(late).unwrap(),
        "an uncommitted hold survives installation"
    );
    store.commit_hub_move("first", None, late, None).unwrap();
    store.observe_hub_join_for_move("target").unwrap();
    assert!(
        store.hub_move_held(late).unwrap(),
        "a bus observation must never clear an unbound committed hold"
    );
    store
        .commit_hub_move("first", Some("target"), late, Some("unrelated"))
        .unwrap();
    assert_eq!(
        code(
            store
                .commit_hub_move("first", Some("other"), late, None)
                .unwrap_err()
        ),
        "request_key_reused"
    );
    assert_eq!(
        code(
            store
                .commit_hub_move("first", None, late, None)
                .unwrap_err()
        ),
        "request_key_reused"
    );
    assert_eq!(
        code(
            store
                .cancel_hub_move(late, Some("first"), true)
                .unwrap_err()
        ),
        "join_not_cancellable"
    );
    assert!(store.hub_move_held(late).unwrap());

    assert_eq!(
        store
            .admit_hub_move(targeted("aborted", Some(OWN)), late, None)
            .unwrap(),
        HubMoveAdmission::Persistent
    );
    assert!(store.cancel_hub_move(late, Some("aborted"), true).unwrap());
    assert!(
        store.hub_move_held(late * 2).unwrap(),
        "aborting a superseder must not clear the original hold"
    );
    assert_eq!(
        code(
            store
                .commit_hub_move("aborted", Some("target"), late, None)
                .unwrap_err()
        ),
        "request_key_reused"
    );
    assert!(!store.cancel_hub_move(late, Some("delayed"), true).unwrap());
    assert_eq!(
        store
            .admit_hub_move(targeted("delayed", None), late, None)
            .unwrap(),
        HubMoveAdmission::RequestKeyReused
    );

    assert_eq!(
        store
            .admit_hub_move(targeted("superseder", Some(OWN)), late, None)
            .unwrap(),
        HubMoveAdmission::Persistent
    );
    store
        .commit_hub_move("superseder", Some("unrelated"), late * 2, None)
        .unwrap();
    assert!(
        !store.hub_move_held(late * 2).unwrap(),
        "the installed target clears the superseding hold immediately"
    );
    store
        .commit_hub_move("superseder", Some("unrelated"), late * 2, None)
        .unwrap();
    store
        .commit_hub_move("first", Some("target"), late * 2, None)
        .unwrap();

    assert_eq!(
        store
            .admit_hub_move(targeted("same-fleet-after-null", None), late, None)
            .unwrap(),
        HubMoveAdmission::Persistent
    );
    store
        .commit_hub_move("same-fleet-after-null", Some("same-fleet"), late, None)
        .unwrap();
    store.observe_hub_join_for_move("unrelated").unwrap();
    assert!(store.hub_move_held(late).unwrap());
    assert!(store.install_hub_id("unrelated", "same-fleet").unwrap());
    assert!(!store.hub_move_held(late).unwrap());
}
