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
    assert!(!store.cancel_hub_move(1, Some("wrong")).unwrap());
    assert_eq!(
        saved_hold(store),
        expected_hold,
        "mismatch cleared the hold"
    );
    assert!(store.cancel_hub_move(1, Some("owned")).unwrap());
    assert_eq!(saved_hold(store), (None, None));

    store.admit_hub_move("expired", 0, None).unwrap();
    assert!(!store.cancel_hub_move(HOLD_MS, Some("expired")).unwrap());
    assert_eq!(saved_hold(store), (Some(HOLD_MS), Some("expired".into())));
    assert!(!store.cancel_hub_move(HOLD_MS, None).unwrap());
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
                assert!(store.cancel_hub_move(1, None).unwrap());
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
