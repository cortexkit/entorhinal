use super::*;
use crate::{
    hub_leave::SelectedHub,
    hub_move::{HubMoveAdmission, MoveRequest, OwnLists},
    mutations::tests::Fixture,
};
use serde_json::json;

const OWN: &str = "01010101010101010101010101010101";
const KEY: &str = "abababababababababababababababab";

fn request<'a>(
    key: &'a str,
    join_id: Option<&'a str>,
    selected: Option<&'a SelectedHub>,
) -> MoveRequest<'a> {
    MoveRequest {
        target: Some(Some(OWN)),
        own: Some(OWN),
        own_lists: Some(OwnLists {
            join_id,
            selected,
            observed: selected.is_some(),
        }),
        ..MoveRequest::from(key)
    }
}

fn error<T>(result: Result<T, RegistryError>, code: &str) {
    assert!(
        matches!(result, Err(RegistryError::Domain {code: actual, ..}) if actual == code),
        "expected {code}"
    );
}

#[test]
fn own_start_keeps_the_committed_hold_on_an_installed_pin_and_a_later_refinement() {
    for pinned in [false, true] {
        let fixture = Fixture::new("own-start-commit");
        let store = &fixture.store;
        let pin = "fe".repeat(32);
        store.record_first_hub_id(&pin).unwrap();
        store
            .db
            .with_conn_fenced(|tx| {
                tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            store
                .admit_hub_move(request(KEY, None, None), 10, None)
                .unwrap(),
            HubMoveAdmission::Persistent
        );
        assert_eq!(
            store.admit_hub_move(KEY, 10, None).unwrap(),
            HubMoveAdmission::RequestKeyReused
        );
        store
            .commit_hub_move(KEY, pinned.then_some(pin.as_str()), 10, Some(&pin))
            .unwrap();
        assert_eq!(
            store.pending_hub_own_start().unwrap().unwrap().step,
            WAITING
        );
        store
            .commit_hub_move(KEY, Some(&pin), 20, Some(&pin))
            .unwrap();
        store.observe_hub_join_for_move(&pin).unwrap();
        assert!(store.hub_move_held(i64::MAX).unwrap());
        assert_eq!(
            store
                .admit_hub_move(request(KEY, None, None), 30, None)
                .unwrap(),
            HubMoveAdmission::Persistent
        );
        store
            .advance_hub_own_start(KEY, WAITING, RENEWING, Some(&pin))
            .unwrap();
        error(
            store.cancel_hub_move(30, Some(KEY), true),
            "join_not_cancellable",
        );
        store
            .advance_hub_own_start(KEY, RENEWING, WAITING, None)
            .unwrap();
        assert!(store.cancel_hub_move(30, Some(KEY), true).unwrap());
        assert!(!store.hub_move_held(30).unwrap());
        assert!(store.pending_hub_own_start().unwrap().is_none());
        error(
            store.commit_hub_move(KEY, Some(&pin), 30, None),
            "request_key_reused",
        );
    }
}

#[test]
fn own_start_join_binding_refuses_a_finished_or_replaced_join() {
    let fixture = Fixture::new("own-start-join-binding");
    let store = &fixture.store;
    let origin = "be".repeat(32);
    let target = "ae".repeat(32);
    let fleet = "ab".repeat(16);
    let previous = "cd".repeat(16);
    store.record_first_hub_id(&origin).unwrap();
    let selected = SelectedHub {
        id: target.clone(),
        generation: 1,
        observed: None,
    };
    store
        .begin_hub_join(&target, &fleet, &previous, &json!({}))
        .unwrap();
    let preview = store
        .hub_leave_own_preview(10, Some(OWN), &selected)
        .unwrap();
    error(
        store.admit_hub_move(request(KEY, None, None), 10, None),
        "join_report_changed",
    );
    store.advance_hub_join(0, 1).unwrap();
    error(
        store.admit_hub_move(
            request(KEY, Some(&preview.binding.join_id), Some(&selected)),
            10,
            None,
        ),
        "join_not_cancellable",
    );
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("DELETE FROM pending_join", [])?;
            Ok(())
        })
        .unwrap();
    error(
        store.admit_hub_move(request(KEY, Some(&preview.binding.join_id), None), 10, None),
        "no_join_pending",
    );
    store
        .begin_hub_join(&target, &fleet, &previous, &json!({}))
        .unwrap();
    error(
        store.admit_hub_move(
            request(KEY, Some(&preview.binding.join_id), Some(&selected)),
            10,
            None,
        ),
        "join_report_changed",
    );
    let preview = store
        .hub_leave_own_preview(10, Some(OWN), &selected)
        .unwrap();
    assert_eq!(
        store
            .admit_hub_move(
                request(KEY, Some(&preview.binding.join_id), Some(&selected)),
                10,
                None
            )
            .unwrap(),
        HubMoveAdmission::Persistent
    );
    assert!(store.pending_hub_join().unwrap().is_some());
    store.commit_hub_move(KEY, None, 10, Some(&target)).unwrap();
    assert!(store.pending_hub_join().unwrap().is_none());
}

#[test]
fn own_start_refuses_new_admission_and_pauses_a_committed_start_while_resting() {
    use crate::computer_removal::{RemovalObservation, RemovedBy};

    let fixture = Fixture::new("own-start-resting");
    let store = &fixture.store;
    let removed = RemovalObservation::Removed {
        at_ms: 20,
        by: RemovedBy::OtherDevice,
        box_id: Some(OWN.into()),
    };
    store.record_removal(removed.clone(), true).unwrap();
    error(
        store.admit_hub_move(request(KEY, None, None), 10, None),
        "computer_removed",
    );
    assert!(!store.hub_move_held(10).unwrap());

    store
        .record_removal(RemovalObservation::InAccount, true)
        .unwrap();
    assert_eq!(
        store
            .admit_hub_move(request(KEY, None, None), 10, None)
            .unwrap(),
        HubMoveAdmission::Persistent
    );
    store.commit_hub_move(KEY, None, 10, None).unwrap();
    store.record_removal(removed, true).unwrap();
    error(
        store.advance_hub_own_start(KEY, WAITING, RENEWING, Some(&"01".repeat(32))),
        "computer_removed",
    );
    assert_eq!(
        store.pending_hub_own_start().unwrap().unwrap().step,
        WAITING
    );
    assert!(store.hub_move_held(i64::MAX).unwrap());
    store
        .record_removal(RemovalObservation::InAccount, true)
        .unwrap();
    store
        .advance_hub_own_start(KEY, WAITING, RENEWING, Some(&"01".repeat(32)))
        .unwrap();
    assert_eq!(
        store.pending_hub_own_start().unwrap().unwrap().step,
        RENEWING
    );
}
