//! Waiting rows (a module's data a move brought to a computer that lacks the
//! module) against move admission, merges and later arrivals.

use super::*;
use crate::agent_waiting::{CarriedStream, LateClaim, WaitingModule};

const AGENT: &str = "agent_00000001";

fn stream(name: &str) -> CarriedStream {
    CarriedStream {
        session_ref: name.into(),
        floor: 0,
        end: 4,
        digest: "c".repeat(64),
    }
}

fn browser_waiting() -> WaitingModule {
    WaitingModule {
        module: "browser".into(),
        streams: vec![stream("s1")],
        refs: vec![MoveRef {
            ref_kind: "agent".into(),
            reference: AGENT.into(),
        }],
    }
}

/// Receive a move of the Fonso that leaves Browser's data waiting under `cut`,
/// and finish that move, so the row is the only thing left of it.
fn receive_with_browser_waiting(f: &Fixture, cut: &str) {
    let mut received = view_row();
    received.cut_id = cut.into();
    received.request_key = Some(format!("key-{cut}"));
    received.step = MoveStep::Activating;
    f.store.insert_agent_move(&received).unwrap();
    received.step = MoveStep::Activated;
    f.store
        .activate_agent_move_with_waiting(&received, &[], &[], &[browser_waiting()])
        .unwrap();
    received.step = MoveStep::Done;
    assert!(f.store.update_agent_move(&received).unwrap());
}

#[test]
fn archive_admission_carries_the_current_waiting_rows() {
    let f = Fixture::new();
    view_agent(&f);
    hold(&f, AGENT, HERE, 1);
    receive_with_browser_waiting(&f, "cut");

    let mut archive = checkpoint("archive", MoveSide::Source);
    archive.agent_id = AGENT.into();
    archive.kind = Some(MoveKind::Archive);
    archive.step = MoveStep::WaitingForTurn;
    archive.abort_requested = None;
    archive.plan = json!({
        "agent_id": AGENT,
        "participants": [{
            "module_id": "browser",
            "refs": [{"ref_kind": "agent", "ref": AGENT}],
            "carried": true,
        }],
        "carried": {"browser": {"cut_id": "cut", "streams": [stream("s1")]}},
    });
    let mut stale = archive.clone();
    stale.plan["carried"]["browser"]["cut_id"] = json!("stale");
    let refused = f.store.admit_agent_move(&stale, &[]).unwrap_err();
    assert_eq!(refused.code, "waiting_changed");
    assert_eq!(refused.detail.unwrap(), json!({"modules":["browser"]}));
    f.store.admit_agent_move(&archive, &[]).unwrap();
    assert_eq!(f.store.agent_waiting_rows(AGENT).unwrap().len(), 1);
}

/// Move admission reads the waiting rows, builds a plan that carries them,
/// asks the person to confirm, and only then commits the move. A late import
/// that finishes in that window deletes the row and activates Browser here;
/// the commit must not then admit a plan that still carries the deleted row.
/// If it does, Browser is never released on this computer (carried modules
/// are skipped by release) while the destination imports the old streams.
#[test]
fn admission_refuses_a_plan_carrying_a_row_a_late_import_already_deleted() {
    let f = Fixture::new();
    view_agent(&f);
    receive_with_browser_waiting(&f, "cut");

    // What admission saw before the confirmation prompt: one waiting row.
    let seen = f.store.agent_waiting_rows(AGENT).unwrap();
    assert_eq!(seen.len(), 1);
    assert!(!seen[0].importing);

    // Meanwhile the late import claims the slot, imports, activates and
    // deletes the row.
    hold(&f, AGENT, HERE, 1);
    assert_eq!(
        f.store
            .claim_late_import(AGENT, "browser", "cut", &here())
            .unwrap(),
        LateClaim::Claimed
    );
    assert!(f
        .store
        .finish_late_import(AGENT, "browser", "cut", None)
        .unwrap());
    assert!(f.store.agent_waiting_rows(AGENT).unwrap().is_empty());

    // The move admission now commits the plan it built from the stale read.
    let mut next = checkpoint("next", MoveSide::Source);
    next.agent_id = AGENT.into();
    next.abort_requested = None;
    next.plan = json!({
        "agent_id": AGENT,
        "participants": [{
            "module_id": "browser",
            "refs": [{"ref_kind": "agent", "ref": AGENT}],
            "carried": true,
        }],
        "carried": {"browser": {"cut_id": "cut", "streams": [stream("s1")]}},
    });
    let admitted = f.store.admit_agent_move(&next, &[]);
    assert_eq!(
        admitted.as_ref().err().map(|e| e.code.as_str()),
        Some("waiting_changed"),
        "{admitted:?}"
    );
    assert_eq!(
        admitted.unwrap_err().detail,
        Some(json!({"modules":["browser"]}))
    );
    // Admission's retry reads no waiting row and plans Browser as a normal
    // participant; that plan carries nothing and is admitted.
    let mut retried = next.clone();
    retried.plan.as_object_mut().unwrap().remove("carried");
    let admitted = f.store.admit_agent_move(&retried, &[]);
    assert!(
        admitted.is_ok(),
        "the retried plan without the deleted row is refused: {admitted:?}"
    );
}

/// A merged Fonso's waiting rows must end somehow: the late import refuses a
/// Fonso that is no longer live, so the row has to count as one to discard
/// (as a retired Fonso's does). Otherwise it is never imported, never
/// discarded, and the driver retries the refused claim forever.
#[test]
fn a_merged_fonso_waiting_row_is_imported_or_discarded() {
    let f = Fixture::new();
    view_agent(&f);
    receive_with_browser_waiting(&f, "cut");
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
                 VALUES('agent_00000002','Bea','test','assistant',1,1)",
                [],
            )?;
            tx.execute(
                "UPDATE agent SET terminal_reason='merged',terminal_at_ms=2,
                     merged_into='agent_00000002' WHERE agent_id=?1",
                [AGENT],
            )?;
            Ok(())
        })
        .unwrap();

    let rows = f.store.list_agent_waiting().unwrap();
    assert_eq!(rows.len(), 1);
    hold(&f, AGENT, HERE, 1);
    let claim = f
        .store
        .claim_late_import(AGENT, "browser", "cut", &here())
        .unwrap();
    // A refused claim for a terminal Fonso settles; the row is discarded.
    assert_eq!(claim, LateClaim::Terminal);
    assert!(
        rows[0].retired,
        "the merged Fonso's Browser row can be neither imported (claim refused) \
         nor discarded (retired: {}), so it stays waiting forever",
        rows[0].retired
    );
}

/// A row that outlived the Fonso's departure (nothing but a move this computer
/// sources deletes it) breaks the next arrival that leaves the same module
/// waiting: the activation commit hits the (agent_id, module) key. That
/// commit runs after the hub record says `activated`, past the point of no
/// return, so the receiving move cannot finish.
#[test]
fn a_later_arrival_replaces_an_older_waiting_row_for_the_same_module() {
    let f = Fixture::new();
    view_agent(&f);
    receive_with_browser_waiting(&f, "first");

    let mut again = view_row();
    again.cut_id = "second".into();
    again.request_key = Some("key-second".into());
    again.step = MoveStep::Activating;
    f.store.insert_agent_move(&again).unwrap();
    again.step = MoveStep::Activated;
    let committed =
        f.store
            .activate_agent_move_with_waiting(&again, &[], &[], &[browser_waiting()]);
    assert!(
        committed.is_ok(),
        "the second arrival's activation commit failed because a row for the \
         first cut still waits: {:?}",
        committed.err().map(|e| (e.code, e.message))
    );
    let rows = f.store.agent_waiting_rows(AGENT).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].cut_id, "second");
    // Both cuts name stream s1, so nothing of the first row is discarded.
    assert!(f.store.list_waiting_discards().unwrap().is_empty());
}

/// A later arrival's row replaces an older one; the older row's streams the
/// newer cut doesn't name are queued for `cut.discard_waiting`.
#[test]
fn a_replaced_waiting_row_queues_its_other_streams_for_discard() {
    let f = Fixture::new();
    view_agent(&f);
    let mut first = view_row();
    first.cut_id = "first".into();
    first.request_key = Some("key-first".into());
    first.step = MoveStep::Activating;
    f.store.insert_agent_move(&first).unwrap();
    first.step = MoveStep::Activated;
    let mut older = browser_waiting();
    older.streams.push(stream("s0"));
    f.store
        .activate_agent_move_with_waiting(&first, &[], &[], &[older])
        .unwrap();
    first.step = MoveStep::Done;
    assert!(f.store.update_agent_move(&first).unwrap());

    let mut again = view_row();
    again.cut_id = "second".into();
    again.request_key = Some("key-second".into());
    again.step = MoveStep::Activating;
    f.store.insert_agent_move(&again).unwrap();
    again.step = MoveStep::Activated;
    f.store
        .activate_agent_move_with_waiting(&again, &[], &[], &[browser_waiting()])
        .unwrap();
    let queued = f.store.list_waiting_discards().unwrap();
    assert_eq!(
        queued,
        [crate::agent_waiting::WaitingDiscard {
            agent_id: AGENT.into(),
            module: "browser".into(),
            session_ref: "s0".into(),
        }]
    );
    f.store.waiting_discard_done(&queued[0]).unwrap();
    assert!(f.store.list_waiting_discards().unwrap().is_empty());
}
