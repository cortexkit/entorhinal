//! Reproductions for the carried-move audit (moves that carry a module's
//! data to a computer that lacks the module). Each test states the behaviour
//! the design asks for, so it fails while the defect it names is present.

use super::*;
use crate::agent_waiting::{CarriedStream, WaitingModule};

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

/// Move admission reads the waiting rows, builds a plan that carries them,
/// asks the person to confirm, and only then commits the move. A late import
/// that finishes in that window deletes the row and activates Browser here;
/// the commit must not then admit a plan that still carries the deleted row.
/// If it does, Browser is never released on this computer (carried modules
/// are skipped by release) while the destination imports the old streams.
#[test]
fn audit_admission_refuses_a_plan_carrying_a_row_a_late_import_already_deleted() {
    let f = Fixture::new();
    view_agent(&f);
    receive_with_browser_waiting(&f, "cut");

    // What admission saw before the confirmation prompt: one waiting row.
    let seen = f.store.agent_waiting_rows(AGENT).unwrap();
    assert_eq!(seen.len(), 1);
    assert!(!seen[0].importing);

    // Meanwhile the late import claims the slot, imports, activates and
    // deletes the row.
    assert!(f.store.claim_late_import(AGENT, "browser", "cut").unwrap());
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
    assert!(
        admitted.is_err(),
        "a move carrying Browser's row from cut `cut` was admitted after a late \
         import deleted that row and activated Browser here: {admitted:?}"
    );
}

/// A merged Fonso's waiting rows must end somehow: the late import refuses a
/// Fonso that is no longer live, so the row has to count as one to discard
/// (as a retired Fonso's does). Otherwise it is never imported, never
/// discarded, and the driver retries the refused claim forever.
#[test]
fn audit_a_merged_fonso_waiting_row_is_imported_or_discarded() {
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
    let importable = f.store.claim_late_import(AGENT, "browser", "cut").unwrap();
    assert!(
        importable || rows[0].retired,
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
fn audit_a_later_arrival_replaces_an_older_waiting_row_for_the_same_module() {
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
}
