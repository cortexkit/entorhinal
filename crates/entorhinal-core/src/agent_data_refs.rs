//! References to a Fonso's data that no session runs, for example a sealed
//! part of a chat's older messages.
//!
//! The orchestrator replaces a Fonso's whole set with `agent.set_data_refs`.
//! The rows are kept apart from `session_binding` on purpose: everything that
//! lists sessions, asks whether one is running or names one reads only that
//! table, so a data reference can never show up as a session. A move or an
//! archive carries both sets.
//!
//! Like a session binding, a row is machine-local: nothing here is written to
//! `registry_journal` or sent to the identity log.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Serialize;

use crate::{
    agent::{self, AgentMutationError},
    move_record::MoveRef,
    move_store,
    session_carry::is_binding_ref_kind,
    session_refusal, RegistryError, RegistryStore,
};

pub const V73_AGENT_DATA_REFS: &str = r#"
CREATE TABLE agent_data_ref (
    agent_id TEXT NOT NULL,
    ref_kind TEXT NOT NULL,
    ref      TEXT NOT NULL,
    PRIMARY KEY (agent_id, ref_kind, ref)
);
"#;

/// The most data references one Fonso may have. A move plans them together
/// with its live sessions, and one agent-data request carries at most this many.
pub const DATA_REFS_MAX: usize = 256;
// Matches `sessions::REF_KIND_MAX` so `agent.session_for_ref` always answers
// `not_found` for any stored data reference returned by `agent.move_refs`.
const REF_KIND_MAX: usize = 64;
const REF_MAX: usize = 512;

/// What replacing a Fonso's data references did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SetDataRefsResult {
    pub agent_id: String,
    pub count: usize,
    pub changed: bool,
}

/// Check a set of data references by itself, without a store: its size, each
/// name's length, no kind that names whole-agent or entorhinal-owned data, and
/// no reference twice. Used for a caller's request and for a set that another
/// computer carried here.
pub fn check_data_refs(refs: &[MoveRef]) -> Result<(), String> {
    if refs.len() > DATA_REFS_MAX {
        return Err(format!(
            "a Fonso may have at most {DATA_REFS_MAX} data references, not {}",
            refs.len()
        ));
    }
    let mut seen = BTreeSet::new();
    for r in refs {
        if r.ref_kind.is_empty() || r.ref_kind.len() > REF_KIND_MAX {
            return Err(format!("ref_kind must be 1 to {REF_KIND_MAX} bytes"));
        }
        if r.reference.is_empty() || r.reference.len() > REF_MAX {
            return Err(format!("ref must be 1 to {REF_MAX} bytes"));
        }
        if !is_binding_ref_kind(&r.ref_kind) {
            return Err(format!("{} is a reserved ref_kind", r.ref_kind));
        }
        if !seen.insert(r) {
            return Err(format!("{}:{} is listed twice", r.ref_kind, r.reference));
        }
    }
    Ok(())
}

pub(crate) fn data_refs(conn: &Connection, agent_id: &str) -> rusqlite::Result<Vec<MoveRef>> {
    conn.prepare(
        "SELECT ref_kind, ref FROM agent_data_ref WHERE agent_id=?1 ORDER BY ref_kind, ref",
    )?
    .query_map([agent_id], |row| {
        Ok(MoveRef {
            ref_kind: row.get(0)?,
            reference: row.get(1)?,
        })
    })?
    .collect()
}

/// Make `refs` the Fonso's whole set; an empty slice clears it.
pub(crate) fn replace_data_refs(
    tx: &Transaction<'_>,
    agent_id: &str,
    refs: &[MoveRef],
) -> rusqlite::Result<()> {
    tx.execute("DELETE FROM agent_data_ref WHERE agent_id=?1", [agent_id])?;
    let mut insert =
        tx.prepare("INSERT INTO agent_data_ref(agent_id, ref_kind, ref) VALUES(?1,?2,?3)")?;
    for r in refs {
        insert.execute(params![agent_id, r.ref_kind, r.reference])?;
    }
    Ok(())
}

fn set_in(
    tx: &Transaction<'_>,
    agent_id: &str,
    refs: &[MoveRef],
) -> Result<SetDataRefsResult, AgentMutationError> {
    let row = agent::load_row(tx, agent_id)?.ok_or_else(|| {
        session_refusal("unknown_agent", format!("unknown Fonso {agent_id}"), None)
    })?;
    if let Some(gone) = row.gone() {
        return Err(session_refusal("gone", "Fonso is gone", Some(gone)));
    }
    // An open move or archive froze the set it was admitted with, and an open
    // restore or incoming move is about to replace the set here.
    if let Some(open) = move_store::open_moves(tx)?
        .iter()
        .find(|open| open.agent_id == agent_id)
    {
        return Err(session_refusal(
            "move_in_progress",
            "Fonso has an open move",
            Some(move_store::move_detail(open)),
        ));
    }
    for r in refs {
        let bound = tx
            .query_row(
                "SELECT 1 FROM session_binding
                 WHERE agent_id=?1 AND ref_kind=?2 AND ref=?3 AND ended_at_ms IS NULL",
                params![agent_id, r.ref_kind, r.reference],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if bound {
            return Err(session_refusal(
                "invalid_params",
                format!(
                    "{}:{} names a live session of the Fonso",
                    r.ref_kind, r.reference
                ),
                None,
            ));
        }
    }
    let mut wanted = refs.to_vec();
    wanted.sort();
    let changed = data_refs(tx, agent_id)? != wanted;
    if changed {
        replace_data_refs(tx, agent_id, &wanted)?;
    }
    Ok(SetDataRefsResult {
        agent_id: agent_id.into(),
        count: wanted.len(),
        changed,
    })
}

impl RegistryStore {
    /// Replace the Fonso's data references with exactly `refs`. Setting the
    /// same set again writes nothing. Refusals, in order: `invalid_params` (see
    /// [`check_data_refs`]), `unknown_agent`, `gone`, `move_in_progress`, and
    /// `invalid_params` for a reference that a live session already holds.
    /// The checks and the write share one transaction, so a move cannot be
    /// admitted in between.
    pub fn set_agent_data_refs(
        &self,
        agent_id: &str,
        refs: &[MoveRef],
    ) -> Result<SetDataRefsResult, AgentMutationError> {
        check_data_refs(refs).map_err(|error| session_refusal("invalid_params", error, None))?;
        // A refusal inside `Ok` commits the transaction; that is safe because
        // every check runs before the first write.
        self.db
            .with_conn_fenced(|tx| Ok(set_in(tx, agent_id, refs)))
            .map_err(|error| session_refusal("storage_error", error.to_string(), None))?
    }

    /// The Fonso's data references in ascending `(ref_kind, ref)` order.
    pub fn agent_data_refs(&self, agent_id: &str) -> Result<Vec<MoveRef>, RegistryError> {
        self.read(|conn| data_refs(conn, agent_id))
    }

    pub fn agent_has_data_refs(&self, agent_id: &str) -> Result<bool, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_data_ref WHERE agent_id=?1)",
                [agent_id],
                |row| row.get(0),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        move_store::{AgentMove, MoveKind, MoveSide, MoveStep},
        mutations::tests::Fixture,
        session_carry::{CarriedAgentState, CarriedBinding, SESSION_BINDINGS_KIND},
        SessionRegistration,
    };
    use serde_json::json;

    const ID: &str = "agent_0123456789abcdef";
    const PART: &str = "sealed-part";

    fn fixture(label: &str) -> Fixture {
        let f = Fixture::new(label);
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
                     VALUES(?1,'Ada','test','assistant',1,1)",
                    [ID],
                )?;
                tx.execute(
                    "INSERT INTO registry_journal(op,payload_json) VALUES(?1,'{}')",
                    [agent::IDENTITY_MARKER_OP],
                )
            })
            .unwrap();
        f
    }

    fn part(name: &str) -> MoveRef {
        MoveRef {
            ref_kind: PART.into(),
            reference: name.into(),
        }
    }

    fn session(name: &str) -> MoveRef {
        MoveRef {
            ref_kind: "session".into(),
            reference: name.into(),
        }
    }

    fn register(store: &RegistryStore, name: &str) {
        store
            .register_session(&SessionRegistration {
                role: None,
                agent_id: ID,
                ref_kind: "session",
                session_ref: name,
                harness: "pi",
                session_id: name,
                project_root: Some("/project"),
                registered_by: "host",
                runner: Some("host"),
                network: None,
                now_ms: 10,
            })
            .unwrap();
    }

    fn checkpoint(cut: &str, side: MoveSide, step: MoveStep, refs: &[MoveRef]) -> AgentMove {
        AgentMove {
            cut_id: cut.into(),
            agent_id: ID.into(),
            side,
            peer: "peer".into(),
            step,
            plan: json!({"participants":[
                {"module_id":"runner","refs":refs},
                {"module_id":"entorhinal","refs":[{"ref_kind":SESSION_BINDINGS_KIND,"ref":ID}]}
            ]}),
            request_body: Some(json!({"agent_id":ID})),
            record_version: 1,
            claim_version: None,
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: Some(format!("key-{cut}")),
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: 1,
            updated_at_ms: 1,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        }
    }

    fn row_count(store: &RegistryStore, table: &str) -> i64 {
        store
            .read(|conn| conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0)))
            .unwrap()
    }

    #[test]
    fn data_refs_replace_the_whole_set_and_repeating_it_writes_nothing() {
        let f = fixture("data-refs-set");
        let journal = row_count(&f.store, "registry_journal");
        let set = |refs: &[MoveRef]| f.store.set_agent_data_refs(ID, refs).unwrap();
        let first = set(&[part("b"), part("a")]);
        assert_eq!((first.count, first.changed), (2, true));
        assert_eq!(
            f.store.agent_data_refs(ID).unwrap(),
            vec![part("a"), part("b")]
        );
        assert!(f.store.agent_has_data_refs(ID).unwrap());
        // Order names the same set.
        let again = set(&[part("a"), part("b")]);
        assert_eq!((again.count, again.changed), (2, false));
        assert!(set(&[part("c")]).changed);
        assert_eq!(f.store.agent_data_refs(ID).unwrap(), vec![part("c")]);
        assert!(set(&[]).changed);
        assert!(!set(&[]).changed);
        assert!(!f.store.agent_has_data_refs(ID).unwrap());
        assert_eq!(
            row_count(&f.store, "registry_journal"),
            journal,
            "data references never enter the shared journal"
        );
    }

    #[test]
    fn data_refs_are_never_sessions() {
        let f = fixture("data-refs-sessions");
        register(&f.store, "live");
        f.store.set_agent_data_refs(ID, &[part("a")]).unwrap();
        assert_eq!(f.store.agent_bound_refs(ID).unwrap(), vec![session("live")]);
        assert_eq!(row_count(&f.store, "session_binding"), 1);
        assert_eq!(
            f.store.session_bindings_for_refs(&[(PART, "a")]).unwrap(),
            vec![None]
        );
    }

    #[test]
    fn data_refs_refuse_malformed_reserved_repeated_and_session_refs() {
        let f = fixture("data-refs-invalid");
        register(&f.store, "live");
        f.store.set_agent_data_refs(ID, &[part("kept")]).unwrap();
        let named = |ref_kind: &str, reference: &str| MoveRef {
            ref_kind: ref_kind.into(),
            reference: reference.into(),
        };
        let too_many: Vec<_> = (0..=DATA_REFS_MAX)
            .map(|i| part(&format!("p{i}")))
            .collect();
        for refs in [
            too_many.clone(),
            vec![named("", "a")],
            vec![named(PART, "")],
            vec![named(&"k".repeat(65), "a")],
            vec![named(PART, &"r".repeat(513))],
            vec![named("agent", ID)],
            vec![named("package-closure", ID)],
            vec![named("session-bindings", ID)],
            vec![part("a"), part("b"), part("a")],
            vec![session("live")],
        ] {
            let error = f.store.set_agent_data_refs(ID, &refs).unwrap_err();
            assert_eq!(error.code, "invalid_params", "{refs:?}");
        }
        assert_eq!(f.store.agent_data_refs(ID).unwrap(), vec![part("kept")]);
        let limits = [named(&"k".repeat(64), &"r".repeat(512))];
        assert!(f.store.set_agent_data_refs(ID, &limits).unwrap().changed);
        assert_eq!(
            f.store
                .set_agent_data_refs(ID, &too_many[..DATA_REFS_MAX])
                .unwrap()
                .count,
            DATA_REFS_MAX
        );
        // Only a live session holds its reference.
        f.store.end_session("pi", "live", None, false, 20).unwrap();
        f.store.set_agent_data_refs(ID, &[session("live")]).unwrap();
    }

    #[test]
    fn data_refs_refuse_unknown_gone_and_moving_fonsos() {
        let f = fixture("data-refs-agent");
        assert_eq!(
            f.store
                .set_agent_data_refs("agent_ffffffffffffffff", &[part("a")])
                .unwrap_err()
                .code,
            "unknown_agent"
        );
        // Every open checkpoint fences the set, on either side and of any kind;
        // a finished one doesn't.
        for (n, (side, step, kind)) in [
            (MoveSide::Source, MoveStep::Preparing, None),
            (
                MoveSide::Source,
                MoveStep::WaitingForTurn,
                Some(MoveKind::Archive),
            ),
            (MoveSide::Receiver, MoveStep::Activating, None),
            (
                MoveSide::Receiver,
                MoveStep::PickedUp,
                Some(MoveKind::Restore),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let mut row = checkpoint(&format!("cut-{n}"), side, step, &[]);
            row.kind = kind;
            f.store.insert_agent_move(&row).unwrap();
            let error = f.store.set_agent_data_refs(ID, &[part("a")]).unwrap_err();
            assert_eq!(error.code, "move_in_progress");
            assert_eq!(error.detail.unwrap()["cut_id"], row.cut_id.as_str());
            row.step = MoveStep::Aborted;
            f.store.update_agent_move(&row).unwrap();
        }
        assert!(
            f.store
                .set_agent_data_refs(ID, &[part("a")])
                .unwrap()
                .changed
        );
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE agent SET terminal_reason='retired', terminal_at_ms=1",
                    [],
                )
            })
            .unwrap();
        assert_eq!(
            f.store.set_agent_data_refs(ID, &[]).unwrap_err().code,
            "gone"
        );
    }

    #[test]
    fn data_refs_admission_refuses_a_changed_set_and_counts_both_sets() {
        let f = fixture("data-refs-admission");
        register(&f.store, "live");
        let refs = [session("live")];
        f.store.set_agent_data_refs(ID, &[part("a")]).unwrap();
        let row = checkpoint(
            "cut",
            MoveSide::Source,
            MoveStep::Preparing,
            &[session("live"), part("a")],
        );
        for stale in [&[][..], &[part("b")], &[part("a"), part("b")]] {
            assert_eq!(
                f.store
                    .admit_agent_move_with_data_refs(&row, &refs, stale, 1)
                    .unwrap_err()
                    .code,
                "agent_busy"
            );
        }
        let many: Vec<_> = (0..DATA_REFS_MAX)
            .map(|i| part(&format!("{i:03}")))
            .collect();
        f.store.set_agent_data_refs(ID, &many).unwrap();
        let error = f
            .store
            .admit_agent_move_with_data_refs(&row, &refs, &many, 1)
            .unwrap_err();
        assert_eq!(error.code, "live_ref_cap");
        assert_eq!(error.detail, Some(json!({"live_refs":257,"cap":256})));
        f.store.set_agent_data_refs(ID, &[part("a")]).unwrap();
        f.store
            .admit_agent_move_with_data_refs(&row, &refs, &[part("a")], 1)
            .unwrap();
    }

    #[test]
    fn data_refs_export_with_the_bindings_and_leave_when_the_source_releases() {
        let f = fixture("data-refs-export");
        register(&f.store, "live");
        f.store.set_agent_data_refs(ID, &[part("a")]).unwrap();
        let planned = [session("live"), part("a")];
        let mut row = checkpoint("cut", MoveSide::Source, MoveStep::Preparing, &planned);
        f.store.insert_agent_move(&row).unwrap();
        let CarriedAgentState {
            bindings,
            data_refs,
        } = f.store.export_agent_state("cut", ID).unwrap();
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0].session_ref, "live");
        assert_eq!(data_refs, vec![part("a")]);
        // A plan that misses a stored data reference, or names one that isn't
        // stored, is not what the receiver was told.
        for wrong in [
            vec![session("live")],
            vec![session("live"), part("a"), part("b")],
        ] {
            let mut other = row.clone();
            other.plan["participants"][0]["refs"] = json!(wrong);
            f.store.update_agent_move(&other).unwrap();
            assert_eq!(
                f.store.export_agent_state("cut", ID).unwrap_err().code,
                "invalid_state",
                "{wrong:?}"
            );
        }
        f.store.update_agent_move(&row).unwrap();
        row.step = MoveStep::Released;
        f.store.checkpoint_agent_move(&row, false).unwrap();
        assert!(!f.store.agent_has_data_refs(ID).unwrap());
    }

    #[test]
    fn data_refs_stay_after_an_abort_and_leave_with_a_finished_archive() {
        let f = fixture("data-refs-release");
        f.store.set_agent_data_refs(ID, &[part("a")]).unwrap();
        let mut aborted = checkpoint(
            "aborted",
            MoveSide::Source,
            MoveStep::Preparing,
            &[part("a")],
        );
        f.store.insert_agent_move(&aborted).unwrap();
        aborted.step = MoveStep::Aborted;
        f.store.checkpoint_agent_move(&aborted, false).unwrap();
        assert_eq!(f.store.agent_data_refs(ID).unwrap(), vec![part("a")]);
        let mut archive = checkpoint(
            "archive",
            MoveSide::Source,
            MoveStep::Preparing,
            &[part("a")],
        );
        archive.kind = Some(MoveKind::Archive);
        f.store.insert_agent_move(&archive).unwrap();
        archive.step = MoveStep::Done;
        f.store.checkpoint_agent_move(&archive, false).unwrap();
        assert!(f.store.agent_data_refs(ID).unwrap().is_empty());
    }

    fn carried(name: &str) -> CarriedBinding {
        CarriedBinding {
            ref_kind: "session".into(),
            session_ref: name.into(),
            runner: Some("host".into()),
            harness: Some("pi".into()),
            session_id: Some(name.into()),
            project_root: "/project".into(),
            registered_by: "host".into(),
            registered_at_ms: 10,
            ended_at_ms: None,
            network_history: Vec::new(),
            held_on: None,
        }
    }

    #[test]
    fn data_refs_activation_replaces_the_set_and_never_binds_a_session() {
        let f = fixture("data-refs-activate");
        f.store.set_agent_data_refs(ID, &[part("stale")]).unwrap();
        let planned = [session("live"), part("a")];
        let mut row = checkpoint("cut", MoveSide::Receiver, MoveStep::Activating, &planned);
        f.store.insert_agent_move(&row).unwrap();
        row.step = MoveStep::Activated;
        row.activated_at_ms = Some(50);
        let activate = |bindings: &[CarriedBinding], data_refs: &[MoveRef]| {
            f.store
                .activate_agent_move_with_data_refs(&row, &planned, bindings, data_refs, &[])
        };
        // Each of these would leave the receiver guessing what a reference is.
        for (bindings, data_refs) in [
            (vec![], vec![part("a")]),
            (vec![carried("live")], vec![part("a"), part("unplanned")]),
            (vec![carried("live")], vec![part("a"), session("live")]),
        ] {
            assert_eq!(
                activate(&bindings, &data_refs).unwrap_err().code,
                "invalid_state",
                "{data_refs:?}"
            );
        }
        assert_eq!(f.store.agent_data_refs(ID).unwrap(), vec![part("stale")]);
        let (_, installed) = activate(&[carried("live")], &[part("a")]).unwrap();
        assert_eq!((installed.installed, installed.placeholders), (1, 0));
        assert_eq!(f.store.agent_data_refs(ID).unwrap(), vec![part("a")]);
        assert_eq!(f.store.agent_bound_refs(ID).unwrap(), vec![session("live")]);
        assert_eq!(
            f.store
                .read(|conn| conn.query_row(
                    "SELECT count(*) FROM session_binding WHERE ref_kind=?1",
                    [PART],
                    |r| r.get::<_, i64>(0),
                ))
                .unwrap(),
            0,
            "a data reference must never become a session binding"
        );
    }
}
