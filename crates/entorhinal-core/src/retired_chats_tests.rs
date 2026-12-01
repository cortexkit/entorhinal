use std::sync::atomic::{AtomicU64, Ordering};

use rusqlite::params;
use serde_json::json;

use super::*;
use crate::{SessionRegistration, MIGRATIONS};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Fixture {
    store: RegistryStore,
    descriptor: cortexkit_store::StorageDescriptor,
    _cleanup: crate::scratch_cleanup::ScratchCleanup,
}

impl Fixture {
    fn new() -> Self {
        Self::with_migrations(&MIGRATIONS)
    }

    fn with_migrations(migrations: &[cortexkit_store::Migration]) -> Self {
        let root = std::env::temp_dir().join(format!(
            "retired-chats-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let descriptor = cortexkit_store::StorageDescriptor {
            module_id: "entorhinal-test".into(),
            storage_namespace: "retired-chats".into(),
            isolation: cortexkit_store::Isolation::Module,
            backend: cortexkit_store::StorageBackend::Sqlite {
                path: root.join("store.db").to_string_lossy().into_owned(),
            },
        };
        let store = RegistryStore::open_with_migrations(&descriptor, migrations).unwrap();
        Self {
            store,
            descriptor,
            _cleanup: crate::scratch_cleanup::ScratchCleanup(root),
        }
    }

    /// A store that owns agent identity, so creates, merges, retirements
    /// and session registrations take their real write paths.
    fn owning() -> Self {
        let f = Self::new();
        f.store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
        f
    }

    fn create(&self, id: &str) {
        self.store
            .with_principal("reserved:prefrontal")
            .agent_mutation_with_id(
                "agent.create",
                json!({"role":"assistant","name":format!("Agent {}", &id[id.len() - 4..]),"tag":"test","request_key":format!("create-{id}")}),
                100,
                Some(id),
            )
            .unwrap();
    }

    fn merge(&self, id: &str, into: &str) {
        self.store
            .agent_mutation(
                "agent.merge",
                json!({"agent_id":id,"into_agent_id":into,"request_key":format!("merge-{id}")}),
                200,
            )
            .unwrap();
    }

    fn retire(&self, id: &str) {
        self.store
            .agent_mutation(
                "agent.dispose",
                json!({"agent_id":id,"request_key":format!("dispose-{id}")}),
                300,
            )
            .unwrap();
    }

    /// Register a chat the way the orchestrator does. The harness doubles as
    /// the runner so one session id can be held under several harnesses.
    fn register(&self, agent_id: &str, harness: &str, session: &str) {
        let session_ref = format!("{harness}-{session}");
        self.store
            .register_session(&SessionRegistration {
                agent_id,
                ref_kind: &format!("{harness}-session"),
                session_ref: &session_ref,
                harness,
                session_id: session,
                project_root: Some("/project"),
                registered_by: "orchestrator",
                runner: Some(harness),
                role: None,
                network: None,
                now_ms: 150,
            })
            .unwrap();
    }

    fn page(&self, after: Option<&RetiredChatCursor>, limit: usize) -> RetiredChatPage {
        self.store.agent_retired_chats(after, limit).unwrap()
    }

    /// `(retired_agent_id, agent_id, harness, session)` of every listed chat.
    fn listed(&self) -> Vec<Listed> {
        self.page(None, 500)
            .chats
            .into_iter()
            .map(|chat| {
                assert_eq!(chat.opened_here, chat.session.is_some());
                (
                    chat.retired_agent_id,
                    chat.agent_id,
                    chat.harness,
                    chat.session,
                )
            })
            .collect()
    }
}

type Listed = (String, String, Option<String>, Option<String>);

fn row(retired: &str, agent: &str, harness: &str, session: &str) -> Listed {
    (
        retired.into(),
        agent.into(),
        Some(harness.into()),
        Some(session.into()),
    )
}

const A: &str = "agent_00000000000000a1";
const B: &str = "agent_00000000000000b1";
const C: &str = "agent_00000000000000c1";
const D: &str = "agent_00000000000000d1";
const E: &str = "agent_00000000000000e1";
const LIVE: &str = "agent_00000000000000f1";

#[test]
fn a_directly_retired_agent_lists_every_chat_under_itself() {
    let f = Fixture::owning();
    f.create(A);
    f.register(A, "opencode", "s2");
    f.register(A, "opencode", "s1");
    assert!(
        f.listed().is_empty(),
        "a live agent's chats are not retired"
    );
    f.retire(A);
    assert_eq!(
        f.listed(),
        [row(A, A, "opencode", "s1"), row(A, A, "opencode", "s2")]
    );
    let page = f.page(None, 500);
    assert!(!page.on_hub);
    assert_eq!(page.next, None);
    assert_eq!(
        serde_json::to_value(&page.chats[0]).unwrap(),
        json!({"retired_agent_id":A,"agent_id":A,"opened_here":true,"harness":"opencode","session":"s1",
            "ref_kind":"opencode-session","ref":"opencode-s1","also_held_by":[]})
    );
}

#[test]
fn one_merge_lists_the_merged_agents_chat_under_the_retired_survivor() {
    let f = Fixture::owning();
    f.create(A);
    f.create(B);
    f.register(B, "opencode", "s1");
    f.merge(B, A);
    assert!(f.listed().is_empty(), "the survivor is still live");
    f.retire(A);
    assert_eq!(f.listed(), [row(A, B, "opencode", "s1")]);
}

#[test]
fn a_chain_of_two_merges_ends_at_the_retired_agent() {
    let f = Fixture::owning();
    for id in [A, B, C] {
        f.create(id);
    }
    f.register(C, "opencode", "s1");
    f.register(B, "opencode", "s2");
    f.merge(C, B);
    f.merge(B, A);
    f.retire(A);
    assert_eq!(
        f.listed(),
        [row(A, C, "opencode", "s1"), row(A, B, "opencode", "s2")]
    );
}

#[test]
fn a_chain_ending_at_a_live_agent_is_left_out() {
    let f = Fixture::owning();
    for id in [B, C, LIVE] {
        f.create(id);
    }
    f.register(C, "opencode", "s1");
    f.merge(C, B);
    f.merge(B, LIVE);
    assert!(f.listed().is_empty());
}

#[test]
fn a_merge_cycle_terminates_and_is_left_out() {
    let f = Fixture::owning();
    for id in [A, B, C] {
        f.create(id);
    }
    f.register(A, "opencode", "s1");
    f.register(C, "opencode", "s2");
    f.retire(C);
    // No write path can merge two agents into each other; only a corrupt or
    // hand-edited store holds a cycle, so it is written directly.
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute_batch(&format!(
                "UPDATE agent SET terminal_reason='merged',terminal_at_ms=1,merged_into='{B}' WHERE agent_id='{A}';
                 UPDATE agent SET terminal_reason='merged',terminal_at_ms=1,merged_into='{A}' WHERE agent_id='{B}';"
            ))
        })
        .unwrap();
    assert_eq!(f.listed(), [row(C, C, "opencode", "s2")]);
}

#[test]
fn a_binding_without_a_host_session_is_listed_as_not_opened_here() {
    let f = Fixture::owning();
    f.create(A);
    f.register(A, "opencode", "s1");
    f.store
        .db
        .with_conn_fenced(|tx| {
            // A binding carried in by a move from another computer and never
            // opened here. No write path outside a move creates one.
            tx.execute(
                "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms)
                 VALUES('opencode-session','moved-in',?1,NULL,NULL,'','move',100)",
                [A],
            )
        })
        .unwrap();
    f.retire(A);
    assert_eq!(
        f.listed(),
        [
            (A.to_string(), A.to_string(), None, None),
            row(A, A, "opencode", "s1"),
        ]
    );
    assert_eq!(
        serde_json::to_value(&f.page(None, 500).chats[0]).unwrap(),
        json!({"retired_agent_id":A,"agent_id":A,"opened_here":false,"harness":null,"session":null,
            "ref_kind":"opencode-session","ref":"moved-in","also_held_by":[]})
    );
}

#[test]
fn chain_ends_follow_merges_and_stop_at_cycles_live_and_unknown_agents() {
    let terminal: HashMap<String, (String, Option<String>)> = [
        ("r", ("retired", None)),
        ("m1", ("merged", Some("r"))),
        ("m2", ("merged", Some("m1"))),
        ("live", ("merged", Some("x-live"))),
        ("c1", ("merged", Some("c2"))),
        ("c2", ("merged", Some("c1"))),
        ("tail", ("merged", Some("c1"))),
    ]
    .into_iter()
    .map(|(id, (reason, into))| (id.into(), (reason.into(), into.map(str::to_owned))))
    .collect();
    let mut ends: Vec<_> = chain_ends(&terminal).into_iter().collect();
    ends.sort();
    assert_eq!(
        ends,
        [
            ("m1".to_string(), "r".to_string()),
            ("m2".into(), "r".into()),
            ("r".into(), "r".into()),
        ]
    );
}

#[test]
fn also_held_by_lists_other_holders_outside_the_retired_chain_only() {
    let f = Fixture::owning();
    for id in [A, B, D, E, LIVE] {
        f.create(id);
    }
    // The same host session id under several harnesses.
    f.register(A, "opencode", "shared");
    f.register(B, "claude", "shared");
    f.register(LIVE, "pi", "shared");
    f.register(D, "codex", "shared");
    f.merge(B, A);
    f.retire(A);
    f.merge(D, E);
    f.retire(E);
    let chats = f.page(None, 500).chats;
    let held: Vec<_> = chats
        .iter()
        .map(|chat| {
            (
                chat.agent_id.as_str(),
                chat.also_held_by
                    .iter()
                    .map(|holder| (holder.agent_id.as_str(), holder.harness.as_str()))
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    // A and B share one retired chain, so neither names the other. The live
    // agent and the agent of a different retired chain are both listed.
    assert_eq!(
        held,
        [
            (B, vec![(D, "codex"), (LIVE, "pi")]),
            (A, vec![(D, "codex"), (LIVE, "pi")]),
            (D, vec![(A, "opencode"), (B, "claude"), (LIVE, "pi")]),
        ]
    );
}

#[test]
fn pages_follow_the_sort_key_and_a_cursor_survives_inserts() {
    const EARLY: &str = "agent_0000000000000001";
    let f = Fixture::owning();
    for id in [EARLY, A, B] {
        f.create(id);
    }
    for session in ["s1", "s2", "s3"] {
        f.register(A, "opencode", session);
    }
    f.register(A, "claude", "s9");
    f.register(EARLY, "opencode", "e0");
    f.register(B, "opencode", "b0");
    f.retire(A);
    let first = f.page(None, 2);
    assert_eq!(
        first
            .chats
            .iter()
            .map(|chat| (chat.ref_kind.as_str(), chat.session_ref.as_str()))
            .collect::<Vec<_>>(),
        [
            ("claude-session", "claude-s9"),
            ("opencode-session", "opencode-s1")
        ]
    );
    let cursor = first.next.clone().unwrap();
    assert_eq!(
        cursor,
        RetiredChatCursor {
            retired_agent_id: A.into(),
            ref_kind: "opencode-session".into(),
            session_ref: "opencode-s1".into(),
        }
    );
    // Retiring EARLY adds a chat that sorts before the cursor and retiring B
    // one that sorts after it. The next page continues where the first
    // stopped: it skips the earlier insert and picks up the later one.
    f.retire(EARLY);
    f.retire(B);
    let second = f.page(Some(&cursor), 3);
    assert_eq!(
        second
            .chats
            .iter()
            .map(|chat| (
                chat.retired_agent_id.as_str(),
                chat.session.as_deref().unwrap()
            ))
            .collect::<Vec<_>>(),
        [(A, "s2"), (A, "s3"), (B, "b0")]
    );
    assert_eq!(second.next, None);
    assert_eq!(f.page(None, 500).chats[0].retired_agent_id, EARLY);
}

#[test]
fn on_hub_reports_an_installed_hub_log() {
    let f = Fixture::new();
    assert!(!f.page(None, 10).on_hub);
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE identity_log_state SET hub_log_base=0 WHERE id=1",
                [],
            )
        })
        .unwrap();
    assert!(f.page(None, 10).on_hub);
}

#[test]
fn session_id_index_migration_upgrades_a_store_at_the_previous_schema() {
    let index_migration = MIGRATIONS
        .iter()
        .position(|migration| migration.statements == V35_SESSION_ID_INDEX)
        .unwrap();
    let f = Fixture::with_migrations(&MIGRATIONS[..index_migration]);
    let index_exists = |store: &RegistryStore| -> bool {
        store
            .read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='session_binding_session_id')",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    assert!(!index_exists(&f.store));
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms)
                 VALUES('opencode-session','r1',?1,'opencode','s1','','orchestrator',100)",
                params![A],
            )
        })
        .unwrap();
    // Reopen the same file with this binary's full chain.
    let Fixture {
        store,
        descriptor,
        _cleanup,
    } = f;
    drop(store);
    let store = RegistryStore::open(&descriptor).unwrap();
    assert!(index_exists(&store));
    let plan = store
        .read(|conn| {
            let mut statement = conn.prepare(
                "EXPLAIN QUERY PLAN SELECT agent_id, harness FROM session_binding
                 WHERE session_id = 's1' AND harness IS NOT NULL AND harness IS NOT 'x'",
            )?;
            let rows = statement.query_map([], |row| row.get::<_, String>(3))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?.join("\n"))
        })
        .unwrap();
    assert!(plan.contains("session_binding_session_id"), "{plan}");
    let kept: i64 = store
        .read(|conn| conn.query_row("SELECT COUNT(*) FROM session_binding", [], |r| r.get(0)))
        .unwrap();
    assert_eq!(kept, 1);
}
