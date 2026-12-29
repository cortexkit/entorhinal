use super::*;
use crate::session_move::archive_tests::row;
use entorhinal_core::{
    computer_replacement::{IncomingReplacement, ReplacementState},
    move_store::{MoveKind, MoveSide},
};

const DESTINATION: &str = "agent_0000000000000043";

fn returning(code: &'static str) -> Fixture {
    let f = Fixture::new("residence-reclaim", code);
    f.backend.applied.store(2, Ordering::Relaxed);
    f.backend.writer_episode.store(2, Ordering::Relaxed);
    let store = f.residence.sql.test_store();
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    create(&store, AGENT);
    cache(&f, json!(Record::new(A, 0, 1, false)));
    f
}

fn create(store: &RegistryStore, agent: &str) {
    store
        .with_principal("test")
        .agent_mutation_with_id(
            "agent.create",
            json!({"role":"assistant","tag":"test","name":agent,"request_key":agent}),
            1_000,
            Some(agent),
        )
        .unwrap();
}

fn cache(f: &Fixture, body: Value) {
    f.residence
        .sql
        .test_store()
        .record_hub_kv(
            &key(AGENT),
            7,
            Some((b"observed claim", Some(&body))),
            1_000,
        )
        .unwrap();
    let mut watched = f.residence.watched.write().unwrap();
    watched.initial = true;
    watched.revisions.insert(key(AGENT), 7);
}

async fn assert_no_reclaim(f: &Fixture, case: &str) {
    assert!(
        !f.residence.recover_stale_episode_claims().await.unwrap(),
        "{case}"
    );
    assert_eq!(f.backend.writes.load(Ordering::Relaxed), 0, "{case}");
}

#[tokio::test]
async fn hub_residence_reclaim_excludes_other_holder_archive_and_current_episode() {
    let f = returning("unexpected_write");
    f.backend.peer_episode_closed.store(true, Ordering::Relaxed);
    assert!(f.backend.episode_closed(B, 0, 2));
    for (case, body) in [
        ("closed peer", json!(Record::new(B, 0, 1, false))),
        (
            "archived",
            json!({"v":1,"holder":{"kind":"archive","archive_id":"de".repeat(16)},"holder_ep":0,"gen":2,"writer":A,"forced":false}),
        ),
        ("current episode", json!(Record::new(A, 2, 1, false))),
    ] {
        cache(&f, body);
        assert_no_reclaim(&f, case).await;
    }
}

#[tokio::test]
async fn hub_residence_reclaim_excludes_retired_and_merged_agents() {
    for (op, params) in [
        (
            "agent.dispose",
            json!({"agent_id":AGENT,"request_key":"retire"}),
        ),
        (
            "agent.merge",
            json!({"agent_id":AGENT,"into_agent_id":DESTINATION,"request_key":"merge"}),
        ),
    ] {
        let f = returning("unexpected_write");
        let store = f.residence.sql.test_store();
        create(&store, DESTINATION);
        store
            .with_principal("test")
            .agent_mutation(op, params, 2_000)
            .unwrap();
        assert!(store.agent_row(AGENT).unwrap().unwrap().gone().is_some());
        assert_no_reclaim(&f, op).await;
    }
}

#[tokio::test]
async fn hub_residence_reclaim_excludes_agents_with_open_move_archive_or_restore() {
    for kind in [None, Some(MoveKind::Archive), Some(MoveKind::Restore)] {
        let f = returning("unexpected_write");
        let side = if kind == Some(MoveKind::Restore) {
            MoveSide::Receiver
        } else {
            MoveSide::Source
        };
        let mut checkpoint = row(&"de".repeat(16), side, kind, json!({}));
        checkpoint.agent_id = AGENT.into();
        let store = f.residence.sql.test_store();
        store.insert_agent_move(&checkpoint).unwrap();
        assert_eq!(store.list_open_agent_moves().unwrap().len(), 1);
        assert_no_reclaim(&f, &format!("{kind:?}")).await;
    }
}

#[tokio::test]
async fn hub_residence_reclaim_respects_store_and_health_fences() {
    let f = returning("unexpected_write");
    let store = f.residence.sql.test_store();
    assert!(store
        .begin_hub_join("hub", "fleet", "old-fleet", &json!({}))
        .unwrap());
    assert_no_reclaim(&f, "pending join").await;

    let f = returning("unexpected_write");
    let store = f.residence.sql.test_store();
    store
        .apply_entry("fixture.hold", "{}", "test", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET hub_move_hold_until_ms=1000000 WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_no_reclaim(&f, "active hub move hold").await;

    let f = returning("unexpected_write");
    let store = f.residence.sql.test_store();
    store
        .record_replacement_notice(Some(IncomingReplacement {
            id: "fixture-replacement".into(),
            by: Some(B.into()),
            at_ms: 2_000,
            state: ReplacementState::Replaced,
            same_key: false,
        }))
        .unwrap();
    assert!(!f.residence.health.replacement.is_active());
    assert_no_reclaim(&f, "store replacement fence before health observes it").await;

    let f = returning("unexpected_write");
    f.residence
        .health
        .replacement
        .set(store.active_replacement().as_ref());
    assert_no_reclaim(&f, "health replacement fence").await;
}

#[tokio::test]
async fn hub_residence_reclaim_requires_closed_episode_and_fresh_claim() {
    let f = returning("unexpected_write");
    f.backend.applied.store(1, Ordering::Relaxed);
    assert_no_reclaim(&f, "previous episode still open").await;

    f.backend.applied.store(2, Ordering::Relaxed);
    f.residence.watched.write().unwrap().held.insert(key(AGENT));
    assert_no_reclaim(&f, "watch holds a residence delivery").await;
}

#[test]
fn hub_store_residence_rows_are_sorted_and_omit_non_claims_and_refusals() {
    let f = returning("unexpected_write");
    let store = f.residence.sql.test_store();
    let body = json!(Record::new(A, 0, 1, false));
    let entry = Some((b"observed claim".as_slice(), Some(&body)));
    store
        .record_hub_kv(&key("agent_0000000000000041"), 8, entry, 1_000)
        .unwrap();
    store
        .record_hub_kv("node.fixture", 9, entry, 1_000)
        .unwrap();
    store
        .record_hub_kv(
            &key("agent_0000000000000044"),
            10,
            Some((b"DEL", None)),
            1_000,
        )
        .unwrap();
    let refused = key("agent_0000000000000045");
    store.record_hub_kv(&refused, 11, entry, 1_000).unwrap();
    store.record_hub_kv(&refused, 12, None, 1_000).unwrap();

    let rows = store.hub_kv_residence_rows().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, "agent_0000000000000041");
    assert_eq!(rows[0].1.revision, 8);
    assert_eq!(rows[1], (AGENT.into(), f.cached_residence()));
}

#[tokio::test]
async fn hub_residence_reclaim_retries_transient_errors_but_not_cas_conflicts() {
    for (code, retry) in [
        ("hub_unavailable", true),
        ("hub_write_unsettled", true),
        ("revision_moved", false),
        ("hub_write_superseded", false),
        ("kv_history_unavailable", false),
    ] {
        let f = returning(code);
        assert_eq!(
            f.residence.recover_stale_episode_claims().await.unwrap(),
            retry,
            "{code}"
        );
        assert_eq!(f.backend.writes.load(Ordering::Relaxed), 1, "{code}");
    }
}

#[tokio::test(start_paused = true)]
async fn hub_residence_reclaim_backoff_doubles_caps_and_resets_on_wake() {
    let f = returning("hub_unavailable");
    let (send, mut receives) = tokio::sync::mpsc::unbounded_channel();
    *f.backend.reclaim_sends.lock().unwrap() = Some(send);
    let recovery = tokio::spawn(f.residence.clone().recover());

    async fn next(receives: &mut tokio::sync::mpsc::UnboundedReceiver<Instant>) -> Instant {
        tokio::time::timeout(Duration::from_secs(35), receives.recv())
            .await
            .expect("expected another reclaim attempt")
            .unwrap()
    }

    let mut previous = next(&mut receives).await;
    for delay in [1, 2, 4, 8, 16, 30, 30] {
        let current = next(&mut receives).await;
        assert_eq!(current - previous, Duration::from_secs(delay));
        previous = current;
    }

    f.residence.recovery_wake.notify_one();
    let woken = next(&mut receives).await;
    assert_eq!(woken, previous);
    assert_eq!(next(&mut receives).await - woken, Duration::from_secs(1));
    recovery.abort();
    assert!(recovery.await.unwrap_err().is_cancelled());
}
