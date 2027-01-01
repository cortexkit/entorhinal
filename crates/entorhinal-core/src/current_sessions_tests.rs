use super::*;
use crate::{claim_cache::HubClaimContext, mutations::tests::Fixture};
use rusqlite::params;
use serde_json::json;

const HERE: &str = "01010101010101010101010101010101";
const OTHER: &str = "02020202020202020202020202020202";

fn id(n: u8) -> String {
    format!("agent_{n:016x}")
}

fn fixture() -> Fixture {
    let f = Fixture::new("current-sessions");
    f.store
        .db
        .with_conn_fenced(|tx| {
            for n in 1..=12 {
                tx.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
                 VALUES(?1,?1,'test','assistant',1,1)",
                    [id(n)],
                )?;
            }
            Ok(())
        })
        .unwrap();
    f
}

#[test]
fn current_sessions_selects_head_before_visibility_and_ignores_wall_clock_order() {
    let f = fixture();
    f.store.db.with_conn_fenced(|tx| {
        for n in 1..=8 {
            let agent = id(n);
            if n != 8 {
                tx.execute(
                    "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,
                        registered_by,registered_at_ms,registration_revision,ended_at_ms)
                     VALUES('chat',?1,?1,'pi',?1,'','host',500,10,NULL)", [&agent],
                )?;
            }
            let latest = format!("new-{agent}");
            tx.execute(
                "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,
                    registered_by,registered_at_ms,registration_revision,held_on,role,ended_at_ms)
                 VALUES('chat',?1,?2,?3,?4,'','host',3,20,?5,?6,4)",
                params![latest, agent, (n != 5).then_some("pi"), (n != 6).then_some(&latest),
                    (n == 4).then_some(OTHER), if n >= 7 {"delegated"} else {"head"}],
            )?;
        }
        tx.execute("UPDATE agent SET terminal_reason='retired', terminal_at_ms=7 WHERE agent_id=?1", [id(2)])?;
        tx.execute("UPDATE agent SET terminal_reason='merged', terminal_at_ms=7, merged_into=?1 WHERE agent_id=?2", [id(1), id(3)])?;
        Ok(())
    }).unwrap();
    let rows = f.store.current_sessions(&AgentWhereSource::Local).unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.agent_id.clone())
            .collect::<Vec<_>>(),
        [id(1), id(7)]
    );
    assert_eq!(rows[0].session, format!("new-{}", id(1)));
    assert_eq!(rows[0].registered_at_ms, 3);
    assert_eq!(rows[0].ended_at_ms, Some(4));
    assert_eq!(rows[0].registration_revision, 20);
    assert_eq!(rows[1].session, id(7));
}

#[test]
fn current_sessions_uses_known_cached_residence_and_excludes_open_moves() {
    let f = fixture();
    f.store.db.with_conn_fenced(|tx| {
        for n in 1..=8 {
            tx.execute(
                "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms)
                 VALUES('chat',?1,?1,'pi',?1,'','host',1)", [id(n)],
            )?;
        }
        tx.execute(
            "INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms)
             VALUES('cut',?1,'source',?2,'preparing','{}',1,0,0,1,1)", [id(4), OTHER.into()],
        )?;
        Ok(())
    }).unwrap();
    for (n, holder) in [
        (1, json!(HERE)),
        (2, json!(OTHER)),
        (3, json!({"kind":"archive","archive_id":"ab".repeat(16)})),
        (4, json!(HERE)),
    ] {
        let body = json!({"holder":holder,"gen":1,"holder_ep":1});
        f.store
            .record_hub_kv(
                &format!("residence.{}", id(n)),
                1,
                Some((b"verified", Some(&body))),
                10,
            )
            .unwrap();
    }
    f.store
        .record_hub_kv(&format!("residence.{}", id(5)), 1, None, 10)
        .unwrap();
    f.store
        .hold_hub_kv(&format!("residence.{}", id(8)), 1)
        .unwrap();
    let unclaimed = id(6);
    let context = HubClaimContext {
        local_box: HERE,
        fresh: &|agent, _| agent == unclaimed,
        holder_current: &|_, _, _| true,
        seed_expected: &|_| false,
    };
    let rows = f
        .store
        .current_sessions(&AgentWhereSource::Hub(&context))
        .unwrap();
    // The local claim is stale but usable. The unclaimed Fonso's absence was
    // observed, unlike the unread and held-but-unverified claims.
    assert_eq!(
        rows.iter()
            .map(|row| row.agent_id.clone())
            .collect::<Vec<_>>(),
        [id(1), unclaimed]
    );
    assert!(f
        .store
        .current_sessions(&AgentWhereSource::HubStarting)
        .unwrap()
        .is_empty());
}
