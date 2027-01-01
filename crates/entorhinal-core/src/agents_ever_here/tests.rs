use super::*;
use crate::mutations::tests::Fixture;
use serde_json::{json, Value};

const HERE: &str = "11111111111111111111111111111111";
const PEER: &str = "22222222222222222222222222222222";
const A: &str = "agent_0000000000000001";
const B: &str = "agent_0000000000000002";

fn fixture() -> Fixture {
    let f = Fixture::new("agents-ever-here");
    f.store.check_store_origin(Some(HERE), 1).unwrap();
    f.store
        .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
        .unwrap();
    f
}

fn create(store: &RegistryStore, id: &str, name: &str) {
    store
        .with_principal("reserved:prefrontal")
        .agent_mutation_with_id(
            "agent.create",
            json!({"name":name,"role":"assistant","tag":"assistant","request_key":id}),
            10,
            Some(id),
        )
        .unwrap();
}

fn remote_identity(store: &RegistryStore, id: &str, name: &str) {
    create(store, id, name);
    mark_received(store, id);
}

fn mark_received(store: &RegistryStore, id: &str) {
    store.db.with_conn_fenced(|tx| {
        tx.execute("UPDATE registry_journal SET origin='log' WHERE op='agent.create' AND json_extract(payload_json,'$.entry.agent_id')=?1", [id])?;
        tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=0", [])?;
        Ok(())
    }).unwrap();
}

fn claim(store: &RegistryStore, id: &str, holder: Value, writer: &str, generation: i64) {
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT OR REPLACE INTO hub_kv_cache VALUES(?1,1,1,X'01',?2,10,0)",
                params![
                    format!("residence.{id}"),
                    json!({"holder":holder,"writer":writer,"gen":generation}).to_string()
                ],
            )?;
            Ok(())
        })
        .unwrap();
}

fn assert_history(store: &RegistryStore, expected: bool) {
    assert_eq!(store.agents_ever_here(Some(HERE)).unwrap(), expected);
}

fn assert_unknown(store: &RegistryStore) {
    assert!(
        matches!(store.agents_ever_here(Some(HERE)), Err(RegistryError::Domain { code, .. }) if code == "residence_history_unknown")
    );
}

#[test]
fn agents_ever_here_empty_live_and_retired() {
    let f = fixture();
    assert_history(&f.store, false);
    create(&f.store, A, "Ada");
    assert_history(&f.store, true);
    f.store
        .with_principal("reserved:prefrontal")
        .agent_mutation(
            "agent.dispose",
            json!({"agent_id":A,"request_key":"retire"}),
            20,
        )
        .unwrap();
    assert_history(&f.store, true);
}

#[test]
fn agents_ever_here_counts_a_merged_source_but_not_its_foreign_target() {
    let f = fixture();
    create(&f.store, A, "Ada");
    create(&f.store, B, "Bea");
    f.store
        .with_principal("reserved:prefrontal")
        .agent_mutation(
            "agent.merge",
            json!({"agent_id":A,"into_agent_id":B,"request_key":"merge"}),
            20,
        )
        .unwrap();
    mark_received(&f.store, B);
    claim(&f.store, B, json!(PEER), PEER, 1);
    assert_history(&f.store, true);
}

#[test]
fn agents_ever_here_foreign_or_unproven_claims_do_not_count() {
    let f = fixture();
    remote_identity(&f.store, A, "Ada");
    assert_unknown(&f.store);
    claim(&f.store, A, json!(PEER), PEER, 1);
    assert_history(&f.store, false);
    claim(&f.store, A, json!(PEER), PEER, 2);
    assert_unknown(&f.store);
    claim(&f.store, A, json!(HERE), HERE, 2);
    assert_history(&f.store, true);
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE hub_kv_cache SET revision=2,integrity_failed=1", [])?;
            Ok(())
        })
        .unwrap();
    assert_unknown(&f.store);
    claim(&f.store, B, json!(HERE), HERE, 2);
    assert_history(&f.store, true);
}

#[test]
fn agents_ever_here_archive_and_move_checkpoints() {
    let f = fixture();
    remote_identity(&f.store, A, "Ada");
    claim(
        &f.store,
        A,
        json!({"kind":"archive","archive_id":"archive"}),
        PEER,
        2,
    );
    assert_unknown(&f.store);
    claim(
        &f.store,
        A,
        json!({"kind":"archive","archive_id":"archive"}),
        HERE,
        2,
    );
    assert_history(&f.store, true);
    claim(&f.store, A, json!(PEER), PEER, 3);
    f.store.db.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms)
            VALUES('test',?1,'receiver',?2,'staged','[]',1,0,0,1,2)", params![A,PEER])?;
        Ok(())
    }).unwrap();
    assert_unknown(&f.store);
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE agent_move SET side='source',step='released'", [])?;
            Ok(())
        })
        .unwrap();
    assert_history(&f.store, true);
    f.store.db.with_conn_fenced(|tx| {
        tx.execute("UPDATE agent_move SET side='receiver',kind='restore',step='done',claim_landed_version=5", [])?;
        Ok(())
    }).unwrap();
    assert_history(&f.store, true);
}

#[test]
fn agents_ever_here_standalone_sessions_and_restore_are_local_evidence() {
    let f = fixture();
    remote_identity(&f.store, A, "Ada");
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='disabled',hub_log_base=NULL",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_history(&f.store, true);
    f.store.db.with_conn_fenced(|tx| {
        tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=0", [])?;
        tx.execute("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,held_on,role)
            VALUES('head','test',?1,'harness','s','', 'host',100,?2,'delegated')", params![A,HERE])?;
        Ok(())
    }).unwrap();
    assert_unknown(&f.store);
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE session_binding SET role='head',held_on=NULL,registered_here=0",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_unknown(&f.store);
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE session_binding SET registered_here=1", [])?;
            Ok(())
        })
        .unwrap();
    assert_history(&f.store, true);

    let restored = fixture();
    create(&restored.store, A, "Ada");
    restored
        .store
        .apply_replacement_restore(HERE, "restore-run", false, 20)
        .unwrap();
    restored.store.check_store_origin(Some(PEER), 30).unwrap();
    restored
        .store
        .with_principal("reserved:prefrontal")
        .agent_mutation(
            "agent.dispose",
            json!({"agent_id":A,"request_key":"retire-restored"}),
            40,
        )
        .unwrap();
    assert!(restored.store.agents_ever_here(Some(PEER)).unwrap());
}

#[test]
fn agents_ever_here_foreign_or_damaged_store_refuses() {
    let f = fixture();
    assert!(
        matches!(f.store.agents_ever_here(Some(PEER)), Err(RegistryError::Domain { code, .. }) if code == "store_from_another_machine")
    );
    f.store
        .db
        .with_conn_fenced(|tx| tx.execute_batch("DROP TABLE agent_move"))
        .unwrap();
    assert!(f.store.agents_ever_here(Some(HERE)).is_err());
}

#[test]
fn agents_ever_here_does_not_conflate_missing_identity_rows_with_a_new_store() {
    let f = fixture();
    remote_identity(&f.store, A, "Ada");
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute_batch("DELETE FROM agent_name_claim; DELETE FROM agent;")?;
            Ok(())
        })
        .unwrap();
    assert_unknown(&f.store);
}
