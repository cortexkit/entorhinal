use super::*;
use rusqlite::params;
use serde_json::Value;

const AGENT: &str = "agent_0000000000000001";

fn review(local: &Fixture, target: &Fixture) -> Result<JoinPlan, RegistryError> {
    JoinPlan::build(
        "target",
        local.store.capture_hub_join(true).unwrap(),
        target.store.capture_hub_join(false).unwrap(),
        "box-a",
        "Workshop",
        200,
    )
}

fn log_place(local: &Fixture, snapshot: bool, writer: &str) {
    // Keep only the evidence the planner reads after log verification. In a
    // snapshot the agent appears in the shared entry, not in a separate create.
    local.store.db.with_conn_fenced(|tx| {
        let body = json!({"agent_id":AGENT});
        let (op, payload, entry) = if snapshot {
            ("shared.snapshot", json!({}), json!({"agents":[body]}))
        } else {
            ("agent.create", json!({"entry":body}), json!({}))
        };
        let seq = crate::mutations::append(tx, op, &payload, "log", None, 100, "direct")?;
        tx.execute("UPDATE registry_journal SET entry_id='fixture',log_position=1,entry=?1 WHERE seq=?2", params![entry.to_string().into_bytes(),seq])?;
        tx.execute("INSERT INTO hub_log_writer VALUES(1,'fixture',?1,1)", [writer])?;
        tx.execute("UPDATE identity_log_state SET last_applied_position=1 WHERE id=1", [])?;
        Ok(())
    }).unwrap();
}

fn placement(plan: &JoinPlan, side: &str, source: &str) -> Value {
    let rows = plan.report[side].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{}", plan.report);
    assert_eq!(rows[0]["agent_id"], AGENT);
    assert_eq!(rows[0]["place_from"], source);
    rows[0].clone()
}

#[test]
fn hub_join_places_snapshot_fonsos_by_local_chat_or_snapshot_writer() {
    let target = Fixture::new("snapshot-place-target");
    for (writer, registered_here, held_on, side, source) in [
        ("box-b", true, None, "agents", "chats"),
        ("box-a", false, None, "agents", "maker"),
        ("box-b", false, None, "staying", "maker"),
        ("box-b", true, Some("box-b"), "staying", "maker"),
    ] {
        let local = Fixture::new("snapshot-place-local");
        join_agent(&local, "Robin", AGENT);
        log_place(&local, true, writer);
        local.store.db.with_conn_fenced(|tx| tx.execute(
            "INSERT INTO session_binding(ref_kind,ref,agent_id,project_root,registered_by,registered_at_ms,registered_here,held_on)
             VALUES('chat','local-chat',?1,'','host',100,?2,?3)",
            params![AGENT,registered_here,held_on],
        )).unwrap();
        let plan = review(&local, &target).unwrap();
        let item = placement(&plan, side, source);
        if side == "staying" {
            assert_eq!(item["holder"], writer);
        } else {
            assert_eq!(plan.claims, [AGENT]);
        }
    }
}

#[test]
fn hub_join_prefers_latest_finished_move_to_maker() {
    let local = Fixture::new("move-place-local");
    let target = Fixture::new("move-place-target");
    join_agent(&local, "Robin", AGENT);
    log_place(&local, false, "box-c");
    for (n, side, step, expected) in [
        (1, "receiver", "done", "agents"),
        (2, "source", "released", "staying"),
        (3, "receiver", "done", "agents"),
        (4, "source", "aborted", "agents"),
        (5, "source", "taken_over", "staying"),
    ] {
        local.store.db.with_conn_fenced(|tx| tx.execute(
            "INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms)
             VALUES(?1,?2,?3,'box-b',?4,'{}',1,0,0,?5,?5)",
             params![format!("cut-{n}"),AGENT,side,step,n],
        )).unwrap();
        let plan = review(&local, &target).unwrap();
        let item = placement(&plan, expected, "move");
        if expected == "staying" {
            assert_eq!(item["holder"], "box-b");
            assert!(plan.claims.is_empty());
        } else {
            assert_eq!(plan.claims, [AGENT]);
        }
    }
}

#[test]
fn hub_join_inferred_here_returns_to_existing_fonso_without_replacing_its_row() {
    let local = Fixture::new("return-place-local");
    let target = Fixture::new("return-place-target");
    join_agent(&local, "Robin", AGENT);
    join_agent(&target, "Renamed", AGENT);
    log_place(&local, false, "box-a");
    let plan = review(&local, &target).unwrap();
    let item = placement(&plan, "agents", "maker");
    assert_eq!(item["name"], "Renamed");
    assert_eq!(item["returning"], true);
    assert!(plan.writes.iter().all(|write| write["agent_id"] != AGENT));
}
