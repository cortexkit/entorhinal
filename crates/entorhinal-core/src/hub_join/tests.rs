use super::JoinPlan;
use crate::{
    claim_cache::HubClaimContext, mutations::tests::Fixture, CreateWorkspaceRequest, RegistryError,
};
use serde_json::json;

#[test]
fn hub_join_history_reads_completed_rows_in_sequence_order() {
    let fixture = Fixture::new("hub-join-history");
    let store = &fixture.store;
    let first_hub = "ab".repeat(32);
    let second_hub = "cd".repeat(32);
    let changes = json!([
        {"kind":"project","old_id":"pj-0000000000000001","new_id":"pj-0000000000000002"}
    ]);
    store
        .db
        .with_conn_fenced(|conn| {
            // Sequence order must win even if the second join's clock is behind.
            conn.execute(
                "INSERT INTO hub_join_result VALUES(2,?1,'{}','[]',100)",
                [&second_hub],
            )?;
            conn.execute(
                "INSERT INTO hub_join_result VALUES(1,?1,'{}',?2,200)",
                [&first_hub, &changes.to_string()],
            )?;
            conn.execute(
                "INSERT INTO pending_join VALUES(1,?1,'new','old','{}',0)",
                ["ef".repeat(32)],
            )?;
            Ok(())
        })
        .unwrap();

    let joins = store.hub_join_history().unwrap();
    assert_eq!(joins.len(), 2);
    assert_eq!((joins[0].seq, joins[0].done_at_ms), (1, 200));
    assert_eq!(joins[0].hub_id, first_hub);
    assert_eq!(joins[0].id_changes, changes);
    assert_eq!((joins[1].seq, joins[1].done_at_ms), (2, 100));
    assert_eq!(joins[1].hub_id, second_hub);
    assert_eq!(joins[1].id_changes, json!([]));
}

#[test]
#[ignore = "audit: HJ-01"]
fn hub_join_apply_refuses_an_unsettled_old_residence_write() {
    let fixture = Fixture::new("hub-join-old-residence");
    let store = &fixture.store;
    store
        .db
        .with_conn_fenced(|conn| {
            conn.execute(
                "INSERT INTO hub_attempt(request_key,params_digest,key,expected,value,step)
                 VALUES('old-claim','digest','residence.agent',0,x'01','claim_take')",
                [],
            )?;
            conn.execute(
                "INSERT INTO hub_attempt_send(request_key,op_id,sent_at_ms,process)
                 VALUES('old-claim','sent-op',100,'test')",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    let outcome = store.begin_hub_join("target", "new", "old", &json!({}));
    assert!(
        matches!(outcome, Err(RegistryError::Domain { ref code, .. }) if code == "pending_writes"),
        "an unsettled old-hub residence write must block apply: {outcome:?}"
    );
    assert!(store.pending_hub_join().unwrap().is_none());
}

#[test]
#[ignore = "audit: HJ-02"]
fn hub_join_history_keeps_a_second_empty_join_to_the_same_hub() {
    let fixture = Fixture::new("hub-join-empty-history");
    let store = &fixture.store;
    store.record_empty_hub_join("hub-a", 100).unwrap();
    store.record_empty_hub_join("hub-b", 200).unwrap();
    store.record_empty_hub_join("hub-a", 300).unwrap();

    let history = store.hub_join_history().unwrap();
    let history: Vec<_> = history
        .iter()
        .map(|row| (row.hub_id.as_str(), row.done_at_ms))
        .collect();
    assert_eq!(history, [("hub-a", 100), ("hub-b", 200), ("hub-a", 300)]);
}

fn join_agent(fixture: &Fixture, name: &str, id: &str) {
    fixture
        .store
        .with_principal("test")
        .create_workspace_at(
            CreateWorkspaceRequest {
                workspace_id: "Work".into(),
                name: "Work".into(),
            },
            100,
        )
        .unwrap();
    fixture
        .store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    fixture
        .store
        .with_principal("test")
        .agent_mutation_with_id(
            "agent.create",
            json!({"name":name,"role":"workspace_head","workspace_id":"Work","tag":"fixture","request_key":"create"}),
            100,
            Some(id),
        )
        .unwrap();
}

#[test]
#[ignore = "audit: HJ-03"]
fn hub_join_plan_allows_returning_with_an_existing_agent_identity() {
    let old = Fixture::new("hub-join-original-fleet");
    let current = Fixture::new("hub-join-current-fleet");
    let agent = "agent_0000000000000001";
    // Both fleets know the same live identity after it was carried on the first join.
    join_agent(&old, "Robin", agent);
    join_agent(&current, "Robin", agent);

    let plan = JoinPlan::build(
        "hub-a",
        current.store.capture_hub_join(true).unwrap(),
        old.store.capture_hub_join(false).unwrap(),
        "box-a",
        "Workshop",
        200,
    )
    .unwrap_or_else(|error| panic!("a carried identity must be reconciled on return: {error}"));
    assert!(plan
        .writes
        .iter()
        .all(|write| write["op"] != "agent.create"));
}

#[test]
#[ignore = "audit: HJ-04"]
fn hub_join_plan_renames_a_collision_with_a_long_computer_name() {
    let local = Fixture::new("hub-join-long-computer-name");
    let target = Fixture::new("hub-join-name-collision");
    join_agent(&local, "Robin", "agent_0000000000000001");
    join_agent(&target, "Robin", "agent_0000000000000002");

    let plan = JoinPlan::build(
        "hub-b",
        local.store.capture_hub_join(true).unwrap(),
        target.store.capture_hub_join(false).unwrap(),
        "box-a",
        "Computer with a long display name",
        200,
    )
    .unwrap_or_else(|error| panic!("a computer name must not prevent a collision rename: {error}"));
    let renamed = plan.report["agents"][0]["renamed_to"].as_str().unwrap();
    assert_ne!(renamed, "Robin");
    assert!(crate::agent::normalize_agent_name(renamed).is_ok());
}

#[test]
#[ignore = "audit: HJ-06"]
fn hub_join_does_not_claim_an_agent_still_held_by_an_old_fleet_peer() {
    let local = Fixture::new("hub-join-agent-held-elsewhere");
    let target = Fixture::new("hub-join-no-matching-agent");
    let agent = "agent_0000000000000001";
    let joining_box = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let old_peer = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    join_agent(&local, "Robin", agent);
    local
        .store
        .record_hub_kv(
            &format!("residence.{agent}"),
            1,
            Some((b"verified", Some(&json!({"v":1,"gen":1,"holder":old_peer,"holder_ep":0,"writer":old_peer,"forced":false})))),
            100,
        )
        .unwrap();
    let location = local
        .store
        .hub_agent_where(
            agent,
            &HubClaimContext {
                local_box: joining_box,
                fresh: &|_, _| true,
                holder_current: &|holder, _, _| holder == old_peer,
                seed_expected: &|_| false,
            },
        )
        .unwrap();
    assert_eq!(location.status, "held_elsewhere");
    assert_eq!(location.holder_box.as_deref(), Some(old_peer));

    let plan = JoinPlan::build(
        "hub-b",
        local.store.capture_hub_join(true).unwrap(),
        target.store.capture_hub_join(false).unwrap(),
        joining_box,
        "Workshop",
        200,
    )
    .unwrap();
    assert!(
        !plan.claims.iter().any(|id| id == agent),
        "an agent that remains runnable in the old fleet would gain a second residence"
    );
}

// The join publishes the agent records it planned at review time. Another
// computer in the selected fleet can hire an agent with the same name in the
// same workspace after that review. The planned record must still be one that
// every fleet member can apply, or each member's log reader stops at it.
#[test]
#[ignore = "audit: HJ-07"]
fn hub_join_saved_agent_write_still_applies_after_the_fleet_claims_its_name() {
    let local = Fixture::new("hub-join-stale-plan-local");
    let target = Fixture::new("hub-join-stale-plan-target");
    join_agent(&local, "Robin", "agent_0000000000000001");
    join_agent(&target, "Sparrow", "agent_0000000000000002");

    let plan = JoinPlan::build(
        "hub-b",
        local.store.capture_hub_join(true).unwrap(),
        target.store.capture_hub_join(false).unwrap(),
        "box-a",
        "Workshop",
        200,
    )
    .unwrap();
    assert!(
        plan.report["agents"][0].get("renamed_to").is_none(),
        "the name was free at review time"
    );

    // After the review, a fleet computer hires its own Robin in Work.
    target
        .store
        .with_principal("test")
        .agent_mutation_with_id(
            "agent.create",
            json!({"name":"Robin","role":"workspace_head","workspace_id":"Work","tag":"fixture","request_key":"later"}),
            150,
            Some("agent_0000000000000003"),
        )
        .unwrap();

    // The apply step renumbers claims and appends the saved record as is.
    let saved = plan
        .writes
        .iter()
        .find(|write| write["op"] == "agent.create")
        .unwrap();
    let body = target.store.number_hub_join_claims(saved).unwrap();
    let entry = crate::remote_apply::RemoteEntry {
        position: 1,
        entry_id: "join-write".into(),
        author: "aa".repeat(16),
        signer: "test".into(),
        key_id: "key".into(),
        envelope_version: crate::remote_apply::ENVELOPE_VERSION,
        kind: "change".into(),
        entry: crate::shared_entry::canonical_bytes(&body),
    };
    let applied = target.store.apply_remote_entry(&entry, None);
    assert!(
        applied.is_ok(),
        "a fleet member cannot apply the join's saved agent record: {applied:?}"
    );
}
