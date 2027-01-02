use super::JoinPlan;
use crate::{
    claim_cache::HubClaimContext, mutations::tests::Fixture, CreateWorkspaceRequest, RegistryError,
};
use serde_json::json;

mod package_losses;
mod placement;

#[test]
fn project_id_namespace_hub_join_refuses_new_project_rows_and_aliases() {
    for (local_id, fleet_id, alias) in [
        ("agent:atlas", None, None),
        ("agent:atlas", Some("pj-atlas"), None),
        ("pj-atlas", Some("agent:atlas"), None),
        ("pj-atlas", None, Some("agent:old-atlas")),
    ] {
        let local = Fixture::new("join-prefix-local");
        let fleet = Fixture::new("join-prefix-fleet");
        let seed = |f: &Fixture, id: &str| {
            f.store.db.with_conn_fenced(|tx| {
                tx.execute("INSERT INTO project(project_id,name,implicit,created_at,updated_at) VALUES(?1,'Atlas',0,1,1)", [id])?;
                tx.execute("INSERT INTO project_root_key(project_id,kind,root_key,created_at) VALUES(?1,'remote','owner/atlas',1)", [id])?;
                Ok(())
            }).unwrap();
        };
        seed(&local, local_id);
        if let Some(id) = fleet_id {
            seed(&fleet, id);
        }
        if let Some(alias) = alias {
            local
                .store
                .db
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "INSERT INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,1)",
                        [alias, local_id],
                    )
                })
                .unwrap();
        }
        let result = JoinPlan::build(
            "hub-a",
            local.store.capture_hub_join(true).unwrap(),
            fleet.store.capture_hub_join(false).unwrap(),
            "box-a",
            "Workshop",
            200,
        );
        assert!(
            matches!(&result, Err(RegistryError::Domain { code, .. }) if code == "reserved_project_id_namespace"),
            "join must refuse to publish these project IDs: {local_id}, {fleet_id:?}, {alias:?}"
        );
    }
}

#[test]
fn project_id_namespace_hub_join_refuses_a_saved_project_write_before_publish() {
    let f = Fixture::new("join-prefix-saved");
    let saved = json!({"op":"project.shared","tables":{"project":{"upsert":[{
        "project_id":"agent:atlas","name":"Atlas","implicit":0,"seed_identity":null,
        "created_at":10,"updated_at":10,"domain":null
    }],"delete":[]}}});
    let result = f.store.prepare_hub_join_record(0, &"ab".repeat(16), &saved);
    assert!(
        matches!(&result, Err(RegistryError::Domain { code, .. }) if code == "reserved_project_id_namespace"),
        "a saved record must be checked before a new publish attempt: {result:?}"
    );
}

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
                "INSERT INTO pending_join(id,hub_id,fleet_id,old_fleet_id,plan,step) VALUES(1,?1,'new','old','{}',0)",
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
fn hub_join_reset_clears_pending_install_proof() {
    let f = Fixture::new("join-pending-install-proof");
    let store = &f.store;
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO catalog_install_pending_proof VALUES(1,'@example/plugin','1.0.0','old-card')",
                [],
            )
        })
        .unwrap();
    assert!(store
        .begin_hub_join("target", "new", "old", &json!({}))
        .unwrap());
    store.reset_for_hub_join(0, 1).unwrap();
    let count: i64 = store
        .read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM catalog_install_pending_proof",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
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
fn hub_join_ignores_leases_and_notices_that_a_stop_interrupted() {
    let fixture = Fixture::new("hub-join-old-leases");
    let store = &fixture.store;
    store
        .db
        .with_conn_fenced(|conn| {
            for (step, key) in [
                ("role.renew", "role.connector_home"),
                ("role.acquire", "role.watch.github"),
                ("role.handback", "role.dreamer.global"),
                ("node.advertise", "node.box"),
                ("nodehold.publish", "nodehold.box"),
            ] {
                conn.execute(
                    "INSERT INTO hub_attempt(request_key,params_digest,key,expected,value,step)
                     VALUES(?1,'digest',?2,7,x'01',?1)",
                    [step, key],
                )?;
                conn.execute(
                    "INSERT INTO hub_attempt_send(request_key,op_id,sent_at_ms,process)
                     VALUES(?1,?1,100,'an earlier start')",
                    [step],
                )?;
            }
            Ok(())
        })
        .unwrap();

    store.require_hub_join_settled().unwrap();
    assert!(store
        .begin_hub_join("target", "new", "old", &json!({}))
        .unwrap());
    store.reset_for_hub_join(0, 1).unwrap();
    assert!(store.hub_attempt("role.renew").unwrap().is_none());
}

#[test]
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

/// Record the old fleet's verified residence for `agent` in the claim cache.
fn residence(fixture: &Fixture, agent: &str, revision: u64, body: serde_json::Value) {
    fixture
        .store
        .record_hub_kv(
            &format!("residence.{agent}"),
            revision,
            Some((b"verified", Some(&body))),
            100,
        )
        .unwrap();
}

/// The joining computer holds `agent` in the old fleet.
fn held_here(fixture: &Fixture, agent: &str) {
    residence(
        fixture,
        agent,
        1,
        json!({"v":1,"gen":1,"holder":"box-a","holder_ep":1,"writer":"box-a","forced":false}),
    );
}

#[test]
fn hub_join_plan_allows_returning_with_an_existing_agent_identity() {
    let old = Fixture::new("hub-join-original-fleet");
    let current = Fixture::new("hub-join-current-fleet");
    let agent = "agent_0000000000000001";
    // Both fleets know the same live identity after it was carried on the first join.
    join_agent(&old, "Robin", agent);
    join_agent(&current, "Robin", agent);
    held_here(&current, agent);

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
    // The returning agent is held here, so its residence is claimed again.
    assert_eq!(plan.claims, [agent]);
    assert_eq!(plan.report["agents"][0]["returning"], true);
}

#[test]
fn hub_join_plan_refuses_an_agent_retired_in_the_fleet() {
    let old = Fixture::new("hub-join-retired-original");
    let current = Fixture::new("hub-join-retired-current");
    let agent = "agent_0000000000000001";
    join_agent(&old, "Robin", agent);
    join_agent(&current, "Robin", agent);
    held_here(&current, agent);
    old.store
        .with_principal("test")
        .agent_mutation_with_id(
            "agent.dispose",
            json!({"agent_id":agent,"request_key":"retire"}),
            150,
            None,
        )
        .unwrap();
    let refused = JoinPlan::build(
        "hub-a",
        current.store.capture_hub_join(true).unwrap(),
        old.store.capture_hub_join(false).unwrap(),
        "box-a",
        "Workshop",
        200,
    );
    assert!(
        matches!(&refused, Err(RegistryError::Domain { code, .. }) if code == "join_agent_retired_in_fleet"),
        "{:?}",
        refused.err()
    );
}

#[test]
fn hub_join_plan_renames_a_collision_with_a_long_computer_name() {
    let local = Fixture::new("hub-join-long-computer-name");
    let target = Fixture::new("hub-join-name-collision");
    join_agent(&local, "Robin", "agent_0000000000000001");
    join_agent(&target, "Robin", "agent_0000000000000002");
    held_here(&local, "agent_0000000000000001");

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
    assert_eq!(renamed, "Robin-Computer with a lo");
    assert!(crate::agent::normalize_agent_name(renamed).is_ok());
}

#[test]
fn hub_join_rename_falls_back_to_a_number_when_no_machine_part_fits() {
    // Neither the whole machine name nor one character of it fits beside a
    // 24-character name, so the suffix is only a number.
    let long = "Robin with a long name x";
    let machine = "Computer with a long display name";
    let first = super::data::renamed(long, machine, |_| false).unwrap();
    assert_eq!(first.stored_name, "Robin with a long name-2");
    let next = super::data::renamed(long, machine, |name| name.ends_with("-2")).unwrap();
    assert_eq!(next.stored_name, "Robin with a long name-3");
}

#[test]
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
        "a Fonso that remains runnable in the old fleet would gain a second residence"
    );
    assert!(plan.writes.iter().all(|write| write["agent_id"] != agent));
    assert_eq!(
        plan.report["staying"],
        json!([{"agent_id":agent,"name":"Robin","holder":old_peer,"holder_name":null}])
    );
    assert_eq!(
        plan.report["residence"],
        json!({"revision":1,"read_at_ms":100})
    );
    assert_eq!(
        plan.report["summary"][0],
        "Sync this computer with your other computers? 1 Fonso stays where it is now."
    );
}

fn archived(writer: &str) -> serde_json::Value {
    json!({"v":1,"gen":2,"holder":{"kind":"archive","archive_id":"ab".repeat(16)},"holder_ep":0,"writer":writer,"forced":false})
}

fn refusal<T>(result: Result<T, RegistryError>) -> (String, String) {
    match result {
        Err(RegistryError::Domain { code, message, .. }) => (code, message),
        Err(error) => panic!("expected a join refusal, got {error}"),
        Ok(_) => panic!("expected a join refusal, got a plan"),
    }
}

#[test]
fn hub_join_carries_agents_held_here_and_refuses_archived_or_unknown_residence() {
    let local = Fixture::new("hub-join-residence-split");
    let target = Fixture::new("hub-join-residence-target");
    join_agent(&local, "Robin", "agent_0000000000000001");
    local
        .store
        .with_principal("test")
        .agent_mutation_with_id(
            "agent.create",
            json!({"name":"Sparrow","role":"workspace_head","workspace_id":"Work","tag":"fixture","request_key":"second"}),
            100,
            Some("agent_0000000000000002"),
        )
        .unwrap();
    held_here(&local, "agent_0000000000000001");
    let capture = || local.store.capture_hub_join(true).unwrap();
    let build = || {
        JoinPlan::build(
            "hub-b",
            capture(),
            target.store.capture_hub_join(false).unwrap(),
            "box-a",
            "Workshop",
            200,
        )
    };
    let refused = build();
    assert!(
        matches!(&refused, Err(RegistryError::Domain { code, message, detail: Some(detail) })
            if code == "join_residence_unknown"
                && message == "Nobody can say any more where \"Sparrow\" runs: this computer's former main computer can't be reached."
                && detail["fonsos"] == json!([{"agent_id":"agent_0000000000000002","name":"Sparrow"}])),
        "{:?}",
        refused.err()
    );
    // An agent this computer archived must be restored before the join.
    residence(&local, "agent_0000000000000002", 2, archived("box-a"));
    let expected = (
        "join_archived_agents_present".to_owned(),
        "Sparrow is archived on this computer. Restore Sparrow first, then sync.".to_owned(),
    );
    assert_eq!(refusal(build()), expected);
    let refused = capture().require_no_locally_archived_agents("box-a");
    assert!(
        matches!(&refused, Err(RegistryError::Domain { detail: Some(detail), .. })
        if detail == &json!({"agents":[{"agent_id":"agent_0000000000000002","name":"Sparrow"}]}))
    );
    assert_eq!(refusal(refused), expected);
    // One archived by another computer stays in the old fleet, as does one
    // that moved to another computer.
    for (revision, body) in [
        (3, archived("box-b")),
        (
            4,
            json!({"v":1,"gen":3,"holder":"box-b","holder_ep":1,"writer":"box-b","forced":false}),
        ),
    ] {
        residence(&local, "agent_0000000000000002", revision, body);
        capture()
            .require_no_locally_archived_agents("box-a")
            .unwrap();
        let plan = build().unwrap();
        assert_eq!(plan.claims, ["agent_0000000000000001"]);
        assert_eq!(
            plan.report["staying"],
            json!([{"agent_id":"agent_0000000000000002","name":"Sparrow","holder":"box-b","holder_name":null}])
        );
    }
    // Once restored here, it joins.
    residence(
        &local,
        "agent_0000000000000002",
        5,
        json!({"v":1,"gen":4,"holder":"box-a","holder_ep":1,"writer":"box-a","forced":false}),
    );
    let plan = build().unwrap();
    assert_eq!(
        plan.claims,
        ["agent_0000000000000001", "agent_0000000000000002"]
    );
    assert_eq!(plan.report["staying"], json!([]));
}

#[test]
fn hub_join_archive_refusals_name_every_agent_in_name_order() {
    let local = Fixture::new("hub-join-archived-names");
    let target = Fixture::new("hub-join-archived-names-target");
    // Creation order, id order and name order all differ.
    join_agent(&local, "Wren", "agent_0000000000000001");
    let hire = |name: &str, id: &str| {
        local
            .store
            .with_principal("test")
            .agent_mutation_with_id(
                "agent.create",
                json!({"name":name,"role":"workspace_head","workspace_id":"Work","tag":"fixture","request_key":id}),
                100,
                Some(id),
            )
            .unwrap();
    };
    hire("Robin", "agent_0000000000000003");
    hire("Sparrow", "agent_0000000000000002");
    let agents = [
        "agent_0000000000000001",
        "agent_0000000000000002",
        "agent_0000000000000003",
    ];
    for agent in agents {
        held_here(&local, agent);
    }
    let build = || {
        JoinPlan::build(
            "hub-b",
            local.store.capture_hub_join(true).unwrap(),
            target.store.capture_hub_join(false).unwrap(),
            "box-a",
            "Workshop",
            200,
        )
    };
    let plan = build().unwrap();
    let in_fleet = |agents: &[&str]| {
        let agents: Vec<_> = agents.iter().map(|id| id.to_string()).collect();
        refusal::<()>(Err(plan.archived_in_fleet(&agents)))
    };
    for (agents, message) in [
        (
            &agents[..1],
            "Wren is archived on the computers you want to sync with. Restore Wren on one of them first, then sync.",
        ),
        (
            &agents[..2],
            "Sparrow and Wren are archived on the computers you want to sync with. Restore them on one of those computers first, then sync.",
        ),
        (
            &agents[..],
            "Robin, Sparrow, and Wren are archived on the computers you want to sync with. Restore them on one of those computers first, then sync.",
        ),
    ] {
        assert_eq!(
            in_fleet(agents),
            ("join_agent_archived_in_fleet".to_owned(), message.to_owned())
        );
    }
    // An agent missing from the report is named by its id.
    assert!(in_fleet(&["agent_0000000000000009"])
        .1
        .starts_with("agent_0000000000000009 is archived"));

    for (agent, message) in [
        (
            agents[0],
            "Wren is archived on this computer. Restore Wren first, then sync.",
        ),
        (
            agents[1],
            "Sparrow and Wren are archived on this computer. Restore them first, then sync.",
        ),
        (
            agents[2],
            "Robin, Sparrow, and Wren are archived on this computer. Restore them first, then sync.",
        ),
    ] {
        residence(&local, agent, 2, archived("box-a"));
        assert_eq!(
            refusal(build()),
            ("join_archived_agents_present".to_owned(), message.to_owned())
        );
    }
}

// The join publishes the agent records it planned at review time. Another
// computer in the selected fleet can hire an agent with the same name in the
// same workspace after that review. The planned record must still be one that
// every fleet member can apply, or each member's log reader stops at it.
#[test]
fn hub_join_saved_agent_write_still_applies_after_the_fleet_claims_its_name() {
    let local = Fixture::new("hub-join-stale-plan-local");
    let target = Fixture::new("hub-join-stale-plan-target");
    join_agent(&local, "Robin", "agent_0000000000000001");
    join_agent(&target, "Sparrow", "agent_0000000000000002");
    held_here(&local, "agent_0000000000000001");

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

    // The apply step prepares the saved record against the caught-up store
    // before publishing it, as the pending join's checkpoint for that write.
    let index = plan
        .writes
        .iter()
        .position(|write| write["op"] == "agent.create")
        .unwrap();
    let step = index as i64 + 3;
    let saved = plan.writes[index].clone();
    let author = "aa".repeat(16);
    target
        .store
        .begin_hub_join("hub-b", "new", "old", &json!(plan))
        .unwrap();
    target
        .store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE pending_join SET step=?1", [step])?;
            Ok(())
        })
        .unwrap();
    let body = target
        .store
        .prepare_hub_join_record(step, &author, &saved)
        .unwrap();
    let entry = crate::remote_apply::RemoteEntry {
        position: 1,
        entry_id: "join-write".into(),
        author,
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
    // The new name is saved with the pending join, so the join's result and a
    // resumed apply both use it.
    let pending = target.store.pending_hub_join().unwrap().unwrap();
    assert_eq!(body["row"]["name"], "Robin-Workshop");
    assert_eq!(pending.plan["writes"][index], body);
    assert_eq!(
        pending.plan["id_changes"],
        json!([{"kind":"agent_name","agent_id":"agent_0000000000000001","old_name":"Robin","new_name":"Robin-Workshop"}])
    );
    assert_eq!(
        pending.plan["report"]["agents"][0]["renamed_to"],
        "Robin-Workshop"
    );
}

#[test]
fn hub_join_refuses_a_saved_record_the_fleet_would_not_apply() {
    let local = Fixture::new("hub-join-unappliable-local");
    let target = Fixture::new("hub-join-unappliable-target");
    join_agent(&local, "Robin", "agent_0000000000000001");
    join_agent(&target, "Sparrow", "agent_0000000000000002");
    held_here(&local, "agent_0000000000000001");
    let plan = JoinPlan::build(
        "hub-b",
        local.store.capture_hub_join(true).unwrap(),
        target.store.capture_hub_join(false).unwrap(),
        "box-a",
        "Workshop",
        200,
    )
    .unwrap();
    // A record naming a supervisor the fleet does not know fails every
    // member's foreign key check.
    let mut saved = plan
        .writes
        .iter()
        .find(|write| write["op"] == "agent.create")
        .unwrap()
        .clone();
    saved["row"]["supervisor_agent_id"] = "agent_00000000000000ff".into();
    let before = target.store.generation().unwrap();
    let refused = target
        .store
        .prepare_hub_join_record(3, &"aa".repeat(16), &saved);
    assert!(
        matches!(&refused, Err(RegistryError::Domain { code, .. }) if code == "join_record_refused"),
        "{refused:?}"
    );
    // The preview left nothing behind.
    assert_eq!(target.store.generation().unwrap(), before);
    assert_eq!(
        target
            .store
            .identity_log_status()
            .unwrap()
            .last_applied_position,
        0
    );
}
