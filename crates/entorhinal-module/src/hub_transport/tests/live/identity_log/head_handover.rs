use super::*;
use entorhinal_core::agent::{AgentChangeEntry, HEAD_HANDOVER_OP, SET_SUPERVISOR_OP};

const ROUTE: crate::RouteKey = (329, 1);
const PROJECT: &str = "pj-team";
const OLD: &str = "agent_0000000000000009";
const HEAD: &str = "agent_ffffffffffffffff";
const FIRST: &str = "agent_0000000000000001";
const SECOND: &str = "agent_0000000000000002";
const UNASSIGNED: &str = "agent_0000000000000003";

fn team(store: &RegistryStore) {
    store
        .register(entorhinal_core::RegisterRequest {
            project_id: Some(PROJECT.into()),
            name: "Team".into(),
            workspace_id: Some("W".into()),
            ..Default::default()
        })
        .unwrap();
    let writer = store.with_principal("test");
    for (id, role, supervisor) in [
        (OLD, "head", None),
        (FIRST, "hiree", Some(OLD)),
        (SECOND, "hiree", Some(OLD)),
        (UNASSIGNED, "hiree", None),
    ] {
        writer
            .agent_mutation_with_id(
                "agent.create",
                json!({
                    "role":role,"name":id,"tag":"team","project_id":PROJECT,
                    "request_key":id,"supervisor_agent_id":supervisor,
                }),
                100,
                Some(id),
            )
            .unwrap();
    }
    writer
        .agent_mutation(
            "agent.dispose",
            json!({"agent_id":OLD,"request_key":"retire-old"}),
            200,
        )
        .unwrap();
}

fn new_head() -> Value {
    json!({"role":"head","name":"New Head","tag":"team","project_id":PROJECT,"request_key":"new-head"})
}

fn supervisor(store: &RegistryStore, id: &str) -> Option<String> {
    store.agent_row(id).unwrap().unwrap().supervisor_agent_id
}

fn check_replay(store: &RegistryStore) {
    let verified = store.verify().unwrap();
    assert!(verified.ok, "{verified:?}");
    let rebuilt = store.rebuild().unwrap();
    assert!(rebuilt.replay.ok, "{rebuilt:?}");
    assert_eq!(supervisor(store, FIRST).as_deref(), Some(HEAD));
    assert_eq!(supervisor(store, SECOND).as_deref(), Some(HEAD));
    assert_eq!(supervisor(store, UNASSIGNED), None);
}

fn served_node(node: &mut Node) -> Arc<ProjectsHandler> {
    *node.handler.hub_shared_log.lock().unwrap() = Some(node.log.clone());
    node.handler
        .health
        .store_ready
        .store(true, std::sync::atomic::Ordering::Release);
    node.handler.agent_id_draw = || Ok(HEAD.into());
    node.handler.route_admissions().insert(
        ROUTE,
        crate::RouteAdmission::from_bind(
            Some(subc_protocol::Principal::Reserved {
                module_id: "prefrontal".into(),
            }),
            None,
        ),
    );
    residence::residence(node, Arc::default());
    std::mem::replace(
        &mut node.handler,
        ProjectsHandler::with_runtime("unused".into(), || 0),
    )
    .into_served()
    .0
}

async fn fleet_handover(supports_bundle: bool) {
    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let a_store = rig.a.log.sql.test_store();
    let b_store = rig.b.log.sql.test_store();
    for store in [&a_store, &b_store] {
        team(store);
    }
    let cursor = b_store.generation().unwrap();
    let a = served_node(&mut rig.a);
    let b = served_node(&mut rig.b);
    within(async {
        while !a.residence().unwrap().ready() || !b.residence().unwrap().ready() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let supported = [HEAD_HANDOVER_OP, SET_SUPERVISOR_OP];
    rig.advertise_shared_ops(A, Some(&supported), "28".repeat(16))
        .await;
    rig.advertise_shared_ops(
        B,
        Some(if supports_bundle {
            &supported
        } else {
            &supported[1..]
        }),
        "29".repeat(16),
    )
    .await;
    let outcome = a
        .handle_served_request(&body("agent.create", new_head()), ROUTE)
        .await;
    let HandlerOutcome::Response(reply) = outcome else {
        panic!("head create failed: {outcome:?}")
    };
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(reply["result"]["agent"]["agent_id"], HEAD);
    within(async {
        loop {
            let here = a
                .with_agent_where_source(|src| a_store.agent_where_from(HEAD, src))
                .unwrap();
            let there = b
                .with_agent_where_source(|src| b_store.agent_where_from(HEAD, src))
                .unwrap();
            if here.status == "held_here"
                && !here.stale
                && there.status == "held_elsewhere"
                && !there.stale
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let deadline = Instant::now() + Duration::from_secs(8);
    assert_eq!(rig.a.log.log_head(deadline).await.unwrap(), 1);
    assert_eq!(reply["result"]["generation"], a_store.generation().unwrap());
    if !supports_bundle {
        assert_eq!(supervisor(&a_store, FIRST).as_deref(), Some(OLD));
        assert_eq!(supervisor(&b_store, SECOND).as_deref(), Some(OLD));
        b.adopt_orphaned_teams().await.unwrap();
        assert_eq!(
            rig.a.log.log_head(deadline).await.unwrap(),
            1,
            "non-holder wrote to the log"
        );
        a.start_head_handover();
        within(async {
            while supervisor(&b_store, SECOND).as_deref() != Some(HEAD) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        a.stop_head_handover().await;
        assert_eq!(rig.a.log.log_head(deadline).await.unwrap(), 3);
        assert_eq!(
            a.health
                .log_state
                .load(std::sync::atomic::Ordering::Acquire),
            0
        );
    }
    let entries = b_store.agent_changes(cursor, Some(100)).unwrap().entries;
    assert_eq!(
        entries
            .iter()
            .map(|item| item.op.as_str())
            .collect::<Vec<_>>(),
        ["agent.create", SET_SUPERVISOR_OP, SET_SUPERVISOR_OP]
    );
    assert_eq!(
        entries
            .iter()
            .map(|item| item.agent_id.as_str())
            .collect::<Vec<_>>(),
        [HEAD, FIRST, SECOND]
    );
    check_replay(&a_store);
    check_replay(&b_store);
}

#[tokio::test]
async fn head_handover_create_and_backfill_in_mixed_fleet() {
    fleet_handover(false).await;
}

#[tokio::test]
async fn head_handover_create_publishes_one_bundle_in_supported_fleet() {
    fleet_handover(true).await;
}

#[tokio::test]
async fn head_handover_local_background_runs_once_and_ignores_reassigned_reports() {
    let (dir, descriptor) = crate::tests::scratch_descriptor("head-handover-local");
    let store = RegistryStore::open(&descriptor).unwrap();
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    team(&store);
    store
        .with_principal("test")
        .agent_mutation_with_id("agent.create", new_head(), 300, Some(HEAD))
        .unwrap();
    let mut row = store.agent_row(FIRST).unwrap().unwrap();
    row.supervisor_agent_id = Some(OLD.into());
    row.agent_generation += 1;
    let mut entry = AgentChangeEntry::new(SET_SUPERVISOR_OP, row, vec![]);
    entry.seq = store.generation().unwrap() + 1;
    let payload = json!({"entry":entry});
    store
        .apply_entry(
            SET_SUPERVISOR_OP,
            &payload.to_string(),
            "test",
            None,
            |tx| entorhinal_core::agent::replay_agent_entry(tx, SET_SUPERVISOR_OP, &payload),
        )
        .unwrap();
    let before = store.generation().unwrap();
    let reassigned = store.agent_row(SECOND).unwrap().unwrap();
    let handler = ProjectsHandler::with_runtime("local".into(), || 400)
        .into_served()
        .0;
    *handler.store.lock().unwrap() = Some(store.clone());
    handler
        .health
        .store_ready
        .store(true, std::sync::atomic::Ordering::Release);
    {
        let wake = handler.commits.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        handler.start_head_handover();
        within(wake).await;
    }
    assert_eq!(store.generation().unwrap(), before + 1);
    // A further pass sees no orphans and does not write or wake the feed.
    handler.adopt_orphaned_teams().await.unwrap();
    handler.stop_head_handover().await;
    assert_eq!(store.generation().unwrap(), before + 1);
    assert_eq!(store.agent_row(SECOND).unwrap().unwrap(), reassigned);
    check_replay(&store);
    drop(handler);
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}
