use super::{project_unplace::advertise, *};
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    register_many::METHOD,
    served_vectors::refusal,
    tool_provider::tests::response_body,
};
use entorhinal_core::PROJECT_ROOTLESS_OP;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Count(AtomicUsize);

#[async_trait]
impl OperatorConfirmer for Count {
    async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

async fn shared_pair(world: &World) -> (ArchiveMachine, ArchiveMachine, Arc<Count>) {
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let mut a = world.machine(A, &[]);
    let b = world.machine(B, &[]);
    let prompts = Arc::new(Count::default());
    a.machine.handler.operator_confirmer = prompts.clone();
    for machine in [&a, &b] {
        let store = machine.machine.store();
        // The archive fixture's seeded agent and name are not journaled.
        store
            .apply_entry("fixture.clear_archive_seed", "{}", "fixture", None, |tx| {
                tx.execute("DELETE FROM member_name WHERE author=?1", [A])?;
                tx.execute("DELETE FROM agent WHERE agent_id=?1", [AGENT])?;
                Ok(())
            })
            .unwrap();
        store
            .learn_verified_self_author(machine.box_id, 700)
            .unwrap();
        machine.enable_catalog_log();
        machine.publish_node().await;
    }
    (a, b, prompts)
}

fn position(machine: &ArchiveMachine) -> i64 {
    let status = machine.machine.store().identity_log_status().unwrap();
    status.last_applied_position
}

fn project_ids(machine: &ArchiveMachine) -> Vec<String> {
    let listed = machine.machine.store().enumerate(None).unwrap();
    listed.projects.into_iter().map(|p| p.project_id).collect()
}

fn batch(key: &str) -> Value {
    json!({"requestKey":key,"newWorkspaces":[{"workspaceId":"wk-shared","name":"Shared"}],
        "projects":[{"name":"one","workspaceId":"wk-shared"},{"name":"two"}]})
}

#[tokio::test(start_paused = true)]
async fn register_many_publishes_one_shared_entry_per_write() {
    let world = World::new().await;
    let (a, b, prompts) = shared_pair(&world).await;
    advertise(&world, &a, &[PROJECT_ROOTLESS_OP]).await;
    advertise(&world, &b, &[PROJECT_ROOTLESS_OP]).await;
    let start = position(&a);
    let first = response_body(a.call(DIRECT, METHOD, batch("shared")).await);
    let reply: Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(reply["result"]["workspaces"][0]["status"], "created");
    assert_eq!(reply["result"]["projects"][0]["status"], "registered");
    assert_eq!(reply["result"]["projects"][1]["status"], "registered");
    assert_eq!(position(&a), start + 3, "one shared entry for each write");

    b.catch_up_catalog_log().await;
    for machine in [&a, &b] {
        assert_eq!(project_ids(machine).len(), 2);
        let store = machine.machine.store();
        let placed = store.enumerate(Some("wk-shared")).unwrap();
        assert_eq!(placed.workspaces[0].name, "Shared");
        assert_eq!(placed.projects.len(), 1);
        assert!(store.verify().unwrap().ok);
        assert!(store.rebuild().unwrap().replay.ok);
    }

    let replay = response_body(a.call(DIRECT, METHOD, batch("shared")).await);
    assert_eq!(replay, first);
    assert_eq!(position(&a), start + 3);
    assert_eq!(prompts.0.load(Ordering::Relaxed), 1);
    // The saved reply stays on the computer that ran the batch.
    let elsewhere: Value = serde_json::from_slice(&response_body(
        b.call(DIRECT, METHOD, batch("shared")).await,
    ))
    .unwrap();
    assert_eq!(
        elsewhere["result"]["workspaces"][0]["error"]["code"],
        "workspace_exists"
    );
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test(start_paused = true)]
async fn register_many_hub_fault_stops_and_the_same_key_finishes() {
    let world = World::new().await;
    let (a, b, prompts) = shared_pair(&world).await;
    advertise(&world, &a, &[PROJECT_ROOTLESS_OP]).await;
    advertise(&world, &b, &[PROJECT_ROOTLESS_OP]).await;
    let start = position(&a);
    // Creating the workspace needs no peer support, so the fault hits the first
    // project, after one entry has already reached the shared log.
    *world.broker.fail_fence.lock().unwrap() = Some((A, hub_moves::node_key(B)));
    let error = refusal(a.call(DIRECT, METHOD, batch("resume")).await);
    assert_eq!(error["code"], "hub_unavailable", "{error}");
    assert_eq!(position(&a), start + 1);
    assert!(project_ids(&a).is_empty());

    *world.broker.fail_fence.lock().unwrap() = None;
    let reply: Value = serde_json::from_slice(&response_body(
        a.call(DIRECT, METHOD, batch("resume")).await,
    ))
    .unwrap();
    assert_eq!(reply["result"]["workspaces"][0]["status"], "created");
    assert_eq!(reply["result"]["projects"][0]["status"], "registered");
    assert_eq!(reply["result"]["projects"][1]["status"], "registered");
    assert_eq!(position(&a), start + 3);
    assert_eq!(prompts.0.load(Ordering::Relaxed), 2);
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test(start_paused = true)]
async fn register_many_unsupported_peer_refuses_only_that_entry() {
    let world = World::new().await;
    let (a, b, _) = shared_pair(&world).await;
    advertise(&world, &b, &[]).await;
    let start = position(&a);
    let reply: Value = serde_json::from_slice(&response_body(
        a.call(DIRECT, METHOD, batch("old-peer")).await,
    ))
    .unwrap();
    assert_eq!(reply["result"]["workspaces"][0]["status"], "created");
    for row in reply["result"]["projects"].as_array().unwrap() {
        assert_eq!(row["status"], "refused");
        assert_eq!(row["error"]["code"], "peer_build_too_old");
    }
    assert_eq!(position(&a), start + 1);
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test(start_paused = true)]
async fn register_on_hub_refreshes_precheck_sql_deadline_after_slow_folder_access_probe() {
    let world = World::new().await;
    let (mut a, b, prompts) = shared_pair(&world).await;
    let root = a.machine.dir.join("slow-hub-folder");
    std::fs::create_dir(&root).unwrap();
    let root = crate::tests::canonical_test_path(root);
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let started = std::sync::Mutex::new(Some(started_tx));
    let release = std::sync::Mutex::new(release_rx);
    a.machine.handler.folder_access_probe = Arc::new(move |path| {
        if let Some(tx) = started.lock().unwrap().take() {
            let _ = tx.send(path.to_path_buf());
        }
        let _ = release.lock().unwrap().recv();
        crate::shared_write::probe_directory(path)
    });

    let reply: Value = {
        let mut request = std::pin::pin!(a.call(
            DIRECT,
            "register",
            json!({"projectId":"pj-hub-slow","name":"Slow Hub Folder","roots":[root]}),
        ));
        tokio::select! {
            reply = &mut request => panic!("hub register finished before folder probe: {reply:?}"),
            observed = started_rx => assert_eq!(observed.unwrap(), root),
        }
        // Exceed the 25 s SQL precheck budget while the OS folder prompt is open;
        // the hub-mode precheck must start a fresh deadline after the probe returns.
        tokio::time::advance(std::time::Duration::from_secs(40)).await;
        assert_eq!(prompts.0.load(Ordering::Relaxed), 0);
        release_tx.send(()).unwrap();

        serde_json::from_slice(&response_body(request.await)).unwrap()
    };
    assert_eq!(reply["result"]["projectId"], "pj-hub-slow");
    assert_eq!(prompts.0.load(Ordering::Relaxed), 1);
    assert!(project_ids(&a).contains(&"pj-hub-slow".to_string()));
    ArchiveMachine::close_all([a, b]).await;
}
