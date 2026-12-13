use super::*;
use crate::{
    folder_presence::{Pass, METHOD},
    hub_write::Transport,
    tool_provider::tests::response_body,
    watches::PROJECT_COMPUTERS as WATCH,
};
use entorhinal_core::folder_presence::OP;

async fn run(machine: &ArchiveMachine, op: &str, params: Value) -> Vec<u8> {
    response_body(machine.call(DIRECT, op, params).await)
}

async fn observe_remote_presence(a: &ArchiveMachine, peers: [&ArchiveMachine; 2]) {
    let before: Value = serde_json::from_slice(&run(a, METHOD, json!({})).await).unwrap();
    assert_eq!(
        before["result"]["projects"][0]["computers"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let (send, mut notices) = mpsc::unbounded_channel();
    let (resume, wait) = oneshot::channel();
    let sink = Wire(send, Mutex::new(Some(wait)));
    let request = body(WATCH, json!({}));
    let handler = &a.machine.handler;
    let client = async {
        assert_eq!(
            notices.recv().await.unwrap(),
            json!({"kind":"resync","cursor":{"incarnation":handler.incarnation,"seq":0}})
        );
        for peer in peers {
            assert_eq!(
                peer.machine
                    .handler
                    .folder_presence_worker()
                    .unwrap()
                    .reconcile()
                    .await
                    .unwrap(),
                Pass::Progress
            );
        }
        a.catch_up_catalog_log().await;
        // Both remote commits landed while the first frame was still blocked.
        resume.send(()).unwrap();
        assert_eq!(
            notices.recv().await.unwrap(),
            json!({"kind":"resync","cursor":{"incarnation":handler.incarnation,"seq":1}})
        );
    };
    tokio::select! {
        result = tokio::time::timeout(std::time::Duration::from_secs(10), client) => {
            result.expect("project.computers_watch must report remote presence");
        }
        outcome = handler.serve_watch(&sink, &request, DIRECT) => {
            panic!("project.computers_watch closed early: {outcome:?}");
        }
    }
}

pub(crate) async fn fleet_project_computers() -> (Vec<u8>, Vec<u8>) {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B, C].map(|id| anchor(id, &world.keys)).to_vec());
    let [a, b, c] = [A, B, C].map(|id| world.machine(id, &[]));
    for machine in [&a, &b, &c] {
        let store = machine.machine.store();
        let handler = &machine.machine.handler;
        handler
            .health
            .origin
            .set_daemon(Some(machine.box_id.into()));
        handler.health.origin.check(&store).unwrap();
        store.record_first_hub_id("folder-presence-hub").unwrap();
        // Remove the archive fixture's unjournaled rows before using the log.
        store
            .apply_entry("fixture.clear_archive_seed", "{}", "fixture", None, |tx| {
                tx.execute("DELETE FROM member_name", [])?;
                tx.execute("DELETE FROM agent", [])?;
                Ok(())
            })
            .unwrap();
        machine.enable_catalog_log();
        machine.publish_node().await;
    }
    a.append_catalog_fixture(
        "presence-name",
        json!({"op":"member.set_name","author":A,"display_name":"Studio Mac"}),
    )
    .await;
    let keyed = a.machine.repo("keyed", &[]);
    let plain = a.machine.repo("unkeyed", &[]);
    let absent = a.machine.repo("absent", &[]);
    run(&a, "register", json!({"projectId":"pj-field","name":"Field notes","workspaceId":"wk-studio","roots":[keyed],"label":"field","requestKey":"field"})).await;
    run(
        &a,
        "add_root",
        json!({"projectId":"pj-field","root":a.machine.repo("extra-keyed", &[]),"label":"alpha"}),
    )
    .await;
    run(&a, "register", json!({"projectId":"pj-plain","name":"Plain notes","workspaceId":"wk-solo","roots":[plain],"requestKey":"plain"})).await;
    run(&a, "register", json!({"projectId":"pj-absent","name":"Only registered","roots":[absent],"requestKey":"absent"})).await;
    run(
        &a,
        "remove_root",
        json!({"projectId":"pj-absent","root":absent}),
    )
    .await;
    for id in ["wk-studio", "wk-solo"] {
        run(
            &a,
            "set_workspace_root",
            json!({"workspaceId":id,"root":a.machine.repo(id, &[])}),
        )
        .await;
    }
    for peer in [&b, &c] {
        peer.catch_up_catalog_log().await;
        run(
            peer,
            "attach_root",
            json!({"projectId":"pj-field","path":peer.machine.repo("keyed", &[]),"label":"field"}),
        )
        .await;
        run(
            peer,
            "set_workspace_root",
            json!({"workspaceId":"wk-studio","root":peer.machine.repo("studio", &[])}),
        )
        .await;
    }
    let worker = a.machine.handler.folder_presence_worker().unwrap();
    let store = a.machine.store();
    assert!(store
        .enumerate(None)
        .unwrap()
        .projects
        .iter()
        .any(|project| project.project_id == "pj-absent"
            && !project.rootless
            && project.roots.is_empty()));
    let before = store.generation().unwrap();
    // The old reader has a verified advertisement, but not the new operation.
    super::project_unplace::advertise(&world, &b, &[]).await;
    assert_eq!(worker.reconcile().await.unwrap(), Pass::Waiting);
    assert_eq!(store.generation().unwrap(), before);
    assert!(store.open_hub_attempts(OP).unwrap().is_empty());
    let gated = run(&a, METHOD, json!({})).await;
    let reply: Value = serde_json::from_slice(&gated).unwrap();
    assert_eq!(
        reply["result"],
        json!({"generation":before,"thisComputer":A,"projects":[],"workspaces":[]})
    );

    super::project_unplace::advertise(&world, &b, &[OP]).await;
    *world.broker.drop_log_sends.lock().unwrap() = true;
    let extra = a.machine.repo("second-plain", &[]);
    run(&a, "add_root", json!({"projectId":"pj-field","root":extra})).await;
    assert_eq!(store.root_count("pj-field").unwrap(), 3);
    assert_eq!(
        worker.reconcile().await.unwrap_err().code,
        "hub_write_unsettled"
    );
    assert!(a.machine.rows("folder_presence").is_empty());
    let pending = store.open_hub_attempts(OP).unwrap();
    assert_eq!(pending.len(), 1);
    *world.broker.drop_log_sends.lock().unwrap() = false;
    let before = store.generation().unwrap();
    assert_eq!(worker.reconcile().await.unwrap(), Pass::Progress);
    assert_eq!(store.generation().unwrap(), before + 1);
    assert_eq!(worker.reconcile().await.unwrap(), Pass::Idle);
    assert_eq!(store.generation().unwrap(), before + 1);
    assert!(store.open_hub_attempts(OP).unwrap().is_empty());
    observe_remote_presence(&a, [&b, &c]).await;
    let rows = a.machine.rows("folder_presence");
    let before_removal: Value = serde_json::from_slice(&run(&a, METHOD, json!({})).await).unwrap();
    assert_eq!(
        before_removal["result"]["projects"][0]["computers"][2]["machine"],
        C
    );

    let transport = LinkTransport(world.broker.clone(), a.machine.handler.health.clone(), A);
    let expected = transport.log_head(Instant::now()).await.unwrap();
    super::hub_members::append(&world, &a, &world.keys, A, expected, "member.removed", json!({
        "box_id":C,"epoch":1,"key_history":[{"pub":world.keys.public_hex(),"version":world.keys.key_version()}]
    })).await;
    a.catch_up_catalog_log().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    a.refresh_catalog_roster().await;
    let fleet = run(&a, METHOD, json!({})).await;
    let reply: Value = serde_json::from_slice(&fleet).unwrap();
    assert_eq!(
        reply["result"],
        json!({
            "generation":store.generation().unwrap(),
            "thisComputer":A,
            "projects":[
                {"projectId":"pj-field","computers":[
                {"machine":A,"name":"Studio Mac","rootKeys":["alpha","field"],"unkeyed":true},
                    {"machine":B,"rootKeys":["field"],"unkeyed":false}
                ]},
                {"projectId":"pj-plain","computers":[
                    {"machine":A,"name":"Studio Mac","rootKeys":[],"unkeyed":true}
                ]}
            ],
            "workspaces":[
                {"workspaceId":"wk-solo","computers":[{"machine":A,"name":"Studio Mac"}]},
                {"workspaceId":"wk-studio","computers":[{"machine":A,"name":"Studio Mac"},{"machine":B}]}
            ]
        })
    );
    assert_eq!(
        a.machine.rows("folder_presence"),
        rows,
        "member removal must not delete its rows"
    );
    assert!(store.verify().unwrap().ok);
    assert!(store.rebuild().unwrap().replay.ok);
    assert_eq!(a.machine.rows("folder_presence"), rows);
    drop(store);
    ArchiveMachine::close_all([a, b, c]).await;
    (gated, fleet)
}
