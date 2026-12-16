use super::*;
use crate::{
    folder_presence::Pass, project_remove::*, served_vectors::published_file,
    tool_provider::tests::response_body,
};

const PROJECT_ID: &str = "pj-fleet-removal";
const WORKSPACE_ID: &str = "wk-fleet-removal";

async fn run(machine: &ArchiveMachine, op: &str, params: Value) -> Vec<u8> {
    response_body(machine.call(DIRECT, op, params).await)
}

async fn record(
    records: &mut Vec<String>,
    machine: &ArchiveMachine,
    op: &str,
    request: Value,
) -> (Value, Vec<u8>) {
    let reply = run(machine, op, request.clone()).await;
    records.push(format!(
        "  {{\"computer\":{},\"method\":{},\"request\":{request},\"reply\":{}}}",
        json!(machine.box_id),
        json!(op),
        std::str::from_utf8(&reply).unwrap(),
    ));
    (serde_json::from_slice(&reply).unwrap(), reply)
}

#[tokio::test]
async fn project_remove_hub_vectors_and_peer_journal() {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let [a, b] = [A, B].map(|id| world.machine(id, &[]));
    for machine in [&a, &b] {
        let store = machine.machine.store();
        let handler = &machine.machine.handler;
        handler
            .health
            .origin
            .set_daemon(Some(machine.box_id.into()));
        handler.health.origin.check(&store).unwrap();
        store.record_first_hub_id("folder-presence-hub").unwrap();
        store
            .apply_entry("fixture.clear_archive_seed", "{}", "fixture", None, |tx| {
                tx.execute_batch("DELETE FROM member_name; DELETE FROM agent;")
            })
            .unwrap();
        machine.enable_catalog_log();
        machine.publish_node().await;
    }
    let folder = b.machine.repo("fleet-removal", &[]);
    run(&b, "register", json!({"projectId":PROJECT_ID,"name":"Fleet project","workspaceId":WORKSPACE_ID,"roots":[folder],"label":"fleet-root","requestKey":"fleet-project"})).await;
    let workspace_folder = b.machine.repo("fleet-workspace", &[]);
    run(&b, "set_workspace_root", json!({"workspaceId":WORKSPACE_ID,"root":workspace_folder,"requestKey":"fleet-workspace-folder"})).await;
    assert_eq!(
        b.machine
            .handler
            .folder_presence_worker()
            .unwrap()
            .reconcile()
            .await
            .unwrap(),
        Pass::Progress
    );
    a.catch_up_catalog_log().await;

    let mut records = Vec::new();
    let (preview, _) = record(
        &mut records,
        &a,
        PROJECT_PREVIEW,
        json!({"project_id":PROJECT_ID}),
    )
    .await;
    assert_eq!(preview["result"]["shared"], true);
    assert_eq!(
        preview["result"]["computers"],
        json!([{"machine_id":A,"folders":0},{"machine_id":B,"folders":1}])
    );
    let (workspace, _) = record(
        &mut records,
        &a,
        WORKSPACE_PREVIEW,
        json!({"workspace_id":WORKSPACE_ID}),
    )
    .await;
    assert_eq!(
        workspace["result"]["computers"],
        json!([{"machine_id":B,"folders":1}])
    );
    assert_eq!(workspace["result"]["projects_total"], 1);
    let args = json!({"project_id":PROJECT_ID,"plan_digest":preview["result"]["plan_digest"],"request_key":"fleet-remove-project"});
    let (reply, before) = record(&mut records, &a, PROJECT, args.clone()).await;
    assert_eq!(reply["result"]["project_id"], PROJECT_ID);
    let (_, retry) = record(&mut records, &a, PROJECT, args).await;
    assert_eq!(retry, before);
    b.catch_up_catalog_log().await;
    assert!(std::path::Path::new(&folder).is_dir());
    assert!(b
        .machine
        .store()
        .enumerate(None)
        .unwrap()
        .projects
        .is_empty());
    let (feed, _) = record(&mut records, &b, REMOVALS, json!({})).await;
    assert_eq!(feed["result"]["removals"][0]["project_id"], PROJECT_ID);
    assert_eq!(
        b.machine.store().project_removals_head().unwrap(),
        feed["result"]["next_after_seq"].as_i64().unwrap()
    );

    let (workspace, _) = record(
        &mut records,
        &a,
        WORKSPACE_PREVIEW,
        json!({"workspace_id":WORKSPACE_ID}),
    )
    .await;
    let args = json!({"workspace_id":WORKSPACE_ID,"plan_digest":workspace["result"]["plan_digest"],"request_key":"fleet-remove-workspace"});
    let (reply, _) = record(&mut records, &a, WORKSPACE, args).await;
    assert_eq!(reply["result"]["projects_unplaced"], 0);
    b.catch_up_catalog_log().await;
    assert!(std::path::Path::new(&workspace_folder).is_dir());
    assert!(b
        .machine
        .store()
        .enumerate(None)
        .unwrap()
        .workspaces
        .is_empty());
    assert_eq!(
        b.machine.store().project_removals_head().unwrap(),
        feed["result"]["next_after_seq"].as_i64().unwrap()
    );

    let mut merge_folders = Vec::new();
    for (id, name) in [
        ("pj-merged", "Merge source"),
        ("pj-successor", "Merge destination"),
    ] {
        let root = b.machine.repo(id, &[]);
        run(
            &b,
            "register",
            json!({"projectId":id,"name":name,"roots":[root],"label":id,"requestKey":id}),
        )
        .await;
        merge_folders.push(root);
    }
    assert_eq!(
        b.machine
            .handler
            .folder_presence_worker()
            .unwrap()
            .reconcile()
            .await
            .unwrap(),
        Pass::Progress
    );
    a.catch_up_catalog_log().await;
    let (preview, _) = record(
        &mut records,
        &a,
        MERGE_PREVIEW,
        json!({"project_id":"pj-merged","into_project_id":"pj-successor"}),
    )
    .await;
    assert_eq!(preview["result"]["shared"], true);
    assert_eq!(preview["result"]["into"]["name"], "Merge destination");
    assert_eq!(
        preview["result"]["effects"],
        json!([
            {"code":"registration_merged"}, {"code":"folders_reassigned","count":1},
            {"code":"folders_kept"}, {"code":"aliases_kept"},
        ])
    );
    let request = json!({"project_id":"pj-merged","into_project_id":"pj-successor","plan_digest":preview["result"]["plan_digest"],"request_key":"fleet-merge"});
    let (receipt, bytes) = record(&mut records, &a, MERGE, request.clone()).await;
    assert_eq!(receipt["result"]["into_project_id"], "pj-successor");
    let (_, retry) = record(&mut records, &a, MERGE, request).await;
    assert_eq!(bytes, retry);
    b.catch_up_catalog_log().await;
    assert!(merge_folders
        .iter()
        .all(|path| std::path::Path::new(path).is_dir()));
    assert_eq!(b.machine.store().root_count("pj-successor").unwrap(), 2);
    let (merge, _) = record(
        &mut records,
        &b,
        REMOVALS,
        json!({"after_seq":feed["result"]["next_after_seq"]}),
    )
    .await;
    let rows = merge["result"]["removals"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["project_id"], "pj-merged");
    assert_eq!(rows[0]["merged_into"], "pj-successor");
    ArchiveMachine::close_all([a, b]).await;
    published_file("project-remove-v1", "shared.json", records);
}
