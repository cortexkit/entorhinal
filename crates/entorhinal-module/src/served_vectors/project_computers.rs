use super::*;
use crate::folder_presence::METHOD;

const DIR: &str = "project-computers-v1";
const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[tokio::test(start_paused = true)]
async fn project_computers_fleet_vectors() {
    let (gated, fleet) = crate::two_machine_acceptance::drive(Box::pin(
        crate::two_machine_acceptance::fleet_project_computers(),
    ))
    .await;
    for (name, bytes) in [("old-member.json", gated), ("fleet.json", fleet)] {
        published_file(DIR, name, vec![format!(
            "  {{\"op\":\"{METHOD}\",\"request\":{{}},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{}}}",
            String::from_utf8(bytes).unwrap()
        )]);
    }
}

#[tokio::test]
async fn project_computers_disabled_vector_and_commit_wake() {
    let f = Fixture::new("presence-disabled").await;
    let handler = &f.handler;
    handler.health.origin.set_daemon(Some(A.into()));
    handler
        .with_store(|store| {
            handler.health.origin.check(store).unwrap();
            Ok(())
        })
        .unwrap();
    // Registration takes canonical paths: macOS temp folders resolve through
    // /private, and Windows canonical paths drop the verbatim prefix.
    let dir = crate::tests::canonical_test_path(&f.dir);
    let root = dir.join("plain-local-folder");
    std::fs::create_dir(&root).unwrap();
    f.success(
        DIRECT,
        "register",
        json!({"projectId":"pj-local","name":"Local notes","roots":[root]}),
    )
    .await;
    let idle = handler.start_folder_presence_observing_idle();
    wait_for_idle(&idle).await;

    let (record, reply) = f.record(METHOD, json!({})).await;
    assert_eq!(
        reply["result"]["projects"],
        json!([
            {"projectId":"pj-local","computers":[{"machine":A,"rootKeys":[],"unkeyed":true}]}
        ])
    );
    assert_eq!(reply["result"]["workspaces"], json!([]));
    published_file(DIR, "sharing-disabled.json", vec![record]);
    for invalid in [Value::Null, json!([]), json!({"unexpected":true})] {
        assert_eq!(
            refusal(f.outcome(READER, METHOD, invalid).await)["code"],
            "invalid_params"
        );
    }
    let another = dir.join("another-local-folder");
    std::fs::create_dir(&another).unwrap();
    f.success(
        DIRECT,
        "register",
        json!({"projectId":"pj-another","name":"Another project","roots":[another]}),
    )
    .await;
    // The worker had parked on the commit notification before registration.
    // Its next idle event means it has processed the new folder.
    wait_for_idle(&idle).await;
    let reply = f.success(READER, METHOD, json!({})).await;
    assert_eq!(reply["projects"][0]["projectId"], "pj-another");
    assert_eq!(reply["projects"].as_array().unwrap().len(), 2);
    handler.stop_folder_presence().await;
}

async fn wait_for_idle(idle: &tokio::sync::Notify) {
    tokio::time::timeout(std::time::Duration::from_secs(10), idle.notified())
        .await
        .expect("folder presence worker did not settle");
}
