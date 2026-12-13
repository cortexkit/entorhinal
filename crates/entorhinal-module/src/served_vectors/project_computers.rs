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
    let root = f.dir.join("plain-local-folder");
    std::fs::create_dir(&root).unwrap();
    f.success(
        DIRECT,
        "register",
        json!({"projectId":"pj-local","name":"Local notes","roots":[root]}),
    )
    .await;
    handler.start_folder_presence();
    wait_for_projects(&f, 1).await;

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
    let another = f.dir.join("another-local-folder");
    std::fs::create_dir(&another).unwrap();
    f.success(
        DIRECT,
        "register",
        json!({"projectId":"pj-another","name":"Another project","roots":[another]}),
    )
    .await;
    wait_for_projects(&f, 2).await;
    handler.stop_folder_presence().await;
}

async fn wait_for_projects(f: &Fixture, count: usize) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let committed = f.handler.commits.notified();
            let reply = f.success(READER, METHOD, json!({})).await;
            if reply["projects"].as_array().unwrap().len() == count {
                break;
            }
            committed.await;
        }
    })
    .await
    .expect("folder presence commit");
}
