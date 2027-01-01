use super::*;
use crate::{catalog_agent::tests::install_target::replace_pins, catalog_blob::BlobStore};
use entorhinal_core::{
    catalog_agent::CatalogPin,
    catalog_install_target::{
        InstallPin, InstallSelection, InstalledBy, CUTOVER, INSTALL_SET, SET_OP,
    },
};

const LOST: &str = "@example/assistant";
const SHARED: &str = "@example/shared-skill";
const ADDED: &str = "@example/later-skill";

fn titled_pin(store: &RegistryStore) -> CatalogPin {
    let manifest = json!({
        "schema":"ck-package/v1", "name":LOST, "version":"1.0.0", "kind":"flow",
        "title":"Assistant", "summary":"Fixture flow", "license":"MIT", "source":"https://example.test/",
        "requires":{"capabilities":[],"packages":{}},
        "files":[
            {"path":"flow.json","sha256":"a".repeat(64),"bytes":42},
            {"path":"flow.js","sha256":"b".repeat(64),"bytes":42},
        ],
        "body":{"manifest":"flow.json","script":"flow.js"},
    });
    let digest = BlobStore::new(store.store_folder())
        .unwrap()
        .publish(manifest.to_string().as_bytes())
        .unwrap();
    let mut pin = json!(live_skill_pin(LOST));
    pin["kind"] = json!("flow");
    pin["manifest_sha256"] = json!(digest);
    serde_json::from_value(pin).unwrap()
}

async fn set_fleet_packages(fleet: &IdentityRig, pin: Option<CatalogPin>) {
    let selection = pin.map_or_else(InstallSelection::default, |pin| InstallSelection {
        incarnations: [(pin.name.clone(), "legacy".into())].into(),
        pins: vec![InstallPin {
            name: pin.name.clone(),
            version: pin.version.clone(),
            kind: pin.kind,
            role: pin.role,
            source: pin.source.clone(),
            installed_by: InstalledBy::Person,
            card_id: None,
            set_at_ms: 100,
        }],
        closure: vec![pin],
        ..Default::default()
    });
    append(&fleet.b, json!({"op":SET_OP,"selection":selection})).await;
}

#[tokio::test]
async fn hub_join_requires_review_for_package_losses_and_refuses_a_stale_digest() {
    Box::pin(package_loss_review()).await;
}

async fn package_loss_review() {
    let Some(mut local) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let mut fleet = IdentityRig::new_with_members(&[A, B]).await.unwrap();
    let store = local.a.handler.hub_sql().test_store();
    let assistant = titled_pin(&store);
    let shared = live_skill_pin(SHARED);
    replace_pins(
        &store,
        vec![assistant.clone(), shared.clone()],
        "initial-pins",
    );
    start_on_old_hub(&local).await;
    append(
        &local.a,
        json!({"op":"member.set_name","author":A,"display_name":"Workshop"}),
    )
    .await;
    for (id, stamp) in [(A, "41"), (B, "42")] {
        fleet
            .advertise_shared_ops(id, Some(&[CUTOVER, INSTALL_SET]), stamp.repeat(16))
            .await;
    }
    set_fleet_packages(&fleet, Some(shared.clone())).await;
    let keys = switch_to_fleet(&local, &mut fleet, "package-loss-review").await;
    let prompt = confirm(&mut local.a.handler);
    let node = &local.a;
    let server = Box::pin(super::super::epochs::join_server(&fleet)).await;
    let mut records = Vec::new();
    let first = crate::served_vectors::hub_join_vector(
        hub_join::REPORT,
        json!({}),
        Box::pin(ready_report(&node.handler, &server)).await,
        None,
        &mut records,
    );
    assert_eq!(first["state"], "review");
    assert_eq!(first["agents"], json!([]));
    assert_eq!(first["projects"], json!([]));
    assert_eq!(first["workspaces"], json!([]));
    assert_eq!(first["dropped_pins"], json!([]));
    assert_eq!(
        first["dropped_packages"],
        json!([
            {"name":LOST,"version":"1.0.0","title":"Assistant","used_by":[]}
        ])
    );
    assert_eq!(
        first["summary"][1],
        "Assistant isn't installed on the other computers and goes from this one."
    );
    assert!(!keys.state.lock().unwrap().old_dropped);

    replace_pins(
        &store,
        vec![assistant, shared, live_skill_pin(ADDED)],
        "later-pins",
    );
    assert_stale(node, &server, &first).await;
    let second = result(Box::pin(ready_report(&node.handler, &server)).await);
    assert_eq!(second["dropped_packages"].as_array().unwrap().len(), 2);

    set_fleet_packages(&fleet, None).await;
    assert_stale(node, &server, &second).await;
    assert!(prompt.questions.lock().unwrap().is_empty());
    let third = result(Box::pin(ready_report(&node.handler, &server)).await);
    assert_eq!(third["dropped_packages"][2]["name"], SHARED);
    result(
        Box::pin(while_serving(
            &server,
            served(
                &node.handler,
                hub_join::APPLY,
                json!({"report_digest":third["report_digest"]}),
            ),
        ))
        .await,
    );
    assert_eq!(
        *prompt.questions.lock().unwrap(),
        [third["summary"][0].as_str().unwrap()]
    );
    assert!(store
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());
    let done = result(served(&node.handler, hub_join::REPORT, json!({})).await);
    assert_eq!(done["state"], "done");
    assert_eq!(done["report_digest"], third["report_digest"]);
    assert_eq!(done["dropped_packages"], third["dropped_packages"]);
    crate::served_vectors::published_file(
        "hub-join-v1",
        "join-report-package-losses.json",
        records,
    );
}

async fn assert_stale(node: &Node, server: &Controller<Leaf, TestKeys>, report: &Value) {
    let request = json!({"report_digest":report["report_digest"]});
    assert_eq!(
        code(
            Box::pin(while_serving(
                server,
                served(&node.handler, hub_join::APPLY, request)
            ))
            .await
        ),
        "join_report_changed"
    );
}
