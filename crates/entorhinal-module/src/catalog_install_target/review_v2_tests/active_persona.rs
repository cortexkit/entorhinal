//! Reinstalling an active persona checks its installed flows again so its review
//! has consumer facts even though it changes nothing. Hiring it again with
//! `catalog.hire_prepare` returns `already: true` instead of a review once a
//! local active or ready generation already covers the persona.
use super::*;

fn pending(f: &Fixture) -> Option<String> {
    f.store().catalog_pending_install_card().unwrap()
}

/// Hires without a requesting Fonso, so this computer's user approves the hire
/// and thereby also trusts the package's publisher.
async fn hire(f: &Fixture, package: &str, number: u8) -> Value {
    let prefrontal = crate::tests::reserved("prefrontal");
    let agent = format!("agent_5f000000000001{number:02}");
    let mut prepare = hire_request(&format!("prepare-{number}"));
    prepare["package"] = json!(package);
    prepare["agent_id"] = json!(agent);
    prepare.as_object_mut().unwrap().remove("requested_by");
    let review = result(
        f.op(prefrontal.clone(), crate::catalog_hire::METHOD, prepare)
            .await,
    );
    let mut create = hire_create(&review, &format!("create-{number}"));
    create["name"] = json!(format!("Catalog hire {number}"));
    let install = create["install"].as_object_mut().unwrap();
    install.remove("requested_by");
    if review["already"] == json!(true) {
        create["agent_id"] = review["agent_id"].clone();
        create["install"] = json!({"persona": review["persona"]});
    }
    let created = result(f.op(prefrontal, "agent.create", create).await);
    assert_eq!(created["install"]["state"], "installed", "{created}");
    assert_eq!(created["agent"]["agent_id"], agent);
    review
}

async fn hired_and_active() -> V2 {
    let setup = v2_fixture().await;
    let f = &setup.f;
    // Only a review whose consumer disclosed facts or picks is kept pending.
    setup.modules.answer(
        "basal",
        edited_v2(|reply| reply["card_facts"] = json!({"flows_checked":true})),
    );
    hire(f, CTO, 1).await;
    assert!(
        pending(f).is_some(),
        "a new persona waits for its activation"
    );
    prepare_generation(f, "first-hire").await;
    for module in ["basal", "prefrontal"] {
        result(
            f.op(
                crate::tests::reserved(module),
                crate::catalog_agent::ACK_ACTIVATION,
                json!({"target":"install","generation":"first-hire"}),
            )
            .await,
        );
    }
    assert_eq!(pending(f), None);
    setup
}

async fn assert_next_review_is_accepted(f: &Fixture) {
    let reconciled = f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("unneeded".into()), clock())
        .await;
    assert!(!reconciled.unwrap(), "the active generation is current");
    let other = "@example/other-persona";
    serve_persona_with_flows(&f.registry, other, &[BOARD_TIDY]);
    hire(f, other, 3).await;
    assert!(pending(f).is_some());
}

#[tokio::test]
async fn catalog_hire_with_an_active_persona_and_flows_leaves_no_pending_review() {
    let V2 { f, .. } = hired_and_active().await;
    let review = hire(&f, CTO, 2).await;
    assert_eq!(review["already"], json!(true), "{review}");
    assert_eq!(review["persona"]["name"], json!(CTO));
    assert_eq!(pending(&f), None);
    assert_next_review_is_accepted(&f).await;
}

#[tokio::test]
async fn catalog_install_target_reinstall_of_an_active_persona_leaves_no_pending_review() {
    let V2 { f, .. } = hired_and_active().await;
    let review = result(app(&f, PREPARE, add(CTO)).await);
    let applied = result(app(&f, APPLY, apply(&review, "reinstall")).await);
    assert_eq!(applied["state"], "applied", "{applied}");
    assert_eq!(pending(&f), None);
    assert_next_review_is_accepted(&f).await;
}
