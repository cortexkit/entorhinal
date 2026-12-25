use super::*;

const NEW_PERSONA: &str = "@example/persona-swe-head";
const NEW_PERSONA_VERSION: &str = "1.2.5";

async fn flow_lift_fixture() -> (V2, Value) {
    let mut fixture = v2_fixture().await;
    configure_first_party(&mut fixture.f);
    fixture
        .modules
        .flow_check_replaces
        .store(true, Ordering::Relaxed);
    let registry = &fixture.f.registry;
    let script = remind_at_script();
    let old = flow_patch_release(registry, FLOW_WIDENS, "1.0.0", &script, 1);
    list_section_versions(registry, FLOW_WIDENS, std::slice::from_ref(&old));
    let scripts = BTreeMap::from([(FLOW_WIDENS.to_owned(), script)]);
    fixture.modules.answer("basal", move |params| {
        basal_flow_update_reply(params, &scripts)
    });
    let persona = persona_release(registry, CTO, "1.0.0", &[(FLOW_WIDENS, "^1.0.0")], None);
    list_section_versions(registry, CTO, &[persona]);
    (fixture, old)
}

async fn install_initial_persona(f: &Fixture) {
    let review = result(app(f, PREPARE, add(CTO)).await);
    assert_eq!(review["complete"], true, "{review}");
    assert!(review.get("update").is_none(), "{review}");
    let applied = result(app(f, APPLY, apply(&review, "initial-persona")).await);
    assert_eq!(applied["state"], "applied", "{applied}");
    prepare_generation(f, "initial").await;
    for module in ["basal", "prefrontal"] {
        result(
            f.op(
                crate::tests::reserved(module),
                crate::catalog_agent::ACK_ACTIVATION,
                json!({"target":"install","generation":"initial"}),
            )
            .await,
        );
    }
}

fn offer_flow_lift(f: &Fixture, old: Value) -> Value {
    let new = flow_patch_release(&f.registry, FLOW_WIDENS, "1.0.1", &remind_at_script(), 2);
    list_section_versions(&f.registry, FLOW_WIDENS, &[old, new.clone()]);
    let persona = persona_release(
        &f.registry,
        NEW_PERSONA,
        NEW_PERSONA_VERSION,
        &[(FLOW_WIDENS, "^1.0.1")],
        None,
    );
    list_section_versions(&f.registry, NEW_PERSONA, &[persona]);
    new
}

fn lifted_hire_request() -> Value {
    let mut prepare = hire_request("hire-with-new-flow");
    prepare["package"] = json!(NEW_PERSONA);
    prepare["version"] = json!(NEW_PERSONA_VERSION);
    prepare.as_object_mut().unwrap().remove("requested_by");
    prepare
}

#[tokio::test]
async fn catalog_hire_review_lifts_a_held_flow_in_both_review_forms() {
    for v2 in [true, false] {
        let (
            V2 {
                f,
                modules,
                confirm,
            },
            old,
        ) = flow_lift_fixture().await;
        install_initial_persona(&f).await;
        confirm.calls.lock().unwrap().clear();
        let before = f.store().catalog_install_selection().unwrap();
        let held = before
            .closure
            .iter()
            .find(|pin| pin.name == FLOW_WIDENS)
            .unwrap();
        assert!(!held.root);
        assert_eq!(held.version, "1.0.0");

        offer_flow_lift(&f, old);
        let mut prepare = lifted_hire_request();
        if !v2 {
            prepare.as_object_mut().unwrap().remove("review");
        }

        let prefrontal = crate::tests::reserved("prefrontal");
        let review = result(
            f.op(prefrontal.clone(), crate::catalog_hire::METHOD, prepare)
                .await,
        );
        assert_eq!(review["state"], "review", "v2={v2}: {review}");
        if v2 {
            assert_eq!(review["complete"], true, "{review}");
            let basal = review["sections"]
                .as_array()
                .unwrap()
                .iter()
                .find(|section| section["module_id"] == "basal")
                .unwrap();
            let flow = basal["facts"]
                .as_array()
                .unwrap()
                .iter()
                .find(|fact| fact["package"] == FLOW_WIDENS)
                .unwrap();
            assert_eq!(flow["flow"]["update"]["access"]["wider"], true, "{flow}");
            assert_eq!(
                flow["flow"]["update"]["access"]["growth"],
                flow_widening_growth()
            );
        }
        let check = modules.checks("basal").pop().unwrap();
        let flow = check["packages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|pkg| pkg["name"] == FLOW_WIDENS)
            .unwrap();
        assert_eq!(flow["version"], "1.0.1", "v2={v2}: {check}");
        let replaces: entorhinal_core::catalog_agent::PreparedPackage =
            serde_json::from_value(flow["replaces"].clone()).unwrap();
        assert_eq!(&replaces.pin, held);
        assert_eq!(f.store().catalog_install_selection().unwrap(), before);
        assert!(confirm.calls.lock().unwrap().is_empty());

        let mut create = hire_create(&review, "create-with-new-flow");
        create["install"]
            .as_object_mut()
            .unwrap()
            .remove("requested_by");
        if !v2 {
            create["install"]["approval"] = json!({"app":true});
        }
        let created = result(f.op(prefrontal, "agent.create", create).await);
        assert_eq!(
            created["install"]["state"], "installed",
            "v2={v2}: {created}"
        );
        assert_eq!(created["agent"]["agent_id"], review["agent_id"]);
        assert_eq!(
            confirm.calls.lock().unwrap().len(),
            1,
            "third-party hire must prompt"
        );
        let after = f.store().catalog_install_selection().unwrap();
        let flow = after
            .closure
            .iter()
            .find(|pin| pin.name == FLOW_WIDENS)
            .unwrap();
        assert_eq!(flow.version, "1.0.1");
        assert!(!flow.root);
        assert_eq!(version_of(&f, CTO), "1.0.0");
        assert_eq!(version_of(&f, NEW_PERSONA), NEW_PERSONA_VERSION);
    }
}

#[tokio::test]
async fn catalog_hire_and_add_review_lifted_dependency_vectors() {
    let (V2 { f, confirm, .. }, old) = flow_lift_fixture().await;
    let prefrontal = crate::tests::reserved("prefrontal");
    let pure_hire = result(
        f.op(
            prefrontal.clone(),
            crate::catalog_hire::METHOD,
            hire_request("hire-with-no-lift"),
        )
        .await,
    );
    assert_eq!(pure_hire["complete"], true, "{pure_hire}");
    assert!(pure_hire.get("update").is_none(), "{pure_hire}");
    install_initial_persona(&f).await;
    confirm.calls.lock().unwrap().clear();
    let selection = f.store().catalog_install_selection().unwrap();
    let held = selection
        .closure
        .iter()
        .find(|pin| pin.name == FLOW_WIDENS)
        .unwrap();
    assert!(!held.root);
    assert_eq!(held.version, "1.0.0");
    let users = report_uses(&f, FLOW_WIDENS, "basal", 1..=1).await;
    let new = offer_flow_lift(&f, old.clone());
    let used_by = json!([{"package":FLOW_WIDENS,"user":users[0],"owner":"basal","detach":"auto"}]);
    let update = json!({
        "package":NEW_PERSONA,
        "rows":[{"package":FLOW_WIDENS,
            "from":{"version":"1.0.0","archive_sha256":old["record"]["archive_sha256"]},
            "to":{"version":"1.0.1","archive_sha256":new["record"]["archive_sha256"]}}],
        "used_by":used_by,"used_by_total":1,"truncated":false,
    });

    let mut records = Vec::new();
    let hire = lifted_hire_request();
    let hired = record(
        "hire-prepare-lifted-dependency",
        crate::catalog_hire::METHOD,
        &hire,
        f.op(prefrontal, crate::catalog_hire::METHOD, hire.clone())
            .await,
        &mut records,
    );
    let added = local(
        &f,
        &mut records,
        "review-prepare-add-lifted-dependency",
        PREPARE,
        section_change("add", NEW_PERSONA, NEW_PERSONA_VERSION),
    )
    .await;
    for (form, reply) in [("hire", &hired), ("add", &added)] {
        let review = &reply["result"];
        assert_eq!(review["complete"], true, "{form}: {reply}");
        assert!(review["packages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["name"] == FLOW_WIDENS && row["status"] == "updated"));
        assert_eq!(review["update"], update, "{form} update summary");
        let compared = result(
            app(
                &f,
                COMPARE,
                json!({"review_id":review["review_id"],"package":FLOW_WIDENS}),
            )
            .await,
        );
        let diff = compared["diff"].as_array().unwrap();
        assert_eq!(diff.len(), 2, "{compared}");
        assert_eq!(diff[0]["path"], "ck.json");
        assert_eq!(diff[0]["change"], "changed");
        assert_eq!(diff[0]["old_sha256"], old["record"]["manifest_sha256"]);
        assert_eq!(diff[0]["new_sha256"], new["record"]["manifest_sha256"]);
        assert_eq!(diff[1]["path"], "flow.json");
        assert_eq!(diff[1]["change"], "changed");
        assert_eq!(compared["used_by"], used_by);
        assert_eq!(compared["used_by_total"], 1);
        assert_eq!(compared["truncated"], false);
    }
    assert!(confirm.calls.lock().unwrap().is_empty());
    let applied = result(app(&f, APPLY, apply(&added["result"], "add-with-new-flow")).await);
    assert_eq!(applied["state"], "applied", "{applied}");
    assert_eq!(
        confirm.calls.lock().unwrap().len(),
        1,
        "lifted third-party add must prompt"
    );

    normalize_review_handles(&mut records);
    mask_review_digests(&mut records);
    published_file("catalog-hire-v1", "lifted-dependency.json", records);
}
