use super::*;

const NEW_PERSONA: &str = "@example/persona-swe-head";

#[tokio::test]
async fn catalog_hire_review_lifts_a_held_flow_in_both_review_forms() {
    for v2 in [true, false] {
        let V2 {
            mut f,
            modules,
            confirm,
        } = v2_fixture().await;
        configure_first_party(&mut f);
        modules.flow_check_replaces.store(true, Ordering::Relaxed);
        let script = remind_at_script();
        let old = flow_patch_release(&f.registry, FLOW_WIDENS, "1.0.0", &script, 1);
        list_section_versions(&f.registry, FLOW_WIDENS, std::slice::from_ref(&old));
        let scripts = BTreeMap::from([(FLOW_WIDENS.to_owned(), script.clone())]);
        modules.answer("basal", move |params| {
            basal_flow_update_reply(params, &scripts)
        });

        let persona = persona_release(&f.registry, CTO, "1.0.0", &[(FLOW_WIDENS, "^1.0.0")], None);
        list_section_versions(&f.registry, CTO, &[persona]);
        let review = result(app(&f, PREPARE, add(CTO)).await);
        assert_eq!(review["complete"], true, "{review}");
        let applied = result(app(&f, APPLY, apply(&review, "initial-persona")).await);
        assert_eq!(applied["state"], "applied", "{applied}");
        prepare_generation(&f, "initial").await;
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
        confirm.calls.lock().unwrap().clear();
        let before = f.store().catalog_install_selection().unwrap();
        let held = before
            .closure
            .iter()
            .find(|pin| pin.name == FLOW_WIDENS)
            .unwrap();
        assert!(!held.root);
        assert_eq!(held.version, "1.0.0");

        let new = flow_patch_release(&f.registry, FLOW_WIDENS, "1.0.1", &script, 2);
        list_section_versions(&f.registry, FLOW_WIDENS, &[old, new]);
        let persona = persona_release(
            &f.registry,
            NEW_PERSONA,
            "1.2.5",
            &[(FLOW_WIDENS, "^1.0.1")],
            None,
        );
        list_section_versions(&f.registry, NEW_PERSONA, &[persona]);
        let mut prepare = hire_request("hire-with-new-flow");
        prepare["package"] = json!(NEW_PERSONA);
        prepare["version"] = json!("1.2.5");
        prepare.as_object_mut().unwrap().remove("requested_by");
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
        assert_eq!(version_of(&f, NEW_PERSONA), "1.2.5");
    }
}
