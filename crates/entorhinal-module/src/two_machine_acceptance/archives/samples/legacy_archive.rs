use super::*;

#[tokio::test(start_paused = true)]
async fn install_readiness_legacy_archive_ignores_package_closure_but_restores_bindings() {
    drive(async {
        let world = World::new().await;
        let a = world.machine(A, SOURCE);
        let b = world.machine(B, TARGET);
        claim_ready(&a, "held_here").await;
        claim_ready(&b, "held_elsewhere").await;
        let mut records = Records::default();
        let archive = archive_to_disk(&mut records, &a).await;

        let plan_ref = plan_session_ref(AGENT, &archive);
        let params = a
            .door
            .session_calls()
            .into_iter()
            .find_map(|(op, params)| {
                (op == "session.admit" && params["sessionRef"] == plan_ref).then_some(params)
            })
            .unwrap();
        let mut plan: Value = serde_json::from_slice(
            &crate::session_move::unhex(params["bytes"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
        let refs = plan["participants"][0]["refs"].as_array_mut().unwrap();
        assert_eq!(refs[0]["refKind"], "session-bindings");
        refs.insert(0, json!({"refKind":"package-closure","ref":AGENT}));
        plan["participants"][0]["formats"]["package-closure"] = json!("package-closure/v1");
        plan["pinDigest"] = json!("12".repeat(32));
        world
            .door
            .replace_archive_item(&archive, &plan_ref, serde_json::to_vec(&plan).unwrap());

        claim_ready(&b, "archived").await;
        let cut = admit(
            &mut records,
            &b,
            DIRECT,
            RESTORE,
            restore_request(&archive, "restore-legacy"),
            "legacy",
        )
        .await;
        b.drive_to(&cut, MoveStep::Done).await;
        let frozen = b.row(&cut);
        assert_eq!(
            frozen.plan["participants"][0]["refs"][0]["ref_kind"],
            "package-closure"
        );
        assert_eq!(
            frozen.plan["participants"][0]["refs"][1]["ref_kind"],
            "session-bindings"
        );
        let binding_ref = world
            .door
            .archive(&archive)
            .unwrap()
            .items
            .into_iter()
            .find(|item| item.stream == "reserved:entorhinal" && item.session_ref != plan_ref)
            .unwrap()
            .session_ref;
        assert!(b.door.session_calls().into_iter().any(|(op, params)| {
            op == "session.read" && params["sessionRef"] == binding_ref && params["cutId"] == cut
        }));
        claim_ready(&b, "held_here").await;
        ArchiveMachine::close_all([a, b]).await;
    })
    .await;
}
