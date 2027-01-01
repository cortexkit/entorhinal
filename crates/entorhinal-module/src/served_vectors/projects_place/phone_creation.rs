use super::*;
use crate::{record_creation::WORKSPACE as CREATE, RouteAdmission};
use subc_protocol::scope::FederatedPeerClass;

#[tokio::test]
async fn phone_assignment_matches_published_file() {
    use crate::record_creation::ASSIGN;
    let mut f = Place::new("phone-assignment").await;
    let store = f.store();
    for (id, name) in [(WORKSPACE, "Studio"), (OTHER_WORKSPACE, "Annex")] {
        store
            .with_principal("test")
            .create_workspace_at(
                entorhinal_core::CreateWorkspaceRequest {
                    workspace_id: id.into(),
                    name: name.into(),
                },
                700,
            )
            .unwrap();
    }
    f.seed(UNPLACED, "Notes", None, &[]);
    let place = json!({"projectId":UNPLACED,"workspaceId":WORKSPACE,"requestKey":"phone-place"});
    let no_stamp = (83, 1);
    f.fixture.handler.route_admissions().insert(
        no_stamp,
        RouteAdmission::from_bind(Some(crate::tests::reserved("callosum")), None),
    );
    assert_eq!(
        refusal(f.fixture.outcome(no_stamp, ASSIGN, place.clone()).await)["code"],
        "write_not_permitted"
    );
    f.bind_paired(PAIRED_PHONE, crate::tests::phone_stamp(None))
        .await;
    let unplace = json!({"projectId":UNPLACED,"workspaceId":null,"requestKey":"phone-unplace"});
    assert_eq!(
        refusal(f.fixture.outcome(PAIRED_PHONE, ASSIGN, unplace).await)["code"],
        "write_not_permitted"
    );
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 0);

    let placed = f
        .record("place", PAIRED_PHONE, ASSIGN, place.clone(), None)
        .await;
    assert_eq!(placed["result"]["workspaceId"], WORKSPACE);
    assert_prompt(
        &f,
        1,
        &["Move project \"Notes\" into the workspace \"Studio\" on \"this computer\"?"],
    );
    assert_eq!(
        f.prompt.words.lock().unwrap().as_ref().unwrap()["code"],
        "ask_move_project_to_workspace"
    );
    assert_eq!(
        f.record("replay", PAIRED_PHONE, ASSIGN, place, None).await,
        placed
    );
    let wrong =
        json!({"projectId":UNPLACED,"workspaceId":OTHER_WORKSPACE,"requestKey":"phone-place"});
    assert_eq!(
        refusal(f.fixture.outcome(PAIRED_PHONE, ASSIGN, wrong).await)["code"],
        "request_key_conflict"
    );
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 1);

    let move_to_annex =
        json!({"projectId":UNPLACED,"workspaceId":OTHER_WORKSPACE,"requestKey":"phone-move"});
    let moved = f
        .record("move", PAIRED_PHONE, ASSIGN, move_to_annex, None)
        .await;
    assert_eq!(moved["result"]["workspaceId"], OTHER_WORKSPACE);
    assert_prompt(
        &f,
        2,
        &["Move project \"Notes\" into the workspace \"Annex\""],
    );
    record_assignment_refusals(&mut f).await;
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 2);
    f.publish("phone-assignment.json");
}

async fn record_assignment_refusals(f: &mut Place) {
    use crate::record_creation::ASSIGN;

    f.seed(PROJECT, "Atlas", Some(WORKSPACE), &[]);
    f.seed("pj-sketches", "Sketches", Some(OTHER_WORKSPACE), &[]);
    f.cutover().await;
    f.agent(HEAD, json!({"role":"head","name":"CIRRUS","tag":"Lead","project_id":PROJECT,"request_key":"atlas-head"}));
    f.agent(OTHER_HEAD, json!({"role":"head","name":"Cirrus","tag":"Lead","project_id":"pj-sketches","request_key":"sketches-head"}));
    f.agent(WORKSPACE_HEAD, json!({"role":"workspace_head","name":"Beacon","tag":"Lead","workspace_id":WORKSPACE,"request_key":"studio-head"}));

    let move_atlas =
        |key| json!({"projectId":PROJECT,"workspaceId":OTHER_WORKSPACE,"requestKey":key});
    let taken = f
        .record(
            "name-taken",
            PAIRED_PHONE,
            ASSIGN,
            move_atlas("phone-move-taken"),
            Some("name_conflict"),
        )
        .await;
    assert_eq!(
        taken["detail"],
        json!({
            "agent_id":HEAD,"holder_agent_id":OTHER_HEAD,"workspace_id":OTHER_WORKSPACE,
            "causes":[{"module":"entorhinal","code":"name_taken_in_workspace","group":"settings",
                       "values":{"name":"Cirrus","workspace":"Annex","project":"Sketches"}}],
        })
    );

    f.fixture.success(CORE, "agent.set_supervisor", json!({"agent_id":HEAD,"supervisor_agent_id":WORKSPACE_HEAD,"request_key":"link-atlas-head"})).await;
    let linked = f
        .record(
            "one-crossing-link",
            PAIRED_PHONE,
            ASSIGN,
            move_atlas("phone-move-one-link"),
            Some("invalid_supervisor"),
        )
        .await;
    let first = json!({"module":"entorhinal","code":"reports_across_workspaces","group":"settings",
                       "values":{"fonso":"CIRRUS","supervisor":"Beacon","workspace":"Studio"}});
    assert_eq!(
        linked["detail"],
        json!({"reason":"supervisor_link_crosses_workspace","links":[HEAD],"causes":[first]})
    );

    let second = "agent_0000000000000002";
    let third = "agent_0000000000000003";
    let fourth = "agent_0000000000000004";
    // The normal creation path permits one live head. Seed additional legacy
    // rows in this scratch store to record how a refusal summarizes many links.
    f.store().apply_entry("fixture.multiple_heads", "{}", "fixture", None, |tx| {
        tx.execute_batch("DROP INDEX uq_live_head")?;
        for (id, name) in [(fourth, "Comet"), (third, "Ember"), (second, "Flint")] {
            tx.execute(
                "INSERT INTO agent(agent_id,name,tag,role,project_id,supervisor_agent_id,created_at_ms,updated_at_ms)
                 VALUES(?1,?2,'Lead','head',?3,?4,700,700)",
                [id, name, PROJECT, WORKSPACE_HEAD],
            )?;
        }
        Ok(())
    }).unwrap();
    let linked = f
        .record(
            "four-crossing-links",
            PAIRED_PHONE,
            ASSIGN,
            move_atlas("phone-move-four-links"),
            Some("invalid_supervisor"),
        )
        .await;
    assert_eq!(
        linked["detail"],
        json!({
            "reason":"supervisor_link_crosses_workspace","links":[HEAD,second,third,fourth],
            "causes":[first,
                      {"module":"entorhinal","code":"reports_across_workspaces","group":"settings",
                       "values":{"fonso":"Flint","supervisor":"Beacon","workspace":"Studio"}},
                      {"module":"entorhinal","code":"more_reports_across_workspaces","group":"settings","values":{"count":2}}],
        })
    );
}

#[tokio::test]
async fn phone_assignment_checks_conflicts_before_and_after_the_question() {
    use crate::record_creation::ASSIGN;
    let f = Place::new("phone-assignment-conflicts").await;
    f.seed(PROJECT, "Atlas", Some(WORKSPACE), &[]);
    f.seed("pj-annex", "Annex", Some(OTHER_WORKSPACE), &[]);
    f.cutover().await;
    f.agent(HEAD, json!({"role":"head","name":"CLOUD","tag":"Lead","project_id":PROJECT,"request_key":"atlas-head"}));
    f.agent(OTHER_HEAD, json!({"role":"head","name":"Cloud","tag":"Lead","project_id":"pj-annex","request_key":"annex-head"}));
    f.agent(WORKSPACE_HEAD, json!({"role":"workspace_head","name":"Beacon","tag":"Lead","workspace_id":WORKSPACE,"request_key":"studio-head"}));
    f.bind_paired(PAIRED_PHONE, crate::tests::phone_stamp(None))
        .await;
    let params =
        json!({"projectId":PROJECT,"workspaceId":OTHER_WORKSPACE,"requestKey":"phone-move-atlas"});
    let conflict = f
        .fixture
        .outcome(PAIRED_PHONE, ASSIGN, params.clone())
        .await;
    assert_eq!(refusal(conflict)["code"], "name_conflict");
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 0);

    f.fixture
        .success(
            CORE,
            "agent.rename",
            rename(OTHER_HEAD, "Mist", "release-annex-name"),
        )
        .await;
    let stale = f
        .during_prompt_on(PAIRED_PHONE, ASSIGN, params.clone(), async {
            f.fixture
                .success(
                    CORE,
                    "agent.rename",
                    rename(OTHER_HEAD, "Cloud", "reclaim-annex-name"),
                )
                .await;
            Some(Ok(()))
        })
        .await;
    let stale = refusal(stale);
    assert_eq!(stale["code"], "operator_approval_stale");
    assert_eq!(
        stale["detail"],
        json!({
            "causes":[{"module":"entorhinal","code":"name_taken_in_workspace","group":"settings",
                       "values":{"name":"Cloud","workspace":OTHER_WORKSPACE,"project":"Annex"}}],
        })
    );

    f.fixture
        .success(
            CORE,
            "agent.rename",
            rename(OTHER_HEAD, "Mist", "release-again"),
        )
        .await;
    let stale = refusal(f.during_prompt_on(PAIRED_PHONE, ASSIGN, params, async {
        f.fixture.success(CORE, "agent.set_supervisor", json!({"agent_id":HEAD,"supervisor_agent_id":WORKSPACE_HEAD,"request_key":"link-atlas-head"})).await;
        Some(Ok(()))
    }).await);
    assert_eq!(stale["code"], "operator_approval_stale");
    assert_eq!(
        stale["detail"],
        json!({
            "causes":[{"module":"entorhinal","code":"reports_across_workspaces","group":"settings",
                       "values":{"fonso":"CLOUD","supervisor":"Beacon","workspace":WORKSPACE}}],
        })
    );
    let projects = f.fixture.success(DIRECT, "enumerate", json!({})).await;
    let atlas = projects["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|project| project["projectId"] == PROJECT)
        .unwrap();
    assert_eq!(atlas["workspaceId"], WORKSPACE);
}

#[tokio::test]
async fn phone_creation_matches_published_file() {
    let mut f = Place::new("phone-creation").await;
    f.bind_paired(PAIRED_PHONE, crate::tests::phone_stamp(None))
        .await;
    let store = f.store();
    let workspace_params = json!({"name":"  Studio  ","requestKey":"phone-ws"});
    let workspace_reply = f
        .record(
            "workspace",
            PAIRED_PHONE,
            CREATE,
            workspace_params.clone(),
            None,
        )
        .await;
    let workspace = workspace_reply["result"]["workspaceId"].as_str().unwrap();
    assert_eq!(workspace_reply["result"]["name"], "Studio");
    assert_prompt(&f, 1, &["workspace", "Studio", "computer"]);
    let replay = f
        .record(
            "workspace-replay",
            PAIRED_PHONE,
            CREATE,
            workspace_params,
            None,
        )
        .await;
    assert_eq!(replay, workspace_reply);
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 1);

    let existing = json!({"name":"\u{2003}Workspace project\u{2003}","projectId":"pj-phone-existing","roots":[],"workspaceId":workspace,"requestKey":"phone-existing"});
    let reply = f
        .record(
            "project-existing-workspace",
            PAIRED_PHONE,
            "register",
            existing,
            None,
        )
        .await;
    assert_eq!(reply["result"]["name"], "Workspace project");
    assert_eq!(reply["result"]["workspaceId"], workspace);
    assert_eq!(reply["result"]["rootless"], true);
    assert_prompt(
        &f,
        2,
        &["project", "Workspace project", "Studio", "computer"],
    );

    let new = json!({"name":"Garden","projectId":"pj-phone-both","workspace":{"name":" Home "},"requestKey":"phone-both"});
    let outcome = f
        .during_prompt_on(PAIRED_PHONE, "register", new.clone(), async {
            assert_eq!(
                f.fixture.success(DIRECT, "enumerate", json!({})).await["workspaces"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
            Some(Ok(()))
        })
        .await;
    let reply = f.record_outcome(
        "project-new-workspace",
        PAIRED_PHONE,
        "register",
        new.clone(),
        None,
        outcome,
    );
    let home = reply["result"]["workspaceId"].as_str().unwrap();
    assert_ne!(home, workspace);
    assert_prompt(
        &f,
        3,
        &["project", "Garden", "new workspace", "Home", "computer"],
    );
    let replay = f
        .record("project-replay", PAIRED_PHONE, "register", new, None)
        .await;
    assert_eq!(replay, reply);
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 3);

    let unplaced = f.record("project-no-workspace", PAIRED_PHONE, "register", json!({"name":"Loose notes","projectId":"pj-phone-unplaced","roots":[],"requestKey":"phone-unplaced"}), None).await;
    assert!(unplaced["result"].get("workspaceId").is_none());
    assert_prompt(&f, 4, &["project", "Loose notes", "computer"]);
    for (case, method, params, code, detail) in [
        (
            "roots",
            "register",
            json!({"name":"Rooted","roots":["/folder"]}),
            "write_not_permitted",
            Value::Null,
        ),
        (
            "empty",
            "register",
            json!({"name":" \u{2003} "}),
            "invalid_name",
            json!({"field":"name","reason":"empty"}),
        ),
        (
            "too-long",
            CREATE,
            json!({"name":"é".repeat(81),"requestKey":"bad"}),
            "invalid_name",
            json!({"field":"name","reason":"too_long","max":80}),
        ),
        (
            "invisible",
            "register",
            json!({"name":"New","workspace":{"name":"A\u{202e}B"}}),
            "invalid_name",
            json!({"field":"workspace","reason":"characters"}),
        ),
        (
            "project-name-taken",
            "register",
            json!({"name":"  WORKSPACE PROJECT ","workspaceId":workspace}),
            "name_taken",
            json!({"project_id":"pj-phone-existing"}),
        ),
        (
            "workspace-name-taken",
            "register",
            json!({"name":"New","workspace":{"name":" sTuDiO "}}),
            "name_taken",
            json!({"workspace_id":workspace}),
        ),
        (
            "workspace-gone",
            "register",
            json!({"name":"New","workspaceId":"wk-missing"}),
            "unknown_workspace",
            Value::Null,
        ),
        (
            "both-workspace-fields",
            "register",
            json!({"name":"New","workspaceId":workspace,"workspace":{"name":"New"}}),
            "invalid_params",
            Value::Null,
        ),
    ] {
        let refusal = f
            .record(case, PAIRED_PHONE, method, params, Some(code))
            .await;
        assert_eq!(refusal["detail"], detail, "{case}");
        assert_eq!(f.prompt.count.load(Ordering::Relaxed), 4, "{case}");
    }
    let generation = store.generation().unwrap();
    for (case, decision, code) in [
        (
            "declined",
            OperatorConfirmError::Declined,
            "operator_declined",
        ),
        (
            "unavailable",
            OperatorConfirmError::PresenceUnavailable,
            "operator_presence_unavailable",
        ),
    ] {
        let params =
            json!({"name":"Not created","workspace":{"name":"Not created"},"requestKey":case});
        let outcome = f
            .during_prompt_on(PAIRED_PHONE, "register", params.clone(), async {
                Some(Err(decision))
            })
            .await;
        f.record_outcome(case, PAIRED_PHONE, "register", params, Some(code), outcome);
        assert_eq!(store.generation().unwrap(), generation);
    }

    let listed = f.fixture.success(DIRECT, "enumerate", json!({})).await;
    assert_eq!(listed["workspaces"].as_array().unwrap().len(), 2);
    assert_eq!(listed["projects"].as_array().unwrap().len(), 3);
    assert!(listed["projects"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["projectId"] == "pj-phone-both" && entry["workspaceId"] == home));
    assert!(store.verify().unwrap().ok);
    for record in &mut f.records {
        *record = record
            .replace(workspace, "wk-phone-studio")
            .replace(home, "wk-phone-home");
    }
    f.publish("phone-creation.json");
}

fn assert_prompt(f: &Place, count: usize, fragments: &[&str]) {
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), count);
    assert_eq!(*f.prompt.route.lock().unwrap(), Some(PAIRED_PHONE));
    let summary = f.prompt.summary.lock().unwrap();
    for part in fragments {
        assert!(summary.contains(part), "{part} not in {summary}");
    }
    assert!(summary.chars().count() <= 200, "{summary}");
    let words = f.prompt.words.lock().unwrap();
    let words = words.as_ref().expect("a phone question is also a phrase");
    assert_eq!(words["module"], "entorhinal");
    for value in words["values"].as_object().unwrap().values() {
        assert!(summary.contains(&format!("\"{}\"", value.as_str().unwrap())));
    }
}

#[tokio::test]
async fn phone_creation_keys_replay_only_the_same_content_and_refusals_do_not_reserve_keys() {
    let f = Place::new("phone-creation-keys").await;
    f.bind_paired(PAIRED_PHONE, crate::tests::phone_stamp(None))
        .await;
    let store = f.store();
    for method in ["register", CREATE] {
        let params = |name: &str, suffix: &str| json!({"name":name,"requestKey":format!("{method}-{suffix}")});
        let success_name = format!("Made by {method}");
        let before = store.generation().unwrap();
        let prompts = f.prompt.count.load(Ordering::Relaxed);
        let invalid = f
            .fixture
            .outcome(PAIRED_PHONE, method, params("  ", "name"))
            .await;
        assert_eq!(refusal(invalid)["code"], "invalid_name");
        assert_eq!(store.generation().unwrap(), before);
        assert_eq!(f.prompt.count.load(Ordering::Relaxed), prompts);

        let result = f
            .fixture
            .success(PAIRED_PHONE, method, params(&success_name, "name"))
            .await;
        let replay = f
            .fixture
            .success(
                PAIRED_PHONE,
                method,
                params(&format!("\u{2003}{success_name}  "), "name"),
            )
            .await;
        assert_eq!(replay, result);
        let saved = store.generation().unwrap();
        // Even a name that would normally fail validation conflicts with an
        // already used key rather than inviting a fresh write or prompt.
        let conflict = f
            .fixture
            .outcome(PAIRED_PHONE, method, params("  ", "name"))
            .await;
        assert_eq!(refusal(conflict)["code"], "request_key_conflict");
        assert_eq!(store.generation().unwrap(), saved);
        assert_eq!(f.prompt.count.load(Ordering::Relaxed), prompts + 1);

        for (case, decision, code) in [
            (
                "declined",
                OperatorConfirmError::Declined,
                "operator_declined",
            ),
            (
                "unavailable",
                OperatorConfirmError::PresenceUnavailable,
                "operator_presence_unavailable",
            ),
        ] {
            let before = store.generation().unwrap();
            let called = f
                .during_prompt_on(
                    PAIRED_PHONE,
                    method,
                    params(&format!("Not made by {method}: {case}"), case),
                    async { Some(Err(decision)) },
                )
                .await;
            assert_eq!(refusal(called)["code"], code);
            assert_eq!(store.generation().unwrap(), before);
            let retry = f
                .fixture
                .success(
                    PAIRED_PHONE,
                    method,
                    params(&format!("Made by {method}: {case}"), case),
                )
                .await;
            assert_eq!(retry["name"], format!("Made by {method}: {case}"));
        }
    }
}

#[tokio::test]
async fn phone_creation_concurrent_identical_keys_prompt_once_and_return_one_id() {
    let f = Place::new("phone-creation-concurrent").await;
    f.bind_paired(PAIRED_PHONE, crate::tests::phone_stamp(None))
        .await;
    for (count, (method, id_field)) in [("register", "projectId"), (CREATE, "workspaceId")]
        .into_iter()
        .enumerate()
    {
        let params = json!({"name":format!("Concurrent {method}"),"requestKey":method});
        let (entered, answer) = f.prompt.hold();
        let mut first = Box::pin(f.fixture.success(PAIRED_PHONE, method, params.clone()));
        tokio::select! {
            _ = &mut first => panic!("the first request completed before the prompt"),
            result = entered => result.unwrap(),
        }
        let mut second = Box::pin(f.fixture.success(PAIRED_PHONE, method, params));
        tokio::select! {
            biased;
            _ = &mut second => panic!("the duplicate did not wait for the pending reply"),
            _ = tokio::task::yield_now() => {},
        }
        assert_eq!(f.prompt.count.load(Ordering::Relaxed), count + 1);
        answer.send(Ok(())).unwrap();
        let (first, second) = tokio::join!(first, second);
        assert!(first[id_field].is_string());
        assert_eq!(first, second);
        assert_eq!(f.prompt.count.load(Ordering::Relaxed), count + 1);
    }
    let rows = f.fixture.success(DIRECT, "enumerate", json!({})).await;
    assert_eq!(rows["projects"].as_array().unwrap().len(), 1);
    assert_eq!(rows["workspaces"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn phone_creation_requires_a_paired_phone_stamp_and_fits_long_names() {
    let f = Place::new("phone-creation-admission").await;
    let sim = (82, 1);
    let no_stamp = (83, 1);
    f.bind_paired(sim, crate::tests::device_stamp(FederatedPeerClass::Sim))
        .await;
    f.fixture.handler.route_admissions().insert(
        no_stamp,
        RouteAdmission::from_bind(Some(crate::tests::reserved("callosum")), None),
    );
    for route in [sim, no_stamp, READER, CORE] {
        for (method, params) in [
            ("register", json!({"name":"New","roots":[]})),
            (CREATE, json!({"name":"New","requestKey":"new"})),
        ] {
            // The local executive retains its existing project registration rights.
            if route == CORE && method == "register" {
                continue;
            }
            assert_eq!(
                refusal(f.fixture.outcome(route, method, params).await)["code"],
                "write_not_permitted"
            );
        }
    }
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 0);
    f.bind_paired(PAIRED_PHONE, crate::tests::phone_stamp(None))
        .await;
    for domain in [json!("@scope/test"), Value::Null] {
        let outcome = f
            .fixture
            .outcome(
                PAIRED_PHONE,
                "register",
                json!({"name":"New","roots":[],"domain":domain}),
            )
            .await;
        let error = refusal(outcome);
        assert_eq!(error["code"], "invalid_params");
        assert!(error["message"].as_str().unwrap().contains("domain"));
    }
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 0);
    let project = format!("Start{}End", "æ".repeat(72));
    let workspace = format!("Home{}Tail", "界".repeat(72));
    let reply = f
        .fixture
        .success(
            PAIRED_PHONE,
            "register",
            json!({"name":project,"workspace":{"name":workspace},"requestKey":"long"}),
        )
        .await;
    assert_eq!(reply["name"], project);
    assert_prompt(&f, 1, &["Start", "End", "Home", "Tail", "…", "computer"]);
    let projects = f.fixture.success(DIRECT, "enumerate", json!({})).await;
    assert_eq!(projects["workspaces"][0]["name"], workspace);

    f.bind_paired(PAIRED_DESKTOP, crate::tests::app_stamp())
        .await;
    for (route, key) in [(DIRECT, "local"), (PAIRED_DESKTOP, "desktop")] {
        let reply = f
            .fixture
            .success(
                route,
                CREATE,
                json!({"name":"Made on the computer","requestKey":key}),
            )
            .await;
        assert_eq!(reply["name"], "Made on the computer");
        assert_eq!(*f.prompt.route.lock().unwrap(), Some(route));
    }
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 3);
}
