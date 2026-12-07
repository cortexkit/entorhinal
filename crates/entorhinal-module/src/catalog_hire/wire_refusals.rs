use super::*;

async fn refuse(f: &Fixture, records: &mut Vec<String>, code: &str, input: Value) -> Value {
    let reply = record(
        code,
        "agent.create",
        &input,
        hire(f, "agent.create", input.clone()).await,
        records,
    );
    assert_eq!(reply["code"], code, "{reply}");
    reply
}

#[tokio::test]
async fn catalog_hire_app_approval_requires_one_valid_source() {
    let mut f = fixture().await;
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    *f.consumers.consumer.check_reply.lock().unwrap() =
        card_picks_case("check_answer_with_picks")["reply"].clone();
    let review = offered(&f, request(PERSONA, "prepare-approval-shape", None)).await;
    for (ask, approval) in [
        (None, None),
        (Some(json!(null)), Some(json!({"app":true}))),
        (Some(json!("legacy")), Some(json!(null))),
        (None, Some(json!(null))),
        (None, Some(json!({"app":false}))),
        (None, Some(json!({"app":true,"ask_id":"nested"}))),
        (None, Some(json!({"ask_id":" "}))),
        (Some(json!(" ")), None),
    ] {
        let mut input = create(&review, "check-approval-shape");
        let fields = input["install"].as_object_mut().unwrap();
        fields.remove("ask_id");
        if let Some(ask) = ask {
            fields.insert("ask_id".into(), ask);
        }
        if let Some(approval) = approval {
            fields.insert("approval".into(), approval);
        }
        assert_eq!(
            error_code(hire(&f, "agent.create", input).await),
            "invalid_request"
        );
    }
    assert!(f.store().agent_row(AGENT).unwrap().is_none());
    let mut input = create(&review, "nested-ask");
    let fields = input["install"].as_object_mut().unwrap();
    fields.remove("ask_id");
    fields.insert("approval".into(), json!({"ask_id":"nested-ask-id"}));
    fields.insert(
        "selections".into(),
        card_picks_case("approve_answer")["request"]["selections"].clone(),
    );
    *confirm.refusal.lock().unwrap() = Some(OperatorConfirmError::Declined);
    let installed = result(hire(&f, "agent.create", input).await);
    let saved = f
        .store()
        .catalog_generation(installed["install"]["generation"].as_str().unwrap(), AGENT)
        .unwrap();
    assert_eq!(saved.installed_by.as_deref(), Some("hire"));
    assert_eq!(saved.card_id.as_deref(), Some("nested-ask-id"));
    assert!(confirm.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_hire_final_refusals_match_published_file() {
    let mut f = fixture().await;
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let picks = card_picks_case("check_answer_with_picks")["reply"].clone();
    *f.consumers.consumer.check_reply.lock().unwrap() = picks.clone();
    let review = offered(&f, request(PERSONA, "prepare-refusals", None)).await;
    let mut records = Vec::new();
    let template = app_create(&review, "create-refusals");
    let before = f.store().generation().unwrap();

    let reply = record(
        "caller_forbidden",
        "agent.create",
        &template,
        app(&f, "agent.create", template.clone()).await,
        &mut records,
    );
    assert_eq!(reply["code"], "caller_forbidden");
    let route = (134, 1);
    let mut stamp = f.tools.stamp(0);
    stamp.attributes.flow_id = Some("flow".into());
    f.tools.handler.route_admissions().insert(
        route,
        crate::RouteAdmission::from_bind(Some(crate::tests::reserved("prefrontal")), Some(&stamp)),
    );
    let body = json!({"method":"agent.create","params":template}).to_string();
    let reply = record(
        "flow_scope_not_admitted",
        "agent.create",
        &template,
        f.tools
            .handler
            .handle_served_request(body.as_bytes(), route)
            .await,
        &mut records,
    );
    assert_eq!(reply["code"], "flow_scope_not_admitted");

    let mut both = template.clone();
    both["install"]["ask_id"] = json!("legacy-ask");
    refuse(&f, &mut records, "invalid_request", both).await;
    for (code, field, value) in [
        ("request_key_required", "request_key", Value::Null),
        ("invalid_request_key", "request_key", json!("non-ascii-ö")),
        ("invalid_name", "name", json!("")),
        ("invalid_tag", "tag", json!("")),
        ("invalid_role_shape", "role", json!("assistant")),
        ("invalid_supervisor", "supervisor_agent_id", json!(OTHER)),
        ("name_conflict", "name", json!("hiree")),
        ("agent_project_taken", "role", json!("head")),
    ] {
        let mut input = template.clone();
        input[field] = value;
        refuse(&f, &mut records, code, input).await;
    }
    refuse(&f, &mut records, "pick_invalid", template.clone()).await;
    assert!(confirm.calls.lock().unwrap().is_empty());

    for (code, reply) in [
        ("consumer_refused", json!({"ok":false,"refusals":[]})),
        ("consumer_contract_violation", json!({"ok":true})),
        (
            "card_facts_too_large",
            json!({"ok":true,"card_section":"Persona","card_facts":{"text":"a".repeat(32_769)}}),
        ),
        (
            "card_picks_too_large",
            json!({"ok":true,"card_section":"Persona","card_picks":{"sections":[{"label":"a".repeat(512)}]}}),
        ),
    ] {
        *f.consumers.consumer.check_reply.lock().unwrap() = reply;
        refuse(&f, &mut records, code, template.clone()).await;
    }
    assert_eq!(f.store().generation().unwrap(), before);
    assert!(f.store().agent_row(AGENT).unwrap().is_none());

    *f.consumers.consumer.check_reply.lock().unwrap() = picks;
    let mut wrong_digest = template.clone();
    wrong_digest["install"]["review_digest"] = json!("0".repeat(64));
    refuse(&f, &mut records, "review_changed", wrong_digest).await;
    f.tools.handler.clock = expired_clock;
    refuse(&f, &mut records, "review_expired", template.clone()).await;
    f.tools.handler.clock = clock;

    let mut gone = request(PERSONA, "prepare-gone-project", Some(OTHER));
    gone["project_id"] = json!("gone-project");
    let gone = offered(&f, gone).await;
    let mut input = app_create(&gone, "create-gone-project");
    input["project_id"] = json!("gone-project");
    refuse(&f, &mut records, "not_found", input).await;

    let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    // A public grant needs a live agent. Seed trust for the reserved id to
    // exercise trust loss between the offer and the create with no live agent.
    let fingerprint = vectors("record")["keys"]["trusted"]["fingerprint"]
        .as_str()
        .unwrap()
        .to_owned();
    db.execute(
        "INSERT INTO catalog_publisher_grant VALUES ('test-grant',?1,'install',?2,'[]',1,NULL,NULL)",
        rusqlite::params![fingerprint, OTHER],
    )
    .unwrap();
    let trusted = offered(
        &f,
        request(OUTSIDE, "prepare-before-trust-loss", Some(OTHER)),
    )
    .await;
    db.execute(
        "UPDATE catalog_publisher_grant SET revoked_at_ms=100 WHERE id='test-grant'",
        [],
    )
    .unwrap();
    refuse(
        &f,
        &mut records,
        "publisher_not_trusted",
        app_create(&trusted, "create-after-trust-loss"),
    )
    .await;

    db.execute("DELETE FROM project_workspace WHERE project_id='P'", [])
        .unwrap();
    refuse(&f, &mut records, "unresolved_workspace", template.clone()).await;
    crate::served_vectors::seed_agent(&db, AGENT, "Occupied id", None, false, false);
    refuse(&f, &mut records, "agent_id_taken", template).await;

    normalize_review_ids(&mut records, &[review, gone, trusted]);
    for entry in &mut records {
        *entry = entry.replace(&f.tools.agents[2], "agent-<existing-head>");
    }
    published_file("catalog-hire-v1", "refusals.json", records);
}
