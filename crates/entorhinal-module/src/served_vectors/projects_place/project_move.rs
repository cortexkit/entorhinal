use super::*;
use crate::record_creation::{ASSIGN, MOVE_PREVIEW};

const DEST: &str = "Workshop";
const EXTRA_HEADS: [(&str, &str); 3] = [
    ("agent_0000000000000002", "Larch"),
    ("agent_0000000000000003", "Willow"),
    ("agent_0000000000000004", "Alder"),
];

async fn setup(label: &str) -> Place {
    let f = Place::new(label).await;
    for (id, name) in [(WORKSPACE, "Home"), (OTHER_WORKSPACE, DEST)] {
        f.store()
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
    f.seed(PROJECT, "Juniper's project", Some(WORKSPACE), &[]);
    f.seed(UNPLACED, "Notes", None, &[]);
    f.cutover().await;
    f.agent(HEAD, json!({"role":"head","name":"Juniper","tag":"Lead","project_id":PROJECT,"request_key":"juniper"}));
    f.agent(WORKSPACE_HEAD, json!({"role":"workspace_head","name":"Cedar","tag":"Lead","workspace_id":WORKSPACE,"request_key":"cedar"}));
    f.bind_paired(PAIRED_PHONE, crate::tests::phone_stamp(None))
        .await;
    f
}

async fn link(f: &Place, supervisor: Option<&str>, key: &str) {
    f.fixture
        .success(
            CORE,
            "agent.set_supervisor",
            json!({
                "agent_id":HEAD,"supervisor_agent_id":supervisor,"request_key":key,
            }),
        )
        .await;
}

async fn multiple_heads(count: usize) -> Place {
    let f = setup(&format!("project-move-{count}-heads")).await;
    link(&f, Some(WORKSPACE_HEAD), "first-link").await;
    for (id, name) in EXTRA_HEADS.iter().take(count - 1) {
        f.agent(id, json!({"role":"hiree","name":name,"tag":"Lead","project_id":PROJECT,"request_key":name}));
    }
    // Older stores could have several heads. Start with valid claims so the
    // move writes claim and link changes just as it would for a single head.
    f.store()
        .apply_entry("fixture.multiple_heads", "{}", "fixture", None, |tx| {
            tx.execute_batch("DROP INDEX uq_live_head")?;
            for (id, _) in EXTRA_HEADS.iter().take(count - 1) {
                tx.execute(
                    "UPDATE agent SET role='head',supervisor_agent_id=?1 WHERE agent_id=?2",
                    [WORKSPACE_HEAD, id],
                )?;
            }
            Ok(())
        })
        .unwrap();
    f
}

fn preview_params(project: &str, workspace: &str) -> Value {
    json!({"project_id":project,"workspace_id":workspace})
}

async fn preview(f: &mut Place, case: &str, workspace: &str) -> Value {
    f.record(
        case,
        PAIRED_PHONE,
        MOVE_PREVIEW,
        preview_params(PROJECT, workspace),
        None,
    )
    .await["result"]
        .clone()
}

fn assignment(project: &str, key: &str, plan: &Value, end: bool) -> Value {
    let mut params = json!({
        "projectId":project,"workspaceId":OTHER_WORKSPACE,"requestKey":key,"planDigest":plan["plan_digest"],
    });
    if end {
        params["crossingLinks"] = json!("end");
    }
    params
}

fn record_question(f: &mut Place, case: &str) {
    let summary = f.prompt.summary.lock().unwrap().clone();
    let words = f.prompt.words.lock().unwrap().clone().unwrap();
    assert_eq!(words["code"], "ask_move_project_and_end_links");
    crate::phone_question::assert_words_listed(&words);
    assert!(summary.chars().count() <= entorhinal_core::agent::OPERATOR_SUMMARY_LIMIT);
    f.records.push(format!(
        "  {}",
        json!({"case":case, "question":{"summary":summary,"words":words}})
    ));
}

#[tokio::test]
async fn project_move_matches_published_file() {
    let mut f = setup("project-move").await;
    let before = f.store().generation().unwrap();
    let clear = preview(&mut f, "preview-clear", OTHER_WORKSPACE).await;
    assert_eq!(clear["fonsos"], json!([{"id":HEAD,"name":"Juniper"}]));
    assert_eq!(clear["blocked_by"], json!([]));
    assert_eq!(clear["crossing_links_total"], 0);
    let noop = preview(&mut f, "preview-already-there", WORKSPACE).await;
    assert_eq!(noop["from"], noop["to"]);
    assert_eq!(noop["crossing_links"], json!([]));
    assert_eq!(noop["blocked_by"], json!([]));
    for (case, project, workspace, code) in [
        (
            "preview-unknown-project",
            MISSING,
            OTHER_WORKSPACE,
            "not_found",
        ),
        (
            "preview-unknown-workspace",
            PROJECT,
            MISSING,
            "unknown_workspace",
        ),
    ] {
        f.record(
            case,
            PAIRED_PHONE,
            MOVE_PREVIEW,
            preview_params(project, workspace),
            Some(code),
        )
        .await;
    }
    assert_eq!(f.store().generation().unwrap(), before);
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 0);
    f.bind_paired(PAIRED_DESKTOP, crate::tests::app_stamp())
        .await;
    assert_eq!(
        f.fixture
            .success(
                PAIRED_DESKTOP,
                MOVE_PREVIEW,
                preview_params(PROJECT, OTHER_WORKSPACE)
            )
            .await,
        clear
    );

    f.agent(OTHER_HEAD, json!({"role":"workspace_head","name":"JUNIPER","tag":"Lead","workspace_id":OTHER_WORKSPACE,"request_key":"holder"}));
    let taken = preview(&mut f, "preview-taken-name", OTHER_WORKSPACE).await;
    assert_eq!(taken["crossing_links_total"], 0);
    assert_eq!(taken["blocked_by"][0]["code"], "name_taken_in_workspace");
    assert_eq!(taken["blocked_by"][0]["message"], "\"Workshop\" already has a Fonso called \"JUNIPER\". Rename one of them first, then move the project.");
    link(&f, Some(WORKSPACE_HEAD), "first-link").await;
    let both = preview(&mut f, "preview-link-and-taken-name", OTHER_WORKSPACE).await;
    assert_eq!(both["blocked_by"], taken["blocked_by"]);
    assert_eq!(
        both["crossing_links"],
        json!([{"fonso":"Juniper","supervisor":"Cedar","workspace":"Home"}])
    );
    f.record(
        "name-still-blocks-move",
        PAIRED_PHONE,
        ASSIGN,
        assignment(PROJECT, "name-conflict", &both, true),
        Some("name_conflict"),
    )
    .await;
    f.fixture
        .success(
            CORE,
            "agent.rename",
            rename(OTHER_HEAD, "Wren", "free-name"),
        )
        .await;
    let linked = preview(&mut f, "preview-link", OTHER_WORKSPACE).await;
    assert_eq!(linked["blocked_by"], json!([]));
    assert_eq!(linked["crossing_links"], both["crossing_links"]);

    let plain =
        json!({"projectId":PROJECT,"workspaceId":OTHER_WORKSPACE,"requestKey":"without-end"});
    f.record(
        "end-not-authorized",
        PAIRED_PHONE,
        ASSIGN,
        plain.clone(),
        Some("invalid_supervisor"),
    )
    .await;
    let mut wrong = plain.clone();
    wrong["crossingLinks"] = json!("keep");
    f.record(
        "invalid-crossing-links",
        PAIRED_PHONE,
        ASSIGN,
        wrong,
        Some("invalid_params"),
    )
    .await;
    let mut missing = plain;
    missing["crossingLinks"] = json!("end");
    f.record(
        "missing-plan-digest",
        PAIRED_PHONE,
        ASSIGN,
        missing,
        Some("invalid_params"),
    )
    .await;
    let mut clear_placement = assignment(PROJECT, "unplace-with-end", &linked, true);
    clear_placement["workspaceId"] = Value::Null;
    f.record(
        "end-without-destination",
        DIRECT,
        ASSIGN,
        clear_placement,
        Some("invalid_params"),
    )
    .await;
    let mut bad_digest = assignment(PROJECT, "bad-digest", &linked, true);
    bad_digest["planDigest"] = json!("xyz");
    f.record(
        "invalid-plan-digest",
        DIRECT,
        ASSIGN,
        bad_digest,
        Some("invalid_params"),
    )
    .await;

    let old = assignment(PROJECT, "old-digest", &clear, true);
    let stale = f
        .record(
            "digest-stale-before-question",
            DIRECT,
            ASSIGN,
            old,
            Some("operator_approval_stale"),
        )
        .await;
    assert_eq!(
        stale["detail"]["causes"][0]["code"],
        "reports_across_workspaces"
    );
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 0);
    let stale_during = assignment(PROJECT, "stale-during", &linked, true);
    let outcome = f
        .during_prompt_on(PAIRED_PHONE, ASSIGN, stale_during.clone(), async {
            link(&f, None, "end-link-while-asking").await;
            Some(Ok(()))
        })
        .await;
    let stale = f.record_outcome(
        "digest-stale-during-question",
        PAIRED_PHONE,
        ASSIGN,
        stale_during,
        Some("operator_approval_stale"),
        outcome,
    );
    assert_eq!(stale["detail"], Value::Null);
    record_question(&mut f, "one-link-question");
    link(&f, Some(WORKSPACE_HEAD), "restore-link").await;

    let params = assignment(PROJECT, "confirmed-end", &linked, true);
    let moved = f
        .record(
            "move-ending-link",
            PAIRED_PHONE,
            ASSIGN,
            params.clone(),
            None,
        )
        .await;
    assert_eq!(
        moved["result"]["endedLinks"],
        json!([{"agent_id":HEAD,"supervisor_agent_id":WORKSPACE_HEAD}])
    );
    let questions = f.prompt.count.load(Ordering::Relaxed);
    assert_eq!(
        f.record(
            "repeat-known-key",
            PAIRED_PHONE,
            ASSIGN,
            params.clone(),
            None
        )
        .await,
        moved
    );
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), questions);
    let mut changed = params.clone();
    changed.as_object_mut().unwrap().remove("crossingLinks");
    f.record(
        "repeat-without-crossing-links",
        PAIRED_PHONE,
        ASSIGN,
        changed,
        Some("request_key_conflict"),
    )
    .await;
    let mut changed = params;
    changed["workspaceId"] = json!(WORKSPACE);
    f.record(
        "repeat-with-other-destination",
        PAIRED_PHONE,
        ASSIGN,
        changed,
        Some("request_key_conflict"),
    )
    .await;

    let notes = f
        .record(
            "preview-unplaced",
            DIRECT,
            MOVE_PREVIEW,
            preview_params(UNPLACED, OTHER_WORKSPACE),
            None,
        )
        .await;
    assert!(notes["result"].get("from").is_none());
    let moved = f
        .record(
            "move-without-links",
            PAIRED_PHONE,
            ASSIGN,
            assignment(UNPLACED, "place-notes", &notes["result"], true),
            None,
        )
        .await;
    assert!(moved["result"].get("endedLinks").is_none());
    assert_eq!(
        f.prompt.words.lock().unwrap().as_ref().unwrap()["code"],
        "ask_move_project_to_workspace"
    );

    for count in [2, 4] {
        let mut multiple = multiple_heads(count).await;
        let plan = multiple
            .fixture
            .success(
                PAIRED_PHONE,
                MOVE_PREVIEW,
                preview_params(PROJECT, OTHER_WORKSPACE),
            )
            .await;
        let params = assignment(PROJECT, "end-multiple-links", &plan, true);
        multiple.fixture.success(PAIRED_PHONE, ASSIGN, params).await;
        record_question(
            &mut multiple,
            if count == 2 {
                "two-link-question"
            } else {
                "four-link-question"
            },
        );
        f.records.append(&mut multiple.records);
    }
    f.publish("project-move.json");
}

#[tokio::test]
async fn project_move_ends_all_three_heads_links_on_a_local_desktop() {
    let f = multiple_heads(3).await;
    let plan = f
        .fixture
        .success(
            DIRECT,
            MOVE_PREVIEW,
            preview_params(PROJECT, OTHER_WORKSPACE),
        )
        .await;
    let params = assignment(PROJECT, "end-three-links", &plan, true);
    assert_eq!(plan["crossing_links_total"], 3);
    let at_prompt = f
        .during_prompt(ASSIGN, params.clone(), async {
            assert_eq!(
                f.store()
                    .project_move_preview(PROJECT, OTHER_WORKSPACE)
                    .unwrap()["crossing_links_total"],
                3
            );
            Some(Ok(()))
        })
        .await;
    let HandlerOutcome::Response(bytes) = at_prompt else {
        panic!("expected a move reply")
    };
    let moved: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        moved["result"]["endedLinks"],
        json!([
            {"agent_id":HEAD,"supervisor_agent_id":WORKSPACE_HEAD},
            {"agent_id":EXTRA_HEADS[0].0,"supervisor_agent_id":WORKSPACE_HEAD},
            {"agent_id":EXTRA_HEADS[1].0,"supervisor_agent_id":WORKSPACE_HEAD},
        ])
    );
    let summary = f.prompt.summary.lock().unwrap().clone();
    assert!(summary.contains("\"Juniper\" then reports to you, not to \"Cedar\" (\"Home\")."));
    assert!(summary.contains("\"Larch\" then reports to you, not to \"Cedar\" (\"Home\")."));
    assert!(summary.contains("So does one more Fonso."));
    assert!(!summary.contains("Willow"));
    let snapshot = f.store().agent_snapshot().unwrap();
    let cleared = snapshot
        .agents
        .iter()
        .filter(|row| row.project_id.as_deref() == Some(PROJECT))
        .collect::<Vec<_>>();
    assert_eq!(cleared.len(), 3);
    assert!(cleared.iter().all(|row| row.supervisor_agent_id.is_none()));
    let moved_again = f.fixture.success(DIRECT, ASSIGN, params.clone()).await;
    assert_eq!(moved_again, moved["result"]);
    let mut without_end = params;
    without_end.as_object_mut().unwrap().remove("crossingLinks");
    let error = refusal(f.fixture.outcome(DIRECT, ASSIGN, without_end).await);
    assert_eq!(error["code"], "request_key_conflict");
}

#[tokio::test]
async fn project_move_preview_lists_every_taken_name_and_binds_the_complete_plan() {
    let f = multiple_heads(3).await;
    let preview = || {
        f.store()
            .project_move_preview(PROJECT, OTHER_WORKSPACE)
            .unwrap()
    };
    let original = preview();
    for (id, name) in [
        ("agent_0000000000000005", "LARCH"),
        ("agent_0000000000000006", "JUNIPER"),
    ] {
        f.agent(id, json!({"role":"workspace_head","name":name,"tag":"Lead","workspace_id":OTHER_WORKSPACE,"request_key":name}));
    }
    let blocked = preview();
    assert_ne!(original["plan_digest"], blocked["plan_digest"]);
    let names = blocked["blocked_by"]
        .as_array()
        .unwrap()
        .iter()
        .map(|cause| cause["values"]["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["JUNIPER", "LARCH"]);
    assert_eq!(blocked["crossing_links_total"], 3);
    let already_there = f.store().project_move_preview(PROJECT, WORKSPACE).unwrap();
    assert_eq!(already_there["crossing_links_total"], 0);
    assert_eq!(already_there["blocked_by"], json!([]));
}
