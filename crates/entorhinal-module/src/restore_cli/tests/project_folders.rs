use super::*;
use crate::restore_cli::fleet_fixtures::{folder_fixture, project_fixture};

#[tokio::test]
async fn restore_cli_replacement_names_missing_project_folders_with_or_without_a_local_store() {
    for existing in [false, true] {
        let placed = replacement_project_folders(existing, false, false).await;
        assert_eq!(
            json!(placed.todo),
            json!([{
                "code":"projects_need_folder", "group":"settings",
                "values":{"projects":{"names":["Atlas", "Base", "Zebra"],"total":3},"count":3}
            }])
        );
        assert_eq!(
            placed.extra["todo_sentences"]["projects_need_folder"],
            "‹Atlas›, ‹Base› and ‹Zebra› need a folder on this computer: the old one was on the lost computer."
        );
    }
}

#[tokio::test]
async fn restore_cli_replacement_omits_todo_when_project_folders_exist_or_are_not_needed() {
    for own_backup in [false, true] {
        let placed = replacement_project_folders(false, own_backup, !own_backup).await;
        assert!(placed.todo.is_empty());
        assert!(!placed.extra.contains_key("todo_sentences"));
    }
}

async fn replacement_project_folders(
    existing: bool,
    own_backup: bool,
    folderless_only: bool,
) -> Answer {
    let scratch = ScratchDir::new("restore-cli-replacement-project-folders");
    let root = scratch.path();
    let data = root.join("destination");
    let source = root.join("source");
    let folder = root.join("handoff");
    let undo = root.join("undo");
    if existing {
        let local = RegistryStore::open(&descriptor(&data)).unwrap();
        local
            .check_store_origin(Some("synthetic-replacement"), 1)
            .unwrap();
    }
    let origin = if own_backup {
        "synthetic-replacement"
    } else {
        "synthetic-lost"
    };
    let lost = RegistryStore::open(&descriptor(&source)).unwrap();
    lost.check_store_origin(Some(origin), 1).unwrap();
    lost.apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    lost.with_principal("direct")
        .create_workspace_at(
            entorhinal_core::CreateWorkspaceRequest {
                workspace_id: "W".into(),
                name: "Projects".into(),
            },
            1,
        )
        .unwrap();
    for (number, name, rootless) in [
        (1, "Zebra", false),
        (2, "Atlas", false),
        (3, "Base", false),
        (4, "Paper", true),
    ] {
        if folderless_only && !rootless {
            continue;
        }
        let roots = if rootless {
            Vec::new()
        } else {
            let path = root.join(name);
            fs::create_dir(&path).unwrap();
            vec![RegistryStore::canonical_mutation_root(path.to_str().unwrap()).unwrap()]
        };
        let id = format!("pj-0123456789abcd0{number}");
        lost.register(entorhinal_core::RegisterRequest {
            project_id: Some(id.clone()),
            name: name.into(),
            workspace_id: Some("W".into()),
            roots,
            ..Default::default()
        })
        .unwrap();
        let reply: Value = serde_json::from_slice(&lost.with_principal("reserved:prefrontal-core").agent_mutation(
            "agent.create",
            json!({"role":"head", "name":name, "tag":"test", "project_id":id, "request_key":name}),
            1,
        ).unwrap()).unwrap();
        let agent = reply["result"]["agent"]["agent_id"]
            .as_str()
            .unwrap_or_else(|| panic!("{reply}"));
        lost.record_hub_kv(
            &format!("residence.{agent}"),
            1,
            Some((b"observed claim", Some(&json!({"holder":origin})))),
            1,
        )
        .unwrap();
    }
    drop(lost);

    let mut step = snapshot_step(
        &folder,
        &undo,
        &data,
        &source.join("store.db"),
        None,
        Phase::Place,
    );
    if own_backup {
        let mut entry = cortexkit_restore::folder::FolderEntry::new(STORE_ENTRY, "store-entry");
        entry.to = Some("store.db".into());
        entry.to_is = Some("file".into());
        let mut handoff = Handoff::new(MODULE_ID, vec![entry]).with_undo(undo.to_str().unwrap());
        handoff.this_computer = true;
        handoff.write(&folder).unwrap();
        step.document_sha256 = Some(handoff.document_sha256().unwrap());
    }
    let mut verified = reply(RUN, step, None, false, vec![]);
    if own_backup {
        let plan = verified.plan.as_mut().unwrap();
        plan.this_computer = true;
        verified.plan_sha256 = Some(plan.canonical_digest().unwrap());
    }
    let client = TestRun(Mutex::new(verified));
    let place = call(
        CallKind::TakeOver {
            folder,
            replace: existing,
        },
        true,
    );
    let placed = run_json(&place, &client, None).await.answer;
    assert_eq!(placed.result, AnswerResult::Placed, "{placed:?}");
    assert_eq!(placed.sentence, "The local store was restored.");
    let watch = data.join("restore-takeover.json");
    if !own_backup && !folderless_only && !placed.todo.is_empty() {
        assert!(!placed.pending_start());
        fs::remove_file(&watch).unwrap();
        let before_retry = fs::read(data.join("store.db")).unwrap();
        let repeated = run_json(&place, &client, None).await.answer;
        assert_eq!(repeated, placed);
        assert_eq!(fs::read(data.join("store.db")).unwrap(), before_retry);
        assert!(watch.exists());

        let started = RegistryStore::open(&descriptor(&data)).unwrap();
        started
            .check_store_origin(Some("synthetic-replacement"), 2)
            .unwrap();
        started
            .apply_entry("fixture.started", "{}", "test", None, |_| Ok(()))
            .unwrap();
        assert_eq!(run_json(&place, &client, None).await.answer, placed);
        for (number, name) in [(1, "Zebra"), (2, "Atlas"), (3, "Base")] {
            folder_fixture(
                &started,
                &format!("pj-0123456789abcd0{number}"),
                &root.join(name),
            );
        }
        let repeated = run_json(&place, &client, None).await.answer;
        assert_eq!(repeated.result, AnswerResult::Placed, "{repeated:?}");
        assert_eq!(repeated.undo, placed.undo);
        assert_eq!(repeated.comes_back, placed.comes_back);
        assert!(repeated.todo.is_empty());
        drop(started);

        client.0.lock().unwrap().step.as_mut().unwrap().phase = Phase::Undo;
        let undone = run_json(&call(CallKind::Undo { folder: undo }, true), &client, None)
            .await
            .answer;
        assert_eq!(undone.result, AnswerResult::Undone, "{undone:?}");
        assert!(!watch.exists());
    }
    placed
}

#[tokio::test]
async fn restore_cli_names_only_backed_projects_of_returning_fonsos_without_a_folder_here() {
    let scratch = ScratchDir::new("restore-cli-project-folders");
    let root = scratch.path();
    let data = root.join("destination");
    let source = root.join("source");
    let folder = root.join("handoff");
    let undo = root.join("undo");
    let members = [
        ("synthetic-replacement", None, false),
        ("synthetic-lost", Some("Lost laptop"), false),
        ("peer", None, false),
    ];
    let here = fleet_fixture(&data, "synthetic-replacement", "fleet-shared", &members);
    let lost = fleet_fixture(&source, "synthetic-lost", "fleet-shared", &members);
    for (id, name, holder) in [
        ("atlas", "Atlas", json!("synthetic-lost")),
        ("base", "Base", json!("synthetic-lost")),
        ("paper", "Paper", json!("synthetic-lost")),
        ("remote", "Remote", json!("peer")),
        ("archive", "Archive", json!({"kind":"archive"})),
        ("removed", "Removed", json!("synthetic-lost")),
    ] {
        project_fixture(&lost, id, name, id == "paper", Some((id, holder)));
        if id != "paper" {
            folder_fixture(&lost, id, &source.join(id));
        }
        if id != "removed" {
            project_fixture(&here, id, name, id == "paper", None);
        }
    }
    here.apply_entry("fixture.removed_project", "{}", "test", None, |tx| {
        tx.execute(
            "INSERT INTO removed_project VALUES('removed','Removed',1)",
            [],
        )?;
        Ok(())
    })
    .unwrap();
    let here_folder = root.join("exists");
    fs::create_dir(&here_folder).unwrap();
    folder_fixture(&here, "base", &here_folder);
    folder_fixture(&here, "atlas", &root.join("missing"));
    drop((here, lost));

    let step = snapshot_step(
        &folder,
        &undo,
        &data,
        &source.join("store.db"),
        None,
        Phase::Place,
    );
    let client = TestRun(Mutex::new(reply(RUN, step, None, false, vec![])));
    let placed = run_json(
        &call(
            CallKind::TakeOver {
                folder,
                replace: false,
            },
            true,
        ),
        &client,
        None,
    )
    .await
    .answer;
    assert_eq!(placed.result, AnswerResult::Placed, "{placed:?}");
    assert_eq!(placed.todo.len(), 2);
    assert_eq!(placed.todo[0].code, "fonsos_waiting_for_fleet");
    assert_eq!(
        json!(placed.todo[1]),
        json!({
            "code":"projects_need_folder", "group":"settings",
            "values":{"projects":{"names":["Atlas"],"total":1},"count":1}
        })
    );
    assert_eq!(
        placed.extra["todo_sentences"]["projects_need_folder"],
        "‹Atlas› needs a folder on this computer: the old one was on the lost computer."
    );
    assert_eq!(
        placed.extra["todo_sentences"]["fonsos_waiting_for_fleet"],
        placed.sentence
    );
    let saved: serde_json::Value =
        serde_json::from_slice(&fs::read(data.join("restore-takeover.json")).unwrap()).unwrap();
    assert_eq!(saved["project_folders"], json!(["atlas"]));

    client.0.lock().unwrap().step.as_mut().unwrap().phase = Phase::Undo;
    let undone = run_json(&call(CallKind::Undo { folder: undo }, true), &client, None)
        .await
        .answer;
    assert_eq!(undone.result, AnswerResult::Undone);
    let saved: serde_json::Value =
        serde_json::from_slice(&fs::read(data.join("restore-takeover.json")).unwrap()).unwrap();
    assert!(saved.get("project_folders").is_none());
}
