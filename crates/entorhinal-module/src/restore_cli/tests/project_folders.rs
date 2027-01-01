use super::*;
use crate::restore_cli::fleet_fixtures::{folder_fixture, project_fixture};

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
