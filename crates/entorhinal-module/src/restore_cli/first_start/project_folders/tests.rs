use std::sync::{Arc, Mutex};

use cortexkit_restore::run::RestoreRunReply;
use cortexkit_test_support::ScratchDir;
use entorhinal_core::RegistryStore;
use serde_json::json;

use super::*;
use crate::restore_cli::{
    first_start::worker::drive,
    fleet_fixtures::{descriptor, folder_fixture, project_fixture},
};

const RUN: &str = "rr_restore_projects";

struct FakeService {
    success_reply: bool,
    attempts: Mutex<Vec<Result<bool, String>>>,
    fail_first: bool,
}

impl FakeService {
    fn new() -> Self {
        Self {
            success_reply: true,
            attempts: Mutex::default(),
            fail_first: false,
        }
    }
}

#[async_trait::async_trait]
impl Service for FakeService {
    async fn restore_run(&self, _: &str) -> Result<RestoreRunReply, HandlerError> {
        panic!("a completed takeover does not need authorization again")
    }

    async fn mark_done(&self, run: &str, code: &str) -> Result<bool, String> {
        assert_eq!((run, code), (RUN, FOLDERS_TODO));
        let mut attempts = self.attempts.lock().unwrap();
        let outcome = if self.fail_first && attempts.is_empty() {
            Err("service away".into())
        } else {
            Ok(self.success_reply)
        };
        attempts.push(outcome.clone());
        outcome
    }
}

fn saved_work(projects: &[&str]) -> Work {
    Work {
        run: RUN.into(),
        lost: "lost".into(),
        fleet: "fleet".into(),
        confirmed: BTreeSet::new(),
        projected: Vec::new(),
        lived_there: None,
        project_folders: Some(projects.iter().map(|id| (*id).into()).collect()),
        retire_names: BTreeMap::new(),
        plan_digest: "1".repeat(64),
        document_digest: "2".repeat(64),
        join_undo: None,
        stage: Stage::Complete {
            took: true,
            marked: true,
        },
    }
}

fn registry(data: &Path) -> (Arc<ProjectsHandler>, RegistryStore) {
    let handler = Arc::new(ProjectsHandler::with_runtime("replacement".into(), || 0));
    let store = RegistryStore::open(&descriptor(data)).unwrap();
    *handler.store.lock().unwrap() = Some(store.clone());
    (handler, store)
}

#[tokio::test]
async fn restore_project_folders_wait_for_last_folder_across_restart() {
    let scratch = ScratchDir::new("restore-projects-last-folder");
    let data = scratch.path();
    let service = FakeService::new();
    let (handler, store) = registry(data);
    for (id, name) in [("atlas", "Atlas"), ("base", "Base")] {
        project_fixture(&store, id, name, false, Some((id, json!("replacement"))));
    }
    saved_work(&["atlas", "base"]).write(data).unwrap();

    // Keep a single worker alive through the first notification, then restart it.
    let check_wait = Duration::from_millis(100);
    {
        let worker = drive(Arc::downgrade(&handler), data, &service, Instant::now());
        tokio::pin!(worker);
        assert!(time::timeout(check_wait, &mut worker).await.is_err());
        let path = data.join("atlas-folder");
        std::fs::create_dir(&path).unwrap();
        folder_fixture(&store, "atlas", &path);
        handler.commits.notify_waiters();
        assert!(time::timeout(check_wait, &mut worker).await.is_err());
        assert!(service.attempts.lock().unwrap().is_empty());
    }
    assert_eq!(
        Work::read(data).unwrap().unwrap().project_folders,
        saved_work(&["atlas", "base"]).project_folders
    );

    let worker = drive(Arc::downgrade(&handler), data, &service, Instant::now());
    tokio::pin!(worker);
    assert!(time::timeout(check_wait, &mut worker).await.is_err());
    let path = data.join("base-folder");
    std::fs::create_dir(&path).unwrap();
    folder_fixture(&store, "base", &path);
    handler.commits.notify_waiters();
    time::timeout(Duration::from_secs(5), &mut worker)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*service.attempts.lock().unwrap(), [Ok(true)]);
    assert!(Work::read(data).unwrap().unwrap().project_folders.is_none());
}

#[tokio::test]
async fn restore_project_folders_drop_a_project_whose_only_fonso_did_not_return() {
    let scratch = ScratchDir::new("restore-projects-not-returned");
    let data = scratch.path();
    let service = FakeService::new();
    let (handler, store) = registry(data);
    project_fixture(
        &store,
        "atlas",
        "Atlas",
        false,
        Some(("away", json!("peer"))),
    );
    project_fixture(
        &store,
        "base",
        "Base",
        false,
        Some(("returned", json!("replacement"))),
    );
    let mut work = saved_work(&["atlas"]);
    work.project_folders = after_take(
        &handler,
        &work.project_folders,
        &JoinedRestoreTakeResult {
            taken: vec!["returned".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(work.project_folders, Some(BTreeSet::new()));
    work.write(data).unwrap();
    drive(Arc::downgrade(&handler), data, &service, Instant::now())
        .await
        .unwrap();
    assert_eq!(*service.attempts.lock().unwrap(), [Ok(true)]);
}

#[tokio::test]
async fn restore_project_folders_read_an_older_saved_file_without_a_watch() {
    let scratch = ScratchDir::new("restore-projects-old-file");
    let data = scratch.path();
    let service = FakeService::new();
    let old = json!({
        "run":RUN,"lost":"lost","fleet":"fleet","confirmed":[],"projected":[],
        "retire_names":{},"plan_digest":"plan","document_digest":"backup",
        "stage":{"state":"complete","took":true,"marked":true}
    });
    std::fs::write(data.join("restore-takeover.json"), old.to_string()).unwrap();
    assert!(Work::read(data).unwrap().unwrap().project_folders.is_none());
    drive(Weak::new(), data, &service, Instant::now())
        .await
        .unwrap();
    assert!(service.attempts.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn restore_project_folders_retry_marking_when_service_returns() {
    let scratch = ScratchDir::new("restore-projects-retry");
    let data = scratch.path();
    let mut service = FakeService::new();
    service.fail_first = true;
    saved_work(&[]).write(data).unwrap();
    drive(Weak::new(), data, &service, Instant::now())
        .await
        .unwrap();
    assert_eq!(
        *service.attempts.lock().unwrap(),
        [Err("service away".into()), Ok(true)]
    );
    assert!(Work::read(data).unwrap().unwrap().project_folders.is_none());
}

#[tokio::test]
async fn restore_project_folders_stop_when_service_has_put_the_list_away() {
    let scratch = ScratchDir::new("restore-projects-dismissed");
    let data = scratch.path();
    let mut service = FakeService::new();
    service.success_reply = false;
    saved_work(&[]).write(data).unwrap();
    for _ in 0..2 {
        drive(Weak::new(), data, &service, Instant::now())
            .await
            .unwrap();
    }
    assert_eq!(*service.attempts.lock().unwrap(), [Ok(false)]);
    assert!(Work::read(data).unwrap().unwrap().project_folders.is_none());
}

#[test]
fn restore_project_folders_limit_displayed_names_but_keep_the_count() {
    let projects = (0..13)
        .map(|i| (i.to_string(), format!("Project {i:02}")))
        .collect();
    assert_eq!(
        json!(todo(projects).unwrap().0)["values"],
        json!({
            "projects": { "names": (0..10).map(|i| format!("Project {i:02}")).collect::<Vec<_>>(), "total": 13 },
            "count": 13
        })
    );
}

#[test]
fn restore_project_folders_say_in_a_terminal_which_projects_need_one() {
    let say = |names: &[&str], total| {
        sentence(
            &names.iter().map(|name| (*name).into()).collect::<Vec<_>>(),
            total,
        )
    };
    let end = "a folder on this computer: the old one was on the lost computer.";
    assert_eq!(say(&["Atlas"], 1), format!("‹Atlas› needs {end}"));
    assert_eq!(
        say(&["Atlas", "Base"], 2),
        format!("‹Atlas› and ‹Base› need {end}")
    );
    assert_eq!(
        say(&["Atlas", "Base"], 5),
        format!("‹Atlas›, ‹Base› and 3 more need {end}")
    );

    let long = "ä".repeat(cortexkit_causes::MAX_VALUE_TEXT_CHARS);
    let ten = vec![long.as_str(); 10];
    assert!(say(&ten, 13).chars().count() <= 600);
}
