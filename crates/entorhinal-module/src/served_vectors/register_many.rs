//! Recorded replies and checks for registering many projects after one prompt.

use super::*;
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    register_many::METHOD,
};
use std::sync::Mutex;

const DIR: &str = "project-register-many-v1";
const APP: RouteKey = (961, 1);
const PHONE: RouteKey = (962, 1);
const FLOW: RouteKey = (963, 1);

type Decision = Result<(), OperatorConfirmError>;

#[derive(Clone, Debug, PartialEq)]
struct Asked {
    route: RouteKey,
    /// The named operation the daemon may skip, or none for a required prompt.
    operation: Option<String>,
    summary: String,
}

struct Prompt {
    asked: Mutex<Vec<Asked>>,
    answer: Mutex<Decision>,
}

impl Prompt {
    fn answer(&self, decision: Decision) {
        *self.answer.lock().unwrap() = decision;
    }

    fn take(&self) -> Vec<Asked> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }

    fn ask(&self, summary: &str, route: RouteKey, operation: Option<&str>) -> Decision {
        self.asked.lock().unwrap().push(Asked {
            route,
            operation: operation.map(str::to_owned),
            summary: summary.into(),
        });
        *self.answer.lock().unwrap()
    }
}

#[async_trait::async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(&self, summary: &str, route: RouteKey) -> Decision {
        self.ask(summary, route, None)
    }

    async fn confirm_operation(&self, summary: &str, route: RouteKey, op: &str) -> Decision {
        self.ask(summary, route, Some(op))
    }
}

struct Import {
    fixture: Fixture,
    prompt: Arc<Prompt>,
    root: String,
    records: Vec<String>,
}

impl Import {
    async fn new(label: &str) -> Self {
        // A long macOS per-user temporary path would not fit in a prompt.
        let root = if cfg!(target_os = "macos") {
            "/tmp".into()
        } else {
            std::env::temp_dir()
        };
        let prompt = Arc::new(Prompt {
            asked: Mutex::default(),
            answer: Mutex::new(Ok(())),
        });
        let fixture = Fixture::empty_in(&root, label, prompt.clone());
        fixture.settle_startup_jobs().await;
        fixture
            .handler
            .health
            .origin
            .set_daemon(Some("ab".repeat(16)));
        let mut flow = crate::tests::app_stamp();
        flow.attributes.flow_id = Some("sample-flow".into());
        for (route, stamp) in [
            (APP, crate::tests::app_stamp()),
            (PHONE, crate::tests::phone_stamp(None)),
            (FLOW, flow),
        ] {
            fixture.handler.route_admissions().insert(
                route,
                RouteAdmission::from_bind(Some(reserved("callosum")), Some(&stamp)),
            );
        }
        let root = crate::tests::canonical_test_path(&fixture.dir)
            .to_str()
            .unwrap()
            .to_owned();
        Self {
            fixture,
            prompt,
            root,
            records: vec![],
        }
    }

    fn path(&self, name: &str) -> String {
        Path::new(&self.root)
            .join(name)
            .to_str()
            .unwrap()
            .to_owned()
    }

    fn folder(&self, name: &str) -> String {
        let path = self.path(name);
        std::fs::create_dir(&path).unwrap();
        path
    }

    fn store(&self) -> RegistryStore {
        self.fixture
            .handler
            .with_store(|store| Ok(store.clone()))
            .unwrap()
    }

    async fn call(&self, route: RouteKey, params: Value) -> Result<Vec<u8>, Value> {
        match self.fixture.outcome(route, METHOD, params).await {
            HandlerOutcome::Response(body) => Ok(body),
            outcome => Err(refusal(outcome)),
        }
    }

    async fn refused(&self, route: RouteKey, params: Value) -> String {
        let error = self.call(route, params).await.unwrap_err();
        error["code"].as_str().unwrap().to_owned()
    }

    /// Call the operation and keep the served bytes with the prompts it caused.
    async fn record(&mut self, case: &str, route: RouteKey, params: Value) -> Value {
        let reply = match self.call(route, params.clone()).await {
            Ok(body) => String::from_utf8(body).unwrap(),
            Err(error) => error.to_string(),
        };
        let caller = match route {
            DIRECT => "local",
            APP => "paired-desktop",
            PHONE => "paired-phone",
            _ => "flow",
        };
        let prompts: Vec<_> = self
            .prompt
            .take()
            .into_iter()
            .map(|asked| {
                assert_eq!(asked.route, route, "the prompt goes to the asking computer");
                json!({"operation":asked.operation,"summary":asked.summary})
            })
            .collect();
        let record = format!(
            "  {{\"case\":{},\"caller\":{},\"method\":{},\"request\":{params},\"prompts\":{},\"reply\":{reply}}}",
            json!(case),
            json!(caller),
            json!(METHOD),
            json!(prompts),
        );
        // Windows joins fixture paths with backslashes, which JSON encodes as
        // `\\`; normalize the separator after the fixture root to match the
        // recorded POSIX samples.
        self.records.push(
            record
                .replace(&json_string_contents(&self.root), "/fixture")
                .replace("/fixture\\\\", "/fixture/"),
        );
        serde_json::from_str(&reply).unwrap()
    }

    fn assert_empty(&self) {
        let store = self.store();
        let listed = store.enumerate(None).unwrap();
        assert!(listed.projects.is_empty() && listed.workspaces.is_empty());
        assert_eq!(store.generation().unwrap(), 0);
    }

    fn journal_count(&self, op: &str) -> usize {
        let entries = self.store().journal_tail(0, 1000).unwrap().entries;
        entries.iter().filter(|entry| entry.op == op).count()
    }
}

fn small(key: &str) -> Value {
    json!({"requestKey":key,"newWorkspaces":[{"workspaceId":"wk-studio","name":"Studio"}],
        "projects":[{"projectId":"pj-alpha","name":"alpha","workspaceId":"wk-studio"},
            {"projectId":"pj-beta","name":"beta"}]})
}

#[tokio::test]
async fn register_many_mixed_batch_reports_each_entry_and_replays_exact_bytes() {
    let mut f = Import::new("register-many-mixed").await;
    let owned = f.folder("owned");
    f.fixture
        .handler
        .seed_project(
            json!({"projectId":"pj-owner","name":"owner","workspaceId":"wk-taken","roots":[owned]}),
            "reserved:prefrontal",
        )
        .unwrap();
    let alpha = f.folder("alpha");
    let params = json!({
        "requestKey":"import-1",
        "newWorkspaces":[{"workspaceId":"wk-studio","name":"Studio"},{"workspaceId":"wk-taken","name":"Taken"}],
        "projects":[
            {"projectId":"pj-alpha","name":"alpha","workspaceId":"wk-studio","roots":[alpha]},
            {"projectId":"pj-gone","name":"gone","roots":[f.path("missing")]},
            {"projectId":"pj-rival","name":"rival","roots":[owned]},
            {"projectId":"pj-stray","name":"stray","workspaceId":" wk-taken "},
            {"projectId":"pj-last","name":"last","domain":"@example/software"},
        ],
    });
    let first = f.record("mixed-batch", DIRECT, params.clone()).await;
    let reply = &first["result"];
    assert_eq!(
        reply["workspaces"][0],
        json!({"status":"created","workspaceId":"wk-studio","name":"Studio"})
    );
    assert_eq!(reply["workspaces"][1]["status"], "refused");
    assert_eq!(reply["workspaces"][1]["workspaceId"], "wk-taken");
    assert_eq!(
        reply["workspaces"][1]["error"],
        json!({"code":"workspace_exists","message":"wk-taken"})
    );
    let projects = reply["projects"].as_array().unwrap();
    assert_eq!(projects[0]["status"], "registered");
    assert_eq!(projects[0]["project"]["projectId"], "pj-alpha");
    assert_eq!(
        projects[0]["project"]["folderApprovals"][0]["state"],
        "approved"
    );
    for (row, name, code) in [
        (1, "gone", "root_not_found"),
        (2, "rival", "root_conflict"),
        (3, "stray", "workspace_not_created"),
    ] {
        assert_eq!(projects[row]["status"], "refused");
        assert_eq!(projects[row]["name"], name);
        assert_eq!(projects[row]["error"]["code"], code);
    }
    assert!(projects[1]["error"].get("detail").is_none());
    assert_eq!(
        projects[2]["error"]["detail"],
        json!({"project_id":"pj-owner"})
    );
    assert_eq!(
        projects[3]["error"]["detail"],
        json!({"workspace_id":"wk-taken"})
    );
    assert_eq!(projects[4]["project"]["projectId"], "pj-last");

    let store = f.store();
    let ids: Vec<_> = store
        .enumerate(None)
        .unwrap()
        .projects
        .into_iter()
        .map(|project| project.project_id)
        .collect();
    assert_eq!(ids, ["pj-alpha", "pj-last", "pj-owner"]);
    assert_eq!(
        store.enumerate(Some("wk-taken")).unwrap().projects.len(),
        1,
        "no project joined the workspace that was already there"
    );
    assert_eq!(f.journal_count("create_workspace"), 1);

    // An identical request, from any admitted route, returns the saved bytes.
    let generation = store.generation().unwrap();
    let replay = f.record("replay", DIRECT, params.clone()).await;
    assert_eq!(replay, first);
    assert_eq!(
        f.call(APP, params.clone()).await.unwrap(),
        f.call(DIRECT, params).await.unwrap()
    );
    assert!(f.prompt.take().is_empty());
    assert_eq!(store.generation().unwrap(), generation);
    assert!(store.verify().unwrap().ok);
    assert!(store.rebuild().unwrap().replay.ok);
    published_file(DIR, "mixed-batch.json", f.records.split_off(0));
}

#[tokio::test]
async fn register_many_entries_match_single_registration() {
    let single = Import::new("register-many-single").await;
    let batch = Import::new("register-many-batch").await;
    let entry = |f: &Import| json!({"projectId":"pj-a","name":"a","label":"main","domain":"@example/software","workspaceId":"wk","roots":[f.folder("a")],"actor":"desktop"});
    let params = entry(&single);
    let mut one = single
        .fixture
        .success(DIRECT, "register", params.clone())
        .await;
    let body = batch
        .call(DIRECT, json!({"requestKey":"k","projects":[entry(&batch)]}))
        .await
        .unwrap();
    let mut many: Value = serde_json::from_slice(&body).unwrap();
    let many = many["result"]["projects"][0]["project"].take();
    let text = one.to_string().replace(
        &json_string_contents(&single.root),
        &json_string_contents(&batch.root),
    );
    one = serde_json::from_str(&text).unwrap();
    assert_eq!(many, one);
    let actors = |f: &Import| -> Vec<_> {
        let entries = f.store().journal_tail(0, 100).unwrap().entries;
        entries
            .into_iter()
            .map(|entry| (entry.op, entry.actor, entry.principal))
            .collect()
    };
    assert_eq!(actors(&batch), actors(&single));
}

#[tokio::test]
async fn register_many_declined_and_timed_out_create_nothing() {
    for (file, decision, code) in [
        (
            "declined.json",
            OperatorConfirmError::Declined,
            "operator_declined",
        ),
        (
            "timed-out.json",
            OperatorConfirmError::PresenceUnavailableWithReason("timeout"),
            "operator_presence_unavailable",
        ),
    ] {
        let mut f = Import::new("register-many-refused").await;
        f.prompt.answer(Err(decision));
        let case = file.trim_end_matches(".json");
        let refused = f.record(case, DIRECT, small("import-1")).await;
        assert_eq!(refused["code"], code);
        f.assert_empty();

        // No reply was saved, so the same key asks again and can succeed.
        f.prompt.answer(Ok(()));
        let retried = f.record("retry", DIRECT, small("import-1")).await;
        assert_eq!(retried["result"]["projects"][1]["status"], "registered");
        published_file(DIR, file, f.records.split_off(0));
    }
}

#[tokio::test(start_paused = true)]
async fn register_many_unanswered_prompt_times_out_before_any_write() {
    struct Silent;
    #[async_trait::async_trait]
    impl OperatorConfirmer for Silent {
        async fn confirm_operator(&self, _: &str, _: RouteKey) -> Decision {
            std::future::pending().await
        }
    }
    let mut f = Import::new("register-many-silent").await;
    f.fixture.handler.operator_confirmer = Arc::new(Silent);
    let refused = f.call(DIRECT, small("import-1")).await.unwrap_err();
    assert_eq!(refused["code"], "operator_presence_unavailable");
    assert_eq!(refused["detail"], json!({"reason":"timeout"}));
    f.assert_empty();
}

#[tokio::test]
async fn register_many_reused_key_refuses_before_prompting() {
    let mut f = Import::new("register-many-reused").await;
    f.record("first", DIRECT, small("import-1")).await;
    let generation = f.store().generation().unwrap();
    let mut changed = small("import-1");
    changed["projects"][1]["name"] = json!("gamma");
    let refused = f.record("request-key-reused", DIRECT, changed).await;
    assert_eq!(refused["code"], "request_key_reused");
    assert_eq!(f.store().generation().unwrap(), generation);
    let last = f.records.last().unwrap();
    assert!(last.contains("\"prompts\":[]"), "{last}");
    published_file(DIR, "request-key-reused.json", f.records.split_off(0));
}

#[tokio::test]
async fn register_many_paired_desktop_confirms_on_the_asking_computer() {
    let mut f = Import::new("register-many-paired").await;
    f.record("paired-desktop", APP, small("import-1")).await;
    // `record` checks the route. A named operation could be skipped by the daemon.
    let asked = f.records.last().unwrap();
    assert!(asked.contains("\"operation\":null"), "{asked}");
    assert!(
        asked.contains("on ‹computer abababab›, asked from"),
        "{asked}"
    );
    let entries = f.store().journal_tail(0, 100).unwrap().entries;
    assert!(entries
        .iter()
        .filter(|entry| matches!(entry.op.as_str(), "create_workspace" | "register"))
        .all(|entry| entry.principal.as_deref() == Some("reserved:callosum")));

    let generation = f.store().generation().unwrap();
    for (case, route, code) in [
        ("phone-refused", PHONE, "write_not_permitted"),
        ("flow-refused", FLOW, "flow_scope_not_admitted"),
    ] {
        let refused = f.record(case, route, small("import-2")).await;
        assert_eq!(refused["code"], code);
    }
    assert_eq!(
        f.refused(CORE, small("import-2")).await,
        "write_not_permitted"
    );
    assert!(f.prompt.take().is_empty());
    assert_eq!(f.store().generation().unwrap(), generation);
    published_file(DIR, "paired-desktop.json", f.records.split_off(0));

    f.call(DIRECT, small("import-3")).await.unwrap();
    assert_eq!(f.prompt.take()[0].operation.as_deref(), Some(METHOD));
}

#[tokio::test]
async fn register_many_bounds_and_shapes_refuse_before_prompting() {
    let f = Import::new("register-many-bounds").await;
    let many = |n: usize| {
        (0..n)
            .map(|i| json!({"name":format!("p{i}")}))
            .collect::<Vec<_>>()
    };
    let workspaces = |n: usize| {
        (0..n)
            .map(|i| json!({"workspaceId":format!("w{i}"),"name":"W"}))
            .collect::<Vec<_>>()
    };
    for params in [
        json!({"requestKey":"k","projects":[]}),
        json!({"requestKey":"k","projects":many(201)}),
        json!({"requestKey":"k","projects":many(1),"newWorkspaces":workspaces(201)}),
        json!({"requestKey":"  ","projects":many(1)}),
        json!({"requestKey":"k".repeat(201),"projects":many(1)}),
        json!({"projects":many(1)}),
        json!({"requestKey":"k","projects":[{"name":"a","requestKey":"b"}]}),
        json!({"requestKey":"k","projects":many(1),"newWorkspaces":[{"workspaceId":"w","name":"A"},{"workspaceId":"w ","name":"B"}]}),
    ] {
        assert_eq!(f.refused(DIRECT, params).await, "invalid_params");
    }
    assert!(f.prompt.take().is_empty());
    f.assert_empty();
}

#[tokio::test]
async fn register_many_storage_fault_saves_no_reply_and_the_same_key_resumes() {
    let f = Import::new("register-many-fault").await;
    let sql = |text: &str| {
        Connection::open(f.fixture.dir.join("store.db"))
            .unwrap()
            .execute_batch(text)
            .unwrap();
    };
    sql("CREATE TRIGGER refuse_beta BEFORE INSERT ON project WHEN NEW.name='beta' BEGIN SELECT RAISE(ABORT,'disk fault'); END;");
    assert_eq!(f.refused(DIRECT, small("import-1")).await, "storage_error");
    assert_eq!(f.store().enumerate(None).unwrap().projects.len(), 1);
    assert_eq!(f.prompt.take().len(), 1);

    // Different entries under the same key must not get the first try's replies.
    let mut changed = small("import-1");
    changed["newWorkspaces"] = json!([]);
    changed["projects"] = json!([{"projectId":"pj-other","name":"other"}]);
    let other: Value = serde_json::from_slice(&f.call(DIRECT, changed).await.unwrap()).unwrap();
    assert_eq!(
        other["result"]["projects"][0]["project"]["projectId"],
        "pj-other"
    );
    assert_eq!(f.prompt.take().len(), 1);

    let f2 = Import::new("register-many-resume").await;
    let sql = |text: &str| {
        Connection::open(f2.fixture.dir.join("store.db"))
            .unwrap()
            .execute_batch(text)
            .unwrap();
    };
    sql("CREATE TRIGGER refuse_beta BEFORE INSERT ON project WHEN NEW.name='beta' BEGIN SELECT RAISE(ABORT,'disk fault'); END;");
    assert_eq!(f2.refused(DIRECT, small("import-1")).await, "storage_error");
    sql("DROP TRIGGER refuse_beta;");
    let resumed: Value =
        serde_json::from_slice(&f2.call(DIRECT, small("import-1")).await.unwrap()).unwrap();
    assert_eq!(resumed["result"]["workspaces"][0]["status"], "created");
    for row in resumed["result"]["projects"].as_array().unwrap() {
        assert_eq!(row["status"], "registered");
    }
    assert_eq!(f2.prompt.take().len(), 2);
    assert_eq!(f2.journal_count("create_workspace"), 1);
    assert_eq!(f2.journal_count("register"), 2);
}

#[tokio::test]
async fn register_many_closed_route_stops_the_batch_without_a_reply() {
    let f = Import::new("register-many-closed").await;
    let params = json!({"requestKey":"import-1","projects":(0..6).map(|i| json!({"projectId":format!("pj-{i}"),"name":format!("p{i}")})).collect::<Vec<_>>()});
    let committed = f.fixture.handler.commits.notified();
    let (reply, ()) = tokio::join!(f.call(DIRECT, params.clone()), async {
        committed.await;
        f.fixture.handler.route_admissions().remove(&DIRECT);
    });
    assert_eq!(reply.unwrap_err()["code"], "operator_declined");
    let written = f.store().enumerate(None).unwrap().projects.len();
    assert!((1..6).contains(&written), "{written} projects were written");

    f.fixture.handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    f.call(DIRECT, params).await.unwrap();
    assert_eq!(f.prompt.take().len(), 2, "no reply was saved to replay");
    assert_eq!(f.journal_count("register"), 6);
}
