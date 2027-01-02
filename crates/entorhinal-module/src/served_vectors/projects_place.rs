use std::{
    collections::BTreeMap,
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use serde_json::json;
use tokio::sync::oneshot;

use super::{
    expected_file_id, published_file, refusal, Fixture, HandlerOutcome, Path, RouteKey, Value,
    CORE, DIRECT, HEAD, READER, READER_MODULE, RETIRED, UNKNOWN,
};
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    shared_write::OPERATOR_BOUND,
    RegistryStore,
};

const DIRECTORY: &str = "projects-place-v1";
#[path = "projects_place/phone_creation.rs"]
mod phone_creation;
#[path = "projects_place/project_move.rs"]
mod project_move;
const PAIRED_DESKTOP: RouteKey = (80, 1);
const PAIRED_PHONE: RouteKey = (81, 1);
const WORKSPACE: &str = "wk-studio";
const OTHER_WORKSPACE: &str = "wk-annex";
const PROJECT: &str = "pj-atlas";
const UNPLACED: &str = "pj-notes";
const WORKSPACE_HEAD: &str = "agent_0000000000000010";
const HIREE: &str = "agent_0000000000000011";
const OTHER_HEAD: &str = "agent_0000000000000012";
const MISSING: &str = "missing";
const PROMPT_MACHINE: &str = "a1b2c3d4e5f60718293a4b5c6d7e8f90";
const PROMPT_NAMESAKE: &str = "a1b2c3d4f5f60718293a4b5c6d7e8f91";

type Decision = Result<(), OperatorConfirmError>;
type HeldPrompt = (oneshot::Sender<()>, oneshot::Receiver<Decision>);

#[derive(Default)]
struct Prompt {
    count: AtomicUsize,
    next: Mutex<Option<HeldPrompt>>,
    summary: Mutex<String>,
    words: Mutex<Option<Value>>,
    route: Mutex<Option<RouteKey>>,
}

impl Prompt {
    fn hold(&self) -> (oneshot::Receiver<()>, oneshot::Sender<Decision>) {
        let (entered, wait) = oneshot::channel();
        let (reply, decision) = oneshot::channel();
        assert!(self
            .next
            .lock()
            .unwrap()
            .replace((entered, decision))
            .is_none());
        (wait, reply)
    }
}

#[async_trait::async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(&self, summary: &str, route: RouteKey) -> Decision {
        self.count.fetch_add(1, Ordering::Relaxed);
        *self.route.lock().unwrap() = Some(route);
        summary.clone_into(&mut self.summary.lock().unwrap());
        let next = self.next.lock().unwrap().take();
        if let Some((entered, decision)) = next {
            entered.send(()).unwrap();
            decision.await.unwrap()
        } else {
            Ok(())
        }
    }

    async fn confirm_operation(&self, summary: &str, route: RouteKey, _: &str) -> Decision {
        assert_ne!(
            route, PAIRED_PHONE,
            "phone folder approvals need an actual presence prompt"
        );
        self.confirm_operator(summary, route).await
    }

    async fn ask_operator(&self, summary: &str, words: Option<Value>, route: RouteKey) -> Decision {
        self.words.lock().unwrap().clone_from(&words);
        self.confirm_operator(summary, route).await
    }
}

struct Place {
    fixture: Fixture,
    prompt: Arc<Prompt>,
    paths: Vec<(String, String)>,
    file_ids: Vec<(String, String)>,
    // Samples that compare bindings across replies reuse aliases for the same epoch.
    epoch_aliases: Option<BTreeMap<String, usize>>,
    records: Vec<String>,
}

impl Place {
    async fn new(label: &str) -> Self {
        // Register prompts quote canonical paths. On macOS, the per-user
        // temporary directory can exhaust the prompt budget even for one root.
        let root = if cfg!(target_os = "macos") {
            "/tmp".into()
        } else {
            std::env::temp_dir()
        };
        Self::new_in(&root, label).await
    }

    async fn new_in(root: &Path, label: &str) -> Self {
        let prompt = Arc::new(Prompt::default());
        let fixture = Fixture::empty_in(root, label, prompt.clone());
        fixture.settle_startup_jobs().await;
        Self {
            fixture,
            prompt,
            paths: vec![],
            file_ids: vec![],
            epoch_aliases: None,
            records: vec![],
        }
    }

    fn store(&self) -> RegistryStore {
        self.fixture
            .handler
            .with_store(|store| Ok(store.clone()))
            .unwrap()
    }

    fn path(&mut self, label: &str) -> String {
        let path = crate::tests::canonical_test_path(&self.fixture.dir).join(label);
        let path = path.to_str().unwrap().to_owned();
        self.paths.push((path.clone(), format!("/fixture/{label}")));
        path
    }

    fn folder(&mut self, label: &str, checkout: bool) -> String {
        let root = self.path(label);
        if checkout {
            let git = Path::new(&root).join(".git");
            std::fs::create_dir_all(&git).unwrap();
            std::fs::write(git.join("config"), "[core]\n").unwrap();
            std::fs::write(
                git.join("cortexkit-root-incarnation"),
                format!("{}\n", "a".repeat(64)),
            )
            .unwrap();
        } else {
            std::fs::create_dir(&root).unwrap();
        }
        let id = expected_file_id(Path::new(&root));
        self.file_ids
            .push((id, format!("unix:1:{}", 100 + self.file_ids.len())));
        root
    }

    async fn bind_paired(&self, route: RouteKey, stamp: subc_protocol::scope::ScopeStamp) {
        use crate::{ModuleHandler, RouteBindRequest, RouteHandle};
        self.fixture
            .handler
            .on_bind(
                &RouteBindRequest::new(
                    RouteHandle::detached(route.0, route.1),
                    subc_protocol::RouteTarget::ToolProvider {
                        module_id: crate::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("paired-device", "test"),
                )
                .with_principal(crate::tests::reserved("callosum"))
                .with_scope(stamp),
            )
            .await;
    }

    fn seed(&self, project: &str, name: &str, workspace: Option<&str>, roots: &[&str]) {
        self.fixture
            .handler
            .seed_project(
                json!({"projectId":project,"name":name,"workspaceId":workspace,"roots":roots}),
                "reserved:prefrontal",
            )
            .unwrap();
    }

    async fn cutover(&self) {
        drop(self.fixture.snapshot());
        let imported = self.fixture.import().await;
        if !matches!(imported, HandlerOutcome::Response(_)) {
            panic!("cutover failed: {}", refusal(imported));
        }
    }

    fn agent(&self, id: &str, params: Value) {
        self.store()
            .with_principal("reserved:prefrontal")
            .agent_mutation_with_id("agent.create", params, 700, Some(id))
            .unwrap();
    }

    async fn record(
        &mut self,
        case: &str,
        route: RouteKey,
        method: &str,
        params: Value,
        code: Option<&str>,
    ) -> Value {
        let outcome = self.fixture.outcome(route, method, params.clone()).await;
        self.record_outcome(case, route, method, params, code, outcome)
    }

    fn record_outcome(
        &mut self,
        case: &str,
        route: RouteKey,
        method: &str,
        params: Value,
        code: Option<&str>,
        outcome: HandlerOutcome,
    ) -> Value {
        let (reply, decoded) = match outcome {
            HandlerOutcome::Response(bytes) => {
                assert_eq!(code, None, "{case} unexpectedly succeeded");
                let decoded = serde_json::from_slice::<Value>(&bytes).unwrap();
                (String::from_utf8(bytes).unwrap(), decoded)
            }
            other => {
                let error = refusal(other);
                assert_eq!(error["code"].as_str(), code, "{case}: {error}");
                (error.to_string(), error)
            }
        };
        let principal = match route {
            DIRECT => json!({"kind":"direct"}),
            READER => json!({"kind":"reserved","moduleId":READER_MODULE}),
            PAIRED_DESKTOP => json!({"kind":"reserved","moduleId":"callosum","peerClass":"app"}),
            PAIRED_PHONE => json!({"kind":"reserved","moduleId":"callosum","peerClass":"phone"}),
            _ => panic!("unknown sample route {route:?}"),
        };
        // Embed the served success bytes without reserializing the envelope.
        let record = format!(
            "  {{\"case\":{},\"request\":{},\"principal\":{principal},\"reply\":{reply}}}",
            json!(case),
            json!({"method":method,"params":params}),
        );
        let record = self.normalize(record, &decoded);
        self.records.push(record);
        decoded
    }

    fn normalize(&mut self, mut record: String, reply: &Value) -> String {
        for (path, stable) in &self.paths {
            record = record.replace(&super::json_string_contents(path), stable);
        }
        for (actual, stable) in &self.file_ids {
            record = record.replace(&json!(actual).to_string(), &json!(stable).to_string());
        }
        let roots = reply["result"]["projects"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|project| project["rootRecords"].as_array().into_iter().flatten());
        let approved_roots = reply["result"]["roots"].as_array().into_iter().flatten();
        for (index, entry) in std::iter::once(&reply["result"])
            .chain(roots)
            .chain(approved_roots)
            .enumerate()
        {
            if let Some(epoch) = entry["registrationEpoch"].as_str() {
                assert_eq!(epoch.len(), 32);
                assert!(epoch.bytes().all(|byte| byte.is_ascii_hexdigit()));
                let alias = if let Some(aliases) = &mut self.epoch_aliases {
                    let next = aliases.len() + 1;
                    *aliases.entry(epoch.to_owned()).or_insert(next)
                } else {
                    index + 1
                };
                record = record.replace(
                    &json!(epoch).to_string(),
                    &json!(format!("{alias:032x}")).to_string(),
                );
            }
        }
        // Checked-approval mismatches carry the compared epochs in
        // `detail: {expected, current}` without a `result` to alias above.
        // Alias them with the same map so error samples stay byte-stable and
        // keep `expected != current`.
        for key in ["expected", "current"] {
            if let Some(epoch) = reply["detail"][key].as_str() {
                if epoch.len() == 32 && epoch.bytes().all(|b| b.is_ascii_hexdigit()) {
                    let alias = if let Some(aliases) = &mut self.epoch_aliases {
                        let next = aliases.len() + 1;
                        *aliases.entry(epoch.to_owned()).or_insert(next)
                    } else {
                        // Without shared aliases, keep the wrong epoch as-is;
                        // result epochs above already used positional aliases.
                        continue;
                    };
                    record = record.replace(
                        &json!(epoch).to_string(),
                        &json!(format!("{alias:032x}")).to_string(),
                    );
                }
            }
        }
        record
    }

    async fn during_prompt(
        &self,
        method: &str,
        params: Value,
        decide: impl Future<Output = Option<Decision>>,
    ) -> HandlerOutcome {
        self.during_prompt_on(DIRECT, method, params, decide).await
    }

    async fn during_prompt_on(
        &self,
        route: RouteKey,
        method: &str,
        params: Value,
        decide: impl Future<Output = Option<Decision>>,
    ) -> HandlerOutcome {
        let (entered, reply) = self.prompt.hold();
        let mut call = Box::pin(self.fixture.outcome(route, method, params));
        tokio::select! {
            outcome = &mut call => panic!("{method} finished before prompting: {outcome:?}"),
            entered = entered => entered.unwrap(),
        }
        match decide.await {
            Some(decision) => {
                reply.send(decision).unwrap();
                call.await
            }
            None => {
                let outcome = call.await;
                drop(reply);
                outcome
            }
        }
    }

    async fn prompt_cases(&mut self, method: &str, params: Value) {
        for (case, decision, code) in [
            (
                "cancel",
                Some(Err(OperatorConfirmError::Declined)),
                "operator_declined",
            ),
            (
                "cant-show",
                Some(Err(OperatorConfirmError::PresenceUnavailable)),
                "operator_presence_unavailable",
            ),
            ("timeout", None, "operator_declined"),
        ] {
            let outcome = self
                .during_prompt(method, params.clone(), async {
                    if decision.is_none() {
                        tokio::time::pause();
                        tokio::time::advance(OPERATOR_BOUND + Duration::from_secs(1)).await;
                    }
                    decision
                })
                .await;
            if decision.is_none() {
                tokio::time::resume();
            }
            let case = format!("{method}-{case}");
            let refusal =
                self.record_outcome(&case, DIRECT, method, params.clone(), Some(code), outcome);
            assert!(refusal["detail"].is_null());
        }
    }

    fn publish(&mut self, file: &str) {
        published_file(DIRECTORY, file, std::mem::take(&mut self.records));
    }
}

#[tokio::test]
async fn list_matches_published_file() {
    let mut f = Place::new("served-projects-place-list").await;
    let workspace_root = f.folder("studio", false);
    let project_root = f.folder("atlas", true);
    let pending_root = f.folder("notes", true);
    f.store()
        .with_principal("direct")
        .create_workspace_at(
            entorhinal_core::CreateWorkspaceRequest {
                workspace_id: WORKSPACE.into(),
                name: "Studio".into(),
            },
            700,
        )
        .unwrap();
    f.fixture
        .success(
            DIRECT,
            "register",
            json!({
                "projectId":PROJECT,"name":"Atlas","workspaceId":WORKSPACE,
                "roots":[project_root],"domain":"@example/atlas-domain",
            }),
        )
        .await;
    f.seed(UNPLACED, "Field Notes", None, &[&pending_root]);
    f.store().bind_root(&pending_root, "fixture").unwrap();
    f.fixture
        .success(
            DIRECT,
            "set_workspace_root",
            json!({"workspaceId":WORKSPACE,"root":workspace_root}),
        )
        .await;
    f.cutover().await;
    f.agent(
        WORKSPACE_HEAD,
        json!({"role":"workspace_head","name":"Morgan","tag":"Studio lead",
        "workspace_id":WORKSPACE,"request_key":"studio-head"}),
    );
    f.agent(
        HEAD,
        json!({"role":"head","name":"Mira","tag":"Atlas lead",
        "project_id":PROJECT,"request_key":"atlas-head"}),
    );
    f.agent(
        HIREE,
        json!({"role":"hiree","name":"Neri","tag":"Research helper",
        "project_id":PROJECT,"supervisor_agent_id":HEAD,"request_key":"atlas-hiree"}),
    );
    let pack = json!({"name":"@example/atlas-memory","version":"1.0.0",
        "manifest_sha256":"a".repeat(64),"archive_sha256":"b".repeat(64),
        "publisher_fingerprint":"c".repeat(64)});
    f.store()
        .with_principal("operator")
        .set_project_pack_for_test(json!({"op":"project_pack.set",
        "project_id":PROJECT,"pack":pack,"set_at_ms":700,"set_by":"operator"}))
        .unwrap();

    let list = f.record("list", DIRECT, "enumerate", json!({}), None).await;
    let workspace = &list["result"]["workspaces"][0];
    assert_eq!(workspace["workspaceId"], WORKSPACE);
    assert_eq!(workspace["name"], "Studio");
    assert_eq!(
        workspace["fileId"],
        expected_file_id(Path::new(&workspace_root))
    );
    assert_eq!(workspace["approval"]["state"], "approved");
    let projects = list["result"]["projects"].as_array().unwrap();
    assert_eq!(projects.len(), 2);
    for (id, root, state) in [
        (PROJECT, &project_root, "approved"),
        (UNPLACED, &pending_root, "unapproved"),
    ] {
        let project = projects.iter().find(|p| p["projectId"] == id).unwrap();
        assert_eq!(
            project.get("workspaceId").and_then(Value::as_str),
            (id == PROJECT).then_some(WORKSPACE)
        );
        let root_record = &project["rootRecords"][0];
        assert_eq!(root_record["fileId"], expected_file_id(Path::new(root)));
        assert_eq!(root_record["approval"]["state"], state);
    }
    let fleet = f
        .record("fleet", DIRECT, "agent.fleet_identity", json!({}), None)
        .await;
    let agents = fleet["result"]["agents"].as_array().unwrap();
    for (id, role) in [
        (HEAD, "head"),
        (HIREE, "hiree"),
        (WORKSPACE_HEAD, "workspace_head"),
    ] {
        let agent = agents.iter().find(|a| a["agentId"] == id).unwrap();
        assert_eq!(agent["role"], role);
        assert_eq!(agent["workspace"]["id"], WORKSPACE);
        assert_eq!(
            agent["project"]["id"].as_str(),
            (id != WORKSPACE_HEAD).then_some(PROJECT)
        );
    }
    let context = f
        .record(
            "domain",
            DIRECT,
            "context.project",
            json!({"folder":project_root}),
            None,
        )
        .await;
    assert_eq!(context["result"]["domain"], "@example/atlas-domain");
    let memory = f
        .record(
            "memory-pack",
            DIRECT,
            "project.get_pack",
            json!({"project_id":PROJECT}),
            None,
        )
        .await;
    assert_eq!(memory["result"]["pack"], pack);
    f.publish("list.json");

    let unplaced_context = f
        .record(
            "field-notes-domain",
            DIRECT,
            "context.project",
            json!({"folder":pending_root}),
            None,
        )
        .await;
    assert_eq!(unplaced_context["result"]["project_id"], UNPLACED);
    assert_eq!(unplaced_context["result"].get("domain"), Some(&Value::Null));
    let unplaced_pack = f
        .record(
            "field-notes-memory-pack",
            DIRECT,
            "project.get_pack",
            json!({"project_id":UNPLACED}),
            None,
        )
        .await;
    assert_eq!(unplaced_pack["result"]["state"], "unset");
    f.publish("field-notes.json");
}

#[tokio::test]
async fn get_pack_unknown_project_matches_published_file() {
    let mut f = Place::new("served-projects-place-get-pack-unknown").await;
    f.seed(PROJECT, "Atlas", Some(WORKSPACE), &[]);
    let reply = f
        .record(
            "get-pack-unknown-project",
            DIRECT,
            "project.get_pack",
            json!({"project_id":MISSING}),
            Some("project_unknown"),
        )
        .await;
    assert_eq!(reply["code"], "project_unknown");
    assert_eq!(reply["message"], MISSING);
    assert!(reply["detail"].is_null());
    f.publish("get-pack-unknown-project.json");
}

fn register(id: &str, name: &str, root: &str, workspace: Option<&str>) -> Value {
    json!({"projectId":id,"name":name,"roots":[root],"workspaceId":workspace,"requestKey":id})
}

#[tokio::test]
async fn project_id_namespace_register_refuses_before_prompt() {
    let mut f = Place::new("project-id-prefix").await;
    let root = f.folder("atlas", true);
    let generation = f.store().generation().unwrap();
    let error = f
        .record(
            "register with a reserved project ID prefix",
            DIRECT,
            "register",
            register("agent:atlas", "Atlas", &root, None),
            Some("reserved_project_id_namespace"),
        )
        .await;
    assert_eq!(
        error["message"],
        "project ID must start with pj-: agent:atlas"
    );
    assert!(error["detail"].is_null());
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 0);
    assert_eq!(f.store().generation().unwrap(), generation);
    f.publish("register-project-id-prefix.json");

    let reply = f
        .fixture
        .success(
            DIRECT,
            "register",
            register("pj-atlas", "Atlas", &root, None),
        )
        .await;
    assert_eq!(reply["projectId"], "pj-atlas");
}

#[tokio::test]
async fn project_id_namespace_rootless_register_refuses_before_prompt() {
    let f = Place::new("rootless-project-id-prefix").await;
    let generation = f.store().generation().unwrap();
    let outcome = f
        .fixture
        .outcome(
            DIRECT,
            "register",
            json!({"projectId":"agent:personal","name":"Personal","roots":[]}),
        )
        .await;
    assert_eq!(refusal(outcome)["code"], "reserved_project_id_namespace");
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 0);
    assert_eq!(f.store().generation().unwrap(), generation);
}

#[tokio::test]
async fn create_workspace_matches_published_file() {
    const GARDEN: &str = "wk-garden";
    const FIRST: &str = "pj-planting";
    const SECOND: &str = "pj-seeds";

    let mut f = Place::new("served-projects-place-garden").await;
    let root = f.folder("planting", true);
    let registered = f
        .record(
            "register-first-project",
            DIRECT,
            "register",
            json!({"projectId":FIRST,"name":"Planting Plan","roots":[root],"requestKey":FIRST}),
            None,
        )
        .await;
    assert_eq!(registered["result"]["projectId"], FIRST);
    assert!(registered["result"].get("workspaceId").is_none());
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 1);

    f.record(
        "create-workspace-with-first-project",
        DIRECT,
        "assign_workspace",
        json!({"projectId":FIRST,"workspaceId":GARDEN,"workspaceName":"Garden",
            "requestKey":"create-garden"}),
        None,
    )
    .await;
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 1);
    let created = f
        .record(
            "enumerate-created-workspace",
            DIRECT,
            "enumerate",
            json!({}),
            None,
        )
        .await;
    assert_eq!(created["result"]["workspaces"][0]["workspaceId"], GARDEN);
    assert_eq!(created["result"]["workspaces"][0]["name"], "Garden");
    assert_eq!(created["result"]["projects"][0]["projectId"], FIRST);
    assert_eq!(created["result"]["projects"][0]["workspaceId"], GARDEN);

    // Use an unplaced project so the second assignment is not a no-op.
    super::seed_project_without_local_checkout(&f.fixture.handler, SECOND, "Seed Inventory", None);
    let joined = f
        .record(
            "assign-existing-id-ignores-name",
            DIRECT,
            "assign_workspace",
            json!({"projectId":SECOND,"workspaceId":GARDEN,"workspaceName":"Orchard",
                "requestKey":"join-garden"}),
            None,
        )
        .await;
    assert_eq!(joined["result"]["noop"], false);
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 1);
    let existing = f
        .record(
            "enumerate-existing-workspace",
            DIRECT,
            "enumerate",
            json!({}),
            None,
        )
        .await;
    assert_eq!(
        existing["result"]["workspaces"],
        created["result"]["workspaces"]
    );
    let projects = existing["result"]["projects"].as_array().unwrap();
    assert_eq!(projects.len(), 2);
    for id in [FIRST, SECOND] {
        let project = projects.iter().find(|p| p["projectId"] == id).unwrap();
        assert_eq!(project["workspaceId"], GARDEN);
    }
    f.publish("create-workspace.json");
}

#[tokio::test]
async fn project_writes_match_published_file() {
    let mut f = Place::new("served-projects-place-writes").await;
    f.seed("pj-starter", "Starter", Some(WORKSPACE), &[]);
    f.seed("pj-annex", "Annex", Some(OTHER_WORKSPACE), &[]);
    let root = f.folder("atlas", true);
    let loose = f.folder("notes", true);
    let pending = f.folder("pending", true);
    let plain = f.folder("plain", false);
    let unbound = f.folder("unbound", false);
    let fresh = f.folder("fresh", true);
    let stale = f.folder("stale", true);
    let workspace_root = f.folder("studio", false);
    let file = f.path("file.txt");
    std::fs::write(&file, "not a directory").unwrap();
    let missing_root = f.path("missing");
    f.seed("pj-pending", "Pending", None, &[&pending]);
    f.store().bind_root(&pending, "fixture").unwrap();

    f.record(
        "register-in-workspace",
        DIRECT,
        "register",
        register(PROJECT, "Atlas", &root, Some(WORKSPACE)),
        None,
    )
    .await;
    f.record(
        "register-unplaced",
        DIRECT,
        "register",
        register(UNPLACED, "Field Notes", &loose, None),
        None,
    )
    .await;
    let registered = f
        .record(
            "register-plain-folder",
            DIRECT,
            "register",
            register("pj-plain", "Plain", &plain, None),
            None,
        )
        .await;
    assert_eq!(
        registered["result"]["folderApprovals"][0]["state"],
        "approved"
    );

    let wrong_owner = register("pj-other", "Other", &root, Some(WORKSPACE));
    f.record(
        "register-root-conflict",
        DIRECT,
        "register",
        wrong_owner,
        Some("root_conflict"),
    )
    .await;
    let mut wrong_workspace = register(PROJECT, "Atlas", &root, Some(OTHER_WORKSPACE));
    wrong_workspace["requestKey"] = json!("conflict-workspace");
    f.record(
        "register-workspace-conflict",
        DIRECT,
        "register",
        wrong_workspace,
        Some("workspace_conflict"),
    )
    .await;
    let remote = "[remote \"origin\"]\n url = https://github.com/example/atlas.git\n";
    for checkout in [&root, &fresh] {
        std::fs::write(Path::new(checkout).join(".git/config"), remote).unwrap();
    }
    f.record(
        "register-repository-owned",
        DIRECT,
        "register",
        register("pj-foreign", "Foreign", &fresh, None),
        Some("repository_owned"),
    )
    .await;
    std::fs::write(Path::new(&fresh).join(".git/config"), "[core]\n").unwrap();
    f.record(
        "register-missing-folder",
        DIRECT,
        "register",
        register("pj-missing", "Missing", &missing_root, None),
        Some("root_not_found"),
    )
    .await;
    f.record(
        "register-not-direct",
        READER,
        "register",
        register("pj-fresh", "Fresh", &fresh, None),
        Some("write_not_permitted"),
    )
    .await;

    let params = register("pj-stale", "Stale", &stale, None);
    let outcome = f
        .during_prompt("register", params.clone(), async {
            replace_checkout_token(&stale);
            Some(Ok(()))
        })
        .await;
    f.record_outcome(
        "register-stale",
        DIRECT,
        "register",
        params,
        Some("operator_approval_stale"),
        outcome,
    );
    f.prompt_cases("register", register("pj-fresh", "Fresh", &fresh, None))
        .await;
    let params = register("pj-fresh", "Fresh", &fresh, None);
    let mut busy = None;
    let outcome = f
        .during_prompt("register", params.clone(), async {
            busy = Some(f.fixture.outcome(DIRECT, "register", params.clone()).await);
            Some(Err(OperatorConfirmError::Declined))
        })
        .await;
    assert_eq!(refusal(outcome)["code"], "operator_declined");
    f.record_outcome(
        "register-prompt-busy",
        DIRECT,
        "register",
        params,
        Some("operator_confirmation_busy"),
        busy.unwrap(),
    );

    let params = json!({"root":pending});
    f.record(
        "approve-folder",
        DIRECT,
        "approve_root",
        params.clone(),
        None,
    )
    .await;
    f.record(
        "approve-already-approved",
        DIRECT,
        "approve_root",
        params.clone(),
        None,
    )
    .await;
    f.record(
        "approve-not-direct",
        READER,
        "approve_root",
        params.clone(),
        Some("write_not_permitted"),
    )
    .await;
    // The served fixture's seed route auto-binds; keep this root unbound.
    f.store()
        .register(entorhinal_core::RegisterRequest {
            project_id: Some("pj-unbound".into()),
            name: "Unbound".into(),
            roots: vec![unbound.clone()],
            ..Default::default()
        })
        .unwrap();
    f.record(
        "approve-not-bound",
        DIRECT,
        "approve_root",
        json!({"root":unbound}),
        Some("root_not_bound"),
    )
    .await;
    let outcome = f
        .during_prompt("approve_root", params.clone(), async {
            replace_checkout_token(&pending);
            Some(Ok(()))
        })
        .await;
    f.record_outcome(
        "approve-stale",
        DIRECT,
        "approve_root",
        params.clone(),
        Some("operator_approval_stale"),
        outcome,
    );
    f.record(
        "approve-replaced",
        DIRECT,
        "approve_root",
        params,
        Some("root_replaced"),
    )
    .await;

    f.cutover().await;
    f.agent(HEAD, json!({"role":"head","name":"Mira","tag":"Lead","project_id":PROJECT,"request_key":"atlas-head"}));
    f.agent(OTHER_HEAD, json!({"role":"head","name":"Mira","tag":"Lead","project_id":"pj-annex","request_key":"annex-head"}));
    f.record(
        "assign-unplaced",
        DIRECT,
        "assign_workspace",
        json!({"projectId":UNPLACED,"workspaceId":WORKSPACE}),
        None,
    )
    .await;
    f.record(
        "assign-name-taken",
        DIRECT,
        "assign_workspace",
        json!({"projectId":PROJECT,"workspaceId":OTHER_WORKSPACE}),
        Some("name_conflict"),
    )
    .await;
    f.record(
        "assign-unknown-project",
        DIRECT,
        "assign_workspace",
        json!({"projectId":MISSING,"workspaceId":WORKSPACE}),
        Some("not_found"),
    )
    .await;
    f.record(
        "assign-null",
        DIRECT,
        "assign_workspace",
        json!({"projectId":PROJECT,"workspaceId":null}),
        Some("workspace_required"),
    )
    .await;
    f.fixture
        .success(
            CORE,
            "agent.rename",
            rename(OTHER_HEAD, "Lena", "release-annex-name"),
        )
        .await;
    let params =
        json!({"projectId":PROJECT,"workspaceId":OTHER_WORKSPACE,"requestKey":"move-atlas"});
    f.record(
        "assign-unrelated-module",
        READER,
        "assign_workspace",
        params.clone(),
        Some("write_not_permitted"),
    )
    .await;
    let outcome = f
        .during_prompt("assign_workspace", params.clone(), async {
            f.fixture
                .success(
                    CORE,
                    "agent.rename",
                    rename(HEAD, "Miriam", "edit-during-assignment"),
                )
                .await;
            Some(Ok(()))
        })
        .await;
    f.record_outcome(
        "assign-stale",
        DIRECT,
        "assign_workspace",
        params.clone(),
        Some("operator_approval_stale"),
        outcome,
    );
    f.record("assign-move", DIRECT, "assign_workspace", params, None)
        .await;

    f.record(
        "set-workspace-root-not-direct",
        READER,
        "set_workspace_root",
        json!({"workspaceId":WORKSPACE,"root":workspace_root}),
        Some("write_not_permitted"),
    )
    .await;
    f.record(
        "set-workspace-root-unknown-workspace",
        DIRECT,
        "set_workspace_root",
        json!({"workspaceId":MISSING,"root":workspace_root}),
        Some("not_found"),
    )
    .await;
    f.record(
        "set-workspace-root-relative",
        DIRECT,
        "set_workspace_root",
        json!({"workspaceId":WORKSPACE,"root":"relative"}),
        Some("not_absolute"),
    )
    .await;
    f.record(
        "set-workspace-root-missing",
        DIRECT,
        "set_workspace_root",
        json!({"workspaceId":WORKSPACE,"root":missing_root}),
        Some("root_not_found"),
    )
    .await;
    f.record(
        "set-workspace-root-not-directory",
        DIRECT,
        "set_workspace_root",
        json!({"workspaceId":WORKSPACE,"root":file}),
        Some("not_a_directory"),
    )
    .await;
    let params =
        json!({"workspaceId":WORKSPACE,"root":workspace_root,"requestKey":"set-studio-root"});
    let outcome = f
        .during_prompt("set_workspace_root", params.clone(), async {
            std::fs::rename(&workspace_root, f.fixture.dir.join("original-studio")).unwrap();
            std::fs::create_dir(&workspace_root).unwrap();
            Some(Ok(()))
        })
        .await;
    f.record_outcome(
        "set-workspace-root-stale",
        DIRECT,
        "set_workspace_root",
        params.clone(),
        Some("operator_approval_stale"),
        outcome,
    );
    f.record(
        "set-workspace-root",
        DIRECT,
        "set_workspace_root",
        params,
        None,
    )
    .await;
    f.record(
        "clear-workspace-root",
        DIRECT,
        "set_workspace_root",
        json!({"workspaceId":WORKSPACE,"root":null}),
        None,
    )
    .await;

    let params = json!({"projectId":PROJECT,"name":"Annex","requestKey":"rename-atlas"});
    let outcome = f
        .during_prompt("register", params.clone(), async {
            f.store()
                .with_principal("direct")
                .register_at(
                    entorhinal_core::RegisterRequest {
                        project_id: Some(PROJECT.into()),
                        name: "Atlas Maps".into(),
                        ..Default::default()
                    },
                    700,
                )
                .unwrap();
            Some(Ok(()))
        })
        .await;
    f.record_outcome(
        "rename-project-stale",
        DIRECT,
        "register",
        params.clone(),
        Some("operator_approval_stale"),
        outcome,
    );
    f.record("rename-project", DIRECT, "register", params, None)
        .await;
    let list = f.fixture.success(DIRECT, "enumerate", json!({})).await;
    let atlas = list["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["projectId"] == PROJECT)
        .unwrap();
    assert_eq!(atlas["name"], "Annex");
    assert_eq!(atlas["roots"], json!([root]));
    assert_eq!(atlas["workspaceId"], OTHER_WORKSPACE);

    let before = list["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["projectId"] == UNPLACED)
        .unwrap();
    let params = json!({"projectId":UNPLACED,"workspaceId":null});
    let applied = f
        .record("unassign", DIRECT, "assign_workspace", params.clone(), None)
        .await;
    assert_eq!(applied["result"]["noop"], false);
    let noop = f
        .record("unassign-noop", DIRECT, "assign_workspace", params, None)
        .await;
    assert_eq!(noop["result"]["noop"], true);
    let after = f.fixture.success(DIRECT, "enumerate", json!({})).await;
    let after = after["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["projectId"] == UNPLACED)
        .unwrap();
    let mut before = before.clone();
    assert_eq!(
        before.as_object_mut().unwrap().remove("workspaceId"),
        Some(json!(WORKSPACE))
    );
    for (old, new) in before["rootRecords"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .zip(after["rootRecords"].as_array().unwrap())
    {
        let old_rev = old["registrationRevision"].as_str().unwrap();
        let new_rev = new["registrationRevision"].as_str().unwrap();
        assert_ne!(old_rev, new_rev, "the enumerate snapshot advanced");
        assert_eq!(
            old_rev.rsplit(':').next(),
            new_rev.rsplit(':').next(),
            "unplacing keeps the root registration"
        );
        old["registrationRevision"] = new["registrationRevision"].clone();
    }
    assert_eq!(after, &before);

    let params = json!({"projectId":UNPLACED,"workspaceId":null,"requestKey":"unplace-notes"});
    let outcome =
        Box::pin(crate::two_machine_acceptance::unplace_project_fleet_outcome(params.clone()))
            .await;
    f.record_outcome(
        "unassign-fleet-not-ready",
        DIRECT,
        "assign_workspace",
        params,
        Some("fleet_not_ready"),
        outcome,
    );
    f.publish("project-writes.json");
}

#[tokio::test]
async fn plain_project_folder_approval_matches_published_file() {
    let mut f = Place::new("plain-project-folder").await;
    let single = f.folder("plain-single", false);
    let project = f.folder("plain-project", false);
    let batch = f.folder("plain-batch", false);
    let former_git = f.folder("former-git", true);
    for (id, name, root) in [
        ("pj-single", "Single", &single),
        ("pj-project", "Project", &project),
        ("pj-batch", "Batch", &batch),
        ("pj-former-git", "Former Git", &former_git),
    ] {
        f.store()
            .register(entorhinal_core::RegisterRequest {
                project_id: Some(id.into()),
                name: name.into(),
                roots: vec![root.clone()],
                ..Default::default()
            })
            .unwrap();
    }
    let report = f.store().bind_unbound_roots("entorhinal").unwrap();
    assert_eq!(report.len(), 4);
    assert!(report.iter().all(|entry| entry.outcome == "bound"));
    let prompts = f.prompt.count.load(Ordering::Relaxed);
    f.record(
        "approve-plain-root",
        DIRECT,
        "approve_root",
        json!({"root":single}),
        None,
    )
    .await;
    f.record(
        "approve-plain-project",
        DIRECT,
        "approve_project",
        json!({"canonicalRoot":project}),
        None,
    )
    .await;
    f.record(
        "approve-plain-batch",
        DIRECT,
        "approve_projects",
        json!({
            "canonicalRoots":[batch], "expected":[{"projectId":"pj-batch","root":batch}]
        }),
        None,
    )
    .await;
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), prompts + 3);

    std::fs::remove_dir(&single).unwrap();
    let reply = f
        .record(
            "rebind-missing-folder",
            DIRECT,
            "rebind_root",
            json!({"root":single}),
            Some("root_identity_unverifiable"),
        )
        .await;
    assert_eq!(
        reply["detail"],
        json!({"reason":"folder_missing", "root":single})
    );
    f.record(
        "approve-missing-folder",
        DIRECT,
        "approve_root",
        json!({"root":single}),
        Some("root_not_bound"),
    )
    .await;
    std::fs::remove_dir_all(Path::new(&former_git).join(".git")).unwrap();
    let reply = f
        .record(
            "approve-former-git-folder",
            DIRECT,
            "approve_root",
            json!({"root":former_git}),
            Some("root_not_bound"),
        )
        .await;
    assert_eq!(
        reply["detail"],
        json!({"reason":"not_a_git_repository", "root":former_git})
    );
    let reply = f
        .record(
            "rebind-former-git-folder",
            DIRECT,
            "rebind_root",
            json!({"root":former_git}),
            None,
        )
        .await;
    assert_eq!(reply["result"]["oldIdentity"], "unverifiable");
    assert_eq!(reply["result"]["approval"]["state"], "unapproved");
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), prompts + 3);
    f.publish("plain-folder-approval.json");
}

#[tokio::test]
async fn paired_folder_approvals_match_published_file() {
    let mut f = Place::new("paired-approval").await;
    f.epoch_aliases = Some(BTreeMap::new());
    let store = f.store();
    f.fixture
        .handler
        .health
        .origin
        .set_daemon(Some(PROMPT_MACHINE.into()));
    for (route, stamp) in [
        (PAIRED_DESKTOP, crate::tests::app_stamp()),
        (PAIRED_PHONE, crate::tests::phone_stamp(None)),
    ] {
        f.bind_paired(route, stamp).await;
    }
    let single = f.folder("single", true);
    let project = f.folder("project", false);
    let batch = f.folder("batch", false);
    let workspace = f.folder("studio", false);
    for (id, name, root) in [
        ("pj-single", "Single", &single),
        (PROJECT, "Atlas", &project),
        ("pj-batch", "Batch", &batch),
    ] {
        store
            .register(entorhinal_core::RegisterRequest {
                project_id: Some(id.into()),
                name: name.into(),
                roots: vec![root.clone()],
                ..Default::default()
            })
            .unwrap();
    }
    assert!(store
        .bind_unbound_roots("entorhinal")
        .unwrap()
        .iter()
        .all(|entry| entry.outcome == "bound"));
    store
        .with_principal("direct")
        .create_workspace_at(
            entorhinal_core::CreateWorkspaceRequest {
                workspace_id: WORKSPACE.into(),
                name: "Studio".into(),
            },
            700,
        )
        .unwrap();
    store
        .set_workspace_root(entorhinal_core::SetWorkspaceRootRequest {
            workspace_id: WORKSPACE.into(),
            root: Some(workspace.clone()),
            ..Default::default()
        })
        .unwrap();

    let approve_single = json!({"root":single});
    let stale = f
        .during_prompt_on(
            PAIRED_DESKTOP,
            "approve_root",
            approve_single.clone(),
            async {
                replace_checkout_token(&single);
                let rebound: Value =
                    serde_json::from_slice(&store.rebind_root(&single, "operator").unwrap())
                        .unwrap();
                assert_eq!(rebound["result"]["oldIdentity"], "replaced");
                Some(Ok(()))
            },
        )
        .await;
    f.record_outcome(
        "desktop-refuses-changed-registration",
        PAIRED_DESKTOP,
        "approve_root",
        approve_single.clone(),
        Some("operator_approval_stale"),
        stale,
    );

    let workspace_params = json!({"workspaceId":WORKSPACE});
    let original = f.fixture.dir.join("original-studio");
    let stale = f
        .during_prompt_on(
            PAIRED_PHONE,
            "approve_workspace_root",
            workspace_params.clone(),
            async {
                std::fs::rename(&workspace, &original).unwrap();
                std::fs::create_dir(&workspace).unwrap();
                Some(Ok(()))
            },
        )
        .await;
    f.record_outcome(
        "phone-refuses-changed-workspace-file",
        PAIRED_PHONE,
        "approve_workspace_root",
        workspace_params.clone(),
        Some("operator_approval_stale"),
        stale,
    );
    std::fs::remove_dir(&workspace).unwrap();
    std::fs::rename(original, &workspace).unwrap();

    for (case, method, params) in [
        ("approve-root", "approve_root", approve_single.clone()),
        (
            "approve-project",
            "approve_project",
            json!({"canonicalRoot":project}),
        ),
        (
            "approve-projects",
            "approve_projects",
            json!({"canonicalRoots":[batch],"expected":[{"projectId":"pj-batch","root":batch}]}),
        ),
        (
            "approve-workspace-root",
            "approve_workspace_root",
            workspace_params,
        ),
    ] {
        for (device, route) in [("desktop", PAIRED_DESKTOP), ("phone", PAIRED_PHONE)] {
            let before = f.prompt.count.load(Ordering::Relaxed);
            f.record(
                &format!("{device}-{case}"),
                route,
                method,
                params.clone(),
                None,
            )
            .await;
            assert_eq!(f.prompt.count.load(Ordering::Relaxed), before + 1);
            assert_eq!(*f.prompt.route.lock().unwrap(), Some(route));
            let summary = f.prompt.summary.lock().unwrap().clone();
            assert!(
                summary.ends_with("; on ‹computer a1b2c3d4›, asked from ‹Paired device›"),
                "{method}: {summary}"
            );
            if method == "approve_projects" {
                assert!(summary.contains("listed in the app"), "{summary}");
            }
            if route == PAIRED_DESKTOP {
                let (revoke, request) = match method {
                    "approve_root" => ("unapprove_root", json!({"root":single})),
                    "approve_project" => ("unapprove_project", json!({"canonicalRoot":project})),
                    "approve_projects" => ("unapprove_project", json!({"canonicalRoot":batch})),
                    _ => ("unapprove_workspace_root", json!({"workspaceId":WORKSPACE})),
                };
                f.fixture.success(DIRECT, revoke, request).await;
            }
        }
    }
    f.fixture
        .success(DIRECT, "unapprove_root", approve_single.clone())
        .await;
    f.record(
        "unpaired-refuses-root-approval",
        READER,
        "approve_root",
        approve_single.clone(),
        Some("write_not_permitted"),
    )
    .await;
    let lost_reply = f
        .record(
            "desktop-approve-root-reply-lost",
            PAIRED_DESKTOP,
            "approve_root",
            approve_single,
            None,
        )
        .await;
    let enumerated = f
        .record(
            "desktop-check-lost-approval",
            PAIRED_DESKTOP,
            "enumerate",
            json!({}),
            None,
        )
        .await;
    fn single_root(enumeration: &Value) -> &Value {
        &enumeration["result"]["projects"]
            .as_array()
            .unwrap()
            .iter()
            .find(|project| project["projectId"] == "pj-single")
            .expect("the project whose approval reply was lost")["rootRecords"][0]
    }
    let approved = single_root(&enumerated);
    assert_eq!(approved["approval"]["state"], "approved");
    // Compare the raw receipts only after checking the approval via enumerate.
    assert_eq!(lost_reply["result"]["canonicalRoot"], approved["root"]);
    assert_eq!(
        lost_reply["result"]["generation"],
        enumerated["result"]["generation"]
    );
    assert_eq!(
        lost_reply["result"]["registrationEpoch"],
        approved["registrationEpoch"]
    );
    // Plain folders get a random incarnation rather than a fixed Git marker.
    let projects = enumerated["result"]["projects"].as_array().unwrap();
    let record = f.records.last_mut().unwrap();
    for (id, marker) in [(PROJECT, "c"), ("pj-batch", "d")] {
        let project = projects.iter().find(|p| p["projectId"] == id).unwrap();
        let token = project["rootRecords"][0]["incarnation"]["value"]
            .as_str()
            .unwrap();
        assert_eq!(token.len(), 64);
        *record = record.replace(token, &marker.repeat(64));
    }
    let [write, check] = f.records.last_chunk::<2>().unwrap();
    let write: Value = serde_json::from_str(write).unwrap();
    let check: Value = serde_json::from_str(check).unwrap();
    assert_eq!(
        write["reply"]["result"]["registrationEpoch"],
        single_root(&check["reply"])["registrationEpoch"],
        "the recorded write and read must name the same epoch"
    );
    f.publish("paired-folder-approval.json");
}

#[tokio::test]
async fn approve_confirmed_match_published_file() {
    let mut f = Place::new("approve-confirmed").await;
    f.epoch_aliases = Some(BTreeMap::new());
    let store = f.store();
    f.fixture
        .handler
        .health
        .origin
        .set_daemon(Some(PROMPT_MACHINE.into()));
    for (route, stamp) in [
        (PAIRED_DESKTOP, crate::tests::app_stamp()),
        (PAIRED_PHONE, crate::tests::phone_stamp(None)),
    ] {
        f.bind_paired(route, stamp).await;
    }
    let single = f.folder("single", true);
    let workspace = f.folder("studio", false);
    store
        .register(entorhinal_core::RegisterRequest {
            project_id: Some("pj-single".into()),
            name: "Single".into(),
            roots: vec![single.clone()],
            ..Default::default()
        })
        .unwrap();
    assert!(store
        .bind_unbound_roots("entorhinal")
        .unwrap()
        .iter()
        .all(|entry| entry.outcome == "bound"));
    store
        .with_principal("direct")
        .create_workspace_at(
            entorhinal_core::CreateWorkspaceRequest {
                workspace_id: WORKSPACE.into(),
                name: "Studio".into(),
            },
            700,
        )
        .unwrap();
    store
        .set_workspace_root(entorhinal_core::SetWorkspaceRootRequest {
            workspace_id: WORKSPACE.into(),
            root: Some(workspace.clone()),
            ..Default::default()
        })
        .unwrap();

    // Current values as `enumerate` shows them (`success` returns `result`).
    let enumerated: Value = f.fixture.success(DIRECT, "enumerate", json!({})).await;
    let project = enumerated["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["projectId"] == "pj-single")
        .expect("single project in enumerate");
    let current_epoch = project["rootRecords"][0]["registrationEpoch"]
        .as_str()
        .expect("registrationEpoch in enumerate")
        .to_owned();
    let workspace_view = enumerated["workspaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["workspaceId"] == WORKSPACE)
        .expect("workspace in enumerate");
    let current_file_id = workspace_view["fileId"]
        .as_str()
        .expect("fileId in enumerate")
        .to_owned();

    let wrong_epoch = "ffffffffffffffffffffffffffffffff";
    assert_ne!(wrong_epoch, current_epoch);
    let wrong_file_id = "unix:999:999";
    assert_ne!(wrong_file_id, current_file_id);

    // --- approve_root_confirmed ---
    let match_params = json!({"root": single, "expected_registration_epoch": current_epoch});
    let before = f.prompt.count.load(Ordering::Relaxed);
    let reply = f
        .record(
            "root-checked-match-direct",
            DIRECT,
            "approve_root_confirmed",
            match_params.clone(),
            None,
        )
        .await;
    assert_eq!(reply["result"]["canonicalRoot"], json!(single));
    assert_eq!(reply["result"]["registrationEpoch"], json!(current_epoch));
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), before + 1);

    // Mismatch refuses before prompting, with expected/current detail.
    let before = f.prompt.count.load(Ordering::Relaxed);
    let reply = f
        .record(
            "root-checked-mismatch-direct",
            DIRECT,
            "approve_root_confirmed",
            json!({"root": single, "expected_registration_epoch": wrong_epoch}),
            Some("operator_approval_stale"),
        )
        .await;
    assert_eq!(
        reply["detail"],
        json!({"expected": wrong_epoch, "current": current_epoch})
    );
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), before);

    // The checked form rejects even the unchecked form's optional actor.
    let before = f.prompt.count.load(Ordering::Relaxed);
    f.record(
        "root-checked-strict-shape",
        DIRECT,
        "approve_root_confirmed",
        json!({"root": single, "expected_registration_epoch": wrong_epoch, "actor": "operator"}),
        Some("invalid_params"),
    )
    .await;
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), before);

    // Paired Desktop and phone approve with the same expected epoch.
    for (device, route, case) in [
        ("desktop", PAIRED_DESKTOP, "root-checked-match-desktop"),
        ("phone", PAIRED_PHONE, "root-checked-match-phone"),
    ] {
        // Reset to unapproved so each paired match is a real approval.
        f.fixture
            .success(DIRECT, "unapprove_root", json!({"root": single}))
            .await;
        let before = f.prompt.count.load(Ordering::Relaxed);
        let reply = f
            .record(
                case,
                route,
                "approve_root_confirmed",
                match_params.clone(),
                None,
            )
            .await;
        assert_eq!(reply["result"]["canonicalRoot"], json!(single));
        assert_eq!(f.prompt.count.load(Ordering::Relaxed), before + 1);
        assert_eq!(*f.prompt.route.lock().unwrap(), Some(route));
        let summary = f.prompt.summary.lock().unwrap().clone();
        assert!(
            summary.ends_with("; on ‹computer a1b2c3d4›, asked from ‹Paired device›"),
            "{device}: {summary}"
        );
    }

    // --- approve_workspace_root_confirmed ---
    let ws_match = json!({"workspaceId": WORKSPACE, "expected_file_id": current_file_id});
    let before = f.prompt.count.load(Ordering::Relaxed);
    let reply = f
        .record(
            "workspace-checked-match-direct",
            DIRECT,
            "approve_workspace_root_confirmed",
            ws_match.clone(),
            None,
        )
        .await;
    assert_eq!(reply["result"]["workspaceId"], json!(WORKSPACE));
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), before + 1);

    let before = f.prompt.count.load(Ordering::Relaxed);
    let reply = f
        .record(
            "workspace-checked-mismatch-direct",
            DIRECT,
            "approve_workspace_root_confirmed",
            json!({"workspaceId": WORKSPACE, "expected_file_id": wrong_file_id}),
            Some("operator_approval_stale"),
        )
        .await;
    assert_eq!(
        reply["detail"],
        json!({"expected": wrong_file_id, "current": current_file_id})
    );
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), before);

    let before = f.prompt.count.load(Ordering::Relaxed);
    f.record(
        "workspace-checked-strict-shape",
        DIRECT,
        "approve_workspace_root_confirmed",
        json!({"workspaceId": WORKSPACE, "expected_file_id": current_file_id, "unexpected": 1}),
        Some("invalid_params"),
    )
    .await;
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), before);

    for (device, route, case) in [
        ("desktop", PAIRED_DESKTOP, "workspace-checked-match-desktop"),
        ("phone", PAIRED_PHONE, "workspace-checked-match-phone"),
    ] {
        f.fixture
            .success(
                DIRECT,
                "unapprove_workspace_root",
                json!({"workspaceId": WORKSPACE}),
            )
            .await;
        let before = f.prompt.count.load(Ordering::Relaxed);
        let reply = f
            .record(
                case,
                route,
                "approve_workspace_root_confirmed",
                ws_match.clone(),
                None,
            )
            .await;
        assert_eq!(reply["result"]["workspaceId"], json!(WORKSPACE));
        assert_eq!(f.prompt.count.load(Ordering::Relaxed), before + 1);
        assert_eq!(*f.prompt.route.lock().unwrap(), Some(route));
        let summary = f.prompt.summary.lock().unwrap().clone();
        assert!(
            summary.ends_with("; on ‹computer a1b2c3d4›, asked from ‹Paired device›"),
            "{device}: {summary}"
        );
    }

    let generation = store.generation().unwrap();
    for (case, method, params) in [
        (
            "root-checked-already-approved-phone",
            "approve_root_confirmed",
            match_params.clone(),
        ),
        (
            "workspace-checked-already-approved-phone",
            "approve_workspace_root_confirmed",
            ws_match,
        ),
    ] {
        let before = f.prompt.count.load(Ordering::Relaxed);
        let reply = f.record(case, PAIRED_PHONE, method, params, None).await;
        assert_eq!(reply["result"]["noop"], true, "{case}");
        assert_eq!(reply["result"]["generation"], generation, "{case}");
        assert_eq!(f.prompt.count.load(Ordering::Relaxed), before + 1, "{case}");
        assert_eq!(*f.prompt.route.lock().unwrap(), Some(PAIRED_PHONE));
    }

    let before = f.prompt.count.load(Ordering::Relaxed);
    let reply = f
        .record(
            "set-workspace-root-to-project-root",
            DIRECT,
            "set_workspace_root",
            json!({"workspaceId": WORKSPACE, "root": single}),
            None,
        )
        .await;
    assert_eq!(reply["result"]["root"], single);
    assert_eq!(reply["result"]["approval"]["state"], "approved");
    assert_eq!(reply["result"]["noop"], false);
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), before + 1);

    let generation = reply["result"]["generation"].as_i64().unwrap();
    let enumerated = f
        .fixture
        .success(PAIRED_PHONE, "enumerate", json!({}))
        .await;
    let workspace_view = &enumerated["workspaces"][0];
    assert_eq!(workspace_view["workspaceId"], WORKSPACE);
    let shared_file_id = workspace_view["fileId"].as_str().unwrap();
    for (case, method, params) in [
        (
            "root-checked-on-same-path-phone",
            "approve_root_confirmed",
            match_params,
        ),
        (
            "workspace-checked-on-same-path-phone",
            "approve_workspace_root_confirmed",
            json!({"workspaceId": WORKSPACE, "expected_file_id": shared_file_id}),
        ),
    ] {
        let before = f.prompt.count.load(Ordering::Relaxed);
        let reply = f.record(case, PAIRED_PHONE, method, params, None).await;
        assert_eq!(reply["result"]["noop"], true, "{case}");
        assert_eq!(reply["result"]["generation"], generation, "{case}");
        assert_eq!(f.prompt.count.load(Ordering::Relaxed), before + 1, "{case}");
        assert_eq!(*f.prompt.route.lock().unwrap(), Some(PAIRED_PHONE));
    }

    let moved = f.path("renamed-studio");
    std::fs::rename(&workspace, &moved).unwrap();
    store
        .set_workspace_root(entorhinal_core::SetWorkspaceRootRequest {
            workspace_id: WORKSPACE.into(),
            root: Some(moved.clone()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(expected_file_id(Path::new(&moved)), current_file_id);
    let before = f.prompt.count.load(Ordering::Relaxed);
    let reply = f
        .record(
            "workspace-checked-expected-root-mismatch-phone",
            PAIRED_PHONE,
            "approve_workspace_root_confirmed",
            json!({"workspaceId": WORKSPACE, "expected_file_id": current_file_id, "expected_root": workspace}),
            Some("operator_approval_stale"),
        )
        .await;
    assert_eq!(
        reply["detail"],
        json!({"expected": workspace, "current": moved})
    );
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), before);

    let reply = f
        .record(
            "workspace-checked-expected-root-match-phone",
            PAIRED_PHONE,
            "approve_workspace_root_confirmed",
            json!({"workspaceId": WORKSPACE, "expected_file_id": current_file_id, "expected_root": moved}),
            None,
        )
        .await;
    assert_eq!(reply["result"]["root"], json!(moved));
    assert_eq!(reply["result"]["approval"]["state"], "approved");
    assert_eq!(reply["result"]["noop"], false);
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), before + 1);
    assert_eq!(*f.prompt.route.lock().unwrap(), Some(PAIRED_PHONE));

    f.publish("approve-confirmed.json");
}

async fn capture_checked_approval_prompts(
    f: &mut Place,
    project_id: &str,
    workspace_id: &str,
) -> [String; 2] {
    let enumerated = f.fixture.success(DIRECT, "enumerate", json!({})).await;
    let root = &enumerated["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["projectId"] == project_id)
        .unwrap()["rootRecords"][0];
    let workspace = enumerated["workspaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["workspaceId"] == workspace_id)
        .unwrap();
    let home_prefix = format!("\"~{}", std::path::MAIN_SEPARATOR);
    let mut summaries = Vec::new();
    for (method, params) in [
        (
            "approve_root_confirmed",
            json!({"root":root["root"],"expected_registration_epoch":root["registrationEpoch"]}),
        ),
        (
            "approve_workspace_root_confirmed",
            json!({"workspaceId":workspace_id,"expected_file_id":workspace["fileId"]}),
        ),
    ] {
        let outcome = f
            .during_prompt_on(PAIRED_DESKTOP, method, params.clone(), async {
                Some(Err(OperatorConfirmError::Declined))
            })
            .await;
        assert_eq!(refusal(outcome)["code"], "operator_declined", "{method}");
        assert_eq!(*f.prompt.route.lock().unwrap(), Some(PAIRED_DESKTOP));
        let prompt = f.prompt.summary.lock().unwrap().clone();
        let Some((before, path_and_suffix)) = prompt.split_once(&home_prefix) else {
            panic!("expected a quoted path starting with {home_prefix:?}: {prompt}");
        };
        // The first component under home is the scratch directory, whose
        // shortened spelling still contains part of its unique suffix.
        let (path, suffix) = path_and_suffix.split_once('"').unwrap();
        let path = path.replace('\\', "/");
        let (scratch, folder) = path.split_once('/').unwrap();
        assert!(scratch.starts_with("entorhinal"), "{prompt}");
        // The code belongs to the scratch directory's real path.
        let (code, suffix) = suffix
            .strip_prefix(" (path ")
            .unwrap()
            .split_once(')')
            .unwrap();
        assert!(
            code.len() == 6 && code.bytes().all(|b| b.is_ascii_hexdigit()),
            "{prompt}"
        );
        let published_prompt = format!("{before}\"~/fixture/{folder}\" (path 000000){suffix}");
        let record = format!(
            "  {}",
            json!({"method":method,"params":params,"prompt":published_prompt})
        );
        let record = f.normalize(record, &json!({"result":root}));
        f.records.push(record);
        summaries.push(prompt);
    }
    summaries.try_into().unwrap()
}

fn seed_approval_prompt_folders(
    f: &Place,
    project_id: &str,
    project_root: &str,
    workspace_id: &str,
    workspace_root: &str,
) {
    let store = f.store();
    store
        .with_principal("direct")
        .create_workspace_at(
            entorhinal_core::CreateWorkspaceRequest {
                workspace_id: workspace_id.into(),
                name: "Studio".into(),
            },
            700,
        )
        .unwrap();
    store
        .register(entorhinal_core::RegisterRequest {
            project_id: Some(project_id.into()),
            name: "Atlas".into(),
            workspace_id: Some(workspace_id.into()),
            roots: vec![project_root.into()],
            ..Default::default()
        })
        .unwrap();
    assert!(store
        .bind_unbound_roots("entorhinal")
        .unwrap()
        .iter()
        .all(|entry| entry.outcome == "bound"));
    store
        .set_workspace_root(entorhinal_core::SetWorkspaceRootRequest {
            workspace_id: workspace_id.into(),
            root: Some(workspace_root.into()),
            ..Default::default()
        })
        .unwrap();
}

async fn approval_prompt_place() -> Place {
    let home = std::env::home_dir().expect("a home directory for the approval prompt fixture");
    let f = Place::new_in(&home, "paired-prompt").await;
    f.fixture
        .handler
        .health
        .origin
        .set_daemon(Some(PROMPT_MACHINE.into()));
    f.bind_paired(PAIRED_DESKTOP, crate::tests::app_stamp())
        .await;
    f
}

#[tokio::test]
async fn paired_approval_prompts_match_published_file() {
    let mut f = approval_prompt_place().await;
    // Keep the real roots below Windows' path limit while forcing prompt path shortening.
    let parent = "projects".repeat(16);
    // Preserve the published path aliases independently of the real root length.
    let published_parent = "projects".repeat(24);
    std::fs::create_dir(f.fixture.dir.join(&parent)).unwrap();
    // Join with the platform separator: a `/` inside the label leaves a mixed
    // separator in the Windows root, which the canonical-path check refuses.
    let sep = std::path::MAIN_SEPARATOR;
    let project = f.folder(&format!("{parent}{sep}atlas"), false);
    f.paths.last_mut().unwrap().1 = format!("/fixture/{published_parent}/atlas");
    let workspace = f.folder(&format!("{parent}{sep}studio"), false);
    f.paths.last_mut().unwrap().1 = format!("/fixture/{published_parent}/studio");
    seed_approval_prompt_folders(&f, PROJECT, &project, WORKSPACE, &workspace);

    let store = f.store();
    store
        .apply_entry("fixture.machine_names", "{}", "fixture", None, |tx| {
            tx.execute(
                "INSERT INTO self_identity(id,self_author,learned_at_ms) VALUES(1,?1,700)",
                [PROMPT_MACHINE],
            )?;
            tx.execute(
                "INSERT INTO member_box(author,box_id) VALUES(?1,?1),(?2,?2)",
                [PROMPT_MACHINE, PROMPT_NAMESAKE],
            )?;
            tx.execute(
                "INSERT INTO member_name(author,display_name) VALUES(?1,'Studio Mac')",
                [PROMPT_MACHINE],
            )?;
            Ok(())
        })
        .unwrap();
    let named = capture_checked_approval_prompts(&mut f, PROJECT, WORKSPACE).await;

    store
        .apply_entry("fixture.namesake", "{}", "fixture", None, |tx| {
            tx.execute(
                "INSERT INTO member_name(author,display_name) VALUES(?1,'Studio Mac')",
                [PROMPT_NAMESAKE],
            )?;
            Ok(())
        })
        .unwrap();
    let namesake = capture_checked_approval_prompts(&mut f, PROJECT, WORKSPACE).await;

    store
        .apply_entry("fixture.unnamed", "{}", "fixture", None, |tx| {
            tx.execute("DELETE FROM member_name WHERE author=?1", [PROMPT_MACHINE])?;
            Ok(())
        })
        .unwrap();
    let unnamed = capture_checked_approval_prompts(&mut f, PROJECT, WORKSPACE).await;
    for (summaries, label) in [
        (named, "Studio Mac"),
        (namesake, "Studio Mac · a1b2c3d4e"),
        (unnamed, "computer a1b2c3d4"),
    ] {
        for summary in summaries {
            assert!(
                summary.ends_with(&format!("; on ‹{label}›, asked from ‹Paired device›")),
                "{summary}"
            );
        }
    }
    f.publish("paired-approval-prompts.json");
}

#[tokio::test]
async fn rootless_projects_match_published_file() {
    let mut f = Place::new("rootless-projects").await;
    f.store()
        .with_principal("direct")
        .create_workspace_at(
            entorhinal_core::CreateWorkspaceRequest {
                workspace_id: WORKSPACE.into(),
                name: "Studio".into(),
            },
            700,
        )
        .unwrap();
    let root = f.folder("personal-checkout", true);
    f.seed(PROJECT, "Personal", Some(WORKSPACE), &[&root]);

    let personal = json!({"name":"Personal","roots":[],"workspaceId":WORKSPACE});
    let confirmed = f
        .during_prompt("register", personal.clone(), async { Some(Ok(())) })
        .await;
    let created = f.record_outcome(
        "register-in-existing-workspace-alongside-same-name-rooted-project",
        DIRECT,
        "register",
        personal.clone(),
        None,
        confirmed,
    );
    let id = created["result"]["projectId"].as_str().unwrap();
    assert_ne!(id, PROJECT);
    assert_eq!(created["result"]["roots"], json!([]));
    assert_eq!(created["result"]["rootless"], true);
    assert_eq!(created["result"]["folderApprovals"], json!([]));
    let repeated = f
        .record("repeat-registration", DIRECT, "register", personal, None)
        .await;
    assert_eq!(repeated["result"]["projectId"], id);
    assert_eq!(repeated["result"]["noop"], true);
    assert_eq!(
        repeated["result"]["generation"],
        created["result"]["generation"]
    );

    let prompts = f.prompt.count.load(Ordering::Relaxed);
    let conflict = f
        .record(
            "same-name-different-workspace",
            DIRECT,
            "register",
            json!({"name":"Personal","roots":[],"workspaceId":OTHER_WORKSPACE}),
            Some("workspace_conflict"),
        )
        .await;
    let message = conflict["message"].as_str().unwrap();
    assert!(
        message.contains("Personal") && message.contains(id) && message.contains(WORKSPACE),
        "{conflict}"
    );
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), prompts);

    let garden = f
        .record(
            "register-before-creating-named-workspace",
            DIRECT,
            "register",
            json!({"name":"Garden Notes","roots":[]}),
            None,
        )
        .await;
    let garden_id = garden["result"]["projectId"].as_str().unwrap();
    f.record(
        "create-named-workspace-with-rootless-project",
        DIRECT,
        "assign_workspace",
        json!({"projectId":garden_id,"workspaceId":"wk-garden","workspaceName":"Garden"}),
        None,
    )
    .await;

    let list = f
        .record("enumerate", DIRECT, "enumerate", json!({}), None)
        .await;
    for (project_id, workspace_id) in [(id, WORKSPACE), (garden_id, "wk-garden")] {
        let project = list["result"]["projects"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["projectId"] == project_id)
            .unwrap();
        assert_eq!(project["workspaceId"], workspace_id);
        assert_eq!(project["rootless"], true);
        assert_eq!(project["roots"], json!([]));
        assert_eq!(project["rootRecords"], json!([]));
    }
    let rooted = list["result"]["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["projectId"] == PROJECT)
        .unwrap();
    assert!(rooted.get("rootless").is_none());
    assert!(list["result"]["workspaces"]
        .as_array()
        .unwrap()
        .iter()
        .any(|w| w["workspaceId"] == "wk-garden" && w["name"] == "Garden" && w["root"].is_null()));

    f.cutover().await;
    f.fixture.handler.agent_avatar_draw = || {
        Ok(entorhinal_core::agent::StoredAgentAvatar {
            avatar_type: "creature.classic".into(),
            version: Some(2),
            genome: "ab".repeat(1024),
        })
    };
    let head = f.record(
        "create-project-head",
        DIRECT,
        "agent.create",
        json!({"project_id":id,"role":"head","name":"Robin","tag":"Personal assistant","request_key":"personal-head"}),
        None,
    ).await;
    let actual_id = head["result"]["agent"]["agent_id"].as_str().unwrap();
    let fleet = f
        .fixture
        .success(DIRECT, "agent.fleet_identity", json!({}))
        .await;
    let agent = fleet["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["agentId"] == actual_id)
        .unwrap();
    assert_eq!(agent["project"]["id"], id);
    assert_eq!(agent["workspace"]["id"], WORKSPACE);
    let record = f.records.last_mut().unwrap();
    *record = record.replace(&json!(actual_id).to_string(), &json!(HEAD).to_string());

    let unrelated = f.folder("unrelated", false);
    let lookup = f
        .fixture
        .success(DIRECT, "resolve", json!({"canonicalRoot":unrelated}))
        .await;
    assert_eq!(lookup["via"], "implicit");
    let context = f
        .fixture
        .success(DIRECT, "context.project", json!({"folder":unrelated}))
        .await;
    assert!(context["project_id"].is_null());
    let store = f.store();
    assert!(store.verify().unwrap().ok);
    let before = serde_json::to_value(store.enumerate(None).unwrap()).unwrap();
    assert!(store.rebuild().unwrap().replay.ok);
    assert_eq!(
        serde_json::to_value(store.enumerate(None).unwrap()).unwrap(),
        before
    );

    let root = f.folder("new-personal-root", true);
    let prompts = f.prompt.count.load(Ordering::Relaxed);
    for (method, params) in [
        ("add_root", json!({"projectId":id,"root":root})),
        ("attach_root", json!({"projectId":id,"path":root})),
        (
            "register",
            json!({"projectId":id,"name":"Personal","roots":[root]}),
        ),
    ] {
        let response = f
            .record(
                &format!("{method}-refuses-rootless-project"),
                DIRECT,
                method,
                params,
                Some("project_rootless"),
            )
            .await;
        assert!(response["message"].as_str().unwrap().contains(id));
    }
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), prompts);

    f.fixture
        .success(
            DIRECT,
            "assign_workspace",
            json!({"projectId":garden_id,"workspaceId":WORKSPACE}),
        )
        .await;
    let preview = f
        .fixture
        .success(
            DIRECT,
            "project.remove_preview",
            json!({"project_id":garden_id}),
        )
        .await;
    f.fixture.success(DIRECT, "project.remove", json!({"project_id":garden_id,"plan_digest":preview["plan_digest"],"request_key":"remove-garden"})).await;
    let after_remove = f.fixture.success(DIRECT, "enumerate", json!({})).await;
    assert!(after_remove["projects"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["projectId"] != garden_id));
    // Seed the derived ID in a fresh store so the published vector tests a live
    // collision without reusing a project ID that was already removed above.
    let mut collision_f = Place::new("rootless-projects-collision").await;
    let collision_root = collision_f.folder("existing-rooted", true);
    collision_f.seed(
        garden_id,
        "Existing rooted project",
        None,
        &[&collision_root],
    );
    let collision = collision_f
        .record(
            "derived-id-occupied-by-another-project",
            DIRECT,
            "register",
            json!({"name":"Garden Notes","roots":[]}),
            Some("project_id_occupied"),
        )
        .await;
    let message = collision["message"].as_str().unwrap();
    assert!(message.contains(garden_id) && message.contains("Existing rooted project"));
    assert!(store.verify().unwrap().ok);
    assert!(collision_f.store().verify().unwrap().ok);
    f.records.extend(collision_f.records);

    f.publish("rootless-projects.json");
}

#[tokio::test]
async fn rootless_default_pack_matches_published_file() {
    use super::project_pack_defaults_tests as defaults;
    const DOMAIN: &str = "@cortexkit/domain-software";
    let mut f = Place::new("rootless-default-pack").await;
    let fake = crate::fake_registry::FakeRegistry::start().await;
    let store = defaults::trust_fixture(&mut f.fixture, &fake);
    let vectors = defaults::defaults_vectors();
    let template = &vectors["cases"]["not_in_pack_default_for"]["pack"]["ck_json"];
    let pack = defaults::serve_cortexkit_pack(&fake, "@cortexkit/memory-swe", template);

    let params = json!({"name":"Personal","roots":[],"domain":DOMAIN});
    let confirmed = f
        .during_prompt("register", params.clone(), async {
            let summary = f.prompt.summary.lock().unwrap();
            assert!(
                summary.contains("Personal") && summary.contains(DOMAIN),
                "{summary}"
            );
            Some(Ok(()))
        })
        .await;
    let registration = f.record_outcome(
        "register-with-kind",
        DIRECT,
        "register",
        params,
        None,
        confirmed,
    );
    assert_eq!(registration["result"]["folderApprovals"], json!([]));
    let id = registration["result"]["projectId"].as_str().unwrap();
    let domain = f
        .fixture
        .success(DIRECT, "project.get_domain", json!({"project_id": id}))
        .await;
    assert_eq!(domain["domain"], DOMAIN);

    let prompts = f.prompt.count.load(Ordering::Relaxed);
    let method = "project.set_default_pack";
    let params = json!({"request_key":"personal-default-pack","project_id":id});
    f.record(
        "no-held-default",
        DIRECT,
        method,
        params.clone(),
        Some("no_default_pack"),
    )
    .await;
    defaults::vector_reply(&fake, "two_domains");
    defaults::poll(&f.fixture, &store).await.unwrap();
    let written = f
        .record("set-signed-default", DIRECT, method, params, None)
        .await;
    assert_eq!(written["result"]["pack"], pack);
    let read = f
        .record(
            "get-pack-by-id",
            DIRECT,
            "project.get_pack",
            json!({"project_id":id}),
            None,
        )
        .await;
    assert_eq!(read["result"]["pack"], pack);
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), prompts);
    f.publish("rootless-default-pack.json");
}

#[tokio::test]
async fn rootless_fleet_matches_published_file() {
    let params = json!({"name":"Personal","roots":[],"workspaceId":"wk-personal"});
    let (gate, unavailable, repeat) = Box::pin(
        crate::two_machine_acceptance::rootless_fleet_outcomes(params.clone()),
    )
    .await;
    let mut f = Place::new("rootless-fleet-vectors").await;
    f.record_outcome(
        "peer-does-not-advertise-rootless",
        DIRECT,
        "register",
        params.clone(),
        Some("peer_build_too_old"),
        gate,
    );
    f.record_outcome(
        "same-derived-id-received-from-shared-log",
        DIRECT,
        "register",
        params.clone(),
        Some("project_id_occupied"),
        repeat,
    );
    f.publish("rootless-sharing.json");

    let retry = f.record_outcome(
        "peer-capabilities-unavailable",
        DIRECT,
        "register",
        params,
        Some("hub_unavailable"),
        unavailable,
    );
    assert_eq!(
        retry["detail"],
        json!({"class":"transient","op":"project.rootless","computers":["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"]})
    );
    f.publish("rootless-sharing-unavailable.json");
}

#[tokio::test]
async fn rootless_explicit_id_matches_published_file() {
    let mut f = Place::new("rootless-explicit-id").await;
    f.store()
        .with_principal("direct")
        .create_workspace_at(
            entorhinal_core::CreateWorkspaceRequest {
                workspace_id: WORKSPACE.into(),
                name: "Studio".into(),
            },
            700,
        )
        .unwrap();
    let create = json!({"projectId":"pj-hiring-plan","name":"Hiring plan","roots":[],"workspaceId":WORKSPACE,"requestKey":"desk-new-alfonso-1"});
    let created = f
        .record(
            "create-rootless-with-explicit-id",
            DIRECT,
            "register",
            create.clone(),
            None,
        )
        .await;
    assert_eq!(created["result"]["projectId"], "pj-hiring-plan");
    assert_eq!(created["result"]["rootless"], true);
    assert_eq!(created["result"]["noop"], false);
    assert_eq!(created["result"]["roots"], json!([]));
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 1);

    let repeated = f
        .record(
            "repeat-same-request-key",
            DIRECT,
            "register",
            create.clone(),
            None,
        )
        .await;
    assert_eq!(repeated, created);
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 1);

    let mut retry = create.clone();
    retry["requestKey"] = json!("desk-new-alfonso-2");
    let noop = f
        .record(
            "repeat-with-new-request-key",
            DIRECT,
            "register",
            retry,
            None,
        )
        .await;
    assert_eq!(noop["result"]["projectId"], "pj-hiring-plan");
    assert_eq!(noop["result"]["rootless"], true);
    assert_eq!(noop["result"]["noop"], true);

    let rename = json!({"projectId":"pj-hiring-plan","name":"Hiring plan revised","roots":[],"workspaceId":WORKSPACE,"requestKey":"desk-rename-1"});
    let renamed = f
        .record(
            "rename-rootless-with-explicit-id",
            DIRECT,
            "register",
            rename,
            None,
        )
        .await;
    assert_eq!(renamed["result"]["projectId"], "pj-hiring-plan");
    assert_eq!(renamed["result"]["name"], "Hiring plan revised");
    assert_eq!(renamed["result"]["rootless"], true);
    assert_eq!(renamed["result"]["noop"], false);

    let root = f.folder("hiring-checkout", true);
    f.record(
        "register-folder-refuses-rootless-with-explicit-id",
        DIRECT,
        "register",
        json!({"projectId":"pj-hiring-plan","name":"Hiring plan revised","roots":[root],"requestKey":"desk-folder-1"}),
        Some("project_rootless"),
    )
    .await;
    f.publish("rootless-explicit-id.json");
}

#[tokio::test]
async fn folder_writes_match_published_file() {
    let mut f = Place::new("folder-writes").await;
    let original = f.folder("z-atlas", true);
    let second = f.folder("m-atlas", true);
    let added = f.folder("a-atlas", true);
    let owned = f.folder("notes", true);
    let missing = f.path("missing");
    let stale = f.folder("stale", true);
    f.seed(UNPLACED, "Field Notes", None, &[&owned]);
    f.fixture
        .success(
            DIRECT,
            "register",
            json!({"projectId":PROJECT,"name":"Atlas","roots":[original, second]}),
        )
        .await;

    record_project_folders(&mut f, "before-add", &[&second, &original]).await;
    let params = |root: &str| json!({"projectId":PROJECT,"root":root});
    let prompts = f.prompt.count.load(Ordering::Relaxed);
    for (case, root, code) in [
        ("add-root-owned-folder", &owned, "root_conflict"),
        ("add-root-missing-folder", &missing, "root_not_found"),
    ] {
        f.record(case, DIRECT, "add_root", params(root), Some(code))
            .await;
    }
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), prompts);

    let outcome = f
        .during_prompt("add_root", params(&stale), async {
            replace_checkout_token(&stale);
            Some(Ok(()))
        })
        .await;
    f.record_outcome(
        "add-root-stale",
        DIRECT,
        "add_root",
        params(&stale),
        Some("operator_approval_stale"),
        outcome,
    );
    f.prompt_cases("add_root", params(&added)).await;
    let outcome = f
        .during_prompt("add_root", params(&added), async { Some(Ok(())) })
        .await;
    let confirmed = f.record_outcome(
        "add-root-confirmed",
        DIRECT,
        "add_root",
        params(&added),
        None,
        outcome,
    );
    assert_eq!(
        confirmed["result"]["folderApprovals"][0]["state"],
        "approved"
    );
    record_project_folders(&mut f, "after-add", &[&added, &second, &original]).await;

    let prompts = f.prompt.count.load(Ordering::Relaxed);
    f.record(
        "remove-second",
        DIRECT,
        "remove_root",
        params(&second),
        None,
    )
    .await;
    record_project_folders(&mut f, "after-remove-second", &[&added, &original]).await;
    f.record("remove-first", DIRECT, "remove_root", params(&added), None)
        .await;
    record_project_folders(&mut f, "after-remove-first", &[&original]).await;
    f.record(
        "remove-last",
        DIRECT,
        "remove_root",
        params(&original),
        Some("last_root"),
    )
    .await;
    record_project_folders(&mut f, "after-remove-last-refusal", &[&original]).await;
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), prompts);

    f.publish("folder-writes.json");
}

async fn record_project_folders(f: &mut Place, case: &str, expected_roots: &[&str]) {
    let reply = f.record(case, DIRECT, "enumerate", json!({}), None).await;
    let project = reply["result"]["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|project| project["projectId"] == PROJECT)
        .unwrap();
    assert!(project.get("rootless").is_none());
    assert_eq!(project["roots"], json!(expected_roots));
    let roots = project["rootRecords"].as_array().unwrap();
    assert!(roots
        .iter()
        .map(|record| record["root"].as_str().unwrap())
        .eq(expected_roots.iter().copied()));
}

#[tokio::test]
async fn shared_folder_removal_matches_published_file() {
    let mut f = Place::new("shared-folder-removal").await;
    let root = f.folder("atlas", true);
    f.fixture
        .success(DIRECT, "register", register(PROJECT, "Atlas", &root, None))
        .await;
    // Install the enabled state in the scratch store. Removing a local
    // folder does not need to contact the hub.
    f.store()
        .apply_entry("identity_log.enable", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled', hub_log_base=0, hub_ready=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    let prompts = f.prompt.count.load(Ordering::Relaxed);
    record_project_folders(&mut f, "before-remove-last-local", &[&root]).await;
    f.record(
        "remove-last-local",
        DIRECT,
        "remove_root",
        json!({"projectId":PROJECT,"root":root}),
        None,
    )
    .await;
    record_project_folders(&mut f, "after-remove-last-local", &[]).await;
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), prompts);
    f.publish("shared-folder-removal.json");
}

#[tokio::test]
async fn enumerate_shared_repositories_matches_published_file() {
    use entorhinal_core::{folder_presence, remote_apply::RemoteEntry};

    const LOCAL: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const PEER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let mut f = Place::new("shared-repositories").await;
    let store = f.store();
    store.check_store_origin(Some(LOCAL), 1).unwrap();
    store
        .apply_entry("identity_log.enable", "{}", "fixture", None, |tx| {
            tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
            Ok(())
        })
        .unwrap();

    let atlas = f.folder("atlas", true);
    let field_notes = f.folder("field-notes", true);
    for (root, repository) in [(&atlas, "Octo/Atlas"), (&field_notes, "Octo/Field-Notes")] {
        std::fs::write(
            Path::new(root).join(".git/config"),
            format!("[remote \"origin\"]\n\turl = https://github.com/{repository}.git\n"),
        )
        .unwrap();
    }
    f.seed(PROJECT, "Atlas", None, &[&atlas]);
    f.seed(UNPLACED, "Field Notes", None, &[&field_notes]);
    super::seed_project_without_local_checkout(&f.fixture.handler, "pj-plexus", "Plexus", None);
    store
        .apply_entry("root_key.assign", "{}", "fixture", None, |tx| {
            tx.execute(
                "INSERT INTO project_root_key (project_id,kind,root_key,created_at) VALUES
                    (?1,'remote','octo/atlas-docs',1), ('pj-plexus','remote','cortexkit/plexus',1)",
                [PROJECT],
            )?;
            Ok(())
        })
        .unwrap();

    let apply_peer_presence = |position, subjects: Value| {
        store
            .apply_remote_entry(
                &RemoteEntry {
                    position,
                    entry_id: format!("{position:032x}"),
                    author: PEER.into(),
                    signer: PEER.into(),
                    key_id: "fixture-version".into(),
                    envelope_version: 1,
                    kind: "change".into(),
                    entry: serde_json::to_vec(
                        &json!({"op":folder_presence::OP,"machine":PEER,"subjects":subjects}),
                    )
                    .unwrap(),
                },
                Some(LOCAL),
            )
            .unwrap();
    };
    apply_peer_presence(
        1,
        json!([
            {"subject_kind":"project","subject_id":PROJECT,"keys":["octo/atlas","octo/atlas-docs"]},
            {"subject_kind":"project","subject_id":"pj-plexus","keys":["cortexkit/plexus"]}
        ]),
    );
    let reply = f
        .record("peer-checkouts", DIRECT, "enumerate", json!({}), None)
        .await;
    let projects = reply["result"]["projects"].as_array().unwrap();
    assert_eq!(projects[0]["projectId"], PROJECT);
    assert_eq!(projects[0]["roots"], json!([atlas]));
    assert_eq!(
        projects[0]["sharedRepositories"],
        json!(["octo/atlas-docs"])
    );
    assert_eq!(projects[1]["projectId"], UNPLACED);
    assert_eq!(projects[1]["roots"], json!([field_notes]));
    assert_eq!(projects[1]["sharedRepositories"], json!([]));
    assert_eq!(projects[2]["projectId"], "pj-plexus");
    assert_eq!(projects[2]["roots"], json!([]));
    assert_eq!(
        projects[2]["sharedRepositories"],
        json!(["cortexkit/plexus"])
    );

    apply_peer_presence(
        2,
        json!([{"subject_kind":"project","subject_id":PROJECT,"keys":["octo/atlas"]}]),
    );
    let reply = f
        .record(
            "after-peer-removes-atlas-docs",
            DIRECT,
            "enumerate",
            json!({}),
            None,
        )
        .await;
    assert_eq!(
        reply["result"]["projects"][0]["sharedRepositories"],
        json!([])
    );
    f.publish("shared-repositories.json");
}

#[tokio::test]
async fn domain_writes_match_published_file() {
    const SET_DOMAIN: &str = "project.set_domain";
    let mut f = Place::new("served-projects-place-domain").await;
    f.seed(PROJECT, "Atlas", Some(WORKSPACE), &[]);

    for (case, domain) in [
        ("set-domain", Some("@example/cartography")),
        ("change-domain", Some("@example/navigation")),
        ("clear-domain", None),
    ] {
        let params = json!({"project_id":PROJECT,"domain":domain,"request_key":case});
        let outcome = f
            .during_prompt(SET_DOMAIN, params.clone(), async { Some(Ok(())) })
            .await;
        let reply = f.record_outcome(case, DIRECT, SET_DOMAIN, params, None, outcome);
        assert_eq!(reply["result"].get("domain"), Some(&json!(domain)));
    }

    for (case, project, domain, code) in [
        (
            "unknown-project",
            MISSING,
            "@example/cartography",
            "project_unknown",
        ),
        ("invalid-domain", PROJECT, "cartography", "invalid_domain"),
    ] {
        f.record(
            case,
            DIRECT,
            SET_DOMAIN,
            json!({
                "project_id":project,"domain":domain,"request_key":case,
            }),
            Some(code),
        )
        .await;
    }

    let params = json!({"project_id":PROJECT,"domain":"@example/cartography","request_key":"restore-domain"});
    let cancelled = f
        .during_prompt(SET_DOMAIN, params.clone(), async {
            Some(Err(OperatorConfirmError::Declined))
        })
        .await;
    f.record_outcome(
        "domain-cancel",
        DIRECT,
        SET_DOMAIN,
        params.clone(),
        Some("operator_declined"),
        cancelled,
    );

    let stale = f
        .during_prompt(SET_DOMAIN, params.clone(), async {
            // The confirmation names the project, so a concurrent rename invalidates it.
            f.store()
                .with_principal("direct")
                .register_at(
                    entorhinal_core::RegisterRequest {
                        project_id: Some(PROJECT.into()),
                        name: "Atlas Maps".into(),
                        ..Default::default()
                    },
                    700,
                )
                .unwrap();
            Some(Ok(()))
        })
        .await;
    f.record_outcome(
        "domain-stale",
        DIRECT,
        SET_DOMAIN,
        params,
        Some("operator_approval_stale"),
        stale,
    );

    f.publish("domain-writes.json");
}

#[tokio::test]
async fn catalog_defaults_matches_published_file() {
    const METHOD: &str = "catalog.defaults";
    const REGISTRY: &str = "https://catalog.cortexkit.io";
    let mut f = Place::new("served-projects-place-defaults").await;
    let store = f.store();
    if let Some(url) = store.catalog_registry_for_scope("@cortexkit").unwrap() {
        store.catalog_registry_remove(&url).unwrap();
    }
    let empty = f
        .record("no-held-defaults", DIRECT, METHOD, json!({}), None)
        .await;
    assert_eq!(empty["result"], json!({"registry":null,"defaults":[]}));

    let vectors = super::project_pack_defaults_tests::defaults_vectors();
    let roots: Vec<_> = serde_json::from_value(vectors["pinned_roots"].clone()).unwrap();
    store
        .catalog_registry_add(REGISTRY, &["@cortexkit".into()], false, &roots, 700)
        .unwrap();
    assert_eq!(
        f.fixture.success(READER, METHOD, json!({})).await,
        empty["result"]
    );
    let registry = store
        .catalog_registries()
        .unwrap()
        .into_iter()
        .find(|row| row.url == REGISTRY)
        .unwrap();
    let http = &vectors["cases"]["two_domains"]["http"];
    store
        .accept_catalog_defaults(&registry, http["body"].as_str().unwrap(), None)
        .unwrap();

    let held = f
        .record("verified-defaults", READER, METHOD, json!({}), None)
        .await;
    assert_eq!(
        held["result"],
        json!({
            "registry":REGISTRY,"seq":1,"issued_at":"2030-10-08T09:00:00Z",
            "defaults":[
                {"domain":"@cortexkit/domain-research","pack":"@cortexkit/memory-research"},
                {"domain":"@cortexkit/domain-software","pack":"@cortexkit/memory-swe"},
            ],
        })
    );
    f.publish("catalog-defaults.json");
}

#[tokio::test]
async fn pack_request_keys_match_published_file() {
    use super::project_pack_tests::{connect, install_fixture_pack, registry, PACK};
    use crate::project_pack::SET;

    let mut f = Place::new("served-projects-place-pack-keys").await;
    f.seed(PROJECT, "Atlas", Some(WORKSPACE), &[]);
    let (registry, pack) = registry().await;
    connect(&mut f.fixture.handler, &registry);
    let store = f
        .fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    install_fixture_pack(&store, &pack);

    let args = |key: &str, version: &str| {
        json!({
            "project_id":PROJECT,"name":PACK,"version":version,"request_key":key,
        })
    };
    let committed = f
        .fixture
        .success(DIRECT, SET, args("pack-key", "1.0.0"))
        .await;
    assert_eq!(committed["pack"], pack);
    f.record(
        "set-pack-changed-arguments",
        DIRECT,
        SET,
        args("pack-key", "2.0.0"),
        Some("request_key_conflict"),
    )
    .await;

    f.fixture
        .success(
            CORE,
            "project.set_domain",
            json!({
                "project_id":PROJECT,"domain":"@example/cartography","request_key":"domain-key",
            }),
        )
        .await;
    f.record(
        "set-pack-key-from-different-op",
        DIRECT,
        SET,
        args("domain-key", "1.0.0"),
        Some("request_key_reused_across_ops"),
    )
    .await;
    f.publish("pack-request-keys.json");
}

#[tokio::test]
async fn avatar_version_refusal_matches_published_file() {
    let mut f = Place::new("served-projects-place-avatar-version").await;
    f.seed(PROJECT, "Atlas", Some(WORKSPACE), &[]);
    f.cutover().await;
    f.agent(
        HEAD,
        json!({"role":"head","name":"Mira","tag":"Lead","project_id":PROJECT,"request_key":"atlas-head"}),
    );
    let generation = f.store().generation().unwrap();
    // A fresh avatar write without a version is refused before any prompt,
    // naming the version field, so an undrawable avatar is never stored.
    let error = f
        .record(
            "avatar-missing-version",
            DIRECT,
            "agent.set_avatar",
            json!({"agentId":HEAD,"genome":"a".repeat(2048),"type":"creature.classic","request_key":"avatar-no-version"}),
            Some("invalid_request"),
        )
        .await;
    assert!(
        error["message"].as_str().unwrap().contains("version"),
        "{error}"
    );
    assert!(error["detail"].is_null());
    assert_eq!(f.prompt.count.load(Ordering::Relaxed), 0);
    assert_eq!(f.store().generation().unwrap(), generation);
    f.publish("avatar-version-refusal.json");
}

fn replace_checkout_token(root: &str) {
    std::fs::write(
        Path::new(root).join(".git/cortexkit-root-incarnation"),
        format!("{}\n", "b".repeat(64)),
    )
    .unwrap();
}

fn rename(id: &str, name: &str, key: &str) -> Value {
    json!({"agent_id":id,"name":name,"request_key":key})
}

fn dispose(id: &str, key: &str) -> Value {
    json!({"agent_id":id,"request_key":key})
}

#[tokio::test]
async fn alfonso_writes_match_published_file() {
    let mut f = Place::new("served-projects-place-alfonso").await;
    f.seed(PROJECT, "Atlas", Some(WORKSPACE), &[]);
    f.cutover().await;
    f.agent(HEAD, json!({"role":"head","name":"Mira","tag":"Lead","project_id":PROJECT,"request_key":"atlas-head"}));
    f.agent(HIREE, json!({"role":"hiree","name":"Neri","tag":"Helper","project_id":PROJECT,"supervisor_agent_id":HEAD,"request_key":"atlas-hiree"}));
    f.agent(RETIRED, json!({"role":"assistant","name":"Ivo","tag":"Former assistant","request_key":"retired-agent"}));
    f.fixture
        .success(CORE, "agent.dispose", dispose(RETIRED, "fixture-retire"))
        .await;

    f.record(
        "rename-unknown-agent",
        DIRECT,
        "agent.rename",
        rename(UNKNOWN, "Other", "unknown"),
        Some("unknown_agent"),
    )
    .await;
    f.record(
        "rename-retired-agent",
        DIRECT,
        "agent.rename",
        rename(RETIRED, "Other", "retired"),
        Some("gone"),
    )
    .await;
    f.record(
        "rename-name-taken",
        DIRECT,
        "agent.rename",
        rename(HEAD, "neri", "taken"),
        Some("name_conflict"),
    )
    .await;
    f.record(
        "rename-invalid-name",
        DIRECT,
        "agent.rename",
        rename(HEAD, " ", "invalid"),
        Some("invalid_name"),
    )
    .await;
    f.record(
        "rename-unrelated-module",
        READER,
        "agent.rename",
        rename(HEAD, "Miriam", "not-direct"),
        Some("write_not_permitted"),
    )
    .await;
    let params = rename(HEAD, "Miriam", "rename-atlas-head");
    f.prompt_cases("agent.rename", params.clone()).await;
    let outcome = f
        .during_prompt("agent.rename", params.clone(), async {
            f.fixture
                .success(CORE, "agent.rename", rename(HEAD, "Sam", "concurrent-edit"))
                .await;
            Some(Ok(()))
        })
        .await;
    f.record_outcome(
        "rename-agent-stale",
        DIRECT,
        "agent.rename",
        params.clone(),
        Some("operator_approval_stale"),
        outcome,
    );
    let renamed = f
        .record("rename-agent", DIRECT, "agent.rename", params, None)
        .await;
    assert_eq!(renamed["result"]["agent"]["name"], "Miriam");

    f.record(
        "dispose-unknown-agent",
        DIRECT,
        "agent.dispose",
        dispose(UNKNOWN, "unknown"),
        Some("unknown_agent"),
    )
    .await;
    f.record(
        "dispose-unrelated-module",
        READER,
        "agent.dispose",
        dispose(HIREE, "not-direct"),
        Some("write_not_permitted"),
    )
    .await;
    let params = dispose(HIREE, "dispose-hiree");
    let outcome = f
        .during_prompt("agent.dispose", params.clone(), async {
            f.fixture
                .success(
                    CORE,
                    "agent.rename",
                    rename(HIREE, "Zoe", "edit-during-dispose"),
                )
                .await;
            Some(Ok(()))
        })
        .await;
    f.record_outcome(
        "dispose-stale",
        DIRECT,
        "agent.dispose",
        params.clone(),
        Some("operator_approval_stale"),
        outcome,
    );
    let disposed = f
        .record("dispose-agent", DIRECT, "agent.dispose", params, None)
        .await;
    assert_eq!(disposed["result"]["gone"]["reason"], "deleted");
    f.record(
        "dispose-already-retired",
        DIRECT,
        "agent.dispose",
        dispose(HIREE, "dispose-again"),
        None,
    )
    .await;

    // Keep the earlier samples' generations unchanged by writing avatars last.
    let method = "agent.set_avatar";
    let avatar = json!({"agentId":HEAD,"type":"creature.classic","version":2,"genome":"a".repeat(2048),"request_key":"avatar"});
    let prompts_before_validation = f.prompt.count.load(Ordering::Relaxed);
    for (case, field, value, code) in [
        (
            "avatar-unknown-agent",
            "agentId",
            json!(UNKNOWN),
            "unknown_agent",
        ),
        ("avatar-retired-agent", "agentId", json!(RETIRED), "gone"),
        (
            "avatar-invalid-genome",
            "genome",
            json!("abc"),
            "invalid_request",
        ),
    ] {
        let mut params = avatar.clone();
        params[field] = value;
        f.record(case, DIRECT, method, params, Some(code)).await;
    }
    assert_eq!(
        f.prompt.count.load(Ordering::Relaxed),
        prompts_before_validation
    );

    for (case, refusal, code) in [
        (
            "avatar-declined",
            OperatorConfirmError::Declined,
            "operator_declined",
        ),
        (
            "avatar-prompt-unavailable",
            OperatorConfirmError::PresenceUnavailable,
            "operator_presence_unavailable",
        ),
    ] {
        let outcome = f
            .during_prompt(method, avatar.clone(), async { Some(Err(refusal)) })
            .await;
        f.record_outcome(case, DIRECT, method, avatar.clone(), Some(code), outcome);
    }
    let outcome = f
        .during_prompt(method, avatar.clone(), async {
            let mut concurrent = avatar.clone();
            concurrent["genome"] = json!("b".repeat(2048));
            concurrent["request_key"] = json!("concurrent-avatar");
            f.fixture.success(CORE, method, concurrent).await;
            Some(Ok(()))
        })
        .await;
    f.record_outcome(
        "avatar-stale",
        DIRECT,
        method,
        avatar,
        Some("operator_approval_stale"),
        outcome,
    );

    let avatar = json!({"agentId":HEAD,"type":"creature.wild","version":2,"genome":"a".repeat(32_768),"request_key":"avatar"});
    let changed = f.record("avatar-agent", DIRECT, method, avatar, None).await;
    assert_eq!(changed["result"]["applied"], true);
    assert_eq!(changed["result"]["avatar"]["type"], "creature.wild");
    f.publish("alfonso-writes.json");
}
