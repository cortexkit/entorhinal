//! Relocation examples captured from the served local and paired routes.

use super::*;
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    fake_daemon::{DaemonSnapshot, FakeDaemon},
    liveness_bus::Update,
    relocate_root::{coordinator::tests::recording_reply, METHOD},
};
use std::{collections::BTreeMap, fs, sync::Mutex};

mod folder_follow;
use folder_follow::{capable_daemon, FollowReply, FollowScript};

const DIR: &str = "project-relocate-v1";
const PROJECT: &str = "pj-0123456789abcdef";
const AGENT: &str = "agent_0123456789abcdef";
const APP: RouteKey = (971, 1);

type Decision = Result<(), OperatorConfirmError>;
type BeforeReply = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Prompt {
    asked: Mutex<Vec<(RouteKey, String)>>,
    before_reply: Mutex<Option<BeforeReply>>,
}

#[async_trait::async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(&self, summary: &str, route: RouteKey) -> Decision {
        self.asked.lock().unwrap().push((route, summary.into()));
        if let Some(before_reply) = self.before_reply.lock().unwrap().take() {
            before_reply();
        }
        Ok(())
    }

    async fn confirm_operation(&self, summary: &str, route: RouteKey, op: &str) -> Decision {
        assert_eq!(op, "register", "relocation must always ask the operator");
        self.confirm_operator(summary, route).await
    }
}

struct Scenario {
    f: Fixture,
    prompt: Arc<Prompt>,
    path: String,
    records: Vec<Value>,
}

impl Scenario {
    async fn new() -> Self {
        let parent = if cfg!(unix) {
            "/tmp".into()
        } else {
            std::env::temp_dir()
        };
        let prompt = Arc::new(Prompt::default());
        let mut f = Fixture::empty_in(&parent, "rel", prompt.clone());
        f.settle_startup_jobs().await;
        f.handler.participant_discovery =
            Arc::new(FakeDaemon::new(DaemonSnapshot::new(1, vec![], vec![])));
        f.handler.health.origin.set_daemon(Some("ab".repeat(16)));
        f.handler.route_admissions().insert(
            APP,
            RouteAdmission::from_bind(Some(reserved("callosum")), Some(&crate::tests::app_stamp())),
        );
        let path = crate::tests::canonical_test_path(&f.dir)
            .to_str()
            .unwrap()
            .to_owned();
        Self {
            f,
            prompt,
            path,
            records: vec![],
        }
    }

    fn path(&self, name: &str) -> String {
        Path::new(&self.path)
            .join(name)
            .to_str()
            .unwrap()
            .to_owned()
    }

    fn folder(&self, name: &str) -> String {
        let path = self.path(name);
        fs::create_dir(&path).unwrap();
        path
    }

    fn register(&self, root: &str, bind: bool) {
        self.f
            .handler
            .with_store(|store| {
                let request = serde_json::from_value(
                    json!({"projectId":PROJECT,"name":"Orchard","roots":[root]}),
                )
                .unwrap();
                store.with_principal("fixture").register_at(request, 700)?;
                if bind {
                    store.bind_root(root, "fixture")?;
                }
                Ok(())
            })
            .unwrap();
    }

    fn connection(&self) -> Connection {
        Connection::open(self.f.dir.join("store.db")).unwrap()
    }

    fn registered_root(&self) -> String {
        self.connection()
            .query_row("SELECT canonical_root FROM project_root", [], |r| r.get(0))
            .unwrap()
    }

    fn session(&self, root: &str) {
        let sql = self.connection();
        sql.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES (?1,'ORCHARD','worker','head',?2,1,1)", params![AGENT, PROJECT]).unwrap();
        sql.execute("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,registered_by,registered_at_ms,project_root) VALUES ('runner','sample-session',?1,'codex','sample-session','host',1,?2)", params![AGENT, root]).unwrap();
    }

    fn activity(&self, state: &str) {
        let mut liveness = self.f.handler.liveness.lock().unwrap();
        liveness.bus.watch_started();
        liveness
            .bus
            .apply(Update::Put(
                "_reconciled".into(),
                json!({"bootId":"sample","sessions":1})
                    .to_string()
                    .into_bytes(),
            ))
            .unwrap();
        liveness.bus.finish_replay();
        liveness.bus.apply(Update::Put("sample-session".into(), json!({"harness":"codex","sessionId":"sample-session","state":state,"lastActivityMs":1}).to_string().into_bytes())).unwrap();
    }

    async fn call(
        &self,
        route: RouteKey,
        method: &str,
        request: Value,
    ) -> (Value, Option<Vec<u8>>, Vec<String>) {
        let (reply, bytes) = match self.f.outcome(route, method, request).await {
            HandlerOutcome::Response(bytes) => {
                (serde_json::from_slice(&bytes).unwrap(), Some(bytes))
            }
            refused => (refusal(refused), None),
        };
        let prompts = std::mem::take(&mut *self.prompt.asked.lock().unwrap())
            .into_iter()
            .map(|(actual, summary)| {
                assert_eq!(
                    actual, route,
                    "the operator check must go to the asking route"
                );
                summary
            })
            .collect();
        (reply, bytes, prompts)
    }

    async fn record(
        &mut self,
        case: &str,
        route: RouteKey,
        method: &str,
        request: Value,
    ) -> (Value, Option<Vec<u8>>, Vec<String>) {
        let (reply, bytes, prompts) = self.call(route, method, request.clone()).await;
        self.records.push(json!({
            "case":case, "caller":if route == DIRECT {"local"} else {"paired-desktop"},
            "method":method, "request":request, "prompts":prompts, "reply":reply,
        }));
        (reply, bytes, prompts)
    }

    fn publish(self, name: &str) {
        self.publish_with_project_ids(name, &[]);
    }

    fn publish_with_project_ids(self, name: &str, project_ids: &[(&str, &str)]) {
        let mut identities = BTreeMap::new();
        published_file(
            DIR,
            name,
            self.records
                .into_iter()
                .map(|mut record| {
                    normalize(&mut record, "", &self.path, &mut identities, project_ids);
                    format!("  {record}")
                })
                .collect(),
        );
    }
}

fn normalize(
    value: &mut Value,
    field: &str,
    path: &str,
    identities: &mut BTreeMap<(String, String), u64>,
    project_ids: &[(&str, &str)],
) {
    match value {
        Value::Object(object) => {
            for (key, value) in object {
                normalize(value, key, path, identities, project_ids);
            }
        }
        Value::Array(values) => {
            for value in values {
                normalize(value, field, path, identities, project_ids);
            }
        }
        Value::String(value) => {
            if field == "prompts" {
                normalize_prompt_paths(value, path);
            } else if value.contains(path) {
                *value = value.replace(path, "/work").replace('\\', "/");
            }
            if field == "projectId" {
                if let Some((_, stable)) = project_ids
                    .iter()
                    .find(|(actual, _)| value.as_str() == *actual)
                {
                    *value = (*stable).into();
                }
            }
            let kind = match field {
                "fileId" => "file",
                "registrationEpoch" => "epoch",
                "value" if value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()) => {
                    "incarnation"
                }
                "confirmToken" if value.starts_with("rel1:") => "token",
                _ => return,
            };
            let next = identities.len() as u64 + 1;
            let number = identities
                .entry((kind.into(), value.clone()))
                .or_insert(next);
            *value = match kind {
                "file" => format!("123:{number}"),
                "epoch" => format!("{number:032x}"),
                "incarnation" => format!("{number:064x}"),
                _ => {
                    let (_, tail) = value.split_once(':').unwrap();
                    let (generation, _) = tail.split_once(':').unwrap();
                    format!("rel1:{generation}:{number:064x}")
                }
            };
        }
        _ => {}
    }
}

fn normalize_prompt_paths(value: &mut String, path: &str) {
    // Older recorded prompts can have doubled Windows path separators.
    let escaped = path.replace('\\', r"\\");
    if value.contains(&escaped) {
        *value = value.replace(&escaped, "/work");
    }
    if value.contains(path) {
        *value = value.replace(path, "/work");
    }
    *value = value
        .replace(r"/work\\", "/work/")
        .replace(r"/work\", "/work/");
    // On hosts with longer temp directories (5-digit PIDs, /private/tmp, or Windows
    // AppData\Local\Temp), folder_approval::prompt::fit replaces $HOME with ~ or
    // elides middle path components with '…'. Normalize only the temporary-dir prefix
    // ahead of the fixture's folder basenames so the recorded prompt is OS-independent.
    for marker in [" from \"", " to \"", ": \""] {
        let Some(start) = value.find(marker).map(|i| i + marker.len()) else {
            continue;
        };
        let Some(end) = value[start..].find('"').map(|i| start + i) else {
            continue;
        };
        let quoted = &value[start..end];
        let normalized_sep = quoted.replace(r"\\", "/").replace('\\', "/");
        if normalized_sep.starts_with("/work/") {
            if normalized_sep != quoted {
                value.replace_range(start..end, &normalized_sep);
            }
            continue;
        }
        if normalized_sep.contains('…') || normalized_sep.starts_with("~/") {
            if let Some((_, tail)) = normalized_sep.rsplit_once('/') {
                if tail.starts_with("orchard") {
                    // This code identifies the real path under the temporary
                    // directory, which the recording replaces with /work.
                    if value[end + 1..].starts_with(" (path ") {
                        let full_path = Path::new(path).join(tail);
                        let digest = entorhinal_catalog::sha256_hex(full_path.to_str().unwrap());
                        let code = format!(" (path {})", &digest[..6]);
                        assert!(value[end + 1..].starts_with(&code), "{value}");
                        value.replace_range(end + 1..end + 1 + code.len(), "");
                    }
                    value.replace_range(start..end, &format!("/work/{tail}"));
                }
            }
        }
    }
}

fn request(from: &str, to: &str) -> Value {
    json!({"projectId":PROJECT,"fromRoot":from,"toRoot":to})
}

fn git_config(root: &str, repo: &str) {
    let git = Path::new(root).join(".git");
    fs::create_dir_all(&git).unwrap();
    fs::write(
        git.join("config"),
        format!("[remote \"origin\"]\nurl = https://github.com/orchard/{repo}.git\n"),
    )
    .unwrap();
}

fn assert_missing_source(listed: &Value, from: &str) {
    let root = &listed["result"]["projects"][0]["rootRecords"][0];
    assert_eq!(root["root"], from);
    assert_eq!(root["identity"], "unverifiable");
    assert_eq!(root["approval"]["state"], "unapproved");
    assert_eq!(root.get("registrationEpoch"), Some(&Value::Null));
    assert!(root["registrationRevision"]
        .as_str()
        .unwrap()
        .starts_with("rev1:"));
    assert!(root.get("fileId").is_none());
    assert!(root.get("replacedRoots").is_none());
}

fn assert_approved_destination(listed: &Value, from: &str, to: &str) {
    let root = &listed["result"]["projects"][0]["rootRecords"][0];
    assert_eq!(root["root"], to);
    assert_eq!(root["identity"], "bound");
    assert_eq!(root["approval"]["state"], "approved");
    assert!(root["registrationEpoch"].is_string());
    assert!(root["registrationRevision"]
        .as_str()
        .unwrap()
        .starts_with("rev1:"));
    assert_eq!(root["replacedRoots"], json!([from]));
}

#[tokio::test]
async fn relocate_root_served_local_success_rewrites_idle_sessions_and_enumerates_history() {
    let mut s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.path("orchard-2027");
    s.register(&from, true);
    let old_session_root = Path::new(&from).join("apps/web");
    let new_session_root = Path::new(&to).join("apps/web");
    s.session(old_session_root.to_str().unwrap());
    s.activity("idle");
    fs::rename(&from, &to).unwrap();
    let (before, _, _) = s
        .record(
            "enumerate-missing-bound-source",
            DIRECT,
            "enumerate",
            json!({}),
        )
        .await;
    let epoch: String = s
        .connection()
        .query_row(
            "SELECT registration_epoch FROM root_binding WHERE canonical_root=?1",
            [&from],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!epoch.is_empty());
    assert_missing_source(&before, &from);
    let mut req = request(&from, &to);
    req["expectedRegistrationRevision"] =
        before["result"]["projects"][0]["rootRecords"][0]["registrationRevision"].clone();
    req["requestKey"] = json!("relocate-local-1");
    let (reply, _, prompts) = s.record("local-relocation", DIRECT, METHOD, req).await;
    assert_eq!(prompts.len(), 1);
    assert_eq!(
        reply["result"]["affectedAgents"],
        json!([{"agentId":AGENT,"name":"ORCHARD","sessionRoots":[{"from":old_session_root,"to":new_session_root}]}])
    );
    let (listed, _, prompts) = s
        .record(
            "enumerate-relocated-project",
            DIRECT,
            "enumerate",
            json!({}),
        )
        .await;
    assert!(prompts.is_empty());
    assert_approved_destination(&listed, &from, &to);
    assert_eq!(
        reply["result"]["project"]["rootRecords"][0]["registrationRevision"],
        listed["result"]["projects"][0]["rootRecords"][0]["registrationRevision"],
    );
    let resolved =
        s.f.success(DIRECT, "resolve", json!({"canonicalRoot":to}))
            .await;
    assert_eq!(resolved["rootRecords"][0]["replacedRoots"], json!([from]));
    assert!(resolved["rootRecords"][0]
        .get("registrationRevision")
        .is_none());
    s.publish("local-success.json");
}

#[tokio::test]
async fn relocate_root_served_chats_cannot_follow_before_busy_check_or_prompt() {
    let mut s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.path("orchard-2027");
    s.register(&from, true);
    s.session(&from);
    s.activity("active");
    fs::rename(&from, &to).unwrap();

    let running = json!({
        "module_id": "prefrontal", "ready": true, "roles": [], "control_ops": [],
    });
    let cases = [
        (
            "agent-coordination-too-old",
            DaemonSnapshot::new(1, vec![], vec![running]),
            "Update Agent Coordination before relocating this folder.",
            "agent_coordination_too_old",
            "update",
        ),
        (
            "agent-coordination-not-running",
            DaemonSnapshot::new(
                1,
                vec![
                    json!({"module_id": "prefrontal", "enabled": false, "state": "stopped", "live": false, "health": "ok"}),
                ],
                vec![],
            ),
            "Wait for Agent Coordination to start before relocating this folder.",
            "agent_coordination_not_running",
            "wait",
        ),
    ];
    for (case, snapshot, message, cause, group) in cases {
        s.f.handler.participant_discovery = Arc::new(FakeDaemon::new(snapshot));
        let (reply, _, prompts) = s.record(case, DIRECT, METHOD, request(&from, &to)).await;
        assert!(prompts.is_empty(), "{case}");
        assert_eq!(
            reply,
            json!({"code": "chats_cannot_follow", "message": message,
                   "detail": {"causes": [{"code": cause, "group": group}]}}),
            "{case}",
        );
    }
    s.f.handler.participant_discovery = capable_daemon();
    for (case, file, cause, group, prompt_count, script) in [
        (
            "folder-check-runner-too-old",
            "runner-too-old.json",
            "chat_program_too_old",
            "update",
            0,
            vec![FollowReply::Recording("runner-too-old.json")],
        ),
        (
            "folder-check-work-running",
            "work-running.json",
            "work_running",
            "wait",
            0,
            vec![FollowReply::Recording("work-running.json")],
        ),
        (
            "folder-hold-turn-running",
            "turn-running.json",
            "turn_running",
            "wait",
            1,
            vec![
                FollowReply::Recording("ready.json"),
                FollowReply::Recording("turn-running.json"),
            ],
        ),
    ] {
        if prompt_count == 1 {
            s.activity("idle");
        }
        let transport = FollowScript::install(&mut s, &from, script);
        let (reply, _, prompts) = s.record(case, DIRECT, METHOD, request(&from, &to)).await;
        assert_eq!(prompts.len(), prompt_count, "{case}");
        assert_eq!(transport.hold_keys().len(), prompt_count, "{case}");
        assert_eq!(reply["code"], "chats_cannot_follow", "{case}");
        let causes = reply["detail"]["causes"].as_array().unwrap();
        assert_eq!(causes.len(), 1, "{case}");
        assert_eq!(causes[0]["code"], cause, "{case}");
        assert_eq!(causes[0]["group"], group, "{case}");
        assert_eq!(causes[0]["module"], "prefrontal", "{case}");
        let recorded: Value = serde_json::from_slice(&recording_reply(file)).unwrap();
        let mut blocked = recorded["result"]["blocked"].clone();
        for item in blocked.as_array_mut().unwrap() {
            item["causes"][0]["module"] = json!("prefrontal");
        }
        assert_eq!(reply["detail"]["blocked"], blocked, "{case}");
        assert_eq!(s.registered_root(), from, "{case}");
    }
    s.publish("chats-cannot-follow.json");
}

#[tokio::test]
async fn relocate_root_served_register_reuses_old_path_without_reusing_identity() {
    let mut s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.path("orchard-2027");
    let register = json!({"name": "Orchard", "roots": [from]});
    let (registered, _, _) = s
        .record("register-original", DIRECT, "register", register.clone())
        .await;
    let original = registered["result"]["projectId"].as_str().unwrap();

    fs::rename(&from, &to).unwrap();
    let (moved, _, prompts) = s
        .record(
            "relocate-original",
            DIRECT,
            METHOD,
            json!({"projectId": original, "fromRoot": from, "toRoot": to}),
        )
        .await;
    assert_eq!(prompts.len(), 1);
    assert_eq!(moved["result"]["project"]["projectId"], original);

    fs::create_dir(&from).unwrap();
    let (registered, _, _) = s
        .record("register-new-at-old-path", DIRECT, "register", register)
        .await;
    let new = registered["result"]["projectId"].as_str().unwrap();
    assert_ne!(new, original);

    let (listed, _, prompts) = s
        .record("enumerate-both-projects", DIRECT, "enumerate", json!({}))
        .await;
    assert!(prompts.is_empty());
    let projects = listed["result"]["projects"].as_array().unwrap();
    assert_eq!(projects.len(), 2);
    let lookup = |id: &str| projects.iter().find(|p| p["projectId"] == id).unwrap();
    let (old_project, new_project) = (lookup(original), lookup(new));
    assert_eq!(old_project["name"], "Orchard");
    assert_eq!(new_project["name"], "Orchard");
    assert_eq!(old_project["roots"], json!([to]));
    assert_eq!(new_project["roots"], json!([from]));
    let old_root = &old_project["rootRecords"][0];
    let new_root = &new_project["rootRecords"][0];
    assert_eq!(old_root["replacedRoots"], json!([from]));
    assert!(new_root.get("replacedRoots").is_none());
    assert!(old_root["registrationEpoch"].is_string());
    assert!(new_root["registrationEpoch"].is_string());
    assert_ne!(old_root["registrationEpoch"], new_root["registrationEpoch"]);

    // The minted IDs depend on the fixture path, as does their order in enumerate.
    s.records.last_mut().unwrap()["reply"]["result"]["projects"] =
        json!([old_project, new_project]);
    s.publish_with_project_ids(
        "reuse-old-path-same-name.json",
        &[(original, PROJECT), (new, "pj-0123456789abcdf0")],
    );
}

#[tokio::test]
async fn relocate_root_served_paired_single_prompt_approves_new_or_already_registered_folder() {
    for (two_step, file) in [
        (false, "paired-success.json"),
        (true, "two-step-unapproved.json"),
    ] {
        let mut s = Scenario::new().await;
        let from = s.folder("orchard");
        let to = s.path("orchard-2027");
        s.register(&from, true);
        fs::rename(&from, &to).unwrap();
        let before = if two_step {
            s.f.handler
                .with_store(|store| {
                    store.add_root(
                        serde_json::from_value(json!({"projectId":PROJECT,"root":to})).unwrap(),
                    )?;
                    store.bind_root(&to, "fixture")
                })
                .unwrap();
            let (before, _, _) = s
                .record("registered-but-unapproved", APP, "enumerate", json!({}))
                .await;
            let target = &before["result"]["projects"][0]["rootRecords"][1];
            assert_eq!(target["root"], to);
            assert_eq!(target["approval"]["state"], "unapproved");
            before
        } else {
            let (before, _, _) = s
                .record(
                    "enumerate-missing-bound-source",
                    APP,
                    "enumerate",
                    json!({}),
                )
                .await;
            before
        };
        let mut req = request(&from, &to);
        req["expectedRegistrationRevision"] =
            before["result"]["projects"][0]["rootRecords"][0]["registrationRevision"].clone();
        req["requestKey"] = json!(if two_step {
            "relocate-two-step-1"
        } else {
            "relocate-paired-1"
        });
        let (reply, _, prompts) = s.record("paired-relocation", APP, METHOD, req).await;
        assert_eq!(
            prompts.len(),
            1,
            "paired relocation must prompt once: {reply}"
        );
        assert!(
            prompts[0].chars().count() <= entorhinal_core::agent::OPERATOR_SUMMARY_LIMIT,
            "prompt exceeded limit: {}",
            prompts[0]
        );
        assert!(
            prompts[0].starts_with("Update registered folder for project \"Orchard\" from \""),
            "unexpected prompt prefix: {}",
            prompts[0]
        );
        for field in [
            "Orchard",
            "orchard",
            "orchard-2027",
            "on ‹computer abababab›, asked from ‹Paired device›",
        ] {
            assert!(
                prompts[0].contains(field),
                "missing {field}: {}",
                prompts[0]
            );
        }
        let root = &reply["result"]["project"]["rootRecords"][0];
        assert_eq!(root["root"], to);
        assert_eq!(root["approval"]["state"], "approved");
        assert_eq!(root["replacedRoots"], json!([from]));
        if two_step {
            let before = &s.records[0]["reply"]["result"]["projects"][0]["rootRecords"][1];
            assert_eq!(root["registrationEpoch"], before["registrationEpoch"]);
        }
        s.publish(file);
    }
}

#[tokio::test]
async fn relocate_root_served_unbound_source_requires_confirmation() {
    let mut s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.path("orchard-2027");
    s.register(&from, false);
    fs::rename(&from, &to).unwrap();
    let (before, _, _) = s
        .record(
            "enumerate-missing-unbound-source",
            DIRECT,
            "enumerate",
            json!({}),
        )
        .await;
    let bindings: i64 = s
        .connection()
        .query_row(
            "SELECT count(*) FROM root_binding WHERE canonical_root=?1",
            [&from],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(bindings, 0);
    assert_missing_source(&before, &from);
    let mut req = request(&from, &to);
    req["expectedRegistrationRevision"] =
        before["result"]["projects"][0]["rootRecords"][0]["registrationRevision"].clone();
    req["requestKey"] = json!("relocate-unbound-1");
    let (refused, _, prompts) = s
        .record("unverified-source", DIRECT, METHOD, req.clone())
        .await;
    assert!(prompts.is_empty());
    assert_eq!(refused["code"], "different_target");
    assert_eq!(refused["detail"]["reason"], "source_unverified");
    req["requestKey"] = json!("relocate-unbound-2");
    req["confirmToken"] = refused["detail"]["confirmToken"].clone();
    let (success, _, prompts) = s
        .record("confirmed-unverified-source", DIRECT, METHOD, req)
        .await;
    assert_eq!(prompts.len(), 1);
    assert_eq!(
        success["result"]["project"]["rootRecords"][0]["approval"]["state"],
        "approved"
    );
    let (after, _, _) = s
        .record(
            "enumerate-relocated-project",
            DIRECT,
            "enumerate",
            json!({}),
        )
        .await;
    assert_approved_destination(&after, &from, &to);
    s.publish("unbound-source.json");
}

#[tokio::test]
async fn relocate_root_served_refuses_old_revision_after_source_is_bound() {
    let mut s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.path("orchard-2027");
    s.register(&from, false);
    let (listed, _, _) = s
        .record("unbound-source-revision", DIRECT, "enumerate", json!({}))
        .await;
    let source = &listed["result"]["projects"][0]["rootRecords"][0];
    assert_eq!(source["identity"], "unbound");
    assert!(source["registrationRevision"].is_string());
    let mut req = request(&from, &to);
    req["expectedRegistrationRevision"] = source["registrationRevision"].clone();
    s.f.handler
        .with_store(|store| store.bind_root(&from, "fixture"))
        .unwrap();
    fs::rename(&from, &to).unwrap();
    let (reply, _, prompts) = s
        .record("source-bound-since-enumerate", DIRECT, METHOD, req)
        .await;
    assert!(prompts.is_empty());
    assert_eq!(reply["code"], "binding_stale");
    assert_eq!(reply["detail"], json!({"which":"fromRoot","root":from}));
    s.publish("binding-stale.json");
}

#[tokio::test]
async fn relocate_root_served_stale_target_refuses_with_or_without_a_new_match() {
    for (matches, file) in [
        (false, "stale-target-unproven.json"),
        (true, "stale-target-now-matches.json"),
    ] {
        let mut s = Scenario::new().await;
        let from = s.folder("orchard");
        let to = s.folder("orchard-2027");
        s.register(&from, true);
        let (before, _, _) = s.call(DIRECT, "enumerate", json!({})).await;
        let mut req = request(&from, &to);
        req["expectedRegistrationRevision"] =
            before["result"]["projects"][0]["rootRecords"][0]["registrationRevision"].clone();
        req["requestKey"] = json!("relocate-stale-1");
        let (initial, _, _) = s.record("first-target", DIRECT, METHOD, req.clone()).await;
        assert_eq!(initial["code"], "different_target");
        req["requestKey"] = json!("relocate-stale-2");
        req["confirmToken"] = initial["detail"]["confirmToken"].clone();
        fs::rename(&to, s.path("original-target")).unwrap();
        if matches {
            fs::rename(&from, &to).unwrap();
        } else {
            fs::create_dir(&to).unwrap();
        }
        let (stale, _, prompts) = s
            .record("changed-target", DIRECT, METHOD, req.clone())
            .await;
        assert!(prompts.is_empty());
        assert_eq!(stale["code"], "different_target_stale");
        assert_eq!(stale["detail"]["nowMatches"], matches);
        if matches {
            assert!(stale["detail"].get("confirmToken").is_none());
        } else {
            assert!(stale["detail"]["confirmToken"]
                .as_str()
                .unwrap()
                .starts_with("rel1:"));
            assert_ne!(stale["detail"]["confirmToken"], req["confirmToken"]);
        }
        s.publish(file);
    }
}

#[tokio::test]
async fn relocate_root_served_different_repository_refuses_even_with_same_checkout_marker() {
    let mut s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.path("orchard-2027");
    git_config(&from, "original");
    s.register(&from, true);
    s.connection().execute("UPDATE project_root SET root_key_kind='remote',root_key='orchard/original' WHERE canonical_root=?1", [&from]).unwrap();
    fs::rename(&from, &to).unwrap();
    git_config(&to, "replacement");
    let (reply, _, prompts) = s
        .record(
            "repointed-origin-with-same-incarnation",
            DIRECT,
            METHOD,
            request(&from, &to),
        )
        .await;
    assert!(prompts.is_empty());
    assert_eq!(reply["code"], "different_repository");
    assert_eq!(reply["detail"]["oldRepository"], "orchard/original");
    assert_eq!(reply["detail"]["newRepository"], "orchard/replacement");
    s.publish("different-repository.json");
}

#[tokio::test]
async fn relocate_root_served_busy_blocks_active_unknown_move_and_archive() {
    let mut s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.path("orchard-2027");
    s.register(&from, true);
    s.session(&from);
    fs::rename(&from, &to).unwrap();
    let req = request(&from, &to);
    for state in ["unknown", "active", "moving", "archiving"] {
        match state {
            "active" => s.activity("active"),
            "moving" | "archiving" => {
                s.activity("idle");
                let db = s.connection();
                db.execute("DELETE FROM agent_move", []).unwrap();
                let archive = state == "archiving";
                db.execute(
                    "INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms,kind,archive_id)
                     VALUES ('cut-sample',?1,'source','sample-peer','written','{}',1,0,0,1,1,?2,?3)",
                    params![AGENT, archive.then_some("archive"), archive.then_some("archive-sample")],
                ).unwrap();
            }
            _ => {}
        }
        let (reply, _, prompts) = s.record(state, DIRECT, METHOD, req.clone()).await;
        assert!(prompts.is_empty());
        assert_eq!(reply["code"], "root_busy");
        assert_eq!(reply["detail"]["which"], "fromRoot");
        assert_eq!(reply["detail"]["agents"][0]["state"], state);
    }
    s.publish("root-busy.json");
}

#[tokio::test]
async fn relocate_root_served_rechecks_busy_after_operator_confirmation() {
    let s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.path("orchard-2027");
    s.register(&from, true);
    s.session(&from);
    s.activity("idle");
    fs::rename(&from, &to).unwrap();
    let liveness = s.f.handler.liveness.clone();
    *s.prompt.before_reply.lock().unwrap() = Some(Box::new(move || {
        liveness.lock().unwrap().bus.apply(Update::Put("sample-session".into(), json!({
            "harness":"codex","sessionId":"sample-session","state":"active","lastActivityMs":1,
        }).to_string().into_bytes())).unwrap();
    }));
    let (reply, _, prompts) = s.call(DIRECT, METHOD, request(&from, &to)).await;
    assert_eq!(prompts.len(), 1);
    assert_eq!(reply["code"], "root_busy");
    assert_eq!(reply["detail"]["agents"][0]["state"], "active");
    assert_eq!(
        s.connection()
            .query_row("SELECT canonical_root FROM project_root", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        from
    );
}

#[tokio::test]
async fn relocate_root_served_retry_is_byte_exact_and_refusals_do_not_prompt() {
    let mut s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.path("orchard-2027");
    s.register(&from, true);
    fs::rename(&from, &to).unwrap();
    let (before, _, _) = s.call(DIRECT, "enumerate", json!({})).await;
    let mut req = request(&from, &to);
    req["expectedRegistrationRevision"] =
        before["result"]["projects"][0]["rootRecords"][0]["registrationRevision"].clone();
    req["requestKey"] = json!("relocate-req-1");
    let (_, committed, prompts) = s.record("committed", DIRECT, METHOD, req.clone()).await;
    assert_eq!(prompts.len(), 1);
    assert!(committed.is_some());
    fs::rename(&to, s.path("orchard-2028")).unwrap();
    let (_, replay, prompts) = s
        .record(
            "exact-replay-with-both-paths-gone",
            DIRECT,
            METHOD,
            req.clone(),
        )
        .await;
    assert_eq!(replay, committed);
    assert!(prompts.is_empty());
    published_file(
        DIR,
        "cached-replay.json",
        std::mem::take(&mut s.records)
            .into_iter()
            .map({
                let mut identities = BTreeMap::new();
                let path = &s.path;
                move |mut record| {
                    normalize(&mut record, "", path, &mut identities, &[]);
                    format!("  {record}")
                }
            })
            .collect(),
    );

    let mut changed = req.clone();
    changed["toRoot"] = json!(s.path("orchard-2028"));
    let (conflict, _, prompts) = s
        .record("same-key-different-target", DIRECT, METHOD, changed)
        .await;
    assert!(prompts.is_empty());
    assert_eq!(conflict["code"], "request_key_conflict");

    let db = s.connection();
    db.execute(
        "UPDATE registry_journal SET request_key='other-op' WHERE op='register'",
        [],
    )
    .unwrap();
    let mut reused = req.clone();
    reused["requestKey"] = json!("other-op");
    let (conflict, _, prompts) = s
        .record("other-operation-key", DIRECT, METHOD, reused)
        .await;
    assert!(prompts.is_empty());
    assert_eq!(conflict["code"], "request_key_reused_across_ops");

    db.execute_batch("DELETE FROM registry_journal; DELETE FROM relocate_root_receipt; DELETE FROM project_root_replaced;").unwrap();
    let (missing, _, prompts) = s
        .record("after-journal-reset-with-source-gone", DIRECT, METHOD, req)
        .await;
    assert!(prompts.is_empty());
    assert_eq!(missing["code"], "root_not_registered");
    assert_eq!(missing["detail"], json!({"which":"fromRoot","root":from}));
    s.publish("retry-refusals.json");
}

#[tokio::test]
async fn relocate_root_served_refuses_claimed_paired_app_and_flow() {
    let s = Scenario::new().await;
    let mut claimed = crate::tests::app_stamp();
    claimed.attributes.federated.as_mut().unwrap().remote_claim =
        Some(subc_protocol::scope::RemoteClaim::agent(AGENT));
    let mut flow = crate::tests::app_stamp();
    flow.attributes.flow_id = Some("sample-flow".into());
    for (stamp, code) in [
        (claimed, "caller_forbidden"),
        (flow, "flow_scope_not_admitted"),
    ] {
        s.f.handler.route_admissions().insert(
            APP,
            RouteAdmission::from_bind(Some(reserved("callosum")), Some(&stamp)),
        );
        let (reply, _, prompts) = s
            .call(APP, METHOD, request("/work/orchard", "/work/orchard-2027"))
            .await;
        assert!(prompts.is_empty());
        assert_eq!(reply["code"], code);
    }
}

#[tokio::test]
async fn relocate_root_served_read_only_refusal_not_masked_by_active_prompt_and_restore_blocks() {
    let s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.folder("other");
    s.register(&from, true);
    s.session(&from);
    s.activity("idle");

    // Hold the confirmation slot on another route; a read-only different_target
    // refusal must still report different_target, not confirmation_in_progress.
    let _busy_slot = crate::agent_ops::ConfirmationGuard::take(&s.f.handler.confirmation_slot, APP)
        .expect("slot is free");
    let (reply, _, prompts) = s.call(DIRECT, METHOD, request(&from, &to)).await;
    assert!(prompts.is_empty());
    assert_eq!(reply["code"], "different_target");

    // An in-flight restore checkpoint on the project's Fonso must block relocation.
    let db = s.connection();
    db.execute(
        "INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms,kind,archive_id)
         VALUES ('cut-restore',?1,'receiver','sample-peer','staged','{}',1,0,0,1,1,'restore','arch-1')",
        params![AGENT],
    )
    .unwrap();
    let moved_to = s.path("orchard-2027");
    fs::rename(&from, &moved_to).unwrap();
    let (reply, _, prompts) = s.call(DIRECT, METHOD, request(&from, &moved_to)).await;
    assert!(prompts.is_empty());
    assert_eq!(reply["code"], "root_busy");
    assert_eq!(
        reply["detail"]["agents"],
        json!([{"agentId":AGENT,"name":"ORCHARD","state":"moving"}])
    );
}
