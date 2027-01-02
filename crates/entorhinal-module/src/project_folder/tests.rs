use super::*;
use crate::{
    agent_ops::OperatorConfirmer,
    install_store,
    served_vectors::published_file,
    tests::{canonical_test_path, hello_ack, scratch_descriptor},
};
#[cfg(not(windows))]
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64};
use subc_client_rs::{HandlerOutcome, ModuleHandler};
use tokio::sync::mpsc;

const ROUTE: RouteKey = (49, 1);
const INCARNATION: &str = "folder-fixture-incarnation";
const TOKEN: &str = "folder-fixture-token-not-a-credential";
const DIR: &str = "project-folder-v1";

pub(super) struct RecoverySqlGate {
    entered: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

impl RecoverySqlGate {
    pub(super) fn pause(self) {
        let _ = self.entered.send(());
        let _ = self.release.recv();
    }
}

#[tokio::test]
async fn project_folder_startup_recovery_releases_store_before_shutdown_returns() {
    let (root, descriptor) = scratch_descriptor("folder-startup-shutdown");
    let handler = ProjectsHandler::with_runtime(INCARNATION.into(), crate::unix_millis);
    let folders = handler.project_folders.clone();
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    *folders.recovery_sql_gate.lock().unwrap() = Some(RecoverySqlGate {
        entered,
        release: gate,
    });
    handler.on_hello_ack(&hello_ack(&descriptor)).await;
    tokio::time::timeout(Duration::from_secs(30), running)
        .await
        .expect("startup recovery did not reach SQL")
        .unwrap();

    let mut restart = std::pin::pin!(async {
        crate::tests::stop_store_tasks(&handler).await;
        drop(handler);
        RegistryStore::open(&descriptor)
    });
    // Keep recovery's writer lease held until shutdown reaches the folder worker.
    // If shutdown skips the folder stop, reopen while recovery still holds the store.
    let early_reopen = tokio::select! {
        biased;
        result = &mut restart => Some(result),
        () = folders.stop.cancelled() => None,
    };
    drop(release);
    let reopened = match early_reopen {
        Some(result) => result,
        None => restart.await,
    };
    drop(reopened.expect("restart found startup folder recovery still holding the store"));
    std::fs::remove_dir_all(root).unwrap();
}

#[derive(Clone)]
pub(super) struct GitFixture {
    fixture: PathBuf,
    secret_seen: Arc<Mutex<bool>>,
    started: Arc<tokio::sync::Notify>,
    sequence: Arc<AtomicU64>,
    clone_calls: Arc<AtomicU64>,
    missing: bool,
}

impl GitFixture {
    pub(super) fn missing(&self) -> bool {
        self.missing
    }

    pub(super) fn job_id(&self, _: String) -> String {
        format!(
            "folder-fixture-{:02}",
            self.sequence.fetch_add(1, Ordering::Relaxed)
        )
    }

    pub(super) fn clone_command(
        &self,
        command: &mut tokio::process::Command,
        source: &Source,
    ) -> Option<&'static [u8]> {
        let url = source.url()?;
        self.clone_calls.fetch_add(1, Ordering::Relaxed);
        let os_command = command.as_std();
        #[cfg(not(windows))]
        let program = PathBuf::from(os_command.get_program());
        let args = os_command
            .get_args()
            .map(|arg| arg.to_string_lossy())
            .collect::<Vec<_>>();
        assert!(args
            .iter()
            .all(|arg| !arg.contains(TOKEN) && !arg.contains("Authorization:")));
        if matches!(source, Source::Github { .. }) {
            let header = os_command
                .get_envs()
                .find_map(|(key, value)| {
                    (key == "GIT_CONFIG_VALUE_0").then(|| value.unwrap().to_string_lossy())
                })
                .unwrap();
            use base64::Engine as _;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(header.strip_prefix("Authorization: Basic ").unwrap())
                .unwrap();
            assert_eq!(bytes, format!("x-access-token:{TOKEN}").as_bytes());
            *self.secret_seen.lock().unwrap() = true;
        }
        if url.ends_with("/hold-with-progress") {
            #[cfg(windows)]
            return windows_fixture(command, "tree");
            #[cfg(not(windows))]
            {
                *command = git::git_command(&program);
                // Hold the fake clone open on stdin after writing a Git progress line.
                command
                    .args([
                        "-c",
                        "alias.fixture-progress=!printf 'Receiving objects:  60%% (6/10), 1.50 MiB | 200 KiB/s\\r' >&2; read -r line",
                        "fixture-progress",
                    ])
                    .stdin(Stdio::piped());
                return Some(b"");
            }
        }
        #[cfg(unix)]
        if url.ends_with("/hold-with-helpers") {
            *command = git::git_command(&program);
            // Two helpers outlive a Git that is killed alone: one keeps writing
            // into the staging folder, and one just stays around. The second
            // one's process id goes where the cleanup doesn't delete it.
            command
                .args([
                    "-c",
                    "alias.fixture-helpers=!sleep 30 & echo $! >../helper.pid; while echo x >>written; do :; done & printf 'Receiving objects:  60%% (6/10), 1.50 MiB | 200 KiB/s\\r' >&2; read -r line",
                    "fixture-helpers",
                ])
                .stdin(Stdio::piped());
            return Some(b"");
        }
        if url.ends_with("/hold") {
            self.started.notify_one();
            #[cfg(windows)]
            return windows_fixture(command, "hold");
            #[cfg(not(windows))]
            {
                *command = git::git_command(&program);
                command
                    .args(["hash-object", "--stdin"])
                    .stdin(Stdio::piped());
                return Some(b"");
            }
        }
        if url.ends_with("/private") {
            #[cfg(windows)]
            return windows_fixture(command, "private");
            #[cfg(not(windows))]
            {
                *command = git::git_command(&program);
                command.args(["credential", "fill"]).stdin(Stdio::piped());
                return Some(b"protocol=https\nhost=fixtures.invalid\n\n");
            }
        }
        if url.ends_with("/full") {
            #[cfg(windows)]
            return windows_fixture(command, "full");
            #[cfg(not(windows))]
            {
                *command = git::git_command(&program);
                command.args([
                    "-c",
                    "alias.fixture-full=!echo 'No space left on device' >&2; exit 1",
                    "fixture-full",
                ]);
                return None;
            }
        }
        if matches!(
            source,
            Source::Github {
                installation_id: 3,
                ..
            }
        ) {
            // Make Git echo the fake credential on stderr without putting it
            // in argv or using the network, as a failing child could do.
            #[cfg(windows)]
            return windows_fixture(command, "secret");
            #[cfg(not(windows))]
            {
                *command = git::git_command(&program);
                command
                    .args(["-c", "credential.interactive=true", "credential", "fill"])
                    .stdin(Stdio::piped());
                return Some(b"protocol=https\nhost=folder-fixture-token-not-a-credential\n\n");
            }
        }
        let fixture = if url.ends_with("/missing") {
            self.fixture.join("nonexistent")
        } else {
            self.fixture.clone()
        };
        let target = reqwest::Url::from_file_path(fixture).unwrap();
        let header_count = usize::from(matches!(source, Source::Github { .. }));
        command
            .env("GIT_ALLOW_PROTOCOL", "file")
            .env("GIT_CONFIG_COUNT", (header_count + 1).to_string())
            .env(
                format!("GIT_CONFIG_KEY_{header_count}"),
                format!("url.{target}.insteadOf"),
            )
            .env(format!("GIT_CONFIG_VALUE_{header_count}"), url);
        None
    }
}

#[cfg(windows)]
const FIXTURE_MODE: &str = "CK_PROJECT_FOLDER_FIXTURE_MODE";
#[cfg(windows)]
const HELD_FILE: &str = "held-open-by-clone-helper";

#[cfg(windows)]
fn fixture_process() -> std::process::Command {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command.args([
        "--exact",
        "project_folder::tests::project_folder_git_fixture",
        "--ignored",
        "--nocapture",
    ]);
    command
}

#[cfg(windows)]
fn windows_fixture(command: &mut tokio::process::Command, mode: &str) -> Option<&'static [u8]> {
    use std::process::Stdio;

    let mut fixture = fixture_process();
    fixture
        .env_clear()
        .envs(
            command
                .as_std()
                .get_envs()
                .filter_map(|(k, v)| Some((k, v?))),
        )
        .env(FIXTURE_MODE, mode)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    *command = fixture.into();
    command.kill_on_drop(true);
    None
}

#[cfg(windows)]
#[test]
#[ignore = "started by the fake Git command"]
fn project_folder_git_fixture() {
    use std::os::windows::fs::OpenOptionsExt;

    let mode = std::env::var(FIXTURE_MODE).unwrap();
    let hold = || std::thread::sleep(Duration::from_secs(45));
    match mode.as_str() {
        "hold" => hold(),
        "tree" => {
            let status = fixture_process()
                .env(FIXTURE_MODE, "lock")
                .status()
                .unwrap();
            assert!(status.success());
        }
        "lock" => {
            let _file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .share_mode(0)
                .open(HELD_FILE)
                .unwrap();
            eprint!("Receiving objects:  60% (6/10), 1.50 MiB | 200 KiB/s\r");
            hold();
        }
        "private" => {
            eprintln!("fatal: terminal prompts disabled");
            std::process::exit(1);
        }
        "full" => {
            eprintln!("No space left on device");
            std::process::exit(1);
        }
        "secret" => {
            eprintln!("fatal: could not read username for 'https://{TOKEN}'");
            std::process::exit(1);
        }
        _ => panic!("unknown fixture mode {mode}"),
    }
}

#[derive(Default)]
struct Confirm(Mutex<Vec<(String, Option<String>)>>);

#[async_trait::async_trait]
impl OperatorConfirmer for Confirm {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.0.lock().unwrap().push((summary.into(), None));
        Ok(())
    }

    async fn confirm_operation(
        &self,
        summary: &str,
        _: RouteKey,
        method: &str,
    ) -> Result<(), OperatorConfirmError> {
        self.0
            .lock()
            .unwrap()
            .push((summary.into(), Some(method.into())));
        Ok(())
    }
}

struct FakeVault;

fn recorded_rate_limit_reply() -> Value {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/installation-token-v1/installation-token-v1.json"
    ))
    .unwrap();
    vectors["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["case"] == "rate-limited")
        .unwrap()["reply"]
        .clone()
}

#[test]
fn project_folder_retry_delay_mapping() {
    use cortexkit_claustrum_client::decode_installation_token_reply;

    let reply = recorded_rate_limit_reply();
    for (value, expected) in [
        (Some(json!(60000)), Some(60000)),
        (None, None),
        (Some(json!("bad")), None),
    ] {
        let mut reply = reply.clone();
        let error = reply["result"]["error"].as_object_mut().unwrap();
        if let Some(value) = value {
            error.insert("retry_after_ms".into(), value);
        } else {
            error.remove("retry_after_ms");
        }
        let error = decode_installation_token_reply(&serde_json::to_vec(&reply).unwrap())
            .map_err(installation_token_refusal)
            .expect_err("refusal");
        assert_eq!(error.code, "rate_limited");
        assert_eq!(
            error
                .detail
                .as_ref()
                .and_then(|d| d["retry_after_ms"].as_u64()),
            expected
        );
        if expected.is_some() {
            assert!(error.message.contains("try again after 60000 milliseconds"));
        }
    }
}

#[test]
fn project_folder_maps_recorded_installation_token_replies() {
    use cortexkit_claustrum_client::decode_installation_token_reply;

    let vectors: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/installation-token-v1/installation-token-v1.json"
    ))
    .unwrap();
    assert_eq!(vectors["v"], "ck-installation-token/v1");
    let cases = vectors["cases"].as_array().unwrap();
    let expected = [
        ("mint", None),
        ("disabled", Some("github_unavailable")),
        ("wrong-method", Some("invalid_request")),
        ("unauthorized", Some("account_sign_in_required")),
        ("invalid-request", Some("invalid_request")),
        ("installation-not-bound", Some("installation_not_bound")),
        ("account-inactive", Some("account_inactive")),
        ("rate-limited", Some("rate_limited")),
        ("account-status-unavailable", Some("github_unavailable")),
        ("relay-internal", Some("github_unavailable")),
        (
            "repository-not-in-installation",
            Some("repository_not_in_installation"),
        ),
        ("permission-not-accepted", Some("permission_not_accepted")),
        ("installation-suspended", Some("installation_suspended")),
        ("github-unavailable", Some("github_unavailable")),
        ("step-up-required", Some("step_up_required")),
        ("scope-mismatch", Some("scope_mismatch")),
        ("store-error", Some("store_error")),
        ("not-found", Some("not_found")),
    ];
    assert_eq!(cases.len(), expected.len());
    for (case, (name, code)) in cases.iter().zip(expected) {
        assert_eq!(case["case"], name);
        let reply = serde_json::to_vec(&case["reply"]).unwrap();
        let mapped = decode_installation_token_reply(&reply).map_err(installation_token_refusal);
        if let Some(code) = code {
            assert_eq!(mapped.expect_err(name).code, code, "{name}");
        } else {
            let minted = mapped.expect(name);
            assert_eq!(minted.repositories, ["fixture-org/example"]);
            assert!(minted.token.expose() == "fake-github-repository-token");
        }
    }
}

#[test]
fn project_folder_maps_unavailable_vault_route() {
    for error in [
        CredentialResolverError::unavailable(),
        CredentialResolverError::transport("internal SDK diagnostic"),
        cortexkit_claustrum_client::decode_wire_error(
            br#"{"code":"not_found","message":"internal route diagnostic"}"#,
        ),
    ] {
        let refusal = installation_token_refusal(error);
        assert_eq!(refusal.code, "github_unavailable");
        assert!(!refusal.message.contains("diagnostic"));
    }
}

#[async_trait::async_trait]
impl InstallationTokens for FakeVault {
    async fn mint(&self, id: u64, repository: &str) -> Result<Secret<String>, HandlerError> {
        assert_eq!(repository, "Example/checkout");
        if id == 1 || id == 3 {
            Ok(Secret::new(TOKEN.into()))
        } else if id == 4 {
            cortexkit_claustrum_client::decode_installation_token_reply(
                &serde_json::to_vec(&recorded_rate_limit_reply()).unwrap(),
            )
            .map(|minted| minted.token)
            .map_err(installation_token_refusal)
        } else {
            Err(HandlerError::new(
                "installation_not_bound",
                "the installation is not connected on this computer",
            ))
        }
    }
}

#[tokio::test]
async fn project_folder_rate_limited_sample() {
    let f = Fixture::new("folder-rate-limited", false).await;
    f.set_root().await;
    let request = add(
        "RateLimited",
        json!({"kind":"github","installation_id":4,"repository":"Example/checkout"}),
    );
    let accepted = call(&f.handler, ADD, request.clone()).await;
    let id = accepted["result"]["job_id"].as_str().unwrap();
    let done = f.settle(id).await;
    assert_eq!(done["result"]["state"], "failed");
    assert_eq!(done["result"]["reason"], "rate_limited");
    assert_eq!(done["result"]["retry_after_ms"], 60000);
    assert!(done["result"]["message"]
        .as_str()
        .unwrap()
        .contains("try again after 60000 milliseconds"));
    assert!(!f.root.join("RateLimited").exists());
    f.no_staging();
    published_file(
        DIR,
        "vault-rate-limited.json",
        vec![
            record(ADD, request, accepted.clone(), &f.root),
            record(JOB, json!({"job_id":id}), done, &f.root),
        ],
    );
}

#[derive(Debug, Default)]
pub(super) struct RegistrationGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    resume_registration: bool,
    error: Mutex<Option<HandlerError>>,
    attempts: AtomicU64,
    lose_reply: AtomicBool,
}

impl RegistrationGate {
    pub(super) async fn wait(&self) -> Option<HandlerError> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        self.entered.notify_one();
        self.release.notified().await;
        self.error.lock().unwrap().take().or_else(|| {
            (!self.resume_registration)
                .then(|| HandlerError::new("hub_write_unsettled", "no confirmed hub reply"))
        })
    }

    pub(super) fn lose_reply(&self) -> bool {
        self.lose_reply.swap(false, Ordering::Relaxed)
    }

    async fn entered(&self) {
        // Only stops a hang: a busy Windows runner needs more than ten seconds
        // for the clone that comes first.
        tokio::time::timeout(Duration::from_secs(180), self.entered.notified())
            .await
            .unwrap();
    }

    fn refuse(&self, code: &str, message: &str) {
        *self.error.lock().unwrap() = Some(HandlerError::new(code, message));
        self.release.notify_one();
    }
}

struct Fixture {
    dir: PathBuf,
    root: PathBuf,
    descriptor: crate::StorageDescriptor,
    handler: Arc<ProjectsHandler>,
    git: GitFixture,
    confirm: Arc<Confirm>,
}

fn handler(git: GitFixture, confirm: Arc<Confirm>) -> Arc<ProjectsHandler> {
    let mut handler =
        ProjectsHandler::with_runtime(INCARNATION.into(), || 700).with_operator_confirmer(confirm);
    handler.project_folders = Arc::new(Folders {
        git: git::Git { fixture: Some(git) },
        tokens: Arc::new(FakeVault),
        ..Folders::default()
    });
    handler.route_admissions().insert(
        ROUTE,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    handler.into_served().0
}

impl Fixture {
    async fn new(label: &str, missing: bool) -> Self {
        let (dir, descriptor) = scratch_descriptor(label);
        let root = canonical_test_path(&dir).join("workspace");
        std::fs::create_dir(&root).unwrap();
        let repository = canonical_test_path(&dir).join("repo");
        std::fs::create_dir(&repository).unwrap();
        let git = GitFixture {
            fixture: repository.clone(),
            secret_seen: Arc::default(),
            started: Arc::default(),
            sequence: Arc::default(),
            clone_calls: Arc::default(),
            missing,
        };
        let confirm = Arc::new(Confirm::default());
        let handler = handler(git.clone(), confirm.clone());
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .with_principal("fixture")
            .create_workspace_at(
                entorhinal_core::CreateWorkspaceRequest {
                    workspace_id: "wk-folder".into(),
                    name: "Folders".into(),
                },
                700,
            )
            .unwrap();
        install_store(
            &handler.store,
            &handler.health,
            &handler.catalog_sql,
            Ok(store),
        );
        handler.catalog_sql.wait().await;
        if !missing {
            async fn fixture_git(path: &Path, args: &[&str]) {
                let output = git::git_command(Path::new("git"))
                    .current_dir(path)
                    .args(args)
                    .output()
                    .await
                    .unwrap();
                assert!(
                    output.status.success(),
                    "git {args:?}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            fixture_git(&repository, &["init", "--quiet", "--template=", "."]).await;
            std::fs::write(
                repository.join("hello.txt"),
                "hello from the local repository\n",
            )
            .unwrap();
            std::fs::write(repository.join("image.bin"), "version https://git-lfs.github.com/spec/v1\noid sha256:0000000000000000000000000000000000000000000000000000000000000000\nsize 100\n").unwrap();
            fixture_git(&repository, &["add", "--", "hello.txt", "image.bin"]).await;
            fixture_git(
                &repository,
                &[
                    "update-index",
                    "--add",
                    "--cacheinfo",
                    "160000,aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa,other",
                ],
            )
            .await;
            fixture_git(
                &repository,
                &[
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@localhost",
                    "commit",
                    "-qm",
                    "fixture checkout",
                ],
            )
            .await;
        }
        Self {
            dir,
            root,
            descriptor,
            handler,
            git,
            confirm,
        }
    }

    async fn set_root(&self) {
        let answer = call(
            &self.handler,
            "set_workspace_root",
            json!({"workspaceId":"wk-folder","root":self.root}),
        )
        .await;
        assert!(answer.get("result").is_some(), "{answer}");
        self.confirm.0.lock().unwrap().clear();
    }

    async fn settle(&self, id: &str) -> Value {
        self.wait_for_job(id, |result| {
            matches!(
                result["state"].as_str(),
                Some("done" | "cancelled" | "failed")
            )
        })
        .await
    }

    async fn wait_for_job(&self, id: &str, ready: impl Fn(&Value) -> bool) -> Value {
        let mut changes = self.handler.project_folders.subscribe();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let reply = call(&self.handler, JOB, json!({"job_id":id})).await;
                let result = reply.get("result").unwrap_or_else(|| panic!("{reply}"));
                if ready(result) {
                    return reply;
                }
                changes.changed().await.unwrap();
            }
        })
        .await
        .expect("folder job did not reach the expected state")
    }

    fn no_staging(&self) {
        assert!(self.root.read_dir().unwrap().all(|entry| !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".ck-clone-")));
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        *self.handler.store.lock().unwrap() = None;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn call(handler: &ProjectsHandler, op: &str, request: Value) -> Value {
    let response = handler
        .handle_served_request(
            &serde_json::to_vec(&json!({"method":op,"params":request})).unwrap(),
            ROUTE,
        )
        .await;
    match response {
        HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
        HandlerOutcome::Error { code, message } => json!({"code":code,"message":message}),
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => json!({"code":code,"message":message,"detail":detail}),
        other => panic!("unexpected outcome: {other:?}"),
    }
}

fn add(name: &str, source: Value) -> Value {
    json!({"request_key":name,"workspace_id":"wk-folder","name":name,"source":source})
}

fn record(op: &str, request: Value, mut reply: Value, root: &Path) -> String {
    if let (JOB, Some(Value::Object(result))) = (op, reply.get_mut("result")) {
        // Git can report different progress for the same clone, depending on how it reads the pack.
        for field in ["received_bytes", "objects", "total_objects"] {
            result.remove(field);
        }
    }
    record_with_progress(op, request, reply, root)
}

fn record_with_progress(op: &str, request: Value, mut reply: Value, root: &Path) -> String {
    if let Some(path) = reply["result"]["path"].as_str() {
        let name = Path::new(path)
            .strip_prefix(root)
            .unwrap()
            .to_string_lossy();
        let (path, recorded) = (path.to_owned(), format!("<workspace folder>/{name}"));
        reply["result"]["path"] = json!(recorded);
        if reply["result"].get("project_id").is_some() {
            reply["result"]["project_id"] = json!("<registered project id>");
        }
        if let Some(message) = reply["result"]["message"].as_str() {
            // Replace the whole path, so that no Windows separator stays behind.
            reply["result"]["message"] = json!(message.replace(&path, &recorded));
        }
    }
    format!(
        "  {}",
        json!({"op":op,"principal":{"kind":"direct"},"request":request,"reply":reply})
    )
}

#[test]
fn project_folder_recorded_job_ignores_optional_git_progress() {
    let root = Path::new("workspace");
    let job = json!({"job_id":"folder-fixture-01"});
    let done = json!({"result":{"job_id":"folder-fixture-01","state":"done"}});
    let mut with_progress = done.clone();
    with_progress["result"]["received_bytes"] = json!(363);
    with_progress["result"]["objects"] = json!(4);
    with_progress["result"]["total_objects"] = json!(4);

    assert_eq!(
        record(JOB, job.clone(), with_progress, root),
        record(JOB, job, done, root)
    );
}

#[tokio::test]
async fn project_folder_served_vectors() {
    let f = Fixture::new("folder-vectors", false).await;
    let empty = add("Notes", json!({"kind":"empty"}));
    let missing_root = call(&f.handler, ADD, empty.clone()).await;
    assert_eq!(missing_root["code"], "workspace_folder_missing");
    published_file(
        DIR,
        "workspace-folder-missing.json",
        vec![record(ADD, empty.clone(), missing_root, &f.root)],
    );
    f.set_root().await;

    let missing = Fixture::new("folder-no-git", true).await;
    missing.set_root().await;
    let no_git = call(&missing.handler, ADD, empty.clone()).await;
    assert_eq!(no_git["code"], "git_missing");
    assert!(missing.confirm.0.lock().unwrap().is_empty());
    published_file(
        DIR,
        "git-missing.json",
        vec![record(ADD, empty.clone(), no_git, &missing.root)],
    );

    let accepted = call(&f.handler, ADD, empty.clone()).await;
    let id = accepted["result"]["job_id"].as_str().unwrap();
    let done = f.settle(id).await;
    assert_eq!(done["result"]["state"], "done", "{done}");
    assert!(f.root.join("Notes/.git").is_dir());
    assert_eq!(call(&f.handler, ADD, empty.clone()).await, accepted);
    let mut different = empty.clone();
    different["name"] = json!("Another name");
    assert_eq!(
        call(&f.handler, ADD, different).await["code"],
        "request_key_reused"
    );
    let trust = call(
        &f.handler,
        "trust",
        json!({"canonicalRoot":f.root.join("Notes")}),
    )
    .await;
    assert_eq!(
        trust["result"]["rootRecords"][0]["approval"]["state"], "approved",
        "{trust}"
    );
    let prompts = f.confirm.0.lock().unwrap().clone();
    assert_eq!(prompts.len(), 1, "{prompts:?}");
    assert_eq!(prompts[0].1.as_deref(), Some(ADD));
    assert!(
        prompts[0]
            .0
            .contains(&f.root.join("Notes").to_string_lossy().to_string()),
        "{prompts:?}"
    );
    assert!(prompts[0].0.contains("empty folder"));
    let job = json!({"job_id":id});
    published_file(
        DIR,
        "empty.json",
        vec![
            record(ADD, empty.clone(), accepted, &f.root),
            record(JOB, job, done, &f.root),
        ],
    );

    let mut occupied = empty;
    occupied["request_key"] = json!("notes-collision");
    let exists = call(&f.handler, ADD, occupied.clone()).await;
    assert_eq!(exists["code"], "folder_exists");
    assert_eq!(f.confirm.0.lock().unwrap().len(), 1);
    published_file(
        DIR,
        "folder-exists.json",
        vec![record(ADD, occupied, exists, &f.root)],
    );

    for (name, filename, source) in [
        (
            "GitHub",
            "github.json",
            json!({"kind":"github","installation_id":1,"repository":"Example/checkout"}),
        ),
        (
            "Public",
            "public-url.json",
            json!({"kind":"url","url":"https://fixtures.invalid/public"}),
        ),
        (
            "Private",
            "url-not-public.json",
            json!({"kind":"url","url":"https://fixtures.invalid/private"}),
        ),
        (
            "Unbound",
            "vault-refusal.json",
            json!({"kind":"github","installation_id":2,"repository":"Example/checkout"}),
        ),
        (
            "Broken",
            "clone-failed.json",
            json!({"kind":"url","url":"https://fixtures.invalid/missing"}),
        ),
    ] {
        let request = add(name, source.clone());
        let accepted = call(&f.handler, ADD, request.clone()).await;
        let id = accepted["result"]["job_id"]
            .as_str()
            .unwrap_or_else(|| panic!("{accepted}"));
        let mut done = f.settle(id).await;
        if matches!(name, "GitHub" | "Public") {
            assert_eq!(done["result"]["state"], "done", "{done}");
            assert_eq!(done["result"]["has_submodules"], true);
            assert_eq!(done["result"]["has_lfs"], true);
            assert_eq!(
                std::fs::read_to_string(f.root.join(name).join("hello.txt")).unwrap(),
                "hello from the local repository\n"
            );
            let config = std::fs::read_to_string(f.root.join(name).join(".git/config")).unwrap();
            let url = if name == "GitHub" {
                "https://github.com/Example/checkout"
            } else {
                "https://fixtures.invalid/public"
            };
            assert!(config.contains(url), "{config}");
            assert!(!config.contains("extraHeader"), "{config}");
        } else {
            assert_eq!(done["result"]["state"], "failed", "{done}");
            assert_eq!(
                done["result"]["reason"],
                match name {
                    "Private" => "url_not_public",
                    "Unbound" => "installation_not_bound",
                    _ => "clone_failed",
                },
                "{done}"
            );
            assert!(!f.root.join(name).exists());
            assert!(done["result"].get("retry_after_ms").is_none());
            if name == "Broken" {
                assert!(done["result"]["message"]
                    .as_str()
                    .is_some_and(|line| !line.is_empty()));
                // Git controls diagnostic wording, which varies by version.
                done["result"]["message"] = json!("<last line from Git>");
            }
        }
        let shown = f.confirm.0.lock().unwrap().last().unwrap().0.clone();
        assert!(
            shown.contains(source["url"].as_str().unwrap_or("Example/checkout")),
            "{shown}"
        );
        f.no_staging();
        let job = json!({"job_id":id});
        published_file(
            DIR,
            filename,
            vec![
                record(ADD, request, accepted, &f.root),
                record(JOB, job, done, &f.root),
            ],
        );
    }
    assert!(*f.git.secret_seen.lock().unwrap());
    assert_no_secret(&f.root.join("GitHub"));
    let sqlite = Connection::open(f.dir.join("store.db")).unwrap();
    let mut query = sqlite
        .prepare("SELECT request_key, request_digest, parent, status FROM project_folder_job")
        .unwrap();
    let mut rows = query.query([]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        for i in 0..4 {
            assert!(!row.get::<_, String>(i).unwrap().contains(TOKEN));
        }
    }
    drop(rows);
    drop(query);
    drop(sqlite);

    let request = add(
        "Stopped",
        json!({"kind":"url","url":"https://fixtures.invalid/hold"}),
    );
    let accepted = call(&f.handler, ADD, request.clone()).await;
    tokio::time::timeout(Duration::from_secs(10), f.git.started.notified())
        .await
        .unwrap();
    let job = json!({"job_id":accepted["result"]["job_id"]});
    let cloning = call(&f.handler, JOB, job.clone()).await;
    assert_eq!(cloning["result"]["state"], "cloning");
    let cancel = call(&f.handler, CANCEL, job.clone()).await;
    assert_eq!(cancel["result"]["state"], "cancelled", "{cancel}");
    f.no_staging();
    assert!(!f.root.join("Stopped").exists());
    published_file(
        DIR,
        "cancel.json",
        vec![
            record(ADD, request, accepted, &f.root),
            record(JOB, job.clone(), cloning, &f.root),
            record(CANCEL, job, cancel, &f.root),
        ],
    );
    f.handler.project_folders.stop().await;
}

#[tokio::test]
async fn project_folder_states_vectors() {
    let f = Fixture::new("folder-states", false).await;
    f.set_root().await;
    let mut records = Vec::new();

    let request = add(
        "Downloading",
        json!({"kind":"url","url":"https://fixtures.invalid/hold-with-progress"}),
    );
    let accepted = call(&f.handler, ADD, request.clone()).await;
    let id = accepted["result"]["job_id"].as_str().unwrap();
    let job = json!({"job_id":id});
    let cloning = f
        .wait_for_job(id, |result| result.get("received_bytes").is_some())
        .await;
    assert_eq!(cloning["result"]["state"], "cloning");
    assert_eq!(cloning["result"]["received_bytes"], 1_572_864);
    assert_eq!(cloning["result"]["objects"], 6);
    assert_eq!(cloning["result"]["total_objects"], 10);
    #[cfg(windows)]
    assert_eq!(
        std::fs::File::open(staging(&f.root, id).join(HELD_FILE))
            .unwrap_err()
            .raw_os_error(),
        Some(windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION as i32),
        "the helper must have the staging file open without delete sharing"
    );
    records.push(record(ADD, request, accepted, &f.root));
    records.push(record_with_progress(JOB, job.clone(), cloning, &f.root));
    let cancelled = call(&f.handler, CANCEL, job).await;
    assert_eq!(cancelled["result"]["state"], "cancelled");
    f.no_staging();

    let request = add("Finished", json!({"kind":"empty"}));
    let accepted = call(&f.handler, ADD, request.clone()).await;
    let id = accepted["result"]["job_id"].as_str().unwrap();
    let job = json!({"job_id":id});
    let done = f.settle(id).await;
    assert_eq!(done["result"]["state"], "done");
    let prompts = f.confirm.0.lock().unwrap().len();
    let cancel_done = call(&f.handler, CANCEL, job.clone()).await;
    assert_eq!(cancel_done, done);
    let mut different = request.clone();
    different["name"] = json!("Another name");
    let reused = call(&f.handler, ADD, different.clone()).await;
    assert_eq!(reused["code"], "request_key_reused");
    assert_eq!(f.confirm.0.lock().unwrap().len(), prompts);
    records.push(record(ADD, request, accepted, &f.root));
    records.push(record(CANCEL, job, cancel_done, &f.root));
    records.push(record(ADD, different, reused, &f.root));

    let folders = &f.handler.project_folders;
    folders
        .registration_gate
        .set(RegistrationGate::default())
        .unwrap();
    let gate = folders.registration_gate.get().unwrap();
    let request = add("Pending", json!({"kind":"empty"}));
    let accepted = call(&f.handler, ADD, request.clone()).await;
    let id = accepted["result"]["job_id"].as_str().unwrap();
    let job = json!({"job_id":id});
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("folder job did not enter registration");
    let prompts = f.confirm.0.lock().unwrap().len();
    let refused = call(&f.handler, CANCEL, job.clone()).await;
    persist_pending_registration(&f.handler, id);
    gate.release.notify_one();
    assert_eq!(refused["code"], "folder_job_not_cancellable");
    assert_eq!(refused["message"], "the checkout is being registered");
    assert_eq!(f.confirm.0.lock().unwrap().len(), prompts);
    let unsettled = f
        .wait_for_job(id, |result| result["reason"] == "hub_write_unsettled")
        .await;
    assert_eq!(unsettled["result"]["state"], "registering");
    assert_eq!(
        unsettled["result"]["message"],
        "the folder was created; its hub registration has not settled"
    );
    assert!(f.root.join("Pending/.git").is_dir());
    f.no_staging();
    records.push(record(ADD, request, accepted, &f.root));
    records.push(record(CANCEL, job.clone(), refused, &f.root));
    records.push(record(JOB, job, unsettled, &f.root));
    published_file(DIR, "states.json", records);
    folders.stop().await;
}

#[tokio::test]
async fn project_remove_leaves_the_checkout_when_a_folder_job_loses_its_workspace() {
    let f = Fixture::new("folder-target-removed", false).await;
    f.set_root().await;
    let folders = &f.handler.project_folders;
    folders
        .registration_gate
        .set(RegistrationGate {
            resume_registration: true,
            ..Default::default()
        })
        .unwrap();
    let gate = folders.registration_gate.get().unwrap();
    let accepted = call(
        &f.handler,
        ADD,
        add("keep-checkout", json!({"kind":"empty"})),
    )
    .await;
    let job = accepted["result"]["job_id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .unwrap();
    let checkout = f.root.join("keep-checkout");
    assert!(checkout.join(".git").exists());

    // Apply the removal directly to model a hub write from another computer,
    // which cannot see this computer's job checkpoint.
    f.handler
        .with_store(|store| {
            store.remove(entorhinal_core::RemoveRequest {
                workspace_id: Some("wk-folder".into()),
                ..Default::default()
            })
        })
        .unwrap();
    gate.release.notify_one();
    let failed = f.settle(job).await;
    assert_eq!(failed["result"]["state"], "failed");
    assert_eq!(failed["result"]["reason"], "not_found");
    assert!(failed["result"]["message"]
        .as_str()
        .unwrap()
        .contains("workspace"));
    assert_eq!(failed["result"]["path"], json!(checkout));
    assert!(checkout.join(".git").exists());
    let enumerated = call(&f.handler, "enumerate", json!({})).await;
    assert_eq!(enumerated["result"]["workspaces"], json!([]));
    assert!(enumerated["result"]["projects"]
        .as_array()
        .unwrap()
        .iter()
        .all(|project| project["name"] != "keep-checkout"));
    folders.stop().await;
}

#[tokio::test]
async fn project_folder_existing_project_vectors() {
    let f = Fixture::new("folder-existing-project", false).await;
    f.set_root().await;
    // The existing-project form matches the checkout's root key against the
    // project's recorded keys, which needs the identity log. Enable the log
    // without a hub base so the fixture keeps writing locally.
    f.handler
        .with_store(|store| {
            store.apply_entry("identity_log.enable", "{}", "fixture", None, |tx| {
                tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
                Ok(())
            })?;
            Ok(())
        })
        .unwrap();
    // Register the existing project through the real handler, then lift its
    // checkout away: the root key stays recorded, so the project can later
    // recreate the checkout on this computer. These setup rows are not part
    // of the published sample.
    let setup = add("Annex", json!({"kind":"empty"}));
    let accepted = call(&f.handler, ADD, setup).await;
    let setup_id = accepted["result"]["job_id"].as_str().unwrap();
    let done = f.settle(setup_id).await;
    assert_eq!(done["result"]["state"], "done", "{done}");
    let project = done["result"]["project_id"].as_str().unwrap().to_owned();
    let removed = call(
        &f.handler,
        "remove_root",
        json!({"projectId":project,"root":f.root.join("Annex")}),
    )
    .await;
    assert_eq!(
        removed["result"]["projectId"].as_str(),
        Some(project.as_str()),
        "{removed}"
    );
    std::fs::remove_dir_all(f.root.join("Annex")).unwrap();

    // An empty folder created as a root of the already-registered project.
    // The workspace comes from the project's placement, so the request
    // carries no workspace_id.
    let request = json!({"request_key":"Annex rejoin","name":"Annex","source":{"kind":"empty"},"project":{"project_id":project}});
    let accepted = call(&f.handler, ADD, request.clone()).await;
    let id = accepted["result"]["job_id"]
        .as_str()
        .unwrap_or_else(|| panic!("existing add refused: {accepted}"))
        .to_owned();
    let done = f.settle(&id).await;
    assert_eq!(done["result"]["state"], "done", "{done}");
    assert_eq!(
        done["result"]["project_id"].as_str(),
        Some(project.as_str())
    );
    assert!(f.root.join("Annex/.git").is_dir());
    f.no_staging();
    let mut resolved = call(
        &f.handler,
        "resolve",
        json!({"canonicalRoot":f.root.join("Annex")}),
    )
    .await;
    assert_eq!(
        resolved["result"]["projectId"].as_str(),
        Some(project.as_str()),
        "{resolved}"
    );
    let record = &mut resolved["result"]["rootRecords"][0];
    assert_eq!(record["identity"], "bound");
    assert_eq!(record["approval"]["state"], "approved");
    assert!(record["incarnation"]["value"].is_string());
    assert!(record["registrationEpoch"].is_string());
    record["incarnation"]["value"] = json!("<root incarnation>");
    record["registrationEpoch"] = json!("<registration epoch>");

    let different = json!({"request_key":"Annex other","name":"Other","source":{"kind":"empty"},"project":{"project_id":project}});
    let refused = call(&f.handler, ADD, different.clone()).await;
    assert_eq!(refused["code"], "root_key_conflict", "{refused}");
    assert!(!f.root.join("Other").exists());
    let unknown = json!({"request_key":"Ghost annex","name":"Ghost","source":{"kind":"empty"},"project":{"project_id":"pj-unknown-project"}});
    let unknown_refused = call(&f.handler, ADD, unknown.clone()).await;
    assert_eq!(
        unknown_refused["code"], "project_not_found",
        "{unknown_refused}"
    );
    assert!(!f.root.join("Ghost").exists());

    // The minted project id contains a hash of the scratch workspace path,
    // so it and the scratch paths are replaced with placeholders. Paths are
    // rewritten as values, not in the JSON text, so Windows separators and
    // their JSON escapes record the same bytes as on other systems.
    let owned = |op: &str, mut request: Value, mut reply: Value| {
        placeholders(&mut request, &f.root, &project);
        placeholders(&mut reply, &f.root, &project);
        format!(
            "  {}",
            json!({"op":op,"principal":{"kind":"direct"},"request":request,"reply":reply})
        )
    };
    published_file(
        DIR,
        "existing-project.json",
        vec![
            owned(ADD, request, accepted),
            owned(JOB, json!({"job_id":id.as_str()}), done),
            owned(
                "resolve",
                json!({"canonicalRoot":"<workspace folder>/Annex"}),
                resolved,
            ),
            owned(ADD, different, refused),
            owned(ADD, unknown, unknown_refused),
        ],
    );
    f.handler.project_folders.stop().await;
}

/// Replaces the scratch project id and every path under `root` in `value`
/// with placeholders, joining the remaining components with `/`.
fn placeholders(value: &mut Value, root: &Path, project: &str) {
    match value {
        Value::String(text) => {
            if let Ok(rest) = Path::new(text.as_str()).strip_prefix(root) {
                let parts: Vec<_> = rest
                    .components()
                    .map(|part| part.as_os_str().to_string_lossy().into_owned())
                    .collect();
                *text = if parts.is_empty() {
                    "<workspace folder>".into()
                } else {
                    format!("<workspace folder>/{}", parts.join("/"))
                };
            } else if text.contains(project) {
                *text = text.replace(project, "<registered project id>");
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| placeholders(item, root, project)),
        Value::Object(members) => members
            .values_mut()
            .for_each(|member| placeholders(member, root, project)),
        _ => {}
    }
}

#[derive(Clone, Default)]
struct LogCapture(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogCapture {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn project_folder_never_reports_credential_bearing_git_output() {
    let f = Fixture::new("folder-secrets", false).await;
    f.set_root().await;
    let logs = LogCapture::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .finish();
    let _capture = crate::test_logs::set_default(subscriber);
    tracing::info!("capturing project folder logs");
    let request = add(
        "Secret failure",
        json!({"kind":"github","installation_id":3,"repository":"Example/checkout"}),
    );
    let accepted = call(&f.handler, ADD, request).await;
    let id = accepted["result"]["job_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{accepted}"));
    let done = f.settle(id).await;
    assert_eq!(done["result"]["reason"], "clone_failed", "{done}");
    assert!(!done.to_string().contains(TOKEN));
    let db = Connection::open(f.dir.join("store.db")).unwrap();
    let saved: String = db
        .query_row(
            "SELECT status FROM project_folder_job WHERE job_id=?1",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!saved.contains(TOKEN));
    let logs = logs.0.lock().unwrap();
    let lines = String::from_utf8_lossy(&logs);
    assert!(lines.contains("capturing project folder logs"));
    assert!(lines.lines().all(|line| !line.contains(TOKEN)));
    f.no_staging();
}

use rusqlite::Connection;

fn assert_no_secret(path: &Path) {
    use base64::Engine as _;
    let auth = base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{TOKEN}"));
    for entry in path.read_dir().unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            assert_no_secret(&entry.path());
        } else {
            let bytes = std::fs::read(entry.path()).unwrap();
            let text = String::from_utf8_lossy(&bytes);
            assert!(
                !text.contains(TOKEN) && !text.contains(&auth),
                "{} contained a credential",
                entry.path().display()
            );
        }
    }
}

#[tokio::test]
async fn project_folder_restart_and_watch_vectors() {
    let f = Fixture::new("folder-restart", false).await;
    f.set_root().await;
    let job_id = "interrupted-fixture-job";
    let stage = staging(&f.root, job_id);
    std::fs::create_dir(&stage).unwrap();
    std::fs::write(stage.join("incomplete"), "partial checkout").unwrap();
    f.handler
        .with_store(|store| {
            let key = entorhinal_core::project_folder::source_key(None, "Incomplete");
            let destination = store.project_folder_destination(Some("wk-folder"), None, &key)?;
            store.insert_project_folder_job(NewJob {
                id: job_id,
                request_key: "restart",
                digest: "fixture",
                destination: &destination,
                name: "Incomplete",
                project: None,
                source_key: &key,
                deadline: (Instant::now() + SQL_BUDGET).into_std(),
            })?;
            let mut status = Status::preparing(job_id.into());
            status.state = State::Cloning;
            store.update_project_folder_job(&status, file_id(&stage).as_deref())?;
            Ok(())
        })
        .unwrap();
    *f.handler.store.lock().unwrap() = None;
    let restarted = handler(f.git.clone(), f.confirm.clone());
    restarted.on_hello_ack(&hello_ack(&f.descriptor)).await;
    restarted.catalog_sql.wait().await;
    let request = json!({"job_id":job_id});
    let reply = call(&restarted, JOB, request.clone()).await;
    assert_eq!(reply["result"]["reason"], "interrupted", "{reply}");
    assert!(!stage.exists());
    assert!(!f.root.join("Incomplete").exists());
    published_file(
        DIR,
        "interrupted.json",
        vec![record(JOB, request, reply, &f.root)],
    );
    let (sender, mut stream) = mpsc::unbounded_channel();
    let sink = Watch {
        sender,
        close: CancellationToken::new(),
    };
    let body = json!({"method":WATCH,"params":{}}).to_string();
    let serve = restarted.serve_watch(&sink, body.as_bytes(), ROUTE);
    let client = async {
        let first: Value = serde_json::from_slice(&stream.recv().await.unwrap()).unwrap();
        let accepted = call(
            &restarted,
            ADD,
            add("After restart", json!({"kind":"empty"})),
        )
        .await;
        assert!(accepted["result"]["job_id"].is_string(), "{accepted}");
        let second: Value = serde_json::from_slice(&stream.recv().await.unwrap()).unwrap();
        sink.close.cancel();
        [first, second]
    };
    let (outcome, frames) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(serve, client)
    })
    .await
    .expect("folder job did not wake the watch");
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    let frames = frames
        .into_iter()
        .enumerate()
        .map(|(seq, frame)| {
            assert_eq!(
                frame,
                json!({"kind":"resync","cursor":{"incarnation":INCARNATION,"seq":seq}})
            );
            json!({"type":"StreamData","body":frame})
        })
        .collect::<Vec<_>>();
    published_file(
        DIR,
        "watch.json",
        vec![format!(
            "  {}",
            json!({"op":WATCH,"request":{},"principal":{"kind":"direct"},"frames":frames})
        )],
    );
    crate::tests::stop_store_tasks(&restarted).await;
}

struct Watch {
    sender: mpsc::UnboundedSender<Vec<u8>>,
    close: CancellationToken,
}

#[async_trait::async_trait]
impl crate::watches::WatchTransport for Watch {
    async fn emit(&self, body: Vec<u8>) -> Result<(), HandlerError> {
        self.sender.send(body).unwrap();
        Ok(())
    }
    async fn ended(&self) {
        self.close.cancelled().await;
    }
}

#[test]
fn project_folder_validates_portable_names_and_public_https() {
    for name in [
        "",
        ".",
        "..",
        "a/b",
        "a\\b",
        "B:",
        "a<",
        "a>",
        "a\"",
        "a|",
        "a*",
        "a?",
        "a.",
        "a ",
        "CON",
        "con.txt",
        "NUL",
        "com1.doc",
        "LPT².log",
        "CONIN$",
        "bad\0name",
    ] {
        assert!(!valid_name(name), "admitted {name:?}");
    }
    for name in ["docs", "Some Notes", "très bien", "chapter.2", "com10"] {
        assert!(valid_name(name), "rejected {name:?}");
    }
    for url in [
        "file:///etc",
        "https://user:pass@example.com/one",
        "https://@example.com/one",
        "http://example.com/one",
        "ssh://example.com/x",
        "https://example.com\\x",
    ] {
        assert!(public_url(url).is_none(), "{url}");
    }
    assert!(public_url("https://example.com/one.git").is_some());
}

#[test]
fn project_folder_rename_does_not_replace_an_empty_target() {
    let (dir, _descriptor) = scratch_descriptor("folder-rename");
    let stage = dir.join("stage");
    let target = dir.join("target");
    std::fs::create_dir(&stage).unwrap();
    std::fs::write(stage.join("marker"), "checkout").unwrap();
    std::fs::create_dir(&target).unwrap();
    assert!(rename_exclusive(&stage, &target).is_err());
    assert!(stage.join("marker").is_file());
    assert_eq!(target.read_dir().unwrap().count(), 0);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn project_folder_preserves_an_unsettled_checkout_until_hub_refusal() {
    use entorhinal_core::hub_store::{HubAttemptOutcome, HubAttemptSend, HubAttemptWrite};
    let f = Fixture::new("folder-unsettled", true).await;
    f.set_root().await;
    let job_id = "fixture-unsettled";
    let final_path = f.root.join("Unsettled");
    std::fs::create_dir(&final_path).unwrap();
    std::fs::write(final_path.join("payload"), "an already published checkout").unwrap();
    let attempt = HubAttemptWrite {
        request_key: registration_key(job_id),
        params_digest: "fixture".into(),
        key: "fixture-hub-key".into(),
        expected: 0,
        value: vec![],
        step: "entry".into(),
    };
    f.handler
        .with_store(|store| {
            let key = entorhinal_core::project_folder::source_key(None, "Unsettled");
            let destination = store.project_folder_destination(Some("wk-folder"), None, &key)?;
            store.insert_project_folder_job(NewJob {
                id: job_id,
                request_key: job_id,
                digest: "fixture",
                destination: &destination,
                name: "Unsettled",
                project: None,
                source_key: &key,
                deadline: (Instant::now() + SQL_BUDGET).into_std(),
            })?;
            let mut status = Status::preparing(job_id.into());
            status.state = State::Registering;
            store.update_project_folder_job(&status, file_id(&final_path).as_deref())?;
            assert!(store.persist_hub_attempt(
                &attempt,
                &HubAttemptSend {
                    op_id: "fixture-hub-op".into(),
                    sent_at_ms: 0,
                    process: "prior-process".into(),
                },
                None
            )?);
            Ok(())
        })
        .unwrap();
    *f.handler.store.lock().unwrap() = None;
    let restarted = handler(f.git.clone(), f.confirm.clone());
    restarted.on_hello_ack(&hello_ack(&f.descriptor)).await;
    let interruption = call(&restarted, JOB, json!({"job_id":job_id})).await;
    assert_eq!(interruption["result"]["state"], "registering");
    assert_eq!(interruption["result"]["reason"], "hub_write_unsettled");
    let cancel = call(&restarted, CANCEL, json!({"job_id":job_id})).await;
    assert_eq!(cancel["code"], "folder_job_not_cancellable");
    assert!(final_path.join("payload").is_file());
    std::fs::write(final_path.join("user-notes.txt"), "written by the user").unwrap();
    restarted.with_store(|store| {
        assert!(store.record_hub_attempt_outcome(&attempt, &HubAttemptOutcome {
            op_id: "fixture-hub-op".into(),
            value: json!({"status":"refused","code":"root_key_conflict","message":"repository key changed","detail":null}),
            recorded_at_ms: crate::unix_millis(),
        })?);
        Ok(())
    }).unwrap();
    let mut changes = restarted.project_folders.subscribe();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = call(&restarted, JOB, json!({"job_id":job_id})).await;
            if reply["result"]["reason"] == "root_key_conflict" {
                let location = final_path.to_string_lossy();
                assert_eq!(reply["result"]["state"], "failed");
                assert_eq!(reply["result"]["path"], *location);
                assert_eq!(
                    reply["result"]["message"],
                    format!("repository key changed. The folder was left at {location}.")
                );
                break;
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("hub refusal did not settle the folder job");
    assert_published_files(&final_path);
    crate::tests::stop_store_tasks(&restarted).await;
}

fn assert_published_files(folder: &Path) {
    assert_eq!(
        std::fs::read_to_string(folder.join("payload")).unwrap(),
        "an already published checkout"
    );
    assert_eq!(
        std::fs::read_to_string(folder.join("user-notes.txt")).unwrap(),
        "written by the user"
    );
}

#[tokio::test]
async fn project_folder_restart_keeps_a_published_checkout_without_a_hub_attempt() {
    let f = Fixture::new("folder-published", false).await;
    f.set_root().await;
    let job_id = "fixture-published";
    let final_path = f.root.join("Published");
    std::fs::create_dir(&final_path).unwrap();
    std::fs::write(final_path.join("payload"), "an already published checkout").unwrap();
    std::fs::write(final_path.join("user-notes.txt"), "written by the user").unwrap();
    f.handler
        .with_store(|store| {
            let key = entorhinal_core::project_folder::source_key(None, "Published");
            let destination = store.project_folder_destination(Some("wk-folder"), None, &key)?;
            store.insert_project_folder_job(NewJob {
                id: job_id,
                request_key: job_id,
                digest: "fixture",
                destination: &destination,
                name: "Published",
                project: None,
                source_key: &key,
                deadline: (Instant::now() + SQL_BUDGET).into_std(),
            })?;
            let mut status = Status::preparing(job_id.into());
            status.state = State::Registering;
            store.update_project_folder_job(&status, file_id(&final_path).as_deref())?;
            Ok(())
        })
        .unwrap();
    *f.handler.store.lock().unwrap() = None;
    let restarted = handler(f.git.clone(), f.confirm.clone());
    restarted.on_hello_ack(&hello_ack(&f.descriptor)).await;
    let reply = call(&restarted, JOB, json!({"job_id":job_id})).await;
    assert_published_files(&final_path);
    let location = final_path.to_string_lossy();
    assert_eq!(reply["result"]["state"], "failed", "{reply}");
    assert_eq!(reply["result"]["reason"], "interrupted");
    assert_eq!(reply["result"]["path"], *location);
    assert_eq!(
        reply["result"]["message"],
        format!("folder creation was interrupted; the folder was left at {location}")
    );
    crate::tests::stop_store_tasks(&restarted).await;
}

#[tokio::test]
async fn project_folder_refuses_claims_flows_and_phones_and_confirms_paired_desktop() {
    use subc_protocol::scope::{
        FederatedAttributes, FederatedPeerClass, ScopeAttributes, ScopeKind, ScopeStamp,
    };
    let f = Fixture::new("folder-admission", false).await;
    f.set_root().await;
    let request = add("Paired", json!({"kind":"empty"}));
    let reserved = crate::tests::reserved;
    let scope = |class| {
        ScopeStamp::new(reserved("callosum"), "device", 1, ScopeKind::Federated).with_attributes(
            ScopeAttributes::default().with_federated(Some(FederatedAttributes::new(
                class,
                "012345".into(),
                "fixture-pairing".into(),
                "Asking computer".into(),
            ))),
        )
    };
    for (principal, stamp, code) in [
        (
            Principal::Direct,
            Some(crate::tests::flow_stamp(Some("flow-folder"))),
            "flow_scope_not_admitted",
        ),
        (
            Principal::Direct,
            Some(crate::tests::flow_stamp(None)),
            "caller_forbidden",
        ),
        (reserved("prefrontal"), None, "caller_forbidden"),
        (
            reserved("callosum"),
            Some(scope(FederatedPeerClass::Phone)),
            "caller_forbidden",
        ),
    ] {
        f.handler.route_admissions().insert(
            ROUTE,
            RouteAdmission::from_bind(Some(principal), stamp.as_ref()),
        );
        assert_eq!(call(&f.handler, ADD, request.clone()).await["code"], code);
        assert_eq!(
            call(&f.handler, JOB, json!({"job_id":"none"})).await["code"],
            code
        );
    }
    assert!(f.confirm.0.lock().unwrap().is_empty());
    assert!(!f.root.join("Paired").exists());
    f.handler.route_admissions().insert(
        ROUTE,
        RouteAdmission::from_bind(
            Some(reserved("callosum")),
            Some(&scope(FederatedPeerClass::App)),
        ),
    );
    let reply = call(&f.handler, ADD, request).await;
    let id = reply["result"]["job_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{reply}"));
    let done = f.settle(id).await;
    assert_eq!(done["result"]["state"], "done", "{done}");
    let prompts = f.confirm.0.lock().unwrap().clone();
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].0.contains("asked from ‹Asking computer›"));
    assert_eq!(
        prompts[0].1, None,
        "paired desktop cannot use the trusted-local shortcut"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn project_folder_cancel_ends_git_helpers_before_deleting_the_staging_folder() {
    let running = |pid: u32| {
        subc_os::process_group::inspect(pid)
            .unwrap()
            .is_some_and(|process| !process.exited)
    };
    let f = Fixture::new("folder-helpers", false).await;
    f.set_root().await;
    let request = add(
        "Helpers",
        json!({"kind":"url","url":"https://fixtures.invalid/hold-with-helpers"}),
    );
    let accepted = call(&f.handler, ADD, request).await;
    let id = accepted["result"]["job_id"].as_str().unwrap();
    f.wait_for_job(id, |result| result.get("received_bytes").is_some())
        .await;
    let helper = std::fs::read_to_string(f.root.join("helper.pid")).unwrap();
    let helper: u32 = helper.trim().parse().unwrap();
    assert!(running(helper));
    let cancelled = call(&f.handler, CANCEL, json!({"job_id":id})).await;
    assert_eq!(cancelled["result"]["state"], "cancelled", "{cancelled}");
    assert!(!running(helper), "a Git helper outlived the cancelled job");
    f.no_staging();
}

#[tokio::test]
async fn project_folder_job_settles_when_its_unfinished_folder_cannot_be_deleted() {
    let f = Fixture::new("folder-undeletable", false).await;
    f.set_root().await;
    let folders = f.handler.project_folders.clone();
    // Every attempt fails: the first one and one after each wait.
    let every = CLEANUP_RETRIES.len() + 1;
    for (name, failures) in [("Once", 1), ("Always", every)] {
        let request = add(
            name,
            json!({"kind":"url","url":"https://fixtures.invalid/hold"}),
        );
        let accepted = call(&f.handler, ADD, request).await;
        let id = accepted["result"]["job_id"].as_str().unwrap();
        tokio::time::timeout(Duration::from_secs(10), f.git.started.notified())
            .await
            .unwrap();
        folders.cleanup_failures.store(failures, Ordering::Release);
        let cancelled = call(&f.handler, CANCEL, json!({"job_id":id})).await;
        assert_eq!(cancelled["result"]["state"], "cancelled", "{cancelled}");
        assert_eq!(folders.cleanup_failures.load(Ordering::Acquire), 0);
        let stage = staging(&f.root, id);
        if failures == 1 {
            f.no_staging();
            assert!(cancelled["result"].get("message").is_none());
        } else {
            assert!(stage.is_dir());
            assert_eq!(cancelled["result"]["path"], json!(stage));
            assert_eq!(
                cancelled["result"]["message"],
                format!(
                    "The folder could not be deleted and was left at {}.",
                    stage.display()
                )
            );
        }
    }
    folders.stop().await;
}

const FIXTURE_REPOSITORY: &str = "https://github.com/folder-fixture-owner/folder-fixture-repo";

fn clone_request(name: &str, url: &str) -> Value {
    add(name, json!({"kind":"url","url":url}))
}

async fn start_clone(f: &Fixture, request: Value) -> (String, &RegistrationGate) {
    let gate = f
        .handler
        .project_folders
        .registration_gate
        .get_or_init(|| async {
            RegistrationGate {
                resume_registration: true,
                ..Default::default()
            }
        })
        .await;
    let reply = call(&f.handler, ADD, request).await;
    let id = reply["result"]["job_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{reply}"));
    gate.entered().await;
    (id.into(), gate)
}

async fn wait_for_main_computer(f: &Fixture, id: &str) -> Value {
    let reply = f
        .wait_for_job(id, |status| {
            status["waiting_for"] == "main_computer" || status["state"] == "failed"
        })
        .await;
    assert_eq!(reply["result"]["state"], "registering", "{reply}");
    assert!(reply["result"].get("reason").is_none());
    reply
}

fn assert_registered_once(f: &Fixture, id: &str, reply: &Value) {
    assert_eq!(reply["result"]["state"], "done", "{reply}");
    assert!(reply["result"].get("waiting_for").is_none());
    assert_eq!(f.git.clone_calls.load(Ordering::Relaxed), 1);
    let cached = f
        .handler
        .with_store(|store| {
            assert_eq!(store.enumerate(Some("wk-folder"))?.projects.len(), 1);
            Ok(store
                .shared_request_cache("register", Some(&registration_key(id)))?
                .unwrap())
        })
        .unwrap();
    let cached: Value = serde_json::from_slice(&cached).unwrap();
    assert_eq!(cached["result"]["projectId"], reply["result"]["project_id"]);
    f.no_staging();
}

#[tokio::test]
async fn project_folder_retries_registration_without_recloning() {
    let f = Fixture::new("folder-retry", false).await;
    f.set_root().await;
    let (id, gate) = start_clone(&f, clone_request("Retry", FIXTURE_REPOSITORY)).await;
    tokio::time::pause();
    gate.refuse("hub_unavailable", "The main computer is unavailable");
    wait_for_main_computer(&f, &id).await;
    assert!(f.root.join("Retry/hello.txt").is_file());
    assert_eq!(gate.attempts.load(Ordering::Relaxed), 1);
    assert!(f
        .handler
        .with_store(|store| Ok(store.enumerate(Some("wk-folder"))?.projects.is_empty()))
        .unwrap());
    tokio::time::advance(Duration::from_secs(2)).await;
    gate.entered().await;
    gate.release.notify_one();
    assert_registered_once(&f, &id, &f.settle(&id).await);
    assert_eq!(gate.attempts.load(Ordering::Relaxed), 2);
    f.handler.project_folders.stop().await;
}

#[tokio::test]
async fn project_folder_uses_the_saved_reply_when_registration_succeeds_but_the_reply_is_lost() {
    let f = Fixture::new("folder-lost-reply", false).await;
    f.set_root().await;
    let (id, gate) = start_clone(&f, clone_request("Saved reply", FIXTURE_REPOSITORY)).await;
    gate.lose_reply.store(true, Ordering::Relaxed);
    gate.release.notify_one();
    assert_registered_once(&f, &id, &f.settle(&id).await);
    assert_eq!(gate.attempts.load(Ordering::Relaxed), 1);
    f.handler.project_folders.stop().await;
}

#[tokio::test]
async fn project_folder_retries_an_open_registration_under_the_same_request_key() {
    let f = Fixture::new("folder-open-retry", false).await;
    f.set_root().await;
    let (id, gate) = start_clone(&f, clone_request("Open request", FIXTURE_REPOSITORY)).await;
    let pending = persist_pending_registration(&f.handler, &id);
    tokio::time::pause();
    gate.refuse(
        "hub_write_unsettled",
        "The main computer has not confirmed the registration",
    );
    wait_for_main_computer(&f, &id).await;
    let refused = call(&f.handler, CANCEL, json!({"job_id":id})).await;
    assert_eq!(refused["code"], "folder_job_not_cancellable");
    tokio::time::advance(Duration::from_secs(2)).await;
    gate.entered().await;
    gate.release.notify_one();
    assert_registered_once(&f, &id, &f.settle(&id).await);
    let reply = f
        .handler
        .with_store(|store| store.shared_request_cache("register", Some(&pending.request_key)))
        .unwrap();
    assert!(reply.is_some());
    f.handler.project_folders.stop().await;
}

#[tokio::test]
async fn project_folder_cancel_while_waiting_keeps_the_checkout() {
    let f = Fixture::new("folder-cancel-waiting", false).await;
    f.set_root().await;
    let (id, gate) = start_clone(&f, clone_request("Keep on cancel", FIXTURE_REPOSITORY)).await;
    tokio::time::pause();
    gate.refuse("identity_log_contended", "The main computer is busy");
    wait_for_main_computer(&f, &id).await;
    let reply = call(&f.handler, CANCEL, json!({"job_id":id})).await;
    assert_eq!(reply["result"]["state"], "cancelled", "{reply}");
    assert_eq!(
        reply["result"]["path"],
        json!(f.root.join("Keep on cancel"))
    );
    assert!(reply["result"].get("project_id").is_none());
    assert!(reply["result"].get("waiting_for").is_none());
    assert!(f.root.join("Keep on cancel/hello.txt").is_file());
    assert_eq!(gate.attempts.load(Ordering::Relaxed), 1);
    f.no_staging();
    f.handler.project_folders.stop().await;
}

#[tokio::test]
async fn project_folder_nontransient_registration_refusal_ends_the_job() {
    let f = Fixture::new("folder-fatal", false).await;
    f.set_root().await;
    let (id, gate) = start_clone(&f, clone_request("Refused", FIXTURE_REPOSITORY)).await;
    tokio::time::pause();
    gate.refuse("root_key_conflict", "The repository no longer matches");
    let failed = f.settle(&id).await;
    assert_eq!(failed["result"]["state"], "failed", "{failed}");
    assert_eq!(failed["result"]["reason"], "root_key_conflict");
    assert!(failed["result"].get("waiting_for").is_none());
    assert!(!f.root.join("Refused").exists());
    assert_eq!(gate.attempts.load(Ordering::Relaxed), 1);
    f.handler.project_folders.stop().await;
}

#[tokio::test]
async fn project_folder_wait_expires_but_keeps_checkout_vectors() {
    let f = Fixture::new("folder-wait-limit", false).await;
    f.set_root().await;
    let (id, gate) = start_clone(&f, clone_request("Wait limit", FIXTURE_REPOSITORY)).await;
    tokio::time::pause();
    gate.refuse("hub_not_ready", "The main computer is not ready");
    let waiting = wait_for_main_computer(&f, &id).await;
    tokio::time::advance(Duration::from_secs(30 * 60)).await;
    let failed = f.settle(&id).await;
    assert_eq!(failed["result"]["state"], "failed", "{failed}");
    assert_eq!(failed["result"]["reason"], "hub_not_ready");
    assert_eq!(failed["result"]["path"], json!(f.root.join("Wait limit")));
    assert!(failed["result"].get("project_id").is_none());
    assert!(failed["result"].get("waiting_for").is_none());
    assert!(f.root.join("Wait limit/hello.txt").is_file());
    assert_eq!(gate.attempts.load(Ordering::Relaxed), 1);
    f.no_staging();
    let job = json!({"job_id":id});
    published_file(
        DIR,
        "registration-wait.json",
        vec![
            record(JOB, job.clone(), waiting, &f.root),
            record(JOB, job, failed, &f.root),
        ],
    );
    f.handler.project_folders.stop().await;
}

#[tokio::test]
async fn project_folder_checks_repository_ownership_again_after_waiting_vectors() {
    let f = Fixture::new("folder-taken", false).await;
    f.set_root().await;
    run_sql(&f.handler, "UPDATE identity_log_state SET state='enabled'");
    let request = clone_request("Contended", FIXTURE_REPOSITORY);
    let (id, gate) = start_clone(&f, request.clone()).await;
    tokio::time::pause();
    gate.refuse("hub_not_ready", "The main computer is not ready");
    wait_for_main_computer(&f, &id).await;

    // Model another computer registering the repository without using this
    // job's copy or its request key.
    let registered = call(
        &f.handler,
        "register",
        json!({
            "workspaceId":"wk-folder", "name":"Other project", "roots":[f.git.fixture]
        }),
    )
    .await;
    let other = registered["result"]["projectId"]
        .as_str()
        .unwrap_or_else(|| panic!("{registered}"));
    run_sql(
        &f.handler,
        &format!(
            "INSERT INTO project_root_key (project_id,kind,root_key,created_at)
         VALUES ('{other}','remote','folder-fixture-owner/folder-fixture-repo',700);"
        ),
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    gate.entered().await;
    gate.release.notify_one();
    let failed = f.settle(&id).await;
    assert_eq!(failed["result"]["state"], "failed", "{failed}");
    assert_eq!(failed["result"]["reason"], "root_key_exists");
    assert!(failed["result"].get("project_id").is_none());
    // The folder was visible while the job waited, so it isn't deleted.
    assert_eq!(failed["result"]["path"], json!(f.root.join("Contended")));
    assert!(f.root.join("Contended/hello.txt").is_file());
    let mut again = request;
    again["request_key"] = json!("another-request");
    let refused = call(&f.handler, ADD, again.clone()).await;
    assert_eq!(refused["code"], "root_key_exists");
    assert_eq!(f.git.clone_calls.load(Ordering::Relaxed), 1);
    published_file(
        DIR,
        "registration-refusals.json",
        vec![
            record(ADD, again, refused, &f.root),
            record(JOB, json!({"job_id":id}), failed, &f.root),
        ],
    );
    f.handler.project_folders.stop().await;
}

#[tokio::test]
async fn project_folder_disk_full_vectors() {
    let f = Fixture::new("folder-full", false).await;
    f.set_root().await;
    let request = clone_request("Full", "https://fixtures.invalid/full");
    let accepted = call(&f.handler, ADD, request.clone()).await;
    let id = accepted["result"]["job_id"].as_str().unwrap();
    let job = json!({"job_id":id});
    let failed = f.settle(id).await;
    assert_eq!(failed["result"]["state"], "failed");
    assert_eq!(failed["result"]["reason"], "disk_full", "{failed}");
    f.no_staging();
    published_file(
        DIR,
        "disk-full.json",
        vec![
            record(ADD, request, accepted, &f.root),
            record(JOB, job, failed, &f.root),
        ],
    );
    f.handler.project_folders.stop().await;
}

#[tokio::test]
async fn project_folder_restart_publishes_only_the_finished_staged_checkout() {
    let f = Fixture::new("folder-finished-staging", true).await;
    f.set_root().await;
    for (id, name, state, occupied) in [
        ("fixture-complete", "Complete", State::Registering, false),
        ("fixture-occupied", "Occupied", State::Registering, true),
        ("fixture-partial", "Partial", State::CheckingOut, false),
    ] {
        let stage = staging(&f.root, id);
        std::fs::create_dir(&stage).unwrap();
        std::fs::write(stage.join("payload"), "fixture checkout").unwrap();
        if occupied {
            let target = f.root.join(name);
            std::fs::create_dir(&target).unwrap();
            std::fs::write(target.join("keep"), "another folder").unwrap();
        }
        f.handler
            .with_store(|store| {
                let key = entorhinal_core::project_folder::source_key(None, name);
                let destination =
                    store.project_folder_destination(Some("wk-folder"), None, &key)?;
                store.insert_project_folder_job(NewJob {
                    id,
                    request_key: id,
                    digest: "fixture",
                    destination: &destination,
                    name,
                    project: None,
                    source_key: &key,
                    deadline: (Instant::now() + SQL_BUDGET).into_std(),
                })?;
                let mut status = Status::preparing(id.into());
                status.state = state;
                store.update_project_folder_job(&status, file_id(&stage).as_deref())?;
                Ok(())
            })
            .unwrap();
    }

    let restarted = restart(&f).await;
    let complete = reaches(&restarted, "fixture-complete", "reason", "interrupted").await;
    assert_eq!(complete["state"], "failed");
    assert_eq!(complete["path"], json!(f.root.join("Complete")));
    assert!(f.root.join("Complete/payload").is_file());
    assert!(!staging(&f.root, "fixture-complete").exists());
    let occupied = reaches(&restarted, "fixture-occupied", "reason", "interrupted").await;
    let occupied_stage = staging(&f.root, "fixture-occupied");
    assert_eq!(occupied["path"], json!(occupied_stage));
    assert!(occupied_stage.join("payload").is_file());
    assert_eq!(
        std::fs::read_to_string(f.root.join("Occupied/keep")).unwrap(),
        "another folder"
    );
    let partial = reaches(&restarted, "fixture-partial", "reason", "interrupted").await;
    assert!(partial.get("path").is_none());
    assert!(!staging(&f.root, "fixture-partial").exists());
    assert!(!f.root.join("Partial").exists());
    assert!(restarted
        .with_store(|store| Ok(store.enumerate(Some("wk-folder"))?.projects.is_empty()))
        .unwrap());
    crate::tests::stop_store_tasks(&restarted).await;
}

/// Record a job whose published checkout waits for the hub to register it,
/// with its request sent and not yet answered.
fn seed_registering(
    f: &Fixture,
    job_id: &str,
    name: &str,
) -> entorhinal_core::hub_store::HubAttemptWrite {
    let final_path = f.root.join(name);
    std::fs::create_dir(&final_path).unwrap();
    f.handler
        .with_store(|store| {
            let key = entorhinal_core::project_folder::source_key(None, name);
            let destination = store.project_folder_destination(Some("wk-folder"), None, &key)?;
            store.insert_project_folder_job(NewJob {
                id: job_id,
                request_key: job_id,
                digest: "fixture",
                destination: &destination,
                name,
                project: None,
                source_key: &key,
                deadline: (Instant::now() + SQL_BUDGET).into_std(),
            })?;
            let mut status = Status::preparing(job_id.into());
            status.state = State::Registering;
            store.update_project_folder_job(&status, file_id(&final_path).as_deref())?;
            Ok(())
        })
        .unwrap();
    persist_pending_registration(&f.handler, job_id)
}

fn persist_pending_registration(
    handler: &ProjectsHandler,
    job_id: &str,
) -> entorhinal_core::hub_store::HubAttemptWrite {
    use entorhinal_core::hub_store::{HubAttemptSend, HubAttemptWrite};
    let attempt = HubAttemptWrite {
        request_key: registration_key(job_id),
        params_digest: "fixture".into(),
        key: format!("hub-key-{job_id}"),
        expected: 0,
        value: vec![],
        step: "entry".into(),
    };
    handler
        .with_store(|store| {
            assert!(store.persist_hub_attempt(
                &attempt,
                &HubAttemptSend {
                    op_id: format!("op-{job_id}"),
                    sent_at_ms: 0,
                    process: "prior-process".into(),
                },
                None
            )?);
            Ok(())
        })
        .unwrap();
    attempt
}

/// Save what the hub answered to a seeded job's request.
fn answer(
    handler: &ProjectsHandler,
    job_id: &str,
    attempt: &entorhinal_core::hub_store::HubAttemptWrite,
    value: Value,
) {
    handler
        .with_store(|store| {
            assert!(store.record_hub_attempt_outcome(
                attempt,
                &entorhinal_core::hub_store::HubAttemptOutcome {
                    op_id: format!("op-{job_id}"),
                    value,
                    recorded_at_ms: crate::unix_millis(),
                },
            )?);
            Ok(())
        })
        .unwrap();
}

fn refused() -> Value {
    json!({"status":"refused","code":"root_key_conflict","message":"repository key changed","detail":null})
}

fn run_sql(handler: &ProjectsHandler, sql: &str) {
    handler
        .with_store(|store| {
            store.apply_entry("fixture.folder", "{}", "fixture", None, |tx| {
                tx.execute_batch(sql)
            })
        })
        .unwrap();
}

/// Make every later write of this job's checkpoint fail.
fn refuse_checkpoints(handler: &ProjectsHandler, job_id: &str) {
    run_sql(
        handler,
        &format!(
            "CREATE TRIGGER refuse_checkpoint BEFORE UPDATE ON project_folder_job
             WHEN NEW.job_id='{job_id}' BEGIN SELECT RAISE(ABORT, 'injected failure'); END;"
        ),
    );
}

async fn restart(f: &Fixture) -> Arc<ProjectsHandler> {
    *f.handler.store.lock().unwrap() = None;
    let restarted = handler(f.git.clone(), f.confirm.clone());
    restarted.on_hello_ack(&hello_ack(&f.descriptor)).await;
    restarted
}

async fn reaches(handler: &ProjectsHandler, job_id: &str, field: &str, value: &str) -> Value {
    let mut changes = handler.project_folders.subscribe();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let reply = call(handler, JOB, json!({"job_id":job_id})).await;
            assert!(reply.get("result").is_some(), "{reply}");
            if reply["result"][field] == value {
                return reply["result"].clone();
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .unwrap_or_else(|_| panic!("folder job {job_id} never had {field} {value}"))
}

#[tokio::test]
async fn project_folder_job_that_cannot_settle_does_not_hold_up_the_others() {
    let f = Fixture::new("folder-isolated", true).await;
    f.set_root().await;
    let first = seed_registering(&f, "a-first", "First");
    let second = seed_registering(&f, "b-second", "Second");
    let restarted = restart(&f).await;
    for job in ["a-first", "b-second"] {
        reaches(&restarted, job, "reason", "hub_write_unsettled").await;
    }
    refuse_checkpoints(&restarted, "a-first");
    answer(&restarted, "a-first", &first, refused());
    answer(&restarted, "b-second", &second, refused());
    reaches(&restarted, "b-second", "reason", "root_key_conflict").await;
    let waiting = reaches(&restarted, "a-first", "reason", "hub_write_unsettled").await;
    assert_eq!(waiting["state"], "registering");
    run_sql(&restarted, "DROP TRIGGER refuse_checkpoint;");
    reaches(&restarted, "a-first", "reason", "root_key_conflict").await;
    crate::tests::stop_store_tasks(&restarted).await;
}

#[tokio::test]
async fn project_folder_job_that_cannot_recover_does_not_block_new_ones() {
    let f = Fixture::new("folder-unrecovered", false).await;
    f.set_root().await;
    for (job, name) in [("a-first", "First"), ("b-second", "Second")] {
        let attempt = seed_registering(&f, job, name);
        answer(&f.handler, job, &attempt, refused());
    }
    refuse_checkpoints(&f.handler, "a-first");
    let restarted = restart(&f).await;
    reaches(&restarted, "b-second", "reason", "root_key_conflict").await;
    let accepted = call(&restarted, ADD, add("After", json!({"kind":"empty"}))).await;
    let id = accepted["result"]["job_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{accepted}"));
    reaches(&restarted, id, "state", "done").await;
    // The first job is retried without another restart.
    reaches(&restarted, "a-first", "state", "registering").await;
    run_sql(&restarted, "DROP TRIGGER refuse_checkpoint;");
    reaches(&restarted, "a-first", "reason", "root_key_conflict").await;
    crate::tests::stop_store_tasks(&restarted).await;
}

#[tokio::test]
async fn project_folder_job_settles_when_its_registered_project_is_already_gone() {
    let registered = json!({"result":{"projectId":"pj-removed-elsewhere"}});
    let conflict =
        json!({"error":{"code":"root_conflict","message":"another project has it","detail":null}});
    // The saved request is pruned after some days; its reply is not.
    for (label, reply, pruned, reason) in [
        ("kept", &registered, false, "project_not_found"),
        ("pruned", &registered, true, "project_not_found"),
        ("refused", &conflict, false, "root_conflict"),
    ] {
        let f = Fixture::new(&format!("folder-removed-{label}"), true).await;
        f.set_root().await;
        let attempt = seed_registering(&f, "landed", "Landed");
        let restarted = restart(&f).await;
        reaches(&restarted, "landed", "reason", "hub_write_unsettled").await;
        answer(
            &restarted,
            "landed",
            &attempt,
            json!({"status":"landed","position":1}),
        );
        // What applying the registration here leaves behind once another
        // computer's removal of the project has been applied after it.
        let key = &attempt.request_key;
        let prune = if pruned {
            format!("DELETE FROM hub_attempt WHERE request_key='{key}';")
        } else {
            String::new()
        };
        run_sql(
            &restarted,
            &format!("INSERT INTO hub_local_reply VALUES('{key}','fixture','{reply}'); {prune}"),
        );
        let settled = reaches(&restarted, "landed", "reason", reason).await;
        assert_eq!(settled["state"], "failed", "{label}");
        let folder = f.root.join("Landed");
        assert_eq!(settled["path"], json!(folder), "{label}");
        assert!(folder.is_dir(), "{label}");
        // An unfinished job would keep blocking the workspace's removal.
        let unfinished = restarted
            .with_store(|store| store.unfinished_project_folders())
            .unwrap();
        assert!(unfinished.is_empty(), "{label}");
        crate::tests::stop_store_tasks(&restarted).await;
    }
}
