use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use entorhinal_core::{
    remote_apply::RemoteEntry, ExecutionBinding, RefreshRootKeyRequest, RegisterRequest,
    RegistryError, RegistryStore, SetOwnedRemotesRequest,
};
use serde_json::{json, Value};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
};

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TOKEN: &str = "cortexkit-root-incarnation";

struct Fixture {
    // Fields drop in declaration order; close SQLite before removing its files.
    store: RegistryStore,
    _scratch: ScratchDir,
    root: String,
}

struct ScratchDir(PathBuf);

impl Drop for ScratchDir {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn git(root: &Path, args: &[&str]) {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "entorhinal-rebind-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        fs::create_dir_all(dir.join("checkout")).unwrap();
        let dir = dir.canonicalize().unwrap();
        let descriptor = StorageDescriptor {
            module_id: "rebind-test".into(),
            storage_namespace: "test".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_str().unwrap().into(),
            },
        };
        let mut store = RegistryStore::open(&descriptor).unwrap();
        store.set_root_records(true);
        let root =
            RegistryStore::canonical_mutation_root(dir.join("checkout").to_str().unwrap()).unwrap();
        Self {
            store,
            _scratch: ScratchDir(dir),
            root,
        }
    }

    fn init(&self) {
        git(Path::new(&self.root), &["init", "-q"]);
        git(
            Path::new(&self.root),
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/rebind/repo.git",
            ],
        );
        git(
            Path::new(&self.root),
            &[
                "remote",
                "add",
                "upstream",
                "https://github.com/rebind/upstream.git",
            ],
        );
    }

    fn register(&self) {
        self.store
            .register(RegisterRequest {
                project_id: Some("pj-project".into()),
                name: "Project".into(),
                roots: vec![self.root.clone()],
                ..Default::default()
            })
            .unwrap();
    }

    fn record(&self) -> Value {
        serde_json::to_value(self.store.trust(&self.root).unwrap()).unwrap()["rootRecords"][0]
            .clone()
    }
}

fn result(bytes: Vec<u8>) -> Value {
    serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
}

#[test]
fn rebind_replaced_checkout_preserves_project_and_requires_approval() {
    let f = Fixture::new();
    f.init();
    f.register();
    f.store.bind_root(&f.root, "entorhinal").unwrap();
    f.store.approve_root(&f.root, "operator").unwrap();
    f.store
        .set_owned_remotes(SetOwnedRemotesRequest {
            root: f.root.clone(),
            remotes: Some(vec!["upstream".into()]),
            ..Default::default()
        })
        .unwrap();
    let holder = "ab".repeat(16);
    f.store.begin_hub_enable(&"cd".repeat(16), &holder).unwrap();
    let plan = f.store.hub_enable_plan().unwrap().unwrap();
    let snapshot = serde_json::from_str(&plan.preimage).unwrap();
    let part = RemoteEntry {
        position: 1,
        entry_id: "10".repeat(16),
        author: holder.clone(),
        signer: "test".into(),
        key_id: "test".into(),
        envelope_version: 1,
        kind: "snapshot".into(),
        entry: plan.preimage.into_bytes(),
    };
    f.store
        .install_hub_snapshot(&snapshot, &[(part, 0)], &holder)
        .unwrap();
    f.store
        .refresh_root_key(RefreshRootKeyRequest {
            root: f.root.clone(),
        })
        .unwrap();
    let before = f.record();
    assert!(
        before["rootKey"].is_object(),
        "preservation needs a mapped key"
    );
    let head = f.store.generation().unwrap();
    fs::remove_dir_all(Path::new(&f.root).join(".git")).unwrap();
    f.init();
    assert_eq!(f.record()["identity"], "replaced");
    let reply = result(
        f.store
            .with_principal("direct")
            .rebind_root(&f.root, "entorhinal")
            .unwrap(),
    );
    assert_eq!(reply["projectId"], "pj-project");
    assert_eq!(reply["canonicalRoot"], f.root);
    assert_eq!(reply["oldIdentity"], "replaced");
    assert_eq!(reply["identity"], "bound");
    assert_eq!(reply["approval"]["state"], "unapproved");
    assert_eq!(reply["noop"], false);
    let rebound = f.record();
    assert_ne!(rebound["registrationEpoch"], before["registrationEpoch"]);
    assert_ne!(rebound["incarnation"], before["incarnation"]);
    assert_eq!(rebound["rootKey"], before["rootKey"]);
    assert_eq!(rebound["remotes"], before["remotes"]);
    assert_eq!(f.store.resolve(&f.root).unwrap().project_id, "pj-project");
    let journal = f.store.journal_tail(head, 10).unwrap().entries;
    assert_eq!(journal.len(), 1);
    assert_eq!(journal[0].op, "bind_root");
    assert_eq!(journal[0].actor, "entorhinal");
    assert_eq!(journal[0].principal.as_deref(), Some("direct"));
    let payload: Value = serde_json::from_str(&journal[0].payload_json).unwrap();
    assert_eq!(payload["replacedEpoch"], before["registrationEpoch"]);
    assert_eq!(payload["registrationEpoch"], rebound["registrationEpoch"]);
    let head = f.store.generation().unwrap();
    let noop = result(f.store.rebind_root(&f.root, "entorhinal").unwrap());
    assert_eq!(noop["noop"], true);
    assert_eq!(noop["oldIdentity"], "bound");
    assert_eq!(f.store.generation().unwrap(), head);
    let verify = f.store.verify().unwrap();
    assert!(verify.ok, "{verify:?}");
    assert!(f.store.rebuild().unwrap().replay.ok);
    assert_eq!(f.record(), rebound);
    assert!(f.store.verify().unwrap().ok);
    f.store
        .set_project_approval(&f.root, "operator", true)
        .unwrap();
    assert_eq!(f.record()["approval"]["state"], "approved");
}

#[test]
fn rebind_bound_checkout_is_noop_without_journal_or_token_changes() {
    let f = Fixture::new();
    f.init();
    f.register();
    f.store.bind_root(&f.root, "entorhinal").unwrap();
    f.store.approve_root(&f.root, "operator").unwrap();
    let record = f.record();
    let head = f.store.generation().unwrap();
    let token = fs::read(Path::new(&f.root).join(".git").join(TOKEN)).unwrap();
    let reply = result(
        f.store
            .rebind_root(&format!("{}/.", f.root), "entorhinal")
            .unwrap(),
    );
    assert_eq!(reply["canonicalRoot"], f.root);
    assert_eq!(reply["projectId"], "pj-project");
    assert_eq!(reply["oldIdentity"], "bound");
    assert_eq!(reply["identity"], "bound");
    assert_eq!(reply["noop"], true);
    assert_eq!(reply["approval"]["state"], "approved");
    assert_eq!(f.record(), record);
    assert_eq!(
        fs::read(Path::new(&f.root).join(".git").join(TOKEN)).unwrap(),
        token
    );
    assert_eq!(f.store.generation().unwrap(), head);
    assert!(f.store.journal_tail(head, 10).unwrap().entries.is_empty());
}

#[test]
fn rebind_unbound_registered_checkout_binds_without_approval() {
    let f = Fixture::new();
    f.init();
    f.register();
    assert_eq!(f.record()["identity"], "unbound");
    let reply = result(f.store.rebind_root(&f.root, "entorhinal").unwrap());
    assert_eq!(reply["oldIdentity"], "unbound");
    assert_eq!(reply["identity"], "bound");
    assert_eq!(reply["approval"]["state"], "unapproved");
    assert_eq!(reply["noop"], false);
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn rebind_unregistered_checkout_refuses_before_token_creation() {
    let f = Fixture::new();
    f.init();
    let head = f.store.generation().unwrap();
    assert!(matches!(
        f.store.rebind_root(&f.root, "entorhinal"),
        Err(RegistryError::Domain { code, .. }) if code == "not_found"
    ));
    assert!(!Path::new(&f.root).join(".git").join(TOKEN).exists());
    assert_eq!(f.store.generation().unwrap(), head);
    assert!(f.store.enumerate(None).unwrap().projects.is_empty());
}

#[test]
fn plain_project_folder_binds_and_approves() {
    let f = Fixture::new();
    f.register();
    f.store.bind_root(&f.root, "entorhinal").unwrap();
    f.store
        .set_project_approval(&f.root, "operator", true)
        .unwrap();
    assert_eq!(f.record()["identity"], "bound");
    assert_eq!(f.record()["approval"]["state"], "approved");
    assert!(!Path::new(&f.root).join(".git").exists());
    let tail = f.store.journal_tail(0, 10).unwrap();
    let bind = tail
        .entries
        .iter()
        .find(|row| row.op == "bind_root")
        .unwrap();
    let payload: Value = serde_json::from_str(&bind.payload_json).unwrap();
    assert!(payload.get("folder").is_none());
    assert!(payload.get("fileId").is_none());
    assert!(payload.get("volumeUuid").is_none());
    let approved = f.record();
    assert!(f.store.rebuild().unwrap().replay.ok);
    assert_eq!(f.record(), approved);
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn plain_project_folder_replacement_and_git_conversion_require_rebind() {
    let f = Fixture::new();
    f.register();
    let reports = f.store.bind_unbound_roots("entorhinal").unwrap();
    assert_eq!(reports[0].outcome, "bound");
    assert!(f.store.bind_unbound_roots("entorhinal").unwrap().is_empty());
    f.store.approve_root(&f.root, "operator").unwrap();
    let old = f.record();
    let execution = ExecutionBinding {
        root: f.root.clone(),
        incarnation: old["incarnation"]["value"].as_str().unwrap().into(),
        registration_epoch: old["registrationEpoch"].as_str().unwrap().into(),
    };
    let status = || {
        serde_json::to_value(
            f.store
                .resolve_with_binding(&f.root, Some(&execution))
                .unwrap(),
        )
        .unwrap()["bindingStatus"]
            .clone()
    };
    assert_eq!(status(), "active");

    // Keep the original alive so the filesystem cannot reuse its file ID.
    fs::rename(&f.root, f._scratch.0.join("original")).unwrap();
    fs::create_dir(&f.root).unwrap();
    assert_eq!(f.record()["identity"], "replaced");
    assert_eq!(f.record()["approval"]["state"], "unapproved");
    assert_eq!(status(), "replaced");
    assert!(f.store.approve_root(&f.root, "operator").is_err());
    let rebound = result(f.store.rebind_root(&f.root, "entorhinal").unwrap());
    assert_ne!(rebound["registrationEpoch"], old["registrationEpoch"]);
    assert_eq!(rebound["approval"]["state"], "unapproved");
    assert_eq!(status(), "replaced");

    f.store.approve_root(&f.root, "operator").unwrap();
    f.init();
    let token = Path::new(&f.root).join(".git").join(TOKEN);
    assert!(!token.exists());
    assert_eq!(f.record()["identity"], "replaced");
    assert_eq!(f.record()["approval"]["state"], "unapproved");
    assert!(f.store.approve_root(&f.root, "operator").is_err());
    let git = result(f.store.rebind_root(&f.root, "entorhinal").unwrap());
    assert_ne!(git["registrationEpoch"], rebound["registrationEpoch"]);
    assert_eq!(git["approval"]["state"], "unapproved");
    assert_eq!(
        f.record()["incarnation"]["value"],
        fs::read_to_string(token).unwrap().trim()
    );
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn plain_project_folder_rebind_from_git_is_explicit_and_unapproved() {
    let f = Fixture::new();
    f.init();
    f.register();
    f.store.bind_root(&f.root, "entorhinal").unwrap();
    f.store.approve_root(&f.root, "operator").unwrap();
    let git = f.record();
    fs::remove_dir_all(Path::new(&f.root).join(".git")).unwrap();
    assert_eq!(f.record()["identity"], "unverifiable");
    assert_eq!(f.record()["approval"]["state"], "unapproved");
    assert!(f.store.bind_unbound_roots("entorhinal").unwrap().is_empty());
    let detail = json!({"reason":"not_a_git_repository", "root":f.root});
    assert!(matches!(f.store.bind_root(&f.root, "entorhinal"),
        Err(RegistryError::Domain { code, detail: Some(actual), .. })
            if code == "root_identity_unverifiable" && actual == detail));
    assert!(matches!(f.store.approve_root(&f.root, "operator"),
        Err(RegistryError::Domain { code, detail: Some(actual), .. })
            if code == "root_not_bound" && actual == detail));
    let rebound = result(f.store.rebind_root(&f.root, "entorhinal").unwrap());
    assert_eq!(rebound["oldIdentity"], "unverifiable");
    assert_eq!(rebound["identity"], "bound");
    assert_ne!(git["registrationEpoch"], rebound["registrationEpoch"]);
    assert_eq!(rebound["approval"]["state"], "unapproved");
    f.store.approve_root(&f.root, "operator").unwrap();
    assert_eq!(f.record()["approval"]["state"], "approved");
}

#[test]
fn plain_project_folder_inside_git_does_not_bind_independently() {
    let f = Fixture::new();
    f.init();
    let nested = Path::new(&f.root).join("nested");
    fs::create_dir(&nested).unwrap();
    let root = RegistryStore::canonical_mutation_root(nested.to_str().unwrap()).unwrap();
    f.store
        .register(RegisterRequest {
            project_id: Some("pj-nested".into()),
            name: "Nested".into(),
            roots: vec![root.clone()],
            ..Default::default()
        })
        .unwrap();
    assert!(matches!(f.store.rebind_root(&root, "entorhinal"),
        Err(RegistryError::Domain { code, detail: Some(detail), .. })
            if code == "root_identity_unverifiable" && detail == json!({"reason":"not_repository_root","root":root})));
    assert!(!Path::new(&f.root).join(".git").join(TOKEN).exists());
}

#[test]
fn rebind_unverifiable_checkout_refuses_without_binding() {
    let f = Fixture::new();
    f.register();
    fs::remove_dir(&f.root).unwrap();
    let head = f.store.generation().unwrap();
    assert_eq!(f.record()["identity"], "unverifiable");
    let error = f.store.rebind_root(&f.root, "entorhinal").unwrap_err();
    assert!(
        matches!(error, RegistryError::Domain { code, message, detail: Some(detail) }
        if code == "root_identity_unverifiable" && message.contains("the project folder does not exist")
            && detail == json!({"reason":"folder_missing", "root":f.root}))
    );
    assert!(f.record()["registrationEpoch"].is_null());
    assert_eq!(f.store.generation().unwrap(), head);
    fs::create_dir(&f.root).unwrap();
    f.init();
    fs::write(Path::new(&f.root).join(".git").join(TOKEN), "malformed\n").unwrap();
    assert!(matches!(f.store.rebind_root(&f.root, "entorhinal"),
        Err(RegistryError::Domain { code, message, detail: Some(detail) })
        if code == "root_identity_unverifiable" && message.contains("malformed")
            && detail == json!({"reason":"git_identity_unavailable", "root":f.root})));
    assert!(f.record()["registrationEpoch"].is_null());
    assert_eq!(f.store.generation().unwrap(), head);
    assert!(f.store.verify().unwrap().ok);
}
