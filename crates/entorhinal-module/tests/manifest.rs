//! `--manifest` is how `ck fleet lint` reads a module offline, and it is the
//! only place lint can learn that entorhinal provides the capability other
//! modules declare `required`. So the test runs the real binary.

use std::process::Command;

use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use cortexkit_test_support::{ckdev_binary, ScratchDir};
use entorhinal_core::{check_schema_compatibility, RegistryStore, MIGRATION_CHAIN};

#[test]
fn manifest_flag_prints_the_manifest_with_the_provided_capability() {
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-entorhinal"));
    let output = Command::new(binary)
        .arg("--manifest")
        // Offline inspection must not need supervision.
        .env_remove("SUBC_MODULE_ID")
        .env_remove("SUBC_LAUNCH_NONCE")
        .output()
        .expect("run ck-entorhinal --manifest");
    assert!(
        output.status.success(),
        "exit {:?}, stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let manifest: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("--manifest prints JSON");
    assert_eq!(manifest["module_id"], "entorhinal");
    // Placement creates exactly these `ck-<name>` links to this binary and
    // removes any other link pointing at it, so the list is pinned exactly.
    // Every name must also be one the binary dispatches on, or a placed link
    // would start the module instead of a CLI face.
    assert_eq!(
        manifest["cli_faces"],
        serde_json::json!([
            {"name":"agents","binary":"ck-entorhinal"},
            {"name":"packages","binary":"ck-entorhinal"},
            {"name":"projects","binary":"ck-entorhinal"},
            {"name":"roles","binary":"ck-entorhinal"},
            {"name":"workspaces","binary":"ck-entorhinal"}
        ])
    );
    // The face is chosen from argv[0], so setting argv[0] exercises the same
    // dispatch a placed link does, without writing a second copy of the binary.
    // tests/ck_domain.rs already runs the agents, projects and workspaces faces
    // with stricter output checks, so only the other declared faces, including
    // any added later, are probed here.
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        const CHECKED_IN_CK_DOMAIN_TESTS: [&str; 3] = ["agents", "projects", "workspaces"];
        let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-entorhinal"));
        for face in manifest["cli_faces"].as_array().unwrap() {
            let name = face["name"].as_str().unwrap();
            if CHECKED_IN_CK_DOMAIN_TESTS.contains(&name) {
                continue;
            }
            let headline = Command::new(&binary)
                .arg0(format!("ckdev-{name}"))
                .arg("--ck-domain")
                .output()
                .unwrap();
            assert!(
                headline.status.success(),
                "{} is declared but the binary doesn't answer to it",
                face["name"]
            );
        }
    }
    // Pin the exact list: a capability appearing or disappearing changes what
    // the daemon tells consumers this module serves.
    assert_eq!(
        manifest["capabilities"]["provides"],
        serde_json::json!([
            "project-identity/v1",
            "project-relocate-root/v1",
            "agent-identity/v1",
            "doctor/v1",
            "bind-no-project/v1",
            "scope-federated/v1",
            "permissions/v1",
            "grant-revoke/v1",
            "tool-provider/v1",
            "agent-data/v1",
            "call-modes/v1",
            "agent-session-role/v1",
            "agent-session-registration-revision/v1",
            "agent-current-sessions/v1",
            "catalog-review-picks-packages/v1",
            "catalog-review-picks-grant/v1",
            "catalog-review-flow-template-text/v1",
            "catalog-review-flow-template-words/v1",
            "themes/v1",
            "agent-github-identity-cas/v1",
            "workspace-expected-root/v1",
            "agent-data-refs/v1",
            "hub-move-callosum/v1",
            "hub-admit-target/v1",
            "hub-admit-member/v1",
            "hub-leave/v1",
            "hub-own-lists/v1",
            "permission-recovery/v1",
            "mail-assignments/v1",
            "mail-assignments-phone/v1",
            "operator-app/v1",
            "caller-attestation/v1"
        ])
    );
    assert!(subc_protocol::manifest::is_valid_capability_identifier(
        "mail-assignments/v1"
    ));
    assert_eq!(
        manifest["provides"][2],
        serde_json::json!({
            "role":"internal_service",
            "service_id":"agent-data",
            "transport":"bulk",
            "agent_facing":false,
            "operations":["agent_data.describe","agent_data.busy","agent_data.status","agent_data.prepare","agent_data.export","agent_data.diverged","agent_data.import","agent_data.activate","agent_data.abort","agent_data.release"]
        })
    );
    let operations = manifest["provides"][0]["operations"].as_array().unwrap();
    assert!(!operations.iter().any(|op| op["name"] == "remove"));
    for (name, kind) in [
        ("project.remove_preview", "query"),
        ("workspace.remove_preview", "query"),
        ("project.merge_preview", "query"),
        ("project.remove", "mutate"),
        ("workspace.remove", "mutate"),
        ("project.merge", "mutate"),
        ("project.removals", "query"),
        ("project.removal_receipt", "query"),
        ("project.removal_receipts", "query"),
        ("agent.current_sessions", "query"),
        ("agent.current_sessions_watch", "query"),
        ("mail.prepare", "mutate"),
        ("mail.commit", "mutate"),
        ("mail.result", "query"),
        ("mail.assignments_read", "query"),
        ("mail.assignments_watch", "query"),
        ("mail.active", "query"),
        ("mail.restrictions", "query"),
        ("mail.access", "query"),
        ("mail.restriction_ack", "mutate"),
    ] {
        let matched: Vec<_> = operations.iter().filter(|op| op["name"] == name).collect();
        assert_eq!(matched.len(), 1, "{name}");
        assert_eq!(matched[0]["kind"], kind, "{name}");
    }
    assert!(!manifest["confirm_operations"]
        .as_array()
        .unwrap()
        .iter()
        .any(|op| op == "mail.commit"));
    let phone_mail = manifest["provider_declarations"]["callosum"]["phone_operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|op| {
            let name = op["name"].as_str()?.strip_prefix("mail.")?;
            assert_eq!(op["audience"], serde_json::json!(["phone"]));
            Some(name)
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        phone_mail,
        [
            "assignments_read",
            "assignments_watch",
            "prepare",
            "commit",
            "result"
        ]
        .into()
    );
    let rebind: Vec<_> = operations
        .iter()
        .filter(|op| op["name"] == "rebind_root")
        .collect();
    assert_eq!(rebind.len(), 1);
    assert_eq!(rebind[0]["kind"], "mutate");
    for (name, kind) in [
        ("agent.preview_avatar_manifest", "query"),
        ("agent.apply_avatar_manifest", "mutate"),
    ] {
        let matched: Vec<_> = operations.iter().filter(|op| op["name"] == name).collect();
        assert_eq!(matched.len(), 1, "{name}");
        assert_eq!(matched[0]["kind"], kind);
        assert!(matched[0]["description"]
            .as_str()
            .unwrap()
            .contains("manifest"));
    }
    let mut descriptions = std::collections::BTreeSet::new();
    for operation in operations {
        let description = operation["description"].as_str().unwrap();
        assert!(!description.is_empty(), "{}", operation["name"]);
        assert!(
            descriptions.insert(description),
            "{} repeats a description",
            operation["name"]
        );
    }
}

/// The daemon can only show which source and wire version entorhinal runs, and
/// where its launch nonce came from, when the HELLO declares provenance.
/// Without it `ck provenance entorhinal` is empty and the fleet cannot confirm
/// entorhinal reads the nonce from the daemon's pipe.
#[test]
fn manifest_declares_build_provenance() {
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-entorhinal"));
    let output = Command::new(binary)
        .arg("--manifest")
        .env_remove("SUBC_MODULE_ID")
        .env_remove("SUBC_LAUNCH_NONCE")
        .env_remove("SUBC_LAUNCH_NONCE_FD")
        .output()
        .expect("run ck-entorhinal --manifest");
    assert!(output.status.success());
    let manifest: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("--manifest prints JSON");
    let provenance = &manifest["provenance"];
    assert_eq!(
        provenance["wire_crate_version"],
        subc_protocol::SUBC_PROTOCOL_CRATE_VERSION,
        "provenance: {provenance}"
    );
    // A test build runs from a git checkout, so the revision is either attested
    // (clean tree) or declined with its reason (dirty tree), never silently absent.
    assert!(
        provenance["build_git_sha"].is_string()
            || provenance["build_git_sha_absence_reason"].is_string(),
        "provenance: {provenance}"
    );
    if option_env!("ENTORHINAL_BUILD_PROFILE").is_none() {
        assert!(
            provenance["build_git_sha"].is_null(),
            "debug builds do not embed a git revision: {provenance}"
        );
        assert_eq!(
            provenance["build_git_sha_absence_reason"], "provenance_stamped_only_in_release_builds",
            "debug builds intentionally omit git provenance: {provenance}"
        );
    }
}

/// `ck upgrade --undo` compares the store version a release declares with the
/// data on disk, so a release that declares an old number could put back a
/// program that misreads newer data. The release script reads the number from
/// Rust source text; compare it with what this build really writes.
#[test]
fn release_manifest_declares_the_store_version_this_build_writes() {
    let scratch = ScratchDir::new("entorhinal-release-stores");
    let path = scratch.path().join("store.db");
    let descriptor = StorageDescriptor {
        module_id: "entorhinal".into(),
        storage_namespace: "default".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_str().unwrap().into(),
        },
    };
    drop(RegistryStore::open(&descriptor).unwrap());
    let conn = rusqlite::Connection::open(&path).unwrap();
    let checked = check_schema_compatibility(&conn).unwrap();
    let needed = MIGRATION_CHAIN.needed();
    assert_eq!(checked.needed, Some(needed));

    // Windows Python installs often have no `python3` name.
    let python = if cfg!(windows) { "python" } else { "python3" };
    let script = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/release/assets.py"
    );
    let output = Command::new(python)
        .args([script, "stores"])
        .output()
        .expect("run scripts/release/assets.py with Python 3");
    assert!(
        output.status.success(),
        "exit {:?}, stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stores: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("assets.py stores prints JSON");
    assert_eq!(stores, serde_json::json!({ "store.db": needed }));

    let restore_output = Command::new(python)
        .args([script, "restore"])
        .output()
        .expect("run scripts/release/assets.py restore");
    assert!(
        restore_output.status.success(),
        "exit {:?}, stderr: {}",
        restore_output.status,
        String::from_utf8_lossy(&restore_output.stderr)
    );
    let restore_json: serde_json::Value =
        serde_json::from_slice(&restore_output.stdout).expect("assets.py restore prints JSON");
    let restore =
        cortexkit_restore::manifest::RestoreMember::from_value(&restore_json, "entorhinal")
            .expect("release-manifest.json restore block must satisfy cortexkit-restore");
    assert_eq!(restore.how, cortexkit_restore::manifest::How::Command);
    assert_eq!(
        restore.how_joined,
        Some(cortexkit_restore::manifest::How::Command)
    );
    assert!(restore.copies);
    assert!(restore.after.is_empty());
}
