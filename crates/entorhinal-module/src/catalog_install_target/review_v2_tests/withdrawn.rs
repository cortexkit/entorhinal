//! Withdrawing a version stops new installs of it and updates to it. A
//! computer that already has the version keeps it, and can still install,
//! update and remove every other package.
use super::shared_dependency::{
    activate, apply_update, install, list, plexus, release, update, version_of,
};
use super::*;
use std::sync::atomic::Ordering;

const WITHDRAWN: &str = "@example/plugin-kept";
const OTHER: &str = "@example/plugin-other";
const FRESH: &str = "@example/plugin-fresh";
const NEVER_HELD: &str = "@example/plugin-never-held";

/// The same release after its registry withdrew it.
fn withdrawn(entry: Value) -> Value {
    with_state(entry, "withdrawn", "publisher withdrew this version")
}

/// The same release after its registry changed its status.
fn with_state(mut entry: Value, state: &str, reason: &str) -> Value {
    let mut status = entry["status"]["record"].clone();
    status["state"] = json!(state);
    status["reason"] = json!(reason);
    status["sequence"] = json!(2);
    let key = if state == "tombstoned" {
        status["registry_key_id"] = json!("root-1");
        &vectors("status")["registry_keys"]["root-1"]
    } else {
        &vectors("statements")["keys"]["registry_status"][0]
    };
    entry["status"] = signed(status, key);
    entry
}

fn withdraw_installed(f: &Fixture, name: &str, entry: Value) {
    publish_new_status(f, name, withdrawn(entry));
}

/// Publishes the changed status of an installed release in its listing and in
/// the scope's status feed, which every review reads first.
fn publish_new_status(f: &Fixture, name: &str, entry: Value) {
    let after = f.store().catalog_feed_seq("@example").unwrap().unwrap();
    let next = after + 1;
    let mut row = entry["status"].clone();
    row["feed_seq"] = json!(next);
    for (after, records) in [(after, vec![row]), (next, vec![])] {
        f.registry.serve(
            &format!("/v1/scopes/example/status?after={after}"),
            Reply::bytes(
                json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":next,
                    "records":records})
                .to_string(),
            ),
        );
    }
    list_section_versions(&f.registry, name, &[entry]);
}

fn assert_withdrawn(f: &Fixture, name: &str) {
    let pins: Vec<_> = f
        .store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .into_iter()
        .filter(|pin| pin.name == name)
        .collect();
    let statuses = f.store().catalog_pin_statuses(&pins).unwrap();
    assert_eq!(statuses.len(), 1, "{name}");
    assert_eq!(statuses[0]["state"], "withdrawn", "{name}");
}

/// Preparing a review does not save the statuses it reads, so a withdrawal this
/// computer has not saved yet is refused when the review is applied.
async fn refused(f: &Fixture, change: Value, key: &str) -> Value {
    match app(f, PREPARE, change).await {
        HandlerOutcome::Response(bytes) => {
            let review = result(HandlerOutcome::Response(bytes));
            refusal(app(f, APPLY, apply(&review, key)).await)
        }
        outcome => refusal(outcome),
    }
}

async fn fixture() -> V2 {
    let v2 = v2_fixture().await;
    v2.modules
        .plugin_check_replaces
        .store(true, Ordering::Relaxed);
    v2.modules.answer("plexus", plexus);
    v2
}

#[tokio::test]
async fn catalog_install_target_withdrawn_root_does_not_block_other_packages() {
    let V2 { f, .. } = fixture().await;
    let registry = &f.registry;
    list(registry, WITHDRAWN, &[("1.0.0", &[])]);
    list(registry, OTHER, &[("1.0.0", &[])]);
    install(&f, WITHDRAWN, "install-kept").await;
    install(&f, OTHER, "install-other").await;

    withdraw_installed(&f, WITHDRAWN, release(registry, WITHDRAWN, "1.0.0", &[]));
    list_section_versions(
        registry,
        OTHER,
        &[
            release(registry, OTHER, "1.0.0", &[]),
            release(registry, OTHER, "1.1.0", &[]),
            withdrawn(release(registry, OTHER, "1.2.0", &[])),
        ],
    );
    list(registry, FRESH, &[("1.0.0", &[])]);
    list_section_versions(
        registry,
        NEVER_HELD,
        &[withdrawn(release(registry, NEVER_HELD, "1.0.0", &[]))],
    );

    let before = installed(&f);
    for (change, key) in [
        (update(OTHER, "1.2.0"), "update-to-withdrawn"),
        (add(NEVER_HELD), "install-withdrawn"),
    ] {
        let error = refused(&f, change, key).await;
        assert_eq!(error["code"], "no_matching_version", "{error}");
        assert_eq!(installed(&f), before);
    }
    assert_withdrawn(&f, WITHDRAWN);

    // Activation resolves the shared lock again, including the withdrawn pin.
    apply_update(&f, OTHER, "1.1.0", "update-other").await;
    assert_eq!(version_of(&f, OTHER), "1.1.0");
    assert_eq!(version_of(&f, WITHDRAWN), "1.0.0");
    install(&f, FRESH, "install-fresh").await;
    assert_eq!(version_of(&f, FRESH), "1.0.0");
    assert_eq!(version_of(&f, WITHDRAWN), "1.0.0");

    for (name, generation) in [(FRESH, "remove-fresh"), (WITHDRAWN, "remove-kept")] {
        let remove = json!({"change":{"remove":{"name":name}},"review":"v2"});
        let review = result(app(&f, PREPARE, remove).await);
        assert_eq!(
            result(app(&f, APPLY, apply(&review, generation)).await)["state"],
            "applied"
        );
        assert!(!installed(&f).iter().any(|(package, _)| package == name));
        activate(&f, generation).await;
    }
    assert_eq!(installed(&f), [(OTHER.to_owned(), "1.1.0".to_owned())]);
    let error = refused(&f, add(WITHDRAWN), "install-kept-again").await;
    assert_eq!(
        error["code"], "no_matching_version",
        "a removed version is no longer held: {error}"
    );
}

#[tokio::test]
async fn catalog_install_target_update_keeps_its_withdrawn_dependency() {
    let V2 { f, .. } = fixture().await;
    let registry = &f.registry;
    let needs: &[(&str, &str)] = &[(WITHDRAWN, "^1.0.0")];
    list(registry, WITHDRAWN, &[("1.0.0", &[])]);
    list(registry, OTHER, &[("1.0.0", needs)]);
    install(&f, OTHER, "install-with-dependency").await;

    withdraw_installed(&f, WITHDRAWN, release(registry, WITHDRAWN, "1.0.0", &[]));
    list(registry, OTHER, &[("1.0.0", needs), ("1.1.0", needs)]);
    apply_update(&f, OTHER, "1.1.0", "update-with-dependency").await;
    assert_eq!(version_of(&f, OTHER), "1.1.0");
    assert_eq!(version_of(&f, WITHDRAWN), "1.0.0");
    assert_withdrawn(&f, WITHDRAWN);
}

/// Unlike a withdrawn version, an installed version that its registry
/// tombstoned blocks every change that would keep it.
#[tokio::test]
async fn catalog_install_target_tombstoned_root_refuses_changes_to_other_packages() {
    let V2 { f, .. } = fixture().await;
    let registry = &f.registry;
    list(registry, WITHDRAWN, &[("1.0.0", &[])]);
    list(registry, OTHER, &[("1.0.0", &[])]);
    install(&f, WITHDRAWN, "install-tombstoned").await;
    install(&f, OTHER, "install-other").await;

    let entry = release(registry, WITHDRAWN, "1.0.0", &[]);
    publish_new_status(
        &f,
        WITHDRAWN,
        with_state(entry, "tombstoned", "registry removed this version"),
    );
    list(registry, OTHER, &[("1.0.0", &[]), ("1.1.0", &[])]);
    list(registry, FRESH, &[("1.0.0", &[])]);
    let before = installed(&f);
    for (change, key) in [
        (update(OTHER, "1.1.0"), "update-beside-tombstone"),
        (add(FRESH), "install-beside-tombstone"),
    ] {
        let error = refused(&f, change, key).await;
        assert_eq!(error["code"], "version_tombstoned", "{error}");
        assert_eq!(installed(&f), before);
    }
}
