//! What preparing a review asks the registry for, and what it still refuses
//! when an unchanged installed package is checked without asking.
use super::*;
use crate::catalog_install_target::UPDATE_PREVIEW;
use std::collections::VecDeque;
use tokio::sync::Notify;

const UPDATED: [&str; 2] = ["@example/plugin-updated-a", "@example/plugin-updated-b"];
const UNCHANGED: [&str; 2] = ["@example/plugin-unchanged-a", "@example/plugin-unchanged-b"];
const FEED: &str = "/v1/scopes/example/status?after=";

/// Four installed roots, two of which have a newer release.
async fn installed_plugins() -> V2 {
    let v2 = v2_fixture().await;
    v2.modules
        .plugin_check_replaces
        .store(true, Ordering::Relaxed);
    v2.modules.answer("plexus", plexus);
    let generations = ["install-1", "install-2", "install-3", "install-4"];
    for (name, generation) in UPDATED.into_iter().chain(UNCHANGED).zip(generations) {
        list(&v2.f.registry, name, &[("1.0.0", &[])]);
        install(&v2.f, name, generation).await;
    }
    for name in UPDATED {
        list(&v2.f.registry, name, &[("1.0.0", &[]), ("1.0.1", &[])]);
    }
    v2.f.registry.calls.lock().unwrap().clear();
    v2
}

fn take_calls(f: &Fixture) -> Vec<String> {
    std::mem::take(&mut *f.registry.calls.lock().unwrap())
}

/// The requests for package listings, manifests and archives.
fn package_calls(calls: &[String]) -> Vec<String> {
    let mut calls: Vec<_> = calls
        .iter()
        .filter(|path| path.starts_with("/v1/packages/") || path.starts_with("/v1/archives/"))
        .cloned()
        .collect();
    calls.sort();
    calls
}

fn held_archive(f: &Fixture, name: &str) -> String {
    let selection = f.store().catalog_install_selection().unwrap();
    let pin = selection.closure.iter().find(|pin| pin.name == name);
    let source = &pin.expect("package is installed").source;
    source.catalog().unwrap().archive_sha256.clone()
}

#[tokio::test]
async fn catalog_review_v2_prepare_fetches_only_the_updated_packages() {
    let V2 { f, .. } = installed_plugins().await;
    let review = result(app(&f, PREPARE, multi_update(&UPDATED)).await);
    assert_eq!(review["complete"], true, "{review}");

    let calls = take_calls(&f);
    let mut expected = Vec::new();
    for (i, name) in UPDATED.iter().enumerate() {
        let row = &review["update"]["rows"][i];
        assert_eq!(row["package"], *name);
        expected.extend([
            format!("/v1/packages/{}", &name[1..]),
            format!("/v1/packages/{}/1.0.1/ck.json", &name[1..]),
            format!(
                "/v1/archives/{}",
                row["to"]["archive_sha256"].as_str().unwrap()
            ),
        ]);
    }
    expected.sort();
    assert_eq!(package_calls(&calls), expected);

    // Resolving the change and checking the two replaced releases each ask for
    // new statuses once, however many packages they verify. Nothing changed in
    // between, so they share the registry and publisher keys.
    let mut refreshes: Vec<_> = calls
        .into_iter()
        .filter(|path| !path.starts_with("/v1/packages/") && !path.starts_with("/v1/archives/"))
        .collect();
    refreshes.sort();
    let status = format!("{FEED}1");
    let refresh = ["/v1/registry/keys", "/v1/scopes/example", &status, &status];
    assert_eq!(refreshes, refresh);
}

#[tokio::test]
async fn catalog_review_v2_prepare_refuses_a_revoked_unchanged_package() {
    let V2 { f, .. } = installed_plugins().await;
    let store = f.store();
    let held = || {
        store
            .catalog_statuses(URL)
            .unwrap()
            .into_iter()
            .find(|row| row.name == UNCHANGED[0])
            .unwrap()
    };
    let mut status: Value = serde_json::from_str(&held().canonical).unwrap();
    status["sequence"] = json!(2);
    status["state"] = json!("revoked");
    status["reason"] = json!("compromised");
    status["compromise_from"] = status["published_at"].clone();
    status["changed_at"] = json!("2027-05-01T00:00:00Z");
    let mut revoked = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
    let after = store.catalog_feed_seq("@example").unwrap().unwrap();
    let next = after + 1;
    revoked["feed_seq"] = json!(next);
    for (after, records) in [(after, vec![revoked]), (next, vec![])] {
        f.registry.serve(
            &format!("{FEED}{after}"),
            Reply::bytes(
                json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":next,
                    "records":records})
                .to_string(),
            ),
        );
    }

    // The listing of the unchanged package still says it is available, so
    // only the status feed can cause these refusals.
    let refused = || async {
        let error = refusal(app(&f, PREPARE, multi_update(&UPDATED)).await);
        assert_eq!(error["code"], "version_revoked", "{error}");
        assert_eq!(error["detail"]["name"], UNCHANGED[0]);
        assert_eq!(error["detail"]["reason"], "compromised");
    };
    refused().await;
    assert_eq!(held().sequence, 1, "preparing a review saves no status");

    // An update preview does save the statuses it reads.
    let preview = json!({"package":UPDATED[0],"version":"1.0.1"});
    let error = refusal(app(&f, UPDATE_PREVIEW, preview).await);
    assert_eq!(error["code"], "version_revoked", "{error}");
    assert_eq!(held().sequence, 2);
    refused().await;
}

#[tokio::test]
async fn catalog_review_v2_prepare_refuses_a_changed_archive_of_an_unchanged_package() {
    let V2 { f, .. } = installed_plugins().await;
    let root = entorhinal_core::catalog_blob::blob_root(f.store().store_folder());
    std::fs::write(root.join(held_archive(&f, UNCHANGED[1])), b"changed").unwrap();
    let error = refusal(app(&f, PREPARE, multi_update(&UPDATED)).await);
    assert_eq!(error["code"], "blob_corrupt", "{error}");
}

/// Makes the registry hold its reply for `path` until `release` is notified.
struct Held {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

fn hold(f: &Fixture, path: &str) -> Held {
    let held = Held {
        entered: Arc::default(),
        release: Arc::default(),
    };
    let mut replies = f.registry.replies.lock().unwrap();
    let reply = replies.get_mut(path).expect("the path is served");
    reply.entered = Some(held.entered.clone());
    reply.release = Some(held.release.clone());
    held
}

fn listing(name: &str) -> String {
    format!("/v1/packages/{}", &name[1..])
}

#[tokio::test]
async fn catalog_install_target_verifies_eight_packages_at_a_time() {
    let V2 { f, .. } = v2_fixture().await;
    let names: Vec<_> = (0..10).map(|i| format!("@example/plugin-{i}")).collect();
    let held: Vec<_> = names
        .iter()
        .map(|name| {
            list(&f.registry, name, &[("1.0.0", &[])]);
            hold(&f, &listing(name))
        })
        .collect();
    let versions = names.iter().map(|n| (n.clone(), "1.0.0".into())).collect();
    let none = BTreeMap::new();
    take_calls(&f);

    let work = f.tools.handler.install_work();
    let resolved = work.candidates(names.clone().into(), &versions, &none, false, false);
    tokio::pin!(resolved);
    let (first, rest) = held.split_at(8);
    // No reply is released until all eight requests have arrived. Verifying
    // one package at a time would fail the first request's own deadline.
    tokio::select! {
        _ = &mut resolved => panic!("resolved before eight requests arrived"),
        () = async { for held in first { held.entered.notified().await } } => {}
    }
    let mut waiting = package_calls(&f.registry.calls.lock().unwrap());
    waiting.sort();
    assert_eq!(
        waiting,
        names[..8].iter().map(|n| listing(n)).collect::<Vec<_>>()
    );
    for held in first.iter().chain(rest) {
        held.release.notify_one();
    }

    let candidates = resolved.await.unwrap();
    assert!(candidates.keys().map(|(name, _)| name).eq(&names));
    let calls = take_calls(&f);
    let count = |prefix: &str| calls.iter().filter(|path| path.starts_with(prefix)).count();
    assert_eq!(count("/v1/registry/keys"), 1, "{calls:?}");
    assert_eq!(count("/v1/scopes/example/status"), 1, "{calls:?}");
    assert_eq!(count("/v1/scopes/example"), 2, "{calls:?}");
}

#[tokio::test]
async fn catalog_install_target_returns_the_first_queued_error() {
    let V2 { f, .. } = v2_fixture().await;
    let names = ["a", "b", "c"].map(|name| format!("@example/plugin-{name}"));
    for name in &names {
        list(&f.registry, name, &[("1.0.0", &[])]);
    }
    // The last two packages are asked for a version nobody published, and the
    // third package's error is known while the second still waits.
    let versions = names
        .iter()
        .zip(["1.0.0", "9.0.0", "9.0.0"])
        .map(|(name, version)| (name.clone(), version.to_owned()))
        .collect();
    let second = hold(&f, &listing(&names[1]));
    let third = hold(&f, &listing(&names[2]));
    third.release.notify_one();
    let none = BTreeMap::new();

    let work = f.tools.handler.install_work();
    let mut queue = VecDeque::from(names.clone());
    // An invalid name is refused without a request, but it is queued last.
    queue.push_back("not a package".into());
    let resolved = work.candidates(queue, &versions, &none, false, false);
    tokio::pin!(resolved);
    tokio::select! {
        _ = &mut resolved => panic!("resolved before both requests arrived"),
        () = async {
            second.entered.notified().await;
            third.entered.notified().await;
        } => {}
    }
    second.release.notify_one();
    let error = resolved.await.expect_err("two versions are unknown");
    assert_eq!(error.code, "version_unknown", "{error:?}");
    assert_eq!(error.detail.unwrap()["name"], names[1]);
}
