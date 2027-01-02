use super::super::module_off_tests::serve_flow_release;
use super::*;

const ADDED: &str = "@example/new-flow";
const DEPENDENCY: &str = "@example/old-dependency-flow";
const UPDATED: &str = "@example/updated-flow";
const REMOVED: &str = "@example/retired-flow";
const OLD: &str = "1.0.0";
const NEW: &str = "2.0.0";

fn releases(registry: &FakeRegistry, name: &str, versions: &[&str]) {
    let entries: Vec<_> = versions
        .iter()
        .map(|version| serve_flow_release(registry, name, version, &[], json!({})))
        .collect();
    listing(registry, name, &entries);
}

fn listing(registry: &FakeRegistry, name: &str, entries: &[Value]) {
    registry.serve(
        &format!("/v1/packages/{}", &name[1..]),
        Reply::bytes(json!({"name":name,"versions":entries}).to_string()),
    );
}

async fn computer() -> (Fixture, Vec<Value>) {
    let mut f = Fixture::flow().await;
    let cron = vec![
        serve_flow_release(
            &f.registry,
            CRON_FLOW,
            OLD,
            &[],
            json!({DEPENDENCY: "^1.0.0"}),
        ),
        serve_flow_release(&f.registry, CRON_FLOW, NEW, &[CRON], json!({})),
    ];
    listing(&f.registry, CRON_FLOW, &cron);
    releases(&f.registry, UPDATED, &[OLD, NEW]);
    for name in [ADDED, DEPENDENCY, REMOVED] {
        releases(&f.registry, name, &[OLD]);
    }
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    f.tools.handler.catalog_agent.capabilities = Arc::new(RunningCapabilities);
    (f, cron)
}

async fn select(f: &Fixture, packages: &[(&str, &str)]) {
    let add: Vec<_> = packages
        .iter()
        .map(|(name, version)| json!({"name":name,"version":version}))
        .collect();
    result(
        f.op(
            Principal::Direct,
            SET,
            json!({"request_key":"select-flows","add":add,"remove":[]}),
        )
        .await,
    );
}

async fn pending_hold() -> (Fixture, Vec<Value>) {
    let (source, _) = computer().await;
    source
        .consumers
        .listed
        .lock()
        .unwrap()
        .push(basal_row("running"));
    select(&source, &[(CRON_FLOW, NEW), (UPDATED, NEW), (ADDED, OLD)]).await;
    let (f, releases) = computer().await;
    select(&f, &[(CRON_FLOW, OLD), (UPDATED, OLD), (REMOVED, OLD)]).await;
    set_incarnations(
        &f,
        &[
            (CRON_FLOW, '1'),
            (UPDATED, '1'),
            (REMOVED, '1'),
            (DEPENDENCY, '1'),
        ],
    );
    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("initial".into()), 110)
        .await
        .unwrap());
    assert_eq!(ack(&f, "initial").await["state"], "active");
    let selection = source.store().catalog_install_selection().unwrap();
    replace(&f.store(), selection.clone(), "receive-update");
    // Give the recorded install replies stable incarnation IDs. The new
    // release of the cron flow was reselected while this computer was away.
    set_incarnations(&f, &[(CRON_FLOW, '2'), (ADDED, '2')]);
    // The computer can give the other packages even though it has approved
    // only the previous release of the cron flow.
    approve_local(
        &f,
        selection
            .closure
            .iter()
            .filter(|pin| pin.name != CRON_FLOW)
            .cloned()
            .collect(),
    );
    (f, releases)
}

fn set_incarnations(f: &Fixture, packages: &[(&str, char)]) {
    let conn = rusqlite::Connection::open(f.store().store_folder().join("store.db")).unwrap();
    for (name, digit) in packages {
        assert_eq!(
            conn.execute(
                "UPDATE catalog_install_lock SET incarnation=?1 WHERE name=?2",
                rusqlite::params![digit.to_string().repeat(32), name],
            )
            .unwrap(),
            1
        );
    }
}

fn versions(closure: &Value) -> BTreeMap<&str, &str> {
    closure
        .as_array()
        .unwrap()
        .iter()
        .map(|pin| {
            (
                pin["name"].as_str().unwrap(),
                pin["version"].as_str().unwrap(),
            )
        })
        .collect()
}

fn locked(reply: &Value) -> BTreeMap<&str, &str> {
    reply["locked"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pin| {
            (
                pin["name"].as_str().unwrap(),
                pin["incarnation"].as_str().unwrap(),
            )
        })
        .collect()
}

/// The kept releases of `catalog.installed` with the tokens they wait for.
fn held_for(inventory: &Value) -> BTreeMap<&str, Value> {
    inventory["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| Some((row["name"].as_str()?, row.get("held_for")?.clone())))
        .collect()
}

#[tokio::test]
async fn catalog_install_target_capability_missing_holds_active_release_without_blocking_other_changes(
) {
    let (f, _) = pending_hold().await;
    let work = f.tools.handler.install_work();
    let old = f.store().catalog_install_generations().unwrap().remove(0).0;
    let held = old
        .closure
        .iter()
        .find(|pin| pin.name == CRON_FLOW)
        .unwrap();
    let consumer = crate::tests::reserved(crate::WRITER_MODULE);
    let before = result(f.op(consumer.clone(), GENERATION, json!({})).await);
    assert!(!locked(&before).contains_key(DEPENDENCY));
    assert!(work.reconcile(|| Ok("holding".into()), 111).await.unwrap());
    let ready = result(f.op(consumer.clone(), GENERATION, json!({})).await);
    assert_eq!(locked(&ready)[DEPENDENCY], "1".repeat(32));
    assert_eq!(locked(&ready)[CRON_FLOW], "1".repeat(32));
    let applied = ack(&f, "holding").await;
    assert_eq!(applied["state"], "active");
    let expected = BTreeMap::from([
        (CRON_FLOW, OLD),
        (UPDATED, NEW),
        (ADDED, OLD),
        (DEPENDENCY, OLD),
    ]);
    assert_eq!(versions(&applied["closure"]), expected);
    let generations = f.store().catalog_install_generations().unwrap();
    assert_eq!(
        generations[0]
            .0
            .closure
            .iter()
            .find(|pin| pin.name == CRON_FLOW),
        Some(held)
    );
    assert_eq!(generations[0].1.held[CRON_FLOW], [CRON]);
    assert_eq!(generations[0].1.held[DEPENDENCY], [CRON]);
    assert_eq!(generations[0].1.incarnations[CRON_FLOW], "1".repeat(32));
    let checks = check_requests(&f.consumers.consumer);
    let checked = &checks.last().unwrap()["packages"];
    assert_eq!(versions(checked), expected);
    assert_eq!(
        checked
            .as_array()
            .unwrap()
            .iter()
            .find(|pin| pin["name"] == CRON_FLOW)
            .unwrap()["trust"],
        "trusted"
    );
    {
        let calls = f.consumers.consumer.calls.lock().unwrap();
        let (_, prefetch) = calls
            .iter()
            .find(|(method, params)| {
                method == "catalog_consumer.prefetch" && params["generation_id"] == "holding"
            })
            .unwrap();
        assert_eq!(versions(&prefetch["packages"]), expected);
    }
    assert!(!work
        .reconcile(|| panic!("a hold already applies"), 112)
        .await
        .unwrap());

    let mut statuses = Vec::new();
    let mut installed = Vec::new();
    let mut generations = Vec::new();
    let status = result(
        call(
            &f,
            &mut statuses,
            "holding",
            Principal::Direct,
            INSTALL_STATUS,
            json!({}),
        )
        .await,
    );
    assert_eq!(
        status["active"]["skipped"],
        json!([{
            "name":CRON_FLOW, "version":NEW, "reason":"capability_missing", "tokens":[CRON]
        }])
    );
    let inventory = result(
        call(
            &f,
            &mut installed,
            "holding",
            Principal::Direct,
            INSTALLED,
            json!({}),
        )
        .await,
    );
    let cron: Vec<_> = inventory["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["name"] == CRON_FLOW)
        .collect();
    assert_eq!(cron.len(), 2);
    assert_eq!(cron[0]["version"], OLD);
    assert_eq!(cron[0]["here"], "active");
    assert_eq!(cron[1]["version"], NEW);
    assert_eq!(cron[1]["here"], "skipped");
    assert!(cron[1].get("approval_here").is_none());
    let generation = result(
        call(
            &f,
            &mut generations,
            "holding",
            consumer.clone(),
            GENERATION,
            json!({}),
        )
        .await,
    );
    assert_eq!(versions(&generation["active"]["closure"]), expected);
    assert_eq!(locked(&generation)[DEPENDENCY], "1".repeat(32));
    assert_eq!(locked(&generation)[CRON_FLOW], "1".repeat(32));
    assert!(generation["active"].get("skipped").is_none());

    let inventory = result(f.op(Principal::Direct, INSTALLED, json!({})).await);
    let tokens = json!(["cap/basal.cron@1"]);
    assert_eq!(
        held_for(&inventory),
        BTreeMap::from([(CRON_FLOW, tokens.clone()), (DEPENDENCY, tokens)])
    );

    result(
        f.op(
            Principal::Direct,
            SET,
            json!({
                "request_key":"edit-while-holding","add":[],"remove":[ADDED]
            }),
        )
        .await,
    );
    let selection = f.store().catalog_install_selection().unwrap();
    assert_eq!(
        selection
            .closure
            .iter()
            .find(|pin| pin.name == CRON_FLOW)
            .unwrap()
            .version,
        NEW
    );
    // The active generation was made for the selection before this edit, so it
    // can't tell whether the release still stays.
    let inventory = result(f.op(Principal::Direct, INSTALLED, json!({})).await);
    assert_eq!(held_for(&inventory), BTreeMap::new());
    let edited = result(f.op(consumer.clone(), GENERATION, json!({})).await);
    assert_eq!(locked(&edited)[DEPENDENCY], "1".repeat(32));
    assert!(!locked(&edited).contains_key(ADDED));
    approve_local(&f, selection.closure);
    f.consumers
        .listed
        .lock()
        .unwrap()
        .push(basal_row("running"));
    assert!(work
        .reconcile(|| Ok("module-updated".into()), 113)
        .await
        .unwrap());
    assert_eq!(ack(&f, "module-updated").await["state"], "active");
    let status = result(
        call(
            &f,
            &mut statuses,
            "module-updated",
            Principal::Direct,
            INSTALL_STATUS,
            json!({}),
        )
        .await,
    );
    assert_eq!(status["active"]["skipped"], json!([]));
    let inventory = result(
        call(
            &f,
            &mut installed,
            "module-updated",
            Principal::Direct,
            INSTALLED,
            json!({}),
        )
        .await,
    );
    assert_eq!(
        here(&inventory),
        BTreeMap::from([(CRON_FLOW, json!("active")), (UPDATED, json!("active"))])
    );
    let generation = result(
        call(
            &f,
            &mut generations,
            "module-updated",
            consumer,
            GENERATION,
            json!({}),
        )
        .await,
    );
    assert_eq!(
        versions(&generation["active"]["closure"]),
        BTreeMap::from([(CRON_FLOW, NEW), (UPDATED, NEW)])
    );
    assert!(!locked(&generation).contains_key(DEPENDENCY));
    assert_eq!(locked(&generation)[CRON_FLOW], "2".repeat(32));
    assert!(!work
        .reconcile(|| panic!("the named version is active"), 114)
        .await
        .unwrap());

    published_file(SAMPLES, "held-install-status.json", statuses);
    published_file(SAMPLES, "held-installed.json", installed);
    published_file(SAMPLES, "held-install-generation.json", generations);
}

#[tokio::test]
async fn catalog_install_target_capability_missing_refuses_a_hold_without_its_archive() {
    let (f, _) = pending_hold().await;
    let old = f.store().catalog_install_generations().unwrap().remove(0).0;
    let held = old
        .closure
        .iter()
        .find(|pin| pin.name == CRON_FLOW)
        .unwrap();
    let archive = &held.source.catalog().unwrap().archive_sha256;
    let folder = entorhinal_core::catalog_blob::blob_root(f.store().store_folder());
    std::fs::remove_file(folder.join(archive)).unwrap();
    let error = f
        .tools
        .handler
        .install_work()
        .reconcile(|| panic!("missing held archive"), 111)
        .await
        .unwrap_err();
    assert_eq!(error.code, "blob_unknown");
    assert_eq!(f.store().catalog_install_generations().unwrap().len(), 1);
}

#[tokio::test]
async fn catalog_install_target_capability_missing_refuses_tombstoned_but_keeps_withdrawn_release()
{
    for (state, expected) in [
        ("tombstoned", Some("version_tombstoned")),
        ("withdrawn", None),
    ] {
        let (f, mut entries) = pending_hold().await;
        let mut status = entries[0]["status"]["record"].clone();
        status["state"] = json!(state);
        status["reason"] = json!("test retirement");
        status["sequence"] = json!(2);
        let key = if state == "tombstoned" {
            status["registry_key_id"] = json!("root-1");
            &vectors("status")["registry_keys"]["root-1"]
        } else {
            &vectors("statements")["keys"]["registry_status"][0]
        };
        entries[0]["status"] = signed(status, key);
        listing(&f.registry, CRON_FLOW, &entries);
        let after = f.store().catalog_feed_seq("@example").unwrap().unwrap();
        let next = after + 1;
        let mut row = entries[0]["status"].clone();
        row["feed_seq"] = json!(next);
        for (after, records) in [(after, vec![row]), (next, vec![])] {
            f.registry.serve(&format!("/v1/scopes/example/status?after={after}"), Reply::bytes(
                json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":next,"records":records}).to_string(),
            ));
        }
        let built = f
            .tools
            .handler
            .install_work()
            .reconcile(|| Ok("status-change".into()), 111)
            .await;
        if let Some(expected) = expected {
            assert_eq!(built.unwrap_err().code, expected);
            assert_eq!(f.store().catalog_install_generations().unwrap().len(), 1);
        } else {
            assert!(built.unwrap());
            let active = ack(&f, "status-change").await;
            assert_eq!(versions(&active["closure"])[CRON_FLOW], OLD);
        }
    }
}
