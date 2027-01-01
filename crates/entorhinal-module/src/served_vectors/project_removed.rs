use super::*;
use crate::project_remove::REMOVED;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use subc_protocol::{scope::RemoteClaim, Principal};

const DIR: &str = "project-removed-v1";
const FORBIDDEN_MESSAGE: &str =
    "project.removed requires an unclaimed local operator or paired desktop or phone";

const README_MD: &str = r#"# `project.removed` served replies

A Fonso is your long-lived AI partner.

These files record real module handler replies for `project.removed {}`:

- `removed-list.json` returns `{result: {projects: [...]}}` with four removed
  projects and omits one still-live project. `pj-alpha` was renamed before
  removal, so its entry carries the last known name (`Alpha Renamed`) and the
  latest `removed_at_ms`. `pj-beta` and `pj-gamma` share the same `removed_at_ms`
  and appear in `project_id` ascending order: the list is ordered by
  `removed_at_ms` descending, then `project_id` ascending. `pj-legacy` has a
  historical invalid timestamp, so its reply omits `removed_at_ms`.
- `removed-empty.json` returns `{result: {projects: []}}` when no project has
  been removed on this computer.
- `removed-caller-forbidden.json` records the `caller_forbidden` refusal for a
  non-admitted module caller (`reserved:prefrontal`). Unscoped local `Direct`
  callers and unclaimed paired desktops or phones are admitted; other module
  principals, Fonso-scoped routes, and flow-scoped routes are refused.

The projection is machine-local and journal-derived. It does not travel in
`project.shared` entries and is rebuilt from the journal.

Regenerate and verify the replies, README and SHA256SUMS from the workspace root:

```sh
UPDATE_VECTORS=1 cargo test --workspace --all-targets --locked -- project_removed
cargo test --workspace --all-targets --locked -- project_removed
```

(`ENTO_WRITE_SERVED_VECTORS=1` also regenerates the files.)
"#;

fn bind(
    fixture: &Fixture,
    route: RouteKey,
    principal: Principal,
    scope: Option<&subc_protocol::scope::ScopeStamp>,
) {
    fixture
        .handler
        .route_admissions()
        .insert(route, RouteAdmission::from_bind(Some(principal), scope));
}

fn register(store: &RegistryStore, id: &str, name: &str, now: i64) {
    store
        .with_principal("direct")
        .register_at(
            entorhinal_core::RegisterRequest {
                project_id: Some(id.to_owned()),
                name: name.to_owned(),
                ..Default::default()
            },
            now,
        )
        .unwrap();
}

fn remove(store: &RegistryStore, id: &str, now: i64) {
    store
        .with_principal("direct")
        .remove_at(
            entorhinal_core::RemoveRequest {
                project_id: Some(id.to_owned()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
}

async fn empty_fixture(label: &str) -> Fixture {
    let fixture = Fixture::empty(
        label,
        Arc::new(Approve {
            summaries: std::sync::Mutex::new(Vec::new()),
        }),
    );
    fixture.settle_startup_jobs().await;
    fixture
}

async fn reply_bytes(fixture: &Fixture, route: RouteKey, params: Value) -> (Vec<u8>, Value) {
    match fixture.outcome(route, REMOVED, params).await {
        HandlerOutcome::Response(bytes) => {
            let value = serde_json::from_slice(&bytes).unwrap();
            (bytes, value)
        }
        other => panic!("expected project.removed response, got {}", refusal(other)),
    }
}

fn verify_or_write(files: BTreeMap<&str, Vec<u8>>) {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(DIR);
    let refresh = std::env::var("UPDATE_VECTORS").as_deref() == Ok("1")
        || std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1");
    if refresh {
        std::fs::create_dir_all(&root).unwrap();
    }

    let mut sums = String::new();
    for (name, bytes) in &files {
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes)));
        let path = root.join(name);
        if refresh {
            std::fs::write(&path, bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read(&path).unwrap(),
                *bytes,
                "{} differs from the real handler reply",
                path.display()
            );
        }
    }

    for (name, expected) in [
        ("SHA256SUMS", sums.as_bytes()),
        ("README.md", README_MD.as_bytes()),
    ] {
        let path = root.join(name);
        if refresh {
            std::fs::write(&path, expected).unwrap();
        } else {
            assert_eq!(
                std::fs::read(&path).unwrap(),
                expected,
                "{} is stale",
                path.display()
            );
        }
    }
}

#[test]
fn project_removed_manifest_declarations() {
    let manifest = serde_json::to_value(crate::manifest()).unwrap();
    let operations = manifest["provides"][0]["operations"].as_array().unwrap();
    let declared: Vec<_> = operations
        .iter()
        .filter(|op| op["name"] == REMOVED)
        .collect();
    assert_eq!(declared.len(), 1);
    assert_eq!(declared[0]["kind"], "query");
    assert_eq!(
        declared[0]["description"],
        "List previously removed projects with their last known names and removal times."
    );

    let phone = manifest["provider_declarations"]["callosum"]["phone_operations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["name"] == REMOVED)
        .expect("project.removed is declared for paired devices");
    assert_eq!(phone["audience"], json!(["app", "phone"]));
    assert_eq!(phone["title"], "List removed projects");
    assert_eq!(
        phone["description"],
        "List previously removed projects with their last known names and removal times."
    );
}

#[tokio::test]
async fn project_removed_served_vectors() {
    // Empty list before any removal.
    let empty = empty_fixture("project-removed-vector-empty").await;
    let (empty_bytes, empty_value) = reply_bytes(&empty, DIRECT, json!({})).await;
    assert_eq!(empty_value, json!({"result": {"projects": []}}));

    // Four removals: one renamed before removal, a timestamp tie broken by
    // project ID, and a historical sentinel. The live project stays out.
    let populated = empty_fixture("project-removed-vector-list").await;
    let store = populated
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    register(&store, "pj-alpha", "Alpha Original", 100);
    register(&store, "pj-alpha", "Alpha Renamed", 150);
    register(&store, "pj-beta", "Beta Removed", 200);
    register(&store, "pj-gamma", "Gamma Removed", 300);
    register(&store, "pj-live", "Still Live", 400);
    register(&store, "pj-legacy", "Legacy timestamp", 500);
    remove(&store, "pj-legacy", 0);
    remove(&store, "pj-beta", 1_700_000_002_000);
    remove(&store, "pj-gamma", 1_700_000_002_000);
    remove(&store, "pj-alpha", 1_700_000_003_000);
    let verified = store.verify().unwrap();
    assert!(verified.ok, "{verified:?}");

    let (list_bytes, list_value) = reply_bytes(&populated, DIRECT, json!({})).await;
    assert_eq!(
        list_value,
        json!({"result": {"projects": [
            {"project_id": "pj-alpha", "name": "Alpha Renamed", "removed_at_ms": 1_700_000_003_000_i64},
            {"project_id": "pj-beta", "name": "Beta Removed", "removed_at_ms": 1_700_000_002_000_i64},
            {"project_id": "pj-gamma", "name": "Gamma Removed", "removed_at_ms": 1_700_000_002_000_i64},
            {"project_id": "pj-legacy", "name": "Legacy timestamp"}
        ]}})
    );

    // Canonical refusal sample: a reserved module principal calls project.removed.
    let forbidden_outcome = populated.outcome(CORE, REMOVED, json!({})).await;
    let forbidden_value = refusal(forbidden_outcome);
    assert_eq!(forbidden_value["code"], "caller_forbidden");
    assert_eq!(forbidden_value["message"], FORBIDDEN_MESSAGE);
    let forbidden_bytes = serde_json::to_vec(&forbidden_value).unwrap();

    verify_or_write(BTreeMap::from([
        ("removed-caller-forbidden.json", forbidden_bytes),
        ("removed-empty.json", empty_bytes),
        ("removed-list.json", list_bytes),
    ]));
}

#[tokio::test]
async fn project_removed_live_local_write_uses_wall_clock_milliseconds() {
    let mut fixture = empty_fixture("project-removed-local-wall-clock").await;
    fixture.handler.clock = crate::unix_millis;
    let store = fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    register(&store, "pj-local", "Local project", 700);
    let plan = fixture
        .success(
            DIRECT,
            crate::project_remove::PROJECT_PREVIEW,
            json!({"project_id":"pj-local"}),
        )
        .await;
    let before = crate::unix_millis();
    fixture.success(DIRECT, crate::project_remove::PROJECT, json!({
        "project_id":"pj-local","request_key":"remove-local","plan_digest":plan["plan_digest"]
    })).await;
    let after = crate::unix_millis();
    let (_, reply) = reply_bytes(&fixture, DIRECT, json!({})).await;
    let removed = &reply["result"]["projects"][0];
    assert_eq!(removed["project_id"], "pj-local");
    let time = removed["removed_at_ms"].as_i64().unwrap();
    assert!(
        (before..=after).contains(&time),
        "expected a wall-clock removal time, got {time}"
    );
}

#[tokio::test]
async fn project_removed_remote_apply_records_wall_clock_milliseconds() {
    use entorhinal_core::remote_apply::{RemoteEntry, ENVELOPE_VERSION};

    let fixture = empty_fixture("project-removed-remote-wall-clock").await;
    let store = fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    store
        .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled', hub_log_base=0",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let apply = |position, project: Value| {
        store
            .apply_remote_entry(
                &RemoteEntry {
                    position,
                    entry_id: format!("{position:032x}"),
                    author: "11".repeat(16),
                    signer: "test-signer".into(),
                    key_id: "test-key".into(),
                    envelope_version: ENVELOPE_VERSION,
                    kind: "change".into(),
                    entry: serde_json::to_vec(&json!({
                        "op":"project.shared", "tables":{"project":project}
                    }))
                    .unwrap(),
                },
                None,
            )
            .unwrap();
    };
    apply(
        1,
        json!({"upsert":[{
        "project_id":"pj-remote", "name":"Remote project", "implicit":0,
        "seed_identity":null, "created_at":700, "updated_at":700, "domain":null
    }], "delete":[]}),
    );
    let before = crate::unix_millis();
    apply(
        2,
        json!({"upsert":[], "delete":[{"project_id":"pj-remote"}]}),
    );
    let after = crate::unix_millis();

    let (_, reply) = reply_bytes(&fixture, DIRECT, json!({})).await;
    let removed = &reply["result"]["projects"][0];
    assert_eq!(removed["project_id"], "pj-remote");
    let time = removed["removed_at_ms"].as_i64().unwrap();
    assert!(
        (before..=after).contains(&time),
        "expected a wall-clock removal time, got {time}"
    );
}

#[tokio::test]
async fn project_removed_admission_and_params() {
    let fixture = empty_fixture("project-removed-admission").await;
    let app_route: RouteKey = (971, 1);
    let phone_route: RouteKey = (972, 1);
    let other_module: RouteKey = (973, 1);
    let fonso_scoped: RouteKey = (974, 1);
    let direct_scoped: RouteKey = (975, 1);
    let flow_scoped: RouteKey = (976, 1);
    let unpaired_callosum: RouteKey = (977, 1);
    let claimed_phone: RouteKey = (978, 1);
    let flow_phone: RouteKey = (979, 1);
    let reserved_other: RouteKey = (980, 1);

    bind(
        &fixture,
        app_route,
        reserved("callosum"),
        Some(&crate::tests::app_stamp()),
    );
    bind(
        &fixture,
        phone_route,
        reserved("callosum"),
        Some(&crate::tests::phone_stamp(None)),
    );
    bind(&fixture, other_module, reserved("some-other-module"), None);
    bind(
        &fixture,
        fonso_scoped,
        reserved("prefrontal"),
        Some(&crate::tests::flow_stamp(None)),
    );
    bind(
        &fixture,
        direct_scoped,
        Principal::Direct,
        Some(&crate::tests::flow_stamp(None)),
    );
    bind(
        &fixture,
        flow_scoped,
        reserved("prefrontal"),
        Some(&crate::tests::flow_stamp(Some("flow-removed"))),
    );
    bind(&fixture, unpaired_callosum, reserved("callosum"), None);
    bind(
        &fixture,
        claimed_phone,
        reserved("callosum"),
        Some(&crate::tests::phone_stamp(Some(RemoteClaim::agent(HEAD)))),
    );
    let mut phone_flow = crate::tests::app_stamp();
    phone_flow.attributes.flow_id = Some("device-flow".to_owned());
    bind(
        &fixture,
        flow_phone,
        reserved("callosum"),
        Some(&phone_flow),
    );
    bind(&fixture, reserved_other, reserved("other"), None);

    for route in [DIRECT, app_route, phone_route] {
        let (_, value) = reply_bytes(&fixture, route, json!({})).await;
        assert_eq!(value, json!({"result": {"projects": []}}));
        for params in [json!({"limit": 5}), json!({"unexpected": true})] {
            let outcome = fixture.outcome(route, REMOVED, params).await;
            assert_eq!(
                refusal(outcome)["code"],
                "invalid_params",
                "unknown params must be refused on route {route:?}"
            );
        }
    }

    for route in [
        CORE,
        other_module,
        reserved_other,
        fonso_scoped,
        direct_scoped,
        flow_scoped,
        unpaired_callosum,
        claimed_phone,
        flow_phone,
    ] {
        let outcome = fixture.outcome(route, REMOVED, json!({})).await;
        let refused = refusal(outcome);
        assert_eq!(refused["code"], "caller_forbidden", "route {route:?}");
        assert_eq!(refused["message"], FORBIDDEN_MESSAGE, "route {route:?}");
    }

    // Flow-scoped routes must report caller_forbidden from project.removed
    // admission, not the flow-write refusal or generic query admission.
    let flow_error = fixture.handler.admit(REMOVED, flow_scoped).unwrap_err();
    assert_eq!(flow_error.code, "caller_forbidden");
}
