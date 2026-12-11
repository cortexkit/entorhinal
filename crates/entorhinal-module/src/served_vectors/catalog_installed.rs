use super::*;
use crate::catalog_installed::METHOD;
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_agent::{
    CatalogPin, CatalogSpec, CatalogTarget, PinWriteRequest, PreparedPackage, PreparedPlan,
};

const DIRECTORY: &str = "catalog-installed-v1";
const MERGED: &str = "agent_0000000000000005";
const PROJECT: &str = "pj-vector-served-project";
const OTHER_PROJECT: &str = "pj-vector-another-project";
const PACK: &str = "@example/memory";
const FLOW: &str = "@cortexkit/flow";

async fn with_agents(label: &str) -> Fixture {
    let fixture = Fixture::new(label).await;
    let source = fixture.snapshot();
    for (id, name) in [
        (ASSISTANT, "Canopy"),
        (NO_AVATAR, "Juniper"),
        (RETIRED, "Willow"),
        (MERGED, "Rowan"),
    ] {
        seed_agent(&source, id, name, None, false, false);
    }
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    fixture
}

fn pin(name: &str, version: &str, kind: Kind) -> CatalogPin {
    CatalogPin {
        name: name.into(),
        version: version.into(),
        kind,
        role: (kind == Kind::MemoryProfile)
            .then_some(entorhinal_catalog::record::MemoryRole::Project),
        manifest_sha256: "a".repeat(64),
        archive_sha256: "b".repeat(64),
        publisher_fingerprint: "c".repeat(64),
        root: true,
        range: Some(version.into()),
    }
}

fn set_pins(fixture: &Fixture, agent_id: &str, pins: Vec<CatalogPin>) {
    fixture
        .handler
        .with_store(|store| {
            store.with_principal("fixture").catalog_set_pins(
                PinWriteRequest {
                    agent_id: agent_id.into(),
                    pins,
                    request_key: None,
                },
                600,
            )
        })
        .unwrap();
}

fn set_project_pack(fixture: &Fixture, project: &str, pin: &CatalogPin) {
    fixture
        .handler
        .with_store(|store| {
            store.with_principal("fixture").set_project_pack_for_test(json!({
                "op":"project_pack.set", "project_id":project, "set_at_ms":600, "set_by":"fixture",
                "pack": {
                    "name": pin.name, "version": pin.version, "manifest_sha256": pin.manifest_sha256,
                    "archive_sha256": pin.archive_sha256, "publisher_fingerprint": pin.publisher_fingerprint
                }
            }))
        })
        .unwrap();
}

#[tokio::test]
async fn catalog_installed_records_match_published_files() {
    let empty = Fixture::empty(
        "catalog-installed-empty",
        Arc::new(Approve {
            summaries: Default::default(),
        }),
    );
    empty.settle_startup_jobs().await;
    let (record, reply) = empty.record(METHOD, json!({})).await;
    assert_eq!(reply, json!({"result":{"packages":[]}}));
    published_file(DIRECTORY, "empty.json", vec![record]);

    let mixed = with_agents("catalog-installed-mixed").await;
    let flow = pin(FLOW, "1.0.0", Kind::Flow);
    let pack = pin(PACK, "1.0.0", Kind::MemoryProfile);
    let flow_row = json!({"name":FLOW,"version":"1.0.0","kind":"flow",
        "publisher":{"scope":"@cortexkit"},"used_by":{"agents":[NO_AVATAR],"projects":[]}});
    let mut pack_row = json!({"name":PACK,"version":"1.0.0","kind":"memory-profile",
        "publisher":{"scope":"@example"},"used_by":{"agents":[],"projects":[PROJECT]}});

    set_pins(&mixed, NO_AVATAR, vec![flow.clone()]);
    assert_eq!(
        mixed.success(READER, METHOD, json!({})).await,
        json!({"packages":[flow_row]})
    );
    set_project_pack(&mixed, PROJECT, &pack);
    assert_eq!(
        mixed.success(READER, METHOD, json!({})).await,
        json!({"packages":[flow_row, pack_row]})
    );

    mixed.handler.seed_project(json!({"projectId":OTHER_PROJECT,"name":"Another project","roots":[],"workspaceId":"served-workspace"}), "direct").unwrap();
    set_project_pack(&mixed, OTHER_PROJECT, &pack);
    set_pins(&mixed, NO_AVATAR, vec![pack.clone(), flow]);
    set_pins(&mixed, ASSISTANT, vec![pack.clone()]);
    let retired_pin = pin("@example/retired", "1.0.0", Kind::Skill);
    set_pins(&mixed, RETIRED, vec![retired_pin.clone()]);
    set_pins(&mixed, MERGED, vec![pack]);
    mixed
        .success(
            CORE,
            "agent.dispose",
            json!({"agent_id":RETIRED,"request_key":"catalog-installed-retire"}),
        )
        .await;
    mixed.success(CORE, "agent.merge", json!({"agent_id":MERGED,"into_agent_id":ASSISTANT,"request_key":"catalog-installed-merge"})).await;
    // Verify that the terminal pins still exist, so the inventory must filter them.
    mixed
        .handler
        .with_store(|store| {
            assert_eq!(store.catalog_pins(RETIRED)?, vec![retired_pin]);
            assert_eq!(store.catalog_pins(MERGED)?.len(), 1);
            Ok(())
        })
        .unwrap();

    pack_row["used_by"] =
        json!({"agents":[ASSISTANT,NO_AVATAR],"projects":[OTHER_PROJECT,PROJECT]});
    let (record, reply) = mixed.record(METHOD, json!({})).await;
    assert_eq!(reply, json!({"result":{"packages":[flow_row,pack_row]}}));
    published_file(DIRECTORY, "mixed.json", vec![record]);

    if std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1") {
        let folder = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(DIRECTORY);
        let sums = ["empty.json", "mixed.json"]
            .map(|name| {
                let bytes = std::fs::read(folder.join(name)).unwrap();
                format!("{}  {name}\n", entorhinal_catalog::sha256_hex(bytes))
            })
            .concat();
        std::fs::write(folder.join("SHA256SUMS"), sums).unwrap();
    }
}

#[tokio::test]
async fn catalog_installed_uses_exact_certification_and_keeps_conflicting_kinds() {
    let fixture = with_agents("catalog-installed-publisher").await;
    let flow = pin(FLOW, "1.0.0", Kind::Flow);
    let store = fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    let plan = "plan:certified-flow";
    store
        .catalog_create_plan(
            plan,
            ASSISTANT,
            CatalogTarget::Agent(ASSISTANT.into()),
            "install",
            CatalogSpec {
                package: FLOW.into(),
                range: "1.0.0".into(),
            },
            500,
        )
        .unwrap();
    store
        .catalog_save_prepared(
            plan,
            ASSISTANT,
            &PreparedPlan {
                packages: vec![PreparedPackage {
                    pin: flow.clone(),
                    trust: "first_party".into(),
                    capabilities: vec![],
                    has_scripts: true,
                    root_certified: true,
                }],
                moves: json!({}),
                connect_ref: None,
                checks: vec![],
            },
        )
        .unwrap();
    store
        .catalog_plan_ready(plan, ASSISTANT, vec![flow.clone()], 550)
        .unwrap();
    store
        .catalog_approve_plan(plan, ASSISTANT, "generation:certified-flow", 580)
        .unwrap();
    assert_eq!(
        fixture.success(READER, METHOD, json!({})).await,
        json!({"packages":[]})
    );

    set_pins(&fixture, ASSISTANT, vec![flow.clone()]);
    let certified = json!({"scope":"@cortexkit","first_party":true});
    let unknown = json!({"scope":"@cortexkit"});
    assert_eq!(
        fixture.success(READER, METHOD, json!({})).await["packages"][0]["publisher"],
        certified
    );

    let same_version_pack = pin(FLOW, "1.0.0", Kind::MemoryProfile);
    let older_version_pack = pin(FLOW, "0.9.0", Kind::MemoryProfile);
    set_pins(&fixture, NO_AVATAR, vec![older_version_pack]);
    set_project_pack(&fixture, PROJECT, &same_version_pack);
    let packages = fixture.success(READER, METHOD, json!({})).await;
    assert_eq!(
        packages["packages"],
        json!([
            {"name":FLOW,"version":"0.9.0","kind":"memory-profile","publisher":unknown,
                "used_by":{"agents":[NO_AVATAR],"projects":[]}},
            {"name":FLOW,"version":"1.0.0","kind":"flow","publisher":certified,
                "used_by":{"agents":[ASSISTANT],"projects":[]}},
            {"name":FLOW,"version":"1.0.0","kind":"memory-profile","publisher":unknown,
                "used_by":{"agents":[],"projects":[PROJECT]}},
        ])
    );

    let mut different_archive = flow;
    different_archive.archive_sha256 = "d".repeat(64);
    set_pins(&fixture, NO_AVATAR, vec![different_archive]);
    let packages = fixture.success(READER, METHOD, json!({})).await;
    assert_eq!(packages["packages"][0]["publisher"], unknown);
    assert_eq!(
        packages["packages"][0]["used_by"]["agents"],
        json!([ASSISTANT, NO_AVATAR])
    );
}

#[tokio::test]
async fn catalog_installed_admits_any_principal_without_waiting_for_writer() {
    let fixture = Fixture::new("catalog-installed-admission").await;
    let before = fixture
        .handler
        .with_store(RegistryStore::generation)
        .unwrap();
    let route = (904, 1);
    let _writer = fixture.handler.writer.lock().await;
    for principal in [
        None,
        Some(Principal::Unverified),
        Some(Principal::Direct),
        Some(reserved("phone")),
    ] {
        fixture
            .handler
            .route_admissions()
            .insert(route, RouteAdmission::from_bind(principal, None));
        let reply = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            fixture.success(route, METHOD, json!({})),
        )
        .await
        .unwrap();
        assert_eq!(reply, json!({"packages":[]}));
    }
    assert_eq!(
        fixture
            .handler
            .with_store(RegistryStore::generation)
            .unwrap(),
        before
    );
    for bad in [json!({"scope":"@cortexkit"}), json!([]), Value::Null] {
        assert_eq!(
            refusal(fixture.outcome(route, METHOD, bad).await)["code"],
            "invalid_request"
        );
    }
}
