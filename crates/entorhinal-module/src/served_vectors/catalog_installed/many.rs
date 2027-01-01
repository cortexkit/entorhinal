use super::*;
use crate::catalog_blob::BlobStore;
use entorhinal_core::{
    catalog_agent::{PreparedPackage, PreparedPlan},
    catalog_install_target::InstallGenerationGraph,
};

fn name(index: usize) -> String {
    let scope = if index.is_multiple_of(2) {
        "example"
    } else {
        "orchard"
    };
    format!("@{scope}/package-{index:03}")
}

fn package(index: usize, blobs: &BlobStore) -> CatalogPin {
    let kinds = [
        Kind::Plugin,
        Kind::Flow,
        Kind::Persona,
        Kind::MemoryProfile,
        Kind::Ability,
        Kind::Skill,
        Kind::Role,
    ];
    let kind = kinds[index % kinds.len()];
    let role = (kind == Kind::MemoryProfile).then_some("project");
    let mut result = pin(&name(index), kind, role, index < 280);
    if kind == Kind::Flow || kind == Kind::MemoryProfile {
        let body = if kind == Kind::Flow {
            json!({"manifest":"flow.json","script":"flow.js"})
        } else {
            json!({"role":"project","serves":[]})
        };
        let files = if kind == Kind::Flow {
            json!([{"path":"flow.json","sha256":"a".repeat(64),"bytes":42},
                {"path":"flow.js","sha256":"b".repeat(64),"bytes":42}])
        } else {
            json!([])
        };
        let mut manifest = json!({"schema":"ck-package/v1", "name":result.name,
            "version":"1.0.0", "kind":kind, "summary":if index.is_multiple_of(3) {
                "A thoughtful, longer description of how this package supports a team working across projects and languages."
            } else { "Notes café" }, "license":"MIT", "source":"https://example.test/",
            "requires":{"capabilities":[],"packages":{}}, "files":files, "body":body});
        if index % 3 != 1 {
            manifest["title"] = json!(if index.is_multiple_of(3) {
                "A carefully named companion for long-running work"
            } else {
                "Jardin 🌿"
            });
        }
        let digest = blobs.publish(manifest.to_string().as_bytes()).unwrap();
        let entorhinal_core::catalog_pin_source::PinSource::Catalog(source) = &mut result.source
        else {
            unreachable!()
        };
        source.manifest_sha256 = digest;
    }
    result
}

#[tokio::test]
async fn catalog_installed_many_packages_vectors() {
    let mut fixture = Fixture::new("catalog-installed-many").await;
    fixture.handler.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(LocalBox)));
    let source = fixture.snapshot();
    seed_agent(&source, ASSISTANT, "Canopy", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let store = fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    let blobs = BlobStore::new(store.store_folder()).unwrap();
    let mut pins: Vec<_> = (0..300).map(|index| package(index, &blobs)).collect();
    pins.sort_by(|a, b| a.name.cmp(&b.name));
    readiness::select(&store, "many-selection", pins);
    let selection = store.catalog_install_selection().unwrap();
    for (index, (package, kind, id, owner)) in [
        (name(1), UserKind::Agent, ASSISTANT, "basal"),
        (name(3), UserKind::Project, PROJECT, "prefrontal"),
    ]
    .into_iter()
    .enumerate()
    {
        store
            .with_principal(owner)
            .catalog_report_uses(
                Request::Set {
                    owner: owner.into(),
                    incarnation: selection.incarnation(&package).into(),
                    package,
                    user: User {
                        kind,
                        id: id.into(),
                    },
                },
                &format!("many-use-{index}"),
                "fixture",
                WriteContext {
                    membership: Membership::Local(None),
                    claim: None,
                    incarnation: "local",
                },
                700,
            )
            .unwrap();
    }
    let mut requires = BTreeMap::new();
    requires.insert(name(0), (280..300).map(name).collect());
    requires.insert(name(1), vec![name(280)]);
    let packages = selection
        .closure
        .iter()
        .map(|pin| PreparedPackage {
            pin: pin.clone(),
            trust: "trusted".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        })
        .collect();
    store
        .catalog_ready_install_generation(
            "many-ready",
            (
                &selection.digest().unwrap(),
                &selection.incarnation_digest(),
                None,
            ),
            InstallGenerationGraph {
                requires,
                ..Default::default()
            },
            &PreparedPlan {
                packages,
                checks: vec![],
                moves: Value::Null,
                connect_ref: None,
                persona_review: None,
            },
            ["automations".into()].into_iter().collect(),
            700,
        )
        .unwrap();
    let failure = HandlerError {
        code: "consumer_unavailable".into(),
        message: "catalog consumer basal is unavailable".into(),
        detail: Some(json!({"module_id":"basal","reason":"NoReply"})),
    };
    assert!(
        fixture
            .handler
            .install_work()
            .record_build_failure(Some("consumer_unavailable".into()), Some(&failure))
            .await
    );
    let (record, reply) = fixture.record(METHOD, json!({})).await;
    let rows = reply["result"]["packages"].as_array().unwrap();
    assert_eq!(rows.len(), 300);
    for (kind, expected) in [
        ("plugin", 43),
        ("flow", 43),
        ("persona", 43),
        ("memory-profile", 43),
        ("ability", 43),
        ("skill", 43),
        ("role", 42),
    ] {
        assert_eq!(
            rows.iter().filter(|row| row["kind"] == kind).count(),
            expected,
            "{kind}"
        );
    }
    assert_eq!(rows.iter().filter(|row| row["pinned"] == true).count(), 300);
    assert_eq!(
        rows.iter()
            .filter(|row| row["here"] == "waiting" && row["waiting_for"] == json!(["automations"]))
            .count(),
        300
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row["approval_here"] == "needed")
            .count(),
        300
    );
    assert_eq!(
        rows.iter().filter(|row| row.get("title").is_some()).count(),
        57
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row["memory_profile"].get("summary").is_some())
            .count(),
        43
    );
    for scope in ["@example", "@orchard"] {
        assert_eq!(
            rows.iter()
                .filter(|row| row["publisher"]["scope"] == scope)
                .count(),
            150
        );
    }
    assert_eq!(
        reply["result"]["pending_error"],
        json!({"code":"consumer_unavailable","module_id":"basal"})
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row["used_by"]["agents"]
                .as_array()
                .is_some_and(|v| !v.is_empty()))
            .count(),
        1
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row["used_by"]["projects"]
                .as_array()
                .is_some_and(|v| !v.is_empty()))
            .count(),
        1
    );
    assert_eq!(
        rows.iter().filter(|row| row["selected"] == true).count(),
        280
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row["required_by"].as_array().is_some_and(|v| v.len() == 1))
            .count(),
        19
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row["required_by"].as_array().is_some_and(|v| v.len() == 2))
            .count(),
        1
    );
    published_file(DIRECTORY, "many-packages.json", vec![record]);
    write_sums();
}
