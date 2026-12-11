use super::*;
use entorhinal_core::{catalog_install_target::InstalledBy, catalog_use::Membership};

#[tokio::test]
async fn catalog_cutover_reconciles_verified_pack_and_keeps_conflicting_legacy_rows() {
    let mut f = Fixture::new("catalog-cutover-reconcile").await;
    let fake = FakeRegistry::start().await;
    let store = cortexkit::trust_fixture(&mut f, &fake);
    let mut swe = manifest(SWE, "project");
    swe["requires"]["packages"][BASE] = json!("=1.2.0");
    swe["body"]["extends"] = json!(BASE);
    let pack = cortexkit::serve_cortexkit_pack_versions(&fake, SWE, &swe, ["1.2.0", "1.1.0"]);
    cortexkit::serve_cortexkit_pack_versions(
        &fake,
        BASE,
        &manifest(BASE, "base"),
        ["1.2.0", "1.1.0"],
    );
    let domain = "@cortexkit/domain-software";
    cortexkit::domain(&f, PROJECT, domain).await;
    cortexkit::vector_reply(&fake, "two_domains");
    cortexkit::poll(&f, &store).await.unwrap();
    let verified = f
        .handler
        .resolve_project_pack(SWE, Some("1.2.0"))
        .await
        .unwrap();
    assert_eq!(json!(verified), pack);
    let set = |project: &str, pack: Value| {
        store.with_principal("test").set_project_pack_for_test(json!({
            "op":"project_pack.set","project_id":project,"pack":pack,"set_at_ms":700,"set_by":"direct",
        })).unwrap();
    };
    set(PROJECT, pack.clone());

    for (project, name, version) in [
        ("pj-legacy-conflict-one", "@cortexkit/conflict", "1.0.0"),
        ("pj-legacy-conflict-two", "@cortexkit/conflict", "2.0.0"),
        ("pj-legacy-unavailable", "@cortexkit/unavailable", "1.0.0"),
    ] {
        f.handler.seed_project(json!({"projectId":project,"name":project,"roots":[],"workspaceId":"served-workspace"}),"direct").unwrap();
        let mut legacy = pack.clone();
        legacy["name"] = json!(name);
        legacy["version"] = json!(version);
        legacy["manifest_sha256"] = json!("a".repeat(64));
        legacy["archive_sha256"] = json!("b".repeat(64));
        set(project, legacy);
    }
    // The operator's assignment is an exact version, not a range that can
    // drift when a newer release appears while the reconcile is held back.
    let list = format!("/v1/packages/{}", &SWE[1..]);
    let original = fake.replies.lock().unwrap()[&list].clone();
    cortexkit::serve_cortexkit_pack_versions(&fake, SWE, &swe, ["1.3.0", "1.1.0"]);
    let mut latest: Value =
        serde_json::from_slice(&fake.replies.lock().unwrap()[&list].body).unwrap();
    let old: Value = serde_json::from_slice(&original.body).unwrap();
    latest["versions"]
        .as_array_mut()
        .unwrap()
        .push(old["versions"][0].clone());
    fake.serve(
        &list,
        crate::fake_registry::Reply::bytes(latest.to_string()),
    );

    assert_eq!(store.catalog_legacy_pack_count().unwrap(), 4);
    assert!(store.verify().unwrap().ok);
    let work = f.handler.kind_default_work();
    work.reconcile(tokio::time::Instant::now() + Duration::from_secs(30))
        .await
        .unwrap();
    let selection = store.catalog_install_selection().unwrap();
    assert_eq!(selection.pins.len(), 1);
    assert_eq!(selection.pins[0].installed_by, InstalledBy::Person);
    assert_eq!(
        selection
            .closure
            .iter()
            .map(|pin| (pin.name.as_str(), pin.version.as_str()))
            .collect::<Vec<_>>(),
        [(BASE, "1.2.0"), (SWE, "1.2.0")]
    );
    assert_eq!(
        store.project_pack_identity(PROJECT).unwrap().as_ref(),
        Some(&verified)
    );
    assert_eq!(store.catalog_legacy_pack_count().unwrap(), 3);
    assert_eq!(f.handler.health.catalog.report()["catalogLegacyPacks"], 3);
    assert_eq!(
        store.catalog_used_by(SWE, Membership::Local(None)).unwrap()["users"],
        json!([
            {"user":{"kind":"kind","id":domain},"owner":"entorhinal","detach":"refuse"},
            {"user":{"kind":"project","id":PROJECT},"owner":"entorhinal","detach":"auto"},
        ])
    );
    let before = store.generation().unwrap();
    work.reconcile(tokio::time::Instant::now() + Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(store.generation().unwrap(), before);
    let report = store.verify().unwrap();
    assert!(report.ok, "{report:?}");
}
