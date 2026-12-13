use super::*;
use crate::mutations::tests::Fixture;

pub(crate) fn agent(store: &RegistryStore) -> String {
    store
        .apply_entry("agent.cutover", "{}", "module", None, |_| Ok(()))
        .unwrap();
    let reply: Value = serde_json::from_slice(
        &store
            .agent_mutation(
                "agent.create",
                json!({"role":"assistant","name":"Ada","tag":"catalog","request_key":"agent"}),
                1,
            )
            .unwrap(),
    )
    .unwrap();
    reply["result"]["agent"]["agent_id"]
        .as_str()
        .unwrap()
        .into()
}
pub(crate) fn pin(name: &str, version: &str, root: bool) -> CatalogPin {
    CatalogPin {
        name: name.into(),
        version: version.into(),
        kind: Kind::Skill,
        role: None,
        source: crate::catalog_pin_source::PinSource::Catalog(
            crate::catalog_pin_source::CatalogDigests {
                manifest_sha256: "11".repeat(32),
                archive_sha256: "22".repeat(32),
                publisher_fingerprint: "33".repeat(32),
            },
        ),
        root,
        range: root.then(|| "^1".into()),
    }
}

#[test]
fn digest_golden_is_order_independent_and_root_sensitive() {
    let pins = vec![
        pin("@acme/b", "1.2.3", false),
        pin("@acme/a", "1.0.0", true),
    ];
    assert_eq!(
        pin_digest(&pins).unwrap(),
        "3e7243da8aea2df9130a8ad8ce76397c781278c0a90b21a6581d73ff3806583b"
    );
    let mut reversed = pins.clone();
    reversed.reverse();
    assert_eq!(pin_digest(&pins).unwrap(), pin_digest(&reversed).unwrap());
    reversed[0].range = Some("~1.0".into());
    assert_ne!(pin_digest(&pins).unwrap(), pin_digest(&reversed).unwrap());
}
#[test]
fn malformed_pins_are_refused() {
    let good = pin("@acme/a", "1.0.0", true);
    let mut cases = vec![vec![good.clone(), good.clone()]];
    for field in [
        "name",
        "version",
        "manifest",
        "archive",
        "publisher",
        "root",
        "range",
    ] {
        let mut bad = good.clone();
        match field {
            "name" => bad.name = "@ACME/a".into(),
            "version" => bad.version = "1".into(),
            "manifest" | "archive" | "publisher" => {
                let PinSource::Catalog(d) = &mut bad.source else {
                    unreachable!()
                };
                match field {
                    "manifest" => d.manifest_sha256 = "ff".into(),
                    "archive" => d.archive_sha256 = "GG".repeat(32),
                    _ => d.publisher_fingerprint = "00".into(),
                }
            }
            "root" => bad.root = false,
            _ => bad.range = Some("???".into()),
        }
        cases.push(vec![bad]);
    }
    for bad in cases {
        assert!(
            validate_pins(&bad).is_err(),
            "malformed pins accepted: {bad:?}"
        );
    }
}
fn status_news(
    store: &RegistryStore,
    state: &str,
    published: Option<&str>,
    compromise: Option<&str>,
    seq: u64,
) -> Result<(), CatalogWriteError> {
    use crate::catalog_trust::{CatalogStatus, TrustWrite};
    let canonical = json!({"name":"@acme/a","version":"1.0.0","state":state,"reason":"security notice","archive_sha256":"22".repeat(32),"published_at":published,"compromise_from":compromise}).to_string();
    store.catalog_trust_transaction("@acme", |r, _, _| {
        Ok((
            (),
            TrustWrite {
                statuses: vec![CatalogStatus {
                    name: "@acme/a".into(),
                    version: "1.0.0".into(),
                    registry_url: r.url.clone(),
                    sequence: seq,
                    changed_at: "2026-01-01T00:00:00Z".into(),
                    published_at: published.unwrap_or("").into(),
                    signer_index: 0,
                    canonical,
                    signature: "test".into(),
                    starter_proof: None,
                }],
                ..Default::default()
            },
        ))
    })
}
fn status_registry(store: &RegistryStore) {
    store
        .catalog_registry_add(
            "https://catalog.example",
            &["@acme".into()],
            false,
            &[entorhinal_catalog::registry::RegistryRoot {
                root_id: "root-test".into(),
                public_key: "11".repeat(32),
            }],
            1,
        )
        .unwrap();
}

fn prepare_install(
    store: &RegistryStore,
    id: &str,
    consumers: &[&str],
    time: i64,
) -> Result<CatalogGeneration, CatalogWriteError> {
    use crate::catalog_install_target::{tests, InstallGenerationGraph};
    let mut selection = store.catalog_install_selection().unwrap();
    if selection.closure.is_empty() {
        tests::replace(
            store,
            tests::selection(vec![tests::pin("@acme/a")]),
            "status-selection",
        );
        selection = store.catalog_install_selection().unwrap();
    }
    store.catalog_ready_install_generation(
        id,
        (
            &selection.digest().unwrap(),
            &selection.incarnation_digest(),
            None,
        ),
        InstallGenerationGraph::default(),
        &PreparedPlan {
            packages: selection
                .closure
                .into_iter()
                .map(|pin| PreparedPackage {
                    pin,
                    trust: "first_party".into(),
                    capabilities: vec![],
                    has_scripts: false,
                    root_certified: true,
                })
                .collect(),
            checks: vec![],
            moves: Value::Null,
            connect_ref: None,
            persona_review: None,
        },
        consumers.iter().map(|id| (*id).into()).collect(),
        time,
    )
}

fn install_generation(store: &RegistryStore, id: &str) -> CatalogGeneration {
    store
        .catalog_install_generations()
        .unwrap()
        .into_iter()
        .map(|(generation, _)| generation)
        .find(|generation| generation.generation_id == id)
        .unwrap()
}

#[test]
fn catalog_install_target_ack_retries_and_supersedes_one_active_generation() {
    let f = Fixture::new("install-target-ack-guards");
    let store = &f.store;
    assert_eq!(
        prepare_install(store, "first", &["owner", "peer"], 10)
            .unwrap()
            .state,
        "ready"
    );
    assert!(matches!(
        store.catalog_ack_install_generation("first", "foreign", 11),
        Err(CatalogWriteError::Refused("caller_forbidden"))
    ));
    assert_eq!(
        store
            .catalog_ack_install_generation("first", "owner", 11)
            .unwrap()
            .state,
        "ready"
    );
    assert_eq!(
        store
            .catalog_ack_install_generation("first", "owner", 12)
            .unwrap()
            .state,
        "ready"
    );
    let active = store
        .catalog_ack_install_generation("first", "peer", 13)
        .unwrap();
    assert_eq!(active.state, "active");
    assert_eq!(
        store
            .catalog_ack_install_generation("first", "peer", 14)
            .unwrap(),
        active
    );
    assert!(prepare_install(store, "first", &["owner", "peer"], 20).is_err());
    assert_eq!(
        prepare_install(store, "next", &["owner", "peer"], 20)
            .unwrap()
            .state,
        "ready"
    );
    store
        .catalog_ack_install_generation("next", "owner", 21)
        .unwrap();
    assert_eq!(
        store
            .catalog_ack_install_generation("next", "peer", 22)
            .unwrap()
            .state,
        "active"
    );
    assert!(matches!(
        store.catalog_ack_install_generation("first", "peer", 23),
        Err(CatalogWriteError::Refused("invalid_transition"))
    ));
}
#[test]
fn status_news_withdrawal_revocation_ready_and_active() {
    let f = Fixture::new("status-effects");
    status_registry(&f.store);
    prepare_install(&f.store, "g", &["owner"], 5).unwrap();
    status_news(&f.store, "withdrawn", Some("2026-01-01T00:00:00Z"), None, 1).unwrap();
    assert_eq!(
        f.store
            .catalog_pin_statuses(&[pin("@acme/a", "1.0.0", true)])
            .unwrap()[0]["state"],
        "withdrawn"
    );
    assert_eq!(
        f.store
            .catalog_ack_install_generation("g", "owner", 6)
            .unwrap()
            .state,
        "active"
    );
    prepare_install(&f.store, "ready", &["owner"], 6).unwrap();
    status_news(
        &f.store,
        "revoked",
        Some("2026-01-01T00:00:00Z"),
        Some("2026-01-01T00:00:00Z"),
        2,
    )
    .unwrap();
    let g = install_generation(&f.store, "g");
    assert_eq!(g.state, "degraded");
    assert_eq!(
        g.error.unwrap(),
        json!({"code":"pinned_revoked","name":"@acme/a","version":"1.0.0","reason":"security notice"})
    );
    assert_eq!(
        f.store
            .catalog_ack_install_generation("g", "owner", 7)
            .unwrap()
            .state,
        "degraded"
    );
    assert!(matches!(
        f.store.catalog_ack_install_generation("ready", "owner", 7),
        Err(CatalogWriteError::Refused("activation_blocked"))
    ));
    assert!(matches!(
        prepare_install(&f.store, "new", &["owner"], 8),
        Err(CatalogWriteError::Refused("activation_blocked"))
    ));
}
#[test]
fn status_news_revocation_time_and_tombstone() {
    for (published, compromise, blocked) in [
        (Some("2025-12-31T23:59:59Z"), "2026-01-01T00:00:00Z", false),
        (Some("2026-01-01T00:00:00Z"), "2026-01-01T00:00:00Z", true),
        (Some("2026-01-01T00:00:01Z"), "2026-01-01T00:00:00Z", true),
        (None, "2026-01-01T00:00:00Z", true),
    ] {
        let f = Fixture::new("status-timing");
        status_registry(&f.store);
        prepare_install(&f.store, "g", &[], 6).unwrap();
        status_news(&f.store, "revoked", published, Some(compromise), 1).unwrap();
        assert_eq!(
            install_generation(&f.store, "g").state,
            if blocked { "degraded" } else { "active" }
        );
    }
    let f = Fixture::new("status-tombstone");
    status_registry(&f.store);
    prepare_install(&f.store, "g", &[], 6).unwrap();
    status_news(
        &f.store,
        "tombstoned",
        Some("2025-01-01T00:00:00Z"),
        None,
        1,
    )
    .unwrap();
    assert_eq!(
        install_generation(&f.store, "g").error.unwrap()["code"],
        "pinned_tombstoned"
    );
}
#[test]
fn status_news_crash_rolls_back_status_and_effect() {
    let f = Fixture::new("status-atomic");
    status_registry(&f.store);
    prepare_install(&f.store, "g", &[], 6).unwrap();
    f.store.db.with_conn_fenced(|tx| tx.execute_batch("CREATE TRIGGER crash_effect BEFORE UPDATE ON catalog_generation BEGIN SELECT RAISE(ABORT,'crash before effect'); END;")).unwrap();
    assert!(status_news(
        &f.store,
        "revoked",
        Some("2026-01-01T00:00:00Z"),
        Some("2026-01-01T00:00:00Z"),
        1
    )
    .is_err());
    assert!(f
        .store
        .catalog_statuses("https://catalog.example")
        .unwrap()
        .is_empty());
    assert_eq!(install_generation(&f.store, "g").state, "active");
}
fn consumer_check(
    module: &str,
    display_name: Option<&str>,
    kinds: Vec<Kind>,
    section: &str,
) -> ConsumerCheck {
    ConsumerCheck {
        module_id: module.into(),
        kinds,
        card_section: section.into(),
        card_facts: None,
        picks: None,
        needs: Vec::new(),
        review_flow: None,
        display_name: display_name.map(str::to_owned),
    }
}

#[test]
fn catalog_facts_labels_use_plain_display_names() {
    let checks = vec![
        consumer_check(
            "basal",
            Some("Automations"),
            vec![Kind::Flow],
            "Flow section",
        ),
        consumer_check(
            "prefrontal",
            Some("Agent Coordination"),
            vec![Kind::Skill],
            "Skill section",
        ),
    ];
    assert_eq!(
        catalog_facts(&checks).unwrap(),
        json!([
            {"label": "Flows (Automations)", "value": "Flow section"},
            {"label": "Skills (Agent Coordination)", "value": "Skill section"},
        ])
    );
}

#[test]
fn catalog_facts_labels_fall_back_to_module_ids() {
    let checks = vec![
        consumer_check("zeta", None, vec![Kind::Skill], "Skill section"),
        consumer_check("blank", Some("  "), vec![Kind::Flow], "Flow section"),
    ];
    assert_eq!(
        catalog_facts(&checks).unwrap(),
        json!([
            {"label": "Flows (blank)", "value": "Flow section"},
            {"label": "Skills (zeta)", "value": "Skill section"},
        ])
    );
}
