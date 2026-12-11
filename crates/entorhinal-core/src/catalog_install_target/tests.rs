use super::*;
use crate::agent::consent::{ConsentRequest, RequestIdentity, RequestState};
use crate::catalog_agent::{
    approve_saved_review, CatalogReviewApproval, ConsumerCheck, PreparedPackage,
};
use crate::mutations::tests::Fixture;
use crate::remote_apply::{RemoteEntry, ENVELOPE_VERSION};
use crate::shared_entry::{canonical_bytes, SharedState};
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};

#[path = "stamp_tests.rs"]
mod stamp_tests;

pub(crate) fn pin(name: &str) -> InstallPin {
    InstallPin {
        name: name.into(),
        version: "1.0.0".into(),
        kind: Kind::Plugin,
        role: None,
        source: crate::catalog_pin_source::PinSource::Catalog(
            crate::catalog_pin_source::CatalogDigests {
                manifest_sha256: "12".repeat(32),
                archive_sha256: "34".repeat(32),
                publisher_fingerprint: "56".repeat(32),
            },
        ),
        installed_by: InstalledBy::Person,
        card_id: None,
        set_at_ms: 100,
    }
}

pub(crate) fn selection(pins: Vec<InstallPin>) -> InstallSelection {
    InstallSelection {
        closure: pins.iter().map(InstallPin::exact_pin).collect(),
        pins,
        ..InstallSelection::default()
    }
}

fn request(store: &RegistryStore, selection: InstallSelection, key: &str) -> InstallPinRequest {
    let before = store.catalog_install_selection().unwrap();
    InstallPinRequest {
        request_key: key.into(),
        request_digest: "fixture".into(),
        base_pin_digest: before.digest().unwrap(),
        base_incarnation_digest: before.incarnation_digest(),
        confirmation_stamp: store
            .catalog_install_confirmation_stamp(&selection.closure)
            .unwrap(),
        selection,
    }
}

pub(crate) fn replace(store: &RegistryStore, selection: InstallSelection, key: &str) {
    store
        .with_principal("test")
        .catalog_set_install_pins(request(store, selection, key), 100)
        .unwrap();
}

fn apply(store: &RegistryStore, position: i64, id: &str, body: &Value, snapshot: bool) {
    store
        .apply_remote_entry(
            &RemoteEntry {
                position,
                entry_id: id.into(),
                author: "01".repeat(16),
                signer: "test".into(),
                key_id: "key".into(),
                envelope_version: ENVELOPE_VERSION,
                kind: if snapshot { "snapshot" } else { "change" }.into(),
                entry: canonical_bytes(body),
            },
            None,
        )
        .unwrap();
}

#[test]
fn catalog_install_target_refuses_local_65_byte_versions_without_writing() {
    let f = Fixture::new("install-version-length");
    let store = &f.store;
    let mut root = pin("@x/plugin");
    root.version = format!("1.0.0-{}", "a".repeat(58));
    replace(store, selection(vec![root.clone()]), "at-limit");
    let before = store.catalog_install_selection().unwrap();
    let revision = store.catalog_install_revision().unwrap();
    let journal_rows = || {
        store
            .read(|conn| {
                conn.query_row("SELECT count(*) FROM registry_journal", [], |r| {
                    r.get::<_, i64>(0)
                })
            })
            .unwrap()
    };
    let rows = journal_rows();

    let mut dependency = pin("@y/dep").exact_pin();
    dependency.root = false;
    dependency.range = None;
    dependency.version = format!("{}a", root.version);
    let mut long_dependency = selection(vec![root.clone()]);
    long_dependency.closure.push(dependency);
    root.version.push('a');
    for (key, next) in [
        ("long-root", selection(vec![root])),
        ("long-dependency", long_dependency),
    ] {
        let err = store
            .with_principal("test")
            .catalog_set_install_pins(request(store, next, key), 101)
            .expect_err(key);
        assert!(
            err.to_string().contains("version exceeds 64 bytes"),
            "{err}"
        );
        assert_eq!(store.catalog_install_selection().unwrap(), before);
        assert_eq!(store.catalog_install_revision().unwrap(), revision);
        assert_eq!(journal_rows(), rows);
        assert!(store
            .catalog_cached_install_request(key, "fixture")
            .unwrap()
            .is_none());
    }
}

#[test]
fn catalog_install_target_replays_a_legacy_65_byte_version() {
    let f = Fixture::new("legacy-install-version-length");
    let mut root = pin("@x/plugin");
    root.version = format!("1.0.0-{}", "a".repeat(59));
    let expected = selection(vec![root]);
    let body = json!({"op": SET_OP, "selection": expected});
    apply(&f.store, 1, "legacy-install-version", &body, false);
    assert_eq!(
        f.store.catalog_install_selection().unwrap().pins,
        expected.pins
    );
    f.store.rebuild().unwrap();
    assert_eq!(
        f.store.catalog_install_selection().unwrap().closure,
        expected.closure
    );
}

#[test]
fn catalog_install_target_status_protects_active_and_locked_packages_without_agent_pins() {
    let f = Fixture::new("install-status");
    let store = &f.store;
    let mut before = selection(vec![pin("@old/plugin")]);
    let mut flow = pin("@live/flow").exact_pin();
    flow.root = false;
    flow.range = None;
    flow.kind = Kind::Flow;
    let mut skill = flow.clone();
    skill.name = "@live/skill".into();
    skill.kind = Kind::Skill;
    before.closure = vec![flow.clone(), skill.clone(), before.closure.remove(0)];
    replace(store, before, "initial");
    let before = store.catalog_install_selection().unwrap();
    let detail = PreparedPlan {
        packages: before
            .closure
            .iter()
            .map(|pin| PreparedPackage {
                pin: pin.clone(),
                trust: "trusted".into(),
                capabilities: vec![],
                has_scripts: false,
                root_certified: true,
            })
            .collect(),
        checks: vec![],
        moves: Value::Null,
        connect_ref: None,
    };
    store
        .catalog_ready_install_generation(
            "active",
            (
                &before.digest().unwrap(),
                &before.incarnation_digest(),
                None,
            ),
            InstallGenerationGraph {
                dependency_of: BTreeMap::new(),
                requires: BTreeMap::new(),
            },
            &detail,
            BTreeSet::new(),
            100,
        )
        .unwrap();
    let mut next = selection(vec![pin("@new/plugin")]);
    let mut new_flow = flow.clone();
    new_flow.version = "2.0.0".into();
    next.closure.insert(0, new_flow.clone());
    replace(store, next, "lock-ahead");
    assert_eq!(
        store.catalog_pinned_scopes().unwrap(),
        ["@live", "@new", "@old"]
    );
    assert_eq!(
        store.catalog_live_flow_pins().unwrap(),
        vec![flow.clone(), new_flow]
    );
    store.catalog_sync_fast_lane(&[flow.clone()], 100).unwrap();
    assert_eq!(store.catalog_fast_scopes().unwrap(), ["@live"]);
    assert_eq!(
        store.catalog_next_freshness_deadline().unwrap(),
        Some(900_100)
    );
    store.catalog_advance_freshness(900_100).unwrap();
    assert_eq!(
        store
            .read(|conn| crate::catalog_freshness::stale_since(conn, &flow.name, &flow.version))
            .unwrap(),
        Some(900_100)
    );

    let write_status = |published: &str| {
        let canonical = json!({"name":skill.name,"version":skill.version,"state":"revoked","published_at":published,"compromise_from":"2026-03-01T00:00:00Z","reason":"test"});
        store.catalog_transaction(|tx| {
            tx.execute("INSERT OR REPLACE INTO catalog_status VALUES(?1,?2,NULL,1,'2026-04-01T00:00:00Z',?3,0,?4,'test')", params![skill.name, skill.version, published, canonical.to_string()]).map_err(store_error)?;
            apply_status_effects(tx).map_err(store_error)
        }).unwrap();
    };
    let revision = store.catalog_install_revision().unwrap();
    write_status("2026-02-01T00:00:00Z");
    assert_eq!(
        store.catalog_install_generations().unwrap()[0].0.state,
        "active"
    );
    assert_eq!(store.catalog_install_revision().unwrap(), revision);
    write_status("2026-03-01T00:00:00Z");
    assert_eq!(
        store.catalog_install_generations().unwrap()[0].0.state,
        "degraded"
    );
    assert!(store.catalog_install_revision().unwrap() > revision);
    assert_eq!(
        store.catalog_served_statuses().unwrap()[&(skill.name, skill.version)]["blocked"],
        true
    );
}

#[test]
fn catalog_install_target_migrates_legacy_entries_and_approvals_and_matches_fresh_join() {
    let f = Fixture::new("legacy-install-target-migration");
    let descriptor = StorageDescriptor {
        module_id: "entorhinal".into(),
        storage_namespace: "legacy-install-target-migration".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: format!("{}/store.db", f.dir("legacy")),
        },
    };
    let old = RegistryStore::open_with_migrations(&descriptor, &crate::MIGRATIONS[..47]).unwrap();
    let pin = pin("@example/legacy-plugin");
    let selection = selection(vec![pin.clone()]);
    let body = json!({"op": SET_OP, "selection": selection});
    let historical_digest = sha256_hex(jcs::to_string(&body["selection"]).unwrap());
    let offer = offer(&old, &pin, &prepared(&selection), "legacy-review");
    let (review_req, review) = offer.review.unwrap();
    let card_id = review.id.clone();
    old.apply_entry(SET_OP, &body.to_string(), "operator", None, |tx| {
        tx.execute("INSERT INTO catalog_install_pin VALUES(?1,?2,'plugin',NULL,?3,?4,?5,'person',NULL,100)",
            params![pin.name, pin.version, pin.source.catalog().unwrap().manifest_sha256, pin.source.catalog().unwrap().archive_sha256, pin.source.catalog().unwrap().publisher_fingerprint])?;
        tx.execute("INSERT INTO catalog_install_lock VALUES(?1,?2)", params![pin.name, json!(pin.exact_pin()).to_string()])?;
        tx.execute("INSERT INTO catalog_install_approval(pin_digest,card_id) VALUES(?1,?2),('superseded',NULL)", params![historical_digest, card_id])?;
        approve_saved_review(tx, &review_req, review, 101).map_err(|error| invalid(&error.to_string()))?;
        tx.execute("INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,install_pins) VALUES('v47','install','ready',?1,?2,100,?3)",
            params![json!(selection.closure).to_string(),historical_digest,json!({"pins":selection.pins,"dependency_of":{}}).to_string()])?;
        Ok(())
    }).unwrap();
    let old_snapshot = old
        .read(|conn| Ok(SharedState::capture(conn)?.snapshot(vec![])))
        .unwrap();
    drop(old);

    let migrated = RegistryStore::open(&descriptor).unwrap();
    let selection = migrated.catalog_install_selection().unwrap();
    assert_eq!(selection.incarnations[&pin.name], "legacy");
    assert!(migrated
        .catalog_install_has_local_approval(&pin.exact_pin())
        .unwrap());
    assert_eq!(
        migrated.catalog_pending_install_card().unwrap().as_deref(),
        Some(card_id.as_str())
    );
    assert!(migrated.catalog_install_generations().unwrap()[0]
        .1
        .incarnation_digest
        .is_none());
    let report = migrated.verify().unwrap();
    assert!(report.ok, "{report:?}");
    migrated.rebuild().unwrap();
    assert_eq!(migrated.catalog_install_selection().unwrap(), selection);
    assert_eq!(
        migrated.catalog_pending_install_card().unwrap().as_deref(),
        Some(card_id.as_str())
    );

    let join = Fixture::new("legacy-install-target-join");
    apply(&join.store, 1, "legacy-target-entry", &body, false);
    assert_eq!(join.store.catalog_install_selection().unwrap(), selection);
    assert!(!join
        .store
        .catalog_install_has_local_approval(&pin.exact_pin())
        .unwrap());
    assert!(join.store.catalog_pending_install_card().unwrap().is_none());
    assert!(join.store.verify().unwrap().ok);
    let join = Fixture::new("legacy-install-target-snapshot");
    apply(
        &join.store,
        1,
        "legacy-target-snapshot",
        &json!(old_snapshot),
        true,
    );
    assert_eq!(join.store.catalog_install_selection().unwrap(), selection);
    assert!(join.store.verify().unwrap().ok);
}

#[test]
fn catalog_install_target_approvals_record_only_the_packages_checked_on_this_computer() {
    let f = Fixture::new("install-target-approval-sources");
    let waiting = pin("@example/waiting");
    let approved = pin("@example/approved");
    replace(
        &f.store,
        selection(vec![approved.clone(), waiting.clone()]),
        "install",
    );
    let current = f.store.catalog_install_selection().unwrap();
    let digest = current.digest().unwrap();
    for source in [
        InstallApprovalSource::DesktopSkipped,
        InstallApprovalSource::HireAsk,
        InstallApprovalSource::FedPhone,
        InstallApprovalSource::NoQuestion,
        InstallApprovalSource::Default,
    ] {
        let write = InstallApprovalWrite {
            source,
            packages: current.closure.clone(),
            review: None,
            tool_request: None,
        };
        f.store
            .catalog_record_local_install_approval(&write, &digest, &Value::Null, 100)
            .unwrap();
        assert!(
            !f.store
                .catalog_install_has_local_approval(&waiting.exact_pin())
                .unwrap(),
            "{source:?} must not approve packages"
        );
    }
    let write = InstallApprovalWrite {
        source: InstallApprovalSource::CardWithComputerPresence,
        packages: vec![approved.exact_pin()],
        review: None,
        tool_request: None,
    };
    f.store
        .catalog_record_local_install_approval(&write, &digest, &Value::Null, 100)
        .unwrap();
    let certified = pin("@example/certified");
    replace(
        &f.store,
        selection(vec![approved.clone(), certified, waiting.clone()]),
        "certified-add",
    );
    assert!(f
        .store
        .catalog_install_has_local_approval(&approved.exact_pin())
        .unwrap());
    assert!(!f
        .store
        .catalog_install_has_local_approval(&waiting.exact_pin())
        .unwrap());
    let mut different_archive = approved.exact_pin();
    let PinSource::Catalog(d) = &mut different_archive.source else {
        unreachable!()
    };
    d.archive_sha256 = "78".repeat(32);
    assert!(!f
        .store
        .catalog_install_has_local_approval(&different_archive)
        .unwrap());
}

fn prepared(selection: &InstallSelection) -> PreparedPlan {
    PreparedPlan {
        packages: selection
            .closure
            .iter()
            .map(|pin| PreparedPackage {
                pin: pin.clone(),
                trust: "trusted".into(),
                capabilities: vec![],
                has_scripts: false,
                root_certified: true,
            })
            .collect(),
        moves: Value::Null,
        checks: vec![ConsumerCheck {
            module_id: "plexus".into(),
            kinds: vec![Kind::Plugin],
            card_section: "Plugin review".into(),
            card_facts: Some([("needs_access".into(), json!(true))].into_iter().collect()),
            picks: None,
            needs: vec![],
            display_name: Some("Service Connections".into()),
        }],
        connect_ref: None,
    }
}

fn offer(
    store: &RegistryStore,
    pin: &InstallPin,
    detail: &PreparedPlan,
    key: &str,
) -> InstallApprovalWrite {
    let mut request = ConsentRequest {
        identity: RequestIdentity {
            agent_id: "operator".into(),
            tool: SET_OP.into(),
            request_key: key.into(),
        },
        args_digest: key.into(),
        scope_ref: String::new(),
        scope_epoch: 0,
        created_at_ms: 100,
        elicitation_id: None,
        settlement: None,
        state: RequestState::Awaiting,
        outcome: None,
    };
    store
        .consent_transaction(|tx| tx.begin_request(&request))
        .unwrap();
    let review = store
        .catalog_prepare_review(&request, None, &pin.name, detail, 100, 1000)
        .unwrap();
    request.elicitation_id = Some(review.id.clone());
    InstallApprovalWrite {
        source: InstallApprovalSource::HireAsk,
        packages: vec![],
        tool_request: None,
        review: Some((
            request,
            CatalogReviewApproval {
                id: review.id,
                digest: review.digest,
                selections: None,
            },
        )),
    }
}

#[test]
fn catalog_install_target_pending_proof_serializes_until_error_activation_or_removal() {
    let f = Fixture::new("install-target-pending-proof");
    let first = pin("@example/first");
    let next = pin("@example/next");
    let target = selection(vec![first.clone(), next.clone()]);
    replace(&f.store, target.clone(), "install");
    let detail = prepared(&target);
    let one = offer(&f.store, &first, &detail, "first-review");
    let two = offer(&f.store, &next, &detail, "second-review");
    let one_id = &one.review.as_ref().unwrap().1.id;
    let two_id = &two.review.as_ref().unwrap().1.id;
    let target = f.store.catalog_install_selection().unwrap();
    let digest = target.digest().unwrap();
    let approve = |write| {
        f.store
            .catalog_record_local_install_approval(write, &digest, &json!({"noop":false}), 101)
    };
    approve(&one).unwrap();
    assert_eq!(
        f.store.catalog_pending_install_card().unwrap().as_ref(),
        Some(one_id)
    );
    assert_eq!(approve(&two).unwrap_err().code, "install_review_pending");
    let request = &two.review.as_ref().unwrap().0.identity;
    assert_eq!(
        f.store.consent_request(request).unwrap().unwrap().state,
        RequestState::Awaiting
    );
    f.store
        .catalog_set_install_error(Some("publisher_trust_required"), Some("other-card"))
        .unwrap();
    assert_eq!(
        f.store.catalog_pending_install_card().unwrap().as_ref(),
        Some(one_id)
    );
    f.store
        .catalog_set_install_error(Some("publisher_trust_required"), Some(one_id))
        .unwrap();
    assert_eq!(f.store.catalog_pending_install_card().unwrap(), None);

    approve(&two).unwrap();
    assert_eq!(
        f.store.catalog_pending_install_card().unwrap().as_ref(),
        Some(two_id)
    );
    let ready = f
        .store
        .catalog_ready_install_generation(
            "target-ready",
            (&digest, &target.incarnation_digest(), Some(two_id)),
            InstallGenerationGraph::default(),
            &detail,
            ["plexus".into()].into(),
            102,
        )
        .unwrap();
    assert_eq!(ready.state, "ready");
    assert_eq!(
        f.store.catalog_pending_install_card().unwrap().as_ref(),
        Some(two_id)
    );
    f.store
        .catalog_ack_install_generation("target-ready", "plexus", 103)
        .unwrap();
    assert_eq!(f.store.catalog_pending_install_card().unwrap(), None);

    let third = offer(&f.store, &first, &detail, "third-review");
    approve(&third).unwrap();
    replace(&f.store, selection(vec![next]), "remove-first-root");
    assert_eq!(f.store.catalog_pending_install_card().unwrap(), None);
}
