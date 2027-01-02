use super::*;
use crate::agent::consent::{ConsentRequest, GrantContainer, RequestIdentity, RequestState};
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

#[test]
fn catalog_add_default_install_pin_only_lifts_compatible_dependencies() {
    let f = Fixture::new("signed-default-compatible-dependency");
    let store = &f.store;
    let mut starter = pin("@cortexkit/plugin-starter");
    starter.installed_by = InstalledBy::Default;
    let entry = entorhinal_catalog::defaults::InstallEntry {
        name: starter.name.clone(),
        version: starter.version.clone(),
    };
    let mut before = selection(vec![pin("@cortexkit/plugin-held")]);
    let mut dependency = pin("@cortexkit/plugin-shared").exact_pin();
    dependency.version = "1.1.0".into();
    dependency.root = false;
    dependency.range = None;
    before.closure.push(dependency);
    replace(store, before, "initial-install");
    let before = store.catalog_install_selection().unwrap();

    // The catalog has already verified the signed list and the status.
    let registry = "https://catalog.test";
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO catalog_registry VALUES(?1,1,1,'test')",
                [registry],
            )?;
            tx.execute(
                "INSERT INTO catalog_scope_map VALUES('@cortexkit',?1)",
                [registry],
            )?;
            tx.execute(
                "INSERT INTO catalog_defaults VALUES(?1,1,?2,'test',NULL)",
                params![
                    registry,
                    json!({"defaults":{},"install":[entry]}).to_string()
                ],
            )?;
            tx.execute(
                "INSERT INTO catalog_status VALUES(?1,?2,?3,1,'then','then',0,?4,'test')",
                params![
                    entry.name,
                    entry.version,
                    registry,
                    json!({"state":"available"}).to_string()
                ],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.pending_default_installs().unwrap(),
        vec![entry.clone()]
    );

    let mut next = before.clone();
    next.closure.push(starter.exact_pin());
    next.pins.push(starter);
    let dependency = next.closure.iter().position(|pin| !pin.root).unwrap();
    next.closure[dependency].version = "1.2.0".into();
    if let PinSource::Catalog(source) = &mut next.closure[dependency].source {
        source.archive_sha256 = "78".repeat(32);
    }
    let attempt = |selection, key| {
        store
            .with_principal("test")
            .catalog_add_default_install_pin(request(store, selection, key), entry.clone(), 200)
    };
    let refused = |selection, key| {
        let error = attempt(selection, key).unwrap_err();
        assert!(
            matches!(&error, RegistryError::Domain {code, ..} if code == "operator_approval_stale"),
            "{key}: {error:?}"
        );
        assert_eq!(
            store.catalog_install_selection().unwrap().closure,
            before.closure
        );
    };
    for (key, version) in [
        ("downgrade", "1.0.0"),
        ("major-upgrade", "2.0.0"),
        ("same-version-swap", "1.1.0"),
    ] {
        let mut candidate = next.clone();
        candidate.closure[dependency].version = version.into();
        refused(candidate, key);
    }
    let mut publisher_change = next.clone();
    if let PinSource::Catalog(source) = &mut publisher_change.closure[dependency].source {
        source.publisher_fingerprint = "90".repeat(32);
    }
    refused(publisher_change, "publisher-change");
    let mut kind_change = next.clone();
    kind_change.closure[dependency].kind = Kind::Skill;
    refused(kind_change, "kind-change");
    let mut removal = next.clone();
    removal.closure.remove(dependency);
    refused(removal, "remove-dependency");
    let mut root_metadata = next.clone();
    root_metadata.pins[0].set_at_ms += 1;
    refused(root_metadata, "edit-root-pin");
    let mut root_release = next.clone();
    let held = root_release
        .closure
        .iter_mut()
        .find(|pin| pin.name == before.pins[0].name)
        .unwrap();
    held.version = "1.1.0".into();
    held.range = Some("=1.1.0".into());
    refused(root_release, "edit-root-closure");

    let reply: Value =
        serde_json::from_slice(&attempt(next, "compatible-upgrade").unwrap()).unwrap();
    assert_eq!(reply["result"]["noop"], false, "{reply:?}");
    let installed = store.catalog_install_selection().unwrap();
    assert!(installed.pins.contains(&before.pins[0]));
    assert!(installed
        .pins
        .iter()
        .any(|pin| pin.name == entry.name && pin.installed_by == InstalledBy::Default));
    assert!(installed
        .closure
        .iter()
        .any(|pin| !pin.root && pin.name == "@cortexkit/plugin-shared" && pin.version == "1.2.0"));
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

fn saved_review(store: &RegistryStore) -> crate::catalog_review_v2::StoredReview {
    let review = crate::catalog_review_v2::StoredReview {
        id: "local-review".into(),
        digest: "review-digest".into(),
        change_digest: "change".into(),
        requested_by: None,
        hire_key: None,
        args_digest: None,
        body: json!({}),
        internal: json!({}),
        created_at_ms: 100,
        expires_at_ms: 200,
        replaced_by: None,
    };
    store
        .catalog_review_v2_save(&review, None, None, || 100)
        .unwrap();
    review
}

#[test]
fn catalog_review_v2_checks_expiry_at_the_local_write() {
    use crate::catalog_review_v2::ReviewFence;
    let f = Fixture::new("install-review-transaction-expiry");
    let store = &f.store;
    let review = saved_review(store);
    let fence = ReviewFence {
        id: review.id,
        digest: review.digest,
        attempt_key: None,
        grant_ids: vec![],
    };
    let edit = request(store, selection(vec![pin("@x/plugin")]), "local-write");
    let seq = store.generation().unwrap();
    let error = store
        .with_principal("test")
        .catalog_set_install_pins_fenced(edit, None, None, 100, Some((&fence, || 200)))
        .unwrap_err();
    assert!(matches!(error, RegistryError::Domain {code, ..} if code == "review_expired"));
    assert!(store.catalog_install_selection().unwrap().pins.is_empty());
    assert_eq!(store.generation().unwrap(), seq);
}

#[test]
fn catalog_review_v2_hub_authorization_is_fenced_at_first_send() {
    use crate::{
        catalog_review_v2::{ReviewAttempt, ReviewFence},
        hub_store::{HubAttemptOutcome, HubAttemptSend, HubAttemptWrite},
        HubContinuation,
    };
    let f = Fixture::new("install-review-hub-send-expiry");
    let store = &f.store;
    let review = saved_review(store);
    let mut local =
        HubContinuation::prepare(store, "entry", 100, json!({}), None, None, None).unwrap();
    local.review_fence = Some(ReviewFence {
        id: review.id.clone(),
        digest: review.digest.clone(),
        attempt_key: None,
        grant_ids: vec![],
    });
    let write = HubAttemptWrite {
        request_key: "hub-writing-review".into(),
        params_digest: "approved-edit".into(),
        key: "log".into(),
        expected: 0,
        value: vec![],
        step: "local:catalog.install_target_set".into(),
    };
    let send = HubAttemptSend {
        op_id: "entry".into(),
        sent_at_ms: 10,
        process: "test".into(),
    };
    let error = store
        .persist_hub_attempt_with_local_at(&write, &send, None, Some(&local), || 200)
        .unwrap_err();
    assert!(matches!(error, RegistryError::Domain {code, ..} if code == "review_expired"));
    assert!(store.hub_attempt(&write.request_key).unwrap().is_none());
    let attempt = ReviewAttempt {
        request_key: "applying-review".into(),
        review_id: review.id.clone(),
        review_digest: review.digest.clone(),
        binding_digest: "binding".into(),
        state: "pending".into(),
        code: None,
        reply: None,
        created_at_ms: 125,
        updated_at_ms: 125,
    };
    store.catalog_review_v2_bind(&attempt, 125).unwrap();
    local.review_fence.as_mut().unwrap().attempt_key = Some(attempt.request_key.clone());
    assert!(store
        .persist_hub_attempt_with_local_at(&write, &send, None, Some(&local), || 150)
        .unwrap());
    let continuation = store
        .hub_install_continuation(&write.request_key)
        .unwrap()
        .unwrap();
    assert_eq!(continuation.review_fence, local.review_fence);
    let mut replacement = review.clone();
    replacement.id = "another-review".into();
    let error = store
        .catalog_review_v2_save(
            &replacement,
            Some(&review.id),
            Some(&attempt.request_key),
            || 150,
        )
        .unwrap_err();
    assert!(matches!(error, RegistryError::Domain {code, ..} if code == "review_applying"));
    let outcome = HubAttemptOutcome {
        op_id: send.op_id,
        recorded_at_ms: 151,
        value: json!({"status":"refused","code":"test_refusal","message":"not accepted"}),
    };
    assert!(store.record_hub_attempt_outcome(&write, &outcome).unwrap());
    let attempt = store
        .catalog_review_v2_attempt(&attempt.request_key, 151)
        .unwrap()
        .unwrap();
    assert_eq!(attempt.state, "refused");
    assert_eq!(attempt.code.as_deref(), Some("test_refusal"));
    store
        .catalog_review_v2_save(&replacement, Some(&review.id), None, || 151)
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
        persona_review: None,
    };
    store
        .catalog_ready_install_generation(
            "active",
            (
                &before.digest().unwrap(),
                &before.incarnation_digest(),
                None,
            ),
            InstallGenerationGraph::default(),
            &detail,
            BTreeSet::new(),
            100,
        )
        .unwrap();
    assert_eq!(
        store.catalog_install_generations().unwrap()[0].1.consumers,
        Some(BTreeSet::new())
    );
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
            review_flow: None,
            display_name: Some("Service Connections".into()),
        }],
        connect_ref: None,
        persona_review: None,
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
                grant_containers: vec![],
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

#[test]
fn catalog_review_approval_keeps_its_signed_grant_containers() {
    let container = |grant_id: &str, text: &str| GrantContainer {
        grant_id: grant_id.into(),
        section: Some("notes".into()),
        container_b64url: text.into(),
    };
    let f = Fixture::new("install-review-grant-containers");
    let pin = pin("@example/first");
    let target = selection(vec![pin.clone()]);
    replace(&f.store, target.clone(), "install");
    let mut write = offer(&f.store, &pin, &prepared(&target), "review");
    let approval = &mut write.review.as_mut().unwrap().1;
    // An approval saved before permissions existed has no such member.
    assert!(json!(approval).get("grant_containers").is_none());
    let old: CatalogReviewApproval = serde_json::from_value(json!(approval)).unwrap();
    assert!(old.grant_containers.is_empty());
    let signed = [container("a", "phone"), container("b", "phone")];
    approval.grant_containers = signed.to_vec();
    let id = approval.id.clone();
    let saved = || {
        let card = f.store.catalog_install_card(&id).unwrap().unwrap();
        card.settlement.map(|answer| answer.grant_containers)
    };
    let update = |containers: &[GrantContainer]| {
        f.store
            .update_catalog_approval_grant_containers(&id, containers)
            .map_err(|error| match error {
                RegistryError::Domain { code, .. } => code,
                other => panic!("{other}"),
            })
    };
    assert_eq!(update(&signed).unwrap_err(), "consent_lost");
    let digest = f
        .store
        .catalog_install_selection()
        .unwrap()
        .digest()
        .unwrap();
    f.store
        .catalog_record_local_install_approval(&write, &digest, &json!({"noop":true}), 101)
        .unwrap();
    assert_eq!(saved().unwrap(), signed);
    let unpublished = || f.store.catalog_approval_unpublished_grants(&id).unwrap();
    assert_eq!(unpublished(), signed);

    let winning = [container("a", "desktop"), container("b", "phone")];
    update(&winning).unwrap();
    assert_eq!(saved().unwrap(), winning);
    assert!(unpublished().is_empty());
    for other in [
        vec![],
        vec![container("a", "x")],
        vec![container("a", "x"), container("c", "x")],
    ] {
        assert_eq!(update(&other).unwrap_err(), "grant_containers_mismatch");
    }
    assert_eq!(saved().unwrap(), winning);
}

fn pending(store: &RegistryStore) -> Option<String> {
    store.catalog_pending_install_card().unwrap()
}

fn approve(store: &RegistryStore, pin: &InstallPin, key: &str) -> Result<String, String> {
    let current = store.catalog_install_selection().unwrap();
    let write = offer(store, pin, &prepared(&current), key);
    store
        .catalog_record_local_install_approval(
            &write,
            &current.digest().unwrap(),
            &json!({"noop":true}),
            101,
        )
        .map(|()| write.review.unwrap().1.id)
        .map_err(|error| error.code)
}

/// Builds a generation for the current selection that waits for plexus.
fn ready(store: &RegistryStore, id: &str, skipped: &[&InstallPin]) {
    let current = store.catalog_install_selection().unwrap();
    let mut detail = prepared(&current);
    detail
        .packages
        .retain(|package| skipped.iter().all(|pin| pin.name != package.pin.name));
    let graph = InstallGenerationGraph {
        skipped: skipped
            .iter()
            .map(|pin| {
                let skip = SkippedInstallPackage {
                    version: pin.version.clone(),
                    reason: InstallSkipReason::NoConsumer,
                };
                (pin.name.clone(), skip)
            })
            .collect(),
        ..InstallGenerationGraph::default()
    };
    let generation = store
        .catalog_ready_install_generation(
            id,
            (
                &current.digest().unwrap(),
                &current.incarnation_digest(),
                pending(store).as_deref(),
            ),
            graph,
            &detail,
            ["plexus".into()].into(),
            102,
        )
        .unwrap();
    assert_eq!(generation.state, "ready");
}

fn activate(store: &RegistryStore, id: &str, skipped: &[&InstallPin]) {
    ready(store, id, skipped);
    let generation = store
        .catalog_ack_install_generation(id, "plexus", 103)
        .unwrap();
    assert_eq!(generation.state, "active");
}

fn active_pair(name: &str) -> (Fixture, InstallPin, InstallPin) {
    let f = Fixture::new(name);
    let (first, next) = (pin("@example/first"), pin("@example/next"));
    replace(
        &f.store,
        selection(vec![first.clone(), next.clone()]),
        "install",
    );
    activate(&f.store, "active", &[]);
    (f, first, next)
}

#[test]
fn catalog_install_target_review_of_an_active_package_leaves_no_pending_proof() {
    let (f, first, next) = active_pair("install-target-active-review");
    for (pin, key) in [(&first, "again"), (&next, "other"), (&first, "third")] {
        assert_eq!(approve(&f.store, pin, key).map(|_| ()), Ok(()), "{key}");
        assert_eq!(pending(&f.store), None, "{key}");
    }
}

#[test]
fn catalog_install_target_clears_a_pending_proof_left_for_an_active_package() {
    let (f, first, next) = active_pair("install-target-stuck-proof");
    // Older builds saved this row even though no generation was left to build.
    let leave_behind = || {
        f.store
            .catalog_transaction(|tx| {
                tx.execute(
                    "INSERT INTO catalog_install_pending_proof VALUES(1,?1,?2,'left-behind')",
                    params![first.name, first.version],
                )
                .map_err(store_error)
            })
            .unwrap();
    };
    leave_behind();
    let revision = f.store.catalog_install_revision().unwrap();
    assert!(f.store.catalog_clear_active_pending_proof().unwrap());
    assert_eq!(pending(&f.store), None);
    assert!(f.store.catalog_install_revision().unwrap() > revision);

    let revision = f.store.catalog_install_revision().unwrap();
    assert!(!f.store.catalog_clear_active_pending_proof().unwrap());
    assert_eq!(f.store.catalog_install_revision().unwrap(), revision);
    approve(&f.store, &next, "after-clear").unwrap();
    assert_eq!(pending(&f.store), None);

    // The next approval also gets past a row that nothing has cleared yet.
    leave_behind();
    approve(&f.store, &next, "over-stuck-row").unwrap();
    assert_eq!(pending(&f.store), None);
}

#[test]
fn catalog_install_target_review_of_an_inactive_selection_stays_pending_until_activation() {
    type Change = fn(&RegistryStore, &InstallPin, &InstallPin);
    let changes: [(&str, Change); 5] = [
        ("new-package", |store, first, next| {
            let added = pin("@example/added");
            replace(
                store,
                selection(vec![added, first.clone(), next.clone()]),
                "add",
            );
        }),
        ("version", |store, first, next| {
            let mut first = first.clone();
            first.version = "2.0.0".into();
            replace(store, selection(vec![first, next.clone()]), "update");
        }),
        ("connect-ref", |store, first, next| {
            let mut changed = selection(vec![first.clone(), next.clone()]);
            changed
                .connect_refs
                .insert(first.name.clone(), "ab".repeat(16));
            replace(store, changed, "connect");
        }),
        ("incarnation", |store, first, next| {
            replace(store, selection(vec![next.clone()]), "remove");
            replace(
                store,
                selection(vec![first.clone(), next.clone()]),
                "add-back",
            );
        }),
        // The active generation matches here, but another one is still waiting.
        ("ready", |store, _, _| ready(store, "waiting", &[])),
    ];
    for (case, change) in changes {
        let (f, first, next) = active_pair(&format!("install-target-pending-{case}"));
        change(&f.store, &first, &next);
        let pins = f.store.catalog_install_selection().unwrap().pins;
        let reviewed = approve(&f.store, &pins[0], "reviewed").unwrap();
        assert_eq!(
            pending(&f.store).as_deref(),
            Some(reviewed.as_str()),
            "{case}"
        );
        assert!(
            !f.store.catalog_clear_active_pending_proof().unwrap(),
            "{case}"
        );
        assert_eq!(
            approve(&f.store, &pins[1], "concurrent").unwrap_err(),
            "install_review_pending",
            "{case}"
        );
        assert_eq!(
            pending(&f.store).as_deref(),
            Some(reviewed.as_str()),
            "{case}"
        );
        activate(&f.store, "replacement", &[]);
        assert_eq!(pending(&f.store), None, "{case}");
        approve(&f.store, &pins[1], "after-activation").unwrap();
    }
}

#[test]
fn catalog_install_target_activation_clears_the_proof_of_a_skipped_package() {
    let f = Fixture::new("install-target-skipped-proof");
    let (first, next) = (pin("@example/first"), pin("@example/next"));
    replace(
        &f.store,
        selection(vec![first.clone(), next.clone()]),
        "install",
    );
    let reviewed = approve(&f.store, &first, "reviewed").unwrap();
    ready(&f.store, "without-first", &[&first]);
    assert_eq!(pending(&f.store), Some(reviewed));
    f.store
        .catalog_ack_install_generation("without-first", "plexus", 103)
        .unwrap();
    assert_eq!(pending(&f.store), None);
    approve(&f.store, &first, "skipped-again").unwrap();
    assert_eq!(pending(&f.store), None);
    approve(&f.store, &next, "next").unwrap();
}

#[test]
fn catalog_install_target_activation_clears_the_proof_of_a_held_dependency_promoted_to_root() {
    let f = Fixture::new("install-target-held-proof");
    let (parent, child) = (pin("@example/parent"), pin("@example/child"));
    let mut previous = selection(vec![parent.clone()]);
    let mut dependency = child.exact_pin();
    dependency.root = false;
    dependency.range = None;
    previous.closure.insert(0, dependency.clone());
    replace(&f.store, previous, "install-dependency");
    activate(&f.store, "initial", &[]);
    replace(
        &f.store,
        selection(vec![child.clone(), parent]),
        "promote-dependency",
    );
    let card = approve(&f.store, &child, "reviewed").unwrap();
    let current = f.store.catalog_install_selection().unwrap();
    let mut detail = prepared(&current);
    assert_eq!(detail.packages[0].pin.name, child.name);
    detail.packages[0].pin = dependency;
    let graph = InstallGenerationGraph {
        held: BTreeMap::from([(child.name, vec!["cap/example.new@1".into()])]),
        ..Default::default()
    };
    f.store
        .catalog_ready_install_generation(
            "holding",
            (
                &current.digest().unwrap(),
                &current.incarnation_digest(),
                Some(&card),
            ),
            graph,
            &detail,
            ["plexus".into()].into(),
            104,
        )
        .unwrap();
    assert_eq!(pending(&f.store).as_deref(), Some(card.as_str()));
    f.store
        .catalog_ack_install_generation("holding", "plexus", 105)
        .unwrap();
    assert_eq!(pending(&f.store), None);
}
