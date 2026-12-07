use super::*;
use crate::mutations::tests::Fixture;
use crate::remote_apply::{RemoteEntry, ENVELOPE_VERSION};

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
        manifest_sha256: "11".repeat(32),
        archive_sha256: "22".repeat(32),
        publisher_fingerprint: "33".repeat(32),
        root,
        range: root.then(|| "^1".into()),
    }
}
fn write(store: &RegistryStore, agent: &str, pins: Vec<CatalogPin>) {
    store
        .with_principal("test")
        .catalog_set_pins(
            PinWriteRequest {
                agent_id: agent.into(),
                pins,
                request_key: None,
            },
            2,
        )
        .unwrap();
}
fn spec() -> CatalogSpec {
    CatalogSpec {
        package: "@acme/a".into(),
        range: "^1".into(),
    }
}
fn plan(store: &RegistryStore, id: &str, agent: &str) -> CatalogPlan {
    store
        .catalog_create_plan(
            id,
            agent,
            CatalogTarget::Agent(agent.into()),
            "install",
            spec(),
            3,
        )
        .unwrap()
}
fn ready(store: &RegistryStore, id: &str, agent: &str) -> CatalogPlan {
    plan(store, id, agent);
    store
        .catalog_plan_ready(id, agent, vec![pin("@acme/a", "1.0.0", true)], 4)
        .unwrap()
}
fn generation(store: &RegistryStore, id: &str, agent: &str) -> CatalogGeneration {
    ready(store, id, agent);
    store.catalog_approve_plan(id, agent, id, 5).unwrap()
}
fn refused<T: std::fmt::Debug>(result: Result<T, CatalogWriteError>, code: &str) {
    assert!(
        matches!(result,Err(CatalogWriteError::Refused(c)) if c==code),
        "expected {code}"
    );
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
            "manifest" => bad.manifest_sha256 = "ff".into(),
            "archive" => bad.archive_sha256 = "GG".repeat(32),
            "publisher" => bad.publisher_fingerprint = "00".into(),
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
#[test]
fn pins_are_replayed_but_never_agent_changes() {
    let f = Fixture::new("catalog-feed");
    let id = agent(&f.store);
    let cursor = f.store.agent_snapshot().unwrap().generation;
    write(&f.store, &id, vec![pin("@acme/a", "1.0.0", true)]);
    let feed = f.store.agent_changes(cursor, Some(1)).unwrap();
    assert!(
        feed.entries.is_empty(),
        "catalog pin escaped into identity feed"
    );
    assert!(feed.cursor > cursor);
    assert!(f.store.verify().unwrap().replay.ok);
    f.store.rebuild().unwrap();
    assert_eq!(
        f.store.catalog_pins(&id).unwrap(),
        vec![pin("@acme/a", "1.0.0", true)]
    );
    assert!(f.store.verify().unwrap().replay.ok);
}
#[test]
fn remote_pin_apply_refuses_unknown_terminal_digest_and_shape_atomically() {
    let f = Fixture::new("catalog-remote");
    let id = agent(&f.store);
    let set = CatalogPinSet {
        op: "catalog.pin".into(),
        agent_id: id.clone(),
        pins: vec![pin("@acme/a", "1.0.0", true)],
        pin_digest: pin_digest(&[pin("@acme/a", "1.0.0", true)]).unwrap(),
    };
    let entry = |set: &CatalogPinSet| RemoteEntry {
        position: 1,
        entry_id: "pin-1".into(),
        author: "aa".repeat(16),
        signer: "test".into(),
        key_id: "key".into(),
        envelope_version: ENVELOPE_VERSION,
        kind: "change".into(),
        entry: serde_json::to_vec(set).unwrap(),
    };
    for bad in [
        CatalogPinSet {
            agent_id: "missing".into(),
            ..set.clone()
        },
        CatalogPinSet {
            pin_digest: "00".repeat(32),
            ..set.clone()
        },
        CatalogPinSet {
            pins: vec![set.pins[0].clone(), set.pins[0].clone()],
            ..set.clone()
        },
    ] {
        assert!(f.store.apply_remote_entry(&entry(&bad), None).is_err());
        assert!(f.store.catalog_pins(&id).unwrap().is_empty());
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            0
        );
    }
    f.store.apply_remote_entry(&entry(&set), None).unwrap();
    assert_eq!(f.store.catalog_pins(&id).unwrap(), set.pins);
    f.store
        .agent_mutation(
            "agent.dispose",
            json!({"agent_id":id,"request_key":"retire"}),
            3,
        )
        .unwrap();
    let mut terminal = entry(&set);
    terminal.position = 2;
    terminal.entry_id = "pin-2".into();
    let error = f
        .store
        .apply_remote_entry(&terminal, None)
        .unwrap_err()
        .to_string();
    assert!(error.contains("not live"), "wrong remote refusal: {error}");
}
#[test]
fn consented_catalog_install_shared_pin_decodes_on_a_peer() {
    use crate::agent::consent::{
        Authorization, ConsentCommit, ConsentRequest, RequestIdentity, RequestState,
    };
    use crate::catalog_grants::{Operation, PublisherGrant};

    let writer = Fixture::new("catalog-consented-pin-writer");
    let peer = Fixture::new("catalog-consented-pin-peer");
    writer
        .store
        .apply_entry("agent.cutover", "{}", "fixture", None, |tx| {
            tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
            Ok(())
        })
        .unwrap();
    let agent = agent(&writer.store);
    let plan = plan(&writer.store, "install", &agent);
    let pin = pin("@acme/a", "1.0.0", true);
    writer
        .store
        .catalog_save_prepared(
            &plan.plan_id,
            &agent,
            &PreparedPlan {
                packages: vec![PreparedPackage {
                    pin: pin.clone(),
                    trust: "trusted".into(),
                    capabilities: vec![],
                    has_scripts: false,
                    root_certified: false,
                }],
                moves: json!({}),
                connect_ref: None,
                checks: Vec::new(),
            },
        )
        .unwrap();
    writer
        .store
        .catalog_plan_ready(&plan.plan_id, &agent, vec![pin.clone()], 4)
        .unwrap();
    writer
        .store
        .insert_publisher_grant(
            &PublisherGrant {
                id: "publisher-fixture".into(),
                publisher_fingerprint: pin.publisher_fingerprint.clone(),
                operation: Operation::Install,
                placement_agent_id: agent.clone(),
                ceiling: vec![],
                card_ref: None,
                granted_at_ms: 3,
                revoked_at_ms: None,
            },
            &json!("fixture"),
        )
        .unwrap();
    let target = writer
        .store
        .catalog_install_target(&plan.plan_id, &agent)
        .unwrap();
    writer
        .store
        .with_principal("agent")
        .with_consent_commit(ConsentCommit {
            request: ConsentRequest {
                identity: RequestIdentity {
                    agent_id: agent.clone(),
                    tool: "catalog_install".into(),
                    request_key: plan.plan_id.clone(),
                },
                args_digest: "fixture".into(),
                scope_ref: "scope".into(),
                scope_epoch: 1,
                created_at_ms: 5,
                elicitation_id: None,
                settlement: None,
                state: RequestState::Awaiting,
                outcome: None,
            },
            authorization: Authorization::PublisherGrants {
                ids: vec!["publisher-fixture".into()],
            },
            action: "catalog_install".into(),
            target: json!({"target":target}),
            granted: None,
            now_ms: 5,
        })
        .catalog_install(&plan.plan_id, 5)
        .unwrap();

    let entries = writer.store.read(|conn| {
        conn.prepare("SELECT op,payload_json,entry FROM registry_journal WHERE stream='shared' ORDER BY seq")?
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Vec<u8>>(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()
    }).unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|(op, _, _)| op.as_str())
            .collect::<Vec<_>>(),
        ["agent.create", PIN_OP]
    );
    for (i, (op, payload, entry)) in entries.into_iter().enumerate() {
        if op == PIN_OP {
            let local: Value = serde_json::from_str(&payload).unwrap();
            assert_eq!(local["entry"]["requesting_agent_id"], agent);
            assert!(!local["entry"]["authorization"].is_null());
        }
        peer.store
            .apply_remote_entry(
                &RemoteEntry {
                    position: i as i64 + 1,
                    entry_id: format!("fixture-{i}"),
                    author: "aa".repeat(16),
                    signer: "test".into(),
                    key_id: "key".into(),
                    envelope_version: ENVELOPE_VERSION,
                    kind: "change".into(),
                    entry,
                },
                None,
            )
            .unwrap_or_else(|error| panic!("peer must apply {op}: {error}"));
    }
    assert_eq!(peer.store.catalog_pins(&agent).unwrap(), [pin]);
    assert!(peer
        .store
        .catalog_agent_generations(&agent)
        .unwrap()
        .is_empty());
}

#[test]
fn project_delta_cannot_bypass_pin_entry_validation() {
    let f = Fixture::new("catalog-project-bypass");
    let id = agent(&f.store);
    write(&f.store, &id, vec![pin("@acme/a", "1.0.0", true)]);
    let mut snapshot = f
        .store
        .read(|c| Ok(crate::shared_entry::SharedState::capture(c)?.snapshot(vec![])))
        .unwrap();
    snapshot.op = "project.shared".into();
    assert!(f.store.read(|c| snapshot.validate(c)).is_err());
}
#[test]
fn plan_and_generation_transitions_replay_the_original_results() {
    let f = Fixture::new("catalog-transitions");
    let id = agent(&f.store);
    let head = f.store.agent_snapshot().unwrap().generation;
    let p = plan(&f.store, "p", &id);
    assert_eq!(p, plan(&f.store, "p", &id));
    let r = f
        .store
        .catalog_plan_ready("p", &id, vec![pin("@acme/a", "1.0.0", true)], 4)
        .unwrap();
    assert_eq!(
        r,
        f.store
            .catalog_plan_ready("p", &id, vec![pin("@acme/a", "1.0.0", true)], 999)
            .unwrap()
    );
    assert_eq!(p, plan(&f.store, "p", &id));
    let g = f.store.catalog_approve_plan("p", &id, "g", 5).unwrap();
    assert_eq!(g.state, "approved");
    let ready = f.store.catalog_generation_ready("g", &id).unwrap();
    let active = f.store.catalog_activate_generation("g", &id, 6).unwrap();
    let degraded = f
        .store
        .catalog_degrade_generation("g", &id, json!({"code":"revoked"}))
        .unwrap();
    assert_eq!(degraded.state, "degraded");
    assert_eq!(g, f.store.catalog_approve_plan("p", &id, "g", 99).unwrap());
    assert_eq!(ready, f.store.catalog_generation_ready("g", &id).unwrap());
    assert_eq!(
        active,
        f.store.catalog_activate_generation("g", &id, 99).unwrap()
    );
    assert_eq!(
        degraded,
        f.store
            .catalog_degrade_generation("g", &id, json!({"code":"revoked"}))
            .unwrap()
    );
    let failed = plan(&f.store, "failed", &id);
    assert_eq!(failed.state, "pending");
    let failed = f
        .store
        .catalog_plan_failed("failed", &id, json!({"code":"interrupted"}))
        .unwrap();
    assert_eq!(
        failed,
        f.store
            .catalog_plan_failed("failed", &id, json!({"code":"interrupted"}))
            .unwrap()
    );
    assert_eq!(
        f.store.agent_snapshot().unwrap().generation,
        head,
        "local transitions journaled"
    );
    assert!(f.store.verify().unwrap().replay.ok);
    f.store.rebuild().unwrap();
    assert_eq!(f.store.catalog_generation("g", &id).unwrap(), degraded);
    assert_eq!(f.store.catalog_plan("failed", &id).unwrap(), failed);
}
#[test]
fn transition_guards_reject_cross_owner_wrong_state_and_reused_ids() {
    let f = Fixture::new("catalog-transition-guards");
    let id = agent(&f.store);
    plan(&f.store, "p", &id);
    refused(
        f.store.catalog_plan_ready("p", "other", vec![], 4),
        "caller_forbidden",
    );
    refused(
        f.store.catalog_create_plan(
            "p",
            &id,
            CatalogTarget::Agent(id.clone()),
            "install",
            CatalogSpec {
                range: "^2".into(),
                ..spec()
            },
            3,
        ),
        "request_key_conflict",
    );
    refused(
        f.store.catalog_approve_plan("p", &id, "g", 5),
        "invalid_transition",
    );
    f.store
        .catalog_plan_failed("p", &id, json!({"code":"failed"}))
        .unwrap();
    refused(
        f.store.catalog_plan_ready("p", &id, vec![], 4),
        "invalid_transition",
    );
    generation(&f.store, "g", &id);
    refused(
        f.store.catalog_activate_generation("g", &id, 6),
        "invalid_transition",
    );
    refused(
        f.store.catalog_degrade_generation("g", &id, json!({})),
        "invalid_transition",
    );
    refused(
        f.store.catalog_approve_plan("g", &id, "another", 5),
        "request_key_conflict",
    );
}
#[test]
fn single_active_swap_keeps_superseded_and_schema_refuses_second_active() {
    let f = Fixture::new("catalog-active");
    let id = agent(&f.store);
    generation(&f.store, "g1", &id);
    f.store.catalog_generation_ready("g1", &id).unwrap();
    f.store.catalog_activate_generation("g1", &id, 6).unwrap();
    generation(&f.store, "g2", &id);
    f.store.catalog_generation_ready("g2", &id).unwrap();
    assert!(f
        .store
        .db
        .with_conn_fenced(|tx| tx.execute(
            "UPDATE catalog_generation SET state='active' WHERE generation_id='g2'",
            []
        ))
        .is_err());
    let active = f.store.catalog_activate_generation("g2", &id, 7).unwrap();
    assert_eq!(
        f.store.catalog_generation("g1", &id).unwrap().state,
        "superseded"
    );
    assert_eq!(
        f.store.catalog_generation("g1", &id).unwrap().closure,
        active.closure
    );
    assert_eq!(
        active,
        f.store.catalog_activate_generation("g2", &id, 99).unwrap()
    );
}
#[test]
fn kind_operation_scope_and_liveness_gates() {
    let f = Fixture::new("catalog-gates");
    let id = agent(&f.store);
    refused(
        f.store.catalog_create_plan(
            "hire",
            &id,
            CatalogTarget::Agent(id.clone()),
            "hire",
            spec(),
            1,
        ),
        "operation_not_yet_supported",
    );
    refused(
        f.store.catalog_create_plan(
            "tier",
            &id,
            CatalogTarget::Tier("workspace".into()),
            "install",
            spec(),
            1,
        ),
        "operation_not_yet_supported",
    );
    refused(
        f.store.catalog_create_plan(
            "other",
            &id,
            CatalogTarget::Agent("other".into()),
            "install",
            spec(),
            1,
        ),
        "caller_forbidden",
    );
    plan(&f.store, "kind", &id);
    let mut bad = pin("@acme/a", "1.0.0", true);
    bad.kind = Kind::MemoryProfile;
    let failed = f
        .store
        .catalog_plan_ready("kind", &id, vec![bad], 4)
        .unwrap();
    assert_eq!(failed.state, "failed");
    assert_eq!(
        failed.refusal.unwrap(),
        json!({"code":"kind_not_yet_supported","package":"@acme/a"})
    );
    refused(
        f.store.catalog_approve_plan("kind", &id, "g", 5),
        "invalid_transition",
    );
    plan(&f.store, "flow-kind", &id);
    let mut flow = pin("@acme/flow", "1.0.0", true);
    flow.kind = Kind::Flow;
    assert_eq!(
        f.store
            .catalog_plan_ready("flow-kind", &id, vec![flow], 4)
            .unwrap()
            .state,
        "ready"
    );
    plan(&f.store, "live", &id);
    f.store
        .agent_mutation(
            "agent.dispose",
            json!({"agent_id":id,"request_key":"retire"}),
            6,
        )
        .unwrap();
    refused(f.store.catalog_plan_ready("live", &id, vec![], 7), "gone");
}

#[test]
fn catalog_persona_install_plan_is_ready_and_can_refresh_app_review() {
    let f = Fixture::new("catalog-persona-ready");
    let agent = agent(&f.store);
    let id = "app-install:persona";
    let mut persona = pin("@acme/a", "1.0.0", true);
    persona.kind = Kind::Persona;
    plan(&f.store, id, &agent);
    let mut detail = PreparedPlan {
        packages: vec![PreparedPackage {
            pin: persona.clone(),
            trust: "trusted".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        }],
        moves: json!({}),
        connect_ref: None,
        checks: vec![],
    };
    f.store.catalog_save_prepared(id, &agent, &detail).unwrap();
    let ready = f
        .store
        .catalog_plan_ready(id, &agent, vec![persona.clone()], 4)
        .unwrap();
    assert_eq!(ready.state, "ready", "{:?}", ready.refusal);
    assert_eq!(
        ready.closure.as_deref(),
        Some(std::slice::from_ref(&persona))
    );

    detail.connect_ref = Some("persona-review".into());
    f.store
        .catalog_refresh_review_plan(id, &agent, &ready.base_pin_digest, &detail, 5)
        .unwrap();
    assert_eq!(
        f.store.catalog_prepared(id, &agent).unwrap().connect_ref,
        detail.connect_ref
    );
}

#[test]
fn stale_pin_and_status_changes_refuse_approval_and_block_activation() {
    let f = Fixture::new("catalog-stale");
    let id = agent(&f.store);
    ready(&f.store, "p", &id);
    write(&f.store, &id, vec![pin("@acme/a", "1.0.0", true)]);
    refused(f.store.catalog_approve_plan("p", &id, "g", 5), "plan_stale");
    generation(&f.store, "g2", &id);
    f.store.catalog_generation_ready("g2", &id).unwrap();
    f.store.db.with_conn_fenced(|tx|tx.execute_batch("INSERT INTO catalog_registry VALUES('r',0,1,'inc'); INSERT INTO catalog_status VALUES('@acme/a','1.0.0','r',1,'t','t',0,'{\"state\":\"tombstoned\"}','s');")).unwrap();
    refused(
        f.store.catalog_activate_generation("g2", &id, 6),
        "activation_blocked",
    );
    assert_eq!(
        f.store.catalog_generation("g2", &id).unwrap().state,
        "ready"
    );
    ready(&f.store, "status", &id);
    f.store
        .db
        .with_conn_fenced(|tx| tx.execute("UPDATE catalog_status SET sequence=2", []))
        .unwrap();
    refused(
        f.store.catalog_approve_plan("status", &id, "g3", 7),
        "plan_stale",
    );
}

#[test]
fn corrupted_pin_projection_is_detected_and_rebuild_repairs_it() {
    let f = Fixture::new("catalog-corruption");
    let id = agent(&f.store);
    write(&f.store, &id, vec![pin("@acme/a", "1.0.0", true)]);
    f.store
        .db
        .with_conn_fenced(|tx| tx.execute("UPDATE catalog_pin_set SET pin_digest='bad'", []))
        .unwrap();
    assert!(
        !f.store.verify().unwrap().replay.ok,
        "verify missed corrupted pins"
    );
    f.store.rebuild().unwrap();
    assert!(f.store.verify().unwrap().replay.ok);
}
#[test]
fn snapshot_pins_use_the_same_validator_and_digest() {
    let f = Fixture::new("catalog-snapshot-validation");
    let id = agent(&f.store);
    write(&f.store, &id, vec![pin("@acme/a", "1.0.0", true)]);
    let mut snapshot = f
        .store
        .read(|c| Ok(crate::shared_entry::SharedState::capture(c)?.snapshot(vec![])))
        .unwrap();
    snapshot.tables.get_mut("catalog_pin_set").unwrap().upsert[0]
        .insert("pin_digest".into(), json!("bad"));
    assert!(
        f.store
            .db
            .with_conn_fenced(|tx| snapshot.apply(tx, 1))
            .is_err(),
        "bad snapshot digest accepted"
    );
    assert_ne!(f.store.catalog_pin_digest(&id).unwrap(), "bad");
}
#[test]
fn terminal_agent_pin_write_and_generation_activation_are_refused() {
    let f = Fixture::new("catalog-terminal");
    let id = agent(&f.store);
    generation(&f.store, "g", &id);
    f.store.catalog_generation_ready("g", &id).unwrap();
    f.store
        .agent_mutation(
            "agent.dispose",
            json!({"agent_id":id,"request_key":"retire"}),
            6,
        )
        .unwrap();
    assert!(f
        .store
        .with_principal("test")
        .catalog_set_pins(
            PinWriteRequest {
                agent_id: id.clone(),
                pins: vec![pin("@acme/a", "1.0.0", true)],
                request_key: None
            },
            7
        )
        .is_err());
    refused(f.store.catalog_activate_generation("g", &id, 7), "gone");
}

#[test]
fn shared_snapshot_transfers_pins_without_local_plans_or_generations() {
    let a = Fixture::new("catalog-snapshot-a");
    let b = Fixture::new("catalog-snapshot-b");
    let id = agent(&a.store);
    write(&a.store, &id, vec![pin("@acme/a", "1.0.0", true)]);
    generation(&a.store, "g", &id);
    let agents = a.store.agent_snapshot().unwrap();
    let image = a
        .store
        .read(|conn| {
            Ok(crate::shared_entry::SharedState::capture(conn)?.snapshot(
                agents
                    .agents
                    .iter()
                    .map(|row| {
                        crate::agent::AgentChangeEntry::new(
                            "agent.import",
                            row.clone(),
                            agents
                                .claims
                                .iter()
                                .filter(|c| c.agent_id == row.agent_id)
                                .cloned()
                                .collect(),
                        )
                    })
                    .collect(),
            ))
        })
        .unwrap();
    let entry = RemoteEntry {
        position: 1,
        entry_id: "snapshot".into(),
        author: "aa".repeat(16),
        signer: "test".into(),
        key_id: "key".into(),
        envelope_version: ENVELOPE_VERSION,
        kind: "snapshot".into(),
        entry: serde_json::to_vec(&image).unwrap(),
    };
    b.store.apply_remote_entry(&entry, None).unwrap();
    assert_eq!(
        a.store.catalog_pins(&id).unwrap(),
        b.store.catalog_pins(&id).unwrap()
    );
    assert!(b.store.catalog_plan("g", &id).is_err());
    assert!(b.store.catalog_generation("g", &id).is_err());
    assert!(b.store.verify().unwrap().replay.ok);
    b.store.rebuild().unwrap();
    assert!(b.store.verify().unwrap().replay.ok);
}

#[test]
fn ready_plan_refuses_a_changed_base_and_transition_state_is_closed() {
    let f = Fixture::new("catalog-ready-base");
    let id = agent(&f.store);
    plan(&f.store, "p", &id);
    write(&f.store, &id, vec![pin("@acme/a", "1.0.0", true)]);
    refused(
        f.store
            .catalog_plan_ready("p", &id, vec![pin("@acme/a", "1.0.0", true)], 4),
        "plan_stale",
    );
    ready(&f.store, "ready", &id);
    refused(
        f.store
            .catalog_plan_failed("ready", &id, json!({"code":"late"})),
        "invalid_transition",
    );
}

#[test]
fn plan_request_shape_and_approval_state_are_validated() {
    let f = Fixture::new("catalog-request-shape");
    let id = agent(&f.store);
    refused(
        f.store.catalog_create_plan(
            "",
            &id,
            CatalogTarget::Agent(id.clone()),
            "install",
            spec(),
            1,
        ),
        "invalid_request",
    );
    for invalid in [
        CatalogSpec {
            package: "bad".into(),
            ..spec()
        },
        CatalogSpec {
            range: "???".into(),
            ..spec()
        },
    ] {
        refused(
            f.store.catalog_create_plan(
                "bad",
                &id,
                CatalogTarget::Agent(id.clone()),
                "install",
                invalid,
                1,
            ),
            "invalid_request",
        );
    }
    ready(&f.store, "p", &id);
    refused(
        f.store.catalog_approve_plan("p", &id, "", 5),
        "request_key_conflict",
    );
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE catalog_plan SET state='pending' WHERE plan_id='p'",
                [],
            )
        })
        .unwrap();
    refused(
        f.store.catalog_approve_plan("p", &id, "g", 5),
        "invalid_transition",
    );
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
            "test",
            &"11".repeat(32),
            1,
        )
        .unwrap();
}
#[test]
fn status_news_withdrawal_revocation_ready_and_active() {
    let f = Fixture::new("status-effects");
    let id = agent(&f.store);
    status_registry(&f.store);
    generation(&f.store, "g", &id);
    f.store.catalog_generation_ready("g", &id).unwrap();
    status_news(&f.store, "withdrawn", Some("2026-01-01T00:00:00Z"), None, 1).unwrap();
    assert_eq!(
        f.store
            .catalog_pin_statuses(&[pin("@acme/a", "1.0.0", true)])
            .unwrap()[0]["state"],
        "withdrawn"
    );
    assert_eq!(
        f.store
            .catalog_activate_generation("g", &id, 6)
            .unwrap()
            .state,
        "active"
    );
    status_news(
        &f.store,
        "revoked",
        Some("2026-01-01T00:00:00Z"),
        Some("2026-01-01T00:00:00Z"),
        2,
    )
    .unwrap();
    let g = f.store.catalog_generation("g", &id).unwrap();
    assert_eq!(g.state, "degraded");
    assert_eq!(
        g.error.unwrap(),
        json!({"code":"pinned_revoked","name":"@acme/a","version":"1.0.0","reason":"security notice"})
    );
    refused(
        f.store.catalog_activate_generation("g", &id, 7),
        "activation_blocked",
    );
    generation(&f.store, "ready", &id);
    f.store.catalog_generation_ready("ready", &id).unwrap();
    refused(
        f.store.catalog_activate_generation("ready", &id, 7),
        "activation_blocked",
    );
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
        let id = agent(&f.store);
        status_registry(&f.store);
        generation(&f.store, "g", &id);
        f.store.catalog_generation_ready("g", &id).unwrap();
        f.store.catalog_activate_generation("g", &id, 6).unwrap();
        status_news(&f.store, "revoked", published, Some(compromise), 1).unwrap();
        assert_eq!(
            f.store.catalog_generation("g", &id).unwrap().state,
            if blocked { "degraded" } else { "active" }
        );
    }
    let f = Fixture::new("status-tombstone");
    let id = agent(&f.store);
    status_registry(&f.store);
    generation(&f.store, "g", &id);
    f.store.catalog_generation_ready("g", &id).unwrap();
    f.store.catalog_activate_generation("g", &id, 6).unwrap();
    status_news(
        &f.store,
        "tombstoned",
        Some("2025-01-01T00:00:00Z"),
        None,
        1,
    )
    .unwrap();
    assert_eq!(
        f.store.catalog_generation("g", &id).unwrap().error.unwrap()["code"],
        "pinned_tombstoned"
    );
}
#[test]
fn status_news_crash_rolls_back_status_and_effect() {
    let f = Fixture::new("status-atomic");
    let id = agent(&f.store);
    status_registry(&f.store);
    generation(&f.store, "g", &id);
    f.store.catalog_generation_ready("g", &id).unwrap();
    f.store.catalog_activate_generation("g", &id, 6).unwrap();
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
    assert_eq!(
        f.store.catalog_generation("g", &id).unwrap().state,
        "active"
    );
}
