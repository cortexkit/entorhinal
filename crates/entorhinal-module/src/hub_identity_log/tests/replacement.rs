use super::*;
use crate::{
    hub_switch::{snapshot::Seeds, Probe, Runtime, Switch},
    hub_transport::{test_kv_feed, test_tail_feed, WatchedEntry},
};
use entorhinal_core::{
    computer_replacement::{IncomingReplacement, ReplacementState},
    RegisterRequest,
};
use futures_util::stream;

struct CopyHub {
    log: Arc<IdentityLog<Positions, TestKeys>>,
    claim_key: String,
    claim_wire: Vec<u8>,
}

#[async_trait::async_trait]
impl Probe for CopyHub {
    fn activate(&self) {
        Hub::new(
            crate::log_client::SubcConnector::default(),
            self.log.health.clone(),
        )
        .activate();
    }

    async fn head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.log.link.transport.log_head(deadline).await
    }

    async fn local_box(&self, _: Instant) -> Result<String, HandlerError> {
        Ok(A.into())
    }

    async fn start_installed(
        &self,
        runtime: &Runtime,
        deadline: Instant,
    ) -> Option<Result<(), HandlerError>> {
        let transport = self.log.link.transport.clone();
        let entries = transport.clone();
        *transport.tail_feed.lock().unwrap() =
            Some(test_tail_feed(self.log.health.clone(), 1, move |cursor| {
                let entries: Vec<_> = entries
                    .entries
                    .lock()
                    .unwrap()
                    .range((cursor + 1)..)
                    .map(|(&sequence, bytes)| {
                        Some(LogDelivery {
                            sequence,
                            bytes: bytes.clone(),
                        })
                    })
                    .collect();
                stream::iter(entries).chain(stream::pending())
            }));
        let key = self.claim_key.clone();
        let wire = self.claim_wire.clone();
        let kv = test_kv_feed(self.log.health.clone(), move || {
            stream::iter([
                (
                    1,
                    KvDelivery::Entry(WatchedEntry {
                        key: key.clone(),
                        revision: 1,
                        value: wire.clone(),
                        operation: async_nats::jetstream::kv::Operation::Put,
                    }),
                ),
                (1, KvDelivery::CaughtUp),
            ])
            .chain(stream::pending())
        });
        let snapshot = self.log.sql.test_store().installed_hub_snapshot().unwrap();
        Some(
            runtime
                .install_consumers(
                    self.log.clone(),
                    kv,
                    Arc::new(Seeds::new(snapshot.image)),
                    deadline,
                )
                .await,
        )
    }
}

#[tokio::test]
async fn replacement_watch_same_key_restarts_tail_and_applies_own_box_entries() {
    stopping_and_resuming_hub(false).await;
}

#[tokio::test]
async fn agent_rest_readded_restarts_the_tail_and_claim_watch_at_the_same_epoch() {
    stopping_and_resuming_hub(true).await;
}

async fn stopping_and_resuming_hub(rest: bool) {
    use entorhinal_core::computer_removal::{RemovalObservation, RemovedBy, REST_REASON};
    let (dir, descriptor) = crate::tests::scratch_descriptor("same-key-copy-tail");
    let store = RegistryStore::open(&descriptor).unwrap();
    let root = dir.join("project");
    std::fs::create_dir(&root).unwrap();
    assert!(std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());
    let root = RegistryStore::canonical_mutation_root(root.to_str().unwrap()).unwrap();
    store
        .register(RegisterRequest {
            project_id: Some("pj-existing".into()),
            name: "Existing project".into(),
            roots: vec![root.clone()],
            ..Default::default()
        })
        .unwrap();
    store.bind_root(&root, "test").unwrap();
    store.approve_root(&root, "operator").unwrap();
    let trust = || {
        let mut project = serde_json::to_value(store.trust(&root).unwrap()).unwrap();
        // The registry generation advances when unrelated shared entries arrive.
        project.as_object_mut().unwrap().remove("generation");
        project
    };
    let approved = trust();
    assert_eq!(approved["rootRecords"][0]["approval"]["state"], "approved");
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    let reply: Value = serde_json::from_slice(&store.agent_mutation("agent.create", json!({
        "role":"assistant", "name":"Existing Fonso", "tag":"test", "request_key":"create",
    }), 10).unwrap()).unwrap();
    let agent = reply["result"]["agent"]["agent_id"].as_str().unwrap();

    store.begin_hub_enable(&"cd".repeat(16), A).unwrap();
    let plan = store.hub_enable_plan().unwrap().unwrap();
    let snapshot = serde_json::from_str(&plan.preimage).unwrap();
    let mut handler = ProjectsHandler::with_runtime(A.into(), || 700);
    crate::install_store(
        &handler.store,
        &handler.health,
        &handler.catalog_sql,
        Ok(store.clone()),
    );
    let transport = Arc::new(Positions::default());
    let keys = Arc::new(TestKeys::new());
    let signer = Arc::new(ClaustrumCredentialResolver::with_target(keys.clone(), 0));
    let first = signed_with(
        signer.as_ref(),
        keys.as_ref(),
        1,
        (A, 0),
        SNAPSHOT,
        part(1, 1),
        1,
    )
    .await;
    let envelope = RemoteEntry {
        position: 1,
        entry_id: format!("{:032x}", 1),
        author: A.into(),
        signer: "test".into(),
        key_id: "test".into(),
        envelope_version: 1,
        kind: SNAPSHOT.into(),
        entry: plan.preimage.into_bytes(),
    };
    store
        .install_hub_snapshot(&snapshot, &[(envelope, 0)], A)
        .unwrap();
    transport.entries.lock().unwrap().insert(1, first.bytes);
    let log = Arc::new(IdentityLog::new(
        handler.hub_sql(),
        handler.health.clone(),
        handler.writer.clone(),
        handler.commits.clone(),
        A.parse().unwrap(),
        0,
        Link {
            transport: transport.clone(),
            trust: keys.clone(),
            signer: signer.clone(),
            vault: keys.clone(),
            peers: Arc::new(Roster(vec![])),
        },
    ));
    let claim_key = format!("residence.{agent}");
    let claim = json!({"v":1,"holder":A,"holder_ep":0,"gen":1,"writer":A,"forced":false});
    let claim_wire = fleet_record::prepare(
        signer.as_ref(),
        keys.as_ref(),
        &Header {
            kind: "residence".into(),
            key: claim_key.clone(),
            writer: A.into(),
            writer_ep: 0,
            entry_id: "aa".repeat(16),
        },
        &claim,
    )
    .await
    .unwrap()
    .into_bytes();
    store
        .record_hub_kv(&claim_key, 1, Some((&claim_wire, Some(&claim))), 50)
        .unwrap();
    handler.hub_switch = Some(Switch::with_probe(Arc::new(CopyHub {
        log,
        claim_key,
        claim_wire,
    })));
    let location = || -> Value {
        serde_json::from_slice::<Value>(&handler.agent_where(json!({"agent_id":agent})).unwrap())
            .unwrap()["result"]
            .clone()
    };
    handler.start_catch_up();
    wait_until(|| handler.residence().is_some() && location()["status"] == "held_here").await;
    let epoch = location()["epoch"].clone();
    assert_eq!(store.identity_log_status().unwrap().state, "enabled");

    let mut notice = IncomingReplacement {
        id: "copied-key".into(),
        by: Some("Copy".into()),
        at_ms: 60,
        state: ReplacementState::Replaced,
        same_key: true,
    };
    if rest {
        handler
            .apply_removal_observation(
                RemovalObservation::Removed {
                    at_ms: 60,
                    by: RemovedBy::OtherDevice,
                    box_id: Some(A.into()),
                },
                true,
            )
            .await
            .unwrap();
        assert_eq!(location()["epoch"], epoch);
        assert_eq!(location()["rests"], REST_REASON);
    } else {
        handler
            .apply_replacement_notice(Some(notice.clone()), false)
            .await
            .unwrap();
    }
    assert!(handler.residence().is_none());
    assert_eq!(location()["status"], "held_elsewhere");
    for (sequence, name) in [(2, "Copy"), (3, "Original and copy")] {
        let body = json!({"op":"member.set_name","author":A,"display_name":name});
        let entry = signed_with(
            signer.as_ref(),
            keys.as_ref(),
            sequence,
            (A, 0),
            "member.set_name",
            body,
            sequence,
        )
        .await;
        transport
            .entries
            .lock()
            .unwrap()
            .insert(sequence, entry.bytes);
    }
    assert_eq!(
        store.identity_log_status().unwrap().last_applied_position,
        1
    );

    if rest {
        handler
            .apply_removal_observation(RemovalObservation::InAccount, true)
            .await
            .unwrap();
    } else {
        notice.state = ReplacementState::Kept;
        handler
            .apply_replacement_notice(Some(notice), false)
            .await
            .unwrap();
    }
    wait_until(|| store.identity_log_status().unwrap().last_applied_position == 3).await;
    wait_until(|| handler.residence().is_some() && location()["status"] == "held_here").await;
    assert_eq!(location()["epoch"], epoch);
    assert!(location().get("rests").is_none());
    assert_eq!(*transport.tail_starts.lock().unwrap(), [1, 1]);
    for position in [2, 3] {
        assert_eq!(
            store.hub_log_wire(position).unwrap().as_ref(),
            transport.entries.lock().unwrap().get(&(position as u64)),
        );
    }
    assert_eq!(handler.health.log_state.load(Ordering::Acquire), 0);
    assert!(store.kept_hub_rejoin_plan().unwrap().is_none());
    assert!(!handler.health.fence.is_active());
    assert!(handler.require_unfenced().is_ok());
    assert_eq!(trust(), approved);
    assert!(store.verify().unwrap().ok);
    assert!(store.rebuild().unwrap().replay.ok);
    crate::tests::stop_store_tasks(&handler).await;
    drop(handler);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

struct VerifiedRejoinHub {
    log: Arc<IdentityLog<Positions, TestKeys>>,
    snapshot_bytes: Vec<u8>,
    snapshot_entry_id: String,
    claim_key: String,
    claim_wire: Vec<u8>,
}

#[async_trait::async_trait]
impl Probe for VerifiedRejoinHub {
    fn activate(&self) {
        Hub::new(
            crate::log_client::SubcConnector::default(),
            self.log.health.clone(),
        )
        .activate();
    }

    async fn head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.log.link.transport.log_head(deadline).await
    }

    async fn local_box(&self, _: Instant) -> Result<String, HandlerError> {
        Ok(A.into())
    }

    async fn verify_kept_rejoin_preview(
        &self,
        plan: &entorhinal_core::computer_replacement::KeptRejoinPlan,
        deadline: Instant,
    ) -> Option<Result<i64, HandlerError>> {
        Some(self.log.verify_kept_rejoin_preview(plan, deadline).await)
    }

    async fn transfer_snapshot(
        &self,
        image: Option<&entorhinal_core::enable_state::HubSnapshot>,
        _: Instant,
    ) -> Option<Result<bool, HandlerError>> {
        assert!(image.is_none());
        let snapshot = serde_json::from_slice(&self.snapshot_bytes).unwrap();
        let envelope = RemoteEntry {
            position: 1,
            entry_id: self.snapshot_entry_id.clone(),
            author: A.into(),
            signer: "test".into(),
            key_id: "test".into(),
            envelope_version: 1,
            kind: SNAPSHOT.into(),
            entry: self.snapshot_bytes.clone(),
        };
        self.log
            .sql
            .test_store()
            .install_hub_snapshot(&snapshot, &[(envelope, 0)], A)
            .unwrap();
        Some(Ok(true))
    }

    async fn start_installed(
        &self,
        runtime: &Runtime,
        deadline: Instant,
    ) -> Option<Result<(), HandlerError>> {
        let transport = self.log.link.transport.clone();
        let entries = transport.clone();
        *transport.tail_feed.lock().unwrap() =
            Some(test_tail_feed(self.log.health.clone(), 1, move |cursor| {
                let entries: Vec<_> = entries
                    .entries
                    .lock()
                    .unwrap()
                    .range((cursor + 1)..)
                    .map(|(&sequence, bytes)| {
                        Some(LogDelivery {
                            sequence,
                            bytes: bytes.clone(),
                        })
                    })
                    .collect();
                stream::iter(entries).chain(stream::pending())
            }));
        let key = self.claim_key.clone();
        let wire = self.claim_wire.clone();
        let kv = test_kv_feed(self.log.health.clone(), move || {
            stream::iter([
                (
                    1,
                    KvDelivery::Entry(WatchedEntry {
                        key: key.clone(),
                        revision: 1,
                        value: wire.clone(),
                        operation: async_nats::jetstream::kv::Operation::Put,
                    }),
                ),
                (1, KvDelivery::CaughtUp),
            ])
            .chain(stream::pending())
        });
        let snapshot = self.log.sql.test_store().installed_hub_snapshot().unwrap();
        Some(
            runtime
                .install_consumers(
                    self.log.clone(),
                    kv,
                    Arc::new(Seeds::new(snapshot.image)),
                    deadline,
                )
                .await,
        )
    }
}

#[tokio::test]
async fn legacy_01186_ra_kept_store_verifies_preview_before_recovering_fonsos_and_roots() {
    let (dir, descriptor) = crate::tests::scratch_descriptor("legacy-ra-kept-recovery");
    let store = RegistryStore::open(&descriptor).unwrap();

    // Build the hub's real multi-entry history from an empty snapshot at
    // position 1, followed by pearfold at position 2 and pera at position 3.
    let (_source_dir, source_desc) = crate::tests::scratch_descriptor("legacy-ra-hub-source");
    let source = RegistryStore::open(&source_desc).unwrap();
    source
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    source.begin_hub_enable(&"cd".repeat(16), A).unwrap();
    let empty_plan = source.hub_enable_plan().unwrap().unwrap();
    let snapshot_bytes = empty_plan.preimage.clone().into_bytes();

    let root = dir.join("pearfold");
    std::fs::create_dir(&root).unwrap();
    assert!(std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());
    let root = RegistryStore::canonical_mutation_root(root.to_str().unwrap()).unwrap();
    let (_, before_project) = source
        .apply_entry("fixture", "{}", "test", None, |tx| {
            entorhinal_core::shared_entry::SharedState::capture(tx)
        })
        .unwrap();
    source
        .register(RegisterRequest {
            project_id: Some("pj-pearfold".into()),
            name: "pearfold".into(),
            roots: vec![root.clone()],
            workspace_id: Some("ws-ra".into()),
            ..Default::default()
        })
        .unwrap();
    let (_, project_delta) = source
        .apply_entry("fixture", "{}", "test", None, |tx| {
            let after = entorhinal_core::shared_entry::SharedState::capture(tx)?;
            before_project.project_delta(&after, tx)
        })
        .unwrap();
    let project_body = serde_json::to_value(&project_delta).unwrap();
    let before_agent_seq = source.generation().unwrap();
    let agent_reply: Value = serde_json::from_slice(
        &source
            .agent_mutation(
                "agent.create",
                json!({
                    "role": "head",
                    "name": "pera",
                    "tag": "pera",
                    "project_id": "pj-pearfold",
                    "request_key": "create-pera",
                }),
                10,
            )
            .unwrap(),
    )
    .unwrap();
    let pera_id = agent_reply["result"]["agent"]["agent_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let agent_change = source
        .agent_changes(before_agent_seq, None)
        .unwrap()
        .entries
        .into_iter()
        .next()
        .expect("agent.create change entry");
    let agent_body = serde_json::to_value(&agent_change).unwrap();
    drop(source);

    // Seed the local store with the state left by a broken 0.1.186 keep:
    // approved pearfold root, role_gen_high_water = 7, disabled
    // identity_log_state, stale hub_log_writer pos 1, and
    // computer_replacement(state='kept', kept_handled=1, same_key=NULL).
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    store
        .register(RegisterRequest {
            project_id: Some("pj-pearfold".into()),
            name: "pearfold".into(),
            roots: vec![root.clone()],
            workspace_id: Some("ws-ra".into()),
            ..Default::default()
        })
        .unwrap();
    store.bind_root(&root, "test").unwrap();
    store.approve_root(&root, "operator").unwrap();
    store.observe_role_gen("watch.github", 7).unwrap();
    let snapshot_entry_id: String = {
        use sha2::{Digest, Sha256};
        Sha256::digest(format!("hub-snapshot-v1:{}:0", empty_plan.enable_id).as_bytes())
            .iter()
            .take(16)
            .map(|byte| format!("{byte:02x}"))
            .collect()
    };
    store
        .apply_entry("fixture", "{}", "test", None, |tx| {
            tx.execute_batch(&format!(
                "INSERT INTO hub_log_writer(position,entry_id,box,episode) VALUES(1,'{snapshot_entry_id}','{A}',0);
                 INSERT INTO computer_replacement(id,replacement_id,at_ms,state,kept_handled,same_key,rejoin_pending)
                 VALUES(1,'ra-kept',60,'kept',1,NULL,0);"
            ))
        })
        .unwrap();
    store
        .apply_entry(
            "store.adopt",
            r#"{"restoreMode":"same_computer"}"#,
            "replacement",
            None,
            |_| Ok(()),
        )
        .unwrap();
    store
        .apply_entry("folder_presence.set", "{}", "entorhinal", None, |_| Ok(()))
        .unwrap();

    let keys = Arc::new(TestKeys::new());
    let signer = Arc::new(ClaustrumCredentialResolver::with_target(keys.clone(), 0));
    let transport = Arc::new(Positions::default());
    let snap_part = json!({
        "v": 1,
        "id": empty_plan.enable_id,
        "part": 0,
        "parts": 1,
        "engram_through": 0,
        "excluded": [],
        "snapshot_digest": empty_plan.snapshot_digest,
        "chunk": base64::engine::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            &snapshot_bytes,
        ),
    });
    // Wrong fleet: a valid signed snapshot for a different enable_id so
    // snapshot::transfer accepts it into the disposable preview copy, leaving
    // verify_kept_rejoin_preview's expected_first_entry_id check to refuse it.
    let other_enable_id = "ef".repeat(16);
    let other_snap_part = json!({
        "v": 1,
        "id": other_enable_id,
        "part": 0,
        "parts": 1,
        "engram_through": 0,
        "excluded": [],
        "snapshot_digest": empty_plan.snapshot_digest,
        "chunk": base64::engine::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            &snapshot_bytes,
        ),
    });
    let other_entry_id: String = {
        use sha2::{Digest, Sha256};
        Sha256::digest(format!("hub-snapshot-v1:{other_enable_id}:0").as_bytes())
            .iter()
            .take(16)
            .map(|byte| format!("{byte:02x}"))
            .collect()
    };
    let wrong_first = fleet_record::prepare(
        signer.as_ref(),
        keys.as_ref(),
        &Header {
            kind: SNAPSHOT.into(),
            key: LOG_KEY.into(),
            writer: A.into(),
            writer_ep: 0,
            entry_id: other_entry_id,
        },
        &other_snap_part,
    )
    .await
    .unwrap();
    transport
        .entries
        .lock()
        .unwrap()
        .insert(1, wrong_first.into_bytes());

    let mut handler = ProjectsHandler::with_runtime(A.into(), || 700);
    crate::install_store(
        &handler.store,
        &handler.health,
        &handler.catalog_sql,
        Ok(store.clone()),
    );
    let log = Arc::new(IdentityLog::new(
        handler.hub_sql(),
        handler.health.clone(),
        handler.writer.clone(),
        handler.commits.clone(),
        A.parse().unwrap(),
        0,
        Link {
            transport: transport.clone(),
            trust: keys.clone(),
            signer: signer.clone(),
            vault: keys.clone(),
            peers: Arc::new(Roster(vec![])),
        },
    ));
    let claim_key = format!("residence.{pera_id}");
    let claim = json!({"v":1,"holder":A,"holder_ep":0,"gen":1,"writer":A,"forced":false});
    let claim_wire = fleet_record::prepare(
        signer.as_ref(),
        keys.as_ref(),
        &Header {
            kind: "residence".into(),
            key: claim_key.clone(),
            writer: A.into(),
            writer_ep: 0,
            entry_id: "bb".repeat(16),
        },
        &claim,
    )
    .await
    .unwrap()
    .into_bytes();

    // First prove a mismatched hub stream fails preview WITHOUT resetting store.db.
    let notice = IncomingReplacement {
        id: "ra-kept".into(),
        by: None,
        at_ms: 60,
        state: ReplacementState::Kept,
        same_key: true,
    };
    let plan = match store.record_replacement_notice(Some(notice)).unwrap() {
        entorhinal_core::computer_replacement::ReplacementTransition::NeedsKeptRejoin(_) => {
            store.kept_hub_rejoin_plan().unwrap().unwrap()
        }
        other => panic!("expected NeedsKeptRejoin, got {other:?}"),
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    let mismatch = log
        .verify_kept_rejoin_preview(&plan, deadline)
        .await
        .unwrap_err();
    assert_eq!(mismatch.code, "hub_migration_mismatch");
    assert_eq!(store.identity_log_status().unwrap().state, "disabled");
    assert_eq!(
        serde_json::to_value(store.trust(&root).unwrap()).unwrap()["rootRecords"][0]["approval"]
            ["state"],
        "approved"
    );

    // Now supply the matching hub stream (snapshot pos 1 + pearfold pos 2 + pera pos 3).
    let matching_first = fleet_record::prepare(
        signer.as_ref(),
        keys.as_ref(),
        &Header {
            kind: SNAPSHOT.into(),
            key: LOG_KEY.into(),
            writer: A.into(),
            writer_ep: 0,
            entry_id: snapshot_entry_id.clone(),
        },
        &snap_part,
    )
    .await
    .unwrap()
    .into_bytes();
    let entry_2 = signed_with(
        signer.as_ref(),
        keys.as_ref(),
        2,
        (A, 0),
        "project.shared",
        project_body,
        2,
    )
    .await;
    let entry_3 = signed_with(
        signer.as_ref(),
        keys.as_ref(),
        3,
        (A, 0),
        "agent.create",
        agent_body,
        3,
    )
    .await;
    {
        let mut entries = transport.entries.lock().unwrap();
        entries.insert(1, matching_first);
        entries.insert(2, entry_2.bytes);
        entries.insert(3, entry_3.bytes);
    }

    assert_eq!(
        log.verify_kept_rejoin_preview(&plan, deadline)
            .await
            .unwrap(),
        3
    );

    handler.hub_switch = Some(Switch::with_probe(Arc::new(VerifiedRejoinHub {
        log,
        snapshot_bytes,
        snapshot_entry_id,
        claim_key,
        claim_wire,
    })));
    handler.start_catch_up();
    let deadline_wait = Instant::now() + Duration::from_secs(5);
    loop {
        let status = store.identity_log_status().unwrap();
        let hub_ready = store
            .catalog_install_generation_snapshot()
            .unwrap()
            .hub
            .hub_ready;
        let trust = serde_json::to_value(store.trust(&root).unwrap()).unwrap();
        let approved = trust["rootRecords"]
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row["approval"]["state"].as_str())
            == Some("approved");
        if status.last_applied_position == 3 && hub_ready && approved {
            break;
        }
        if Instant::now() >= deadline_wait {
            let tail_starts = transport.tail_starts.lock().unwrap().clone();
            let tail_state = handler
                .hub_tail_task
                .lock()
                .unwrap()
                .as_ref()
                .map(|task| task.is_finished());
            panic!(
                "legacy ra recovery did not converge: status={status:?} hub_ready={hub_ready} \
                 trust={trust} replacement={:?} plan={:?} base={:?} \
                 tail_starts={tail_starts:?} tail_finished={tail_state:?} \
                 log_state={} log_error={} switch_state={}",
                store.active_replacement(),
                store.kept_hub_rejoin_plan(),
                store.hub_log_base(),
                handler.health.log_state.load(Ordering::Acquire),
                handler.health.log_error.load(Ordering::Acquire),
                handler.health.hub_switch_state.load(Ordering::Acquire),
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // pera is back live and held here at epoch 1, pearfold kept its approval,
    // role_gen_high_water stayed >= 7, and the temporary backup was cleaned up.
    let pera_row = store
        .agent_snapshot()
        .unwrap()
        .agents
        .into_iter()
        .find(|row| row.agent_id == pera_id)
        .expect("pera restored live");
    assert_eq!(pera_row.status, "live");
    wait_until(|| {
        handler.residence().is_some()
            && serde_json::from_slice::<Value>(
                &handler.agent_where(json!({"agent_id": pera_id})).unwrap(),
            )
            .unwrap()["result"]["status"]
                == "held_here"
    })
    .await;
    assert_eq!(store.role_gen_high_water("watch.github").unwrap(), 7);
    assert!(!store
        .store_folder()
        .join("store.db.pre-kept-rejoin")
        .exists());
    assert!(store.verify().unwrap().ok);
    assert!(store.rebuild().unwrap().replay.ok);
    crate::tests::stop_store_tasks(&handler).await;
    drop(handler);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}
