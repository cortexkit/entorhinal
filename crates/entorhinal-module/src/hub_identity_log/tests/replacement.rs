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
    let root = root.canonicalize().unwrap().to_string_lossy().into_owned();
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
        // The registry cursor advances when unrelated shared entries arrive.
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
    assert_eq!(store.identity_log_status().unwrap().state, "enabled");

    let mut notice = IncomingReplacement {
        id: "copied-key".into(),
        by: Some("Copy".into()),
        at_ms: 60,
        state: ReplacementState::Replaced,
        same_key: true,
    };
    handler
        .apply_replacement_notice(Some(notice.clone()), false)
        .await
        .unwrap();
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

    notice.state = ReplacementState::Kept;
    handler
        .apply_replacement_notice(Some(notice), false)
        .await
        .unwrap();
    wait_until(|| store.identity_log_status().unwrap().last_applied_position == 3).await;
    wait_until(|| handler.residence().is_some() && location()["status"] == "held_here").await;
    assert_eq!(*transport.tail_starts.lock().unwrap(), [1, 1]);
    for position in [2, 3] {
        assert_eq!(
            store.hub_log_wire(position).unwrap().as_ref(),
            transport.entries.lock().unwrap().get(&(position as u64)),
        );
    }
    assert_eq!(handler.health.log_state.load(Ordering::Acquire), 0);
    assert!(!handler.health.replacement.is_active());
    assert!(handler.require_not_replaced().is_ok());
    assert_eq!(trust(), approved);
    assert!(store.verify().unwrap().ok);
    assert!(store.rebuild().unwrap().replay.ok);
    crate::tests::stop_store_tasks(&handler).await;
    drop(handler);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}
