use super::*;

async fn stop(node: &EpochNode) {
    let tail = node
        .node
        .handler
        .hub_tail_task
        .lock()
        .unwrap()
        .take()
        .unwrap();
    tail.abort();
    assert!(tail.await.unwrap_err().is_cancelled());
}

async fn snapshot(node: &EpochNode) {
    let landed = node.node.log.write_epoch_step(
        "join-test-snapshot", "join-test-snapshot", &hub_write::Step {
            name: "shared.snapshot".into(), key: LOG_SUBJECT.into(), expected: 0,
            payload: hub_write::Payload::Record {
                kind: "shared.snapshot".into(),
                body: json!({"op":"shared.snapshot","snapshot_id":"initial","part":1,"parts":1,"tables":{}}),
                snapshot_id: None,
            },
        }, deadline(),
    ).await.unwrap();
    within(through(&node.node.handler, landed.position.unwrap())).await;
}

async fn read_body(rig: &IdentityRig, key: &str) -> Value {
    let bytes = rig.kv.get(key).await.unwrap().unwrap();
    UnverifiedRecord::parse(key, &bytes)
        .unwrap()
        .unsealed()
        .unwrap()
        .clone()
}

async fn membership_records(rig: &IdentityRig, kind: &str, box_id: &str) -> Vec<(u64, u64, Value)> {
    let leaf = &rig.a.leaf;
    let mut matches = Vec::new();
    for position in 1..=leaf.log_head(deadline()).await.unwrap() {
        let bytes = leaf.log_entry(position, deadline()).await.unwrap().unwrap();
        let record = UnverifiedRecord::parse(LOG_SUBJECT, &bytes).unwrap();
        if record.header().kind == kind && record.unsealed().unwrap()["box_id"] == box_id {
            matches.push((
                position,
                record.header().writer_ep,
                record.unsealed().unwrap().clone(),
            ));
        }
    }
    matches
}

async fn install_request(rig: &IdentityRig, node: &EpochNode, body: Value) -> Vec<u8> {
    let box_id = node.node.log.box_id.to_string();
    let key = format!("wrapreq.{box_id}");
    let bytes = signed_kv(rig, node, &key, 0, &body).await;
    rig.kv.put(&key, bytes.clone().into()).await.unwrap();
    bytes
}

async fn signed_kv(
    rig: &IdentityRig,
    node: &EpochNode,
    key: &str,
    episode: u64,
    body: &Value,
) -> Vec<u8> {
    let signer = ClaustrumCredentialResolver::with_target(rig.keys.clone(), 0);
    let record = crate::fleet_record::prepare(
        &signer,
        node.vault.as_ref(),
        &crate::fleet_record::Header {
            key: key.into(),
            kind: key.split('.').next().unwrap().into(),
            writer: node.node.log.box_id.to_string(),
            writer_ep: episode,
            entry_id: hub_write::new_op_id().unwrap(),
        },
        body,
    )
    .await
    .unwrap();
    record.into_bytes()
}

async fn rotate(node: &EpochNode, id: &str, removal: &str) {
    node.controller
        .deliver(&event(id, removal), deadline())
        .await
        .unwrap();
}

#[tokio::test]
async fn hub_cutover_idle_has_no_join_poll() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let (_, a, _b) = devices(&rig).await;
    snapshot(&a).await;
    // Applying the first snapshot enables both identity-log key publishers.
    // Wait for their initial writes to be applied on A before measuring A's traffic.
    for box_id in [A, B] {
        let sequence = within(async {
            loop {
                if let Some((sequence, _, _)) =
                    membership_records(&rig, "member.key", box_id).await.first()
                {
                    break *sequence;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        within(through(&a.node.handler, sequence)).await;
    }
    a.node.leaf.requests.lock().unwrap().clear();
    let (settled, startup) = oneshot::channel();
    let _watch = a.watch_with_startup_observer(Some(settled));
    within(startup)
        .await
        .expect("epoch watch stopped during startup");
    {
        let mut requests = a.node.leaf.requests.lock().unwrap();
        assert!(
            requests.contains(&format!("fence:wrapreq.{A}")),
            "startup did not check the local wrap request: {requests:?}"
        );
        requests.clear();
    }
    // Use wall time for the real NATS sockets. 4.1 s crosses two deadlines of the
    // 2 s join timer this controller used to run, so a timer would show here.
    sleep(Duration::from_millis(4_100)).await;
    let requests = a.node.leaf.requests.lock().unwrap();
    assert!(
        requests.is_empty(),
        "idle hub issued requests: {requests:?}"
    );
}

#[tokio::test]
async fn hub_cutover_wrap_request_wakes_and_retries_only_failure() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let (_, a, b) = devices(&rig).await;
    snapshot(&a).await;
    let _watch = a.watch();
    let req = "6f".repeat(16);
    a.vault.state.lock().unwrap().fail_next_join_wrap = true;
    install_request(&rig, &b, json!({"v":1,"request_id":req})).await;
    let manifest = format!("wrapjoin.{B}.{req}");
    // The first attempt is driven by the request delivery, not a tick. The
    // failed attempt alone schedules the next one, one second later.
    tokio::time::timeout(Duration::from_millis(800), async {
        while a.vault.state.lock().unwrap().join_wrap_attempts == 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(rig.kv.get(&manifest).await.unwrap().is_none());
    within(async {
        while rig.kv.get(&manifest).await.unwrap().is_none() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(a.vault.state.lock().unwrap().join_wrap_attempts, 2);
    sleep(Duration::from_millis(100)).await;
    a.node.leaf.requests.lock().unwrap().clear();
    sleep(Duration::from_millis(2_100)).await;
    assert_eq!(a.vault.state.lock().unwrap().join_wrap_attempts, 2);
    assert!(a.node.leaf.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn hub_join_wiped_removed_box_discovers_closure_and_publishes_its_new_episode_key() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let (fleet, a, b) = devices(&rig).await;
    snapshot(&a).await;
    within(async {
        while membership_records(&rig, "member.key", B).await.is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    stop(&b).await;
    let stale = "0".repeat(32);
    install_request(&rig, &b, json!({"v":1,"request_id":stale})).await;
    roster(&fleet, &rig, &[A, C, D]);
    // Lose the minter after KV commit but before member.removed reaches the log.
    kill_minter_at(&a, "epoch.commit:", event(B, "600:permanent:12")).await;
    assert_eq!(a.fence().await, 2);
    assert!(history(&rig).await.is_empty());
    roster(&fleet, &rig, &[A, B, C, D]);
    a.controller.joins(deadline()).await.unwrap();
    assert!(!register(&rig).await["recipients"]
        .as_array()
        .unwrap()
        .contains(&json!(B)));
    assert!(a.vault.state.lock().unwrap().joins_served.is_empty());
    let watch = a.watch();
    within(async {
        while history(&rig).await.is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    drop(watch);
    a.controller.joins(deadline()).await.unwrap();
    assert!(!register(&rig).await["recipients"]
        .as_array()
        .unwrap()
        .contains(&json!(B)));
    assert!(membership_records(&rig, "member.admitted", B)
        .await
        .is_empty());
    AgentOperation::create(50, "Before admission".into())
        .plan(&a.node)
        .append()
        .await
        .unwrap();

    let wiped = EpochNode::start(&rig, "removed-and-wiped", b.node.leaf.clone(), fleet, None);
    let request = format!("wrapreq.{B}");
    wiped.controller.joins(deadline()).await.unwrap();
    let body = read_body(&rig, &request).await;
    assert_ne!(body["request_id"], stale);
    assert_eq!(body["after_removal_id"], "600:permanent:12");
    assert_eq!(
        wiped.node.log.applied_sequence(deadline()).await.unwrap(),
        0
    );
    a.controller.joins(deadline()).await.unwrap();
    assert!(register(&rig).await["recipients"]
        .as_array()
        .unwrap()
        .contains(&json!(B)));
    assert_eq!(membership_records(&rig, "member.key", B).await.len(), 1);
    assert!(wiped.node.log.writer_episode(deadline()).await.is_err());
    let admitted = membership_records(&rig, "member.admitted", B).await;
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].2["request_id"], body["request_id"]);
    within(through(&a.node.handler, admitted[0].0)).await;
    let probe_key = format!("wrapjoin.{A}.verification-probe");
    let probe = signed_kv(&rig, &wiped, &probe_key, 1, &json!({"v":1})).await;
    let sight = crate::hub_membership::Sight::ReplacesCached;
    assert_eq!(
        a.node
            .log
            .verify_kv(&probe_key, &probe, sight, deadline())
            .await
            .err()
            .unwrap()
            .code,
        // The readmitted computer's new key isn't published in its new
        // episode yet, so its record can't be checked yet: it is held as
        // an unknown writer, not refused as forged.
        "writer_unknown"
    );
    let _watch = wiped.watch();
    within(async {
        while wiped.node.log.writer_episode(deadline()).await.ok() != Some(1) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let keys = membership_records(&rig, "member.key", B).await;
    assert_eq!(keys.len(), 2);
    assert!(keys[1].0 > admitted[0].0);
    assert_eq!(keys[1].1, 1);
    within(through(&a.node.handler, keys[1].0)).await;
    assert!(
        a.node
            .log
            .verify_kv(&probe_key, &probe, sight, deadline())
            .await
            .unwrap()
            .writer_current
    );
    let old_episode = signed_kv(&rig, &wiped, &probe_key, 0, &json!({"v":1})).await;
    assert_eq!(
        a.node
            .log
            .verify_kv(&probe_key, &old_episode, sight, deadline())
            .await
            .err()
            .unwrap()
            .code,
        "member_episode_invalid"
    );
    assert_eq!(
        wiped.vault.state.lock().unwrap().joins_imported,
        [vec![1, 2]]
    );
    a.controller.joins(deadline()).await.unwrap();
    assert_eq!(
        membership_records(&rig, "member.admitted", B).await.len(),
        1
    );
    wiped.controller.joins(deadline()).await.unwrap();
    assert!(rig.kv.get(&request).await.unwrap().is_none());
    assert!(wiped
        .node
        .leaf
        .join_keys(&format!("wrapjoin.{B}."), deadline())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn hub_join_wiped_paired_box_imports_256_epochs_from_one_manifest() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let (fleet, a, b) = devices(&rig).await;
    stop(&b).await;
    let epochs: Vec<_> = (1..=256).collect();
    a.vault.state.lock().unwrap().held.extend(&epochs);
    a.node
        .log
        .sql
        .test_store()
        .record_hub_held_epochs(
            entorhinal_core::hub_store::HubEpochSource::Join("all-epochs"),
            &epochs,
        )
        .unwrap();
    let revision = rig.kv.entry("epoch").await.unwrap().unwrap().revision;
    let recipients = json!([A, B, C, D]);
    a.node
        .log
        .write_epoch_step(
            "epoch-capacity",
            "epoch-capacity",
            &hub_write::Step {
                name: "epoch".into(),
                key: "epoch".into(),
                expected: revision,
                payload: hub_write::Payload::Record {
                    kind: "epoch".into(),
                    snapshot_id: None,
                    body: json!({"e":256,"state":"committed","minter":A,
                "mint_id":URL_SAFE_NO_PAD.encode([9; 16]),"base_e":255,
                "base_mint_id":URL_SAFE_NO_PAD.encode([8; 16]),
                "base_recipients":recipients,"recipients":recipients,"removed":[]}),
                },
            },
            deadline(),
        )
        .await
        .unwrap();
    let old_id = "0".repeat(32);
    install_request(&rig, &b, json!({"v":1,"request_id":old_id})).await;
    let wiped = EpochNode::start(&rig, "capacity-wipe", b.node.leaf.clone(), fleet, None);
    wiped.controller.joins(deadline()).await.unwrap();
    let key = format!("wrapreq.{B}");
    let request = read_body(&rig, &key).await;
    let id = request["request_id"].as_str().unwrap();
    assert_ne!(id, old_id);
    assert!(request.get("after_removal_id").is_none());
    a.controller.joins(deadline()).await.unwrap();
    let manifest_key = format!("wrapjoin.{B}.{id}");
    let manifest = read_body(&rig, &manifest_key).await;
    assert_eq!(manifest["through_epoch"], 256);
    let count = manifest["parts"].as_u64().unwrap();
    assert!(count > 1);
    for i in 0..count {
        let part = rig
            .kv
            .get(format!("{manifest_key}.{A}.{i}"))
            .await
            .unwrap()
            .unwrap();
        assert!(part.len() <= 12 * 1024);
    }
    let first = format!("{manifest_key}.{A}.0");
    let intact = rig.kv.get(&first).await.unwrap().unwrap();
    let mut corrupt = read_body(&rig, &first).await;
    corrupt["data"] = URL_SAFE_NO_PAD
        .encode(b"not the signed digest's data")
        .into();
    rig.kv
        .put(
            &first,
            signed_kv(&rig, &a, &first, 0, &corrupt).await.into(),
        )
        .await
        .unwrap();
    assert_eq!(
        wiped.controller.joins(deadline()).await.unwrap_err().code,
        "record_invalid"
    );
    assert!(wiped.vault.state.lock().unwrap().joins_imported.is_empty());
    rig.kv.put(&first, intact).await.unwrap();
    wiped.controller.joins(deadline()).await.unwrap();
    assert_eq!(a.vault.state.lock().unwrap().joins_served.len(), 1);
    assert_eq!(wiped.vault.state.lock().unwrap().joins_imported, [epochs]);
    assert_eq!(wiped.fence().await, 256);
    assert!(rig.kv.get(&key).await.unwrap().is_none());
    assert!(membership_records(&rig, "member.admitted", B)
        .await
        .is_empty());
}

#[tokio::test]
async fn hub_move_restarts_join_requests_and_a_non_minter_serves_the_missing_key() {
    use super::super::hub_move::{installed, observe_hub, Replacement};

    let Some(mut rig) = IdentityRig::new().await else {
        return;
    };
    let (fleet, a, mut holder) = devices(&rig).await;
    let leaf_port = rig.leaf_port;
    let joining_leaf = leaf(
        &mut rig._processes,
        leaf_port,
        "joining-old",
        C,
        Arc::new(HealthGauges::default()),
    )
    .await;
    let mut joiner = EpochNode::new(&rig, "new-hub-joiner", joining_leaf, fleet, None).await;
    assert!(joiner.vault.state.lock().unwrap().held.is_empty());
    let cached = holder
        .node
        .log
        .sql
        .test_store()
        .hub_kv_cached("epoch")
        .unwrap()
        .unwrap();
    assert_eq!(cached.body.as_ref().unwrap()["minter"], A);
    joiner
        .node
        .log
        .sql
        .test_store()
        .record_hub_kv(
            "epoch",
            cached.revision,
            Some((cached.value.as_deref().unwrap(), cached.body.as_ref())),
            700,
        )
        .unwrap();
    let mut target = Replacement::new().await;
    let mut watches = Vec::new();
    for (node, name, id) in [(&mut holder, "holder", B), (&mut joiner, "joining", C)] {
        stop(node).await;
        node.node
            .handler
            .with_store(|store| store.record_first_hub_id(&"ab".repeat(32)))
            .unwrap();
        node.node
            .handler
            .health
            .hub
            .movement
            .set_installed(Some("ab".repeat(32)));
        let transport = target.leaf(&node.node, name, id).await;
        let (entered, waiting) = oneshot::channel();
        let (release, released) = oneshot::channel();
        *transport.head_gate.lock().unwrap() = Some((entered, released));
        observe_hub(&node.node, "cd", 2);
        node.node.leaf = transport;
        node.node.log = EpochNode::activate(&rig, &node.node.handler, &node.node.leaf, &node.vault);
        node.controller = Controller::new(node.node.log.clone()).unwrap();
        within(waiting).await.unwrap();
        watches.push(node.watch());
        release.send(()).unwrap();
        installed(&node.node, "cd").await;
    }
    within(async {
        while joiner.vault.state.lock().unwrap().joins_imported.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(joiner.fence().await, 1);
    assert_eq!(holder.vault.state.lock().unwrap().joins_served.len(), 1);
    assert!(a.vault.state.lock().unwrap().joins_served.is_empty());
    assert!(joiner
        .node
        .leaf
        .join_keys("wrap.", deadline())
        .await
        .unwrap()
        .is_empty());
    assert!(target.kv.get("epoch").await.unwrap().is_some());
}

#[tokio::test]
async fn hub_move_epoch_seed_compares_pending_base_and_requeues_the_losing_removal() {
    use super::super::hub_move::{installed, observe_hub, Replacement};

    async fn move_to(
        rig: &IdentityRig,
        replacement: &mut Replacement,
        node: &mut EpochNode,
        name: &str,
    ) {
        stop(node).await;
        node.node
            .handler
            .with_store(|store| store.record_first_hub_id(&"ab".repeat(32)))
            .unwrap();
        let id = node.vault.own.clone();
        let transport = replacement.leaf(&node.node, name, &id).await;
        observe_hub(&node.node, "cd", 2);
        node.node.leaf = transport;
        node.node.log = EpochNode::activate(rig, &node.node.handler, &node.node.leaf, &node.vault);
        node.controller = Controller::new(node.node.log.clone()).unwrap();
        installed(&node.node, "cd").await;
        if id != C {
            within(async {
                while !node.node.log.membership_ready() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
        }
    }

    let Some(mut rig) = IdentityRig::new().await else {
        return;
    };
    let (fleet, mut ahead, mut stale) = devices(&rig).await;
    fleet.supports_excluded.store(true, Ordering::Release);
    let leaf_port = rig.leaf_port;
    let low_leaf = leaf(
        &mut rig._processes,
        leaf_port,
        "low-old",
        C,
        Arc::new(HealthGauges::default()),
    )
    .await;
    let mut low = EpochNode::new(&rig, "low-before-cut", low_leaf, fleet, None).await;
    assert_eq!(low.fence().await, 1);
    let mut target = Replacement::new().await;
    move_to(&rig, &mut target, &mut stale, "stale-first").await;

    // The old hub reaches epoch 2 without the first installer seeing it.
    ahead
        .controller
        .deliver(&event(C, "old-hub-removal"), deadline())
        .await
        .unwrap();
    assert_eq!(ahead.fence().await, 2);

    let (parked, parked_rx) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let (cas, cas_rx) = oneshot::channel();
    *stale.node.leaf.epoch_gate.lock().unwrap() = Some((
        "epoch.commit:".into(),
        Gate::HoldKv {
            held: parked,
            release: release_rx,
            settled: cas,
        },
    ));
    let worker = stale.controller.clone();
    let rotation = tokio::spawn(async move {
        worker
            .deliver(&event(D, "requeued-removal"), deadline())
            .await
    });
    within(parked_rx).await.unwrap();
    assert_eq!(stale.fence().await, 1);
    let pending = target.kv.get("epoch").await.unwrap().unwrap();
    let losing = UnverifiedRecord::parse("epoch", &pending)
        .unwrap()
        .unsealed()
        .unwrap()["mint_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // A computer with only the base epoch must not interrupt a new-hub mint.
    move_to(&rig, &mut target, &mut low, "equal-base").await;
    assert_eq!(target.kv.get("epoch").await.unwrap().unwrap(), pending);

    // A newer committed epoch supersedes the stale mint at the same epoch number.
    move_to(&rig, &mut target, &mut ahead, "higher-seed").await;
    let winning = target.kv.get("epoch").await.unwrap().unwrap();
    let record = UnverifiedRecord::parse("epoch", &winning).unwrap();
    let epoch = record.unsealed().unwrap();
    assert_eq!(epoch["e"], 2);
    assert_eq!(epoch["state"], "committed");
    assert_ne!(epoch["mint_id"], losing);
    release.send(()).unwrap();
    assert_eq!(within(cas_rx).await.unwrap().unwrap_err(), "revision_moved");
    assert!(within(rotation).await.unwrap().is_err());
    assert_eq!(stale.vault.state.lock().unwrap().discards, [losing]);
    assert!(!stale.vault.state.lock().unwrap().commits.contains(&2));
    assert_eq!(
        stale
            .node
            .log
            .sql
            .test_store()
            .requeued_hub_removals()
            .unwrap()
            .len(),
        1
    );

    let _watches = [ahead.watch(), stale.watch()];
    let committed = within(async {
        loop {
            let bytes = target.kv.get("epoch").await.unwrap().unwrap();
            let record = UnverifiedRecord::parse("epoch", &bytes).unwrap();
            let body = record.unsealed().unwrap();
            if body["e"] == 3 && body["state"] == "committed" {
                break body.clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        committed["removed"],
        json!([{"box":D,"removal_id":"requeued-removal"}])
    );
    assert!(!committed["recipients"]
        .as_array()
        .unwrap()
        .contains(&json!(D)));
    let mint = committed["mint_id"].as_str().unwrap();
    assert!(target
        .kv
        .get(format!("wrap.3.{mint}.{D}"))
        .await
        .unwrap()
        .is_none());
    within(async {
        while !stale.vault.state.lock().unwrap().commits.contains(&3) {
            tokio::task::yield_now().await;
        }
    })
    .await;

    // Accepting a newer epoch consumed the install marker. A subsequent
    // rotation must still reject a same-epoch winner that drops a removal.
    let (parked, parked_rx) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let (cas, _cas_rx) = oneshot::channel();
    *stale.node.leaf.epoch_gate.lock().unwrap() = Some((
        "epoch.commit:".into(),
        Gate::HoldKv {
            held: parked,
            release: release_rx,
            settled: cas,
        },
    ));
    let worker = stale.controller.clone();
    let outside =
        tokio::spawn(async move { worker.deliver(&event(A, "later-removal"), deadline()).await });
    within(parked_rx).await.unwrap();
    assert_eq!(stale.fence().await, 3);
    let pending = target.kv.get("epoch").await.unwrap().unwrap();
    let record = UnverifiedRecord::parse("epoch", &pending).unwrap();
    let mut body = record.unsealed().unwrap().clone();
    body["mint_id"] = json!(URL_SAFE_NO_PAD.encode([0xee; 16]));
    body["minter"] = json!(A);
    body["state"] = json!("committed");
    body["removed"] = json!([]);
    body["recipients"] = body["base_recipients"].clone();
    target
        .kv
        .put(
            "epoch",
            signed_kv(&rig, &ahead, "epoch", 0, &body).await.into(),
        )
        .await
        .unwrap();
    release.send(()).unwrap();
    let error = within(outside).await.unwrap().unwrap_err();
    assert_eq!(error.code, "record_invalid");
    assert_eq!(stale.vault.state.lock().unwrap().discards.len(), 1);
}

#[tokio::test]
async fn hub_join_two_rotations_before_import_trigger_a_fresh_request() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let (fleet, a, b) = devices(&rig).await;
    stop(&b).await;
    let mut wiped = EpochNode::new(
        &rig,
        "two-rotations-wipe",
        b.node.leaf.clone(),
        fleet.clone(),
        None,
    )
    .await;
    let key = format!("wrapreq.{B}");
    wiped.controller.joins(deadline()).await.unwrap();
    let first = read_body(&rig, &key).await;
    a.controller.joins(deadline()).await.unwrap();
    let old_manifest = format!("wrapjoin.{B}.{}", first["request_id"].as_str().unwrap());
    assert_eq!(read_body(&rig, &old_manifest).await["through_epoch"], 1);
    stop(&wiped).await;

    roster(&fleet, &rig, &[A, B, D]);
    rotate(&a, C, "700:permanent:13").await;
    let middle = AgentOperation::create(51, "Middle epoch".into())
        .plan(&a.node)
        .append()
        .await
        .unwrap()
        .position
        .unwrap();
    roster(&fleet, &rig, &[A, B]);
    rotate(&a, D, "701:permanent:13").await;
    assert_eq!(register(&rig).await["e"], 3);
    wiped.controller.joins(deadline()).await.unwrap();
    assert_eq!(wiped.vault.state.lock().unwrap().joins_imported, [vec![1]]);
    assert!(!wiped.vault.state.lock().unwrap().held.contains(&2));
    assert!(wiped.node.log.applied_sequence(deadline()).await.unwrap() < middle);
    assert_ne!(
        first["request_id"],
        read_body(&rig, &key).await["request_id"]
    );
    assert!(rig.kv.get(&old_manifest).await.unwrap().is_some());
    a.controller.joins(deadline()).await.unwrap();
    let restarted = EpochNode::activate(&rig, &wiped.node.handler, &wiped.node.leaf, &wiped.vault);
    wiped.controller = Controller::new(restarted.clone()).unwrap();
    wiped.node.log = restarted;
    wiped.controller.joins(deadline()).await.unwrap();
    within(through(&wiped.node.handler, middle)).await;
    within(async {
        while !wiped.node.log.membership_ready() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    wiped.controller.joins(deadline()).await.unwrap();
    assert_eq!(
        wiped.vault.state.lock().unwrap().joins_imported,
        [vec![1], vec![1, 2, 3]]
    );
    assert!(rig.kv.get(&key).await.unwrap().is_none());
    assert!(rig.kv.get(&old_manifest).await.unwrap().is_none());
    assert!(membership_records(&rig, "member.admitted", B)
        .await
        .is_empty());
}

#[tokio::test]
async fn hub_join_new_vault_rotates_when_a_removed_peer_is_already_repaired() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let (fleet, a, b) = devices(&rig).await;
    fleet.supports_excluded.store(true, Ordering::Release);
    // Pairing races ahead of this removal delivery: C must not get a new wrap.
    rotate(&a, C, "800:permanent:14").await;
    assert_eq!(
        a.vault.state.lock().unwrap().mint_exclusions,
        [vec![], vec![format!("fed-computer:{C}")]]
    );
    let committed = register(&rig).await;
    assert_eq!(committed["e"], 2);
    assert!(!committed["recipients"]
        .as_array()
        .unwrap()
        .contains(&json!(C)));
    assert!(rig
        .kv
        .get(format!(
            "wrap.2.{}.{C}",
            committed["mint_id"].as_str().unwrap()
        ))
        .await
        .unwrap()
        .is_none());
    assert_eq!(b.fence().await, 2);
}

#[tokio::test]
async fn hub_join_competing_responders_keep_only_the_winning_parts() {
    let Some(mut rig) = IdentityRig::new().await else {
        return;
    };
    let c_leaf = leaf(
        &mut rig._processes,
        rig.leaf_port,
        "leaf-c",
        C,
        Arc::default(),
    )
    .await;
    let (fleet, a, b) = devices(&rig).await;
    let c = EpochNode::new(&rig, "joiner-c", c_leaf, fleet, None).await;
    c.controller.joins(deadline()).await.unwrap();
    let request = read_body(&rig, &format!("wrapreq.{C}")).await;
    let id = request["request_id"].as_str().unwrap();
    let key = format!("wrapjoin.{C}.{id}");
    let race = Arc::new(Barrier::new(2));
    for responder in [&a, &b] {
        *responder.node.leaf.epoch_gate.lock().unwrap() =
            Some(("join.manifest:".into(), Gate::Race(race.clone())));
    }
    let (one, two) = within(async {
        tokio::join!(
            a.controller.joins(deadline()),
            b.controller.joins(deadline())
        )
    })
    .await;
    one.unwrap();
    two.unwrap();
    assert_eq!(a.vault.state.lock().unwrap().joins_served.len(), 1);
    assert_eq!(b.vault.state.lock().unwrap().joins_served.len(), 1);
    let manifest = read_body(&rig, &key).await;
    let winner = manifest["responder"].as_str().unwrap();
    assert_eq!(
        c.node
            .leaf
            .join_keys(&format!("{key}."), deadline())
            .await
            .unwrap(),
        [format!("{key}.{winner}.0")]
    );
    c.controller.joins(deadline()).await.unwrap();
    assert_eq!(c.vault.state.lock().unwrap().joins_imported, [vec![1]]);
    assert!(c
        .node
        .leaf
        .join_keys(&format!("wrapjoin.{C}."), deadline())
        .await
        .unwrap()
        .is_empty());
}
