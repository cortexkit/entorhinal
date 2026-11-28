use super::{super::watch_credentials, *};
use crate::hub_move::{ConnectionState, HubRef, STATUS};

pub(super) struct Replacement {
    rig: Rig,
    leaf_port: u16,
    client_port: u16,
    stream: jetstream::stream::Stream,
    pub(super) kv: kv::Store,
}

impl Replacement {
    pub(super) async fn new() -> Self {
        let mut rig = Rig::new();
        let ports = rig
            .start(
                "replacement",
                &format!(
                    r#"
            server_name: replacement
            jetstream {{ domain: hub, store_dir: {:?} }}
            leafnodes {{ listen: "127.0.0.1:-1", no_advertise: true }}
        "#,
                    rig.dir.join("log").to_string_lossy()
                ),
                true,
            )
            .await;
        let admin = jetstream::new(
            async_nats::connect(format!("127.0.0.1:{}", ports.client))
                .await
                .unwrap(),
        );
        let stream = admin
            .create_stream(jetstream::stream::Config {
                name: LOG_STREAM.into(),
                subjects: vec![LOG_SUBJECT.into()],
                allow_direct: true,
                ..Default::default()
            })
            .await
            .unwrap();
        let kv = admin
            .create_key_value(kv::Config {
                bucket: BUCKET.into(),
                history: 1,
                max_value_size: MAX_KV_VALUE,
                max_bytes: MAX_KV_BYTES,
                ..Default::default()
            })
            .await
            .unwrap();
        Self {
            rig,
            leaf_port: ports.leaf.unwrap(),
            client_port: ports.client,
            stream,
            kv,
        }
    }

    pub(super) async fn leaf(&mut self, node: &Node, name: &str, id: &str) -> Arc<Leaf> {
        self.leaf_for(&node.handler, name, id).await
    }

    pub(super) async fn leaf_for(
        &mut self,
        handler: &ProjectsHandler,
        name: &str,
        id: &str,
    ) -> Arc<Leaf> {
        leaf(
            &mut self.rig,
            self.leaf_port,
            name,
            id,
            handler.health.clone(),
        )
        .await
    }
}

pub(super) fn observe_hub(node: &Node, tag: &str, generation: u64) {
    node.handler.health.hub.movement.observe(ConnectionState {
        hub: Some(HubRef {
            id: tag.repeat(32),
            generation,
        }),
        moving: false,
    });
}

fn status(node: &Node) -> Value {
    result(
        node.handler
            .handle_request(&body(STATUS, json!({})), (99, 1)),
    )
}

pub(super) async fn installed(node: &Node, tag: &str) {
    let id = tag.repeat(32);
    within(async {
        while status(node)["installed_hub_id"] != id {
            assert_ne!(status(node)["state"], "fenced");
            tokio::task::yield_now().await;
        }
    })
    .await;
}

pub(super) async fn start_on_old_hub(rig: &IdentityRig) {
    for node in [&rig.a, &rig.b] {
        node.handler.stop_hub_tail().await;
        observe_hub(node, "ab", 1);
        activate(&node.handler, node.leaf.clone(), &rig.keys);
        installed(node, "ab").await;
    }
    within(async {
        while !rig.a.log.membership_ready() || !rig.b.log.membership_ready() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test]
async fn hub_move_two_caught_up_computers_seed_and_verify() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    AgentOperation::create(1, "Before move".into())
        .plan(&rig.a)
        .append()
        .await
        .unwrap();
    for node in [&rig.a, &rig.b] {
        through(&node.handler, 1).await;
    }
    start_on_old_hub(&rig).await;
    rig.a
        .handler
        .with_store(|store| {
            store.record_hub_kv(
                "epoch",
                1,
                Some((b"unused", Some(&json!({"state":"committed"})))),
                700,
            )?;
            let admitted = store.admit_hub_move("move-2", 700, Some(vec![]))?;
            assert!(matches!(
                admitted,
                entorhinal_core::hub_move::HubMoveAdmission::Admitted(_)
            ));
            // This rig uses fixed epoch test keys rather than a fleet register.
            store.apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute("DELETE FROM hub_committed_epoch", [])?;
                Ok(())
            })?;
            Ok(())
        })
        .unwrap();
    assert!(status(&rig.a)["hold_until_ms"].is_i64());
    let mut target = Replacement::new().await;
    let a = target.leaf(&rig.a, "new-a", A).await;
    let b = target.leaf(&rig.b, "new-b", B).await;
    rig.a.handler.stop_hub_tail().await;
    rig.b.handler.stop_hub_tail().await;
    let replacement = "cd".repeat(32);
    let (_reply, replies) = watch::channel(watch_credentials::HubReply::Named {
        id: replacement.clone(),
        generation: 2,
    });
    // HubClient shares credentials process-wide by module id. Give each fake
    // daemon a separate module so live tests can run together.
    let module = "entorhinal_move_install";
    let (_issuer, connector) = watch_credentials::start_with_hub(
        &target.rig.dir,
        target.client_port,
        A,
        module,
        Some(replies),
        None,
    )
    .await;
    let transport = Hub::new(connector, rig.a.handler.health.clone());
    transport.connect_hub(module).await.unwrap();
    assert_eq!(status(&rig.a)["state"], "seeding");
    assert_eq!(
        rig.a.handler.health.hub.movement.connection().hub,
        Some(HubRef {
            id: replacement,
            generation: 2
        }),
    );
    observe_hub(&rig.b, "cd", 2);
    let (entered, waiting) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *a.head_gate.lock().unwrap() = Some((entered, released));
    let a_log = activate(&rig.a.handler, a, &rig.keys);
    within(waiting).await.unwrap();
    rig.a
        .handler
        .health
        .store_ready
        .store(true, Ordering::Relaxed);
    assert_eq!(status(&rig.a)["state"], "seeding");
    assert_eq!(
        rig.a.handler.health().await.detail.as_deref(),
        Some("hub_seeding")
    );
    let error = a_log
        .writer_episode(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.message.as_str()),
        ("hub_not_ready", "hub is moving")
    );
    let b_log = activate(&rig.b.handler, b, &rig.keys);
    release.send(()).unwrap();
    for node in [&rig.a, &rig.b] {
        installed(node, "cd").await;
    }
    assert!(status(&rig.a).get("hold_until_ms").is_none());
    within(async {
        while !a_log.membership_ready() || !b_log.membership_ready() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        a_log
            .writer_episode(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap(),
        0
    );
    let old = rig.stream.direct_get(1).await.unwrap();
    let new = target.stream.direct_get(1).await.unwrap();
    assert_eq!(old.payload, new.payload);
    assert_eq!(
        new.headers
            .get(NATS_EXPECTED_LAST_SEQUENCE)
            .unwrap()
            .as_str(),
        "0"
    );
    assert!(target.stream.direct_get(2).await.is_err());
}

#[tokio::test]
async fn hub_move_credential_refusal_holds_moves_until_the_hub_reconnects() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let node = &rig.a;
    let named = |generation| watch_credentials::HubReply::Named {
        id: "ab".repeat(32),
        generation,
    };
    let (reply, replies) = watch::channel(named(1));
    let (renew, renew_now) = oneshot::channel();
    let module = "entorhinal_move_refusal";
    let (_issuer, connector) = watch_credentials::start_with_hub(
        &rig._processes.dir,
        rig.hub_port,
        A,
        module,
        Some(replies),
        Some(renew_now),
    )
    .await;
    let hub = Hub::new(connector, node.handler.health.clone());
    let client = hub.connect_hub(module).await.unwrap();
    assert_eq!(status(node)["moves_held"], false);

    reply.send_replace(watch_credentials::HubReply::Moving);
    renew.send(()).unwrap();
    within(async {
        while !matches!(
            client.client(),
            Err(BusError::HubUnavailable(HubUnavailableReason::Moving))
        ) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let failure = hub
        .binding()
        .await
        .err()
        .expect("recovering hub must refuse");
    assert_eq!(failure.0, "hub_unavailable");
    assert_eq!(status(node)["moves_held"], true);

    reply.send_replace(named(2));
    within(async {
        while status(node)["moves_held"] == true {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(client.client().is_ok());
    assert_eq!(
        node.handler
            .health
            .hub
            .movement
            .connection()
            .hub
            .unwrap()
            .generation,
        2
    );
}

#[tokio::test]
async fn hub_move_admit_checks_live_open_moves_and_uses_cache_when_lost() {
    let Some(mut rig) = IdentityRig::new().await else {
        return;
    };
    let node = &rig.b;
    let route = (153, 1);
    node.handler.route_admissions().insert(
        route,
        crate::RouteAdmission::from_bind(Some(subc_protocol::Principal::Direct), None),
    );
    *node.handler.hub_shared_log.lock().unwrap() = Some(node.log.clone());
    const REMOTE: &str = "11111111111111111111111111111111";
    const CACHED: &str = "22222222222222222222222222222222";
    let key = format!("move.{REMOTE}");
    let writer = ClaustrumCredentialResolver::with_target(rig.keys.clone(), 0);
    let value = json!({"v":1,"cut_id":REMOTE,"agent_id":"agent_0123456789abcdef","source":A,"receiver":B,"gen_n":2,"state":"published","participants":[],"reason":null,"detail":null,"cut":{"manifestSha256":"1".repeat(64),"sealedKey":"test-key"}});
    let bytes = crate::fleet_record::prepare(
        &writer,
        rig.keys.as_ref(),
        &crate::fleet_record::Header {
            kind: "move".into(),
            key: key.clone(),
            writer: A.into(),
            writer_ep: 0,
            entry_id: "11".repeat(16),
        },
        &value,
    )
    .await
    .unwrap()
    .into_bytes();
    rig.kv.put(&key, bytes.into()).await.unwrap();
    assert!(node
        .handler
        .with_store(|store| store.hub_kv_cached(&key))
        .unwrap()
        .is_none());

    async fn refuse(node: &Node, route: crate::RouteKey, name: &str, expected: &str) {
        match node
            .handler
            .handle_served_request(
                &body(crate::hub_move::ADMIT, json!({"request_key":name})),
                route,
            )
            .await
        {
            HandlerOutcome::ErrorWithDetail { code, detail, .. } => {
                assert_eq!(code, "agent_move_open");
                assert_eq!(detail["moves"], json!([expected]));
            }
            outcome => panic!("expected {expected} to block admission, got {outcome:?}"),
        }
    }
    refuse(node, route, "live", REMOTE).await;
    node.handler
        .with_store(|store| {
            store.record_hub_kv(
                &format!("move.{CACHED}"),
                7,
                Some((b"fixture", Some(&json!({"state":"published"})))),
                700,
            )
        })
        .unwrap();
    rig._processes.children[0].kill().unwrap();
    rig._processes.children[0].wait().unwrap();
    refuse(node, route, "lost", CACHED).await;
}

#[tokio::test]
async fn hub_move_behind_winner_gets_the_verbatim_suffix() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    start_on_old_hub(&rig).await;
    AgentOperation::create(1, "Prefix".into())
        .plan(&rig.a)
        .append()
        .await
        .unwrap();
    through(&rig.a.handler, 1).await;
    through(&rig.b.handler, 1).await;
    rig.b.handler.stop_hub_tail().await;
    AgentOperation::create(2, "Suffix".into())
        .plan(&rig.a)
        .append()
        .await
        .unwrap();
    through(&rig.a.handler, 2).await;
    rig.a.handler.stop_hub_tail().await;
    let mut target = Replacement::new().await;
    let b = target.leaf(&rig.b, "behind", B).await;
    observe_hub(&rig.b, "cd", 2);
    activate(&rig.b.handler, b, &rig.keys);
    installed(&rig.b, "cd").await;
    assert!(target.stream.direct_get(2).await.is_err());
    let a = target.leaf(&rig.a, "ahead", A).await;
    observe_hub(&rig.a, "cd", 2);
    activate(&rig.a.handler, a, &rig.keys);
    installed(&rig.a, "cd").await;
    through(&rig.b.handler, 2).await;
    for sequence in [1, 2] {
        let old = rig.stream.direct_get(sequence).await.unwrap();
        let new = target.stream.direct_get(sequence).await.unwrap();
        assert_eq!(old.payload, new.payload);
        assert_eq!(
            new.headers
                .get(NATS_EXPECTED_LAST_SEQUENCE)
                .unwrap()
                .as_str(),
            (sequence - 1).to_string()
        );
        for node in [&rig.a, &rig.b] {
            assert_eq!(
                node.handler
                    .with_store(|store| store.hub_log_wire(BASE + sequence as i64))
                    .unwrap()
                    .unwrap(),
                new.payload
            );
        }
    }
}

#[tokio::test]
async fn hub_move_mismatched_prefix_fences_without_appending() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    start_on_old_hub(&rig).await;
    for index in [1, 2] {
        AgentOperation::create(index, format!("Log entry {index}"))
            .plan(&rig.a)
            .append()
            .await
            .unwrap();
        through(&rig.a.handler, index).await;
    }
    rig.a.handler.stop_hub_tail().await;
    let mut target = Replacement::new().await;
    let a = target.leaf(&rig.a, "conflict", A).await;
    let first = rig.stream.direct_get(1).await.unwrap();
    let first_id = UnverifiedRecord::parse(LOG_SUBJECT, &first.payload)
        .unwrap()
        .header()
        .entry_id
        .clone();
    a.session()
        .seed_append(
            first.payload.to_vec(),
            0,
            &first_id,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
    a.session()
        .seed_append(
            b"different bytes".to_vec(),
            1,
            "not-local",
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
    observe_hub(&rig.a, "cd", 2);
    activate(&rig.a.handler, a, &rig.keys);
    within(async {
        while status(&rig.a)["state"] != "fenced" {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(status(&rig.a)["installed_hub_id"], "ab".repeat(32));
    assert!(target.stream.direct_get(3).await.is_err());
}

async fn cache_value(
    rig: &IdentityRig,
    node: &Node,
    key: &str,
    kind: &str,
    value: Value,
    index: u64,
) -> Vec<u8> {
    let signer = ClaustrumCredentialResolver::with_target(rig.keys.clone(), 0);
    let bytes = crate::fleet_record::prepare(
        &signer,
        rig.keys.as_ref(),
        &crate::fleet_record::Header {
            kind: kind.into(),
            key: key.into(),
            writer: A.into(),
            writer_ep: 0,
            entry_id: format!("{index:032x}"),
        },
        &value,
    )
    .await
    .unwrap()
    .into_bytes();
    node.handler
        .with_store(|store| store.record_hub_kv(key, index, Some((&bytes, Some(&value))), 700))
        .unwrap();
    bytes
}

#[tokio::test]
async fn hub_move_higher_signed_claim_generation_wins_and_roles_are_not_copied() {
    let Some(mut rig) = IdentityRig::new().await else {
        return;
    };
    start_on_old_hub(&rig).await;
    let key = "residence.agent_0123456789abcdef";
    let low = cache_value(
        &rig,
        &rig.a,
        key,
        "residence",
        json!({"v":1,"writer":A,"holder":A,"holder_ep":0,"gen":1,"forced":false}),
        19,
    )
    .await;
    let high = cache_value(
        &rig,
        &rig.b,
        key,
        "residence",
        json!({"v":1,"writer":A,"holder":B,"holder_ep":0,"gen":2,"forced":true}),
        2,
    )
    .await;
    let role = "dreamer.pj-16a17c32f5e0199b";
    let role_key = format!("role.{role}");
    cache_value(&rig, &rig.b, &role_key, "role", json!({"gen":11}), 99).await;
    let mut target = Replacement::new().await;
    let mut installed_b = None;
    for (node, name, id, want) in [(&rig.a, "low", A, low), (&rig.b, "high", B, high)] {
        node.handler.stop_hub_tail().await;
        let transport = target.leaf(node, name, id).await;
        observe_hub(node, "cd", 2);
        let log = activate(&node.handler, transport.clone(), &rig.keys);
        installed(node, "cd").await;
        assert_eq!(target.kv.get(key).await.unwrap().unwrap(), want);
        if id == B {
            installed_b = Some((transport, log));
        }
    }
    assert!(target.kv.get(&role_key).await.unwrap().is_none());
    assert_eq!(
        rig.b
            .handler
            .with_store(|store| store.role_gen_high_water(role))
            .unwrap(),
        11
    );
    (rig.b.leaf, rig.b.log) = installed_b.unwrap();
    super::residence::residence(&rig.b, Arc::new(super::residence::Image::default()));
    assert_eq!(super::residence::retake_role(rig.b.handler, role).await, 12);
}
