use super::*;

#[tokio::test]
async fn hub_vouch_idle_publisher_wakes_for_person_verified_roster_change() {
    let b_keys = TestKeys::with_seed(41);
    let mut peer = PeerAnchor {
        fingerprint: B.into(),
        verified_by_person: false,
        ..anchor(B, &b_keys)
    };
    let (_scratch, mut tail) = tail_with(0, A, vec![peer.clone()]);
    let deadline = Instant::now() + READ_BUDGET;
    let mut own_key = key_body(A, &tail.link.trust, &[&tail.link.trust]);
    own_key["fingerprint"] = json!(tail.link.peers.own_fingerprint().await.unwrap());
    let first = signed_with(
        tail.link.signer.as_ref(),
        tail.link.vault.as_ref(),
        1,
        (A, 0),
        "member.key",
        own_key,
        1,
    )
    .await;
    put(&tail, &first);
    tail.reconnect().await.unwrap();
    assert!(tail.apply(first).await.unwrap());
    tail.health.hub_membership.store(2, Ordering::Release);
    // The test runs A's publisher without a node advertisement for A.
    // While applying a join, the capability check excludes the local computer.
    tail.health
        .hub
        .movement
        .join_applying
        .store(true, Ordering::Release);
    let log = IdentityLog {
        permission_recovery: tail.permission_recovery.clone(),
        link: tail.link.clone(),
        sql: tail.sql.clone(),
        health: tail.health.clone(),
        writer: tail.writer.clone(),
        commits: tail.commits.clone(),
        box_id: A.parse().unwrap(),
        base: tail.base,
        membership: tail.membership.clone(),
        linked: tail.linked.clone(),
        epoch: None,
    };
    assert!(log.membership.publication(1).is_none());
    assert!(log
        .membership
        .next_vouch(1, deadline)
        .await
        .unwrap()
        .is_none());
    let (cursor, updates) = watch::channel(Some(1));
    tail.link
        .transport
        .reconcile_writes
        .store(true, Ordering::Release);
    let publisher = KeyPublisher(log).run(updates);
    tokio::pin!(publisher);
    assert!(futures_util::poll!(&mut publisher).is_pending());
    assert_eq!(tail.link.transport.log_head(deadline).await.unwrap(), 1);

    peer.verified_by_person = true;
    assert!(tail
        .membership
        .refresh_peers(vec![peer.clone()], deadline)
        .await
        .unwrap());
    // Don't send a cursor update here: the quiet log should acquire a vouch
    // solely because the roster now says a person verified B.
    let transport = &tail.link.transport;
    tokio::select! {
        () = &mut publisher => panic!("the publisher stopped"),
        () = wait_until(|| transport.entries.lock().unwrap().len() == 2) => (),
    }
    let bytes = transport.log_entry(2, deadline).await.unwrap().unwrap();
    let record = UnverifiedRecord::parse(LOG_KEY, &bytes).unwrap();
    assert_eq!(
        record.header().kind,
        entorhinal_core::hub_store::MEMBER_VOUCH
    );
    let (_, record) = tail
        .membership
        .verify_log(record, 2, deadline)
        .await
        .unwrap();
    let body: Value =
        serde_json::from_slice(&record.open(tail.link.vault.as_ref()).await.unwrap()).unwrap();
    assert_eq!(body["box_id"], B);
    assert!(tail
        .apply(LogDelivery { sequence: 2, bytes })
        .await
        .unwrap());
    tail.membership.discover_cached(2, deadline).await.unwrap();
    cursor.send_replace(Some(2));
    assert!(!tail
        .membership
        .refresh_peers(vec![peer], deadline)
        .await
        .unwrap());
    assert!(futures_util::poll!(&mut publisher).is_pending());
    drop(cursor);
    publisher.await;
    assert_eq!(tail.link.transport.log_head(deadline).await.unwrap(), 2);
}
