use super::*;
use crate::role_leases::Backend as _;

async fn signed_kv_entry(
    f: &Fixture,
    key: &str,
    kind: &str,
    writer: &str,
    revision: u64,
    entry_id: &str,
    body: Value,
) -> Entry {
    let value = f.sign(key, kind, writer, entry_id, body).await;
    Entry {
        bucket: "residence".into(),
        key: key.into(),
        value: value.into(),
        revision,
        delta: 0,
        created: async_nats::datetime::DateTime::UNIX_EPOCH,
        operation: Operation::Put,
        seen_current: true,
    }
}

#[tokio::test]
async fn hub_kv_lower_revision_rebases_unchanged_role_renewal_and_allows_reused_revision() {
    let f = Fixture::new("lower-rev-role-renewal", "unexpected_write");
    let deadline = Instant::now() + BUDGET;
    let lease = json!(role_leases::Record::new(A, 0, 1, false));

    // Record revision 183 (the renewal acked before a hub crash lost it).
    let rev183_old = signed_kv_entry(
        &f,
        ROLE_KEY,
        "role",
        A,
        183,
        "00000000000000000000000000000183",
        lease.clone(),
    )
    .await;
    f.residence.observe(&rev183_old, deadline).await.unwrap();
    f.residence.finish_initial_watch();
    assert_eq!(
        f.residence
            .sql
            .test_store()
            .hub_kv_cached(ROLE_KEY)
            .unwrap()
            .unwrap()
            .revision,
        183
    );

    // Simulate restart / watch reset where the hub only persisted seq 182
    // (the previous renewal of the same generation and holder).
    f.residence.reset_role_watch();
    let rev182 = signed_kv_entry(
        &f,
        ROLE_KEY,
        "role",
        A,
        182,
        "00000000000000000000000000000182",
        lease.clone(),
    )
    .await;
    f.residence.observe(&rev182, deadline).await.unwrap();
    f.residence.finish_initial_watch();

    let cached = f
        .residence
        .sql
        .test_store()
        .hub_kv_cached(ROLE_KEY)
        .unwrap()
        .unwrap();
    assert_eq!(cached.revision, 182);
    assert_eq!(cached.accepted_revision, Some(182));
    assert!(!cached.integrity_failed);
    let observed = f.residence.role("connector_home", deadline).await.unwrap();
    assert!(
        observed.ready,
        "role must become ready after unchanged renewal rebase"
    );
    assert_eq!(observed.revision, 182);
    assert_eq!(observed.gen(), 1);
    assert_eq!(
        f.residence
            .role_seen_snapshot()
            .get(ROLE_KEY)
            .map(|&(rev, _)| rev),
        Some(182)
    );

    // If no other key wrote to KV_residence yet, the next renewal can reuse
    // revision 183 with different signed bytes (new entry_id). Because the
    // cache was rebased to 182, this must succeed rather than fail with
    // revision_bytes_differ.
    let rev183_new = signed_kv_entry(
        &f,
        ROLE_KEY,
        "role",
        A,
        183,
        "00000000000000000000000000009183",
        lease,
    )
    .await;
    f.residence.observe(&rev183_new, deadline).await.unwrap();
    let after = f
        .residence
        .sql
        .test_store()
        .hub_kv_cached(ROLE_KEY)
        .unwrap()
        .unwrap();
    assert_eq!(after.revision, 183);
    assert_eq!(after.accepted_revision, Some(183));
    assert!(!after.integrity_failed);
    assert_eq!(after.value.as_deref(), Some(rev183_new.value.as_ref()));
}

#[tokio::test]
async fn hub_kv_lower_revision_still_refuses_role_rollback_when_authority_differs() {
    let f = Fixture::new("lower-rev-role-rollback-refused", "unexpected_write");
    let deadline = Instant::now() + BUDGET;

    // Cached gen 2 held by B at rev 183.
    let gen2 = signed_kv_entry(
        &f,
        ROLE_KEY,
        "role",
        B,
        183,
        "00000000000000000000000000000183",
        json!(role_leases::Record::new(B, 0, 2, false)),
    )
    .await;
    f.residence.observe(&gen2, deadline).await.unwrap();
    f.residence.finish_initial_watch();

    // Hub replays older gen 1 held by A at rev 182. Anti-rollback must hold.
    f.residence.reset_role_watch();
    let gen1 = signed_kv_entry(
        &f,
        ROLE_KEY,
        "role",
        A,
        182,
        "00000000000000000000000000000182",
        json!(role_leases::Record::new(A, 0, 1, false)),
    )
    .await;
    f.residence.observe(&gen1, deadline).await.unwrap();
    f.residence.finish_initial_watch();

    let cached = f
        .residence
        .sql
        .test_store()
        .hub_kv_cached(ROLE_KEY)
        .unwrap()
        .unwrap();
    assert_eq!(cached.revision, 183);
    assert_eq!(cached.accepted_revision, Some(183));
    let observed = f.residence.role("connector_home", deadline).await.unwrap();
    assert!(
        !observed.ready,
        "rolled-back role authority must remain stale"
    );
    assert_eq!(observed.gen(), 2);
}

#[tokio::test]
async fn hub_kv_lower_revision_rebases_own_node_and_nodehold_and_clears_orphaned_attempts() {
    let f = Fixture::new("lower-rev-own-node", "unexpected_write");
    let deadline = Instant::now() + BUDGET;
    let own_node_key = node_key(A);
    let own_hold_key = node_hold_key(A);
    let node_body: Value = serde_json::from_str(NODE_WITH_FORMATS).unwrap();
    let hold_body = json!(NodeHold {
        v: 1,
        box_id: A.into(),
        holds: BTreeMap::new(),
    });

    // Observe own node at rev 199 and own nodehold at rev 205.
    let node_199 = signed_kv_entry(
        &f,
        &own_node_key,
        "node",
        A,
        199,
        "00000000000000000000000000000199",
        node_body.clone(),
    )
    .await;
    let hold_205 = signed_kv_entry(
        &f,
        &own_hold_key,
        "nodehold",
        A,
        205,
        "00000000000000000000000000000205",
        hold_body.clone(),
    )
    .await;
    f.residence.observe(&node_199, deadline).await.unwrap();
    f.residence.observe(&hold_205, deadline).await.unwrap();
    f.residence.finish_initial_watch();

    // Persist the attempts against predecessors 198 and 204 as a normal
    // pre-crash write would have recorded.
    let node_attempt_key = format!("node.advertise:{A}:198");
    let hold_attempt_key = format!("nodehold.publish::{own_hold_key}:0:204:1:deadbeef");
    {
        let store = f.residence.sql.test_store();
        store
            .persist_hub_attempt(
                &HubAttemptWrite {
                    request_key: node_attempt_key.clone(),
                    params_digest: "d1".into(),
                    key: own_node_key.clone(),
                    expected: 198,
                    value: node_199.value.to_vec(),
                    step: "node.advertise".into(),
                },
                &HubAttemptSend {
                    op_id: "op-node-199".into(),
                    sent_at_ms: 100,
                    process: "p1".into(),
                },
                None,
            )
            .unwrap();
        store
            .persist_hub_attempt(
                &HubAttemptWrite {
                    request_key: hold_attempt_key.clone(),
                    params_digest: "d2".into(),
                    key: own_hold_key.clone(),
                    expected: 204,
                    value: hold_205.value.to_vec(),
                    step: "nodehold.publish".into(),
                },
                &HubAttemptSend {
                    op_id: "op-hold-205".into(),
                    sent_at_ms: 100,
                    process: "p1".into(),
                },
                None,
            )
            .unwrap();
    }

    // Restart watch where hub only persisted 198 and 204.
    f.residence.reset_role_watch();
    let node_198 = signed_kv_entry(
        &f,
        &own_node_key,
        "node",
        A,
        198,
        "00000000000000000000000000000198",
        serde_json::from_str(NODE_WITHOUT_FORMATS).unwrap(),
    )
    .await;
    let hold_204 = signed_kv_entry(
        &f,
        &own_hold_key,
        "nodehold",
        A,
        204,
        "00000000000000000000000000000204",
        hold_body,
    )
    .await;
    f.residence.observe(&node_198, deadline).await.unwrap();
    f.residence.observe(&hold_204, deadline).await.unwrap();
    f.residence.finish_initial_watch();

    let store = f.residence.sql.test_store();
    let cached_node = store.hub_kv_cached(&own_node_key).unwrap().unwrap();
    assert_eq!(cached_node.revision, 198);
    assert_eq!(cached_node.accepted_revision, Some(198));
    assert!(f.residence.cached_node(&store, A, 0).is_some());
    assert!(
        store.hub_attempt(&node_attempt_key).unwrap().is_none(),
        "orphaned node.advertise attempt at expected >= 198 must be cleared"
    );

    let cached_hold = store.hub_kv_cached(&own_hold_key).unwrap().unwrap();
    assert_eq!(cached_hold.revision, 204);
    assert_eq!(cached_hold.accepted_revision, Some(204));
    assert!(
        store.hub_attempt(&hold_attempt_key).unwrap().is_none(),
        "orphaned nodehold.publish attempt at expected >= 204 must be cleared"
    );
}

#[tokio::test]
async fn hub_kv_lower_revision_keeps_anti_rollback_for_peer_node_and_residence() {
    let f = Fixture::new("lower-rev-anti-rollback", "unexpected_write");
    let deadline = Instant::now() + BUDGET;

    // Peer node B cached at 199 -> replay of 198 must be ignored.
    let peer_key = node_key(B);
    let peer_body = json!({
        "box": B,
        "engram_hub_cuts": true,
        "participants": [{"module": "runner", "optional": false, "ref_kinds": ["session"]}],
        "v": 1,
        "written_at": 0,
    });
    let peer_199 = signed_kv_entry(
        &f,
        &peer_key,
        "node",
        B,
        199,
        "00000000000000000000000000001199",
        peer_body.clone(),
    )
    .await;
    f.residence.observe(&peer_199, deadline).await.unwrap();

    // Agent residence cached at 55 -> replay of 50 (even with identical body) must be ignored.
    let res_body = json!(Record::new(A, 0, 1, false));
    let res_55 = f.residence_entry(A, 55, res_body.clone()).await;
    f.residence.observe(&res_55, deadline).await.unwrap();
    f.residence.finish_initial_watch();

    f.residence.reset_role_watch();
    let peer_198 = signed_kv_entry(
        &f,
        &peer_key,
        "node",
        B,
        198,
        "00000000000000000000000000001198",
        peer_body,
    )
    .await;
    let res_50 = f.residence_entry(A, 50, res_body).await;
    f.residence.observe(&peer_198, deadline).await.unwrap();
    f.residence.observe(&res_50, deadline).await.unwrap();
    f.residence.finish_initial_watch();

    let store = f.residence.sql.test_store();
    assert_eq!(
        store.hub_kv_cached(&peer_key).unwrap().unwrap().revision,
        199
    );
    assert!(f.residence.cached_node(&store, B, 0).is_none());
    assert_eq!(
        store.hub_kv_cached(&key(AGENT)).unwrap().unwrap().revision,
        55
    );
}
