use super::*;

const ARCHIVED: &str = "agent_0000000000000042";
const ARCHIVE_ID: &str = "11223344556677889900aabbccddeeff";

fn archive_record(writer: &str) -> Value {
    json!({"v":1,"writer":writer,"holder":{"kind":"archive","archive_id":ARCHIVE_ID},
           "gen":2,"forced":false})
}

async fn seed(rig: &IdentityRig, agent: &str, holder: &str) -> u64 {
    let mut seeded = record(holder, holder, 1, false);
    seeded["seeded"] = json!(true);
    let revision = put(rig, agent, 0, holder, seeded).await;
    assert!(!applied(&rig.b, agent, revision).await.integrity_failed);
    until(|| ready_for(&rig.b, agent)).await;
    revision
}

async fn archive(rig: &IdentityRig, agent: &str, old: u64, writer: &str) -> u64 {
    let body = archive_record(writer);
    let revision = put(rig, agent, old, writer, body.clone()).await;
    let row = applied(&rig.b, agent, revision).await;
    assert!(!row.integrity_failed, "signed archive record was refused");
    assert_eq!(row.body, Some(body));
    until(|| ready_for(&rig.b, agent)).await;
    revision
}

fn start(rig: &IdentityRig, agents: &[(&str, &str, &str)]) {
    let mut image = HashMap::new();
    for &(agent, name, holder) in agents {
        migrate_identity(&rig.b, agent, name);
        image.insert(agent.into(), (Some(holder.into()), 1));
    }
    residence(&rig.b, Arc::new(Image(image)));
}

#[tokio::test]
async fn hub_residence_archived_reads_match_served_vectors() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    start(
        &rig,
        &[
            (ARCHIVED, "Archived agent", B),
            (MIGRATED, "Local agent", B),
            (OTHER, "Remote agent", A),
        ],
    );
    let before = seed(&rig, ARCHIVED, B).await;
    attach_session(&rig.b, ARCHIVED);
    assert_eq!(session(&rig.b)["state"], "here");
    archive(&rig, ARCHIVED, before, B).await;
    seed(&rig, MIGRATED, B).await;
    seed(&rig, OTHER, A).await;

    let handler = &rig.b.handler;
    bind(handler, crate::tests::reserved("phone"));
    let single = cutover_sample(handler, "agent.where", json!({"agent_id":ARCHIVED})).await;
    let row = json!({"agent_id":ARCHIVED,"archive_id":ARCHIVE_ID,
        "archived_on":B,"archived_on_name":null,"cut_id":null,
        "epoch":2,"known":true,"read_at_ms":700,"stale":false,"status":"archived"});
    let parse = |s: &str| serde_json::from_str::<Value>(s).unwrap();
    assert_eq!(parse(&single)["reply"]["result"], row);
    let batch = cutover_sample(
        handler,
        "agent.where_many",
        json!({"agentIds":[ARCHIVED,MIGRATED,OTHER]}),
    )
    .await;
    let batch_reply = parse(&batch);
    let rows = batch_reply["reply"]["result"]["agents"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], row);
    assert_eq!(rows[1]["status"], "held_here");
    assert_eq!(rows[2]["status"], "held_elsewhere");

    let session = cutover_sample(
        handler,
        "agent.session_residence",
        json!({"runner":"runner","session":"session"}),
    )
    .await;
    assert_eq!(
        parse(&session)["reply"]["result"],
        json!({"agent_id":ARCHIVED,"state":"unknown","epoch":2,"read_at_ms":700})
    );
    for (name, sample) in [
        ("where-archived.json", single),
        ("where-many-archived.json", batch),
        ("session-residence-archived.json", session),
    ] {
        published_file("agent-sessions-v1", name, vec![sample]);
    }
}

#[tokio::test]
async fn hub_residence_archived_leaves_held_sample_byte_identical() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    record_display_name(&rig.b, &"a5".repeat(16), A, "Workshop machine");
    start(
        &rig,
        &[
            (ARCHIVED, "Archived agent", B),
            (MIGRATED, "Local agent", B),
            (OTHER, "Remote agent", A),
        ],
    );
    let before = seed(&rig, ARCHIVED, B).await;
    archive(&rig, ARCHIVED, before, B).await;
    seed(&rig, MIGRATED, B).await;
    seed(&rig, OTHER, A).await;

    let handler = &rig.b.handler;
    bind(handler, subc_protocol::Principal::Direct);
    let batch = cutover_sample(
        handler,
        "agent.where_many",
        json!({"agentIds":[MIGRATED,OTHER,"agent_ffffffffffffffff"]}),
    )
    .await;
    assert_eq!(
        format!("[\n{batch}\n]\n"),
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/agent-sessions-v1/where-many-hub-mixed.json"
        ))
    );
}

// Engram names an archive after its sealing cut, so the same ID serves as
// both `cut_id` and `archive_id`. Neither field identifies the writer.
#[tokio::test]
async fn hub_residence_archived_with_cut_reads_match_served_vector() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    // The writer is not the answering computer, and its name is keyed by its log author.
    record_display_name(&rig.b, &"a5".repeat(16), A, "Workshop machine");
    start(&rig, &[(ARCHIVED, "Archived agent", A)]);
    let before = seed(&rig, ARCHIVED, A).await;
    let mut body = archive_record(A);
    body["cut_id"] = json!(ARCHIVE_ID);
    let revision = put(&rig, ARCHIVED, before, A, body.clone()).await;
    let row = applied(&rig.b, ARCHIVED, revision).await;
    assert!(!row.integrity_failed, "signed archive record was refused");
    assert_eq!(row.body, Some(body));
    until(|| ready_for(&rig.b, ARCHIVED)).await;

    let handler = &rig.b.handler;
    bind(handler, crate::tests::reserved("phone"));
    let single = cutover_sample(handler, "agent.where", json!({"agent_id":ARCHIVED})).await;
    assert_eq!(
        serde_json::from_str::<Value>(&single).unwrap()["reply"]["result"],
        json!({"agent_id":ARCHIVED,"archive_id":ARCHIVE_ID,
            "archived_on":A,"archived_on_name":"Workshop machine","cut_id":ARCHIVE_ID,
            "epoch":2,"known":true,"read_at_ms":700,"stale":false,"status":"archived"})
    );
    published_file("agent-sessions-v1", "where-archived-cut.json", vec![single]);
}

#[tokio::test]
async fn hub_residence_archived_refuses_registration_move_and_take() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    start(&rig, &[(ARCHIVED, "Archived agent", B)]);
    let before = seed(&rig, ARCHIVED, B).await;
    let revision = archive(&rig, ARCHIVED, before, B).await;
    let handler = &rig.b.handler;
    let refused = handler
        .register_session(
            json!({"agent_id":ARCHIVED,"ref_kind":"runner","ref":"new-ref","harness":"test",
                   "session_id":"new-session","runner":"runner"}),
            crate::sessions::SessionRole::Orchestrator,
        )
        .unwrap_err();
    assert_eq!(refused.code, "agent_archived");
    assert!(store_of(handler)
        .agent_bound_refs(ARCHIVED)
        .unwrap()
        .is_empty());

    bind(handler, subc_protocol::Principal::Direct);
    let refused = handler
        .admit_move(
            json!({"agent_id":ARCHIVED,"to":A,"request_key":"move-archived"}),
            ROUTE,
            Instant::now(),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "not_holder");
    assert_eq!(refused.message, "the agent is archived");
    assert_eq!(
        error(take(handler, ARCHIVED, "take-archived").await),
        "agent_archived"
    );
    let key = format!("residence.{ARCHIVED}");
    assert_eq!(rig.kv.entry(key).await.unwrap().unwrap().revision, revision);
}

#[tokio::test]
async fn hub_residence_archived_watch_resyncs_then_where_many_reads_writer() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    start(&rig, &[(ARCHIVED, "Archived agent", B)]);
    let before = seed(&rig, ARCHIVED, B).await;
    let key = format!("residence.{ARCHIVED}");
    let bytes = fleet_record::prepare(
        &ClaustrumCredentialResolver::with_target(rig.keys.clone(), 0),
        rig.keys.as_ref(),
        &Header {
            kind: "residence".into(),
            key: key.clone(),
            writer: B.into(),
            writer_ep: 0,
            entry_id: "ab".repeat(16),
        },
        &archive_record(B),
    )
    .await
    .unwrap()
    .into_bytes();
    let mut watch = WhereWatch::open(rig.b.handler).await;
    let opening = watch.resync().await;
    assert_eq!(
        result(where_(&watch.handler, ARCHIVED))["status"],
        "held_here"
    );
    rig.kv.update(key, bytes.into(), before).await.unwrap();
    let changed = watch.resync().await;
    let cursor = serde_json::from_slice::<Value>(&opening.body).unwrap()["cursor"].clone();
    let seq = cursor["seq"].as_u64().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&changed.body).unwrap(),
        json!({"kind":"resync","cursor": {
            "incarnation": cursor["incarnation"], "seq": seq + 1,
        }})
    );
    bind(&watch.handler, crate::tests::reserved("phone"));
    let batch = cutover_sample(
        &watch.handler,
        "agent.where_many",
        json!({"agentIds":[ARCHIVED]}),
    )
    .await;
    assert_eq!(
        serde_json::from_str::<Value>(&batch).unwrap()["reply"]["result"]["agents"],
        json!([{"agent_id":ARCHIVED,"archive_id":ARCHIVE_ID,
            "archived_on":B,"archived_on_name":null,"cut_id":null,
            "epoch":2,"known":true,"read_at_ms":700,"stale":false,"status":"archived"}])
    );
    watch.module.shutdown().await;
    published_file(
        "fleet-watch-v1",
        "where-watch-archived.json",
        vec![crate::served_vectors::published_watch_record(
            crate::watches::WHERE,
            json!({}),
            &[opening, changed],
        )],
    );
}

#[tokio::test]
async fn hub_residence_archived_rejects_invalid_holders_and_replacement() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let agents = [ARCHIVED, MIGRATED, OTHER, "agent_0000000000000043"];
    start(&rig, &agents.map(|id| (id, id, B)));
    let mut unknown = archive_record(B);
    unknown["holder"]["kind"] = json!("future_kind");
    let mut episode = archive_record(B);
    episode["holder_ep"] = json!(1);
    let mut upper_hex = archive_record(B);
    upper_hex["holder"]["archive_id"] = json!(ARCHIVE_ID.to_ascii_uppercase());
    for (agent, body) in agents
        .into_iter()
        .zip([unknown, episode, upper_hex, archive_record(A)])
    {
        let writer = body["writer"].as_str().unwrap().to_owned();
        let previous = seed(&rig, agent, B).await;
        let revision = put(&rig, agent, previous, &writer, body).await;
        let row = applied(&rig.b, agent, revision).await;
        assert!(
            row.integrity_failed,
            "invalid archive was accepted for {agent}"
        );
        assert_eq!(row.accepted_revision, Some(previous));
        assert_eq!(
            error(where_(&rig.b.handler, agent)),
            "claim_integrity_failed"
        );
    }

    // An archive may be the first revision a new reader sees, and an explicit
    // zero holder episode is equivalent to leaving the field out.
    const COLD: &str = "agent_0000000000000044";
    migrate_identity(&rig.b, COLD, "Cold reader");
    let mut body = archive_record(B);
    body["holder_ep"] = json!(0);
    let revision = put(&rig, COLD, 0, B, body.clone()).await;
    assert_eq!(
        applied(&rig.b, COLD, revision).await.body,
        Some(body.clone())
    );
    let refused = put(&rig, COLD, revision, B, record(B, B, 3, true)).await;
    let row = applied(&rig.b, COLD, refused).await;
    assert!(row.integrity_failed);
    assert_eq!(row.body, Some(body));
    assert_eq!(row.accepted_revision, Some(revision));
}

#[tokio::test]
async fn hub_residence_archived_survives_hub_switch() {
    use super::super::hub_move::{installed, observe_hub, start_on_old_hub, Replacement};

    let Some(mut rig) = IdentityRig::new().await else {
        return;
    };
    start_on_old_hub(&rig).await;
    start(&rig, &[(ARCHIVED, "Archived agent", B)]);
    let before = seed(&rig, ARCHIVED, B).await;
    archive(&rig, ARCHIVED, before, B).await;
    let key = format!("residence.{ARCHIVED}");
    let old_bytes = rig.kv.get(&key).await.unwrap().unwrap();

    let mut target = Replacement::new().await;
    assert!(target.kv.get(&key).await.unwrap().is_none());
    rig.b.handler.stop_hub_residence().await;
    rig.b.handler.stop_hub_tail().await;
    rig.b.leaf = target.leaf(&rig.b, "archive-switch", B).await;
    observe_hub(&rig.b, "cd", 2);
    rig.b.log = activate(&rig.b.handler, rig.b.leaf.clone(), &rig.keys);
    installed(&rig.b, "cd").await;
    let landed = target.kv.entry(&key).await.unwrap().unwrap();
    assert_eq!(landed.value, old_bytes);

    residence(&rig.b, Arc::new(Image::default()));
    let cached = applied(&rig.b, ARCHIVED, landed.revision).await;
    assert!(!cached.integrity_failed);
    until(|| ready_for(&rig.b, ARCHIVED)).await;
    let row = result(where_(&rig.b.handler, ARCHIVED));
    assert_eq!(row["status"], "archived");
    assert_eq!(row["archive_id"], ARCHIVE_ID);
    assert_eq!(row["epoch"], 2);
}
