//! Entorhinal's own participant in an archive and a restore, against the
//! engram stand-in: the archive cut carries the restore plan beside the
//! session bindings, the source accepts the archive form of `release`, and a
//! restore finds both items under the archive's cut while keeping its own
//! checkpoints under the restore's cut.
use super::{
    execute_participant,
    restore_plan::{
        plan_session_ref, read_restore_plan, PlanParticipant, PlanRef, RestorePlan, PLAN_FORMAT,
        PLAN_KIND, UNREADABLE,
    },
    session_ref, STREAM,
};
use crate::{fake_door::FakeDoor, tests::scratch_descriptor, HandlerError, ProjectsHandler};
use entorhinal_core::{
    move_store::{AgentMove, MoveKind, MoveSide, MoveStep},
    RegistryStore,
};
use serde_json::{json, Value};
use std::path::Path;

pub(crate) const AGENT: &str = "agent_0123456789abcdef";
pub(crate) const ARCHIVE: &str = "10101010101010101010101010101010";
pub(crate) const RESTORE: &str = "20202020202020202020202020202020";
const MOVE: &str = "30303030303030303030303030303030";
const KIND: &str = super::KIND;

/// A handler with its own scratch store, talking to `door`.
pub(crate) fn handler(name: &str, door: &FakeDoor) -> ProjectsHandler {
    let (_, descriptor) = scratch_descriptor(name);
    let mut handler = ProjectsHandler::with_runtime(name.into(), || 1000);
    handler.door_client = door.client();
    *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
    handler
}

/// An archive, restore or move checkpoint row of `AGENT` for `cut`.
pub(crate) fn row(cut: &str, side: MoveSide, kind: Option<MoveKind>, plan: Value) -> AgentMove {
    AgentMove {
        cut_id: cut.into(),
        agent_id: AGENT.into(),
        side,
        peer: "01".repeat(16),
        step: match side {
            MoveSide::Source => MoveStep::Preparing,
            MoveSide::Receiver => MoveStep::PickedUp,
        },
        plan,
        request_body: None,
        record_version: 1,
        claim_version: None,
        claim_take_body: None,
        claim_take_version: None,
        claim_landed_version: None,
        seal_sent: false,
        abort_requested: None,
        hold: None,
        cut_accept: None,
        reason: None,
        detail: None,
        request_key: None,
        attempts: 0,
        activated_at_ms: None,
        created_at_ms: 1000,
        updated_at_ms: 1000,
        kind,
        archive_id: (kind == Some(MoveKind::Restore)).then(|| ARCHIVE.into()),
        protection_ticket: None,
    }
}

/// An archive checkpoint's plan as archive admission writes it: the frozen
/// participants, the pin digest, and each module's written formats.
pub(crate) fn archive_plan() -> Value {
    json!({
        "agent_id":AGENT,"from":"01".repeat(16),"to":"01".repeat(16),"claim_version":1,
        "participants":[
            {"module_id":"entorhinal","refs":[{"ref_kind":KIND,"ref":AGENT}],"external":[]},
            {"module_id":"prefrontal","refs":[{"ref_kind":"agent","ref":AGENT}],
                "external":[],"optional":true}
        ],
        "pin_digest":"d".repeat(64),
        "formats":{"prefrontal":{"agent":"prefrontal-agent/3","memory":"prefrontal-memory/1"}}
    })
}

fn expected_plan() -> RestorePlan {
    RestorePlan {
        v: 1,
        agent_id: AGENT.into(),
        pin_digest: Some("d".repeat(64)),
        participants: vec![
            PlanParticipant {
                module: "entorhinal".into(),
                optional: false,
                refs: vec![PlanRef {
                    ref_kind: KIND.into(),
                    reference: AGENT.into(),
                }],
                formats: None,
                carried: false,
            },
            PlanParticipant {
                module: "prefrontal".into(),
                optional: true,
                refs: vec![PlanRef {
                    ref_kind: "agent".into(),
                    reference: AGENT.into(),
                }],
                // Only the kinds the participant has refs for.
                formats: Some([("agent".into(), "prefrontal-agent/3".into())].into()),
                carried: false,
            },
        ],
    }
}

async fn call(
    handler: &ProjectsHandler,
    method: &str,
    params: Value,
) -> Result<Value, HandlerError> {
    execute_participant(&handler.session_move_context(), method, params).await
}

fn refs() -> Value {
    json!([{"ref_kind":KIND,"ref":AGENT}])
}

fn engram_label() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/engram-archive-v1/ticket-restore.json");
    let sample: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    sample["reply"]["result"]["label"].clone()
}

fn door_call(door: &FakeDoor, method: &str, params: Value) -> Value {
    let bytes = door
        .handle("reserved:entorhinal", method, params)
        .unwrap_or_else(|e| panic!("{method}: {e:?}"));
    serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
}

/// Archive `AGENT` on device 1 through the participant and the door, and
/// return device 2's door, where the archive can be restored.
async fn archived() -> FakeDoor {
    let door = FakeDoor::new([1; 16]);
    let source = handler("own-participant-archive", &door);
    let store = source.store.lock().unwrap().clone().unwrap();
    store
        .insert_agent_move(&row(
            ARCHIVE,
            MoveSide::Source,
            Some(MoveKind::Archive),
            archive_plan(),
        ))
        .unwrap();
    let request = json!({"refs":refs(),"cutId":ARCHIVE});
    let prepared = call(&source, "agent_data.prepare", request.clone())
        .await
        .unwrap();
    let items = prepared["items"].as_array().unwrap();
    assert_eq!(items.len(), 2, "{prepared}");
    assert_eq!(items[0]["sessionRef"], session_ref(AGENT, ARCHIVE));
    let plan = &items[1];
    assert_eq!(plan["ref_kind"], PLAN_KIND);
    assert_eq!(plan["ref"], AGENT);
    assert_eq!(plan["sessionRef"], plan_session_ref(AGENT, ARCHIVE));
    assert_eq!(plan["stream"], STREAM);
    assert_eq!(plan["format"], PLAN_FORMAT);
    assert_eq!(plan["frozen"], true);
    // A retried prepare answers the same items, so the driver's plan holds.
    assert_eq!(
        call(&source, "agent_data.prepare", request.clone())
            .await
            .unwrap(),
        prepared
    );
    call(&source, "agent_data.export", request.clone())
        .await
        .unwrap();
    let sealed: Vec<Value> = items
        .iter()
        .map(|i| {
            json!({"sessionRef":i["sessionRef"],"stream":i["stream"],
            "endOffset":i["endOffset"],"digest":i["digest"]})
        })
        .collect();
    door_call(
        &door,
        "cut.seal",
        json!({"cutId":ARCHIVE,"items":sealed,"archive":{"label":engram_label()}}),
    );
    door_call(&door, "cut.status", json!({"cutId":ARCHIVE}));
    // The archive form of release ends the source copy like a move's.
    assert_eq!(
        call(
            &source,
            "agent_data.release",
            json!({"refs":refs(),"cutId":ARCHIVE,"archive":ARCHIVE}),
        )
        .await
        .unwrap(),
        json!({"enforced":true})
    );
    door_call(&door, "cut.release", json!({"cutId":ARCHIVE}));
    door.for_author([2; 16])
}

#[tokio::test]
async fn own_participant_declares_archive_support() {
    let door = FakeDoor::new([1; 16]);
    let handler = handler("own-participant-describe", &door);
    let reply = call(&handler, "agent_data.describe", json!({}))
        .await
        .unwrap();
    assert_eq!(reply["archive"], true, "{reply}");
}

#[tokio::test]
async fn own_participant_archive_carries_the_restore_plan_and_restores_from_the_archive_cut() {
    let door = archived().await;
    let receiver = handler("own-participant-restore", &door);
    let store = receiver.store.lock().unwrap().clone().unwrap();
    store
        .insert_agent_move(&row(
            RESTORE,
            MoveSide::Receiver,
            Some(MoveKind::Restore),
            json!({"agent_id":AGENT,"participants":[],"pin_digest":"d".repeat(64)}),
        ))
        .unwrap();
    door_call(
        &door,
        "cut.takeover",
        json!({"cutId":RESTORE,"archive":{"archiveId":ARCHIVE}}),
    );
    // Until engram has taken the file over, the plan is not readable yet:
    // the caller retries rather than failing the restore.
    assert_eq!(
        read_restore_plan(&receiver.door_client, RESTORE, AGENT, ARCHIVE)
            .await
            .unwrap_err()
            .code,
        "unavailable"
    );
    door_call(&door, "cut.status", json!({"cutId":RESTORE}));

    // The plan reads back from the restore's own cut, under the archive's.
    assert_eq!(
        read_restore_plan(&receiver.door_client, RESTORE, AGENT, ARCHIVE)
            .await
            .unwrap()
            .0,
        expected_plan()
    );
    let missing = read_restore_plan(&receiver.door_client, RESTORE, AGENT, MOVE)
        .await
        .unwrap_err();
    assert_eq!(missing.code, UNREADABLE);
    assert_eq!(missing.detail, Some(json!({"reason":"missing"})));

    // `diverged` answers from the stream alone and takes no sourceCutId.
    let request = json!({"refs":refs(),"cutId":RESTORE});
    assert_eq!(
        call(&receiver, "agent_data.diverged", request.clone())
            .await
            .unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    let mut with_source = request.clone();
    with_source["sourceCutId"] = json!(ARCHIVE);
    assert_eq!(
        call(&receiver, "agent_data.diverged", with_source.clone())
            .await
            .unwrap_err()
            .code,
        "invalid_request"
    );

    let imported = call(&receiver, "agent_data.import", with_source.clone())
        .await
        .unwrap();
    assert_eq!(
        imported["items"][0]["sessionRef"],
        session_ref(AGENT, ARCHIVE)
    );
    call(&receiver, "agent_data.activate", with_source.clone())
        .await
        .unwrap();
    // The checkpoint is the restore's, not the archive's.
    assert_eq!(
        call(&receiver, "agent_data.status", request).await.unwrap(),
        json!({"step":"activated"})
    );
    assert!(receiver
        .session_move_context()
        .load(ARCHIVE)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn own_participant_restore_abort_names_the_archive_item_under_the_restore_cut() {
    let door = FakeDoor::new([2; 16]);
    let receiver = handler("own-participant-restore-abort", &door);
    let store = receiver.store.lock().unwrap().clone().unwrap();
    store
        .insert_agent_move(&row(
            RESTORE,
            MoveSide::Receiver,
            Some(MoveKind::Restore),
            json!({"agent_id":AGENT,"participants":[]}),
        ))
        .unwrap();
    call(
        &receiver,
        "agent_data.abort",
        json!({"refs":refs(),"cutId":RESTORE,"sourceCutId":ARCHIVE}),
    )
    .await
    .unwrap();
    let saved = receiver
        .session_move_context()
        .load(RESTORE)
        .unwrap()
        .unwrap();
    assert_eq!(saved.step, "aborted");
    assert_eq!(saved.item.session_ref, session_ref(AGENT, ARCHIVE));
}

#[tokio::test]
async fn own_participant_move_cut_carries_no_restore_plan() {
    let door = FakeDoor::new([1; 16]);
    let source = handler("own-participant-plain-move", &door);
    let store = source.store.lock().unwrap().clone().unwrap();
    store
        .insert_agent_move(&row(MOVE, MoveSide::Source, None, archive_plan()))
        .unwrap();
    let prepared = call(
        &source,
        "agent_data.prepare",
        json!({"refs":refs(),"cutId":MOVE}),
    )
    .await
    .unwrap();
    let item = &prepared["items"][0];
    assert_eq!(
        prepared,
        json!({"items":[{"ref_kind":KIND,"ref":AGENT,"sessionRef":session_ref(AGENT, MOVE),
            "stream":STREAM,"endOffset":item["endOffset"],"digest":item["digest"],
            "format":super::FORMAT,"frozen":true}],"external":[]})
    );
    assert!(door
        .session_calls()
        .iter()
        .all(|(_, params)| params["sessionRef"] != plan_session_ref(AGENT, MOVE)));
}
