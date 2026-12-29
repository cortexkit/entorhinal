use super::paired_app_actions::{bind_app, APP};
use super::*;
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    fake_door::Effect,
    liveness_bus::tests::{put, reconcile},
    participant_client::{AgentRef, DivergedState},
};
use cortexkit_role_agent_data::busy::{BusyEntry, BusyState};

const UNKNOWN: &str = "00000000000000000000000000000000";

pub(super) enum Prompt {
    Refuse(OperatorConfirmError),
    Rename(RegistryStore),
}

#[async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
        match self {
            Self::Refuse(error) => Err(*error),
            Self::Rename(store) => {
                store
                    .apply_entry("fixture.rename", "{}", "fixture", None, |tx| {
                        tx.execute(
                            "UPDATE agent SET name='Renamed during prompt' WHERE agent_id=?1",
                            [AGENT],
                        )?;
                        Ok(())
                    })
                    .unwrap();
                Ok(())
            }
        }
    }
}

async fn request_refusals(records: &mut Records, a: &mut ArchiveMachine, b: &ArchiveMachine) {
    for route in [ENGRAM, AGENT_ROUTE] {
        refuse(
            records,
            a,
            route,
            ARCHIVE,
            archive_request("wrong-principal"),
            "caller_forbidden",
        )
        .await;
    }
    for (op, params) in [
        (ARCHIVE, archive_request("flow")),
        (RESTORE, restore_request(UNKNOWN, "flow")),
        (
            ARCHIVE_CANCEL,
            json!({"cut_id":UNKNOWN,"request_key":"flow"}),
        ),
        (
            RESTORE_CANCEL,
            json!({"cut_id":UNKNOWN,"request_key":"flow"}),
        ),
    ] {
        refuse(records, a, SCOPED, op, params, "flow_scope_not_admitted").await;
    }
    refuse(
        records,
        a,
        DIRECT,
        ARCHIVE,
        json!({"request_key":"missing-agent"}),
        "invalid_request",
    )
    .await;
    refuse(
        records,
        a,
        DIRECT,
        ARCHIVE,
        json!({"agent_id":"agent_0000000000000043","request_key":"unknown"}),
        "unknown_agent",
    )
    .await;
    refuse(
        records,
        b,
        RELAY,
        ARCHIVE,
        archive_request("not-holder"),
        "held_elsewhere",
    )
    .await;
    for op in [ARCHIVE_STATUS, RESTORE_STATUS] {
        refuse(
            records,
            a,
            DIRECT,
            op,
            json!({"cut_id":UNKNOWN}),
            "unknown_cut",
        )
        .await;
    }
    for op in [ARCHIVE_CANCEL, RESTORE_CANCEL] {
        refuse(
            records,
            a,
            DIRECT,
            op,
            json!({"cut_id":UNKNOWN,"request_key":"unknown"}),
            "unknown_cut",
        )
        .await;
    }
    for (error, code) in [
        (OperatorConfirmError::Declined, "operator_declined"),
        (
            OperatorConfirmError::PresenceUnavailable,
            "operator_presence_unavailable",
        ),
    ] {
        a.machine.handler.operator_confirmer = Arc::new(Prompt::Refuse(error));
        refuse(records, a, DIRECT, ARCHIVE, archive_request(code), code).await;
    }
    a.machine.handler.operator_confirmer = Arc::new(Prompt::Rename(a.machine.store()));
    refuse(
        records,
        a,
        DIRECT,
        ARCHIVE,
        archive_request("stale"),
        "operator_approval_stale",
    )
    .await;
    a.machine.handler.operator_confirmer = Arc::new(crate::agent_ops::tests::Yes);

    a.participants["runner"].set_archive(false);
    refuse(
        records,
        a,
        RELAY,
        ARCHIVE,
        archive_request("runner-unready"),
        "archive_runner_unready",
    )
    .await;
    a.participants["runner"].set_archive(true);
}

async fn wait_and_cancel(records: &mut Records, a: &ArchiveMachine) {
    let session = "session-1";
    a.machine.store().apply_entry("fixture.bind", "{}", "fixture", None, |tx| {
        tx.execute("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,runner) VALUES('session',?2,?1,'host',?2,'/project','host',700,'runner')", rusqlite::params![AGENT, session])?;
        Ok(())
    }).unwrap();
    {
        let mut liveness = a.machine.handler.liveness.lock().unwrap();
        reconcile(&mut liveness);
        liveness
            .bus
            .apply(put(session, "host", session, "active"))
            .unwrap();
    }
    let runner = &a.participants["runner"];
    let reference = AgentRef::new("session", session);
    runner.hold(reference.clone());
    runner.set_busy(
        reference.clone(),
        BusyEntry::new(BusyState::Busy).with_reason_code("delegated_work_open"),
    );
    refuse(
        records,
        a,
        RELAY,
        ARCHIVE,
        archive_request("delegated-work"),
        "delegated_work_open",
    )
    .await;
    runner.set_busy(reference.clone(), BusyEntry::new(BusyState::Idle));
    refuse(
        records,
        a,
        RELAY,
        ARCHIVE,
        archive_request("busy-session"),
        "agent_busy",
    )
    .await;
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/broca-busy-run-id-1201/running.json"
    ))
    .unwrap();
    let mut entry = fixture["result"]["refs"][0].clone();
    entry["detail"]["run_id"] = json!("run-one");
    runner.set_busy(reference, serde_json::from_value(entry).unwrap());
    let request = archive_request("wait");
    let cut = admit(
        records,
        a,
        RELAY,
        ARCHIVE,
        request.clone(),
        "33333333333333333333333333333333",
    )
    .await;
    let watch = Watch::start(a, ARCHIVE_WATCH, &cut, "waiting_for_turn").await;
    let state = status(records, a, ARCHIVE_STATUS, &cut, "waiting_for_turn").await;
    assert_eq!(
        state,
        json!({"kind":"waiting_for_turn","module":"runner","run_id":"run-one","harness":"host","session":session})
    );
    assert_eq!(
        call(records, a, RELAY, ARCHIVE, request).await["result"]["cut_id"],
        cut.as_str()
    );
    let archives = rediscover(records, a, "open_archive", &cut, state).await;
    assert_eq!(archives.as_array().unwrap().len(), 1);
    assert_eq!(archives[0]["kind"], "archive");
    assert!(archives[0].get("archive_id").is_none());
    let busy = refuse(
        records,
        a,
        RELAY,
        ARCHIVE,
        archive_request("already-open"),
        "move_in_progress",
    )
    .await;
    assert_eq!(busy["message"], "Fonso has an open archive");
    assert_eq!(
        busy["detail"],
        json!({"cut_id":cut,"kind":"archive","step":"waiting_for_turn"})
    );
    refuse(
        records,
        a,
        RELAY,
        ARCHIVE,
        json!({"agent_id":"agent_0000000000000043","request_key":"wait"}),
        "request_key_reused",
    )
    .await;
    for (op, args) in [
        ("agent.move_status", json!({"cut_id":cut})),
        (
            "agent.move_abort",
            json!({"cut_id":cut,"request_key":"isolation"}),
        ),
    ] {
        refuse(records, a, RELAY, op, args, "unknown_move").await;
    }
    let refs = call(records, a, RELAY, "agent.move_refs", json!({"cutId":cut})).await;
    assert_eq!(refs["result"]["cutId"], cut);
    assert_eq!(refs["result"]["agentId"], AGENT);
    assert_eq!(
        refs["result"]["refs"],
        json!([{"ref_kind":"session","ref":"session-1"}])
    );
    refuse(
        records,
        a,
        DIRECT,
        RESTORE_STATUS,
        json!({"cut_id":cut}),
        "unknown_cut",
    )
    .await;
    let params = json!({"cut_id":cut,"request_key":"cancel-wait"});
    let reply = call(records, a, RELAY, ARCHIVE_CANCEL, params.clone()).await;
    assert_eq!(reply["result"]["state"]["kind"], "cancelling");
    status(records, a, ARCHIVE_STATUS, &cut, "cancelling").await;
    a.tick(&cut).await;
    let failed = status(records, a, ARCHIVE_STATUS, &cut, "failed").await;
    assert_eq!(
        failed,
        json!({"kind":"failed","code":"cancelled","step":"waiting_for_turn"})
    );
    watch
        .finish(records, a, ARCHIVE_WATCH, &cut, "failed")
        .await;
    assert_eq!(
        call(records, a, RELAY, ARCHIVE_CANCEL, params).await["result"]["state"],
        failed
    );
    assert!(a.door.calls().is_empty());
    assert_eq!(a.row(&cut).claim_take_version, None);
    assert_no_ticket(a, &cut);
}

async fn rediscover(
    records: &mut Records,
    machine: &ArchiveMachine,
    field: &str,
    cut: &str,
    state: Value,
) -> Value {
    // The app route starts with neither the cut ID nor a progress watch.
    bind_app(machine).await;
    let row = machine.row(cut);
    let targets = call(records, machine, APP, TARGETS, json!({"agent_id":AGENT})).await;
    assert_eq!(
        targets["result"][field],
        json!({"cut_id":cut,"state":state,"created_at_ms":row.created_at_ms,"updated_at_ms":row.updated_at_ms})
    );
    let reply = call(records, machine, APP, "agent.archives", json!({})).await;
    let archives = &reply["result"]["archives"];
    assert_eq!(archives[0]["cut_id"], cut);
    assert_eq!(archives[0]["state"], state);
    assert_eq!(archives[0]["open"], true);
    archives.clone()
}

async fn admit_for_rediscovery(records: &mut Records, a: &ArchiveMachine) -> String {
    claim_ready(a, "held_here").await;
    admit(
        records,
        a,
        RELAY,
        ARCHIVE,
        archive_request("archive-for-restore"),
        "34343434343434343434343434343434",
    )
    .await
}

async fn restore_on_writer(records: &mut Records, a: &ArchiveMachine, archive: &str) -> String {
    a.drive_to(archive, MoveStep::Done).await;
    claim_ready(a, "archived").await;
    admit(
        records,
        a,
        RELAY,
        RESTORE,
        restore_request(archive, "restore-on-writer"),
        "35353535353535353535353535353535",
    )
    .await
}

async fn restore_rediscovery(records: &mut Records) {
    let world = World::new().await;
    let a = world.machine(A, SOURCE);
    let archive = admit_for_rediscovery(records, &a).await;
    let cut = restore_on_writer(records, &a, &archive).await;
    let archives = rediscover(
        records,
        &a,
        "open_restore",
        &cut,
        json!({"kind":"taking_over"}),
    )
    .await;
    assert_eq!(archives.as_array().unwrap().len(), 2);
    assert_eq!(archives[0]["kind"], "restore");
    assert_eq!(archives[0]["archive_id"], archive);
    assert_eq!(archives[1]["kind"], "archive");
    assert_eq!(archives[1]["cut_id"], archive);
    assert_eq!(archives[1]["state"], json!({"kind":"done"}));
    assert_eq!(archives[1]["open"], false);
    let busy = refuse(
        records,
        &a,
        RELAY,
        RESTORE,
        restore_request(&archive, "restore-already-open"),
        "move_in_progress",
    )
    .await;
    assert_eq!(busy["message"], "Fonso has an open restore");
    assert_eq!(
        busy["detail"],
        json!({"cut_id":cut,"kind":"restore","step":"picked_up"})
    );
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test]
async fn archive_ops_rediscovery_reads_a_reopened_store() {
    for (kind, state) in [("archive", "freezing"), ("restore", "taking_over")] {
        let world = World::new().await;
        let mut a = world.machine(A, SOURCE);
        let mut records = Records::default();
        let archive = admit_for_rediscovery(&mut records, &a).await;
        let cut = if kind == "restore" {
            restore_on_writer(&mut records, &a, &archive).await
        } else {
            archive.clone()
        };
        a.machine.restart().await;
        let reply = call(&mut records, &a, DIRECT, "agent.archives", json!({})).await;
        let mut open = json!({
            "cut_id":cut,"kind":kind,"agent_id":AGENT,"state":{"kind":state},
            "open":true,"cancel_requested":false,"created_at_ms":700,"updated_at_ms":700,
        });
        if kind == "restore" {
            open["archive_id"] = json!(archive);
        }
        assert_eq!(reply["result"]["archives"][0], open);
        for invalid in [json!({"cut_id":cut}), json!([]), Value::Null] {
            refuse(
                &mut records,
                &a,
                DIRECT,
                "agent.archives",
                invalid,
                "invalid_params",
            )
            .await;
        }
        ArchiveMachine::close_all([a]).await;
    }
}

pub(super) async fn admission() -> Vec<u8> {
    let world = World::unseeded();
    let b = world.machine(B, TARGET);
    b.residence_caught_up().await;
    let (held, resume) = world.broker.residence_delivery.hold(B);
    world.broker.seed(&world.keys).await;
    let mut a = world.machine(A, SOURCE);
    claim_ready(&a, "held_here").await;
    tokio::time::timeout(std::time::Duration::from_secs(10), held)
        .await
        .expect("B did not reach the residence delivery gate")
        .unwrap();

    // Reproduce the gap between caching a residence and confirming its
    // revision on the answering machine's watch. Use A's verified bytes so
    // B's real watch can confirm the cached value when delivery resumes.
    let key = format!("residence.{AGENT}");
    let cached = a.machine.store().hub_kv_cached(&key).unwrap().unwrap();
    assert!(b
        .machine
        .store()
        .record_hub_kv(
            &key,
            cached.revision,
            Some((cached.value.as_deref().unwrap(), cached.body.as_ref())),
            cached.read_at_ms.unwrap(),
        )
        .unwrap());

    let cached_claim = read_claim(&b);
    assert_eq!(cached_claim["epoch"], 1);
    assert_eq!(cached_claim["stale"], true);
    let mut claim = Box::pin(claim_ready(&b, "held_elsewhere"));
    assert!(futures_util::poll!(&mut claim).is_pending());
    resume.send(()).unwrap();
    claim.await;

    let mut records = Records::default();
    request_refusals(&mut records, &mut a, &b).await;
    wait_and_cancel(&mut records, &a).await;
    durable_guards(&mut records, &world, &a).await;
    ArchiveMachine::close_all([a, b]).await;
    Box::pin(restore_rediscovery(&mut records)).await;
    records.bytes()
}

async fn durable_guards(records: &mut Records, world: &World, a: &ArchiveMachine) {
    let a_missing = world.machine(A, &["runner"]);
    claim_ready(&a_missing, "held_here").await;
    refuse(
        records,
        &a_missing,
        DIRECT,
        ARCHIVE,
        archive_request("participant-discovery"),
        "participant_unavailable",
    )
    .await;

    let store = a.machine.store();
    store
        .apply_entry("fixture.hold", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET hub_move_hold_until_ms=999999 WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    refuse(
        records,
        a,
        DIRECT,
        ARCHIVE,
        archive_request("hub-held"),
        "hub_moving",
    )
    .await;
    store.apply_entry("fixture.fill_move_slots", "{}", "fixture", None, |tx| {
        tx.execute("UPDATE identity_log_state SET hub_move_hold_until_ms=NULL, hub_move_hold_key=NULL WHERE id=1", [])?;
        tx.execute("DELETE FROM session_binding WHERE agent_id=?1", [AGENT])?;
        for n in 1..=4 {
            tx.execute("INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms) VALUES(?1,?2,'source',?3,'preparing','{}',0,0,0,700,700)", rusqlite::params![format!("{n:032x}"), format!("agent_{n:016x}"), B])?;
        }
        Ok(())
    }).unwrap();
    refuse(
        records,
        a,
        DIRECT,
        ARCHIVE,
        archive_request("full"),
        "move_cap",
    )
    .await;
    store
        .apply_entry("fixture.clear_move_slots", "{}", "fixture", None, |tx| {
            tx.execute("DELETE FROM agent_move WHERE request_key IS NULL", [])?;
            Ok(())
        })
        .unwrap();

    world.broker.corrupt_residence(1);
    refuse(
        records,
        a,
        DIRECT,
        ARCHIVE,
        archive_request("bad-residence"),
        "claim_integrity_failed",
    )
    .await;
    a.machine.handler.stop_hub_residence().await;
    refuse(
        records,
        a,
        DIRECT,
        ARCHIVE,
        archive_request("offline"),
        "claim_unavailable",
    )
    .await;
    store
        .apply_entry("fixture.retire", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE agent SET terminal_reason='retired',terminal_at_ms=700 WHERE agent_id=?1",
                [AGENT],
            )?;
            Ok(())
        })
        .unwrap();
    refuse(
        records,
        a,
        DIRECT,
        ARCHIVE,
        archive_request("retired"),
        "gone",
    )
    .await;
    ArchiveMachine::close_all([a_missing]).await;
}

pub(super) async fn source() -> Vec<u8> {
    let world = World::new().await;
    let a = world.machine(A, SOURCE);
    claim_ready(&a, "held_here").await;
    let mut records = Records::default();
    for (code, alias) in [
        ("archive_ticket_unknown", "44444444444444444444444444444444"),
        (
            "archive_protection_unavailable",
            "55555555555555555555555555555555",
        ),
    ] {
        let cut = admit(
            &mut records,
            &a,
            RELAY,
            ARCHIVE,
            archive_request(code),
            alias,
        )
        .await;
        a.door
            .script("cut.seal", Effect::ArchiveRefuse(code.into(), None));
        a.drive_to(&cut, MoveStep::Exported).await;
        a.tick(&cut).await;
        status(&mut records, &a, ARCHIVE_STATUS, &cut, "cancelling").await;
        a.tick(&cut).await;
        assert_eq!(
            status(&mut records, &a, ARCHIVE_STATUS, &cut, "failed").await,
            json!({"kind":"failed","step":"sealing","code":code})
        );
        assert!(!a
            .participants
            .values()
            .any(|peer| !peer.frozen().is_empty()));
        assert_no_ticket(&a, &cut);
        claim_ready(&a, "held_here").await;
    }
    let cut = admit(
        &mut records,
        &a,
        RELAY,
        ARCHIVE,
        archive_request("location-moved"),
        "15151515151515151515151515151515",
    )
    .await;
    a.drive_to(&cut, MoveStep::Written).await;
    a.tick(&cut).await;
    status(&mut records, &a, ARCHIVE_STATUS, &cut, "moving_location").await;
    world
        .broker
        .put_residence(
            &world.keys,
            1,
            json!({"v":1,"writer":A,"holder":B,"gen":2,"forced":false}),
        )
        .await;
    claim_ready(&a, "held_elsewhere").await;
    a.tick(&cut).await;
    a.tick(&cut).await;
    let failed = status(&mut records, &a, ARCHIVE_STATUS, &cut, "failed").await;
    assert_eq!(
        failed,
        json!({"kind":"failed","step":"moving_location","code":"location_moved","detail":{"holder":B}})
    );
    assert!(!a
        .participants
        .values()
        .any(|peer| !peer.frozen().is_empty()));
    ArchiveMachine::close_all([a]).await;
    records.bytes()
}

pub(super) async fn restore(
    archive: &str,
    b: &ArchiveMachine,
    missing: &ArchiveMachine,
) -> Vec<u8> {
    let mut records = Records::default();
    records.alias(archive, "11111111111111111111111111111111");
    for (code, detail, alias) in [
        (
            "archive_ticket_unknown",
            None,
            "66666666666666666666666666666666",
        ),
        (
            "archive_not_found",
            None,
            "77777777777777777777777777777777",
        ),
        (
            "archive_protection_unavailable",
            None,
            "88888888888888888888888888888888",
        ),
        (
            "archive_unreadable",
            Some(json!({"reason":"damaged"})),
            "99999999999999999999999999999999",
        ),
    ] {
        let cut = admit(
            &mut records,
            b,
            DIRECT,
            RESTORE,
            restore_request(archive, code),
            alias,
        )
        .await;
        b.door.script(
            "cut.takeover",
            Effect::ArchiveRefuse(code.into(), detail.clone()),
        );
        b.tick(&cut).await;
        status(&mut records, b, RESTORE_STATUS, &cut, "cancelling").await;
        b.tick(&cut).await;
        let failed = status(&mut records, b, RESTORE_STATUS, &cut, "failed").await;
        assert_eq!(failed["step"], "taking_over");
        assert_eq!(failed["code"], code);
        assert_eq!(failed.get("detail"), detail.as_ref());
        assert_no_ticket(b, &cut);
    }

    for (fault, code, alias) in [
        (
            ReadFault::WrongAgent,
            "archive_agent_mismatch",
            "16161616161616161616161616161616",
        ),
        (
            ReadFault::HubAuthor,
            "cut_author_mismatch",
            "17171717171717171717171717171717",
        ),
        (
            ReadFault::MissingPlan,
            "archive_plan_unreadable",
            "18181818181818181818181818181818",
        ),
    ] {
        let cut = admit(
            &mut records,
            b,
            DIRECT,
            RESTORE,
            restore_request(archive, code),
            alias,
        )
        .await;
        *b.edits.read_fault.lock().unwrap() = Some(fault);
        b.drive_to(&cut, MoveStep::Aborted).await;
        *b.edits.read_fault.lock().unwrap() = None;
        let failed = status(&mut records, b, RESTORE_STATUS, &cut, "failed").await;
        assert_eq!(
            failed["code"],
            code,
            "{failed}, checkpoint: {:?}",
            b.row(&cut)
        );
        assert_eq!(failed["step"], "taking_over", "{failed}");
        assert_no_ticket(b, &cut);
    }

    let runner = &b.participants["runner"];
    let reference = AgentRef::new("agent", AGENT);
    runner.hold(reference.clone());
    runner.set_diverged(reference, DivergedState::Advanced);
    for (machine, code, alias) in [
        (
            missing,
            "restore_runner_missing",
            "12121212121212121212121212121212",
        ),
        (b, "diverged", "13131313131313131313131313131313"),
    ] {
        let cut = admit(
            &mut records,
            machine,
            DIRECT,
            RESTORE,
            restore_request(archive, code),
            alias,
        )
        .await;
        for _ in 0..4 {
            machine.tick(&cut).await;
        }
        let failed = status(&mut records, machine, RESTORE_STATUS, &cut, "failed").await;
        assert_eq!(failed["step"], "checking");
        assert_eq!(failed["code"], code);
        assert_no_ticket(machine, &cut);
    }
    assert!(!runner
        .wire_calls()
        .iter()
        .any(|(op, _)| op == "agent_data.import"));
    refuse(
        &mut records,
        missing,
        DIRECT,
        TARGETS,
        json!({"agent_id":AGENT}),
        "archive_label_unavailable",
    )
    .await;
    let cut = admit(
        &mut records,
        b,
        DIRECT,
        RESTORE,
        restore_request(archive, "cancel-restore"),
        "14141414141414141414141414141414",
    )
    .await;
    let params = json!({"cut_id":cut,"request_key":"cancel"});
    let reply = call(&mut records, b, DIRECT, RESTORE_CANCEL, params).await;
    assert_eq!(reply["result"]["state"]["kind"], "cancelling");
    b.tick(&cut).await;
    assert_eq!(
        status(&mut records, b, RESTORE_STATUS, &cut, "failed").await,
        json!({"kind":"failed","step":"taking_over","code":"cancelled"})
    );
    records.bytes()
}
