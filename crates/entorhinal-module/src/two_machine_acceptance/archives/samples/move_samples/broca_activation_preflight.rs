use super::*;
use crate::{
    log_client::service_call_error,
    move_receiver::poll_hub,
    participant_client::{AgentRef, ClientError},
    participant_client_thalamus_samples_tests::{check_digest, replay, request_for_session},
};
use cortexkit_role_agent_data::{
    errors::{allowed_refusals, driver_action_for, DriverAction, ErrorBody, RefusalCode},
    Op,
};

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/broca-activation-preflight-v1")
            .join(name),
    )
    .unwrap_or_else(|error| panic!("{name}: {error}"))
}

#[test]
fn broca_activation_preflight_checksums() {
    let sums = fixture("SHA256SUMS");
    check_digest(
        "SHA256SUMS",
        &sums,
        "ed5d7939670e4e12a5ca8e242d6d87eecd1be693165a4514cc721b1c70bdce3b",
    );
    for line in std::str::from_utf8(&sums).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        check_digest(name, &fixture(name), digest);
    }
}

async fn check(name: &str, code: &str, reason: &str) {
    let bytes = fixture(name);
    let body: ErrorBody = serde_json::from_slice(&bytes).unwrap();
    let typed_reason = match code {
        "digest_mismatch" => body.digest_mismatch_detail().unwrap().unwrap().reason,
        "participant_failed" => body.participant_failed_detail().unwrap().unwrap().reason,
        _ => panic!("{name}: unexpected code {code}"),
    };
    assert_eq!(
        typed_reason.as_deref(),
        Some(reason),
        "{name}: typed detail"
    );
    let wire: subc_protocol::ErrorBody = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(wire.code, code, "{name}");
    assert_eq!(wire.detail.as_ref().unwrap()["reason"], reason, "{name}");

    let request = request_for_session(
        &AgentRef::new("session", "sample"),
        "0123456789abcdef0123456789abcdef",
        "activate",
    );
    let answer = service_call_error(subc_client_rs::CallError::Module(wire.clone()));
    let received = replay(name, &request, Err(answer)).await;
    let Err(ClientError::Refused(refusal)) = received else {
        panic!("{name}: expected allowed refusal, got {received:?}");
    };
    assert_eq!(refusal.code, code, "{name}");
    assert_eq!(refusal.detail, wire.detail, "{name}");
    assert_eq!(
        refusal.message.as_deref(),
        Some(wire.message.as_str()),
        "{name}"
    );
    let refusal_code = RefusalCode::from_code(code);
    assert!(
        allowed_refusals(Op::Activate).contains(&refusal_code),
        "{name}"
    );
    let action = driver_action_for(Op::Activate, &refusal_code);
    assert_eq!(action, DriverAction::TerminalForStep, "{name}: {code}");

    let world = World::new().await;
    let a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "broca-activation-preflight").await;
    a.drive_to(&cut, MoveStep::Published).await;
    b.read_watched(&cut, || b.hub.watched_move(&cut))
        .await
        .unwrap()
        .unwrap();
    poll_hub(&b.worker(), &b.hub).await.unwrap();
    b.drive_to(&cut, MoveStep::Staged).await;
    a.read_watched(&cut, || a.hub.watched_move(&cut))
        .await
        .unwrap()
        .unwrap();
    a.tick(&cut).await;
    b.read_watched(&cut, || b.hub.watched_move(&cut))
        .await
        .unwrap()
        .unwrap();
    b.participants["runner"].script("agent_data.activate", Effect::Refuse(refusal));
    b.drive_to(&cut, MoveStep::Activating).await;
    b.tick(&cut).await;
    let row = b.row(&cut);
    assert_eq!(row.step, MoveStep::Activating, "{name}");
    assert!(
        row.plan["_receiver"]["activation_fork"].is_object(),
        "{name}: {:?}",
        row.plan
    );
    assert!(
        !row.plan["_receiver"]["contract_violation"].is_object(),
        "{name}"
    );
    let calls = b.participants["runner"].calls();
    assert_eq!(
        calls.last().unwrap().op().method(),
        "agent_data.activate",
        "{name}"
    );
    claim_ready(&b, "held_here").await;
    let claim_before = read_claim(&b);
    b.tick(&cut).await;
    assert_eq!(
        b.participants["runner"].calls(),
        calls,
        "{name}: unexpected participant call"
    );
    assert_eq!(b.row(&cut).step, MoveStep::Activating, "{name}");
    claim_ready(&b, "held_here").await;
    let claim_after = read_claim(&b);
    assert_eq!(claim_after["epoch"], claim_before["epoch"], "{name}");
    println!("{name}: {code} => {action:?}: pass");
    ArchiveMachine::close_all([a, b]).await;
}

macro_rules! sample {
    ($test:ident, $file:literal, $code:literal, $reason:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $test() {
            drive(Box::pin(check($file, $code, $reason))).await;
        }
    };
}

sample!(
    broca_activation_preflight_destination_invalid,
    "destination-invalid.json",
    "participant_failed",
    "destination_invalid"
);
sample!(
    broca_activation_preflight_destination_setup_invalid,
    "destination-setup-invalid.json",
    "participant_failed",
    "destination_invalid"
);
sample!(
    broca_activation_preflight_import_receipt_invalid,
    "import-receipt-invalid.json",
    "participant_failed",
    "import_receipt_invalid"
);
sample!(
    broca_activation_preflight_missing_staging_folder,
    "missing-staging-folder.json",
    "digest_mismatch",
    "staging_digest_mismatch"
);
sample!(
    broca_activation_preflight_partial_activation_mismatch,
    "partial-activation-mismatch.json",
    "participant_failed",
    "partial_activation_mismatch"
);
sample!(
    broca_activation_preflight_partial_activation_missing_staging,
    "partial-activation-missing-staging.json",
    "participant_failed",
    "partial_activation_mismatch"
);
sample!(
    broca_activation_preflight_reader_too_old,
    "reader-too-old.json",
    "participant_failed",
    "reader_too_old"
);
sample!(
    broca_activation_preflight_receipt_digest_mismatch,
    "receipt-digest-mismatch.json",
    "digest_mismatch",
    "staging_digest_mismatch"
);
sample!(
    broca_activation_preflight_staging_digest_mismatch,
    "staging-digest-mismatch.json",
    "digest_mismatch",
    "staging_digest_mismatch"
);
sample!(
    broca_activation_preflight_staging_folder_at_file,
    "staging-folder-at-file.json",
    "digest_mismatch",
    "staging_digest_mismatch"
);
sample!(
    broca_activation_preflight_stream_digest_mismatch,
    "stream-digest-mismatch.json",
    "digest_mismatch",
    "staging_digest_mismatch"
);
