use super::*;
use crate::{
    log_client::service_call_error,
    move_receiver::poll_hub,
    participant_client::{AgentRef, ClientError},
    participant_client_thalamus_samples_tests::{check_digest, replay, request_for_session},
};
use cortexkit_role_agent_data::errors::{Detail, ErrorBody};

const REQUIRED: &str = "broca-store-export/1";
const FEATURES_FOUND: &str =
    "broca-store-export/1;features=session-storage/v1,synthetic-unsupported/v1";
const FEATURES_REQUIRED: &str = "broca-store-export/1;features=record-fields/v1,record-fields/v2,record-fields/v3,record-fields/v4,record-fields/v5,record-fields/v6,record-fields/v7,record-fields/v8,record-fields/v9,record-fields/v10,record-fields/v11,record-fields/v12,session-storage/v1,tool-routes/v1";

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/broca-incompatible-version-v1")
            .join(name),
    )
    .unwrap_or_else(|error| panic!("{name}: {error}"))
}

#[test]
fn broca_incompatible_version_checksums() {
    let sums = fixture("SHA256SUMS");
    check_digest(
        "SHA256SUMS",
        &sums,
        "89c6ebcd069164ffb1b77b19d6fbfa183a41cc3352ad81c3cb127fd1f3ea6aff",
    );
    for line in std::str::from_utf8(&sums).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        check_digest(name, &fixture(name), digest);
    }
}

async fn check(name: &str, found: &str, required: &str) {
    let bytes = fixture(name);
    let body: ErrorBody = serde_json::from_slice(&bytes).unwrap();
    let typed = body
        .typed_detail()
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    let Some(Detail::IncompatibleVersion(version)) = typed else {
        panic!("{name}: expected IncompatibleVersion, got {typed:?}");
    };
    assert_eq!(version.found, found, "{name}: found");
    assert_eq!(version.required, required, "{name}: required");

    let wire: subc_protocol::ErrorBody = serde_json::from_slice(&bytes).unwrap();
    let request = request_for_session(
        &AgentRef::new("session", "sample"),
        "0123456789abcdef0123456789abcdef",
        "import",
    );
    let answer = service_call_error(subc_client_rs::CallError::Module(wire.clone()));
    let received = replay(name, &request, Err(answer)).await;
    let Err(ClientError::Refused(refusal)) = received else {
        panic!("{name}: expected allowed refusal, got {received:?}");
    };
    assert_eq!(refusal.code, "incompatible_version", "{name}");
    assert_eq!(refusal.detail, wire.detail, "{name}");
    assert_eq!(
        refusal.message.as_deref(),
        Some(wire.message.as_str()),
        "{name}"
    );

    let world = World::new().await;
    let a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "broca-incompatible-version").await;
    a.drive_to(&cut, MoveStep::Published).await;
    b.read_watched(&cut, || b.hub.watched_move(&cut))
        .await
        .unwrap()
        .unwrap();
    poll_hub(&b.worker(), &b.hub).await.unwrap();
    b.participants["runner"].script("agent_data.import", Effect::Refuse(refusal));
    b.drive_to(&cut, MoveStep::Aborted).await;
    let row = b.row(&cut);
    assert_eq!(
        row.reason.as_deref(),
        Some("incompatible_version"),
        "{name}"
    );
    assert_eq!(
        row.detail,
        Some(json!({
            "module_id": "runner", "op": "agent_data.import", "code": "incompatible_version",
            "detail": wire.detail, "message": wire.message,
            "note": "Upgrade this machine to import the cut's format"
        })),
        "{name}"
    );
    let shared = b
        .read_watched(&cut, || b.hub.watched_move(&cut))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(shared.body.state, hub_moves::State::Aborted, "{name}");
    assert_eq!(
        shared.body.reason.map(String::from).as_deref(),
        Some("incompatible_version"),
        "{name}"
    );
    assert_eq!(shared.body.detail, row.detail, "{name}: shared move detail");
    ArchiveMachine::close_all([a, b]).await;
}

macro_rules! sample {
    ($test:ident, $file:literal, $found:expr, $required:expr) => {
        #[tokio::test(start_paused = true)]
        async fn $test() {
            drive(Box::pin(check($file, $found, $required))).await;
        }
    };
}

sample!(
    broca_incompatible_version_long_inner,
    "long-version-store-inner.json",
    "unknown",
    REQUIRED
);
sample!(
    broca_incompatible_version_long_stream,
    "long-version-store-stream.json",
    "unknown",
    REQUIRED
);
sample!(
    broca_incompatible_version_malformed_inner,
    "malformed-store-inner.json",
    "unknown",
    REQUIRED
);
sample!(
    broca_incompatible_version_malformed_stream,
    "malformed-store-stream.json",
    "unknown",
    REQUIRED
);
sample!(
    broca_incompatible_version_old_session_log,
    "old-session-log.json",
    "broca-wal",
    REQUIRED
);
sample!(
    broca_incompatible_version_split_label,
    "split-label-store-stream.json",
    "unknown",
    REQUIRED
);
sample!(
    broca_incompatible_version_unknown_feature,
    "unknown-store-feature.json",
    FEATURES_FOUND,
    FEATURES_REQUIRED
);
sample!(
    broca_incompatible_version_unsupported_inner,
    "unsupported-store-inner.json",
    "broca-store-export/42",
    REQUIRED
);
sample!(
    broca_incompatible_version_unsupported_stream,
    "unsupported-store-stream.json",
    "broca-store-export/42",
    REQUIRED
);
