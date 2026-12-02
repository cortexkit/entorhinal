//! Pin Thalamus's recorded `agent-data/v1` moves and archive restores against
//! the participant client and hub advertisement. The fixture README names the
//! real-host tests that recorded the samples with `cortexkit-role-agent-data` 0.4.2.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use cortexkit_role_agent_data::errors::{
    allowed_refusals, codes, driver_action_for, DriverAction, ErrorBody, RefusalCode,
};
use serde_json::{json, Value};

use crate::hub_moves::Participant as HubParticipant;
use crate::log_client::{service_call_error, TransportError};
use crate::move_driver::{advertised_participant, participant_action, InvalidFormats};
use crate::participant_client::{
    AgentRef, BusyReply, BusyState, ClientError, DescribeReply, DivergedReply, DivergedState,
    ExportReply, ImportReply, Op, PrepareReply, Refusal, Request,
};
use crate::participant_client_thalamus_samples_tests::{
    check_digest, replay, request_for_session, RETURN_CUT,
};

const SUMS_SHA256: &str = "63288e99ab7ce868c7290f315b3048865699fcef89b20514858c32e22cb770dd";
const SOURCE_CUT: &str = "3ca04221932c46e1bddce3c22c15ad97";

struct Host {
    dir: &'static str,
    ref_kind: &'static str,
    format: &'static str,
}

const OPENCODE: Host = Host {
    dir: "opencode2",
    ref_kind: "opencode2-session",
    format: "opencode2/2.4.3/1",
};
const PI: Host = Host {
    dir: "pi",
    ref_kind: "pi-session",
    format: "pi/1.7.0/1",
};
const CLAUDE: Host = Host {
    dir: "claude-code",
    ref_kind: "claude-code-session",
    format: "claude-code/2.1.332/1",
};
const HOSTS: [Host; 3] = [CLAUDE, OPENCODE, PI];

const REPLIES: [&str; 16] = [
    "describe",
    "busy-idle",
    "busy-running",
    "prepare",
    "export",
    "import",
    "activate",
    "release-archive",
    "release-holder",
    "return-exact-diverged",
    "return-exact-import",
    "return-exact-activate",
    "return-exact-abort",
    "return-advanced-diverged",
    "return-advanced-import",
    "return-advanced-activate",
];
const RESTORE_REQUESTS: [(&str, Op); 3] = [
    ("return-exact-import", Op::Import),
    ("return-exact-activate", Op::Activate),
    ("return-exact-abort", Op::Abort),
];
const HELD_WRITES: [&str; 2] = ["held-write-archive", "held-write-holder"];
const OTHER_SOURCE: &str = "return-exact-import-other-source";
const INCOMPATIBLE_FORMAT: &str = "import-incompatible-format";

fn import_refusal_steps(host: &Host) -> impl Iterator<Item = &'static str> {
    std::iter::once(OTHER_SOURCE).chain((host.dir == OPENCODE.dir).then_some(INCOMPATIBLE_FORMAT))
}

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/agent-data-moves-v3")
}

fn sample_name(host: &Host, step: &str) -> String {
    format!("{}/{step}.json", host.dir)
}

fn request_name(host: &Host, step: &str) -> String {
    sample_name(host, &format!("{step}-request"))
}

fn read_bytes(name: &str) -> Vec<u8> {
    std::fs::read(samples_dir().join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn read_json(name: &str) -> Value {
    serde_json::from_slice(&read_bytes(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

#[test]
fn thalamus_v3_agent_data_samples_match_their_published_checksums() {
    let sums = read_bytes("SHA256SUMS");
    check_digest("SHA256SUMS", &sums, SUMS_SHA256);
    let mut listed = BTreeSet::new();
    for line in std::str::from_utf8(&sums).unwrap().lines() {
        let (sum, name) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("not a SHA256SUMS line: {line:?}"));
        check_digest(name, &read_bytes(name), sum);
        assert!(
            listed.insert(name.to_owned()),
            "duplicate checksum for {name}"
        );
    }

    // Account for every sample so a new file can't be checksummed but skipped
    // by the replay, request, or non-wire checks.
    let expected: BTreeSet<String> = HOSTS
        .iter()
        .flat_map(|host| {
            REPLIES
                .into_iter()
                .chain(HELD_WRITES)
                .chain(["prepare-running", "runner-state-frame"])
                .map(|step| sample_name(host, step))
                .chain(RESTORE_REQUESTS.map(|(step, _)| request_name(host, step)))
                .chain(
                    import_refusal_steps(host)
                        .flat_map(|step| [sample_name(host, step), request_name(host, step)]),
                )
        })
        .chain(["README.md".to_owned()])
        .collect();
    assert_eq!(listed, expected, "the published file list changed");
}

fn decode<T: serde::de::DeserializeOwned>(at: &str, value: &Value) -> T {
    serde_json::from_value(value.clone()).unwrap_or_else(|error| panic!("{at}: {error}"))
}

fn recorded_request(at: &str, op: Op) -> Request {
    let wire = read_json(at);
    assert_eq!(wire["method"], op.method(), "{at}: method");
    let request = Request::decode(op.method(), &wire["params"])
        .unwrap_or_else(|error| panic!("{at}: request rejected: {error:?}"));
    assert_eq!(
        json!({"method": request.op().method(), "params": request.params()}),
        wire,
        "{at}: request changed on decode"
    );
    request
}

fn restore_requests(host: &Host, session: &AgentRef) -> BTreeMap<&'static str, Request> {
    let requests = BTreeMap::from(RESTORE_REQUESTS.map(|(step, op)| {
        let at = request_name(host, step);
        let request = recorded_request(&at, op);
        let (Request::Import(cut) | Request::Activate(cut) | Request::Abort(cut)) = &request else {
            panic!("{at}: not a restore request: {request:?}");
        };
        assert_eq!(
            cut.refs.as_slice(),
            std::slice::from_ref(session),
            "{at}: refs"
        );
        assert_eq!(
            cut.source_cut_id.as_ref().map(|id| id.as_str()),
            Some(SOURCE_CUT),
            "{at}: sourceCutId must name the cut that sealed the archive"
        );
        assert_ne!(
            cut.cut_id.as_str(),
            SOURCE_CUT,
            "{at}: restore has its own cutId"
        );
        (step, request)
    }));
    let imported = requests["return-exact-import"].cut_id();
    assert_eq!(
        requests["return-exact-activate"].cut_id(),
        imported,
        "{}: activate the imported restore",
        sample_name(host, "return-exact-activate-request")
    );
    assert_ne!(
        requests["return-exact-abort"].cut_id(),
        imported,
        "{}: abort an earlier attempt, not the restore that completed",
        sample_name(host, "return-exact-abort-request")
    );
    requests
}

fn refusal(at: &str, wire: &Value) -> (TransportError, Refusal) {
    let body: subc_protocol::ErrorBody = decode(at, wire);
    assert_eq!(
        serde_json::to_value(&body).unwrap(),
        *wire,
        "{at}: SDK error body"
    );
    let expected = Refusal {
        code: body.code.clone(),
        detail: body.detail.clone(),
        message: Some(body.message.clone()),
    };
    let answer = service_call_error(subc_client_rs::CallError::Module(body));
    (answer, expected)
}

async fn replay_refusal(
    at: &str,
    request: &Request,
    wire: &Value,
    expected_code: &str,
    action: DriverAction,
) {
    let (answer, expected) = refusal(at, wire);
    assert_eq!(expected.code, expected_code, "{at}: refusal code");
    let decoded = replay(at, request, Err(answer)).await;
    let Err(ClientError::Refused(received)) = decoded else {
        panic!("{at}: expected an allowed refusal, got {decoded:?}");
    };
    assert_eq!(received, expected, "{at}: client refusal");
    let code = RefusalCode::from_code(&received.code);
    let op = request.op();
    assert!(allowed_refusals(op).contains(&code), "{at}: allowed");
    assert_eq!(
        driver_action_for(op, &code),
        action,
        "{at}: contract action"
    );
    assert_eq!(
        participant_action(op.method(), &received.code),
        Some(action),
        "{at}: driver action"
    );
}

async fn check_refusals(host: &Host, session: &AgentRef) {
    let at = sample_name(host, "prepare-running");
    let wire = read_json(&at);
    let contract: ErrorBody = decode(&at, &wire);
    assert!(
        contract
            .typed_detail()
            .unwrap_or_else(|error| panic!("{at}: {error}"))
            .is_some(),
        "{at}: busy carries typed detail"
    );
    assert_eq!(
        wire["detail"]["refs"][0]["ref_kind"], session.ref_kind,
        "{at}"
    );
    assert_eq!(wire["detail"]["refs"][0]["ref"], session.r#ref, "{at}");
    assert_eq!(
        wire["detail"]["refs"][0]["reason_code"], "run_active",
        "{at}"
    );

    let request = request_for_session(session, SOURCE_CUT, "prepare");
    // A running turn is temporary, so the move waits and tries again later.
    replay_refusal(&at, &request, &wire, codes::BUSY, DriverAction::RetryLater).await;

    for step in HELD_WRITES {
        let at = sample_name(host, step);
        let (answer, expected) = refusal(&at, &read_json(&at));
        let TransportError::Refusal {
            code,
            detail,
            message,
        } = answer
        else {
            panic!("{at}: expected a module refusal, got {answer:?}");
        };
        assert_eq!(
            Refusal {
                code,
                detail,
                message
            },
            expected,
            "{at}: transport refusal"
        );
        assert_eq!(
            expected.code, "session_held_elsewhere",
            "{at}: host refusal code"
        );

        // These are replies to writes on Thalamus's own route, so the move
        // driver never acts on them. If looked up as agent-data refusals, they
        // are not allowed on any op and the action table defaults to Abort.
        let code = RefusalCode::from_code(&expected.code);
        for op in Op::ALL {
            assert!(
                !allowed_refusals(op).contains(&code),
                "{at}: not an agent-data refusal"
            );
            assert_eq!(driver_action_for(op, &code), DriverAction::Abort, "{at}");
            assert_eq!(
                participant_action(op.method(), &expected.code),
                Some(DriverAction::Abort),
                "{at}"
            );
        }
    }
}

async fn check_import_refusals(host: &Host, original: &Request) {
    let Request::Import(original) = original else {
        unreachable!("the exact-return request is an import");
    };
    for step in import_refusal_steps(host) {
        let request_at = request_name(host, step);
        let request = recorded_request(&request_at, Op::Import);
        let Request::Import(cut) = &request else {
            panic!("{request_at}: not an import request: {request:?}");
        };
        let at = sample_name(host, step);
        let wire = read_json(&at);
        let code = if step == OTHER_SOURCE {
            // The restore cut keys the import. Changing the source archive
            // makes it a different request even with the same cut and refs.
            assert_eq!(
                cut.cut_id, original.cut_id,
                "{request_at}: same restore cut"
            );
            assert_eq!(
                cut.refs.as_slice(),
                original.refs.as_slice(),
                "{request_at}: same refs"
            );
            assert!(cut.source_cut_id.is_some(), "{request_at}: sourceCutId");
            assert_ne!(
                cut.source_cut_id, original.source_cut_id,
                "{request_at}: different archive cut"
            );
            assert!(wire.get("detail").is_none(), "{at}: no detail");
            codes::ID_REUSED
        } else {
            assert!(
                cut.source_cut_id.is_none(),
                "{request_at}: move, not restore"
            );
            let [session] = cut.refs.as_slice() else {
                panic!("{request_at}: expected one OpenCode session");
            };
            assert_eq!(session.ref_kind, host.ref_kind, "{request_at}: ref kind");
            assert_eq!(
                wire["detail"],
                json!({"found": "opencode2/2.4.2/1", "required": host.format}),
                "{at}: found and required formats"
            );
            let contract: ErrorBody = decode(&at, &wire);
            assert!(
                contract
                    .typed_detail()
                    .unwrap_or_else(|error| panic!("{at}: {error}"))
                    .is_some(),
                "{at}: incompatible_version carries typed detail"
            );
            codes::INCOMPATIBLE_VERSION
        };
        replay_refusal(&at, &request, &wire, code, DriverAction::Abort).await;
    }
}

fn check_move_sequence(host: &Host, replies: &BTreeMap<&str, Value>, prepare: &PrepareReply) {
    let at = sample_name(host, "busy-idle");
    let idle: BusyReply = decode(&at, &replies["busy-idle"]);
    assert_eq!(idle.refs[0].state, BusyState::Idle, "{at}");
    assert!(
        idle.refs[0].detail.is_none() && idle.refs[0].reason_code.is_none(),
        "{at}"
    );
    let at = sample_name(host, "busy-running");
    let running: BusyReply = decode(&at, &replies["busy-running"]);
    assert_eq!(running.refs[0].state, BusyState::Busy, "{at}");
    assert_eq!(
        running.refs[0].reason_code.as_deref(),
        Some("run_active"),
        "{at}"
    );

    let at = sample_name(host, "prepare");
    let item = &prepare.items[0];
    assert!(prepare.external.is_empty(), "{at}: no external copies");
    assert!(item.frozen, "{at}: frozen");
    assert_eq!(item.stream, "reserved:thalamus-harness", "{at}: stream");
    assert_eq!(item.session_ref, item.r#ref, "{at}: sessionRef");

    // The source seals at prepare's end offset, so export and the final
    // runner-state frame must end there too or the published cut loses data.
    let at = sample_name(host, "export");
    let export: ExportReply = decode(&at, &replies["export"]);
    assert_eq!(export.items.len(), 1, "{at}: one item");
    assert_eq!(
        export.items[0].session_ref, item.session_ref,
        "{at}: sessionRef"
    );
    assert_eq!(
        export.items[0].end_offset, item.end_offset,
        "{at}: endOffset"
    );

    let at = sample_name(host, "runner-state-frame");
    let frame = read_json(&at);
    assert_eq!(frame["kind"], "runner_state", "{at}");
    assert_eq!(
        frame["endOffset"], item.end_offset,
        "{at}: frame ends at prepare's endOffset"
    );
    assert!(
        frame["startOffset"].as_u64().unwrap() < item.end_offset,
        "{at}: startOffset"
    );
    assert_eq!(
        frame["payloadExcerpt"]["session_ref"], item.session_ref,
        "{at}: session_ref"
    );

    for step in ["release-archive", "release-holder"] {
        assert_eq!(
            replies[step]["enforced"],
            true,
            "{}: release enforced",
            sample_name(host, step)
        );
    }
    for step in ["return-exact-diverged", "return-advanced-diverged"] {
        let at = sample_name(host, step);
        let diverged: DivergedReply = decode(&at, &replies[step]);
        // Only at_cut lets the driver proceed rather than refuse the import.
        assert_eq!(diverged.refs[0].state, DivergedState::AtCut, "{at}");
        assert!(diverged.refs[0].reason.is_none(), "{at}: no reason");
    }

    // Import and archive restore retain the sealed item. The advanced move
    // back carries work done on the other host and has a later end offset.
    for step in ["import", "return-exact-import", "return-advanced-import"] {
        let at = sample_name(host, step);
        let imported: ImportReply = decode(&at, &replies[step]);
        assert_eq!(imported.items.len(), 1, "{at}: one item");
        let imported = &imported.items[0];
        assert_eq!(imported.session_ref, item.session_ref, "{at}: sessionRef");
        assert!(imported.dropped.is_none(), "{at}: nothing dropped");
        if step == "return-advanced-import" {
            assert!(
                imported.end_offset > item.end_offset,
                "{at}: endOffset advanced"
            );
            assert_ne!(imported.digest, item.digest, "{at}: a different cut digest");
        } else {
            assert_eq!(
                imported.end_offset, item.end_offset,
                "{at}: sealed endOffset"
            );
            assert_eq!(imported.digest, item.digest, "{at}: sealed digest");
        }
    }
}

#[derive(Clone, Default)]
struct WarnLog(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for WarnLog {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn check_advertisement(host: &Host, reply: &Value, prepare: &PrepareReply) {
    let at = sample_name(host, "describe");
    let description: DescribeReply = decode(&at, reply);
    assert!(description.archive, "{at}: supports archives");
    assert!(!description.external, "{at}: no external copies");
    // The receiver advertises only the harness it hosts, so admission can
    // reject any other ref kind before the source freezes the session.
    assert_eq!(description.ref_kinds, [host.ref_kind], "{at}: ref_kinds");

    // Capture only this call's warnings without changing logging for other
    // tests. An invalid declaration would warn and drop the formats.
    let log = WarnLog::default();
    let output = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || output.clone())
        .finish();
    let mut invalid = InvalidFormats::new();
    let advertised = tracing::subscriber::with_default(subscriber, || {
        advertised_participant("thalamus".to_owned(), description, &mut invalid)
    });
    let bytes = log.0.lock().unwrap();
    assert!(
        bytes.is_empty(),
        "{at}: {}",
        String::from_utf8_lossy(&bytes)
    );
    assert!(invalid.is_empty(), "{at}: no invalid format declarations");

    let record = serde_json::to_value(&advertised).unwrap();
    assert_eq!(
        record,
        json!({
            "module": "thalamus",
            "ref_kinds": [host.ref_kind],
            "optional": false,
            "formats": reply["formats"],
        }),
        "{at}: hub participant entry"
    );
    let read_back: HubParticipant = decode(&at, &record);
    let formats = read_back.formats.expect("formats in the hub entry");
    // This exercises the hub token rule with the slash and dot in the actual
    // OpenCode format, not a simplified token without version punctuation.
    assert!(formats.valid(), "{at}: hub format tokens are valid");
    assert!(
        formats.writes.keys().eq(read_back.ref_kinds.iter()),
        "{at}: formats.writes and ref_kinds name the same ref kind"
    );
    assert_eq!(
        formats.writes[host.ref_kind], host.format,
        "{at}: write format"
    );
    assert_eq!(
        formats.reads.iter().collect::<BTreeSet<_>>(),
        formats.writes.values().collect::<BTreeSet<_>>(),
        "{at}: reads exactly the formats it writes"
    );
    assert_eq!(
        formats.reads.len(),
        formats.writes.len(),
        "{at}: no duplicate reads"
    );
    for item in &prepare.items {
        let at = sample_name(host, "prepare");
        assert_eq!(item.format, host.format, "{at}: prepared format");
        assert!(
            formats.reads.contains(&item.format),
            "{at}: prepared format is readable"
        );
    }
}

async fn check_host(host: &Host) {
    let at = sample_name(host, "prepare");
    let prepare: PrepareReply = decode(&at, &read_json(&at)["result"]);
    assert_eq!(prepare.items.len(), 1, "{at}: one item");
    assert_eq!(prepare.items[0].ref_kind, host.ref_kind, "{at}: ref kind");
    let session = AgentRef::new(host.ref_kind, prepare.items[0].r#ref.as_str());
    let restores = restore_requests(host, &session);
    let restore_cut = restores["return-exact-import"].cut_id().unwrap().as_str();

    let mut replies = BTreeMap::new();
    for step in REPLIES {
        let at = sample_name(host, step);
        let request = restores.get(step).cloned().unwrap_or_else(|| {
            // Diverged is a stream check and does not take sourceCutId.
            if step == "return-exact-diverged" {
                request_for_session(&session, restore_cut, "diverged")
            } else if let Some(op) = step.strip_prefix("return-advanced-") {
                request_for_session(&session, RETURN_CUT, op)
            } else {
                request_for_session(&session, SOURCE_CUT, step)
            }
        });
        let decoded = replay(&at, &request, Ok(read_bytes(&at)))
            .await
            .unwrap_or_else(|error| panic!("{at}: client rejected reply: {error:?}"));
        // Compare JSON values after typed re-encoding, without requiring the
        // same key order or whitespace.
        assert_eq!(
            decoded,
            read_json(&at)["result"],
            "{at}: reply changed on decode"
        );
        replies.insert(step, decoded);
    }

    check_advertisement(host, &replies["describe"], &prepare);
    check_move_sequence(host, &replies, &prepare);
    check_refusals(host, &session).await;
    check_import_refusals(host, &restores["return-exact-import"]).await;
}

#[tokio::test]
async fn thalamus_v3_agent_data_samples_opencode_move_and_restore() {
    check_host(&OPENCODE).await;
}

#[tokio::test]
async fn thalamus_v3_agent_data_samples_pi_move_and_restore() {
    check_host(&PI).await;
}

#[tokio::test]
async fn thalamus_v3_agent_data_samples_claude_code_move_and_restore() {
    check_host(&CLAUDE).await;
}
