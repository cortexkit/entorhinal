//! Replay Thalamus's (Agent Runner's) recorded `agent-data/v1` move samples
//! through the move driver's participant client.
//!
//! Thalamus moves OpenCode 2 (2.4.3), Pi (1.7.0) and Claude Code (2.1.332)
//! conversations. Its owner recorded the bodies its real encoder answered in
//! the real-host move tests, 21 files per host; a byte-exact copy lives in
//! `tests/fixtures/thalamus-agent-data-moves-v2/`, with its origin in
//! `SOURCE.txt` there and the step behind every file in its `README.md`.
//!
//! The samples hold only replies, so each test builds the request entorhinal
//! sends for that step (one ref per host: the session the sample names) and
//! checks the reply against what the driver does with it:
//! - every reply passes the client's strict decode unchanged;
//! - `describe` declares archive support, no external copies, and the three
//!   session kinds, so admission routes each host's session to Thalamus;
//! - the prepare refusal is an allowed `busy` that the driver retries later;
//! - prepare, export, import and the runner-state frame agree on one end
//!   offset per host, so a cut sealed at prepare's values keeps the runner
//!   state;
//! - both returns answer `at_cut` from `diverged`, which lets the receiver
//!   import instead of aborting the move as diverged.
//!
//! The steps that need the driver's own state live beside the code they
//! exercise: the `agent_busy` refusal and the idle pass in `move_admission`'s
//! tests, and the sealed plan, the identical prepare retry and the recorded
//! release enforcement in `move_source`'s tests. A sample entorhinal would
//! reject or read differently fails naming its host and file.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_data::errors::{
    allowed_refusals, codes, driver_action_for, DriverAction, ErrorBody, RefusalCode,
};
use cortexkit_role_agent_data::release::ArchiveId;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{service_call_error, LogTransport, TransportError};
use crate::move_driver::participant_action;
use crate::participant_client::{
    describe_participants, plan_participants, AgentRef, BusyReply, BusyRequest, BusyState,
    ClientError, CutId, CutRequest, DescribeRequest, DivergedState, ExportReply, ImportReply, Op,
    ParticipantClient, PrepareReply, Refs, Refusal, ReleaseRequest, Request,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "thalamus";

/// The SHA-256 of the published `SHA256SUMS`. Pinning the list itself means a
/// changed sample fails even when its line in the list was edited to match.
const SUMS_SHA256: &str = "153806e66d8d9a53f73e4693327a8e347fdfa50833606dfbf96cefd1cc37d161";
// The published checksum list does not cover its README.
const README_SHA256: &str = "fc03bfa6339728371dea1126b73ecf2968006b010b9fb51066c4c79f0de205e9";

/// One recorded host: its folder, the ref kind Thalamus gives its sessions,
/// and the end offset the README's table gives for prepare and export.
struct Host {
    dir: &'static str,
    ref_kind: &'static str,
    end_offset: u64,
}

const HOSTS: [Host; 3] = [
    Host {
        dir: "opencode2",
        ref_kind: "opencode2-session",
        end_offset: 10349,
    },
    Host {
        dir: "pi",
        ref_kind: "pi-session",
        end_offset: 13219,
    },
    Host {
        dir: "claude-code",
        ref_kind: "claude-code-session",
        end_offset: 22160,
    },
];

/// Every file in a host folder, as the README describes them.
const STEPS: [&str; 21] = [
    "abort-after-export",
    "abort-after-prepare",
    "activate",
    "busy-idle",
    "busy-running",
    "describe",
    "export",
    "held-write-archive",
    "held-write-holder",
    "import",
    "prepare",
    "prepare-running",
    "release-archive",
    "release-holder",
    "return-advanced-activate",
    "return-advanced-diverged",
    "return-advanced-import",
    "return-exact-activate",
    "return-exact-diverged",
    "return-exact-import",
    "runner-state-frame",
];

/// The steps whose file is a successful `{"result": ...}` reply to an
/// agent-data request entorhinal sends.
const REPLIES: [&str; 17] = [
    "describe",
    "busy-idle",
    "busy-running",
    "prepare",
    "export",
    "import",
    "activate",
    "abort-after-prepare",
    "abort-after-export",
    "release-archive",
    "release-holder",
    "return-exact-diverged",
    "return-exact-import",
    "return-exact-activate",
    "return-advanced-diverged",
    "return-advanced-import",
    "return-advanced-activate",
];

/// The move's cut, and the later cut that moves the conversation back.
const MOVE_CUT: &str = "0123456789abcdef0123456789abcdef";
const RETURN_CUT: &str = "fedcba9876543210fedcba9876543210";
const HOLDER: &str = "02020202020202020202020202020202";
const ARCHIVE: &str = "03030303030303030303030303030303";

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/thalamus-agent-data-moves-v2")
}

fn read_bytes(name: &str) -> Vec<u8> {
    std::fs::read(samples_dir().join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn read_json(host: &Host, step: &str) -> Value {
    let name = format!("{}/{step}.json", host.dir);
    serde_json::from_slice(&read_bytes(&name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn check_digest(name: &str, bytes: &[u8], expected: &str) {
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        expected,
        "{name} differs from the published bytes"
    );
}

/// The session a host's samples are about, read from its prepare item, so
/// each request names the ref the recorded reply answers.
fn session(host: &Host) -> AgentRef {
    let prepare = read_json(host, "prepare");
    let item = &prepare["result"]["items"][0];
    AgentRef::new(
        item["ref_kind"]
            .as_str()
            .expect("prepare item names its kind"),
        item["ref"].as_str().expect("prepare item names its ref"),
    )
}

fn cut(host: &Host, cut_id: &str) -> CutRequest {
    CutRequest::new(
        Refs::new(vec![session(host)]).expect("one ref is a valid set"),
        CutId::new(cut_id).expect("test cut id is valid"),
    )
}

/// The request entorhinal sends at the step a sample records.
fn request_for(host: &Host, step: &str) -> Request {
    let (cut_id, op) = match step.strip_prefix("return-") {
        // `return-exact-import` and `return-advanced-import` are the same op
        // on the cut that moves the conversation back.
        Some(rest) => (RETURN_CUT, rest.split_once('-').map_or(rest, |(_, op)| op)),
        None => (MOVE_CUT, step),
    };
    let refs = || Refs::new(vec![session(host)]).expect("one ref is a valid set");
    let cut_id_value = || CutId::new(cut_id).expect("test cut id is valid");
    match op {
        "describe" => Request::Describe(DescribeRequest::new()),
        "busy-idle" | "busy-running" => Request::Busy(BusyRequest::new(refs())),
        "prepare" => Request::Prepare(cut(host, cut_id)),
        "export" => Request::Export(cut(host, cut_id)),
        "diverged" => Request::Diverged(cut(host, cut_id)),
        "import" => Request::Import(cut(host, cut_id)),
        "activate" => Request::Activate(cut(host, cut_id)),
        "abort-after-prepare" | "abort-after-export" => Request::Abort(cut(host, cut_id)),
        "release-holder" => Request::Release(ReleaseRequest::new(
            refs(),
            cut_id_value(),
            HOLDER.to_owned(),
        )),
        "release-archive" => Request::Release(ReleaseRequest::to_archive(
            refs(),
            cut_id_value(),
            ArchiveId::new(ARCHIVE).expect("test archive id is valid"),
        )),
        other => panic!("{}/{step}: no request for {other}", host.dir),
    }
}

/// Stands in for Thalamus's opened agent-data route: it checks the client
/// sends the request built for the step, then answers once with the sample.
struct SampleTransport {
    at: String,
    request: Request,
    answer: Mutex<Option<Result<Vec<u8>, TransportError>>>,
}

#[async_trait]
impl LogTransport for SampleTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        assert_eq!(method, self.request.op().method(), "{}: method", self.at);
        assert_eq!(params, self.request.params(), "{}: params", self.at);
        self.answer
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("{}: the client called twice", self.at))
    }
}

fn sample_participant(
    at: &str,
    request: &Request,
    answer: Result<Vec<u8>, TransportError>,
) -> (Participant, Arc<SampleTransport>) {
    let transport = Arc::new(SampleTransport {
        at: at.to_owned(),
        request: request.clone(),
        answer: Mutex::new(Some(answer)),
    });
    let participant = Participant {
        module_id: MODULE.into(),
        transport: transport.clone(),
    };
    (participant, transport)
}

fn reply_value<T: Serialize>(reply: T) -> Value {
    serde_json::to_value(reply).expect("a decoded reply serializes")
}

// Use the operation-specific methods, not serde alone: the client also checks
// busy and diverged against the requested refs and classifies refusals.
async fn replay(
    at: &str,
    request: &Request,
    answer: Result<Vec<u8>, TransportError>,
) -> Result<Value, ClientError> {
    let (participant, transport) = sample_participant(at, request, answer);
    let client = ParticipantClient::new(&participant);
    let result = match request {
        Request::Describe(_) => client.describe().await.map(reply_value),
        Request::Busy(busy) => client.busy(busy.refs.as_slice()).await.map(reply_value),
        Request::Status(cut) => client.status(cut).await.map(reply_value),
        Request::Prepare(cut) => client.prepare(cut).await.map(reply_value),
        Request::Export(cut) => client.export(cut).await.map(reply_value),
        Request::Diverged(cut) => client.diverged(cut).await.map(reply_value),
        Request::Import(cut) => client.import(cut).await.map(reply_value),
        Request::Activate(cut) => client.activate(cut).await.map(reply_value),
        Request::Abort(cut) => client.abort(cut).await.map(reply_value),
        Request::Release(release) => client.release(release).await.map(reply_value),
    };
    assert!(
        transport.answer.lock().unwrap().is_none(),
        "{at}: the client did not call the route"
    );
    result
}

/// Decodes a sample's `result` with the contract type the client uses for
/// that op, so the field checks below read what the driver reads.
fn typed<T: serde::de::DeserializeOwned>(host: &Host, step: &str) -> T {
    serde_json::from_value(read_json(host, step)["result"].clone())
        .unwrap_or_else(|error| panic!("{}/{step}: {error}", host.dir))
}

#[test]
fn thalamus_agent_data_samples_match_their_published_checksums() {
    let sums = read_bytes("SHA256SUMS");
    check_digest("SHA256SUMS", &sums, SUMS_SHA256);
    check_digest("README.md", &read_bytes("README.md"), README_SHA256);
    let mut listed = BTreeSet::new();
    for line in std::str::from_utf8(&sums).unwrap().lines() {
        let (sum, name) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("not a SHA256SUMS line: {line:?}"));
        check_digest(name, &read_bytes(name), sum);
        listed.insert(name.to_owned());
    }
    let expected: BTreeSet<String> = HOSTS
        .iter()
        .flat_map(|host| STEPS.map(|step| format!("{}/{step}.json", host.dir)))
        .collect();
    assert_eq!(listed, expected, "the published file list changed");

    // The folder holds the published files, the README and list, and
    // entorhinal's own SOURCE.txt, and nothing else.
    let mut present = BTreeSet::new();
    for entry in std::fs::read_dir(samples_dir()).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if entry.file_type().unwrap().is_dir() {
            for file in std::fs::read_dir(entry.path()).unwrap() {
                let file = file.unwrap().file_name().into_string().unwrap();
                present.insert(format!("{name}/{file}"));
            }
        } else {
            present.insert(name);
        }
    }
    let mut expected_present = expected;
    expected_present.extend(["README.md", "SHA256SUMS", "SOURCE.txt"].map(String::from));
    assert_eq!(present, expected_present, "the folder holds other files");
}

#[tokio::test]
async fn thalamus_agent_data_samples_replies_decode_through_the_client_unchanged() {
    let mut failures = Vec::new();
    for host in &HOSTS {
        for step in REPLIES {
            let at = format!("{}/{step}.json", host.dir);
            let published = read_json(host, step);
            let request = request_for(host, step);
            // Feed the recorded bytes as they are: each file is the whole
            // `{"result": ...}` envelope the route sent.
            match replay(&at, &request, Ok(read_bytes(&at))).await {
                Ok(decoded) if decoded == published["result"] => {}
                Ok(decoded) => failures.push(format!(
                    "{at}: decode changes {} to {decoded}",
                    published["result"]
                )),
                Err(error) => {
                    failures.push(format!("{at}: the client rejects the reply: {error:?}"))
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn thalamus_agent_data_samples_prepare_running_is_an_allowed_busy_retried_later() {
    for host in &HOSTS {
        let at = format!("{}/prepare-running.json", host.dir);
        let published = read_json(host, "prepare-running");

        // A refusal reaches entorhinal as the SDK's module error body; the
        // re-encoded body equal to the sample shows no member was dropped.
        let body: subc_protocol::ErrorBody = serde_json::from_value(published.clone())
            .unwrap_or_else(|error| panic!("{at}: not an error body: {error}"));
        assert_eq!(reply_value(&body), published, "{at}: SDK module error body");
        assert_eq!(body.code, codes::BUSY, "{at}: code");
        // The contract's typed `busy` detail decodes strictly.
        let contract: ErrorBody = serde_json::from_value(published.clone()).unwrap();
        assert!(
            contract
                .typed_detail()
                .unwrap_or_else(|error| panic!("{at}: busy detail does not decode: {error}"))
                .is_some(),
            "{at}: busy carries its typed detail"
        );
        // The refusal names the session the move prepares.
        let named = &published["detail"]["refs"][0];
        let session = session(host);
        assert_eq!(named["ref_kind"], json!(session.ref_kind), "{at}: ref_kind");
        assert_eq!(named["ref"], json!(session.r#ref), "{at}: ref");
        assert_eq!(named["reason_code"], "run_active", "{at}: reason_code");

        let expected = Refusal {
            code: body.code.clone(),
            detail: body.detail.clone(),
            message: Some(body.message.clone()),
        };
        let request = request_for(host, "prepare");
        let answer = Err(service_call_error(subc_client_rs::CallError::Module(body)));
        let decoded = replay(&at, &request, answer).await;
        let Err(ClientError::Refused(received)) = decoded else {
            panic!("{at}: expected an allowed refusal, got {decoded:?}");
        };
        assert_eq!(received, expected, "{at}: client refusal");
        let op = Op::Prepare;
        let code = RefusalCode::from_code(&received.code);
        assert!(allowed_refusals(op).contains(&code), "{at}: allowed");
        // A running turn is temporary: the driver holds the move and asks
        // again later rather than aborting it.
        assert_eq!(
            driver_action_for(op, &code),
            DriverAction::RetryLater,
            "{at}: contract action"
        );
        assert_eq!(
            participant_action(op.method(), &received.code),
            Some(DriverAction::RetryLater),
            "{at}: driver action"
        );
    }
}

#[tokio::test]
async fn thalamus_agent_data_samples_describe_routes_every_host_session_to_thalamus() {
    let kinds: Vec<_> = HOSTS.iter().map(|host| host.ref_kind).collect();
    for host in &HOSTS {
        let at = format!("{}/describe.json", host.dir);
        let request = request_for(host, "describe");
        let (participant, _) = sample_participant(&at, &request, Ok(read_bytes(&at)));
        let described = describe_participants(&[participant]).await.unwrap();
        let description = &described[0].description;
        assert!(description.archive, "{at}: archive is read as declared");
        assert!(!description.external, "{at}: external");
        assert!(!description.optional, "{at}: Thalamus is required");
        assert_eq!(description.ref_kinds, kinds, "{at}: ref_kinds");

        // Admission routes the host's session to Thalamus by its kind; a kind
        // Thalamus did not declare would refuse the plan instead.
        let session = session(host);
        assert_eq!(session.ref_kind, host.ref_kind, "{at}: prepare's kind");
        let plan = plan_participants(described, std::slice::from_ref(&session))
            .unwrap_or_else(|error| panic!("{at}: plan refused: {error:?}"));
        assert_eq!(plan.len(), 1, "{at}: one participant");
        assert_eq!(plan[0].client.module_id, MODULE);
        assert_eq!(plan[0].refs, [session], "{at}: routed refs");
    }
}

#[test]
fn thalamus_agent_data_samples_busy_running_names_its_run_and_idle_carries_nothing() {
    for host in &HOSTS {
        let idle: BusyReply = typed(host, "busy-idle");
        assert_eq!(idle.refs.len(), 1, "{}/busy-idle: one entry", host.dir);
        assert_eq!(idle.refs[0].state, BusyState::Idle);
        assert!(idle.refs[0].detail.is_none() && idle.refs[0].reason_code.is_none());

        let running: BusyReply = typed(host, "busy-running");
        let at = format!("{}/busy-running", host.dir);
        assert_eq!(running.refs.len(), 1, "{at}: one entry");
        let entry = &running.refs[0];
        assert_eq!(entry.state, BusyState::Busy, "{at}: state");
        assert_eq!(entry.reason_code.as_deref(), Some("run_active"), "{at}");
        let run_id = entry
            .detail
            .as_ref()
            .and_then(|detail| detail["run_id"].as_str())
            .unwrap_or_else(|| panic!("{at}: detail names no run_id"));
        assert!(run_id.starts_with("run_"), "{at}: run_id {run_id}");
        assert_eq!(
            entry.detail.as_ref().unwrap().as_object().unwrap().len(),
            1,
            "{at}: detail holds only run_id"
        );
    }
}

#[test]
fn thalamus_agent_data_samples_prepare_end_covers_the_runner_state_frame() {
    for host in &HOSTS {
        let at = host.dir;
        let prepare: PrepareReply = typed(host, "prepare");
        assert!(prepare.external.is_empty(), "{at}/prepare: external");
        assert_eq!(prepare.items.len(), 1, "{at}/prepare: one item");
        let item = &prepare.items[0];
        assert!(item.frozen, "{at}/prepare: frozen");
        assert_eq!(item.stream, "reserved:thalamus-harness", "{at}/prepare");
        assert_eq!(item.format, "thalamus-agent-stream/v1", "{at}/prepare");
        assert_eq!(item.session_ref, item.r#ref, "{at}/prepare: sessionRef");
        assert_eq!(
            item.end_offset, host.end_offset,
            "{at}/prepare: README's endOffset"
        );

        // The driver seals the cut at prepare's values before export, so the
        // export end must be the same or the sealed cut would drop data.
        let export: ExportReply = typed(host, "export");
        assert_eq!(export.items.len(), 1, "{at}/export: one item");
        assert_eq!(export.items[0].session_ref, item.session_ref, "{at}/export");
        assert_eq!(
            export.items[0].end_offset, item.end_offset,
            "{at}/export: endOffset equals prepare's"
        );

        // The frame that ends the cut is inside prepare's range.
        let frame = read_json(host, "runner-state-frame");
        assert_eq!(frame["kind"], "runner_state", "{at}/runner-state-frame");
        assert_eq!(
            frame["endOffset"],
            json!(item.end_offset),
            "{at}/runner-state-frame: ends at prepare's endOffset"
        );
        let start = frame["startOffset"].as_u64().expect("frame start");
        assert!(start < item.end_offset, "{at}/runner-state-frame: start");
        assert_eq!(
            frame["payloadExcerpt"]["session_ref"],
            json!(item.session_ref),
            "{at}/runner-state-frame: session_ref"
        );

        // The receiver imports exactly the sealed item.
        let import: ImportReply = typed(host, "import");
        assert_eq!(import.items.len(), 1, "{at}/import: one item");
        let imported = &import.items[0];
        assert_eq!(
            (&imported.session_ref, imported.end_offset, &imported.digest),
            (&item.session_ref, item.end_offset, &item.digest),
            "{at}/import: matches prepare"
        );
        assert!(imported.dropped.is_none(), "{at}/import: dropped");
    }
}

#[tokio::test]
async fn thalamus_agent_data_samples_returns_are_at_cut_so_the_receiver_imports() {
    for host in &HOSTS {
        let prepare: PrepareReply = typed(host, "prepare");
        let item = &prepare.items[0];
        for form in ["exact", "advanced"] {
            let at = format!("{}/return-{form}-diverged.json", host.dir);
            let request = request_for(host, &format!("return-{form}-diverged"));
            let Request::Diverged(cut) = &request else {
                unreachable!("diverged request");
            };
            let (participant, _) = sample_participant(&at, &request, Ok(read_bytes(&at)));
            let reply = ParticipantClient::new(&participant)
                .diverged(cut)
                .await
                .unwrap_or_else(|error| panic!("{at}: {error:?}"));
            // The receiver aborts the move as diverged when any entry is
            // `advanced` or `unknown`; `at_cut` lets it go on to import.
            assert_eq!(reply.refs.len(), 1, "{at}: one entry");
            assert_eq!(reply.refs[0].state, DivergedState::AtCut, "{at}: state");
            assert!(reply.refs[0].reason.is_none(), "{at}: reason");
        }

        // `exact` returns the conversation as it left; `advanced` returns it
        // after the other machine added to it, so its end moves forward.
        let exact: ImportReply = typed(host, "return-exact-import");
        assert_eq!(exact.items.len(), 1);
        assert_eq!(
            (
                &exact.items[0].session_ref,
                exact.items[0].end_offset,
                &exact.items[0].digest
            ),
            (&item.session_ref, item.end_offset, &item.digest),
            "{}/return-exact-import: matches the first move's cut",
            host.dir
        );
        let advanced: ImportReply = typed(host, "return-advanced-import");
        assert_eq!(advanced.items.len(), 1);
        let at = format!("{}/return-advanced-import", host.dir);
        assert_eq!(advanced.items[0].session_ref, item.session_ref, "{at}");
        assert!(advanced.items[0].end_offset > item.end_offset, "{at}: end");
        assert_ne!(advanced.items[0].digest, item.digest, "{at}: digest");
    }
}

#[test]
fn thalamus_agent_data_samples_held_writes_are_not_agent_data_replies() {
    // These record Thalamus refusing its own host's write after the session
    // was released. No agent-data request returns them, so entorhinal never
    // reads them; this only pins that they are SDK error bodies carrying a
    // code outside the agent-data refusal set.
    for host in &HOSTS {
        for step in ["held-write-archive", "held-write-holder"] {
            let at = format!("{}/{step}.json", host.dir);
            let published = read_json(host, step);
            let body: subc_protocol::ErrorBody = serde_json::from_value(published.clone())
                .unwrap_or_else(|error| panic!("{at}: not an error body: {error}"));
            assert_eq!(reply_value(&body), published, "{at}: error body");
            assert_eq!(body.code, "session_held_elsewhere", "{at}: code");
            assert!(!codes::ALL.contains(&body.code.as_str()), "{at}: code");
        }
    }
}
