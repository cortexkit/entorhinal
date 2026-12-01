//! Replay Prefrontal's published `agent_data.busy` detail samples through the
//! move driver's participant client.
//!
//! Source (read-only capture from Prefrontal's real handler, prefrontal
//! commit `cac848bf7c`):
//! `/Users/ufukaltinok/Work/Projects/CortexKit-scratch/prefrontal-batch-1201b/test-vectors/agent-data-busy-detail-v1/`
//! copied byte-for-byte to
//! `tests/fixtures/prefrontal-agent-data-busy-detail-v1/`:
//! - `replies.json` sha256
//!   `5c6c33fdbf1dbbe9dca6f4530c7f4663519155b1db27044a678135f36eaf4b9b`
//! - `SHA256SUMS` sha256
//!   `cef49117b715f69a5d2d8d4400cad981aae9684b1fbaa4d280c2125f92d98d21`
//!   (pins the `replies.json` above)
//! - `README.md` sha256
//!   `f9be6e7a59a9f58495d9ae1e0e0d64dc760437892ddd34dca754139c048d5262`
//!
//! Each record holds one `agent_data.busy` request and its `{"result": …}`
//! reply: `one-item` (one unfinished delegation) and `truncated` (55 open
//! items cut to keep the encoded `busy` entry under 6 KiB, with
//! `truncated: true`). The tests send every record through the same client
//! path a move uses: the request entorhinal sends must equal the sampled
//! request, and every reply must decode unchanged. The `agent_busy` refusal
//! itself is asserted in `move_admission`'s tests, which drive the admission
//! path with these samples' entries. A sample entorhinal would reject or read
//! differently fails with its record name.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_data::errors::{
    allowed_refusals, driver_action_for, DriverAction, RefusalCode,
};
use cortexkit_role_agent_data::ops::{BUSY, RELEASE};
use cortexkit_role_agent_data::release::ArchiveId;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{service_call_error, LogTransport, TransportError};
use crate::move_driver::participant_action;
use crate::participant_client::{
    AgentRef, ClientError, CutId, ParticipantClient, Refs, Refusal, ReleaseRequest, Request,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "prefrontal";

const SUMS_SHA256: &str = "cef49117b715f69a5d2d8d4400cad981aae9684b1fbaa4d280c2125f92d98d21";
// The published checksum list does not cover its README.
const README_SHA256: &str = "f9be6e7a59a9f58495d9ae1e0e0d64dc760437892ddd34dca754139c048d5262";

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/prefrontal-agent-data-busy-detail-v1")
}

fn read_bytes(name: &str) -> Vec<u8> {
    std::fs::read(samples_dir().join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn check_digest(name: &str, bytes: &[u8], expected: &str) {
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        expected,
        "{name} differs from the published bytes"
    );
}

#[test]
fn prefrontal_busy_detail_samples_match_their_published_checksums() {
    let sums = read_bytes("SHA256SUMS");
    check_digest("SHA256SUMS", &sums, SUMS_SHA256);
    check_digest("README.md", &read_bytes("README.md"), README_SHA256);
    let mut lines = std::str::from_utf8(&sums).unwrap().lines();
    let (sum, name) = lines
        .next()
        .unwrap_or_else(|| panic!("SHA256SUMS: expected one line"))
        .split_once("  ")
        .unwrap_or_else(|| panic!("not a SHA256SUMS line"));
    assert_eq!(name, "replies.json", "SHA256SUMS: unexpected file");
    assert!(lines.next().is_none(), "SHA256SUMS: unexpected file count");
    check_digest(name, &read_bytes(name), sum);
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sample {
    name: String,
    request: SampleRequest,
    reply: SampleReply,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SampleRequest {
    method: String,
    params: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SampleReply {
    result: Value,
}

fn read_samples() -> Vec<Sample> {
    serde_json::from_slice(&read_bytes("replies.json")).expect("published reply samples are JSON")
}

// The route checks the request the client actually sends before returning
// the corresponding captured reply.
struct SampleTransport {
    at: String,
    expected: SampleRequest,
    answer: Mutex<Option<Result<Vec<u8>, TransportError>>>,
}

#[async_trait]
impl LogTransport for SampleTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        assert_eq!(method, self.expected.method, "{}: method", self.at);
        assert_eq!(params, self.expected.params, "{}: params", self.at);
        self.answer
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("{}: the client called twice", self.at))
    }
}

fn sample_participant(
    sample: &Sample,
    answer: Result<Vec<u8>, TransportError>,
) -> (Participant, Arc<SampleTransport>) {
    let transport = Arc::new(SampleTransport {
        at: format!("{MODULE}/{}", sample.name),
        expected: sample.request.clone(),
        answer: Mutex::new(Some(answer)),
    });
    let participant = Participant {
        module_id: MODULE.into(),
        transport: transport.clone(),
    };
    (participant, transport)
}

// Use the operation-specific method, not serde alone: the client also
// checks the busy reply against the requested refs.
async fn replay_busy(
    sample: &Sample,
    answer: Result<Vec<u8>, TransportError>,
) -> Result<Value, ClientError> {
    let request = Request::decode(&sample.request.method, &sample.request.params)
        .unwrap_or_else(|error| panic!("{}: request does not decode: {error:?}", sample.name));
    let Request::Busy(busy) = request else {
        panic!(
            "{}: expected an agent_data.busy sample, got {}",
            sample.name, sample.request.method
        );
    };
    let (participant, transport) = sample_participant(sample, answer);
    let client = ParticipantClient::new(&participant);
    let decoded = client
        .busy(busy.refs.as_slice())
        .await
        .map(|reply| serde_json::to_value(reply).expect("a decoded reply serializes"));
    assert!(
        transport.answer.lock().unwrap().is_none(),
        "{}: the client did not call the route",
        transport.at
    );
    decoded
}

fn result_envelope(result: &Value) -> Vec<u8> {
    serde_json::to_vec(&json!({ "result": result })).unwrap()
}

#[tokio::test]
async fn prefrontal_busy_detail_samples_decode_through_the_client_unchanged() {
    let samples = read_samples();
    assert_eq!(
        samples
            .iter()
            .map(|sample| sample.name.as_str())
            .collect::<Vec<_>>(),
        ["one-item", "truncated"],
        "the published case list changed"
    );
    let mut failures = Vec::new();
    for sample in &samples {
        assert_eq!(
            sample.request.method, BUSY,
            "{}: expected an agent_data.busy sample",
            sample.name
        );
        let published = &sample.reply.result;
        match replay_busy(sample, Ok(result_envelope(published))).await {
            Ok(decoded) if decoded == *published => {}
            Ok(decoded) => failures.push(format!(
                "{}: decode changes {published} to {decoded}",
                sample.name
            )),
            Err(error) => failures.push(format!(
                "{}: the client rejects the reply: {error:?}",
                sample.name
            )),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn prefrontal_archive_release_refusal_maps_as_invalid_request() {
    // No vector captures this refusal: Prefrontal refuses an archive
    // `release` with `invalid_request` before touching state, and its
    // `describe` does not advertise `archive`. This pins how entorhinal maps
    // that code today: an allowed refusal that aborts the move.
    let release = ReleaseRequest::to_archive(
        Refs::new(vec![AgentRef::new("agent", "head")]).unwrap(),
        CutId::new("11111111111111111111111111111111").expect("test cut id is valid"),
        ArchiveId::new("22222222222222222222222222222222").unwrap(),
    );
    let params = serde_json::to_value(&release).unwrap();
    let request = Request::decode(RELEASE, &params).expect("an archive release is a request");
    let body: subc_protocol::ErrorBody = serde_json::from_value(json!({
        "code": "invalid_request",
        "message": "archive is not supported",
    }))
    .unwrap();
    let expected = Refusal {
        code: "invalid_request".into(),
        detail: None,
        message: Some(body.message.clone()),
    };
    let answer = Err(service_call_error(subc_client_rs::CallError::Module(body)));
    let sample = Sample {
        name: "archive-release".into(),
        request: SampleRequest {
            method: RELEASE.into(),
            params,
        },
        reply: SampleReply {
            result: Value::Null,
        },
    };
    let (participant, transport) = sample_participant(&sample, answer);
    let client = ParticipantClient::new(&participant);
    let decoded = client
        .release(&release)
        .await
        .map(|reply| serde_json::to_value(reply).expect("a decoded reply serializes"));
    assert!(
        transport.answer.lock().unwrap().is_none(),
        "{}: the client did not call the route",
        transport.at
    );
    let Err(ClientError::Refused(received)) = decoded else {
        panic!("archive-release: expected an allowed refusal, got {decoded:?}");
    };
    assert_eq!(received, expected, "archive-release: client refusal");
    let op = request.op();
    let code = RefusalCode::from_code(&received.code);
    assert!(allowed_refusals(op).contains(&code));
    assert_eq!(driver_action_for(op, &code), DriverAction::Abort);
    assert_eq!(
        participant_action(op.method(), &received.code),
        Some(DriverAction::Abort)
    );
}
