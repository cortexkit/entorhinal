//! Replay Prefrontal's published `end-account-wait/v1` samples through the
//! participant client.
//!
//! Source: Prefrontal's recorded `end-account-wait/v1` capture directory
//! `end-account-wait-1226` (shared ALF sample set), copied byte-for-byte to
//! `tests/fixtures/prefrontal-end-account-wait-v1/`:
//! - `SHA256SUMS` sha256
//!   `8c046e9a25dad6e5043f7e507968121bdbf1bd218de5deea4a4373683d8ec314`
//!   (pins all six JSON samples)
//! - `README.md` sha256
//!   `76c979f7374118714bcd20f71020b60f3e7a783521fd05ae2e9d1f92f106a5c0`
//!
//! Each file holds `{"frame":"result","request":…,"reply":…}` or
//! `{"frame":"error","request":…,"reply":{"code":…,"message":…,"detail"?:…}}`,
//! using the management route's envelope. A `result` frame is wrapped as
//! `{"result": reply}` for `LogTransport::call`; an `error` frame becomes
//! `TransportError::Refusal`. The transport checks the exact method and params
//! the client sends before answering, once per replay.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_data::busy::BusyState;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{LogTransport, TransportError};
use crate::participant_client::{
    AgentRef, EndAccountWaitError, ParticipantClient, Refusal, Request, END_ACCOUNT_WAIT_METHOD,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "prefrontal";

const SUMS_SHA256: &str = "8c046e9a25dad6e5043f7e507968121bdbf1bd218de5deea4a4373683d8ec314";
// SHA256SUMS lists only the six JSON samples, not its README.
const README_SHA256: &str = "76c979f7374118714bcd20f71020b60f3e7a783521fd05ae2e9d1f92f106a5c0";

const SAMPLE_FILES: [&str; 6] = [
    "agent-data-busy.json",
    "another-caller.json",
    "ended.json",
    "not-ended-in-time.json",
    "nothing-to-end.json",
    "unknown-agent.json",
];

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/prefrontal-end-account-wait-v1")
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
fn prefrontal_end_account_wait_samples_match_their_published_checksums() {
    let sums = read_bytes("SHA256SUMS");
    check_digest("SHA256SUMS", &sums, SUMS_SHA256);
    check_digest("README.md", &read_bytes("README.md"), README_SHA256);

    let text = std::str::from_utf8(&sums).expect("SHA256SUMS is UTF-8");
    let mut names = Vec::new();
    for line in text.lines() {
        let (sum, name) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("not a SHA256SUMS line: {line}"));
        assert!(
            SAMPLE_FILES.contains(&name),
            "unexpected file in SHA256SUMS: {name}"
        );
        check_digest(name, &read_bytes(name), sum);
        names.push(name.to_owned());
    }
    assert_eq!(
        names, SAMPLE_FILES,
        "SHA256SUMS must pin exactly the six samples"
    );

    let mut on_disk: Vec<_> = std::fs::read_dir(samples_dir())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    on_disk.sort();
    let mut expected: Vec<String> = SAMPLE_FILES.iter().map(|name| (*name).to_owned()).collect();
    expected.extend(["README.md".to_owned(), "SHA256SUMS".to_owned()]);
    expected.sort();
    assert_eq!(on_disk, expected, "fixture directory contents changed");
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sample {
    frame: String,
    request: SampleRequest,
    reply: Value,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SampleRequest {
    method: String,
    params: Value,
}

fn read_sample(name: &str) -> Sample {
    serde_json::from_slice(&read_bytes(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

impl Sample {
    fn answer(&self) -> Result<Vec<u8>, TransportError> {
        match self.frame.as_str() {
            "result" => Ok(serde_json::to_vec(&json!({"result": self.reply})).unwrap()),
            "error" => {
                let code = self.reply["code"]
                    .as_str()
                    .unwrap_or_else(|| panic!("error frame without string code: {}", self.reply))
                    .to_owned();
                let message = self.reply["message"]
                    .as_str()
                    .unwrap_or_else(|| panic!("error frame without string message: {}", self.reply))
                    .to_owned();
                Err(TransportError::Refusal {
                    code,
                    detail: self.reply.get("detail").cloned(),
                    message: Some(message),
                })
            }
            other => panic!("unexpected sample frame {other:?}"),
        }
    }
}

struct SampleTransport {
    at: String,
    expected: SampleRequest,
    answer: Mutex<Option<Result<Vec<u8>, TransportError>>>,
}

#[async_trait]
impl LogTransport for SampleTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        assert_eq!(method, self.expected.method, "{}: wire method", self.at);
        assert_eq!(params, self.expected.params, "{}: wire params", self.at);
        self.answer
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("{}: the client called twice", self.at))
    }
}

fn client_for(sample: &Sample, file: &str) -> (ParticipantClient, Arc<SampleTransport>) {
    let transport = Arc::new(SampleTransport {
        at: format!("{MODULE}/{file}"),
        expected: sample.request.clone(),
        answer: Mutex::new(Some(sample.answer())),
    });
    let participant = Participant {
        module_id: MODULE.into(),
        transport: transport.clone(),
    };
    (ParticipantClient::new(&participant), transport)
}

fn assert_called_once(transport: &SampleTransport, file: &str) {
    assert!(
        transport.answer.lock().unwrap().is_none(),
        "{file}: the client did not call the route"
    );
}

#[tokio::test]
async fn prefrontal_end_account_wait_samples_replay_through_participant_client() {
    let mut replayed = Vec::new();
    for file in SAMPLE_FILES {
        let sample = read_sample(file);
        let (client, transport) = client_for(&sample, file);
        match file {
            "agent-data-busy.json" => {
                assert_eq!(sample.request.method, "agent_data.busy");
                let request = Request::decode(&sample.request.method, &sample.request.params)
                    .expect("busy sample request decodes");
                let Request::Busy(busy) = request else {
                    panic!("agent-data-busy.json: expected a busy request");
                };
                assert_eq!(
                    busy.refs.as_slice(),
                    &[AgentRef::new("agent", "head")],
                    "busy sample requests the agent ref"
                );
                let reply = client
                    .busy(busy.refs.as_slice())
                    .await
                    .unwrap_or_else(|error| {
                        panic!("{file}: client refused busy sample: {error:?}")
                    });
                let decoded = serde_json::to_value(&reply).unwrap();
                assert_eq!(decoded, sample.reply, "{file}: busy reply changed");
                assert_eq!(reply.refs.len(), 1);
                assert_eq!(reply.refs[0].state, BusyState::Busy);
                assert_eq!(
                    reply.refs[0].reason_code.as_deref(),
                    Some("account_limit_pause")
                );
                assert_eq!(
                    reply.refs[0].detail,
                    Some(json!({"ref_kind": "pi-session", "ref": "session"}))
                );
            }
            _ => {
                assert_eq!(sample.request.method, END_ACCOUNT_WAIT_METHOD);
                let agent_id = sample.request.params["agent_id"]
                    .as_str()
                    .expect("end_account_wait sample names agent_id");
                let decoded = client.end_account_wait(agent_id).await;
                let expected = match file {
                    "ended.json" => Ok(true),
                    "nothing-to-end.json" => Ok(false),
                    "not-ended-in-time.json" => Err(EndAccountWaitError::RetryableBusy {
                        detail: json!({"retryable": true}),
                        message: Some("the runner has not ended the account wait".into()),
                    }),
                    "unknown-agent.json" => Err(EndAccountWaitError::Refused(Refusal {
                        code: "unknown_agent".into(),
                        detail: None,
                        message: Some("unknown Fonso".into()),
                    })),
                    "another-caller.json" => Err(EndAccountWaitError::Refused(Refusal {
                        code: "caller_forbidden".into(),
                        detail: None,
                        message: Some(
                            "ending an account wait requires unscoped reserved:entorhinal".into(),
                        ),
                    })),
                    other => panic!("unhandled sample file {other}"),
                };
                assert_eq!(decoded, expected, "{file}: decoded result mismatch");
            }
        }
        assert_called_once(&transport, file);
        replayed.push(file);
    }
    assert_eq!(replayed, SAMPLE_FILES, "every published sample must replay");
}
