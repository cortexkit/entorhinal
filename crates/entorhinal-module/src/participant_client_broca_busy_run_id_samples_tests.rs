//! Replay Broca's `agent_data.busy` run-id samples through the
//! move driver's participant client.
//!
//! Source (read-only capture from Broca's real serve path):
//! `.cortexkit/internal-docs/contract-ref/broca-busy-run-id-1201/`
//! copied byte-for-byte to
//! `tests/fixtures/broca-busy-run-id-1201/`:
//! - `running.json` sha256
//!   `e607420f1dc809bbb9fd829529d51c58c1a2b61b324eedc8153f4cd01568a136`
//! - `queued.json` sha256
//!   `d8d18d24cf0cc26de58e7224d44c0d7981aee622c51d62788b5c27a7f4af46ae`
//! - `idle.json` sha256
//!   `f28b2b61feb6aeff3a1fee89d12197600852cb87e7c2916883bb9f8dc0500d90`
//! - `SHA256SUMS` sha256
//!   `c2bf18216caa14805f6618f6f13cb372fcf7e43a2b1f7127a6c78e18d98c294a`
//!   (pins the three files above)
//!
//! Each file holds one `{"result": …}` reply body with a trailing newline:
//! `running` names the running run in `detail.run_id`, while `queued`
//! (`send_queued`) and `idle` carry no `detail`. The tests send every file
//! through the same client path a move uses: every reply must decode
//! unchanged. The `agent_busy` refusal itself is asserted in `move_admission`'s
//! tests, which drive the admission path with these files' entries. A sample
//! entorhinal would reject or read differently fails with its file name.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{LogTransport, TransportError};
use crate::participant_client::{AgentRef, ParticipantClient};
use crate::participant_discovery::Participant;

const MODULE: &str = "broca";

const SUMS_SHA256: &str = "c2bf18216caa14805f6618f6f13cb372fcf7e43a2b1f7127a6c78e18d98c294a";

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/broca-busy-run-id-1201")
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
fn broca_busy_run_id_samples_match_their_published_checksums() {
    let sums = read_bytes("SHA256SUMS");
    check_digest("SHA256SUMS", &sums, SUMS_SHA256);
    let mut names = Vec::new();
    for line in std::str::from_utf8(&sums).unwrap().lines() {
        let (sum, name) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("not a SHA256SUMS line: {line:?}"));
        names.push(name.to_owned());
        check_digest(name, &read_bytes(name), sum);
    }
    assert_eq!(
        names,
        ["idle.json", "queued.json", "running.json"],
        "the published file list changed"
    );
}

// The route checks the method before returning the corresponding captured
// reply. The captured files record only replies, so the request is the
// synthetic single-ref busy check the admission path sends.
struct SampleTransport {
    at: String,
    answer: Mutex<Option<Result<Vec<u8>, TransportError>>>,
}

#[async_trait]
impl LogTransport for SampleTransport {
    async fn call(&self, method: &str, _params: Value) -> Result<Vec<u8>, TransportError> {
        assert_eq!(method, "agent_data.busy", "{}: method", self.at);
        self.answer
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("{}: the client called twice", self.at))
    }
}

fn sample_participant(
    name: &str,
    answer: Result<Vec<u8>, TransportError>,
) -> (Participant, Arc<SampleTransport>) {
    let transport = Arc::new(SampleTransport {
        at: format!("{MODULE}/{name}"),
        answer: Mutex::new(Some(answer)),
    });
    let participant = Participant {
        module_id: MODULE.into(),
        transport: transport.clone(),
    };
    (participant, transport)
}

fn result_envelope(result: &Value) -> Vec<u8> {
    serde_json::to_vec(&json!({ "result": result })).unwrap()
}

#[tokio::test]
async fn broca_busy_run_id_samples_decode_through_the_client_unchanged() {
    let names = ["running.json", "queued.json", "idle.json"];
    let mut failures = Vec::new();
    for name in names {
        let bytes = read_bytes(name);
        let published: Value =
            serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
        let result = published
            .get("result")
            .unwrap_or_else(|| panic!("{name}: reply has no result"));
        let entries = result
            .get("refs")
            .and_then(Value::as_array)
            .unwrap_or_else(|| panic!("{name}: reply has no refs"));
        assert_eq!(entries.len(), 1, "{name}: expected one busy entry");
        let refs = vec![AgentRef::new("session", "s1")];
        let (participant, transport) = sample_participant(name, Ok(result_envelope(result)));
        let client = ParticipantClient::new(&participant);
        let decoded = client
            .busy(&refs)
            .await
            .map(|reply| serde_json::to_value(reply).expect("a decoded reply serializes"));
        assert!(
            transport.answer.lock().unwrap().is_none(),
            "{name}: the client did not call the route"
        );
        match decoded {
            Ok(decoded) if decoded == *result => {}
            Ok(decoded) => failures.push(format!("{name}: decode changes {result} to {decoded}")),
            Err(error) => failures.push(format!("{name}: the client rejects the reply: {error:?}")),
        }
        // The file-to-file contract: only the running turn names its run.
        // Queued and idle entries must carry no detail at all.
        let entry = &entries[0];
        match name {
            "running.json" => {
                if entry["state"] != json!("busy")
                    || entry["reason_code"] != json!("run_active")
                    || entry["detail"] != json!({"run_id": "synthetic-run"})
                {
                    failures.push(format!("{name}: running entry does not name its run"));
                }
            }
            "queued.json" => {
                if entry["state"] != json!("busy") || entry["reason_code"] != json!("send_queued") {
                    failures.push(format!("{name}: queued entry changed shape"));
                }
                if entry.get("detail").is_some() {
                    failures.push(format!("{name}: queued entry must carry no detail"));
                }
            }
            "idle.json" => {
                if entry["state"] != json!("idle") {
                    failures.push(format!("{name}: idle entry changed shape"));
                }
                if entry.get("detail").is_some() {
                    failures.push(format!("{name}: idle entry must carry no detail"));
                }
            }
            _ => unreachable!(),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
