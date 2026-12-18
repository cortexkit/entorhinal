//! Replay Occipital's recorded `agent-data/v1` exchanges through the
//! participant client.
//!
//! Occipital (chat display rows for an agent) is an optional participant. Its
//! owner recorded what its real handler answered, under
//! `cortexkit-role-agent-data` 0.5.1; a byte-exact copy lives in
//! `tests/fixtures/occipital-agent-data-v4/`, with its origin in `SOURCE.txt`
//! and Occipital's description of every file in `README.md`. Each file is a
//! list of `{op, principal, request, reply}` exchanges.
//!
//! Every exchange is sent through the client with the recorded params and
//! answered with the recorded reply, so a reply entorhinal would reject or
//! read differently fails naming its file and index. The other tests check
//! what the driver does with the parts this set added over Occipital's
//! earlier v1 and v2 sets: `describe`'s `archive`, `formats` and
//! `carried_import`, a release to an archive file, a restore that names the
//! archiving cut as `sourceCutId`, and late and onward imports of carried
//! streams.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use cortexkit_role_agent_data::describe::CARRIED_IMPORT;
use cortexkit_role_agent_data::errors::{
    allowed_refusals, driver_action_for, DriverAction, RefusalCode,
};
use cortexkit_role_agent_data::ops::{
    ACTIVATE, BUSY, DESCRIBE, DIVERGED, EXPORT, IMPORT, PREPARE, RELEASE, STATUS,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::Principal;

use crate::log_client::{service_call_error, LogTransport, TransportError};
use crate::move_driver::{advertised_participant, participant_action, InvalidFormats};
use crate::participant_client::{
    describe_participants, ClientError, CutRequest, DivergedReply, DivergedState, ImportReply,
    ParticipantClient, Refusal, ReleaseReply, ReleaseTarget, Request, StatusReply, Step,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "occipital";
const DIR: &str = "tests/fixtures/occipital-agent-data-v4";
const SOURCE: &str = "source.json";
const RELEASE_FILE: &str = "release.json";
const EMPTY: &str = "empty-agent.json";
const REFUSALS: &str = "refusals.json";
const ARCHIVE: &str = "archive.json";
const RESTORE: &str = "restore.json";
pub(crate) const CARRIED: &str = "carried.json";
pub(crate) const CARRIED_REFUSALS: &str = "carried-refusals.json";
/// Every sample file, in the order `SHA256SUMS` lists them.
const FILES: [&str; 9] = [
    SOURCE,
    "receiver.json",
    RELEASE_FILE,
    EMPTY,
    REFUSALS,
    ARCHIVE,
    RESTORE,
    CARRIED,
    CARRIED_REFUSALS,
];
// Pin the list itself so editing both a sample and its checksum still fails.
const SUMS_SHA256: &str = "48f7e5859ec25fb4ce11817fc5675b8e80dc768cef2767a62f3422d696fbb791";
// The published checksum list does not cover its README.
const README_SHA256: &str = "0dec66c7dfa0959f6ec11c99a57898bdeb1832454b6fbc7a12a3969c751c0768";

/// Every exchange whose reply is a refusal: file, index, op, code and the
/// agent-data 0.5.1 table's driver action. Any other exchange must answer
/// `{"result": ...}`.
const REFUSAL_SAMPLES: [(&str, usize, &str, &str, DriverAction); 10] = [
    (
        REFUSALS,
        0,
        DESCRIBE,
        "caller_forbidden",
        DriverAction::Abort,
    ),
    (REFUSALS, 1, BUSY, "invalid_request", DriverAction::Abort),
    (REFUSALS, 2, EXPORT, "cut_unknown", DriverAction::Abort),
    (REFUSALS, 3, RELEASE, "id_reused", DriverAction::Abort),
    (ARCHIVE, 2, RELEASE, "id_reused", DriverAction::Abort),
    (RESTORE, 4, PREPARE, "invalid_request", DriverAction::Abort),
    (
        CARRIED_REFUSALS,
        0,
        IMPORT,
        "floor_unsupported",
        DriverAction::Abort,
    ),
    (
        CARRIED_REFUSALS,
        1,
        IMPORT,
        "not_waiting",
        DriverAction::Abort,
    ),
    (
        CARRIED_REFUSALS,
        2,
        ACTIVATE,
        "carried_changed",
        DriverAction::TerminalForStep,
    ),
    (
        CARRIED_REFUSALS,
        3,
        PREPARE,
        "agent_data_waiting",
        DriverAction::Abort,
    ),
];

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Sample {
    pub(crate) op: String,
    pub(crate) principal: Principal,
    pub(crate) request: SampleRequest,
    pub(crate) reply: Value,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SampleRequest {
    pub(crate) method: String,
    pub(crate) params: Value,
}

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(DIR)
}

pub(crate) fn load_samples() -> BTreeMap<&'static str, Vec<Sample>> {
    let root = samples_dir();
    let read =
        |name: &str| std::fs::read(root.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    let sums = read("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        SUMS_SHA256,
        "SHA256SUMS differs from the published list"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(read("README.md"))),
        README_SHA256,
        "README.md differs from the published copy"
    );
    // The folder holds the published files, the README and list, and
    // entorhinal's own SOURCE.txt, and nothing else.
    let present: BTreeSet<String> = std::fs::read_dir(&root)
        .unwrap_or_else(|e| panic!("{DIR}: {e}"))
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let expected: BTreeSet<String> = FILES
        .into_iter()
        .chain(["README.md", "SHA256SUMS", "SOURCE.txt"])
        .map(String::from)
        .collect();
    assert_eq!(present, expected, "{DIR} holds other files");
    let sums = std::str::from_utf8(&sums).expect("SHA256SUMS is UTF-8");
    assert_eq!(
        sums.lines().count(),
        FILES.len(),
        "SHA256SUMS: unexpected file count"
    );
    FILES
        .into_iter()
        .zip(sums.lines())
        .map(|(name, line)| {
            let (hash, listed) = line
                .split_once("  ")
                .unwrap_or_else(|| panic!("SHA256SUMS: invalid line {line:?}"));
            assert_eq!(listed, name, "SHA256SUMS: unexpected file");
            let bytes = read(name);
            assert_eq!(
                format!("{:x}", Sha256::digest(&bytes)),
                hash,
                "{name} differs from the published bytes"
            );
            (
                name,
                serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{name}: {e}")),
            )
        })
        .collect()
}

/// Decodes an exchange's successful `result` with the contract type the
/// client uses for that op, so the checks below read what the driver reads.
fn typed<T: DeserializeOwned>(
    samples: &BTreeMap<&str, Vec<Sample>>,
    file: &str,
    index: usize,
) -> T {
    let sample = &samples[file][index];
    serde_json::from_value(sample.reply["result"].clone())
        .unwrap_or_else(|e| panic!("{file}[{index}].reply.result: {e}"))
}

/// Decodes an exchange's request the way a participant would receive it.
fn request(samples: &BTreeMap<&str, Vec<Sample>>, file: &str, index: usize) -> Request {
    let sample = &samples[file][index];
    assert_eq!(sample.op, sample.request.method, "{file}[{index}].op");
    Request::decode(&sample.op, &sample.request.params)
        .unwrap_or_else(|e| panic!("{file}[{index}].request does not decode: {e:?}"))
}

/// Compares the JSON request body the client passed to its transport with the
/// recorded request, without normalizing any field. Both are encoded from JSON
/// values so insignificant fixture whitespace is not part of the comparison.
#[track_caller]
pub(crate) fn assert_recorded_request(at: &str, sample: &Sample, method: &str, params: &Value) {
    assert_eq!(method, sample.request.method, "{at}.request.method");
    let expected = serde_json::to_vec(&sample.request).unwrap();
    let actual = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    assert_eq!(
        String::from_utf8(actual).unwrap(),
        String::from_utf8(expected).unwrap(),
        "{at}: request bytes differ from the recording"
    );
}

/// Turns a recorded response body into the transport's success or refusal.
pub(crate) fn recorded_answer(reply: &Value) -> Result<Vec<u8>, TransportError> {
    if reply.get("result").is_some() {
        Ok(serde_json::to_vec(reply).unwrap())
    } else {
        let body: subc_protocol::ErrorBody = serde_json::from_value(reply.clone()).unwrap();
        Err(service_call_error(subc_client_rs::CallError::Module(body)))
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
        assert_eq!(method, self.expected.method, "{}.request.method", self.at);
        assert_eq!(params, self.expected.params, "{}.request.params", self.at);
        self.answer
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("{}: the client sent the request twice", self.at))
    }
}

/// A participant whose route checks the client sends the recorded request,
/// then answers it once with `answer`.
fn sample_participant(
    at: &str,
    sample: &Sample,
    answer: Result<Vec<u8>, TransportError>,
) -> (Participant, Arc<SampleTransport>) {
    let transport = Arc::new(SampleTransport {
        at: at.into(),
        expected: sample.request.clone(),
        answer: Mutex::new(Some(answer)),
    });
    let participant = Participant {
        module_id: MODULE.into(),
        transport: transport.clone(),
    };
    (participant, transport)
}

async fn send(client: &ParticipantClient, request: &Request) -> Result<Value, ClientError> {
    fn encode(reply: impl Serialize) -> Value {
        serde_json::to_value(reply).expect("a decoded reply serializes")
    }
    Ok(match request {
        Request::Describe(_) => encode(client.describe().await?),
        Request::Busy(busy) => encode(client.busy(busy.refs.as_slice()).await?),
        Request::Status(cut) => encode(client.status(cut).await?),
        Request::Prepare(cut) => encode(client.prepare(cut).await?),
        Request::Export(cut) => encode(client.export(cut).await?),
        Request::Diverged(cut) => encode(client.diverged(cut).await?),
        Request::Import(cut) => encode(client.import(cut).await?),
        Request::Activate(cut) => encode(client.activate(cut).await?),
        Request::Abort(cut) => encode(client.abort(cut).await?),
        Request::Release(release) => encode(client.release(release).await?),
    })
}

async fn replay(at: &str, sample: &Sample, refusal: Option<(&str, &str, DriverAction)>) {
    let expected_principal =
        if refusal.is_some_and(|(op, code, _)| (op, code) == (DESCRIBE, "caller_forbidden")) {
            "broca"
        } else {
            "entorhinal"
        };
    assert_eq!(
        sample.principal,
        Principal::Reserved {
            module_id: expected_principal.into()
        },
        "{at}.principal"
    );
    let request = match Request::decode(&sample.op, &sample.request.params) {
        Ok(request) => request,
        // The restore's `prepare` carries `sourceCutId`, which the contract
        // allows only on import, activate and abort. Entorhinal's decoder
        // refuses it with the same code and reason Occipital answered; the
        // request is still built from the recorded params so the client
        // sends exactly the call Occipital refused.
        Err(refused)
            if refusal.is_some_and(|(op, code, _)| (op, code) == (PREPARE, "invalid_request")) =>
        {
            assert_eq!(
                refused.code,
                RefusalCode::InvalidRequest,
                "{at}.request: entorhinal's own decode"
            );
            assert_eq!(
                Some(refused.message.as_str()),
                sample.reply["message"].as_str(),
                "{at}.request: entorhinal refuses for Occipital's reason"
            );
            let cut: CutRequest = serde_json::from_value(sample.request.params.clone())
                .unwrap_or_else(|e| panic!("{at}.request.params: {e}"));
            Request::Prepare(cut)
        }
        Err(e) => panic!("{at}.request ({}) does not decode: {e:?}", sample.op),
    };

    let (answer, expected_error) = match refusal {
        Some((method, code, action)) => {
            assert_eq!(sample.op, method, "{at}.op");
            let body: subc_protocol::ErrorBody = serde_json::from_value(sample.reply.clone())
                .unwrap_or_else(|e| panic!("{at}.reply: {e}"));
            assert_eq!(body.code, code, "{at}.reply.code");
            // The SDK reads explicit JSON null for detail as None.
            assert_eq!(
                sample.reply,
                json!({"code":body.code,"message":body.message,"detail":null}),
                "{at}.reply error frame"
            );
            let expected_error = Refusal {
                code: code.into(),
                detail: None,
                message: Some(body.message.clone()),
            };
            (
                Err(service_call_error(subc_client_rs::CallError::Module(body))),
                Some((expected_error, action)),
            )
        }
        None => {
            assert!(
                sample.reply.get("result").is_some(),
                "{at}.reply: a refusal not listed in REFUSAL_SAMPLES"
            );
            (Ok(serde_json::to_vec(&sample.reply).unwrap()), None)
        }
    };
    let (participant, transport) = sample_participant(at, sample, answer);
    let client = ParticipantClient::new(&participant);
    let decoded = send(&client, &request).await;
    assert!(
        transport.answer.lock().unwrap().is_none(),
        "{at}: the client did not send the request: {decoded:?}"
    );
    match expected_error {
        None => assert_eq!(
            decoded.unwrap_or_else(|e| panic!("{at}.reply: {e:?}")),
            sample.reply["result"],
            "{at}.reply.result"
        ),
        Some((expected, action)) => {
            let Err(ClientError::Refused(received)) = decoded else {
                panic!(
                    "{at}.reply.code: expected an allowed refusal {expected:?}, got {decoded:?}"
                );
            };
            assert_eq!(received, expected, "{at}.reply refusal");
            let op = request.op();
            let code = RefusalCode::from_code(&received.code);
            assert!(
                allowed_refusals(op).contains(&code),
                "{at}.reply.code: {code} is not allowed for {}",
                op.method()
            );
            // The expected action comes from agent-data 0.5.1's refusal table.
            // Every carried refusal is final for this move or activation step;
            // none asks the driver to retry it.
            assert_eq!(
                driver_action_for(op, &code),
                action,
                "{at}.reply.code: contract action"
            );
            assert_eq!(
                participant_action(op.method(), &received.code),
                Some(action),
                "{at}.reply.code: driver action"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn occipital_agent_data_samples_match_entorhinal_move_driver() {
    let samples = load_samples();
    for (file, index, _, _, _) in REFUSAL_SAMPLES {
        assert!(
            index < samples[file].len(),
            "{file}[{index}]: listed refusal is missing"
        );
    }
    assert_eq!(samples[REFUSALS].len(), 4, "{REFUSALS}: refusal count");
    assert_eq!(
        samples[CARRIED_REFUSALS].len(),
        4,
        "{CARRIED_REFUSALS}: refusal count"
    );
    for name in FILES {
        for (index, sample) in samples[name].iter().enumerate() {
            let refusal = REFUSAL_SAMPLES
                .iter()
                .find(|(file, at, _, _, _)| *file == name && *at == index)
                .map(|&(_, _, op, code, action)| (op, code, action));
            replay(&format!("{name}[{index}]"), sample, refusal).await;
        }
    }
    assert_eq!(
        samples[SOURCE][0].reply["result"]["optional"], true,
        "source.json[0].reply.result.optional"
    );
    assert_eq!(
        samples[SOURCE][0].reply["result"]["ref_kinds"],
        json!(["agent"]),
        "source.json[0].reply.result.ref_kinds"
    );
    assert_eq!(
        samples[RELEASE_FILE][0].reply["result"]["enforced"], true,
        "release.json[0].reply.result.enforced"
    );
    for (index, sample) in samples[EMPTY].iter().enumerate() {
        assert_eq!(
            sample.reply["result"]["items"],
            json!([]),
            "empty-agent.json[{index}].reply.result.items"
        );
    }
}

// The move driver advertises every participant's `describe` in this
// computer's `node.<box>` hub record, and other computers choose a receiver by
// the formats it writes and reads. Occipital's declared formats must reach the
// record unchanged: a declaration beyond the record's limits would be dropped
// with a warning instead.
#[tokio::test(start_paused = true)]
async fn occipital_agent_data_samples_describe_archive_and_formats_reach_the_hub_record() {
    let samples = load_samples();
    let sample = &samples[SOURCE][0];
    assert_eq!(sample.op, DESCRIBE, "source.json[0].op");
    let (participant, _) = sample_participant(
        "source.json[0]",
        sample,
        Ok(serde_json::to_vec(&sample.reply).unwrap()),
    );
    let described = describe_participants(&[participant])
        .await
        .unwrap_or_else(|e| panic!("source.json[0]: describe refused: {e:?}"));
    assert_eq!(described.len(), 1);
    let description = described[0].description.clone();
    assert!(
        description.archive,
        "source.json[0]: archive is read as true"
    );
    assert!(description.optional, "source.json[0]: optional");
    assert_eq!(
        description.features,
        Some(vec![CARRIED_IMPORT.to_owned()]),
        "source.json[0]: the driver reads carried_import"
    );
    assert!(!description.external, "source.json[0]: external");
    assert_eq!(
        description.ref_kinds,
        ["agent"],
        "source.json[0]: ref_kinds"
    );
    let formats = description
        .formats
        .clone()
        .expect("source.json[0]: formats are read");
    assert_eq!(
        formats.writes,
        BTreeMap::from([("agent".to_owned(), "occipital-chat-display/v1".to_owned())]),
        "source.json[0]: formats.writes"
    );
    assert_eq!(
        formats.reads,
        ["occipital-chat-display/v1"],
        "source.json[0]: formats.reads"
    );

    let mut invalid = InvalidFormats::new();
    let advertised = advertised_participant(
        described[0].client.module_id.clone(),
        description,
        &mut invalid,
    );
    assert!(invalid.is_empty(), "the declared formats are within limits");
    let record = serde_json::to_value(&advertised).unwrap();
    assert_eq!(
        record,
        json!({
            "module": MODULE,
            "ref_kinds": ["agent"],
            "optional": true,
            "formats": sample.reply["result"]["formats"],
        }),
        "the node record's participant entry"
    );
    let read_back: crate::hub_moves::Participant = serde_json::from_value(record).unwrap();
    assert_eq!(read_back, advertised, "the entry reads back unchanged");
    assert!(read_back.formats.as_ref().is_some_and(|f| f.valid()));
}

// An archive saves the agent to a file held by no computer. Occipital answers
// the archive-form release `enforced: true` (it refuses its own writes from
// then on), reports the cut `released`, and refuses a second release of the
// same cut naming a computer instead. The source records `enforced` per
// participant; `move_source`'s tests feed this reply through that path.
#[tokio::test(start_paused = true)]
async fn occipital_agent_data_samples_archive_release_is_enforced_and_not_reused() {
    let samples = load_samples();
    let Request::Release(release) = request(&samples, ARCHIVE, 0) else {
        panic!("archive.json[0]: not a release");
    };
    let ReleaseTarget::Archive { archive } = &release.target else {
        panic!("archive.json[0]: release names no archive: {release:?}");
    };
    assert_eq!(archive.as_str(), "00112233445566778899aabbccddeeff");
    let reply: ReleaseReply = typed(&samples, ARCHIVE, 0);
    assert!(reply.enforced, "archive.json[0]: enforced");

    let Request::Status(status) = request(&samples, ARCHIVE, 1) else {
        panic!("archive.json[1]: not a status");
    };
    assert_eq!(status.cut_id, release.cut_id, "archive.json[1]: same cut");
    let reply: StatusReply = typed(&samples, ARCHIVE, 1);
    assert_eq!(reply.step, Step::Released, "archive.json[1]: step");

    let Request::Release(again) = request(&samples, ARCHIVE, 2) else {
        panic!("archive.json[2]: not a release");
    };
    assert_eq!(again.cut_id, release.cut_id, "archive.json[2]: same cut");
    assert!(
        matches!(again.target, ReleaseTarget::Holder { .. }),
        "archive.json[2]: names a computer"
    );
    assert_eq!(
        samples[ARCHIVE][2].reply["code"], "id_reused",
        "archive.json[2]: refused"
    );
}

// A restore brings the archived agent back to a computer that never held it,
// under the restore's own cut. `import` and `activate` name the archiving cut
// as `sourceCutId`, because the archive's stream was sealed under it. The
// receiver goes on to import only when `diverged` answers `at_cut`; any
// `advanced` or `unknown` entry aborts the restore as diverged.
#[tokio::test(start_paused = true)]
async fn occipital_agent_data_samples_restore_names_the_archive_cut_and_is_at_cut() {
    let samples = load_samples();
    let Request::Release(archived) = request(&samples, ARCHIVE, 0) else {
        panic!("archive.json[0]: not a release");
    };
    let ops: Vec<&str> = samples[RESTORE].iter().map(|s| s.op.as_str()).collect();
    assert_eq!(
        ops,
        [DIVERGED, IMPORT, ACTIVATE, STATUS, PREPARE],
        "restore.json ops"
    );

    let Request::Diverged(cut) = request(&samples, RESTORE, 0) else {
        panic!("restore.json[0]: not a diverged");
    };
    assert_ne!(cut.cut_id, archived.cut_id, "the restore has its own cut");
    assert_eq!(cut.source_cut_id, None, "restore.json[0]: sourceCutId");
    let (participant, _) = sample_participant(
        "restore.json[0]",
        &samples[RESTORE][0],
        Ok(serde_json::to_vec(&samples[RESTORE][0].reply).unwrap()),
    );
    let reply: DivergedReply = ParticipantClient::new(&participant)
        .diverged(&cut)
        .await
        .unwrap_or_else(|e| panic!("restore.json[0]: {e:?}"));
    assert_eq!(reply.refs.len(), 1, "restore.json[0]: one entry");
    assert_eq!(reply.refs[0].state, DivergedState::AtCut, "restore.json[0]");
    assert!(reply.refs[0].reason.is_none(), "restore.json[0]: reason");

    for index in [1, 2] {
        let (Request::Import(step) | Request::Activate(step)) = request(&samples, RESTORE, index)
        else {
            panic!("restore.json[{index}]: not import or activate");
        };
        assert_eq!(step.cut_id, cut.cut_id, "restore.json[{index}]: cutId");
        assert_eq!(
            step.source_cut_id.as_ref(),
            Some(&archived.cut_id),
            "restore.json[{index}]: sourceCutId is the archiving cut"
        );
    }
    let import: ImportReply = typed(&samples, RESTORE, 1);
    assert_eq!(import.items.len(), 1, "restore.json[1]: one item");
    assert!(
        import.items[0].dropped.is_none(),
        "restore.json[1]: dropped"
    );
    let status: StatusReply = typed(&samples, RESTORE, 3);
    assert_eq!(status.step, Step::Activated, "restore.json[3]: step");
}
