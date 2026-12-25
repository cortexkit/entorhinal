//! Replay Cerebellum's recorded `agent-data/v1` archive and restore samples
//! through the move driver's participant client.
//!
//! Cerebellum keeps per-agent flags. Its owner recorded what its real
//! participant answered while one agent was archived and then restored on a
//! new computer and on the computer that wrote the archive, under
//! `cortexkit-role-agent-data` 0.5.1; a byte-exact copy lives in
//! `tests/fixtures/cerebellum-agent-data-archive-v1/`, with its origin in
//! `SOURCE.txt` and Cerebellum's description of every file in `README.md`.
//! Each file is one `{name, frame, request, reply}` exchange.
//!
//! Every exchange is sent through the client with the recorded params and
//! answered with the recorded reply, so a sample entorhinal would reject or
//! read differently fails naming its file. The other tests check what the
//! driver does with each reply:
//! - `describe`'s `archive` and `formats` reach this computer's hub record,
//!   and its store's `sync_class` and `carried_import` feature read as sent;
//! - every prepared archive item uses the advertised write format for its kind;
//! - the release to an archive file answers `enforced: true`;
//! - each restore `diverged` reaches the receiver's import-or-abort decision:
//!   every recorded restore answers `at_cut`, which lets it import (an
//!   `advanced` or `unknown` entry would abort the restore as diverged);
//! - `import`, `activate` and `abort` name the archiving cut as `sourceCutId`;
//! - the one refusal, `sourceCutId` on `diverged`, is one entorhinal's own
//!   decoder makes too, and it ends the move.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_data::describe::{sync_class, Store as StoreDescription, CARRIED_IMPORT};
use cortexkit_role_agent_data::errors::{
    allowed_refusals, driver_action_for, DriverAction, RefusalCode,
};
use cortexkit_role_agent_data::ops::{
    ABORT, ACTIVATE, DESCRIBE, DIVERGED, EXPORT, IMPORT, PREPARE, RELEASE, STATUS,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{service_call_error, LogTransport, TransportError};
use crate::move_driver::{advertised_participant, participant_action, InvalidFormats};
use crate::participant_client::{
    describe_participants, ClientError, CutRequest, DivergedReply, DivergedState, ExportReply,
    ImportReply, ParticipantClient, PrepareReply, Refusal, ReleaseReply, ReleaseTarget, Request,
    StatusReply, Step,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "cerebellum";
const DIR: &str = "tests/fixtures/cerebellum-agent-data-archive-v1";
const PREPARE_FILE: &str = "archive-prepare.json";
const EXPORT_FILE: &str = "archive-export.json";
const RELEASE_FILE: &str = "archive-release.json";
const RELEASED_STATUS_FILE: &str = "archive-status-after-release.json";
const DESCRIBE_FILE: &str = "describe.json";
const REFUSED_FILE: &str = "refused-source-cut-id-on-diverged.json";
const ABORT_IMPORT_FILE: &str = "restore-abort-import.json";
const ABORT_STATUS_FILE: &str = "restore-abort-status.json";
const ABORT_FILE: &str = "restore-abort.json";
const NEW_ACTIVATE_FILE: &str = "restore-new-computer-activate.json";
const NEW_DIVERGED_FILE: &str = "restore-new-computer-diverged.json";
const NEW_IMPORT_FILE: &str = "restore-new-computer-import.json";
const NEW_STATUS_FILE: &str = "restore-new-computer-status.json";
const UNRECORDED_DIVERGED_FILE: &str = "restore-unrecorded-flags-diverged.json";
const WRITING_ACTIVATE_FILE: &str = "restore-writing-computer-activate.json";
const WRITING_DIVERGED_FILE: &str = "restore-writing-computer-diverged.json";
const WRITING_IMPORT_FILE: &str = "restore-writing-computer-import.json";
/// Every sample file with the op it records, in the order `SHA256SUMS` lists
/// them. The list ends with `README.md`, which it also covers.
const FILES: [(&str, &str); 17] = [
    (EXPORT_FILE, EXPORT),
    (PREPARE_FILE, PREPARE),
    (RELEASE_FILE, RELEASE),
    (RELEASED_STATUS_FILE, STATUS),
    (DESCRIBE_FILE, DESCRIBE),
    (REFUSED_FILE, DIVERGED),
    (ABORT_IMPORT_FILE, IMPORT),
    (ABORT_STATUS_FILE, STATUS),
    (ABORT_FILE, ABORT),
    (NEW_ACTIVATE_FILE, ACTIVATE),
    (NEW_DIVERGED_FILE, DIVERGED),
    (NEW_IMPORT_FILE, IMPORT),
    (NEW_STATUS_FILE, STATUS),
    (UNRECORDED_DIVERGED_FILE, DIVERGED),
    (WRITING_ACTIVATE_FILE, ACTIVATE),
    (WRITING_DIVERGED_FILE, DIVERGED),
    (WRITING_IMPORT_FILE, IMPORT),
];
const README: &str = "README.md";
// Pin the list itself so editing both a sample and its checksum still fails.
const SUMS_SHA256: &str = "13e6861f24ad5b9492f598d1b7dba96a6adf608637830cc3afd197c6c06c4f0c";

/// The cut the agent was archived under, the restore's own cut, and the
/// archive file, as Cerebellum's README gives them.
const ARCHIVE_CUT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const RESTORE_CUT: &str = "cccccccccccccccccccccccccccccccc";
const ARCHIVE: &str = "0123456789abcdef0123456789abcdef";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sample {
    name: String,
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

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(DIR)
}

fn read_sample(name: &str) -> Sample {
    let bytes = std::fs::read(samples_dir().join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"))
}

fn load_samples() -> BTreeMap<&'static str, Sample> {
    let root = samples_dir();
    let read =
        |name: &str| std::fs::read(root.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    let sums = read("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        SUMS_SHA256,
        "SHA256SUMS differs from the published list"
    );
    let listed: Vec<&str> = FILES
        .into_iter()
        .map(|(name, _)| name)
        .chain([README])
        .collect();
    // The folder holds the published files, the list, and entorhinal's own
    // SOURCE.txt, and nothing else.
    let present: BTreeSet<String> = std::fs::read_dir(&root)
        .unwrap_or_else(|e| panic!("{DIR}: {e}"))
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let expected: BTreeSet<String> = listed
        .iter()
        .copied()
        .chain(["SHA256SUMS", "SOURCE.txt"])
        .map(String::from)
        .collect();
    assert_eq!(present, expected, "{DIR} holds other files");
    let sums = std::str::from_utf8(&sums).expect("SHA256SUMS is UTF-8");
    assert_eq!(
        sums.lines().count(),
        listed.len(),
        "SHA256SUMS: unexpected file count"
    );
    for (name, line) in listed.iter().zip(sums.lines()) {
        let (hash, file) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("SHA256SUMS: invalid line {line:?}"));
        assert_eq!(file, *name, "SHA256SUMS: unexpected file");
        assert_eq!(
            format!("{:x}", Sha256::digest(read(name))),
            hash,
            "{name} differs from the published bytes"
        );
    }
    FILES
        .into_iter()
        .map(|(name, _)| {
            let sample = read_sample(name);
            assert_eq!(
                Some(sample.name.as_str()),
                name.strip_suffix(".json"),
                "{name}.name"
            );
            (name, sample)
        })
        .collect()
}

/// Decodes a sample's successful `result` with the contract type the client
/// uses for that op, so the checks below read what the driver reads.
fn typed<T: DeserializeOwned>(samples: &BTreeMap<&str, Sample>, file: &str) -> T {
    serde_json::from_value(samples[file].reply["result"].clone())
        .unwrap_or_else(|e| panic!("{file}.reply.result: {e}"))
}

/// Decodes a sample's request the way a participant would receive it.
fn request(samples: &BTreeMap<&str, Sample>, file: &str) -> Request {
    let sample = &samples[file];
    Request::decode(&sample.request.method, &sample.request.params)
        .unwrap_or_else(|e| panic!("{file}.request does not decode: {e:?}"))
}

/// Stands in for Cerebellum's opened agent-data route: it checks the client
/// sends the recorded request, then answers it once with `answer`.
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

/// The recorded reply as the transport hands it to the client: a response
/// frame's body as bytes, or an error frame as the refusal the SDK reports.
fn recorded_answer(at: &str, sample: &Sample) -> Result<Vec<u8>, TransportError> {
    match sample.frame.as_str() {
        "response" => Ok(serde_json::to_vec(&sample.reply).unwrap()),
        "error" => {
            let body: subc_protocol::ErrorBody = serde_json::from_value(sample.reply.clone())
                .unwrap_or_else(|e| panic!("{at}.reply: not an error body: {e}"));
            // The body reads back unchanged, so no member of it is ignored.
            assert_eq!(
                serde_json::to_value(&body).unwrap(),
                sample.reply,
                "{at}.reply error body"
            );
            Err(service_call_error(subc_client_rs::CallError::Module(body)))
        }
        frame => panic!("{at}.frame: unexpected {frame:?}"),
    }
}

fn sample_participant(at: &str, sample: &Sample) -> (Participant, Arc<SampleTransport>) {
    let transport = Arc::new(SampleTransport {
        at: at.into(),
        expected: sample.request.clone(),
        answer: Mutex::new(Some(recorded_answer(at, sample))),
    });
    let participant = Participant {
        module_id: MODULE.into(),
        transport: transport.clone(),
    };
    (participant, transport)
}

// Use the operation-specific methods, not serde alone: the client also checks
// diverged against the requested refs and classifies refusals.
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

/// The receiver's decision on a `diverged` reply, the same condition
/// `move_receiver` applies before import: any `advanced` or `unknown` entry
/// means this computer has data past the cut, so the move (or restore)
/// aborts as diverged; when every entry is `at_cut` it goes on to import.
fn receiver_aborts_as_diverged(reply: &DivergedReply) -> bool {
    reply
        .refs
        .iter()
        .any(|r| matches!(r.state, DivergedState::Advanced | DivergedState::Unknown))
}

/// A log sink for the tracing subscriber, so a test can show the driver
/// printed no warning while it built a hub record entry.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Builds the request a sample records. The refused sample carries
/// `sourceCutId` on `diverged`, which the contract allows only on import,
/// activate and abort, so entorhinal's own decoder refuses it too; the
/// request is then built from the recorded params so the client sends
/// exactly the call Cerebellum refused.
fn recorded_request(name: &str, sample: &Sample) -> Result<Request, String> {
    let decoded = Request::decode(&sample.request.method, &sample.request.params);
    if name != REFUSED_FILE {
        return decoded.map_err(|e| format!("{name}.request does not decode: {e:?}"));
    }
    let Err(refused) = decoded else {
        return Err(format!("{name}.request: entorhinal's decoder accepts it"));
    };
    if refused.code != RefusalCode::InvalidRequest
        || Some(refused.message.as_str()) != sample.reply["message"].as_str()
    {
        return Err(format!(
            "{name}.request: entorhinal refuses with {refused:?}, not Cerebellum's {}",
            sample.reply
        ));
    }
    let cut: CutRequest = serde_json::from_value(sample.request.params.clone())
        .map_err(|e| format!("{name}.request.params: {e}"))?;
    Ok(Request::Diverged(cut))
}

/// Sends one sample's request through the client and compares what the
/// client returns with the recorded reply.
async fn replay(name: &str, op: &str, sample: &Sample) -> Result<(), String> {
    assert_eq!(sample.request.method, op, "{name}.request.method");
    // Only the one listed refusal is an error frame; any other reply must be
    // exactly a `{"result": ...}` body.
    let expected_frame = if name == REFUSED_FILE {
        "error"
    } else {
        "response"
    };
    assert_eq!(sample.frame, expected_frame, "{name}.frame");
    let request = recorded_request(name, sample)?;
    // The request decodes strictly with the contract and encodes back to the
    // recorded params; the transport checks the client sends those.
    if request.params() != sample.request.params {
        return Err(format!(
            "{name}.request re-encodes as {}, recorded {}",
            request.params(),
            sample.request.params
        ));
    }
    let (participant, transport) = sample_participant(name, sample);
    let decoded = send(&ParticipantClient::new(&participant), &request).await;
    assert!(
        transport.answer.lock().unwrap().is_none(),
        "{name}: the client did not send the request: {decoded:?}"
    );
    match decoded {
        Ok(decoded) => {
            let result = sample
                .reply
                .as_object()
                .filter(|body| body.len() == 1)
                .and_then(|body| body.get("result"));
            match result {
                Some(result) if *result == decoded => Ok(()),
                Some(result) => Err(format!("{name}: decode changes {result} to {decoded}")),
                None => Err(format!(
                    "{name}: accepted a reply that is not a result body"
                )),
            }
        }
        Err(ClientError::Refused(received)) if sample.frame == "error" => {
            let expected = Refusal {
                code: sample.reply["code"].as_str().unwrap_or_default().into(),
                detail: None,
                message: sample.reply["message"].as_str().map(String::from),
            };
            if received == expected {
                Ok(())
            } else {
                Err(format!("{name}: refusal read as {received:?}"))
            }
        }
        Err(error) => Err(format!("{name}: the client rejects the reply: {error:?}")),
    }
}

#[tokio::test(start_paused = true)]
async fn cerebellum_agent_data_samples_decode_through_the_client_unchanged() {
    let samples = load_samples();
    let mut failures = Vec::new();
    for (name, op) in FILES {
        if let Err(failure) = replay(name, op, &samples[name]).await {
            failures.push(failure);
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// The move driver advertises every participant's `describe` in this
// computer's `node.<box>` hub record, and other computers choose a receiver by
// the formats it writes and reads. Cerebellum's declared formats must reach
// the record unchanged: a declaration beyond the record's limits would be
// dropped with a warning instead.
#[tokio::test(start_paused = true)]
async fn cerebellum_agent_data_samples_describe_archive_and_formats_reach_the_hub_record() {
    let samples = load_samples();
    let sample = &samples[DESCRIBE_FILE];
    let (participant, _) = sample_participant(DESCRIBE_FILE, sample);
    let described = describe_participants(&[participant])
        .await
        .unwrap_or_else(|e| panic!("{DESCRIBE_FILE}: describe refused: {e:?}"));
    assert_eq!(described.len(), 1);
    let description = described[0].description.clone();
    assert!(
        description.archive,
        "{DESCRIBE_FILE}: archive is read as true"
    );
    // Cerebellum leaves `optional` out, which the contract reads as required.
    assert!(!description.optional, "{DESCRIBE_FILE}: optional");
    assert!(!description.external, "{DESCRIBE_FILE}: external");
    assert_eq!(
        description.ref_kinds,
        ["agent"],
        "{DESCRIBE_FILE}: ref_kinds"
    );
    let formats = description
        .formats
        .clone()
        .unwrap_or_else(|| panic!("{DESCRIBE_FILE}: formats are read"));
    assert_eq!(
        formats.writes,
        BTreeMap::from([("agent".to_owned(), "cerebellum-flags/1".to_owned())]),
        "{DESCRIBE_FILE}: formats.writes"
    );
    assert_eq!(
        formats.reads,
        ["cerebellum-flags/1"],
        "{DESCRIBE_FILE}: formats.reads"
    );
    // Cerebellum's one store merges flags from every computer, and it takes
    // carried streams, so a receiver imports data that waited for it rather
    // than leaving it waiting. Neither member goes into the hub record.
    assert_eq!(
        description.stores,
        [StoreDescription::new(
            "cerebellum-marks/v1",
            sync_class::SHARED_MERGED
        )],
        "{DESCRIBE_FILE}: stores"
    );
    assert_eq!(
        description.features.as_deref(),
        Some([CARRIED_IMPORT.to_owned()].as_slice()),
        "{DESCRIBE_FILE}: features"
    );

    let logs = Logs::default();
    let output = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || output.clone())
        .finish();
    let mut invalid = InvalidFormats::new();
    let advertised = tracing::subscriber::with_default(subscriber, || {
        advertised_participant(
            described[0].client.module_id.clone(),
            description,
            &mut invalid,
        )
    });
    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(!logs.contains("WARN"), "unexpected warning: {logs}");
    assert!(invalid.is_empty(), "the declared formats are within limits");
    let record = serde_json::to_value(&advertised).unwrap();
    assert_eq!(
        record,
        json!({
            "module": MODULE,
            "ref_kinds": ["agent"],
            "optional": false,
            "formats": sample.reply["result"]["formats"],
        }),
        "the node record's participant entry"
    );
    let read_back: crate::hub_moves::Participant = serde_json::from_value(record).unwrap();
    assert_eq!(read_back, advertised, "the entry reads back unchanged");
    assert!(read_back.formats.as_ref().is_some_and(|f| f.valid()));
}

#[tokio::test(start_paused = true)]
async fn cerebellum_archive_prepare_items_match_declared_write_formats() {
    let (participant, _) = sample_participant(DESCRIBE_FILE, &read_sample(DESCRIBE_FILE));
    let described = describe_participants(&[participant]).await.unwrap();
    let writes = &described[0].description.formats.as_ref().unwrap().writes;
    assert_eq!(writes["agent"], "cerebellum-flags/1");

    let sample = read_sample(PREPARE_FILE);
    let Request::Prepare(cut) =
        Request::decode(&sample.request.method, &sample.request.params).unwrap()
    else {
        panic!("{PREPARE_FILE} must record a prepare request");
    };
    let (participant, _) = sample_participant(PREPARE_FILE, &sample);
    let prepared = ParticipantClient::new(&participant)
        .prepare(&cut)
        .await
        .unwrap();
    assert!(
        !prepared.items.is_empty(),
        "{PREPARE_FILE}: no prepared items"
    );
    for item in prepared.items {
        assert_eq!(
            Some(&item.format),
            writes.get(&item.ref_kind),
            "{PREPARE_FILE}: archive_format_unconfirmed for {}",
            item.ref_kind
        );
    }
}

// An archive saves the agent to a file held by no computer. Cerebellum seals
// the agent's flags as one item, answers the archive-form release
// `enforced: true` (it keeps its local flags but refuses later local tool
// calls for the agent `agent_moved`), and then reports the cut `released`.
// The source records `enforced` per participant; `move_source`'s tests feed
// such a reply through that path and show it is kept as true.
#[test]
fn cerebellum_agent_data_samples_archive_release_names_the_archive_and_is_enforced() {
    let samples = load_samples();
    let Request::Prepare(prepared) = request(&samples, PREPARE_FILE) else {
        panic!("{PREPARE_FILE}: not a prepare");
    };
    assert_eq!(prepared.cut_id.as_str(), ARCHIVE_CUT, "{PREPARE_FILE}");
    let prepare: PrepareReply = typed(&samples, PREPARE_FILE);
    assert_eq!(prepare.items.len(), 1, "{PREPARE_FILE}: one item");
    let item = &prepare.items[0];

    // The driver seals the cut at prepare's values before export, so the
    // export end must be the same or the sealed cut would drop data.
    let Request::Export(exported) = request(&samples, EXPORT_FILE) else {
        panic!("{EXPORT_FILE}: not an export");
    };
    assert_eq!(exported, prepared, "{EXPORT_FILE}: the prepared cut");
    let export: ExportReply = typed(&samples, EXPORT_FILE);
    assert_eq!(export.items.len(), 1, "{EXPORT_FILE}: one item");
    assert_eq!(
        (&export.items[0].session_ref, export.items[0].end_offset),
        (&item.session_ref, item.end_offset),
        "{EXPORT_FILE}: matches prepare"
    );

    let Request::Release(release) = request(&samples, RELEASE_FILE) else {
        panic!("{RELEASE_FILE}: not a release");
    };
    assert_eq!(release.cut_id, prepared.cut_id, "{RELEASE_FILE}: cutId");
    assert_eq!(release.refs, prepared.refs, "{RELEASE_FILE}: refs");
    let ReleaseTarget::Archive { archive } = &release.target else {
        panic!("{RELEASE_FILE}: release names no archive: {release:?}");
    };
    assert_eq!(archive.as_str(), ARCHIVE, "{RELEASE_FILE}: archive");
    let reply: ReleaseReply = typed(&samples, RELEASE_FILE);
    assert!(reply.enforced, "{RELEASE_FILE}: enforced");

    let Request::Status(status) = request(&samples, RELEASED_STATUS_FILE) else {
        panic!("{RELEASED_STATUS_FILE}: not a status");
    };
    assert_eq!(status, prepared, "{RELEASED_STATUS_FILE}: the archive cut");
    let reply: StatusReply = typed(&samples, RELEASED_STATUS_FILE);
    assert_eq!(reply.step, Step::Released, "{RELEASED_STATUS_FILE}: step");
}

// A restore brings the archived agent back under the restore's own cut. The
// receiver first asks `diverged` whether this computer already has data past
// the cut, and imports only when every entry is `at_cut`; `advanced` or
// `unknown` aborts the restore as diverged, the same as a move.
//
// Cerebellum's store merges incoming flags with the local ones, so it never
// reads the archive to answer: while the agent's labels are readable it
// answers `at_cut` on a new computer, on the computer that wrote the
// archive, and on a computer with flags but no record of them at any cut.
// The receiver imports in all three.
#[tokio::test(start_paused = true)]
async fn cerebellum_agent_data_samples_restore_diverged_decides_import_or_abort() {
    let samples = load_samples();
    let Request::Release(archived) = request(&samples, RELEASE_FILE) else {
        panic!("{RELEASE_FILE}: not a release");
    };
    for (file, state, aborts) in [
        (NEW_DIVERGED_FILE, DivergedState::AtCut, false),
        (WRITING_DIVERGED_FILE, DivergedState::AtCut, false),
        (UNRECORDED_DIVERGED_FILE, DivergedState::AtCut, false),
    ] {
        let Request::Diverged(cut) = request(&samples, file) else {
            panic!("{file}: not a diverged");
        };
        assert_eq!(cut.cut_id.as_str(), RESTORE_CUT, "{file}: the restore cut");
        assert_ne!(cut.cut_id, archived.cut_id, "the restore has its own cut");
        assert_eq!(cut.refs, archived.refs, "{file}: the archived refs");
        // The contract refuses `sourceCutId` on `diverged`.
        assert_eq!(cut.source_cut_id, None, "{file}: sourceCutId");
        let (participant, _) = sample_participant(file, &samples[file]);
        let reply = ParticipantClient::new(&participant)
            .diverged(&cut)
            .await
            .unwrap_or_else(|e| panic!("{file}: {e:?}"));
        assert_eq!(reply.refs.len(), 1, "{file}: one entry");
        assert_eq!(reply.refs[0].state, state, "{file}: state");
        assert!(reply.refs[0].reason.is_none(), "{file}: reason");
        assert_eq!(
            receiver_aborts_as_diverged(&reply),
            aborts,
            "{file}: the receiver's decision"
        );
    }
}

// `import`, `activate` and `abort` of a restore name the archiving cut as
// `sourceCutId`: Cerebellum finds the archived item under that cut's session
// and reads it under the restore's own cut. Import reads and holds the
// archived flags, so on either computer it returns exactly the item the
// archive sealed; activate adds the held flags to the local ones and abort
// discards them, both answering `{}`.
#[test]
fn cerebellum_agent_data_samples_restore_steps_name_the_archive_cut() {
    let samples = load_samples();
    let Request::Release(archived) = request(&samples, RELEASE_FILE) else {
        panic!("{RELEASE_FILE}: not a release");
    };
    let prepare: PrepareReply = typed(&samples, PREPARE_FILE);
    let sealed = &prepare.items[0];

    for file in [
        NEW_IMPORT_FILE,
        NEW_ACTIVATE_FILE,
        WRITING_IMPORT_FILE,
        WRITING_ACTIVATE_FILE,
        ABORT_IMPORT_FILE,
        ABORT_FILE,
    ] {
        let (Request::Import(step) | Request::Activate(step) | Request::Abort(step)) =
            request(&samples, file)
        else {
            panic!("{file}: not import, activate or abort");
        };
        assert_eq!(step.cut_id.as_str(), RESTORE_CUT, "{file}: the restore cut");
        assert_eq!(step.refs, archived.refs, "{file}: the archived refs");
        assert_eq!(
            step.source_cut_id.as_ref(),
            Some(&archived.cut_id),
            "{file}: sourceCutId is the archiving cut"
        );
    }

    for file in [NEW_IMPORT_FILE, WRITING_IMPORT_FILE, ABORT_IMPORT_FILE] {
        let import: ImportReply = typed(&samples, file);
        assert_eq!(import.items.len(), 1, "{file}: one item");
        let imported = &import.items[0];
        assert_eq!(
            (&imported.session_ref, imported.end_offset, &imported.digest),
            (&sealed.session_ref, sealed.end_offset, &sealed.digest),
            "{file}: the item the archive sealed"
        );
        assert!(imported.dropped.is_none(), "{file}: dropped");
    }

    // Status takes no `sourceCutId`; it reports the restore cut's step.
    for (file, step) in [
        (NEW_STATUS_FILE, Step::Activated),
        (ABORT_STATUS_FILE, Step::Aborted),
    ] {
        let Request::Status(cut) = request(&samples, file) else {
            panic!("{file}: not a status");
        };
        assert_eq!(cut.cut_id.as_str(), RESTORE_CUT, "{file}: the restore cut");
        assert_eq!(cut.source_cut_id, None, "{file}: sourceCutId");
        let reply: StatusReply = typed(&samples, file);
        assert_eq!(reply.step, step, "{file}: step");
    }
}

// A `diverged` carrying `sourceCutId` is a malformed request: Cerebellum
// refuses it `invalid_request`, a code the contract allows on `diverged`, and
// both the contract and entorhinal's driver end the move on it rather than
// retry. Entorhinal never sends this request; the replay test shows its own
// decoder refuses it the same way.
#[tokio::test(start_paused = true)]
async fn cerebellum_agent_data_samples_source_cut_id_on_diverged_ends_the_move() {
    let samples = load_samples();
    let sample = &samples[REFUSED_FILE];
    let request = recorded_request(REFUSED_FILE, sample).unwrap_or_else(|e| panic!("{e}"));
    let Request::Diverged(cut) = &request else {
        panic!("{REFUSED_FILE}: not a diverged");
    };
    assert_eq!(
        cut.source_cut_id.as_ref().map(|id| id.as_str()),
        Some(ARCHIVE_CUT),
        "{REFUSED_FILE}: sourceCutId"
    );
    let (participant, _) = sample_participant(REFUSED_FILE, sample);
    let refused = ParticipantClient::new(&participant).diverged(cut).await;
    let Err(ClientError::Refused(received)) = refused else {
        panic!("{REFUSED_FILE}: expected an allowed refusal, got {refused:?}");
    };
    assert_eq!(received.code, "invalid_request", "{REFUSED_FILE}: code");
    let op = request.op();
    let code = RefusalCode::from_code(&received.code);
    assert!(
        allowed_refusals(op).contains(&code),
        "{REFUSED_FILE}: {code} is allowed on {}",
        op.method()
    );
    assert_eq!(
        driver_action_for(op, &code),
        DriverAction::Abort,
        "{REFUSED_FILE}: contract action"
    );
    assert_eq!(
        participant_action(op.method(), &received.code),
        Some(DriverAction::Abort),
        "{REFUSED_FILE}: driver action"
    );
}
