//! Replay AFT's recorded `agent-data/v1` archive and restore samples through
//! the move driver's participant client.
//!
//! AFT keeps an agent's undo history and checkpoints for OpenCode and Pi
//! sessions. Its owner recorded what its real participant answered while one
//! Pi session was archived and restored, under `cortexkit-role-agent-data`
//! 0.4.2; a byte-exact copy lives in `tests/fixtures/aft-agent-data-archive-v1/`,
//! with its origin in `SOURCE.txt` and AFT's description of every file in
//! `README.md`. Each file is one `{request, response}` exchange.
//!
//! Every exchange is sent through the client with the recorded params and
//! answered with the recorded response, so a sample entorhinal would reject
//! or read differently fails naming its file. The other tests check what the
//! driver does with each reply:
//! - `describe`'s `archive` and `formats` reach this computer's hub record;
//! - the release to an archive file answers `enforced: false` (the source
//!   records that per participant; `move_source`'s tests feed this reply
//!   through that path);
//! - the restore's `diverged` answers `at_cut`, so the receiver goes on to
//!   import, and `import`, `activate` and `abort` name the archiving cut as
//!   `sourceCutId`.
//!
//! AFT recorded no refusals: every response is a `{"result": ...}` body,
//! which the replay test checks, so no refusal reaches the driver's
//! retry-or-abort decision from this set.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_data::ops::{ABORT, ACTIVATE, DESCRIBE, DIVERGED, IMPORT, RELEASE};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{LogTransport, TransportError};
use crate::move_driver::{advertised_participant, InvalidFormats};
use crate::participant_client::{
    describe_participants, ClientError, DivergedReply, DivergedState, ImportReply,
    ParticipantClient, ReleaseReply, ReleaseTarget, Request,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "aft";
const DIR: &str = "tests/fixtures/aft-agent-data-archive-v1";
const DESCRIBE_FILE: &str = "01-describe.json";
const RELEASE_FILE: &str = "02-release-archive.json";
const DIVERGED_FILE: &str = "03-restore-diverged.json";
const IMPORT_FILE: &str = "04-restore-import.json";
const ACTIVATE_FILE: &str = "05-restore-activate.json";
const ABORT_FILE: &str = "06-restore-abort.json";
/// Every sample file with the op it records, in the order `SHA256SUMS` lists
/// them.
const FILES: [(&str, &str); 6] = [
    (DESCRIBE_FILE, DESCRIBE),
    (RELEASE_FILE, RELEASE),
    (DIVERGED_FILE, DIVERGED),
    (IMPORT_FILE, IMPORT),
    (ACTIVATE_FILE, ACTIVATE),
    (ABORT_FILE, ABORT),
];
// Pin the list itself so editing both a sample and its checksum still fails.
const SUMS_SHA256: &str = "90f3c374376fbc6d04539e101f921095f90b21352b2bd4f8939dc7def3914e29";
// The published checksum list does not cover its README.
const README_SHA256: &str = "63c7b13099e2ec2de6a96bfbea31fbe39142533933a5589970634f2b70fe5cfa";

/// The cut the session was archived under, and the archive file it went to,
/// as AFT's README gives them.
const ARCHIVE_CUT: &str = "7f3a9c2e5b8d41f6a0c3e9b7d2f84a15";
const ARCHIVE: &str = "fedcba9876543210fedcba9876543210";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sample {
    request: SampleRequest,
    response: Value,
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
        .map(|(name, _)| name)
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
        .map(|((name, _), line)| {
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

/// Decodes a sample's successful `result` with the contract type the client
/// uses for that op, so the checks below read what the driver reads.
fn typed<T: DeserializeOwned>(samples: &BTreeMap<&str, Sample>, file: &str) -> T {
    serde_json::from_value(samples[file].response["result"].clone())
        .unwrap_or_else(|e| panic!("{file}.response.result: {e}"))
}

/// Decodes a sample's request the way a participant would receive it.
fn request(samples: &BTreeMap<&str, Sample>, file: &str) -> Request {
    let sample = &samples[file];
    Request::decode(&sample.request.method, &sample.request.params)
        .unwrap_or_else(|e| panic!("{file}.request does not decode: {e:?}"))
}

/// Stands in for AFT's opened agent-data route: it checks the client sends
/// the recorded request, then answers it once with the recorded response.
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

fn sample_participant(at: &str, sample: &Sample) -> (Participant, Arc<SampleTransport>) {
    let transport = Arc::new(SampleTransport {
        at: at.into(),
        expected: sample.request.clone(),
        answer: Mutex::new(Some(Ok(serde_json::to_vec(&sample.response).unwrap()))),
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

#[tokio::test(start_paused = true)]
async fn aft_agent_data_samples_decode_through_the_client_unchanged() {
    let samples = load_samples();
    let mut failures = Vec::new();
    for (name, op) in FILES {
        let sample = &samples[name];
        assert_eq!(sample.request.method, op, "{name}.request.method");
        // No sample is a refusal, so none needs the driver's refusal
        // handling; a refusal added to the set would fail here first.
        let result = sample
            .response
            .as_object()
            .filter(|body| body.len() == 1)
            .and_then(|body| body.get("result"))
            .unwrap_or_else(|| panic!("{name}.response is not a {{\"result\"}} body"));
        // The request decodes strictly with the contract and encodes back to
        // the recorded params; the transport checks the client sends those.
        let request = request(&samples, name);
        assert_eq!(
            request.params(),
            sample.request.params,
            "{name}.request re-encodes"
        );
        let (participant, transport) = sample_participant(name, sample);
        let decoded = send(&ParticipantClient::new(&participant), &request).await;
        assert!(
            transport.answer.lock().unwrap().is_none(),
            "{name}: the client did not send the request: {decoded:?}"
        );
        match decoded {
            Ok(decoded) if &decoded == result => {}
            Ok(decoded) => failures.push(format!("{name}: decode changes {result} to {decoded}")),
            Err(error) => failures.push(format!("{name}: the client rejects the reply: {error:?}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// The move driver advertises every participant's `describe` in this
// computer's `node.<box>` hub record, and other computers choose a receiver by
// the formats it writes and reads. AFT's declared formats must reach the
// record unchanged: a declaration beyond the record's limits would be dropped
// with a warning instead.
#[tokio::test(start_paused = true)]
async fn aft_agent_data_samples_describe_archive_and_formats_reach_the_hub_record() {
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
    assert!(!description.optional, "{DESCRIBE_FILE}: AFT is required");
    assert!(!description.external, "{DESCRIBE_FILE}: external");
    assert_eq!(
        description.ref_kinds,
        ["opencode-session", "pi-session"],
        "{DESCRIBE_FILE}: ref_kinds"
    );
    let formats = description
        .formats
        .clone()
        .unwrap_or_else(|| panic!("{DESCRIBE_FILE}: formats are read"));
    assert_eq!(
        formats.writes,
        BTreeMap::from([
            ("opencode-session".to_owned(), "aft-session/v1".to_owned()),
            ("pi-session".to_owned(), "aft-session/v1".to_owned()),
        ]),
        "{DESCRIBE_FILE}: formats.writes"
    );
    assert_eq!(
        formats.reads,
        ["aft-session/v1"],
        "{DESCRIBE_FILE}: formats.reads"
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
            "ref_kinds": ["opencode-session", "pi-session"],
            "optional": false,
            "formats": sample.response["result"]["formats"],
        }),
        "the node record's participant entry"
    );
    let read_back: crate::hub_moves::Participant = serde_json::from_value(record).unwrap();
    assert_eq!(read_back, advertised, "the entry reads back unchanged");
    assert!(read_back.formats.as_ref().is_some_and(|f| f.valid()));
}

// An archive saves the agent to a file held by no computer. AFT answers the
// archive-form release `enforced: false`: it records the release but does not
// yet refuse later local writes. The source records `enforced` per
// participant; `move_source`'s tests feed this reply through that path and
// show it is kept as false.
#[test]
fn aft_agent_data_samples_archive_release_names_the_archive_and_is_not_enforced() {
    let samples = load_samples();
    let Request::Release(release) = request(&samples, RELEASE_FILE) else {
        panic!("{RELEASE_FILE}: not a release");
    };
    assert_eq!(
        release.cut_id.as_str(),
        ARCHIVE_CUT,
        "{RELEASE_FILE}: cutId"
    );
    let ReleaseTarget::Archive { archive } = &release.target else {
        panic!("{RELEASE_FILE}: release names no archive: {release:?}");
    };
    assert_eq!(archive.as_str(), ARCHIVE, "{RELEASE_FILE}: archive");
    let reply: ReleaseReply = typed(&samples, RELEASE_FILE);
    assert!(!reply.enforced, "{RELEASE_FILE}: enforced");
}

// A restore brings the archived agent back under the restore's own cut.
// `import`, `activate` and `abort` name the archiving cut as `sourceCutId`,
// because the archive's stream was sealed under it; `diverged` carries none,
// since the contract refuses it there. The receiver goes on to import only
// when every `diverged` entry is `at_cut`; an `advanced` or `unknown` entry
// aborts the restore as diverged.
#[tokio::test(start_paused = true)]
async fn aft_agent_data_samples_restore_is_at_cut_and_names_the_archive_cut() {
    let samples = load_samples();
    let Request::Release(archived) = request(&samples, RELEASE_FILE) else {
        panic!("{RELEASE_FILE}: not a release");
    };

    let Request::Diverged(cut) = request(&samples, DIVERGED_FILE) else {
        panic!("{DIVERGED_FILE}: not a diverged");
    };
    assert_ne!(cut.cut_id, archived.cut_id, "the restore has its own cut");
    assert_eq!(
        cut.refs, archived.refs,
        "{DIVERGED_FILE}: the archived refs"
    );
    assert_eq!(cut.source_cut_id, None, "{DIVERGED_FILE}: sourceCutId");
    let (participant, _) = sample_participant(DIVERGED_FILE, &samples[DIVERGED_FILE]);
    let reply: DivergedReply = ParticipantClient::new(&participant)
        .diverged(&cut)
        .await
        .unwrap_or_else(|e| panic!("{DIVERGED_FILE}: {e:?}"));
    assert_eq!(reply.refs.len(), 1, "{DIVERGED_FILE}: one entry");
    // `at_cut` is the one state the receiver treats as "no data past the
    // cut here", so it proceeds to import instead of aborting as diverged.
    assert_eq!(
        reply.refs[0].state,
        DivergedState::AtCut,
        "{DIVERGED_FILE}: state"
    );
    assert!(reply.refs[0].reason.is_none(), "{DIVERGED_FILE}: reason");

    for (file, restore_cut) in [
        (IMPORT_FILE, Some(&cut.cut_id)),
        (ACTIVATE_FILE, Some(&cut.cut_id)),
        // AFT recorded abort under a second restore, after an import there.
        (ABORT_FILE, None),
    ] {
        let (Request::Import(step) | Request::Activate(step) | Request::Abort(step)) =
            request(&samples, file)
        else {
            panic!("{file}: not import, activate or abort");
        };
        match restore_cut {
            Some(restore_cut) => assert_eq!(&step.cut_id, restore_cut, "{file}: cutId"),
            None => {
                assert_ne!(step.cut_id, cut.cut_id, "{file}: a second restore cut");
                assert_ne!(step.cut_id, archived.cut_id, "{file}: not the archive cut");
            }
        }
        assert_eq!(step.refs, archived.refs, "{file}: the archived refs");
        assert_eq!(
            step.source_cut_id.as_ref(),
            Some(&archived.cut_id),
            "{file}: sourceCutId is the archiving cut"
        );
    }

    // Import reopens the archived stream for the archived session, whole.
    let import: ImportReply = typed(&samples, IMPORT_FILE);
    assert_eq!(import.items.len(), 1, "{IMPORT_FILE}: one item");
    assert_eq!(
        import.items[0].session_ref,
        archived.refs.as_slice()[0].r#ref,
        "{IMPORT_FILE}: sessionRef is the archived session"
    );
    assert!(import.items[0].dropped.is_none(), "{IMPORT_FILE}: dropped");
}
