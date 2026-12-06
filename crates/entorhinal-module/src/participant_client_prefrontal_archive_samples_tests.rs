//! Replay Prefrontal's recorded `agent-data/v1` archive and restore samples
//! through the move driver's participant client.
//!
//! Prefrontal keeps an agent's head (its working state). Its owner recorded
//! what its real participant handler answered, under
//! `cortexkit-role-agent-data` 0.4.2, while one agent was archived to a file
//! and then restored twice on the same computer: once imported and aborted,
//! once imported and activated. A byte-exact copy lives in
//! `tests/fixtures/prefrontal-agent-data-archive-v1/`, with its origin in
//! `SOURCE.txt` and Prefrontal's description of every record in `README.md`.
//! `samples.json` is one JSON array of `{name, node, request, reply}`
//! records, so a request or reply is compared with its re-encoding as a JSON
//! value, not as bytes: the recorded bytes are a pretty-printed whole file,
//! not one encoded message.
//!
//! The checks, by record:
//! - every successful record decodes strictly with the contract types and
//!   re-encodes to the recorded JSON value, request and reply both;
//! - the prepared item's `format` is the format Prefrontal's `describe`
//!   writes for that ref kind. That `describe` was not recorded with this set;
//!   it is pinned in `tests/fixtures/prefrontal-agent-data-v1/`, whose own
//!   tests check it reaches this computer's hub record, and the format test
//!   here repeats that check with a warning capture;
//! - the release to an archive file answers `enforced: true`;
//! - each restore's `diverged` answers `at_cut`, so the receiver goes on to
//!   import, and `import`, `activate` and `abort` name the archiving cut as
//!   `sourceCutId`;
//! - `prepare` carrying `sourceCutId` is refused by the contract's own
//!   decoder with Prefrontal's exact error, and the driver aborts the move on
//!   that refusal.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_data::errors::{
    allowed_refusals, driver_action_for, DriverAction, RefusalCode,
};
use cortexkit_role_agent_data::ops::{
    ABORT, ACTIVATE, DESCRIBE, DIVERGED, EXPORT, IMPORT, PREPARE, RELEASE,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{service_call_error, LogTransport, TransportError};
use crate::move_driver::{advertised_participant, participant_action, InvalidFormats};
use crate::participant_client::{
    describe_participants, ClientError, CutRequest, DivergedReply, DivergedState, ImportReply, Op,
    ParticipantClient, PrepareReply, Refusal, ReleaseReply, ReleaseTarget, Request,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "prefrontal";
const DIR: &str = "tests/fixtures/prefrontal-agent-data-archive-v1";
const SAMPLES_FILE: &str = "samples.json";
// Pin the list itself so editing both a sample and its checksum still fails.
const SUMS_SHA256: &str = "9eca41f0f422e4395eca1252de83e5d26248870cb08cb9fb1ba8eb8e7958dbc1";
// The published checksum list does not cover its README.
const README_SHA256: &str = "958519254126841a837c649c9dc36c0dd50f540a3524646d55cff8ae3f7f0711";
/// Where Prefrontal's recorded `describe` is pinned; this set has none.
const DESCRIBE_DIR: &str = "tests/fixtures/prefrontal-agent-data-v1";

const ARCHIVE_PREPARE: &str = "archive-prepare";
const ARCHIVE_EXPORT: &str = "archive-export";
const ARCHIVE_RELEASE: &str = "archive-release";
const RESTORE_DIVERGED: &str = "restore-diverged";
const RESTORE_IMPORT: &str = "restore-import";
const RESTORE_ABORT: &str = "restore-abort";
const AGAIN_DIVERGED: &str = "restore-again-diverged";
const AGAIN_IMPORT: &str = "restore-again-import";
const AGAIN_ACTIVATE: &str = "restore-again-activate";
const PREPARE_REFUSED: &str = "prepare-source-cut-refused";
/// Every record with the op it calls, in the order `samples.json` and its
/// README list them.
const RECORDS: [(&str, &str); 10] = [
    (ARCHIVE_PREPARE, PREPARE),
    (ARCHIVE_EXPORT, EXPORT),
    (ARCHIVE_RELEASE, RELEASE),
    (RESTORE_DIVERGED, DIVERGED),
    (RESTORE_IMPORT, IMPORT),
    (RESTORE_ABORT, ABORT),
    (AGAIN_DIVERGED, DIVERGED),
    (AGAIN_IMPORT, IMPORT),
    (AGAIN_ACTIVATE, ACTIVATE),
    (PREPARE_REFUSED, PREPARE),
];

/// The cut the agent was archived under and the archive file it went to,
/// as Prefrontal's README gives them; each restore runs under its own cut.
const ARCHIVE_CUT: &str = "11111111111111111111111111111111";
const ARCHIVE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const RESTORE_CUT: &str = "22222222222222222222222222222222";
const AGAIN_CUT: &str = "33333333333333333333333333333333";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sample {
    name: String,
    /// The computer that served the call; the whole set ran on one.
    node: String,
    request: SampleRequest,
    reply: SampleReply,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SampleRequest {
    method: String,
    params: Value,
}

/// `{"result": ...}` or `{"error": ...}`; serde refuses a reply with both
/// or with any other member.
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum SampleReply {
    Result(Value),
    Error(Value),
}

fn fixture(dir: &str, name: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(dir).join(name);
    std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(DIR)
}

fn load_samples() -> BTreeMap<&'static str, Sample> {
    let sums = fixture(DIR, "SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        SUMS_SHA256,
        "SHA256SUMS differs from the published list"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(fixture(DIR, "README.md"))),
        README_SHA256,
        "README.md differs from the published copy"
    );
    // The folder holds the published samples, README and list, and
    // entorhinal's own SOURCE.txt, and nothing else.
    let present: BTreeSet<String> = std::fs::read_dir(samples_dir())
        .unwrap_or_else(|e| panic!("{DIR}: {e}"))
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let expected: BTreeSet<String> = [SAMPLES_FILE, "README.md", "SHA256SUMS", "SOURCE.txt"]
        .into_iter()
        .map(String::from)
        .collect();
    assert_eq!(present, expected, "{DIR} holds other files");
    let sums = std::str::from_utf8(&sums).expect("SHA256SUMS is UTF-8");
    let [line] = sums.lines().collect::<Vec<_>>()[..] else {
        panic!("SHA256SUMS lists one file: {sums:?}");
    };
    let (hash, listed) = line
        .split_once("  ")
        .unwrap_or_else(|| panic!("SHA256SUMS: invalid line {line:?}"));
    assert_eq!(listed, SAMPLES_FILE, "SHA256SUMS: unexpected file");
    let bytes = fixture(DIR, SAMPLES_FILE);
    assert_eq!(
        format!("{:x}", Sha256::digest(&bytes)),
        hash,
        "{SAMPLES_FILE} differs from the published bytes"
    );
    let samples: Vec<Sample> =
        serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{SAMPLES_FILE}: {e}"));
    assert_eq!(
        samples.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
        RECORDS.map(|(name, _)| name),
        "{SAMPLES_FILE}: the records and their order"
    );
    RECORDS
        .into_iter()
        .zip(samples)
        .map(|((name, op), sample)| {
            assert_eq!(sample.request.method, op, "{name}.request.method");
            // Archive and both restores ran on the computer that archived.
            assert_eq!(sample.node, "origin", "{name}.node");
            (name, sample)
        })
        .collect()
}

fn result<'a>(samples: &'a BTreeMap<&str, Sample>, name: &str) -> &'a Value {
    match &samples[name].reply {
        SampleReply::Result(result) => result,
        SampleReply::Error(error) => panic!("{name}: recorded a refusal: {error}"),
    }
}

/// Decodes a record's successful `result` with the contract type the client
/// uses for that op, so the checks below read what the driver reads.
fn typed<T: DeserializeOwned>(samples: &BTreeMap<&str, Sample>, name: &str) -> T {
    serde_json::from_value(result(samples, name).clone())
        .unwrap_or_else(|e| panic!("{name}.reply.result: {e}"))
}

/// Decodes a record's request strictly, the way a participant receives it.
fn request(samples: &BTreeMap<&str, Sample>, name: &str) -> Request {
    let sample = &samples[name];
    Request::decode(&sample.request.method, &sample.request.params)
        .unwrap_or_else(|e| panic!("{name}.request does not decode: {e:?}"))
}

/// The `{cutId, refs, sourceCutId?}` request a record carries, for an op
/// that sends one.
fn cut(samples: &BTreeMap<&str, Sample>, name: &str) -> CutRequest {
    match request(samples, name) {
        Request::Prepare(cut)
        | Request::Export(cut)
        | Request::Diverged(cut)
        | Request::Import(cut)
        | Request::Activate(cut)
        | Request::Abort(cut) => cut,
        other => panic!("{name}: carries no cut request: {other:?}"),
    }
}

/// Stands in for Prefrontal's opened agent-data route: it checks the client
/// sends the recorded request, then answers it once.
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

fn sample_participant(
    name: &str,
    sample: &Sample,
    answer: Result<Vec<u8>, TransportError>,
) -> (Participant, Arc<SampleTransport>) {
    let transport = Arc::new(SampleTransport {
        at: name.into(),
        expected: sample.request.clone(),
        answer: Mutex::new(Some(answer)),
    });
    let participant = Participant {
        module_id: MODULE.into(),
        transport: transport.clone(),
    };
    (participant, transport)
}

/// The transport envelope the README says was left out of each reply.
fn result_envelope(result: &Value) -> Vec<u8> {
    serde_json::to_vec(&json!({ "result": result })).unwrap()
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
async fn prefrontal_archive_samples_decode_through_the_client_unchanged() {
    let samples = load_samples();
    let mut failures = Vec::new();
    for (name, _) in RECORDS {
        let sample = &samples[name];
        // The one refusal is checked on its own below.
        let SampleReply::Result(published) = &sample.reply else {
            assert_eq!(name, PREPARE_REFUSED, "{name}: an unexpected refusal");
            continue;
        };
        // The request decodes strictly with the contract and encodes back to
        // the recorded params; the transport checks the client sends those.
        let request = request(&samples, name);
        assert_eq!(
            request.params(),
            sample.request.params,
            "{name}.request re-encodes"
        );
        let (participant, transport) =
            sample_participant(name, sample, Ok(result_envelope(published)));
        let decoded = send(&ParticipantClient::new(&participant), &request).await;
        assert!(
            transport.answer.lock().unwrap().is_none(),
            "{name}: the client did not send the request: {decoded:?}"
        );
        match decoded {
            Ok(decoded) if &decoded == published => {}
            Ok(decoded) => {
                failures.push(format!("{name}: decode changes {published} to {decoded}"))
            }
            Err(error) => failures.push(format!("{name}: the client rejects the reply: {error:?}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// The archive stream names the format it was written in, and a receiver must
// be able to read it. This set recorded no `describe`, so the prepared item's
// format is checked against the `describe` pinned beside it; that `describe`
// is also run into this computer's hub record here, because other computers
// choose a receiver by the formats it advertises there, and a declaration
// beyond the record's limits would be dropped with only a warning.
#[tokio::test(start_paused = true)]
async fn prefrontal_archive_samples_prepare_format_is_the_pinned_describe_format() {
    let samples = load_samples();
    let pinned: Vec<Value> = serde_json::from_slice(&fixture(DESCRIBE_DIR, "replies.json"))
        .expect("the pinned Prefrontal replies are JSON");
    let describe = pinned
        .iter()
        .find(|sample| sample["request"]["method"] == DESCRIBE)
        .expect("the pinned Prefrontal replies include describe");
    let published = &describe["reply"]["result"];
    let (participant, _) = sample_participant(
        DESCRIBE,
        &serde_json::from_value(describe.clone()).expect("the pinned describe is a sample"),
        Ok(result_envelope(published)),
    );
    let described = describe_participants(&[participant])
        .await
        .unwrap_or_else(|e| panic!("{DESCRIBE_DIR}: describe refused: {e:?}"));
    let description = described[0].description.clone();
    assert!(description.archive, "describe: archive is read as true");
    let formats = description
        .formats
        .clone()
        .expect("describe: formats are read");

    let prepared: PrepareReply = typed(&samples, ARCHIVE_PREPARE);
    assert_eq!(prepared.items.len(), 1, "{ARCHIVE_PREPARE}: one item");
    assert!(prepared.external.is_empty(), "{ARCHIVE_PREPARE}: external");
    for item in &prepared.items {
        assert_eq!(
            formats.writes.get(&item.ref_kind),
            Some(&item.format),
            "{ARCHIVE_PREPARE}: the format describe writes for {}",
            item.ref_kind
        );
        assert_eq!(item.format, "prefrontal-agent/2", "{ARCHIVE_PREPARE}");
        assert!(formats.reads.contains(&item.format), "describe reads it");
        assert!(item.frozen, "{ARCHIVE_PREPARE}: the head is frozen");
    }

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
        record["formats"], published["formats"],
        "the node record's participant entry carries the declared formats"
    );
    let read_back: crate::hub_moves::Participant = serde_json::from_value(record).unwrap();
    assert!(read_back.formats.as_ref().is_some_and(|f| f.valid()));
}

// An archive saves the agent to a file held by no computer. Its release names
// that file instead of a receiving computer, under the archiving cut, and
// Prefrontal answers `enforced: true`: it refuses later local writes to the
// archived head.
#[test]
fn prefrontal_archive_samples_archive_release_names_the_archive_and_is_enforced() {
    let samples = load_samples();
    for name in [ARCHIVE_PREPARE, ARCHIVE_EXPORT] {
        assert_eq!(cut(&samples, name).cut_id.as_str(), ARCHIVE_CUT, "{name}");
    }
    let prepared = cut(&samples, ARCHIVE_PREPARE);
    let Request::Release(release) = request(&samples, ARCHIVE_RELEASE) else {
        panic!("{ARCHIVE_RELEASE}: not a release");
    };
    assert_eq!(
        release.cut_id.as_str(),
        ARCHIVE_CUT,
        "{ARCHIVE_RELEASE}: cutId"
    );
    assert_eq!(release.refs, prepared.refs, "{ARCHIVE_RELEASE}: refs");
    let ReleaseTarget::Archive { archive } = &release.target else {
        panic!("{ARCHIVE_RELEASE}: release names no archive: {release:?}");
    };
    assert_eq!(archive.as_str(), ARCHIVE, "{ARCHIVE_RELEASE}: archive");
    for cut_id in [ARCHIVE_CUT, RESTORE_CUT, AGAIN_CUT] {
        assert_ne!(archive.as_str(), cut_id, "the archive id is not a cut id");
    }
    let reply: ReleaseReply = typed(&samples, ARCHIVE_RELEASE);
    assert!(reply.enforced, "{ARCHIVE_RELEASE}: enforced");
}

// A restore brings the archived agent back under the restore's own cut.
// `import`, `activate` and `abort` name the archiving cut as `sourceCutId`,
// because the archive's stream was sealed under it; `diverged` carries none,
// since the contract refuses it there. The receiver goes on to import only
// when every `diverged` entry is `at_cut`; an `advanced` or `unknown` entry
// aborts the restore with `MoveReason::Diverged`.
#[tokio::test(start_paused = true)]
async fn prefrontal_archive_samples_restores_are_at_cut_and_name_the_archive_cut() {
    let samples = load_samples();
    let archived = cut(&samples, ARCHIVE_PREPARE);
    let prepared: PrepareReply = typed(&samples, ARCHIVE_PREPARE);
    for (restore_cut, diverged, steps) in [
        (
            RESTORE_CUT,
            RESTORE_DIVERGED,
            [(RESTORE_IMPORT, Op::Import), (RESTORE_ABORT, Op::Abort)],
        ),
        (
            AGAIN_CUT,
            AGAIN_DIVERGED,
            [(AGAIN_IMPORT, Op::Import), (AGAIN_ACTIVATE, Op::Activate)],
        ),
    ] {
        let check = cut(&samples, diverged);
        assert_eq!(check.cut_id.as_str(), restore_cut, "{diverged}: cutId");
        assert_eq!(check.refs, archived.refs, "{diverged}: the archived refs");
        assert_eq!(check.source_cut_id, None, "{diverged}: sourceCutId");
        let (participant, _) = sample_participant(
            diverged,
            &samples[diverged],
            Ok(result_envelope(result(&samples, diverged))),
        );
        let reply: DivergedReply = ParticipantClient::new(&participant)
            .diverged(&check)
            .await
            .unwrap_or_else(|e| panic!("{diverged}: {e:?}"));
        assert_eq!(reply.refs.len(), 1, "{diverged}: one entry");
        // `at_cut` is the one state the receiver reads as "no data past the
        // cut here", so it proceeds to import instead of aborting.
        assert_eq!(reply.refs[0].state, DivergedState::AtCut, "{diverged}");
        assert!(reply.refs[0].reason.is_none(), "{diverged}: reason");

        for (name, op) in steps {
            let step = cut_for(&samples, name, op);
            assert_eq!(step.cut_id.as_str(), restore_cut, "{name}: cutId");
            assert_eq!(step.refs, archived.refs, "{name}: the archived refs");
            assert_eq!(
                step.source_cut_id.as_ref(),
                Some(&archived.cut_id),
                "{name}: sourceCutId is the archiving cut"
            );
        }
    }
    // Abort drops the first restore's staging by repeating its import.
    assert_eq!(
        samples[RESTORE_ABORT].request.params, samples[RESTORE_IMPORT].request.params,
        "{RESTORE_ABORT}: the import's request"
    );

    // Each import reopens the whole archived stream for the archived head.
    for name in [RESTORE_IMPORT, AGAIN_IMPORT] {
        let import: ImportReply = typed(&samples, name);
        assert_eq!(import.items.len(), 1, "{name}: one item");
        let (item, sealed) = (&import.items[0], &prepared.items[0]);
        assert_eq!(item.session_ref, sealed.session_ref, "{name}: sessionRef");
        assert_eq!(item.end_offset, sealed.end_offset, "{name}: endOffset");
        assert_eq!(item.digest, sealed.digest, "{name}: digest");
        assert!(item.dropped.is_none(), "{name}: dropped");
    }
}

/// A record's cut request, checking it is the op the record names.
fn cut_for(samples: &BTreeMap<&str, Sample>, name: &str, op: Op) -> CutRequest {
    let request = request(samples, name);
    assert_eq!(request.op(), op, "{name}: op");
    cut(samples, name)
}

// `sourceCutId` belongs only to a restore's `import`, `activate` and `abort`.
// Prefrontal refuses it on `prepare` with the contract decoder's own refusal;
// the client reports that as an allowed refusal, and the driver aborts the
// move rather than retrying a request that can never succeed.
#[tokio::test(start_paused = true)]
async fn prefrontal_archive_samples_prepare_with_source_cut_is_refused_and_aborts() {
    let samples = load_samples();
    let sample = &samples[PREPARE_REFUSED];
    let SampleReply::Error(published) = &sample.reply else {
        panic!("{PREPARE_REFUSED}: not a refusal");
    };
    let refused = Request::decode(&sample.request.method, &sample.request.params)
        .expect_err("the contract decoder refuses sourceCutId on prepare");
    assert_eq!(
        serde_json::to_value(&refused).unwrap(),
        *published,
        "{PREPARE_REFUSED}: the contract's refusal is the recorded one"
    );

    // The request struct itself carries the member, so the client can still
    // send it; the transport checks the params are the recorded ones.
    let cut: CutRequest = serde_json::from_value(sample.request.params.clone())
        .unwrap_or_else(|e| panic!("{PREPARE_REFUSED}.request: {e}"));
    assert_eq!(
        cut.source_cut_id.as_ref().map(|id| id.as_str()),
        Some(ARCHIVE_CUT),
        "{PREPARE_REFUSED}: sourceCutId"
    );
    let body: subc_protocol::ErrorBody = serde_json::from_value(published.clone()).unwrap();
    assert_eq!(
        serde_json::to_value(&body).unwrap(),
        *published,
        "SDK module error body"
    );
    let answer = service_call_error(subc_client_rs::CallError::Module(body.clone()));
    let (participant, transport) = sample_participant(PREPARE_REFUSED, sample, Err(answer));
    let decoded = ParticipantClient::new(&participant).prepare(&cut).await;
    assert!(
        transport.answer.lock().unwrap().is_none(),
        "{PREPARE_REFUSED}: the client did not send the request"
    );
    let Err(ClientError::Refused(received)) = decoded else {
        panic!("{PREPARE_REFUSED}: expected an allowed refusal, got {decoded:?}");
    };
    assert_eq!(
        received,
        Refusal {
            code: "invalid_request".into(),
            detail: None,
            message: Some(body.message.clone()),
        },
        "{PREPARE_REFUSED}: client refusal"
    );
    let code = RefusalCode::from_code(&received.code);
    assert!(allowed_refusals(Op::Prepare).contains(&code));
    assert_eq!(driver_action_for(Op::Prepare, &code), DriverAction::Abort);
    assert_eq!(
        participant_action(PREPARE, &received.code),
        Some(DriverAction::Abort)
    );
}
