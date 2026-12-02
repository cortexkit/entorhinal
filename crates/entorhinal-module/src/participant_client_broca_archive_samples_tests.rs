//! Replay Broca's recorded `agent-data/v1` archive and restore samples through
//! the move driver's participant client.
//!
//! Broca keeps an agent's session history. Its owner recorded what its real
//! participant answered and accepted while one synthetic session was archived
//! and then restored twice, under `cortexkit-role-agent-data` 0.4.2: once
//! aborted, once imported and activated. A byte-exact copy lives in
//! `tests/fixtures/broca-agent-data-archive-v1/`, with its origin in
//! `SOURCE.txt` and Broca's description of every file in `README.md`.
//!
//! This set is shaped differently from the other recorded sets. Each file is
//! one request's `params` or one reply's `result` on its own, not a
//! `{request, response}` exchange, and Broca wrote each as a pretty-printed
//! JSON value with sorted keys, not as the bytes it sent in member order. A
//! byte comparison would therefore test Broca's pretty-printer rather than the
//! contract, so every check below compares decoded JSON values: a request
//! decodes strictly and encodes back to an equal value, and a reply sent
//! through the client decodes to a value equal to the recorded one. The
//! checksums still pin the files byte for byte, so the samples themselves
//! cannot drift.
//!
//! The tests check:
//! - every request and reply decodes through the client unchanged;
//! - `describe`'s `archive` is read as true and its `formats` reach this
//!   computer's hub record without a warning;
//! - the archive-form `release` names the archive file and answers
//!   `enforced: true`;
//! - the restore's `diverged` answers `at_cut`, so the receiver goes on to
//!   import, and `import`, `activate` and `abort` name the archiving cut as
//!   `sourceCutId`, each under its own restore's cut.
//!
//! Broca recorded no refusals, so no refusal reaches the driver's
//! retry-or-abort decision from this set.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_data::ops::{ABORT, ACTIVATE, DESCRIBE, DIVERGED, IMPORT, RELEASE};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{LogTransport, TransportError};
use crate::move_driver::{advertised_participant, InvalidFormats};
use crate::participant_client::{
    describe_participants, ClientError, DivergedReply, DivergedState, ImportReply,
    ParticipantClient, ReleaseReply, ReleaseTarget, Request,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "broca";
const DIR: &str = "tests/fixtures/broca-agent-data-archive-v1";
const DESCRIBE_REPLY: &str = "describe-reply.json";
const IMPORT_REQUEST: &str = "import-request.json";
const IMPORT_REPLY: &str = "import-reply.json";
const ACTIVATE_REQUEST: &str = "activate-request.json";
const ACTIVATE_REPLY: &str = "activate-reply.json";
const ABORT_REQUEST: &str = "abort-request.json";
const ABORT_REPLY: &str = "abort-reply.json";
const DIVERGED_REQUEST: &str = "diverged-request.json";
const DIVERGED_REPLY: &str = "diverged-reply.json";
const RELEASE_REQUEST: &str = "release-archive-request.json";
const RELEASE_REPLY: &str = "release-archive-reply.json";
/// Every sample file, in the order `SHA256SUMS` lists them.
const FILES: [&str; 11] = [
    ABORT_REPLY,
    ABORT_REQUEST,
    ACTIVATE_REPLY,
    ACTIVATE_REQUEST,
    DESCRIBE_REPLY,
    DIVERGED_REPLY,
    DIVERGED_REQUEST,
    IMPORT_REPLY,
    IMPORT_REQUEST,
    RELEASE_REPLY,
    RELEASE_REQUEST,
];
// Pin the list itself so editing both a sample and its checksum still fails.
const SUMS_SHA256: &str = "69284763411566916f290116c142c5d4af3acb1f6520d9a6ea12cec96bfa5297";
// The published checksum list does not cover its README.
const README_SHA256: &str = "8b4a2abdfad641edfa80eead1deeaa719cd028dc35039910eedfc7ca33646a3e";

/// One recorded call: the op, the file holding its `params` and the file
/// holding its `result`. Broca recorded no `describe` params, because the
/// contract's `describe` takes none, so that call sends `{}`.
struct Exchange {
    op: &'static str,
    request: Option<&'static str>,
    reply: &'static str,
}

const EXCHANGES: [Exchange; 6] = [
    Exchange {
        op: DESCRIBE,
        request: None,
        reply: DESCRIBE_REPLY,
    },
    Exchange {
        op: RELEASE,
        request: Some(RELEASE_REQUEST),
        reply: RELEASE_REPLY,
    },
    Exchange {
        op: DIVERGED,
        request: Some(DIVERGED_REQUEST),
        reply: DIVERGED_REPLY,
    },
    Exchange {
        op: IMPORT,
        request: Some(IMPORT_REQUEST),
        reply: IMPORT_REPLY,
    },
    Exchange {
        op: ACTIVATE,
        request: Some(ACTIVATE_REQUEST),
        reply: ACTIVATE_REPLY,
    },
    Exchange {
        op: ABORT,
        request: Some(ABORT_REQUEST),
        reply: ABORT_REPLY,
    },
];

/// The cuts and session Broca's README gives: the session was archived under
/// `ARCHIVE_CUT`, the aborted restore ran under `ABORTED_RESTORE_CUT` and the
/// completed one under `RESTORE_CUT`.
const ARCHIVE_CUT: &str = "0123456789abcdef0123456789abcdef";
/// The archive file the session was released to, as Broca's README gives it.
const ARCHIVE: &str = "11112222333344445555666677778888";
const ABORTED_RESTORE_CUT: &str = "abababababababababababababababab";
const RESTORE_CUT: &str = "fedcba9876543210fedcba9876543210";
const SESSION_REF: &str = "f2919beabc5b5545ab022373171709a6";
const REF_KIND: &str = "broca-session";

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(DIR)
}

fn load_samples() -> BTreeMap<&'static str, Value> {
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

/// The `params` an exchange sends: the recorded file, or `{}` for `describe`.
fn params(samples: &BTreeMap<&str, Value>, exchange: &Exchange) -> Value {
    exchange
        .request
        .map_or_else(|| json!({}), |file| samples[file].clone())
}

/// Decodes a recorded reply with the contract type the client uses for that
/// op, so the checks below read what the driver reads.
fn typed<T: DeserializeOwned>(samples: &BTreeMap<&str, Value>, file: &str) -> T {
    serde_json::from_value(samples[file].clone()).unwrap_or_else(|e| panic!("{file}: {e}"))
}

/// Decodes a recorded request the way a participant would receive it.
fn request(samples: &BTreeMap<&str, Value>, op: &str, file: &str) -> Request {
    Request::decode(op, &samples[file])
        .unwrap_or_else(|e| panic!("{file} does not decode as {op}: {e:?}"))
}

/// Stands in for Broca's opened agent-data route: it checks the client sends
/// the expected method and params, then answers once with the recorded
/// result wrapped in a `{"result": ...}` body.
struct SampleTransport {
    at: String,
    method: &'static str,
    params: Value,
    answer: Mutex<Option<Result<Vec<u8>, TransportError>>>,
}

#[async_trait]
impl LogTransport for SampleTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        assert_eq!(method, self.method, "{}: method", self.at);
        // Compared as JSON values: the recorded params are sorted-key values,
        // not the member order the client sends.
        assert_eq!(params, self.params, "{}: params", self.at);
        self.answer
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("{}: the client sent the request twice", self.at))
    }
}

fn sample_participant(
    samples: &BTreeMap<&str, Value>,
    exchange: &Exchange,
) -> (Participant, Arc<SampleTransport>) {
    let body = json!({ "result": samples[exchange.reply] });
    let transport = Arc::new(SampleTransport {
        at: exchange.reply.into(),
        method: exchange.op,
        params: params(samples, exchange),
        answer: Mutex::new(Some(Ok(serde_json::to_vec(&body).unwrap()))),
    });
    let participant = Participant {
        module_id: MODULE.into(),
        transport: transport.clone(),
    };
    (participant, transport)
}

// Use the operation-specific methods, not serde alone: the client also checks
// replies against the requested refs and classifies refusals.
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
async fn broca_archive_samples_decode_through_the_client_unchanged() {
    let samples = load_samples();
    let mut failures = Vec::new();
    for exchange in &EXCHANGES {
        let at = exchange.request.unwrap_or(exchange.reply);
        let sent = params(&samples, exchange);
        // The request decodes strictly with the contract, which refuses
        // unknown fields, and encodes back to an equal JSON value; the
        // transport then checks the client sends that value.
        let request = Request::decode(exchange.op, &sent)
            .unwrap_or_else(|e| panic!("{at} does not decode as {}: {e:?}", exchange.op));
        assert_eq!(request.params(), sent, "{at}: re-encodes to an equal value");
        let (participant, transport) = sample_participant(&samples, exchange);
        let decoded = send(&ParticipantClient::new(&participant), &request).await;
        assert!(
            transport.answer.lock().unwrap().is_none(),
            "{at}: the client did not send the request: {decoded:?}"
        );
        let result = &samples[exchange.reply];
        match decoded {
            Ok(decoded) if &decoded == result => {}
            Ok(decoded) => failures.push(format!(
                "{}: decode changes {result} to {decoded}",
                exchange.reply
            )),
            Err(error) => failures.push(format!(
                "{}: the client rejects the reply: {error:?}",
                exchange.reply
            )),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// The move driver advertises every participant's `describe` in this
// computer's `node.<box>` hub record, and other computers choose a receiver by
// the formats it writes and reads. Broca's declared formats must reach the
// record unchanged: a declaration beyond the record's limits would be dropped
// with a warning instead. The record's participant entry has no `archive`
// field, so `archive` is checked on the decoded `describe` reply.
#[tokio::test(start_paused = true)]
async fn broca_archive_samples_describe_archive_and_formats_reach_the_hub_record() {
    let samples = load_samples();
    let (participant, _) = sample_participant(&samples, &EXCHANGES[0]);
    let described = describe_participants(&[participant])
        .await
        .unwrap_or_else(|e| panic!("{DESCRIBE_REPLY}: describe refused: {e:?}"));
    assert_eq!(described.len(), 1);
    let description = described[0].description.clone();
    assert!(
        description.archive,
        "{DESCRIBE_REPLY}: archive is read as true"
    );
    assert!(!description.optional, "{DESCRIBE_REPLY}: Broca is required");
    assert!(!description.external, "{DESCRIBE_REPLY}: external");
    assert_eq!(
        description.ref_kinds,
        [REF_KIND],
        "{DESCRIBE_REPLY}: ref_kinds"
    );
    let formats = description
        .formats
        .clone()
        .unwrap_or_else(|| panic!("{DESCRIBE_REPLY}: formats are read"));
    assert_eq!(
        formats.writes,
        BTreeMap::from([(REF_KIND.to_owned(), "broca/record-fields-v2".to_owned())]),
        "{DESCRIBE_REPLY}: formats.writes"
    );
    assert_eq!(
        formats.reads,
        ["broca/record-fields-v1", "broca/record-fields-v2"],
        "{DESCRIBE_REPLY}: formats.reads"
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
            "ref_kinds": [REF_KIND],
            "optional": false,
            "formats": samples[DESCRIBE_REPLY]["formats"],
        }),
        "the node record's participant entry"
    );
    let read_back: crate::hub_moves::Participant = serde_json::from_value(record).unwrap();
    assert_eq!(read_back, advertised, "the entry reads back unchanged");
    assert!(read_back.formats.as_ref().is_some_and(|f| f.valid()));
}

// An archive saves the agent to a file held by no computer. Broca answers
// the archive-form release `enforced: true`: the tombstone is written and
// later local writes are refused.
#[test]
fn broca_archive_samples_archive_release_names_the_archive_and_is_enforced() {
    let samples = load_samples();
    let Request::Release(release) = request(&samples, RELEASE, RELEASE_REQUEST) else {
        panic!("{RELEASE_REQUEST}: not a release");
    };
    assert_eq!(
        release.cut_id.as_str(),
        ARCHIVE_CUT,
        "{RELEASE_REQUEST}: cutId"
    );
    let ReleaseTarget::Archive { archive } = &release.target else {
        panic!("{RELEASE_REQUEST}: release names no archive: {release:?}");
    };
    assert_eq!(archive.as_str(), ARCHIVE, "{RELEASE_REQUEST}: archive");
    let reply: ReleaseReply = typed(&samples, RELEASE_REPLY);
    assert!(reply.enforced, "{RELEASE_REPLY}: enforced");
}

// A restore asks `diverged` before importing: `diverged` carries no
// `sourceCutId`, since the contract refuses it there. Broca answers `at_cut`
// on the computer that wrote the archive, which lets the receiver import
// instead of aborting as diverged.
#[tokio::test(start_paused = true)]
async fn broca_archive_samples_restore_diverged_is_at_cut() {
    let samples = load_samples();
    let Request::Release(archived) = request(&samples, RELEASE, RELEASE_REQUEST) else {
        panic!("{RELEASE_REQUEST}: not a release");
    };

    let Request::Diverged(cut) = request(&samples, DIVERGED, DIVERGED_REQUEST) else {
        panic!("{DIVERGED_REQUEST}: not a diverged");
    };
    assert_ne!(cut.cut_id, archived.cut_id, "the restore has its own cut");
    assert_eq!(
        cut.refs, archived.refs,
        "{DIVERGED_REQUEST}: the archived refs"
    );
    assert_eq!(cut.source_cut_id, None, "{DIVERGED_REQUEST}: sourceCutId");
    let diverged = EXCHANGES
        .iter()
        .find(|exchange| exchange.op == DIVERGED)
        .expect("a diverged exchange");
    let (participant, _) = sample_participant(&samples, diverged);
    let reply: DivergedReply = ParticipantClient::new(&participant)
        .diverged(&cut)
        .await
        .unwrap_or_else(|e| panic!("{DIVERGED_REQUEST}: {e:?}"));
    assert_eq!(reply.refs.len(), 1, "{DIVERGED_REQUEST}: one entry");
    // `at_cut` is the one state the receiver treats as "no data past the
    // cut here", so it proceeds to import instead of aborting as diverged.
    assert_eq!(
        reply.refs[0].state,
        DivergedState::AtCut,
        "{DIVERGED_REQUEST}: state"
    );
    assert!(reply.refs[0].reason.is_none(), "{DIVERGED_REQUEST}: reason");
}

// A restore brings the archived agent back under the restore's own cut.
// `import`, `activate` and `abort` name the archiving cut as `sourceCutId`,
// because the archive's stream was sealed under it. Broca recorded the abort
// under a first restore and the import and activate under a second one, so
// each step is checked against the cut its restore ran under.
#[test]
fn broca_archive_samples_restore_steps_name_the_archive_cut() {
    let samples = load_samples();
    let mut refs = None;
    for (op, file, restore_cut) in [
        (IMPORT, IMPORT_REQUEST, RESTORE_CUT),
        (ACTIVATE, ACTIVATE_REQUEST, RESTORE_CUT),
        (ABORT, ABORT_REQUEST, ABORTED_RESTORE_CUT),
    ] {
        let decoded = request(&samples, op, file);
        let (Request::Import(step) | Request::Activate(step) | Request::Abort(step)) = decoded
        else {
            panic!("{file}: not import, activate or abort");
        };
        assert_eq!(step.cut_id.as_str(), restore_cut, "{file}: cutId");
        assert_eq!(
            step.source_cut_id.as_ref().map(|cut| cut.as_str()),
            Some(ARCHIVE_CUT),
            "{file}: sourceCutId is the archiving cut"
        );
        let step_refs = step.refs.as_slice();
        assert_eq!(step_refs.len(), 1, "{file}: one ref");
        assert_eq!(step_refs[0].r#ref, SESSION_REF, "{file}: ref");
        assert_eq!(step_refs[0].ref_kind, REF_KIND, "{file}: ref_kind");
        // Both restores name the same archived session.
        let refs = refs.get_or_insert_with(|| step.refs.clone());
        assert_eq!(&step.refs, refs, "{file}: the archived refs");
    }

    // Import reopens the archived stream for the archived session, whole.
    // The digest and end offset describe Broca's synthetic session, so only
    // the item's shape is checked.
    let import: ImportReply = typed(&samples, IMPORT_REPLY);
    assert_eq!(import.items.len(), 1, "{IMPORT_REPLY}: one item");
    assert_eq!(
        import.items[0].session_ref, SESSION_REF,
        "{IMPORT_REPLY}: sessionRef is the archived session"
    );
    assert!(import.items[0].dropped.is_none(), "{IMPORT_REPLY}: dropped");
}
