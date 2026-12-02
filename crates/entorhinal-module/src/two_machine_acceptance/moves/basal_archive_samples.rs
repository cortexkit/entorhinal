//! Replay Basal's recorded `agent-data/v1` archive and restore exchanges
//! through the participant client.
//!
//! Basal (scheduled flows owned by an agent) recorded what its real
//! `agent-data` service answered while one agent was archived and restored,
//! under `cortexkit-role-agent-data` 0.4.2. A byte-exact copy lives in
//! `tests/fixtures/basal-agent-data-archive-v1/`, with its origin in
//! `SOURCE.txt` and Basal's description of every file in `README.md`. Each
//! file is a list of named `{request, reply | error}` exchanges, the same
//! shape as Basal's earlier move samples in `basal_samples`.
//!
//! Every exchange is sent through the client with the recorded params and
//! answered with the recorded reply or refusal, so a sample entorhinal would
//! reject or read differently fails naming its file and exchange. The other
//! tests check what the driver does with the parts an archive adds over a
//! move:
//! - `describe`'s `archive` and `formats` reach this computer's hub record;
//! - the release to an archive file answers `enforced: true`, and repeating
//!   it answers the same (the source records `enforced` per participant;
//!   `move_source`'s tests feed this reply through that path);
//! - each restore's `diverged` answers `at_cut`, so the receiver goes on to
//!   import, and `import`, `activate` and `abort` name the archiving cut as
//!   `sourceCutId`;
//! - a `prepare` carrying `sourceCutId` is refused `invalid_request`, which
//!   ends the attempt.
//!
//! `reinstall-while-archived.json` records Basal's own `flow.install` op
//! refusing to change an archived agent's flows. It is not an `agent-data`
//! exchange and entorhinal never sends or reads it, so it is only pinned by
//! checksum here, not replayed.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_data::errors::{
    allowed_refusals, driver_action_for, DriverAction, ErrorBody, RefusalCode,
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
    describe_participants, ClientError, CutRequest, DivergedReply, DivergedState, ImportReply,
    ParticipantClient, PrepareReply, Refusal, ReleaseReply, ReleaseTarget, Request,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "basal";
const DIR: &str = "tests/fixtures/basal-agent-data-archive-v1";
const REFUSALS: &str = "refusals.json";
const REINSTALL: &str = "reinstall-while-archived.json";
const RESTORE_ABORT: &str = "restore-abort.json";
const RESTORE_ELSEWHERE: &str = "restore-elsewhere.json";
const RESTORE_SAME: &str = "restore-same-computer.json";
const SOURCE: &str = "source-archive.json";
/// Every file `SHA256SUMS` lists, in its order. Unlike some other published
/// sets, Basal's list covers its README too.
const FILES: [&str; 7] = [
    "README.md",
    REFUSALS,
    REINSTALL,
    RESTORE_ABORT,
    RESTORE_ELSEWHERE,
    RESTORE_SAME,
    SOURCE,
];
// Pin the list itself so editing both a sample and its checksum still fails.
const SUMS_SHA256: &str = "2dd8e4b2218fb57f0ca3d274e97dd6c7257f48390cbea3f243c43cd6bcbc8105";

/// The `agent-data` files, each with the exchange names it records in order.
/// The reinstall file is Basal's own op wire and is left out on purpose.
const EXCHANGES: [(&str, &[&str]); 5] = [
    (
        SOURCE,
        &[
            "describe",
            "prepare",
            "export",
            "release-archive",
            "release-archive-repeat",
        ],
    ),
    (
        RESTORE_SAME,
        &["diverged-at-cut", "import", "activate-reopens"],
    ),
    (
        RESTORE_ELSEWHERE,
        &[
            "diverged-at-cut",
            "import",
            "activate-flows-wait-for-approval",
        ],
    ),
    (RESTORE_ABORT, &["import", "abort-after-import"]),
    (REFUSALS, &["prepare-with-source-cut-id"]),
];

/// The cut the agent was archived under and the archive file it went to, and
/// the cuts of the two restores, as Basal's README gives them.
const ARCHIVE_CUT: &str = "ffffffffffffffffffffffffffffffff";
const ARCHIVE: &str = "fedcba9876543210fedcba9876543210";
const RESTORE_CUT: &str = "abababababababababababababababab";
const ABORTED_RESTORE_CUT: &str = "acacacacacacacacacacacacacacacac";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sample {
    name: String,
    request: SampleRequest,
    reply: Option<Value>,
    error: Option<Value>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SampleRequest {
    method: String,
    params: Value,
}

type Samples = BTreeMap<&'static str, Vec<Sample>>;

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(DIR)
}

/// Checks every published file against its pinned checksum and returns the
/// `agent-data` files decoded. The reinstall file is checked but not decoded.
fn load_samples() -> Samples {
    let root = samples_dir();
    let read =
        |name: &str| std::fs::read(root.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    let sums = read("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        SUMS_SHA256,
        "SHA256SUMS differs from the published list"
    );
    // The folder holds the published files and list, and entorhinal's own
    // SOURCE.txt, and nothing else.
    let present: BTreeSet<String> = std::fs::read_dir(&root)
        .unwrap_or_else(|e| panic!("{DIR}: {e}"))
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let expected: BTreeSet<String> = FILES
        .into_iter()
        .chain(["SHA256SUMS", "SOURCE.txt"])
        .map(String::from)
        .collect();
    assert_eq!(present, expected, "{DIR} holds other files");
    let sums = std::str::from_utf8(&sums).expect("SHA256SUMS is UTF-8");
    assert_eq!(
        sums.lines().count(),
        FILES.len(),
        "SHA256SUMS: unexpected file count"
    );

    let mut samples = BTreeMap::new();
    for (name, line) in FILES.into_iter().zip(sums.lines()) {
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
        if EXCHANGES.iter().any(|(file, _)| *file == name) {
            let decoded: Vec<Sample> =
                serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
            samples.insert(name, decoded);
        }
    }
    for (file, names) in EXCHANGES {
        let recorded: Vec<&str> = samples[file].iter().map(|s| s.name.as_str()).collect();
        assert_eq!(recorded, names, "{file}: exchange names");
    }
    samples
}

fn sample<'a>(samples: &'a Samples, file: &str, name: &str) -> &'a Sample {
    samples[file]
        .iter()
        .find(|s| s.name == name)
        .unwrap_or_else(|| panic!("{file}[{name}]: missing"))
}

/// Decodes an exchange's successful `result` with the contract type the
/// client uses for that op, so the checks below read what the driver reads.
fn typed<T: DeserializeOwned>(samples: &Samples, file: &str, name: &str) -> T {
    let reply = sample(samples, file, name)
        .reply
        .as_ref()
        .unwrap_or_else(|| panic!("{file}[{name}]: no reply"));
    serde_json::from_value(reply["result"].clone())
        .unwrap_or_else(|e| panic!("{file}[{name}].reply.result: {e}"))
}

/// Decodes an exchange's request the way a participant would receive it.
fn request(samples: &Samples, file: &str, name: &str) -> Request {
    let sample = sample(samples, file, name);
    Request::decode(&sample.request.method, &sample.request.params)
        .unwrap_or_else(|e| panic!("{file}[{name}].request does not decode: {e:?}"))
}

/// Stands in for Basal's opened agent-data route: it checks the client sends
/// the recorded request, then answers it once with the recorded answer.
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

fn replied_participant(at: &str, sample: &Sample) -> Participant {
    let reply = sample
        .reply
        .as_ref()
        .unwrap_or_else(|| panic!("{at}: no reply"));
    sample_participant(at, sample, Ok(serde_json::to_vec(reply).unwrap())).0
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

/// The one recorded refusal: its op, code, and what the move driver must do.
fn expected_refusal(name: &str) -> Option<(&'static str, &'static str, DriverAction)> {
    match name {
        // A malformed request ends the attempt rather than asking for a retry.
        "prepare-with-source-cut-id" => Some((PREPARE, "invalid_request", DriverAction::Abort)),
        _ => None,
    }
}

async fn replay(file: &str, sample: &Sample) {
    let at = format!("{file}[{}]", sample.name);
    let method = &sample.request.method;
    let expected = expected_refusal(&sample.name);
    assert_eq!(
        expected.is_some(),
        file == REFUSALS,
        "{at}: a refusal outside {REFUSALS}, or a reply inside it"
    );
    let request = match Request::decode(method, &sample.request.params) {
        Ok(request) => {
            // The request decodes strictly with the contract and encodes back
            // to the recorded params; the transport checks the client sends
            // those.
            assert_eq!(
                request.params(),
                sample.request.params,
                "{at}.request re-encodes"
            );
            request
        }
        // The refused `prepare` carries `sourceCutId`, which the contract
        // allows only on import, activate and abort. Entorhinal's decoder
        // refuses it with the same code and reason Basal answered; the request
        // is still built from the recorded params so the client sends exactly
        // the call Basal refused.
        Err(refused)
            if expected.is_some_and(|(op, code, _)| (op, code) == (PREPARE, "invalid_request")) =>
        {
            assert_eq!(
                refused.code,
                RefusalCode::InvalidRequest,
                "{at}.request: entorhinal's own decode"
            );
            assert_eq!(
                Some(refused.message.as_str()),
                sample.error.as_ref().and_then(|e| e["message"].as_str()),
                "{at}.request: entorhinal refuses for Basal's reason"
            );
            let cut: CutRequest = serde_json::from_value(sample.request.params.clone())
                .unwrap_or_else(|e| panic!("{at}.request.params: {e}"));
            Request::Prepare(cut)
        }
        Err(e) => panic!("{at}.request ({method}) does not decode: {e:?}"),
    };

    let (answer, expected_error) = match (&sample.reply, &sample.error, expected) {
        (Some(reply), None, None) => {
            assert!(
                reply.as_object().is_some_and(|body| body.len() == 1),
                "{at}.reply is not a {{\"result\"}} body"
            );
            (Ok(serde_json::to_vec(reply).unwrap()), None)
        }
        (None, Some(error), Some((op, code, action))) => {
            assert_eq!(method, op, "{at}.request.method");
            let body: subc_protocol::ErrorBody =
                serde_json::from_value(error.clone()).unwrap_or_else(|e| panic!("{at}.error: {e}"));
            assert_eq!(body.code, code, "{at}.error.code");
            assert_eq!(serde_json::to_value(&body).unwrap(), *error, "{at}.error");
            // The contract's error body must read the frame too, including
            // any detail it prescribes for the code.
            let contract: ErrorBody =
                serde_json::from_value(error.clone()).unwrap_or_else(|e| panic!("{at}.error: {e}"));
            contract
                .typed_detail()
                .unwrap_or_else(|e| panic!("{at}.error.detail: {e}"));
            let expected = Refusal {
                code: body.code.clone(),
                detail: body.detail.clone(),
                message: Some(body.message.clone()),
            };
            (
                Err(service_call_error(subc_client_rs::CallError::Module(body))),
                Some((expected, action)),
            )
        }
        _ => panic!("{at}: expected exactly one of reply or error for this exchange"),
    };
    let (participant, transport) = sample_participant(&at, sample, answer);
    let decoded = send(&ParticipantClient::new(&participant), &request).await;
    assert!(
        transport.answer.lock().unwrap().is_none(),
        "{at}: the client did not send the request: {decoded:?}"
    );
    match expected_error {
        None => assert_eq!(
            decoded.unwrap_or_else(|e| panic!("{at}.reply: {e:?}")),
            sample.reply.as_ref().unwrap()["result"],
            "{at}.reply.result decodes and re-encodes unchanged"
        ),
        Some((expected, action)) => {
            let Err(ClientError::Refused(received)) = decoded else {
                panic!(
                    "{at}.error.code: expected an allowed refusal {expected:?}, got {decoded:?}"
                );
            };
            assert_eq!(received, expected, "{at}.error refusal");
            let op = request.op();
            let code = RefusalCode::from_code(&received.code);
            assert!(
                allowed_refusals(op).contains(&code),
                "{at}.error.code: {code} is not allowed for {}",
                op.method()
            );
            assert_eq!(
                driver_action_for(op, &code),
                action,
                "{at}.error.code: contract action"
            );
            assert_eq!(
                participant_action(op.method(), &received.code),
                Some(action),
                "{at}.error.code: driver action"
            );
        }
    }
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
async fn basal_agent_data_archive_samples_match_entorhinal_move_driver() {
    let samples = load_samples();
    for (file, _) in EXCHANGES {
        for exchange in &samples[file] {
            replay(file, exchange).await;
        }
    }
}

// Basal's reinstall refusal is its own `flow.install` op wire, sent by an
// agent's route to Basal, never by entorhinal. Entorhinal reads nothing from
// it, so the only claim here is that the published bytes are pinned: loading
// checks its checksum, and it stays out of the replayed exchanges.
#[test]
fn basal_agent_data_archive_samples_pin_the_reinstall_refusal_without_reading_it() {
    let samples = load_samples();
    assert!(FILES.contains(&REINSTALL), "{REINSTALL} is pinned");
    assert!(
        !samples.contains_key(REINSTALL),
        "{REINSTALL} is not an agent-data exchange"
    );
}

// The move driver advertises every participant's `describe` in this
// computer's `node.<box>` hub record, and other computers choose a receiver by
// the formats it writes and reads, and an archive by whether every participant
// says `archive: true`. Basal's declared formats must reach the record
// unchanged: a declaration beyond the record's limits would be dropped with a
// warning instead.
#[tokio::test(start_paused = true)]
async fn basal_agent_data_archive_samples_describe_archive_and_formats_reach_the_hub_record() {
    let samples = load_samples();
    let at = "source-archive.json[describe]";
    let described_sample = sample(&samples, SOURCE, "describe");
    assert_eq!(described_sample.request.method, DESCRIBE, "{at}");
    let participant = replied_participant(at, described_sample);
    let described = describe_participants(&[participant])
        .await
        .unwrap_or_else(|e| panic!("{at}: describe refused: {e:?}"));
    assert_eq!(described.len(), 1);
    let description = described[0].description.clone();
    assert!(description.archive, "{at}: archive is read as true");
    assert!(!description.optional, "{at}: Basal is required");
    assert!(!description.external, "{at}: external");
    assert_eq!(description.ref_kinds, ["agent"], "{at}: ref_kinds");
    let formats = description
        .formats
        .clone()
        .unwrap_or_else(|| panic!("{at}: formats are read"));
    assert_eq!(
        formats.writes,
        BTreeMap::from([("agent".to_owned(), "basal-flows/1".to_owned())]),
        "{at}: formats.writes"
    );
    assert_eq!(formats.reads, ["basal-flows/1"], "{at}: formats.reads");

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
            "formats": described_sample.reply.as_ref().unwrap()["result"]["formats"],
        }),
        "the node record's participant entry"
    );
    let read_back: crate::hub_moves::Participant = serde_json::from_value(record).unwrap();
    assert_eq!(read_back, advertised, "the entry reads back unchanged");
    assert!(read_back.formats.as_ref().is_some_and(|f| f.valid()));
}

// An archive saves the agent to a file held by no computer. Basal prepares
// and exports under the archiving cut, then answers the archive-form release
// `enforced: true`: it holds the agent's flows and refuses changes to them
// from then on. A repeat of the same release, as the driver sends after an
// unknown outcome, answers the same instead of a refusal.
#[test]
fn basal_agent_data_archive_samples_archive_release_names_the_archive_and_is_enforced() {
    let samples = load_samples();
    for (name, op) in [
        ("prepare", PREPARE),
        ("export", EXPORT),
        ("release-archive", RELEASE),
        ("release-archive-repeat", RELEASE),
    ] {
        assert_eq!(
            sample(&samples, SOURCE, name).request.method,
            op,
            "{SOURCE}[{name}]"
        );
    }
    let Request::Prepare(prepare) = request(&samples, SOURCE, "prepare") else {
        panic!("{SOURCE}[prepare]: not a prepare");
    };
    assert_eq!(
        prepare.cut_id.as_str(),
        ARCHIVE_CUT,
        "{SOURCE}[prepare]: cutId"
    );
    assert_eq!(
        prepare.source_cut_id, None,
        "{SOURCE}[prepare]: sourceCutId"
    );
    let Request::Export(export) = request(&samples, SOURCE, "export") else {
        panic!("{SOURCE}[export]: not an export");
    };
    assert_eq!(export.cut_id, prepare.cut_id, "{SOURCE}[export]: cutId");
    assert_eq!(export.refs, prepare.refs, "{SOURCE}[export]: refs");

    let first = request(&samples, SOURCE, "release-archive");
    let Request::Release(release) = &first else {
        panic!("{SOURCE}[release-archive]: not a release");
    };
    assert_eq!(
        release.cut_id, prepare.cut_id,
        "{SOURCE}[release-archive]: cutId"
    );
    assert_eq!(
        release.refs, prepare.refs,
        "{SOURCE}[release-archive]: refs"
    );
    let ReleaseTarget::Archive { archive } = &release.target else {
        panic!("{SOURCE}[release-archive]: release names no archive: {release:?}");
    };
    assert_eq!(
        archive.as_str(),
        ARCHIVE,
        "{SOURCE}[release-archive]: archive"
    );
    let reply: ReleaseReply = typed(&samples, SOURCE, "release-archive");
    assert!(reply.enforced, "{SOURCE}[release-archive]: enforced");

    assert_eq!(
        request(&samples, SOURCE, "release-archive-repeat").params(),
        first.params(),
        "{SOURCE}[release-archive-repeat]: the same release"
    );
    let repeat: ReleaseReply = typed(&samples, SOURCE, "release-archive-repeat");
    assert_eq!(
        repeat, reply,
        "{SOURCE}[release-archive-repeat]: the same reply"
    );
}

// A restore brings the archived agent back under the restore's own cut.
// `import`, `activate` and `abort` name the archiving cut as `sourceCutId`,
// because the archive's stream was sealed under it; `diverged` carries none,
// since the contract refuses it there. The receiver goes on to import only
// when every `diverged` entry is `at_cut`; an `advanced` or `unknown` entry
// aborts the restore as diverged. Basal answers `at_cut` both on the
// archiving computer, which kept a copy, and on one that never held the agent.
#[tokio::test(start_paused = true)]
async fn basal_agent_data_archive_samples_restore_is_at_cut_and_names_the_archive_cut() {
    let samples = load_samples();
    let Request::Release(archived) = request(&samples, SOURCE, "release-archive") else {
        panic!("{SOURCE}[release-archive]: not a release");
    };
    let prepared: PrepareReply = typed(&samples, SOURCE, "prepare");
    assert_eq!(prepared.items.len(), 1, "{SOURCE}[prepare]: one item");
    let prepared = &prepared.items[0];

    for (file, activate) in [
        (RESTORE_SAME, "activate-reopens"),
        (RESTORE_ELSEWHERE, "activate-flows-wait-for-approval"),
    ] {
        let at = format!("{file}[diverged-at-cut]");
        let diverged = sample(&samples, file, "diverged-at-cut");
        assert_eq!(diverged.request.method, DIVERGED, "{at}");
        let Request::Diverged(cut) = request(&samples, file, "diverged-at-cut") else {
            panic!("{at}: not a diverged");
        };
        assert_eq!(
            cut.cut_id.as_str(),
            RESTORE_CUT,
            "{at}: the restore's own cut"
        );
        assert_eq!(cut.refs, archived.refs, "{at}: the archived refs");
        assert_eq!(cut.source_cut_id, None, "{at}: sourceCutId");
        let reply: DivergedReply = ParticipantClient::new(&replied_participant(&at, diverged))
            .diverged(&cut)
            .await
            .unwrap_or_else(|e| panic!("{at}: {e:?}"));
        assert_eq!(reply.refs.len(), 1, "{at}: one entry");
        // `at_cut` is the one state the receiver treats as "no data past the
        // cut here", so it proceeds to import instead of aborting as diverged.
        assert_eq!(reply.refs[0].state, DivergedState::AtCut, "{at}: state");
        assert!(reply.refs[0].reason.is_none(), "{at}: reason");

        for (name, op) in [("import", IMPORT), (activate, ACTIVATE)] {
            let at = format!("{file}[{name}]");
            assert_eq!(sample(&samples, file, name).request.method, op, "{at}");
            let (Request::Import(step) | Request::Activate(step)) = request(&samples, file, name)
            else {
                panic!("{at}: not import or activate");
            };
            assert_eq!(step.cut_id, cut.cut_id, "{at}: cutId");
            assert_eq!(step.refs, archived.refs, "{at}: the archived refs");
            assert_eq!(
                step.source_cut_id.as_ref(),
                Some(&archived.cut_id),
                "{at}: sourceCutId is the archiving cut"
            );
        }
    }

    // The aborted restore ran under a cut of its own, distinct from the other
    // restore and from the archive.
    for (name, op) in [("import", IMPORT), ("abort-after-import", ABORT)] {
        let at = format!("{RESTORE_ABORT}[{name}]");
        assert_eq!(
            sample(&samples, RESTORE_ABORT, name).request.method,
            op,
            "{at}"
        );
        let (Request::Import(step) | Request::Abort(step)) = request(&samples, RESTORE_ABORT, name)
        else {
            panic!("{at}: not import or abort");
        };
        assert_eq!(step.cut_id.as_str(), ABORTED_RESTORE_CUT, "{at}: cutId");
        assert_eq!(step.refs, archived.refs, "{at}: the archived refs");
        assert_eq!(
            step.source_cut_id.as_ref(),
            Some(&archived.cut_id),
            "{at}: sourceCutId is the archiving cut"
        );
    }

    // Every import reopens the archived stream whole: the same session, end
    // and digest that prepare froze under the archiving cut.
    for file in [RESTORE_SAME, RESTORE_ELSEWHERE, RESTORE_ABORT] {
        let at = format!("{file}[import]");
        let import: ImportReply = typed(&samples, file, "import");
        assert_eq!(import.items.len(), 1, "{at}: one item");
        let item = &import.items[0];
        assert_eq!(item.session_ref, prepared.session_ref, "{at}: sessionRef");
        assert_eq!(item.end_offset, prepared.end_offset, "{at}: endOffset");
        assert_eq!(item.digest, prepared.digest, "{at}: digest");
        assert!(item.dropped.is_none(), "{at}: dropped");
    }
}
