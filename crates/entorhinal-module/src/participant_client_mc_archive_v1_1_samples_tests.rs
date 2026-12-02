//! Replay Magic Context's recorded `agent-data/v1` archive and restore samples
//! through the move driver's participant client.
//!
//! Magic Context (ck-mc) keeps an agent's session context. Its owner recorded
//! what its real participant handlers accepted and answered, under
//! `cortexkit-role-agent-data` 0.4.2 (the version `Cargo.lock` pins), while one
//! synthetic session was archived to a file and restored from it. A
//! byte-exact copy lives in `tests/fixtures/mc-agent-data-archive-v1.1/`, with
//! its origin in `SOURCE.txt` and ck-mc's description of every file in
//! `README.md`.
//!
//! Each file is one message: a request is `{method, params}`, a successful
//! reply is the bare `result` body, and a refusal is the ERROR frame's body.
//! ck-mc wrote every file as indented JSON with sorted keys, not in the member
//! order it sends on the wire, so a byte comparison would test ck-mc's
//! pretty-printer rather than the contract. Every check below therefore
//! compares decoded JSON values: a request decodes strictly and encodes back
//! to an equal value, and a reply sent through the client decodes to a value
//! equal to the recorded one. The checksums still pin the files byte for
//! byte, so the samples themselves cannot drift.
//!
//! The tests check:
//! - every request and reply decodes through the client unchanged;
//! - `describe`'s `archive` is read as true and its `formats` reach this
//!   computer's hub record without a warning, with both runners ready or just
//!   Broca; the main `describe` advertises every ref kind the requests use;
//! - the archive-form `release` names the archive file and answers
//!   `enforced: true`;
//! - the restore's `diverged` answers `at_cut`, so the receiver goes on to
//!   import, and `import`, `activate` and `abort` name the archiving cut as
//!   `sourceCutId`;
//! - each recorded refusal is one the contract allows for its op, and the
//!   driver takes the contract's action for it: `id_reused` on `import`,
//!   `invalid_state` on `abort` and `incompatible_version` on `import` all
//!   abort the move.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_data::errors::{
    allowed_refusals, driver_action_for, Detail, DriverAction, ErrorBody, RefusalCode,
};
use cortexkit_role_agent_data::ops::{ABORT, ACTIVATE, DESCRIBE, DIVERGED, IMPORT, RELEASE};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{service_call_error, LogTransport, TransportError};
use crate::move_driver::{advertised_participant, participant_action, InvalidFormats};
use crate::participant_client::{
    describe_participants, ClientError, DescribeReply, DivergedReply, DivergedState, ImportReply,
    ParticipantClient, Refusal, ReleaseReply, ReleaseTarget, Request, Step,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "magic-context";
const DIR: &str = "tests/fixtures/mc-agent-data-archive-v1.1";
const README: &str = "README.md";
// Pin the list itself so editing both a sample and its checksum still fails.
const SUMS_SHA256: &str = "8f92839519186fb169c73c538b8c6450dd314d0cc25cd5c7614580f506ceff20";

const DESCRIBE_STEM: &str = "service-describe-formats";
const BROCA_ONLY_DESCRIBE_STEM: &str = "service-describe-formats-broca-only";
const RELEASE_STEM: &str = "archive-release";
const DIVERGED_STEM: &str = "restore-diverged";
const IMPORT_STEM: &str = "restore-import";
const ACTIVATE_STEM: &str = "restore-activate";
const ABORT_STEM: &str = "restore-abort";
const ID_REUSED_STEM: &str = "restore-import-id-reused";
const ABORT_AFTER_ACTIVATE_STEM: &str = "restore-abort-after-activate";
const INCOMPATIBLE_STEM: &str = "restore-import-incompatible-version";

/// Every successful exchange: `<stem>-request.json` answered by
/// `<stem>-reply.json`, with the op the README names for it.
const EXCHANGES: [(&str, &str); 7] = [
    (DESCRIBE_STEM, DESCRIBE),
    (BROCA_ONLY_DESCRIBE_STEM, DESCRIBE),
    (RELEASE_STEM, RELEASE),
    (DIVERGED_STEM, DIVERGED),
    (IMPORT_STEM, IMPORT),
    (ACTIVATE_STEM, ACTIVATE),
    (ABORT_STEM, ABORT),
];

/// One recorded refusal: `<stem>-request.json` answered by
/// `<stem>-refusal.json`, and what entorhinal's driver must do with it.
struct RefusalSample {
    stem: &'static str,
    op: &'static str,
    code: &'static str,
    /// The action the contract's table gives this op and code, which the
    /// driver must take too.
    action: DriverAction,
}

const REFUSALS: [RefusalSample; 3] = [
    // A repeated `import` under the same restore cut but naming another
    // archive: the participant already answered that cut, so the move ends.
    RefusalSample {
        stem: ID_REUSED_STEM,
        op: IMPORT,
        code: "id_reused",
        action: DriverAction::Abort,
    },
    // `abort` after `activate`: an install once begun is finished, never
    // undone, so the abort itself is refused and not retried.
    RefusalSample {
        stem: ABORT_AFTER_ACTIVATE_STEM,
        op: ABORT,
        code: "invalid_state",
        action: DriverAction::Abort,
    },
    // An archive read at a store version this build cannot install: no retry
    // can change that, so the restore ends.
    RefusalSample {
        stem: INCOMPATIBLE_STEM,
        op: IMPORT,
        code: "incompatible_version",
        action: DriverAction::Abort,
    },
];

/// The cut the agent was archived under, the archive file it went to, the
/// cut of the restore that imported and activated it, and the cut of the
/// restore that was aborted, as the recorded requests name them.
const ARCHIVE_CUT: &str = "7f3a9c2e5b8d41f6a0c3e9b7d2f84a15";
const ARCHIVE: &str = "112233445566778899aabbccddeeff00";
const RESTORE_CUT: &str = "a1b2c3d4e5f60718293a4b5c6d7e8f90";
const ABORTED_RESTORE_CUT: &str = "b2c3d4e5f60718293a4b5c6d7e8f90a1";
const SESSION_REF: &str = "sample-head";
const SESSION_REF_KIND: &str = "pi-session";
const BROCA_REF_KIND: &str = "broca-session";
const MAIN_REF_KINDS: [&str; 4] = [
    BROCA_REF_KIND,
    "opencode2-session",
    SESSION_REF_KIND,
    "claude-code-session",
];
const WRITES: &str = "mc-agent-data-session/1+context.db/113";

fn request_file(stem: &str) -> String {
    format!("{stem}-request.json")
}

fn reply_file(stem: &str) -> String {
    format!("{stem}-reply.json")
}

fn refusal_file(stem: &str) -> String {
    format!("{stem}-refusal.json")
}

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(DIR)
}

/// Checks the folder against the pinned checksum list and returns every
/// JSON sample by file name. Every listed JSON file must belong to one of the
/// tables above, so a sample added to the set without a test fails here.
fn load_samples() -> BTreeMap<String, Value> {
    let root = samples_dir();
    let read =
        |name: &str| std::fs::read(root.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    let sums = read("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        SUMS_SHA256,
        "SHA256SUMS differs from the published list"
    );
    let sums = String::from_utf8(sums).expect("SHA256SUMS is UTF-8");
    let mut listed = BTreeSet::new();
    for line in sums.lines() {
        let (hash, name) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("SHA256SUMS: invalid line {line:?}"));
        assert_eq!(
            format!("{:x}", Sha256::digest(read(name))),
            hash,
            "{name} differs from the published bytes"
        );
        listed.insert(name.to_owned());
    }

    // The folder holds the published files, the list, and entorhinal's own
    // SOURCE.txt, and nothing else.
    let present: BTreeSet<String> = std::fs::read_dir(&root)
        .unwrap_or_else(|e| panic!("{DIR}: {e}"))
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let mut expected = listed.clone();
    expected.extend(["SHA256SUMS".to_owned(), "SOURCE.txt".to_owned()]);
    assert_eq!(present, expected, "{DIR} holds other files");

    let mut tabled = BTreeSet::from([README.to_owned()]);
    for (stem, _) in EXCHANGES {
        tabled.extend([request_file(stem), reply_file(stem)]);
    }
    for sample in &REFUSALS {
        tabled.extend([request_file(sample.stem), refusal_file(sample.stem)]);
    }
    assert_eq!(tabled, listed, "every published sample is tested");

    listed
        .into_iter()
        .filter(|name| name != README)
        .map(|name| {
            let value = serde_json::from_slice(&read(&name))
                .unwrap_or_else(|e| panic!("{name}: not JSON: {e}"));
            (name, value)
        })
        .collect()
}

/// Decodes a recorded request strictly with the contract's own request
/// types, which refuse unknown members, and checks entorhinal encodes it back
/// to an equal value. Returns the decoded request and the recorded params,
/// which the transport below requires the client to send.
fn request(samples: &BTreeMap<String, Value>, stem: &str, op: &str) -> (Request, Value) {
    let name = request_file(stem);
    let body = &samples[&name];
    let members: BTreeSet<&str> = body
        .as_object()
        .unwrap_or_else(|| panic!("{name}: a request is an object"))
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        members,
        BTreeSet::from(["method", "params"]),
        "{name}: a request is exactly method and params"
    );
    assert_eq!(body["method"], op, "{name}: the README names another op");
    let params = body["params"].clone();
    let request = Request::decode(op, &params)
        .unwrap_or_else(|e| panic!("{name}: the contract decoder refuses it: {e:?}"));
    assert_eq!(request.op().method(), op, "{name}: decodes as another op");
    assert_eq!(
        request.params(),
        params,
        "{name}: entorhinal encodes this request differently"
    );
    (request, params)
}

/// Decodes a recorded reply with the contract type the client uses for that
/// op, so the checks below read what the driver reads.
fn typed<T: DeserializeOwned>(samples: &BTreeMap<String, Value>, stem: &str) -> T {
    let name = reply_file(stem);
    serde_json::from_value(samples[&name].clone()).unwrap_or_else(|e| panic!("{name}: {e}"))
}

/// Stands in for ck-mc's opened agent-data route: it checks the client sends
/// the recorded op and params, then answers once with the recorded message.
struct SampleTransport {
    at: String,
    method: String,
    params: Value,
    answer: Mutex<Option<Result<Vec<u8>, TransportError>>>,
}

#[async_trait]
impl LogTransport for SampleTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        assert_eq!(
            method, self.method,
            "{}: the client sent another op",
            self.at
        );
        // Compared as JSON values: the recorded params have sorted keys, not
        // the member order the client sends.
        assert_eq!(
            params, self.params,
            "{}: the client's params differ from the recorded request",
            self.at
        );
        self.answer
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("{}: the client sent the request twice", self.at))
    }
}

/// A participant whose route answers `request`'s op and `params` once with
/// `answer`.
fn sample_participant(
    at: &str,
    request: &Request,
    params: Value,
    answer: Result<Vec<u8>, TransportError>,
) -> (Participant, Arc<SampleTransport>) {
    let transport = Arc::new(SampleTransport {
        at: at.to_owned(),
        method: request.op().method().to_owned(),
        params,
        answer: Mutex::new(Some(answer)),
    });
    let participant = Participant {
        module_id: MODULE.into(),
        transport: transport.clone(),
    };
    (participant, transport)
}

/// A recorded successful reply as the route carries it: the bare body ck-mc
/// recorded, wrapped in the `{"result": ...}` envelope the client decodes
/// strictly.
fn reply_answer(samples: &BTreeMap<String, Value>, stem: &str) -> Result<Vec<u8>, TransportError> {
    let body = json!({ "result": samples[&reply_file(stem)] });
    Ok(serde_json::to_vec(&body).unwrap())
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

/// The receiver's decision on a `diverged` reply, the same condition
/// `move_receiver` applies before import: any `advanced` or `unknown` entry
/// means this computer has data past the cut, so the restore aborts as
/// diverged; when every entry is `at_cut` it goes on to import.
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

#[tokio::test(start_paused = true)]
async fn mc_archive_samples_replies_decode_through_the_client_unchanged() {
    let samples = load_samples();
    let mut failures = Vec::new();
    for (stem, op) in EXCHANGES {
        let (request, params) = request(&samples, stem, op);
        let (participant, transport) =
            sample_participant(stem, &request, params, reply_answer(&samples, stem));
        let decoded = send(&ParticipantClient::new(&participant), &request).await;
        assert!(
            transport.answer.lock().unwrap().is_none(),
            "{stem}: the client did not send the request: {decoded:?}"
        );
        let name = reply_file(stem);
        let recorded = &samples[&name];
        match decoded {
            Ok(decoded) if &decoded == recorded => {}
            Ok(decoded) => failures.push(format!("{name}: decode changes {recorded} to {decoded}")),
            Err(error) => failures.push(format!("{name}: the client rejects the reply: {error:?}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// The move driver advertises every participant's `describe` in this
// computer's `node.<box>` hub record, and other computers choose a receiver by
// the formats it writes and reads. ck-mc's declared formats must reach the
// record unchanged: a declaration beyond the record's limits would be dropped
// with a warning instead. The record's participant entry has no `archive`
// field, so `archive` is checked on the decoded `describe` reply.
async fn assert_describe_advertised(samples: &BTreeMap<String, Value>, stem: &str, kinds: &[&str]) {
    let (request, params) = request(samples, stem, DESCRIBE);
    let (participant, _) = sample_participant(stem, &request, params, reply_answer(samples, stem));
    let described = describe_participants(&[participant])
        .await
        .unwrap_or_else(|e| panic!("{stem}: describe refused: {e:?}"));
    assert_eq!(described.len(), 1, "{stem}: one participant");
    let description = described[0].description.clone();
    assert!(description.archive, "{stem}: archive is read as true");
    assert!(!description.optional, "{stem}: ck-mc is required");
    assert!(!description.external, "{stem}: external");
    assert_eq!(description.ref_kinds, kinds, "{stem}: ref_kinds");
    let formats = description
        .formats
        .as_ref()
        .unwrap_or_else(|| panic!("{stem}: formats are read"));
    assert_eq!(
        formats.writes,
        kinds
            .iter()
            .map(|&kind| (kind.to_owned(), WRITES.to_owned()))
            .collect::<BTreeMap<_, _>>(),
        "{stem}: formats.writes"
    );
    assert_eq!(formats.reads, [WRITES], "{stem}: formats.reads");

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
    assert!(!logs.contains("WARN"), "{stem}: unexpected warning: {logs}");
    // The driver remembers every declaration it dropped; an empty map is the
    // proof that does not depend on which subscriber saw the log line.
    assert!(
        invalid.is_empty(),
        "{stem}: the declared formats are within limits"
    );
    let record = serde_json::to_value(&advertised).unwrap();
    // The hub entry sorts ref kinds; the describe reply preserves runner order.
    let mut hub_kinds = kinds.to_vec();
    hub_kinds.sort_unstable();
    assert_eq!(
        record,
        json!({
            "module": MODULE,
            "ref_kinds": hub_kinds,
            "optional": false,
            "formats": samples[&reply_file(stem)]["formats"],
        }),
        "{stem}: the node record's participant entry"
    );
    let read_back: crate::hub_moves::Participant = serde_json::from_value(record).unwrap();
    assert_eq!(
        read_back, advertised,
        "{stem}: the entry reads back unchanged"
    );
    assert!(
        read_back.formats.as_ref().is_some_and(|f| f.valid()),
        "{stem}: the hub formats are valid"
    );
}

#[tokio::test(start_paused = true)]
async fn mc_archive_samples_describe_archive_and_formats_reach_the_hub_record() {
    assert_describe_advertised(&load_samples(), DESCRIBE_STEM, &MAIN_REF_KINDS).await;
}

#[tokio::test(start_paused = true)]
async fn mc_archive_samples_broca_only_describe_publishes_only_broca_formats() {
    assert_describe_advertised(&load_samples(), BROCA_ONLY_DESCRIBE_STEM, &[BROCA_REF_KIND]).await;
}

// Replay uses requests from the setup with both runners ready. Its describe
// must advertise the ref kinds those requests use, even on refused calls.
#[test]
fn mc_archive_samples_main_describe_covers_every_request_ref_kind() {
    let samples = load_samples();
    let described: DescribeReply = typed(&samples, DESCRIBE_STEM);
    let formats = described.formats.expect("main describe has formats");
    for (stem, op) in EXCHANGES
        .into_iter()
        .chain(REFUSALS.iter().map(|s| (s.stem, s.op)))
    {
        let (request, _) = request(&samples, stem, op);
        let refs = match &request {
            Request::Describe(_) => continue,
            Request::Busy(busy) => &busy.refs,
            Request::Status(cut)
            | Request::Prepare(cut)
            | Request::Export(cut)
            | Request::Diverged(cut)
            | Request::Import(cut)
            | Request::Activate(cut)
            | Request::Abort(cut) => &cut.refs,
            Request::Release(release) => &release.refs,
        };
        for r in refs.as_slice() {
            assert!(
                described.ref_kinds.contains(&r.ref_kind),
                "{stem}: main describe does not declare {} in ref_kinds",
                r.ref_kind
            );
            assert!(
                formats.writes.contains_key(&r.ref_kind),
                "{stem}: main describe does not declare {} in formats.writes",
                r.ref_kind
            );
        }
    }
}

// ck-mc's format names carry `+`, `/` and `.`, which no other recorded
// participant's do. The node record's token rule must accept each of them on
// its own, in a ref kind as well as a format, or a later ck-mc format built
// from them would be dropped from the record. A space is outside the rule,
// which shows the check can fail.
#[test]
fn mc_archive_samples_format_token_rule_accepts_plus_slash_and_dot() {
    let formats = |token: &str| crate::hub_moves::Formats {
        writes: BTreeMap::from([(token.to_owned(), token.to_owned())]),
        reads: vec![token.to_owned()],
    };
    for punctuation in ['+', '/', '.'] {
        assert!(
            WRITES.contains(punctuation),
            "the recorded format uses {punctuation:?}"
        );
        let token = format!("mc{punctuation}session");
        assert!(formats(&token).valid(), "{token:?} is a valid token");
    }
    assert!(formats(WRITES).valid(), "{WRITES:?} is a valid token");
    assert!(
        !formats("mc session").valid(),
        "a space is outside the token rule"
    );
}

// An archive saves the agent to a file held by no computer. ck-mc answers the
// archive-form release `enforced: true`: the sessions stay here hidden and
// later use is refused, naming the archive.
#[test]
fn mc_archive_samples_archive_release_names_the_archive_and_is_enforced() {
    let samples = load_samples();
    let (Request::Release(release), _) = request(&samples, RELEASE_STEM, RELEASE) else {
        panic!("{RELEASE_STEM}: not a release");
    };
    assert_eq!(
        release.cut_id.as_str(),
        ARCHIVE_CUT,
        "{RELEASE_STEM}: cutId"
    );
    let ReleaseTarget::Archive { archive } = &release.target else {
        panic!("{RELEASE_STEM}: release names no archive: {release:?}");
    };
    assert_eq!(archive.as_str(), ARCHIVE, "{RELEASE_STEM}: archive");
    let refs = release.refs.as_slice();
    assert_eq!(refs.len(), 1, "{RELEASE_STEM}: one ref");
    assert_eq!(refs[0].r#ref, SESSION_REF, "{RELEASE_STEM}: ref");
    assert_eq!(
        refs[0].ref_kind, SESSION_REF_KIND,
        "{RELEASE_STEM}: ref_kind"
    );
    let reply: ReleaseReply = typed(&samples, RELEASE_STEM);
    assert!(reply.enforced, "{RELEASE_STEM}: enforced");
}

// A restore asks `diverged` before importing, and `diverged` carries no
// `sourceCutId`: the contract refuses it there. ck-mc answers `at_cut` on the
// computer that wrote the archive, because its hidden copy is still at the
// archiving cut, which lets the receiver import instead of aborting as
// diverged.
#[tokio::test(start_paused = true)]
async fn mc_archive_samples_restore_diverged_is_at_cut_so_the_receiver_imports() {
    let samples = load_samples();
    let (Request::Release(archived), _) = request(&samples, RELEASE_STEM, RELEASE) else {
        panic!("{RELEASE_STEM}: not a release");
    };
    let (request, params) = request(&samples, DIVERGED_STEM, DIVERGED);
    let Request::Diverged(cut) = &request else {
        panic!("{DIVERGED_STEM}: not a diverged");
    };
    assert_eq!(cut.cut_id.as_str(), RESTORE_CUT, "{DIVERGED_STEM}: cutId");
    assert_ne!(cut.cut_id, archived.cut_id, "the restore has its own cut");
    assert_eq!(
        cut.refs, archived.refs,
        "{DIVERGED_STEM}: the archived refs"
    );
    assert_eq!(cut.source_cut_id, None, "{DIVERGED_STEM}: sourceCutId");

    let (participant, _) = sample_participant(
        DIVERGED_STEM,
        &request,
        params,
        reply_answer(&samples, DIVERGED_STEM),
    );
    let reply: DivergedReply = ParticipantClient::new(&participant)
        .diverged(cut)
        .await
        .unwrap_or_else(|e| panic!("{DIVERGED_STEM}: {e:?}"));
    assert_eq!(reply.refs.len(), 1, "{DIVERGED_STEM}: one entry");
    assert_eq!(
        reply.refs[0].state,
        DivergedState::AtCut,
        "{DIVERGED_STEM}: state"
    );
    assert!(reply.refs[0].reason.is_none(), "{DIVERGED_STEM}: reason");
    assert!(
        !receiver_aborts_as_diverged(&reply),
        "{DIVERGED_STEM}: the receiver goes on to import"
    );
}

// A restore brings the archived agent back under the restore's own cut.
// `import`, `activate` and `abort` name the archiving cut as `sourceCutId`,
// because the archive file was sealed under it. ck-mc recorded the import and
// activate under one restore and the abort under another, on a computer that
// never held the agent, so each step is checked against its own restore cut.
#[test]
fn mc_archive_samples_restore_steps_name_the_archive_cut() {
    let samples = load_samples();
    let (Request::Release(archived), _) = request(&samples, RELEASE_STEM, RELEASE) else {
        panic!("{RELEASE_STEM}: not a release");
    };
    for (stem, op, restore_cut) in [
        (IMPORT_STEM, IMPORT, RESTORE_CUT),
        (ACTIVATE_STEM, ACTIVATE, RESTORE_CUT),
        (ABORT_STEM, ABORT, ABORTED_RESTORE_CUT),
    ] {
        let (Request::Import(step) | Request::Activate(step) | Request::Abort(step), _) =
            request(&samples, stem, op)
        else {
            panic!("{stem}: not import, activate or abort");
        };
        assert_eq!(step.cut_id.as_str(), restore_cut, "{stem}: cutId");
        assert_eq!(
            step.source_cut_id.as_ref(),
            Some(&archived.cut_id),
            "{stem}: sourceCutId is the archiving cut"
        );
        assert_eq!(step.refs, archived.refs, "{stem}: the archived refs");
    }

    // Import stages the file's snapshot for the archived session, whole. The
    // digest and end offset describe ck-mc's synthetic session, so only the
    // item's shape is checked.
    let import: ImportReply = typed(&samples, IMPORT_STEM);
    assert_eq!(import.items.len(), 1, "{IMPORT_STEM}: one item");
    assert!(import.items[0].dropped.is_none(), "{IMPORT_STEM}: dropped");
}

/// A recorded refusal as the route reports it: the ERROR frame's body read as
/// the SDK's module error, which must read back unchanged so no member of it
/// is ignored.
fn refusal_answer(name: &str, published: &Value) -> Result<Vec<u8>, TransportError> {
    let body: subc_protocol::ErrorBody = serde_json::from_value(published.clone())
        .unwrap_or_else(|e| panic!("{name}: not an error body: {e}"));
    assert_eq!(
        &serde_json::to_value(&body).unwrap(),
        published,
        "{name}: members other than code, message and detail"
    );
    Err(service_call_error(subc_client_rs::CallError::Module(body)))
}

// Every refusal must reach the driver as a refusal the contract allows on
// that op (anything else is a contract violation the driver handles
// differently), with the code, detail and message intact, and the driver must
// take the action the contract's table gives that op and code.
#[tokio::test(start_paused = true)]
async fn mc_archive_samples_refusals_reach_the_contract_driver_action() {
    let samples = load_samples();
    let mut failures = Vec::new();
    for sample in &REFUSALS {
        let name = refusal_file(sample.stem);
        let published = &samples[&name];
        let (request, params) = request(&samples, sample.stem, sample.op);
        let body: ErrorBody = serde_json::from_value(published.clone())
            .unwrap_or_else(|e| panic!("{name}: the contract refuses the body: {e}"));
        let code = RefusalCode::from_code(sample.code);
        if body.code != code {
            failures.push(format!(
                "{name}: code {} where the README says {code}",
                body.code
            ));
        }
        // The contract's typed details decode strictly; a body that breaks
        // one is a contract defect even though the driver keeps detail opaque.
        if let Err(error) = body.typed_detail() {
            failures.push(format!("{name}: detail does not decode: {error}"));
        }

        let expected = Refusal {
            code: sample.code.into(),
            detail: published.get("detail").cloned(),
            message: published["message"].as_str().map(String::from),
        };
        let (participant, _) =
            sample_participant(&name, &request, params, refusal_answer(&name, published));
        let received = match send(&ParticipantClient::new(&participant), &request).await {
            Err(ClientError::Refused(refusal)) if refusal == expected => refusal,
            Err(ClientError::ContractViolation { op, code, .. }) => {
                failures.push(format!(
                    "{name}: entorhinal treats {code} as a contract violation of {op}"
                ));
                continue;
            }
            other => {
                failures.push(format!(
                    "{name}: expected the refusal {expected:?}, the client returned {other:?}"
                ));
                continue;
            }
        };

        // The driver picks its action from the op it sent and the code it
        // received, so take both from the call, not from the table.
        let op = request.op();
        let received_code = RefusalCode::from_code(&received.code);
        if !allowed_refusals(op).contains(&received_code) {
            failures.push(format!(
                "{name}: {received_code} is not allowed on {}",
                op.method()
            ));
        }
        let contract = driver_action_for(op, &received_code);
        if contract != sample.action {
            failures.push(format!(
                "{name}: the contract gives {contract:?} for {received_code} on {}, expected {:?}",
                op.method(),
                sample.action
            ));
        }
        let driver = participant_action(op.method(), &received.code);
        if driver != Some(sample.action) {
            failures.push(format!(
                "{name}: the driver takes {driver:?} for {received_code} on {}, expected {:?}",
                op.method(),
                sample.action
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// What each refusal names, read with the contract's typed details: the
// repeated import differs from the accepted one only in its `sourceCutId`;
// the refused abort names the step the restore already reached; and the
// incompatible snapshot names a version outside what ck-mc's `describe`
// says it reads, and requires the one it writes.
#[test]
fn mc_archive_samples_refusal_details_name_the_recorded_cause() {
    let samples = load_samples();
    let detail = |stem: &str| {
        let name = refusal_file(stem);
        let body: ErrorBody = serde_json::from_value(samples[&name].clone())
            .unwrap_or_else(|e| panic!("{name}: the contract refuses the body: {e}"));
        body.typed_detail()
            .unwrap_or_else(|e| panic!("{name}: detail does not decode: {e}"))
    };

    let (Request::Import(accepted), _) = request(&samples, IMPORT_STEM, IMPORT) else {
        panic!("{IMPORT_STEM}: not an import");
    };
    let (Request::Import(repeated), _) = request(&samples, ID_REUSED_STEM, IMPORT) else {
        panic!("{ID_REUSED_STEM}: not an import");
    };
    assert_eq!(repeated.cut_id, accepted.cut_id, "{ID_REUSED_STEM}: cutId");
    assert_eq!(repeated.refs, accepted.refs, "{ID_REUSED_STEM}: refs");
    assert!(
        repeated.source_cut_id.is_some() && repeated.source_cut_id != accepted.source_cut_id,
        "{ID_REUSED_STEM}: another sourceCutId"
    );
    assert_eq!(detail(ID_REUSED_STEM), None, "{ID_REUSED_STEM}: no detail");
    assert!(
        samples[&refusal_file(ID_REUSED_STEM)]
            .get("detail")
            .is_none(),
        "{ID_REUSED_STEM}: no detail member"
    );

    let (Request::Abort(abort), _) = request(&samples, ABORT_AFTER_ACTIVATE_STEM, ABORT) else {
        panic!("{ABORT_AFTER_ACTIVATE_STEM}: not an abort");
    };
    let (Request::Activate(activated), _) = request(&samples, ACTIVATE_STEM, ACTIVATE) else {
        panic!("{ACTIVATE_STEM}: not an activate");
    };
    assert_eq!(
        (&abort.cut_id, &abort.refs, &abort.source_cut_id),
        (&activated.cut_id, &activated.refs, &activated.source_cut_id),
        "{ABORT_AFTER_ACTIVATE_STEM}: aborts the activated restore"
    );
    let Some(Detail::InvalidState(state)) = detail(ABORT_AFTER_ACTIVATE_STEM) else {
        panic!("{ABORT_AFTER_ACTIVATE_STEM}: not an invalid_state detail");
    };
    assert_eq!(
        state.step,
        Step::Activated,
        "{ABORT_AFTER_ACTIVATE_STEM}: step"
    );
    assert!(state.refs.is_none(), "{ABORT_AFTER_ACTIVATE_STEM}: refs");

    let (Request::Import(incompatible), _) = request(&samples, INCOMPATIBLE_STEM, IMPORT) else {
        panic!("{INCOMPATIBLE_STEM}: not an import");
    };
    assert_eq!(
        incompatible.source_cut_id.as_ref().map(|cut| cut.as_str()),
        Some(ARCHIVE_CUT),
        "{INCOMPATIBLE_STEM}: sourceCutId"
    );
    let Some(Detail::IncompatibleVersion(version)) = detail(INCOMPATIBLE_STEM) else {
        panic!("{INCOMPATIBLE_STEM}: not an incompatible_version detail");
    };
    let described = &samples[&reply_file(DESCRIBE_STEM)]["formats"];
    assert_eq!(version.required, WRITES, "{INCOMPATIBLE_STEM}: required");
    assert_eq!(
        described["writes"][SESSION_REF_KIND], version.required,
        "{INCOMPATIBLE_STEM}: requires the format describe writes"
    );
    let reads = described["reads"].as_array().expect("formats.reads");
    assert!(
        !reads.contains(&json!(version.found)),
        "{INCOMPATIBLE_STEM}: found {} is one describe says it reads",
        version.found
    );
}
