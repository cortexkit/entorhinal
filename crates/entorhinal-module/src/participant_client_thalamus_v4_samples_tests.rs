//! Pin Thalamus's recorded `agent-data/v1` moves that carry the head's
//! registered session name on every move step. The fixture README names the
//! real-host move tests that recorded the samples with loopback model
//! fixtures.
//!
//! Prefrontal registers Thalamus heads (OpenCode 2, Pi and Claude Code chats)
//! under their session name, not Thalamus's hashed ref. The recorded bodies
//! carry the name on every move step while the export and import `sessionRef`
//! stays the hashed stream name that Engram sees.
//! Each host folder pairs the five `*-request.json` bodies with the reply the
//! route answered:
//!
//! - every recorded request carries the registered name, and equals the
//!   request entorhinal plans from that binding, so the move driver sends the
//!   name unchanged;
//! - the prepare reply echoes the name in `ref`, so the reply's ref matches
//!   the planned ref exactly;
//! - the seal items built from the export replies carry the hashed
//!   `sessionRef` unchanged, never the name.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use crate::participant_client::{
    AgentRef, BusyReply, BusyState, ExportReply, ImportReply, Op, PrepareReply, Request,
};
use crate::participant_client_thalamus_samples_tests::{check_digest, replay, request_for_session};

/// The SHA-256 of the published `SHA256SUMS`. Pinning the list itself means a
/// changed sample fails even when its line in the list was edited to match.
const SUMS_SHA256: &str = "5156de8ec78fdc5877b1afa64031baf9b5150d33ee0b4af09d19cb6fa3c414f7";
// The published checksum list does not cover its README.
const README_SHA256: &str = "190d8c8983a0be53c935fedbe101ca040cb2babd8c29b2498bd6e48ce8e87a44";

/// The `cutId` every recorded v4 move runs under.
const CUT: &str = "3ca04221932c46e1bddce3c22c15ad97";

/// One recorded host: its folder, the ref kind Thalamus gives its sessions,
/// the session name registered for the moved head, and the conversation
/// format prepare reports.
struct Host {
    dir: &'static str,
    ref_kind: &'static str,
    session_name: &'static str,
    format: &'static str,
}

const OPENCODE: Host = Host {
    dir: "opencode2",
    ref_kind: "opencode2-session",
    session_name: "ses_move_across_folders",
    format: "opencode2/2.4.3/1",
};
const PI: Host = Host {
    dir: "pi",
    ref_kind: "pi-session",
    session_name: "send-started-pi",
    format: "pi/1.7.0/1",
};
const CLAUDE: Host = Host {
    dir: "claude-code",
    ref_kind: "claude-code-session",
    session_name: "cc-cross-folder",
    format: "claude-code/2.1.336/1",
};
const HOSTS: [Host; 3] = [OPENCODE, PI, CLAUDE];

/// Every recorded move step, each with a `*-request.json` body beside the
/// reply body.
const STEPS: [&str; 5] = ["busy-idle", "prepare", "export", "import", "activate"];

fn op_for(step: &str) -> Op {
    match step {
        "busy-idle" => Op::Busy,
        "prepare" => Op::Prepare,
        "export" => Op::Export,
        "import" => Op::Import,
        "activate" => Op::Activate,
        other => panic!("no recorded v4 step {other}"),
    }
}

fn samples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/thalamus-agent-data-moves-v4")
}

fn sample_name(host: &Host, step: &str, request: bool) -> String {
    let suffix = if request { "-request" } else { "" };
    format!("{}/{step}{suffix}.json", host.dir)
}

fn read_bytes(name: &str) -> Vec<u8> {
    std::fs::read(samples_dir().join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn read_json(name: &str) -> Value {
    serde_json::from_slice(&read_bytes(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn decode<T: serde::de::DeserializeOwned>(at: &str, value: &Value) -> T {
    serde_json::from_value(value.clone()).unwrap_or_else(|error| panic!("{at}: {error}"))
}

/// The recorded request body, decoded the way the driver decodes what it
/// receives, checked to survive the round trip unchanged.
fn recorded_request(at: &str, op: Op) -> Request {
    let wire = read_json(at);
    assert_eq!(wire["method"], op.method(), "{at}: method");
    let request = Request::decode(op.method(), &wire["params"])
        .unwrap_or_else(|error| panic!("{at}: request rejected: {error:?}"));
    assert_eq!(
        json!({"method": request.op().method(), "params": request.params()}),
        wire,
        "{at}: request changed on decode"
    );
    request
}

fn request_refs(request: &Request) -> &[AgentRef] {
    request
        .refs()
        .expect("every recorded v4 request carries refs")
        .as_slice()
}

#[test]
fn thalamus_v4_agent_data_samples_match_their_published_checksums() {
    let sums = read_bytes("SHA256SUMS");
    check_digest("SHA256SUMS", &sums, SUMS_SHA256);
    check_digest("README.md", &read_bytes("README.md"), README_SHA256);
    let mut listed = BTreeSet::new();
    for line in std::str::from_utf8(&sums).unwrap().lines() {
        let (sum, name) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("not a SHA256SUMS line: {line:?}"));
        check_digest(name, &read_bytes(name), sum);
        assert!(
            listed.insert(name.to_owned()),
            "duplicate checksum for {name}"
        );
    }

    // Account for every sample so a new file can't be checksummed but skipped
    // by the replay or name checks. The published list covers the JSON
    // bodies only, not the README.
    let expected: BTreeSet<String> = HOSTS
        .iter()
        .flat_map(|host| {
            STEPS.into_iter().flat_map(|step| {
                [
                    sample_name(host, step, true),
                    sample_name(host, step, false),
                ]
            })
        })
        .collect();
    assert_eq!(listed, expected, "the published file list changed");

    // The folder holds the published files, the README and list, and
    // entorhinal's own SOURCE.txt, and nothing else.
    let mut present = BTreeSet::new();
    for entry in std::fs::read_dir(samples_dir()).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if entry.file_type().unwrap().is_dir() {
            for file in std::fs::read_dir(entry.path()).unwrap() {
                let file = file.unwrap().file_name().into_string().unwrap();
                present.insert(format!("{name}/{file}"));
            }
        } else {
            present.insert(name);
        }
    }
    let mut expected_present = expected;
    expected_present.extend(["README.md", "SHA256SUMS", "SOURCE.txt"].map(String::from));
    assert_eq!(present, expected_present, "the folder holds other files");
}

/// The registered binding for the moved head: the session name Thalamus
/// filed the head under, which entorhinal plans the move refs from.
fn registered_session(host: &Host) -> AgentRef {
    AgentRef::new(host.ref_kind, host.session_name)
}

async fn check_host(host: &Host) {
    let session = registered_session(host);
    let mut replies = std::collections::BTreeMap::new();
    for step in STEPS {
        let op = op_for(step);
        // The recorded request is exactly what entorhinal plans from the
        // registered binding: the session name, not the hashed ref.
        let at = sample_name(host, step, true);
        let recorded = recorded_request(&at, op);
        let planned = request_for_session(&session, CUT, step);
        assert_eq!(
            json!({"method": recorded.op().method(), "params": recorded.params()}),
            json!({"method": planned.op().method(), "params": planned.params()}),
            "{at}: recorded request is not what entorhinal plans"
        );
        assert_eq!(
            request_refs(&recorded),
            std::slice::from_ref(&session),
            "{at}: request ref is not the registered session name"
        );
        if let Some(cut_id) = recorded.cut_id() {
            assert_eq!(cut_id.as_str(), CUT, "{at}: cut");
        }

        // The reply replays through the client unchanged, as in the v2/v3
        // pin tests: each file is the whole `{"result": ...}` envelope
        // the route sent.
        let at = sample_name(host, step, false);
        let published = read_json(&at);
        let decoded = replay(&at, &planned, Ok(read_bytes(&at)))
            .await
            .unwrap_or_else(|error| panic!("{at}: client rejected reply: {error:?}"));
        assert_eq!(
            decoded, published["result"],
            "{at}: reply changed on decode"
        );
        replies.insert(step, decoded);
    }

    // The settled source is idle before prepare runs.
    let at = sample_name(host, "busy-idle", false);
    let idle: BusyReply = decode(&at, &replies["busy-idle"]);
    assert_eq!(idle.refs.len(), 1, "{at}: one entry");
    assert_eq!(idle.refs[0].state, BusyState::Idle, "{at}: state");
    assert!(
        idle.refs[0].detail.is_none() && idle.refs[0].reason_code.is_none(),
        "{at}: idle carries nothing"
    );

    // Prepare echoes the registered name in `ref` while `sessionRef` stays
    // the hashed stream identifier Engram seals under.
    let at = sample_name(host, "prepare", false);
    let prepare: PrepareReply = decode(&at, &replies["prepare"]);
    assert_eq!(prepare.items.len(), 1, "{at}: one item");
    let item = &prepare.items[0];
    assert_eq!(item.ref_kind, host.ref_kind, "{at}: ref kind");
    assert_eq!(
        item.r#ref, session.r#ref,
        "{at}: reply ref matches the planned session name exactly"
    );
    assert_ne!(
        item.session_ref, session.r#ref,
        "{at}: sessionRef is not the session name"
    );
    assert!(item.frozen, "{at}: frozen");
    assert!(prepare.external.is_empty(), "{at}: no external copies");
    assert_eq!(item.stream, "reserved:thalamus-harness", "{at}: stream");
    assert_eq!(item.format, host.format, "{at}: format");

    // The seal items built from the export replies carry that hashed
    // `sessionRef` unchanged: export ends where prepare ends under the same
    // stream id, and the import lands the same sealed item.
    let at = sample_name(host, "export", false);
    let export: ExportReply = decode(&at, &replies["export"]);
    assert_eq!(export.items.len(), 1, "{at}: one item");
    assert_eq!(
        export.items[0].session_ref, item.session_ref,
        "{at}: sessionRef unchanged from prepare"
    );
    assert_eq!(
        export.items[0].end_offset, item.end_offset,
        "{at}: endOffset equals prepare's"
    );

    let at = sample_name(host, "import", false);
    let import: ImportReply = decode(&at, &replies["import"]);
    assert_eq!(import.items.len(), 1, "{at}: one item");
    let imported = &import.items[0];
    assert_eq!(
        (&imported.session_ref, imported.end_offset, &imported.digest),
        (&item.session_ref, item.end_offset, &item.digest),
        "{at}: import lands the sealed item"
    );
    assert!(imported.dropped.is_none(), "{at}: nothing dropped");

    let at = sample_name(host, "activate", false);
    assert_eq!(
        replies["activate"],
        json!({}),
        "{at}: activate answers nothing"
    );
}

#[tokio::test]
async fn thalamus_v4_agent_data_samples_opencode_move_keeps_the_registered_name() {
    check_host(&OPENCODE).await;
}

#[tokio::test]
async fn thalamus_v4_agent_data_samples_pi_move_keeps_the_registered_name() {
    check_host(&PI).await;
}

#[tokio::test]
async fn thalamus_v4_agent_data_samples_claude_code_move_keeps_the_registered_name() {
    check_host(&CLAUDE).await;
}
