//! Replay Broca's recorded `agent-data/v1` move and archive of a session with
//! sealed history, including refusals when the move does not carry every part.

use std::path::Path;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use async_trait::async_trait;
use cortexkit_role_agent_data::errors::{
    allowed_refusals, driver_action_for, DriverAction, RefusalCode,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{service_call_error, LogTransport, TransportError};
use crate::move_driver::{advertised_participant, participant_action, InvalidFormats};
use crate::participant_client::{
    describe_participants, ClientError, CutRequest, DescribedParticipant, Op, ParticipantClient,
    PrepareReply, ReleaseRequest, ReleaseTarget, Request,
};
use crate::participant_discovery::Participant;

const MODULE: &str = "broca";
const DIR: &str = "tests/fixtures/broca-move-with-parts-v1";
const SUMS_SHA256: &str = "54b3f768a1408aa17b4616e8bae3cf207464555641e8d5f303ce2f00f557ba96";
const README_SHA256: &str = "c382789a023d3034cdce0662c5654adaeae67e00f71ac1f7758521de58e7db68";
const DESCRIBE: &str = "01-describe";
const WRITE_FORMAT: &str = "broca/record-fields-v8";

fn read(name: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(DIR).join(name);
    std::fs::read(path).unwrap_or_else(|e| panic!("{name}: {e}"))
}

#[test]
fn broca_move_with_parts_samples_match_published_bytes() {
    let sums = read("SHA256SUMS");
    assert_eq!(format!("{:x}", Sha256::digest(&sums)), SUMS_SHA256);
    let sums = std::str::from_utf8(&sums).unwrap();
    assert_eq!(
        sums.lines().count(),
        22,
        "each step has a request and reply"
    );
    for line in sums.lines() {
        let (hash, file) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("SHA256SUMS: invalid line {line:?}"));
        assert_eq!(
            format!("{:x}", Sha256::digest(read(file))),
            hash,
            "{file} differs from the published bytes"
        );
    }
    // Broca's manifest covers the wire exchanges but not the README.
    assert_eq!(
        format!("{:x}", Sha256::digest(read("README.md"))),
        README_SHA256
    );
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedRequest {
    method: String,
    params: Value,
}

/// Stands in for Broca's opened participant route for one recorded exchange.
struct Sample {
    step: &'static str,
    expected: RecordedRequest,
    reply: Vec<u8>,
    sent: AtomicBool,
}

impl Sample {
    fn load(step: &'static str) -> Arc<Self> {
        Arc::new(Self {
            step,
            expected: serde_json::from_slice(&read(&format!("{step}.request.json")))
                .unwrap_or_else(|e| panic!("{step}.request.json: {e}")),
            reply: read(&format!("{step}.reply.json")),
            sent: AtomicBool::new(false),
        })
    }

    fn reply_body(&self) -> Value {
        serde_json::from_slice(&self.reply)
            .unwrap_or_else(|e| panic!("{}.reply.json: {e}", self.step))
    }

    fn request(&self) -> Request {
        Request::decode(&self.expected.method, &self.expected.params)
            .unwrap_or_else(|e| panic!("{}.request.json: {e:?}", self.step))
    }

    fn cut(&self, op: Op) -> CutRequest {
        match (op, self.request()) {
            (Op::Prepare, Request::Prepare(cut))
            | (Op::Export, Request::Export(cut))
            | (Op::Import, Request::Import(cut))
            | (Op::Activate, Request::Activate(cut)) => cut,
            _ => panic!("{}.request.json must record {}", self.step, op.method()),
        }
    }

    fn release(&self) -> ReleaseRequest {
        let Request::Release(request) = self.request() else {
            panic!("{}.request.json must record a release", self.step);
        };
        request
    }

    fn participant(self: &Arc<Self>) -> Participant {
        Participant {
            module_id: MODULE.into(),
            transport: self.clone(),
        }
    }

    fn client(self: &Arc<Self>) -> ParticipantClient {
        ParticipantClient::new(&self.participant())
    }

    fn assert_sent(&self) {
        assert!(
            self.sent.load(Ordering::Relaxed),
            "{}: the client did not send the request",
            self.step
        );
    }

    fn assert_reply<T: Serialize>(&self, decoded: Result<T, ClientError>) -> T {
        self.assert_sent();
        let decoded = decoded.unwrap_or_else(|e| panic!("{}.reply.json: {e:?}", self.step));
        assert_eq!(
            json!({"result": decoded}),
            self.reply_body(),
            "{}.reply.json: decoded reply",
            self.step
        );
        decoded
    }
}

#[async_trait]
impl LogTransport for Sample {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        assert_eq!(method, self.expected.method, "{}.request.method", self.step);
        assert_eq!(params, self.expected.params, "{}.request.params", self.step);
        assert!(
            !self.sent.swap(true, Ordering::Relaxed),
            "{}: the client sent the request twice",
            self.step
        );
        let body = self.reply_body();
        if body.get("result").is_some() {
            Ok(self.reply.clone())
        } else {
            let refusal: subc_protocol::ErrorBody = serde_json::from_value(body)
                .unwrap_or_else(|e| panic!("{}.reply.json: not an error body: {e}", self.step));
            Err(service_call_error(subc_client_rs::CallError::Module(
                refusal,
            )))
        }
    }
}

async fn describe_broca() -> DescribedParticipant {
    let sample = Sample::load(DESCRIBE);
    let mut described = describe_participants(&[sample.participant()])
        .await
        .unwrap_or_else(|e| panic!("{DESCRIBE}: {e:?}"));
    sample.assert_sent();
    assert_eq!(described.len(), 1);
    described.pop().unwrap()
}

#[tokio::test(start_paused = true)]
async fn broca_move_with_parts_describe_advertises_both_write_formats() {
    let described = describe_broca().await;
    let description = described.description;
    assert!(description.archive);
    assert_eq!(
        description.features.as_deref(),
        Some(["prepare_others".to_owned()].as_slice())
    );
    assert_eq!(
        description.ref_kinds,
        ["broca-session", "broca-sealed-part"]
    );
    let writes = &description.formats.as_ref().unwrap().writes;
    assert_eq!(writes.len(), 2);
    assert_eq!(writes["broca-session"], WRITE_FORMAT);
    assert_eq!(writes["broca-sealed-part"], WRITE_FORMAT);

    let mut invalid = InvalidFormats::new();
    let advertised = advertised_participant(described.client.module_id, description, &mut invalid);
    assert!(invalid.is_empty(), "the declared formats are within limits");
    assert_eq!(advertised.ref_kinds, ["broca-sealed-part", "broca-session"]);
    let writes = advertised.formats.unwrap().writes;
    assert_eq!(writes["broca-session"], WRITE_FORMAT);
    assert_eq!(writes["broca-sealed-part"], WRITE_FORMAT);
}

#[tokio::test(start_paused = true)]
async fn broca_move_with_parts_prepare_refusals_abort() {
    for step in [
        "02-prepare-refused-without-others",
        "03-prepare-refused-a-part-missing",
    ] {
        let sample = Sample::load(step);
        let refused = sample.client().prepare(&sample.cut(Op::Prepare)).await;
        sample.assert_sent();
        let Err(ClientError::Refused(refused)) = refused else {
            panic!("{step}: expected an allowed refusal, got {refused:?}");
        };
        assert_eq!(refused.code, "participant_failed", "{step}: refusal code");
        assert_eq!(
            refused.detail.as_ref().and_then(|d| d["reason"].as_str()),
            Some("sealed_history_not_carried"),
            "{step}: refusal reason"
        );
        assert_eq!(
            json!({"code": refused.code, "message": refused.message, "detail": refused.detail}),
            sample.reply_body(),
            "{step}.reply.json: decoded refusal"
        );
        let code = RefusalCode::from_code(&refused.code);
        assert!(allowed_refusals(Op::Prepare).contains(&code), "{step}");
        assert_eq!(driver_action_for(Op::Prepare, &code), DriverAction::Abort);
        assert_eq!(
            participant_action(Op::Prepare.method(), &refused.code),
            Some(DriverAction::Abort)
        );
    }
}

async fn replay_prepare_with_confirmed_formats(step: &'static str) {
    let described = describe_broca().await;
    let writes = &described.description.formats.as_ref().unwrap().writes;
    let sample = Sample::load(step);
    let cut = sample.cut(Op::Prepare);
    let prepared: PrepareReply = sample.assert_reply(sample.client().prepare(&cut).await);
    assert_eq!(prepared.items.len(), cut.refs.as_slice().len(), "{step}");
    // Archive preparation refuses any item whose format does not exactly
    // match the write format declared for that ref kind.
    for item in prepared.items {
        assert_eq!(
            Some(&item.format),
            writes.get(&item.ref_kind),
            "{step}.reply.json: archive_format_unconfirmed for {}",
            item.ref_kind
        );
    }
}

async fn replay_export(step: &'static str) {
    let sample = Sample::load(step);
    sample.assert_reply(sample.client().export(&sample.cut(Op::Export)).await);
}

#[tokio::test(start_paused = true)]
async fn broca_move_with_parts_replays_move_sequence() {
    replay_prepare_with_confirmed_formats("04-prepare").await;
    replay_export("05-export").await;

    let import = Sample::load("06-import");
    import.assert_reply(import.client().import(&import.cut(Op::Import)).await);
    let activate = Sample::load("07-activate");
    activate.assert_reply(
        activate
            .client()
            .activate(&activate.cut(Op::Activate))
            .await,
    );

    let release = Sample::load("08-release");
    let request = release.release();
    assert!(matches!(
        &request.target,
        ReleaseTarget::Holder {
            holder_box: Some(_),
            ..
        }
    ));
    release.assert_reply(release.client().release(&request).await);
}

#[tokio::test(start_paused = true)]
async fn broca_move_with_parts_replays_archive_sequence() {
    replay_prepare_with_confirmed_formats("09-archive-prepare").await;
    replay_export("10-archive-export").await;

    let release = Sample::load("11-archive-release");
    let request = release.release();
    assert!(matches!(&request.target, ReleaseTarget::Archive { .. }));
    release.assert_reply(release.client().release(&request).await);
}
